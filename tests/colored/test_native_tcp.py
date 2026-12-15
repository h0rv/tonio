"""Exercise real loopback TCP on the ordinary TonIO worker pool."""

import os
import sys
from collections.abc import Awaitable, Callable
from contextlib import ExitStack, closing

import pytest

import tonio.colored as t
from tonio.colored.net import open_tcp_stream
from tonio.colored.net.owned import open_owned_listeners


if sys.platform != 'linux':
    pytest.skip('Linux accept4 and epoll', allow_module_level=True)

from tonio.colored.net import native
from tonio.colored.net.native import NativeIdlePool, TcpLease, accept_batch, accept_stream, recv, send_all


HOST = '127.0.0.1'
type Run = Callable[[Awaitable[None]], None]


def test_native_stream_accept_and_idle_transfer(run: Run) -> None:
    async def main() -> None:
        (listener,) = await open_owned_listeners(0, host=HOST)
        with (
            closing(listener),
            closing(await open_tcp_stream(HOST, listener.port)) as first,
            closing(await open_tcp_stream(HOST, listener.port)) as second,
            await accept_stream(listener, nodelay=False) as old,
            await accept_stream(listener) as other,
            NativeIdlePool(1) as pool,
        ):
            assert pool.try_park_stream(old)
            assert not pool.try_park_stream(other)
            with pytest.raises(OSError):
                await old.recv(1)
            await other.send_all(b'x')
            assert await second.receive_some(1) == b'x'
            await first.send_all(b'a')
            first.send_eof()
            (active,) = await pool.ready_streams(limit=1)
            old.close()
            with active:
                with pytest.raises(ValueError):
                    await active.recv(-1)
                assert await active.recv(65536) == b'a'
                assert await active.recv(131072) == b''
                await active.send_all(b'', b'')
                await active.send_all(b'h', b'i')
            assert await first.receive_some(1) == b'h'
            assert await first.receive_some(1) == b'i'
            assert await first.receive_some(1) == b''

    run(main())


def test_ready_streams_closes_leases_on_wrapper_failure(run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    retained: list[TcpLease] = []

    def fail(lease: TcpLease) -> native.NativeStream:
        retained.append(lease)
        raise MemoryError

    async def main() -> None:
        (listener,) = await open_owned_listeners(0, host=HOST)
        with (
            closing(listener),
            closing(await open_tcp_stream(HOST, listener.port)) as client,
            await accept_stream(listener) as stream,
            NativeIdlePool(1) as pool,
        ):
            assert pool.try_park_stream(stream)
            await client.send_all(b'x')
            monkeypatch.setattr(native, 'NativeStream', fail)
            with pytest.raises(MemoryError):
                await pool.ready_streams()
            with pytest.raises(OSError):
                retained[0].recv_nowait(1)

    run(main())


def test_native_stream_partial_vectored_writes(run: Run) -> None:
    async def main() -> None:
        (listener,) = await open_owned_listeners(0, host=HOST)
        with (
            closing(listener),
            closing(await open_tcp_stream(HOST, listener.port)) as client,
            await accept_stream(listener) as stream,
        ):
            body = bytes(range(256)) * 32768
            parts = (b'header', body, b'', body, b'end', b'')
            async with t.scope(immediate=True) as scope:
                scope.spawn(stream.send_all(*parts))
                output = bytearray(await client.receive_some(1))
                with pytest.raises(RuntimeError):
                    await stream.send_all(b'')
                await client.send_all(b'r')
                assert await stream.recv(65536) == b'r'
                expected = b''.join(parts)
                while len(output) < len(expected):
                    chunk = await client.receive_some()
                    assert chunk
                    output.extend(chunk)
                assert output == expected

    run(main())


def test_native_stream_cancel_and_reuse(run: Run) -> None:
    async def main() -> None:
        (listener,) = await open_owned_listeners(0, host=HOST)
        with (
            closing(listener),
            closing(await open_tcp_stream(HOST, listener.port)) as client,
            await accept_stream(listener) as stream,
            NativeIdlePool(1) as pool,
        ):
            started = t.Event()

            async def read() -> None:
                started.set()
                await stream.recv(65536)

            async with t.scope(immediate=True) as scope:
                scope.spawn(read())
                scope.spawn(stream.send_all(b'w', b'x' * (16 * 1024 * 1024)))
                await started.wait()
                assert await client.receive_some(1) == b'w'
                await t.sleep(0.01)
                with pytest.raises(RuntimeError):
                    await stream.recv(1)
                scope.cancel()
            await client.send_all(b'y')
            assert await stream.recv(1) == b'y'
            assert pool.try_park_stream(stream)

    run(main())


def test_batch_limit_half_close_and_transfer(run: Run) -> None:
    async def main() -> None:
        (listener,) = await open_owned_listeners(0, host=HOST)
        with closing(listener), ExitStack() as stack:
            clients = [stack.enter_context(closing(await open_tcp_stream(HOST, listener.port))) for _ in range(8)]
            with pytest.raises(ValueError):
                await accept_batch(listener, 257)
            first = await accept_batch(listener, 3)
            assert len(first) == 3
            second = await accept_batch(listener, 8)
            assert len(second) == 5
            with NativeIdlePool(7) as pool:
                streams = first + second
                for stream in streams[:-1]:
                    assert pool.try_park(stream)
                    with pytest.raises(OSError):
                        stream.recv_nowait(1)
                assert not pool.try_park(streams[-1])
                with closing(streams[-1]):
                    await send_all(streams[-1], b'full')
                assert await clients[-1].receive_some() == b'full'
                for client in clients[:-1]:
                    await client.send_all(b'a')
                    client.send_eof()
                count = 0
                while count < 7:
                    batch = await pool.ready(2)
                    assert 1 <= len(batch) <= 2
                    for active in batch:
                        assert active.recv_nowait(1) == b'a'
                        assert await recv(active, 1) == b''
                        assert active.send_nowait(b'head', b'body') == 8
                        active.close()
                        count += 1
                for client in clients[:-1]:
                    assert await client.receive_some() == b'headbody'
                    assert await client.receive_some() == b''

    run(main())


def test_rearm_migration_stale_handles_and_close(run: Run) -> None:
    async def main() -> None:
        (listener,) = await open_owned_listeners(0, host=HOST)
        with closing(listener), closing(await open_tcp_stream(HOST, listener.port)) as client:
            (stream,) = await accept_batch(listener)
            with NativeIdlePool(1) as left, NativeIdlePool(1) as right:
                for index in range(128):
                    pool = left if index % 3 else right
                    assert pool.try_park(stream)
                    await client.send_all(bytes([index]))
                    (next_owner,) = await pool.ready()
                    stream.close()
                    with pytest.raises(OSError):
                        stream.send_nowait(b'stale')
                    assert next_owner.recv_nowait(1) == bytes([index])
                    stream = next_owner
            with closing(stream):
                await send_all(stream, b'live')
            assert await client.receive_some() == b'live'

    run(main())


def test_cancel_read_and_shutdown_while_waiting(run: Run) -> None:
    async def main() -> None:
        (listener,) = await open_owned_listeners(0, host=HOST)
        with (
            closing(listener),
            closing(await open_tcp_stream(HOST, listener.port)) as client,
            NativeIdlePool(1) as pool,
        ):
            (conn,) = await accept_batch(listener)
            cancelled, started = t.Event(), t.Event()

            async def read() -> None:
                started.set()
                try:
                    await recv(conn, 1)
                except t.exceptions.CancelledError:
                    cancelled.set()
                    raise

            async with t.scope(immediate=True) as scope:
                scope.spawn(read())
                await started.wait()
                await t.sleep(0.01)
                with pytest.raises(RuntimeError):
                    pool.try_park(conn)
                with pytest.raises(RuntimeError):
                    conn.recv_nowait(1)
                scope.cancel()
            assert cancelled.is_set()
            await client.send_all(b'z')
            assert await recv(conn, 1) == b'z'
            assert pool.try_park(conn)
            stopped = t.Event()

            async def collect() -> None:
                try:
                    await pool.ready()
                except OSError:
                    stopped.set()

            async with t.scope(immediate=True) as scope:
                scope.spawn(collect())
                await t.sleep(0.01)
                pool.close()
            assert stopped.is_set()
            assert await client.receive_some(1) == b''

    run(main())


def test_two_blocked_directions_and_duplicate_operations(run: Run) -> None:
    async def main() -> None:
        (listener,) = await open_owned_listeners(0, host=HOST)
        with closing(listener), closing(await open_tcp_stream(HOST, listener.port)) as client:
            (conn,) = await accept_batch(listener)
            ended = [t.Event(), t.Event()]
            started = t.Event()
            payload = b'q' * (16 * 1024 * 1024)

            async def blocked(writing: bool) -> None:
                try:
                    if writing:
                        await send_all(conn, payload)
                    else:
                        started.set()
                        await recv(conn, 1)
                except OSError:
                    ended[int(writing)].set()

            async with t.scope(immediate=True) as scope:
                scope.spawn(blocked(False))
                scope.spawn(blocked(True))
                await started.wait()
                assert await client.receive_some(1) == b'q'
                await t.sleep(0.01)
                try:
                    with pytest.raises(RuntimeError):
                        await recv(conn, 1)
                    with pytest.raises(RuntimeError):
                        await send_all(conn, b'x')
                finally:
                    conn.close()
            assert all(event.is_set() for event in ended)

    run(main())


def test_cancel_blocked_writer(run: Run) -> None:
    async def main() -> None:
        (listener,) = await open_owned_listeners(0, host=HOST)
        with closing(listener), closing(await open_tcp_stream(HOST, listener.port)) as client:
            (conn,) = await accept_batch(listener)
            cancelled = t.Event()

            async def writer() -> None:
                try:
                    await send_all(conn, b'w' * (16 * 1024 * 1024))
                except t.exceptions.CancelledError:
                    cancelled.set()
                    raise

            with closing(conn):
                async with t.scope(immediate=True) as scope:
                    scope.spawn(writer())
                    assert await client.receive_some(1) == b'w'
                    scope.cancel()
                assert cancelled.is_set()
                await client.send_all(b'y')
                assert await recv(conn, 1) == b'y'

    run(main())


def test_stopped_runtime_cannot_rearm_pool(run: Run) -> None:
    pools: list[NativeIdlePool] = []

    async def create() -> None:
        pools.append(NativeIdlePool(2))

    async def reuse() -> None:
        with pools.pop() as pool, pytest.raises(RuntimeError, match='stopped runtime'):
            await pool.ready()

    run(create())
    run(reuse())


def test_backpressure_and_fd_reuse(run: Run) -> None:
    async def main() -> None:
        (listener,) = await open_owned_listeners(0, host=HOST)
        with closing(listener):
            payload = bytes(range(256)) * 32768
            baseline = len(os.listdir('/proc/self/fd'))
            stale = []
            for index in range(48):
                with closing(await open_tcp_stream(HOST, listener.port)) as client:
                    (conn,) = await accept_batch(listener)
                    for old in stale:
                        old.close()
                    with closing(conn):
                        data = payload if index == 0 else b'live'
                        async with t.scope(immediate=True) as scope:
                            scope.spawn(send_all(conn, data))
                            await t.sleep(0.001)
                            output = bytearray()
                            while len(output) < len(data):
                                chunk = await client.receive_some()
                                assert chunk
                                output.extend(chunk)
                            assert output == data
                    stale.append(conn)
            assert len(os.listdir('/proc/self/fd')) <= baseline + 1

    run(main())
