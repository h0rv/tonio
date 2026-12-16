"""Loopback tests for owned TCP sockets."""

import os
import socket
import sys
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import ExitStack, asynccontextmanager, closing

import pytest

import tonio.colored as tonio
from tonio.colored import net
from tonio.colored.net.owned import OwnedListener, OwnedStream, open_owned_listeners


_HOST = '127.0.0.1'
type Run = Callable[[Awaitable[None]], None]


@asynccontextmanager
async def _listen(port: int = 0) -> AsyncGenerator[OwnedListener]:
    with ExitStack() as stack:
        listeners = await open_owned_listeners(port, host=_HOST)
        for listener in listeners:
            stack.callback(listener.close)
        (only,) = listeners
        assert 0 < only.port <= 65535
        yield only


@asynccontextmanager
async def _connect(listener: OwnedListener) -> AsyncGenerator[tuple[net.SocketStream, OwnedStream]]:
    with closing(await net.open_tcp_stream(_HOST, listener.port)) as client, await listener.accept() as server:
        yield client, server


async def _read_to_eof(client: net.SocketStream) -> bytes:
    data = bytearray()
    while chunk := await client.receive_some(65536):
        data.extend(chunk)
    return bytes(data)


async def _cancel_blocked(operation: Awaitable[object]) -> None:
    started = tonio.Event()
    cancelled = tonio.Event()

    async def child() -> None:
        started.set()
        try:
            await operation
        except tonio.exceptions.CancelledError:
            cancelled.set()
            raise

    async with tonio.scope(immediate=True) as scope:
        scope.spawn(child())
        await started.wait()
        await tonio.yield_now()
        scope.cancel()
    assert cancelled.is_set()


def test_half_close_preserves_reply_direction(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, server):
            await client.send_all(b'hello\x00world')
            client.send_eof()
            request = bytearray()
            while chunk := await server.recv(3):
                assert len(chunk) <= 3
                request.extend(chunk)
            assert request == b'hello\x00world'
            assert await server.recv(1) == b''
            await server.send_all(b'')
            await server.send_all(b'', b'hello', b'', b' again', b'')
            server.close()
            assert await _read_to_eof(client) == b'hello again'

    run(main())


def test_end_of_stream_arriving_with_the_last_bytes_is_not_lost(run: Run) -> None:
    # The data and the FIN land in one readiness batch while the reader is parked. The short read
    # that follows must still see the end of the stream on the next call.
    async def main() -> None:
        async with _listen() as listener:
            for _ in range(30):
                async with _connect(listener) as (client, server):

                    async def read() -> tuple[bytes, bytes]:
                        return await server.recv(4096), await server.recv(4096)

                    async def write() -> None:
                        await tonio.sleep(0.005)
                        await client.send_all(b'last bytes')
                        client.send_eof()

                    async with tonio.scope(cancel_on_exc=True) as scope:
                        scope.spawn(write())
                        result, completed = await tonio.time.timeout(read(), 5)
                    assert completed, 'recv never saw the end of the stream'
                    assert result == (b'last bytes', b'')

    run(main())


def test_cancel_accept_then_accept_again(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener:
            await _cancel_blocked(listener.accept())
            async with _connect(listener) as (client, server):
                await client.send_all(b'x')
                assert await server.recv(1) == b'x'

    run(main())


def test_cancel_recv_does_not_consume_next_byte(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, server):
            await _cancel_blocked(server.recv(1))
            await client.send_all(b'y')
            client.send_eof()
            assert await server.recv(1) == b'y'
            assert await server.recv(1) == b''

    run(main())


def test_close_releases_port_and_stale_listener_cannot_close_replacement(run: Run) -> None:
    async def main() -> None:
        async with _listen() as old:
            port = old.port
            await _cancel_blocked(old.accept())
        async with _listen(port) as replacement:
            assert replacement.port == port
            old.close()
            async with _connect(replacement) as (client, server):
                await server.send_all(b'ok')
                server.close()
                assert await _read_to_eof(client) == b'ok'

    run(main())


@pytest.mark.skipif(os.name != 'posix', reason='Requires POSIX descriptor allocation and socket.fromfd')
def test_cancelled_recv_and_stale_close_do_not_affect_reused_fd(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener:
            with ExitStack() as stack:
                first = stack.enter_context(closing(await net.open_tcp_stream(_HOST, listener.port)))
                # Probe the lowest free descriptor without relying on private owned socket fields.
                fd = os.dup(first.socket.fileno())
                os.close(fd)
                old = stack.enter_context(closing(await listener.accept()))
                with socket.fromfd(fd, socket.AF_INET, socket.SOCK_STREAM) as probe:
                    assert probe.getpeername() == first.socket.getsockname()
                await _cancel_blocked(old.recv(1))
                # Queue the next connection before freeing the descriptor so accept gets it.
                second = stack.enter_context(closing(await net.open_tcp_stream(_HOST, listener.port)))
                old.close()
                replacement = stack.enter_context(closing(await listener.accept()))
                with socket.fromfd(fd, socket.AF_INET, socket.SOCK_STREAM) as probe:
                    assert probe.getpeername() == second.socket.getsockname()
                old.close()
                await second.send_all(b'z')
                assert await replacement.recv(1) == b'z'
                await replacement.send_all(b'reply')
                replacement.close()
                assert await _read_to_eof(second) == b'reply'

    run(main())


def test_cancel_blocked_send_then_close(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, server):
            payload = bytes(range(256)) * 65536
            cancelled = tonio.Event()

            async def write() -> None:
                try:
                    await server.send_all(payload)
                except tonio.exceptions.CancelledError:
                    cancelled.set()
                    raise

            async with tonio.scope(immediate=True) as scope:
                scope.spawn(write())
                first = await client.receive_some(1)
                assert first == payload[:1]
                scope.cancel()
            assert cancelled.is_set()
            server.close()
            received = first + await _read_to_eof(client)
            assert 0 < len(received) < len(payload)
            assert payload.startswith(received)

    run(main())


@pytest.mark.parametrize('two_parts', [True, False])
def test_vectored_send_resumes_inside_parts_under_backpressure(run: Run, two_parts: bool) -> None:
    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, server):
            # Keep the reader idle until the writer has filled the loopback buffers.
            body = bytes(range(256)) * 32768
            parts = (b'header:', body) if two_parts else (b'header:', body, b'', b':middle:', body[::-1], b':end')
            finished = tonio.Event()
            errors: list[OSError] = []

            async def write() -> None:
                try:
                    await server.send_all(*parts)
                    finished.set()
                except OSError as exc:
                    errors.append(exc)
                finally:
                    server.close()

            async with tonio.scope(cancel_on_exc=True, immediate=True) as scope:
                scope.spawn(write())
                first = await client.receive_some(1)
                assert not finished.is_set(), 'Payload did not produce backpressure'
                received = first + await _read_to_eof(client)
            if errors:
                raise errors[0]
            assert finished.is_set()
            assert received == b''.join(parts)

    run(main())


def test_nowait_checks_ownership_and_empty_prefix(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, stream):
            with pytest.raises(BlockingIOError):
                stream.recv_nowait(1)
            with pytest.raises(ValueError):
                stream.recv_nowait(0)
            assert stream.send_nowait(b'', *([b''] * 16), b'hello') == 5
            await stream.send_all(b'!', b'!')
            stream.close()
            assert await _read_to_eof(client) == b'hello!!'
            with pytest.raises(OSError):
                stream.send_nowait(b'late')

    run(main())


@pytest.mark.skipif(sys.platform != 'linux', reason='Linux epoll')
def test_move_between_pools_preserves_one_owner(run: Run) -> None:
    from tonio.colored.net.idle import IdlePool

    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, stream):
            with IdlePool(1) as left, IdlePool(1) as right:
                stale: list[OwnedStream] = []
                for pool in (left, right, left, right):
                    await client.send_all(b'x')
                    assert pool.try_park(stream)
                    stale.append(stream)
                    (stream,) = await pool.ready(1)
                    for old in stale:
                        old.close()
                        with pytest.raises(OSError):
                            old.recv_nowait(1)
                        with pytest.raises(OSError):
                            old.send_nowait(b'late')
                    assert stream.recv_nowait(1) == b'x'
            with stream:
                await stream.send_all(b'live')
            assert await _read_to_eof(client) == b'live'

    run(main())


@pytest.mark.skipif(sys.platform != 'linux', reason='Linux epoll')
def test_busy_transfer_and_close_during_read(run: Run) -> None:
    from tonio.colored.net.idle import IdlePool

    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, stream):
            waiting, closed = tonio.Event(), tonio.Event()

            async def read() -> None:
                waiting.set()
                try:
                    await stream.recv(1)
                except OSError:
                    closed.set()

            with IdlePool(4) as pool:
                async with tonio.scope(immediate=True) as scope:
                    scope.spawn(read())
                    await waiting.wait()
                    await tonio.sleep(0.01)
                    try:
                        with pytest.raises(RuntimeError, match='busy'):
                            pool.try_park(stream)
                        with pytest.raises(RuntimeError, match='another read'):
                            stream.recv_nowait(1)
                        with pytest.raises(RuntimeError, match='another read'):
                            await stream.recv(1)
                    finally:
                        stream.close()
                assert closed.is_set()
                assert await client.receive_some(1) == b''

    run(main())


@pytest.mark.skipif(sys.platform != 'linux', reason='Linux epoll')
def test_idle_transfer_and_rearm(run: Run) -> None:
    from tonio.colored.net.idle import IdlePool

    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, stream):
            with IdlePool(1) as pool:
                assert pool.try_park(stream)
                await _cancel_blocked(pool.ready())
                for i in range(64):
                    with pytest.raises(OSError):
                        await stream.recv(1)
                    stream.close()
                    await client.send_all(bytes([i]))
                    (stream,) = await pool.ready()
                    assert await stream.recv(1) == bytes([i])
                    assert pool.try_park(stream)
                client.send_eof()
                (active,) = await pool.ready()
            with active:
                assert await active.recv(1) == b''
                await active.send_all(b'owned')
            assert await _read_to_eof(client) == b'owned'

    run(main())


@pytest.mark.skipif(sys.platform != 'linux', reason='Linux epoll')
def test_idle_capacity_and_shutdown(run: Run) -> None:
    from tonio.colored.net.idle import IdlePool

    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (a, first), _connect(listener) as (b, second):
            with IdlePool(1) as pool:
                assert pool.try_park(first)
                assert not pool.try_park(second)
                await second.send_all(b'x')
                assert await b.receive_some(1) == b'x'
                started, stopped = tonio.Event(), tonio.Event()

                async def wait() -> None:
                    started.set()
                    try:
                        await pool.ready()
                    except RuntimeError:
                        stopped.set()

                async with tonio.scope(immediate=True) as scope:
                    scope.spawn(wait())
                    await started.wait()
                    await tonio.sleep(0.01)
                    pool.close()
                assert stopped.is_set()
                assert await a.receive_some(1) == b''

    run(main())
