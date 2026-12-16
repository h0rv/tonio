"""Loopback tests for the native TCP stream and listener."""

import os
import socket
import struct
import sys
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import ExitStack, asynccontextmanager, closing
from typing import Any

import pytest

import tonio.colored as tonio
from tonio.colored import net
from tonio.colored.net.tcp import TcpListener, TcpStream, listen


_HOST = '127.0.0.1'
type Run = Callable[[Awaitable[None]], None]


@asynccontextmanager
async def _listen(port: int = 0) -> AsyncGenerator[TcpListener]:
    with ExitStack() as stack:
        listeners = await listen(port, host=_HOST)
        for listener in listeners:
            stack.callback(listener.close)
        (only,) = listeners
        assert 0 < only.port <= 65535
        yield only


@asynccontextmanager
async def _connect(listener: TcpListener) -> AsyncGenerator[tuple[net.SocketStream, TcpStream]]:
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


def _open_fds() -> int:
    return len(os.listdir('/proc/self/fd'))


if sys.platform != 'linux':
    pytest.skip('Linux native streams', allow_module_level=True)


def test_fragmented_and_pipelined_requests(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, server):
            # A request split over several writes arrives in pieces.
            for piece in (b'GET /fe', b'ed HT', b'TP/1.1\r\n\r\n'):
                await client.send_all(piece)
                await tonio.sleep(0.01)
            received = b''
            while not received.endswith(b'\r\n\r\n'):
                received += await server.recv(4)
            assert received == b'GET /feed HTTP/1.1\r\n\r\n'
            # Two requests in one write are both readable from one buffer.
            await client.send_all(b'one\r\n\r\ntwo\r\n\r\n')
            data = b''
            while len(data) < 14:
                data += await server.recv(8192)
            assert data == b'one\r\n\r\ntwo\r\n\r\n'

    run(main())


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
            assert not server.disconnected

    run(main())


def test_peer_close_while_parked_in_recv(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, server):
            async with tonio.scope(immediate=True) as scope:
                result: list[bytes] = []

                async def reader() -> None:
                    result.append(await server.recv(10))

                scope.spawn(reader())
                await tonio.sleep(0.02)
                client.close()
            assert result == [b'']

    run(main())


def test_peer_reset_marks_disconnected(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener:
            with socket.socket() as raw:
                raw.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
                raw.setblocking(False)
                with pytest.raises(BlockingIOError):
                    raw.connect((_HOST, listener.port))
                with await listener.accept() as server:
                    assert not server.disconnected
                    raw.close()
                    with pytest.raises(ConnectionResetError):
                        await server.recv(10)
                    assert server.disconnected

    run(main())


def test_send_after_peer_reset_raises_and_marks_disconnected(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener:
            with socket.socket() as raw:
                raw.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
                raw.setblocking(False)
                with pytest.raises(BlockingIOError):
                    raw.connect((_HOST, listener.port))
                with await listener.accept() as server:
                    raw.close()
                    with pytest.raises(ConnectionError):
                        for _ in range(100):
                            await server.send_all(b'x' * 1000)
                            await tonio.sleep(0.001)
                    assert server.disconnected

    run(main())


def test_unrelated_errors_do_not_mark_disconnected(run: Run) -> None:
    async def main() -> None:
        text: Any = 'text'
        async with _listen() as listener, _connect(listener) as (_, server):
            with pytest.raises(ValueError):
                await server.recv(0)
            with pytest.raises(TypeError):
                await server.send_all(text)
            assert not server.disconnected

    run(main())


def test_send_accepts_bytes_like_parts(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, server):
            await server.send_all(bytearray(b'ab'), memoryview(b'cd'), b'ef')
            server.close()
            assert await _read_to_eof(client) == b'abcdef'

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


def test_close_from_another_task_wakes_parked_recv_and_accept(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (_, server):
            outcome: list[BaseException] = []

            async def blocked(operation: Awaitable[object]) -> None:
                try:
                    await operation
                except OSError as exc:
                    outcome.append(exc)

            async with tonio.scope(immediate=True) as scope:
                scope.spawn(blocked(server.recv(1)))
                scope.spawn(blocked(listener.accept()))
                await tonio.sleep(0.02)
                server.close()
                listener.close()
            assert len(outcome) == 2
            assert all(isinstance(exc, OSError) and exc.errno == 9 for exc in outcome)
            with pytest.raises(OSError):
                await server.recv(1)

    run(main())


def test_second_reader_is_refused_while_one_is_parked(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, server):
            async with tonio.scope(immediate=True) as scope:
                scope.spawn(_cancel_blocked(server.recv(1)))
                await tonio.sleep(0.02)
                scope.cancel()
            async with tonio.scope() as scope:
                got: list[bytes] = []

                async def reader() -> None:
                    got.append(await server.recv(1))

                scope.spawn(reader())
                await tonio.sleep(0.02)
                with pytest.raises(RuntimeError):
                    await server.recv(1)
                await client.send_all(b'q')
            assert got == [b'q']

    run(main())


def test_reader_and_writer_run_together(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, server):
            got: list[bytes] = []

            async def reader() -> None:
                got.append(await server.recv(5))

            async with tonio.scope() as scope:
                scope.spawn(reader())
                await tonio.sleep(0.02)
                await server.send_all(b'pong')
                assert await client.receive_some(4) == b'pong'
                await client.send_all(b'ping!')
            assert got == [b'ping!']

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


@pytest.mark.parametrize('parts_count', [1, 2, 20])
def test_large_send_resumes_under_backpressure(run: Run, parts_count: int) -> None:
    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, server):
            body = bytes(range(256)) * 32768
            variants = {
                1: (body,),
                2: (b'header:', body),
                20: (b'header:', body, *(b'|%d|' % i + body[i::7] for i in range(17)), b':end'),
            }
            parts = variants[parts_count]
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
            assert received == b''.join(parts)

    run(main())


def test_receive_larger_than_one_buffer(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, server):
            payload = bytes(range(256)) * 4096

            async def write() -> None:
                await client.send_all(payload)
                client.send_eof()

            received = bytearray()
            async with tonio.scope(cancel_on_exc=True) as scope:
                scope.spawn(write())
                while chunk := await server.recv(1 << 20):
                    assert len(chunk) <= 1 << 16
                    received.extend(chunk)
            assert received == payload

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


def test_operations_finish_when_driven_by_hand(run: Run) -> None:
    # The runtime awaits through am_send. Iterating by hand takes the StopIteration path.
    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, server):
            await client.send_all(b'hello')
            await tonio.sleep(0.01)
            with pytest.raises(StopIteration) as received:
                next(server.recv(16).__await__())
            assert received.value.value == b'hello'
            with pytest.raises(StopIteration) as sent:
                next(server.send_all(b'back').__await__())
            assert sent.value.value is None
            assert await _read_to_eof_after(client, server) == b'back'

    async def _read_to_eof_after(client: net.SocketStream, server: TcpStream) -> bytes:
        server.close()
        return await _read_to_eof(client)

    run(main())


def test_held_operations_are_never_recycled(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener, _connect(listener) as (client, server):
            first, second = server.recv(2), server.recv(2)
            assert first is not second
            await client.send_all(b'abcd')
            assert await first == b'ab'
            with pytest.raises(RuntimeError, match='already finished'):
                await first
            # The finished operation went back to its stream and starts a fresh read.
            third = server.recv(2)
            assert await third == b'cd'
            second.close()
            held = server.send_all(b'x')
            again = server.send_all(b'y')
            assert held is not again
            await held
            await again
            server.close()
            assert await _read_to_eof(client) == b'xy'

    run(main())


def test_recycled_registrations_start_clean(run: Run) -> None:
    # Closing a stream with a parked reader hands its readiness entry back to the runtime.
    # The next connection must not inherit the shutdown mark, the waiter or old readiness.
    async def main() -> None:
        async with _listen() as listener:
            for round_number in range(40):
                async with _connect(listener) as (client, server):
                    await client.send_all(b'x' * (round_number % 5))
                    await tonio.sleep(0)
                    parked = tonio.Event()

                    async def reader(conn: TcpStream = server, started: tonio.Event = parked) -> None:
                        started.set()
                        with pytest.raises(OSError):
                            while await conn.recv(64):
                                pass

                    async with tonio.scope() as scope:
                        scope.spawn(reader())
                        await parked.wait()
                        await tonio.sleep(0)
                        server.close()
                async with _connect(listener) as (client, server):
                    await client.send_all(b'ping')
                    assert await server.recv(16) == b'ping'
                    await server.send_all(b'pong')
                    assert await client.receive_some(16) == b'pong'

    run(main())


def test_many_connections_leave_no_descriptors(run: Run) -> None:
    async def main() -> None:
        baseline = _open_fds()
        async with _listen() as listener:
            for _ in range(3):
                clients = []
                servers = []
                with ExitStack() as stack:
                    for _ in range(40):
                        clients.append(stack.enter_context(closing(await net.open_tcp_stream(_HOST, listener.port))))
                        servers.append(stack.enter_context(await listener.accept()))
                    for index, (client, server) in enumerate(zip(clients, servers, strict=True)):
                        await client.send_all(b'%d' % index)
                        assert await server.recv(8) == b'%d' % index
                        await server.send_all(b'ok')
                        assert await client.receive_some(2) == b'ok'
            # Streams are closed by their context managers. Give the runtime a turn to release registrations.
            await tonio.sleep(0.05)
        assert _open_fds() <= baseline

    run(main())


def test_context_manager_closes_and_reentry_fails(run: Run) -> None:
    async def main() -> None:
        async with _listen() as listener:
            with closing(await net.open_tcp_stream(_HOST, listener.port)) as client:
                with await listener.accept() as server:
                    await server.send_all(b'a')
                    assert await client.receive_some(1) == b'a'
                assert await _read_to_eof(client) == b''
                with pytest.raises(OSError), server:
                    pass
                with pytest.raises(OSError):
                    await server.send_all(b'b')

    run(main())


def test_listener_adopts_only_listening_nonblocking_sockets(run: Run) -> None:
    async def main() -> None:
        with socket.socket() as blocking:
            with pytest.raises(ValueError):
                TcpListener(blocking.fileno())
        with socket.socket() as plain:
            plain.setblocking(False)
            with pytest.raises(ValueError):
                TcpListener(plain.fileno())

    run(main())


def test_close_releases_port_for_a_replacement(run: Run) -> None:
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


def test_concurrent_echo_clients_on_the_worker_pool(run: Run) -> None:
    clients, rounds = 40, 40

    async def echo(conn: TcpStream) -> None:
        with conn:
            while data := await conn.recv(4096):
                await conn.send_all(data[:1], data[1:])

    async def client(port: int, index: int, done: list[int]) -> None:
        with closing(await net.open_tcp_stream(_HOST, port)) as stream:
            for number in range(rounds):
                message = b'%d:%d|' % (index, number) * (1 + number % 9)
                await stream.send_all(message[:3])
                await tonio.yield_now()
                await stream.send_all(message[3:])
                got = b''
                while len(got) < len(message):
                    got += await stream.receive_some(4096)
                assert got == message
        done.append(index)

    async def main() -> None:
        done: list[int] = []
        async with _listen() as listener:
            async with tonio.scope(immediate=True) as server:

                async def accept_loop() -> None:
                    async with tonio.scope(immediate=True) as children:
                        while True:
                            children.spawn(echo(await listener.accept()))

                server.spawn(accept_loop())
                async with tonio.scope() as group:
                    for index in range(clients):
                        group.spawn(client(listener.port, index, done))
                assert sorted(done) == list(range(clients))
                server.cancel()

    run(main())
