"""Exercise the optional completion API on a real Linux kernel."""

import os
import select
import socket
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path

import pytest

import tonio.colored as t


if sys.platform == 'linux':
    from tonio._tonio import UringTransport
    from tonio.colored.uring import Ring

pytestmark = pytest.mark.skipif(
    sys.platform != 'linux' or os.environ.get('TONIO_TEST_TRANSPORT') != '1', reason='needs Linux multishot operations'
)

type Completion = tuple[int, int, bytes | None, bool]


def _next(ring: UringTransport, n: int = 1) -> list[Completion]:
    deadline = time.monotonic() + 3
    rows: list[Completion] = []
    while len(rows) < n:
        rows.extend(ring.drain(n - len(rows)))
        if len(rows) < n:
            remaining = deadline - time.monotonic()
            assert remaining > 0 and select.select([ring], [], [], remaining)[0]
    return rows


def test_multishot_and_buffer_reuse() -> None:
    left, right = socket.socketpair()
    with left, right, closing(UringTransport()) as ring:
        op = ring.receive(left.fileno())
        ring.flush()
        for seq in range(4200):
            data = seq.to_bytes(4)
            right.sendall(data)
            assert _next(ring) == [(op, 4, data, True)]
        right.shutdown(socket.SHUT_WR)
        [(done, count, _, more)] = _next(ring)
        assert done == op and count == 0 and not more


def test_batched_send_and_cancel() -> None:
    left, right = socket.socketpair()
    with left, right, closing(UringTransport()) as ring:
        left.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        pending = ring.receive(left.fileno())
        send = ring.send(left.fileno(), b'x' * 262144)
        ring.flush()
        [(done, count, _, more)] = _next(ring)
        assert done == send and 0 < count < 262144 and not more
        assert right.recv(count) == b'x' * count
        left.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 65536)
        ops = {ring.send(left.fileno(), b'z') for _ in range(16)}
        ring.flush()
        rows = _next(ring, 16)
        assert {row[0] for row in rows} == ops
        assert all(row[1:] == (1, None, False) for row in rows)
        ring.cancel(pending)
        [(done, count, _, more)] = _next(ring)
        assert done == pending and count < 0 and not more
        ring.close()
        ring.close()


def test_accept_ownership_and_shutdown() -> None:
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen()
        start = len(list(Path('/proc/self/fd').iterdir()))
        with closing(UringTransport()) as ring:
            op = ring.listen(listener.fileno())
            ring.flush()
            for _ in range(4):
                with socket.create_connection(listener.getsockname()):
                    [(done, fd, _, more)] = _next(ring)
                    assert done == op and fd >= 0 and more
                    with socket.socket(fileno=fd):
                        assert not os.get_inheritable(fd)
                        assert not os.get_blocking(fd)
            # Success races cancellation: no one takes the final accepted fd.
            with socket.create_connection(listener.getsockname()):
                assert select.select([ring], [], [], 2)[0]
        assert len(list(Path('/proc/self/fd').iterdir())) == start


async def _stream_cycles() -> None:
    with socket.socket() as server, closing(Ring()) as ring:
        server.bind(('127.0.0.1', 0))
        server.listen()
        server.setblocking(False)
        listener = ring.listen(server)
        async with t.scope(immediate=True) as scope:
            scope.spawn(ring.pump())
            try:
                for i in range(96):
                    # Reuse the same descriptors before prior terminal CQEs arrive.
                    with (
                        socket.create_connection(server.getsockname(), timeout=2) as client,
                        closing(await listener.accept()) as stream,
                    ):
                        payload = i.to_bytes(4) * 2049
                        client.sendall(payload)
                        received = bytearray()
                        while len(received) < len(payload):
                            chunk = await stream.recv(113)
                            assert chunk
                            received.extend(chunk)
                        assert received == payload
                        if i % 2:
                            client.shutdown(socket.SHUT_WR)
                            assert await stream.recv(1) == b''
                            assert await stream.recv(1) == b''
                        assert await stream.send(b'ok') == 2
                        assert client.recv(2, socket.MSG_WAITALL) == b'ok'
                _, completed = await t.time.timeout(listener.accept(), 0.01)
                assert not completed
                await t.sleep(0)
                with (
                    socket.create_connection(server.getsockname(), timeout=2) as client,
                    closing(await listener.accept()) as stream,
                ):
                    _, completed = await t.time.timeout(stream.recv(1), 0.01)
                    assert not completed
                    await t.sleep(0)
                    client.sendall(b'x')
                    assert await stream.recv(1) == b'x'
            finally:
                scope.cancel()


def test_stream_reuse_half_close_and_cancellation() -> None:
    _child(1)


async def _reject_workers() -> None:
    with pytest.raises(RuntimeError, match='single TonIO async worker'):
        Ring()


def test_requires_single_worker() -> None:
    _child(2)


def _child(workers: int) -> None:
    subprocess.run(  # noqa: S603 - one runtime per interpreter
        [sys.executable, __file__, str(workers)],
        env={**os.environ, 'TONIO_IO_BACKEND': 'epoll'},
        check=True,
        timeout=10,
    )


if __name__ == '__main__':
    count = int(sys.argv[1])
    t.run(_stream_cycles() if count == 1 else _reject_workers(), threads=count)
