"""Exercise the real kernel, without silently switching backends."""

import os
import socket
import subprocess
import sys
from contextlib import closing

import tonio.colored as t
from tonio._tonio import get_runtime


async def _exchange() -> str:
    active = get_runtime()._io_backend
    a, b = socket.socketpair()
    with a, b:
        a.setblocking(False)
        for _ in range(32):
            # Reuse the fd while cancellations can still be in flight.
            with closing(t.io.register(a.fileno())) as poll:
                if (waiter := poll.arm_w()) is not None:
                    await waiter
                poll.consume_w()
                for payload in (b'1', b'2'):
                    read = poll.arm_r()
                    b.sendall(payload)
                    if read is not None:
                        await read
                    poll.consume_r()
                    assert a.recv(1) == payload
                await t.sleep(0)
        with closing(t.io.register(a.fileno())) as poll:
            read = poll.arm_r()
            b.shutdown(socket.SHUT_WR)
            if read is not None:
                await read
            poll.consume_r()
            assert a.recv(1) == b''
    return active


def _child(mode: str | None) -> subprocess.CompletedProcess[str]:
    # Runtime configuration is process-wide. Do not mutate pytest's runtime.
    env = os.environ.copy()
    if mode is None:
        env.pop('TONIO_IO_BACKEND', None)
    else:
        env['TONIO_IO_BACKEND'] = mode
    return subprocess.run(  # noqa: S603 - only this test file and the current interpreter
        [sys.executable, __file__], env=env, capture_output=True, text=True, timeout=12, check=False
    )


def test_default_backend() -> None:
    result = _child(None)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == ('epoll' if sys.platform == 'linux' else 'mio')


def test_invalid_backend() -> None:
    for mode in ('auto', 'mistyped'):
        result = _child(mode)
        assert result.returncode != 0
        assert 'TONIO_IO_BACKEND' in result.stderr


def test_explicit_backends() -> None:
    if sys.platform != 'linux':
        assert 'requires Linux' in _child('io_uring').stderr
        return
    epoll = _child('epoll')
    assert epoll.returncode == 0, epoll.stderr
    assert epoll.stdout.strip() == 'epoll'
    ring = _child('io_uring')
    if ring.returncode and os.environ.get('TONIO_IO_BACKEND') != 'io_uring':
        assert 'OSError:' in ring.stderr or 'PermissionError:' in ring.stderr, ring.stderr
    else:
        assert ring.returncode == 0, ring.stderr
        assert ring.stdout.strip() == 'io_uring'


if __name__ == '__main__':
    print(t.run(_exchange(), threads=2))
