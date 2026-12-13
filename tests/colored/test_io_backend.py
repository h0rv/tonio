"""Exercise the real kernel, including fallback under a restricted container."""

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
    assert result.stdout.strip() == 'mio'


def test_invalid_backend() -> None:
    result = _child('mistyped')
    assert result.returncode != 0
    assert 'TONIO_IO_BACKEND must be' in result.stderr


def test_auto_backend() -> None:
    result = _child('auto')
    assert result.returncode == 0, result.stderr
    selected = result.stdout.strip()
    assert selected in ('mio', 'io_uring')
    strict = _child('io_uring')
    if selected == 'io_uring' or os.environ.get('TONIO_IO_BACKEND') == 'io_uring':
        assert strict.returncode == 0, strict.stderr
        assert strict.stdout.strip() == 'io_uring'
    else:
        assert strict.returncode != 0
        assert 'Traceback' in strict.stderr


if __name__ == '__main__':
    print(t.run(_exchange(), threads=2))
