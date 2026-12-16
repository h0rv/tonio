"""Start and stop many short servers on one runtime.

Before the registration fix, about one run in thirty left a worker spinning in Socket.accept when the
runtime stopped. The scenarios run in their own process with a timeout so that a hang fails the test.
"""

import subprocess
import sys
import tempfile
import textwrap

import pytest


_SCRIPT = """
import os
import tempfile
import tonio.colored as tonio
from tonio.colored import net

runtime = tonio.runtime(threads=4, blocking_threadpool_size=8, context=True)
SIZE = 4096


async def port_of_a_closed_socket():
    sock = net.socket.socket()
    with sock:
        await sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


async def connect(factory):
    for _ in range(300):
        try:
            return await factory()
        except OSError:
            await tonio.sleep(0.02)
    raise TimeoutError('the server never listened')


def tcp_send():
    async def main():
        done = tonio.Event()
        port = await port_of_a_closed_socket()

        async def handler(stream):
            await stream.send_all(b'a' * SIZE)
            stream.send_eof()

        async def client():
            stream = await connect(lambda: net.open_tcp_stream('127.0.0.1', port=port))
            buf = b''
            while len(buf) < SIZE:
                buf += await stream.receive_some()
            done.set()

        async with tonio.scope() as scope:
            scope.spawn(net.serve_tcp(handler, host='127.0.0.1', port=port))
            scope.spawn(client())
            await done.wait()
            scope.cancel()

    runtime.run_until_complete(main())


def unix_recv():
    path = os.path.join(tempfile.mkdtemp(), 's')

    async def main():
        done = tonio.Event()

        async def handler(stream):
            buf = b''
            while len(buf) < SIZE:
                buf += await stream.receive_some()
            done.set()

        async def client():
            stream = await connect(lambda: net.open_unix_socket(path))
            await stream.send_all(b'a' * SIZE)

        async with tonio.scope() as scope:
            scope.spawn(net.serve_unix(handler, path))
            scope.spawn(client())
            await done.wait()
            scope.cancel()

    runtime.run_until_complete(main())


for _ in range({rounds}):
    tcp_send()
    unix_recv()
print('DONE')
"""


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix sockets')
def test_many_short_servers_never_leave_a_worker_spinning():
    try:
        proc = subprocess.run(
            [sys.executable, '-c', textwrap.dedent(_SCRIPT.format(rounds=60))],
            capture_output=True,
            text=True,
            timeout=240,
            cwd=tempfile.gettempdir(),
            check=False,
        )
    except subprocess.TimeoutExpired:
        pytest.fail('a run did not finish: a worker is spinning or a wakeup was lost')
    assert proc.returncode == 0, proc.stderr
    assert 'DONE' in proc.stdout
