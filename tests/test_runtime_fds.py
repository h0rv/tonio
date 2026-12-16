import subprocess
import sys
import tempfile
import textwrap

import pytest


_SCRIPT = """
import os
import tonio.colored as tonio

runtime = tonio.runtime(threads={threads})
fds = {{}}
start, stop = runtime._ssock_start, runtime._ssock_stop


def spy_start():
    start()
    fds['r'], fds['w'] = runtime._ssock_r.fileno(), runtime._ssock_w.fileno()


def spy_stop():
    for name, fd in fds.items():
        try:
            os.fstat(fd)
        except OSError:
            print('CLOSED_TWICE', name)
    stop()


runtime._ssock_start, runtime._ssock_stop = spy_start, spy_stop


async def main():
    await tonio.sleep(0.01)


runtime.run_until_complete(main())
print('OK')
"""


@pytest.mark.skipif(sys.platform == 'win32', reason='descriptor numbers')
@pytest.mark.parametrize('threads', [0, 2])
def test_runtime_leaves_the_signal_socketpair_to_python(threads):
    # The runtime used to wrap the same descriptors in its own sockets and close them when a run ended.
    # Python then closed the numbers again, which hits any descriptor opened in between.
    proc = subprocess.run(
        [sys.executable, '-c', textwrap.dedent(_SCRIPT.format(threads=threads))],
        capture_output=True,
        text=True,
        timeout=60,
        cwd=tempfile.gettempdir(),
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert 'CLOSED_TWICE' not in proc.stdout
    assert 'OK' in proc.stdout
