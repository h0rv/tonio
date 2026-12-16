"""A runtime that stops while a task still uses an open socket must not leave that task spinning.

Each scenario runs in its own process with a timeout, because the failure is a worker thread that
never returns and takes the whole run with it.
"""

import subprocess
import sys
import tempfile
import textwrap

import pytest


_HELD_WORKER = """
import threading, time
import tonio.colored as tonio
from tonio.colored import net

THREADS = {threads}
runtime = tonio.runtime(threads=THREADS, blocking_threadpool_size=2)
gate = threading.Event()
entered = threading.Event()
sockets = []
outcome = []


async def orphan(sock):
    entered.set()
    gate.wait(30)
    try:
        await sock.accept()
    except BaseException as exc:
        outcome.append(type(exc).__name__)
    else:
        outcome.append('accepted')


async def main():
    sock = net.socket.socket()
    await sock.bind(('127.0.0.1', 0))
    sock.listen()
    sockets.append(sock)
    tonio.spawn.without_tracking(orphan(sock))
    while not entered.is_set():
        await tonio.sleep(0.001)


def releaser():
    entered.wait()
    while not sockets or not sockets[0]._io_is_shutdown():
        time.sleep(0.001)
    gate.set()


threading.Thread(target=releaser, daemon=True).start()
runtime.run_until_complete(main())
print('OUTCOME', outcome)
"""

_SURVIVING_TIMER = """
import tonio.colored as tonio
from tonio.colored import net

runtime = tonio.runtime(threads={threads}, blocking_threadpool_size=2)
outcome = []


async def orphan(sock):
    await tonio.sleep(0.2)
    try:
        await sock.accept()
    except BaseException as exc:
        outcome.append(type(exc).__name__)
    else:
        outcome.append('accepted')


async def first():
    sock = net.socket.socket()
    await sock.bind(('127.0.0.1', 0))
    sock.listen()
    tonio.spawn.without_tracking(orphan(sock))
    await tonio.sleep(0.01)


async def second():
    await tonio.sleep(1.0)


runtime.run_until_complete(first())
runtime.run_until_complete(second())
print('OUTCOME', outcome)
"""


def _run(script: str, timeout: float = 30):
    return subprocess.run(
        [sys.executable, '-c', textwrap.dedent(script)],
        capture_output=True,
        text=True,
        timeout=timeout,
        cwd=tempfile.gettempdir(),
        check=False,
    )


@pytest.mark.skipif(sys.platform == 'win32', reason='needs the thread id based hold')
def test_task_running_at_runtime_stop_fails_instead_of_spinning():
    # The worker is held inside the task while the runtime tears down, then the task resumes and arms
    # on a registration that now belongs to a stopped runtime.
    try:
        proc = _run(_HELD_WORKER.format(threads=3))
    except subprocess.TimeoutExpired as exc:
        pytest.fail(f'worker spun after the runtime stopped: {exc.stdout!r}')
    assert proc.returncode == 0, proc.stderr
    assert "OUTCOME ['RuntimeError']" in proc.stdout


@pytest.mark.parametrize('threads', [0, 2])
def test_task_that_outlives_its_run_fails_instead_of_spinning(threads):
    # A timer outlives the run that created it, so the task wakes during the next run and finds
    # its registration stopped.
    try:
        proc = _run(_SURVIVING_TIMER.format(threads=threads))
    except subprocess.TimeoutExpired as exc:
        pytest.fail(f'task spun in the next run: {exc.stdout!r}')
    assert proc.returncode == 0, proc.stderr
    assert "OUTCOME ['RuntimeError']" in proc.stdout
