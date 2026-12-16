"""Peers in real OS threads whose bytes and window updates land at random moments around the
point where a native stream parks, on the current-thread runtime and on the worker pool.

A lost wakeup shows up as a client that never gets its echo or its data, so every client
has a hard receive timeout and the whole script has a timeout.
"""

import subprocess
import sys

import pytest


if sys.platform != 'linux':
    pytest.skip('Linux native streams', allow_module_level=True)

_SCRIPT = """
import random
import socket
import sys
import threading
import time

import tonio.colored as t
from tonio.colored.net.tcp import listen

MODE, CLIENTS, ROUNDS, BLOCKS = sys.argv[1], 24, 1200, 8
BLOCK = b"x" * 262144


def spin(limit):
    end = time.perf_counter() + random.random() * limit
    while time.perf_counter() < end:
        pass


def tiny_client(port, index, errors):
    try:
        sock = socket.create_connection(("127.0.0.1", port), timeout=15)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        for number in range(ROUNDS):
            spin(150e-6)
            sock.sendall(b"%c" % (65 + number % 26))
            got = sock.recv(1)
            if got != b"%c" % (65 + number % 26):
                raise AssertionError((index, number, got))
        sock.close()
    except BaseException as exc:
        errors.append((index, repr(exc)))


def slow_reader(port, index, errors):
    try:
        sock = socket.create_connection(("127.0.0.1", port), timeout=15)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
        sock.sendall(b"go")
        want = BLOCKS * len(BLOCK)
        seen = 0
        while seen < want:
            chunk = sock.recv(32768)
            if not chunk:
                raise AssertionError((index, "early end", seen))
            seen += len(chunk)
            spin(200e-6)
        sock.close()
    except BaseException as exc:
        errors.append((index, repr(exc)))


async def echo(conn):
    with conn:
        while data := await conn.recv(4096):
            await conn.send_all(data)


async def pusher(conn):
    with conn:
        await conn.recv(2)
        for _ in range(BLOCKS):
            await conn.send_all(BLOCK)


async def main():
    (listener,) = await listen(0, host="127.0.0.1")
    errors = []
    target, handler = (tiny_client, echo) if MODE == "read" else (slow_reader, pusher)
    async with t.scope(immediate=True) as server:
        async def accept_loop():
            async with t.scope(immediate=True) as children:
                while True:
                    children.spawn(handler(await listener.accept()))
        server.spawn(accept_loop())
        threads = [threading.Thread(target=target, args=(listener.port, i, errors)) for i in range(CLIENTS)]
        for thread in threads:
            thread.start()
        while any(thread.is_alive() for thread in threads):
            await t.sleep(0.005)
        server.cancel()
    listener.close()
    assert not errors, errors[:3]
    print("ok")


if sys.argv[2] == "current":
    t.run(main(), current_thread=True)
else:
    t.run(main(), threads=4)
"""


@pytest.mark.parametrize('mode', ['read', 'write'])
@pytest.mark.parametrize('runtime', ['current', 'pool'])
def test_wakeups_survive_peers_arriving_around_parking(mode: str, runtime: str) -> None:
    result = subprocess.run(  # noqa: S603
        [sys.executable, '-P', '-c', _SCRIPT, mode, runtime], capture_output=True, text=True, timeout=120, check=False
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == 'ok'
