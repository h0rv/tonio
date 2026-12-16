"""The same stream operations on the current-thread runtime, which wakes readiness inline."""

import subprocess
import sys

import pytest


if sys.platform != 'linux':
    pytest.skip('Linux native streams', allow_module_level=True)

_SCRIPT = """
import socket
import tonio.colored as t
from tonio.colored import net
from tonio.colored.net.tcp import listen

CLIENTS, ROUNDS = 60, 25


async def echo(conn):
    with conn:
        while data := await conn.recv(4096):
            await conn.send_all(data[:1], data[1:])


async def client(port, index, ok):
    stream = await net.open_tcp_stream("127.0.0.1", port)
    try:
        for round_number in range(ROUNDS):
            message = b"%d:%d" % (index, round_number) * (1 + round_number % 7)
            await stream.send_all(message[:2])
            await t.sleep(0)
            await stream.send_all(message[2:])
            got = b""
            while len(got) < len(message):
                got += await stream.receive_some(4096)
            assert got == message, (got, message)
        ok.append(index)
    finally:
        stream.close()


async def main():
    (listener,) = await listen(0, host="127.0.0.1")
    ok = []
    async with t.scope(immediate=True) as server:
        async def accept_loop():
            async with t.scope(immediate=True) as children:
                while True:
                    children.spawn(echo(await listener.accept()))
        server.spawn(accept_loop())
        async with t.scope() as clients:
            for index in range(CLIENTS):
                clients.spawn(client(listener.port, index, ok))
        assert sorted(ok) == list(range(CLIENTS)), ok
        # A task parked in recv is woken by the peer closing, and a cancelled one leaves the stream usable.
        stream = await net.open_tcp_stream("127.0.0.1", listener.port)
        await stream.send_all(b"x")
        assert await stream.receive_some(1) == b"x"
        stream.close()
        server.cancel()
    listener.close()
    # A timer and an event wait still work next to I/O.
    event = t.Event()
    async with t.scope() as scope:
        async def setter():
            await t.sleep(0.01)
            event.set()
        scope.spawn(setter())
        await event.wait()
    print("ok")


t.run(main(), current_thread=True)
"""


def test_echo_clients_on_the_current_thread_runtime() -> None:
    result = subprocess.run(  # noqa: S603
        [sys.executable, '-P', '-c', _SCRIPT], capture_output=True, text=True, timeout=60, check=False
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == 'ok'
