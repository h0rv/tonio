"""Stress: data and the close of the peer arrive together while the reader is still setting up."""

import random
from collections.abc import Awaitable, Callable

import tonio.colored as tonio
from tonio.colored import net
from tonio.colored.net.tcp import listen


type Run = Callable[[Awaitable[None]], None]

_ROUNDS = 60
_AT_ONCE = 16


def test_end_of_stream_with_the_last_bytes_under_concurrency(run: Run) -> None:
    # About 1 in 1000 connections lost the close edge before the fix, so this fails on the old code
    # only some of the time. tests/colored/test_close_edge.py is the deterministic version.
    stuck: list[float] = []

    async def one(listener, delay: float) -> None:
        client = await net.open_tcp_stream('127.0.0.1', listener.port)
        server = await listener.accept()
        try:

            async def read() -> tuple[bytes, bytes]:
                return await server.recv(4096), await server.recv(4096)

            async def write() -> None:
                await tonio.sleep(delay)
                await client.send_all(b'last bytes')
                client.send_eof()

            async with tonio.scope(cancel_on_exc=True) as scope:
                scope.spawn(write())
                result, completed = await tonio.time.timeout(read(), 3)
            if not completed or result != (b'last bytes', b''):
                stuck.append(delay)
        finally:
            client.close()
            server.close()

    async def main() -> None:
        (listener,) = await listen(0, host='127.0.0.1')
        try:
            for _ in range(_ROUNDS):
                async with tonio.scope() as scope:
                    for _ in range(_AT_ONCE):
                        scope.spawn(one(listener, random.choice([0, 0.0005, 0.001, 0.002, 0.005])))
        finally:
            listener.close()

    run(main())
    assert not stuck, f'{len(stuck)} connections never saw the end of the stream'
