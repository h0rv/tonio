"""Readiness entries are reused after a socket closes. A fresh socket must start with no readiness and
must only ever be woken by its own descriptor."""

import socket
import sys
from contextlib import ExitStack

import tonio.colored as tonio
from tonio.io import ScheduledIO


# More than the runtime keeps in its pool, so every round reuses entries.
SOCKETS = 300
ROUNDS = 4


class Pair:
    def __init__(self) -> None:
        self.left, self.right = socket.socketpair()
        self.left_io = ScheduledIO(self.left.fileno())
        self.right_io = ScheduledIO(self.right.fileno())

    def close(self) -> None:
        self.left_io.close()
        self.right_io.close()
        self.left.close()
        self.right.close()


async def dirty_and_close() -> None:
    pairs = [Pair() for _ in range(SOCKETS)]
    for index, pair in enumerate(pairs):
        if index % 3 == 0:
            pair.right.send(b'x' * (1 + index % 7))
        if index % 3 == 1:
            pair.right.close()
        if index % 5 == 0 and index % 3 != 1:
            pair.left.send(b'y')
    await tonio.sleep(0.05)
    for pair in pairs:
        pair.close()
    del pairs
    await tonio.sleep(0.05)


async def park(io: ScheduledIO, index: int, started: tonio.Event, fired: list[int]) -> None:
    waiter = io.arm_r()
    if waiter is None:
        fired.append(index)
        return
    started.set()
    await waiter
    fired.append(index)


async def scenario() -> None:
    for _ in range(ROUNDS):
        await dirty_and_close()
        with ExitStack() as stack:
            fresh = [Pair() for _ in range(SOCKETS)]
            noise = [Pair() for _ in range(40)]
            for pair in fresh + noise:
                stack.callback(pair.close)
            await tonio.sleep(0.05)
            for pair in fresh:
                assert pair.left_io.arm_r() is not None, 'a fresh idle socket reports readable'
                assert pair.right_io.arm_r() is not None, 'a fresh idle socket reports readable'
                assert pair.left_io.arm_w() is None, 'a connected socket is writable'
            fired: list[int] = []
            started = [tonio.Event() for _ in fresh]
            async with tonio.scope() as scope:
                for index, pair in enumerate(fresh):
                    scope.spawn(park(pair.left_io, index, started[index], fired))
                for event in started:
                    await event.wait()
                for index, pair in enumerate(noise):
                    pair.right.send(b'noise')
                    if index % 2:
                        pair.right.close()
                await tonio.sleep(0.05)
                assert not fired, f'woken by another socket: {fired}'
                chosen = SOCKETS // 2
                fresh[chosen].right.send(b'mine')
                await tonio.sleep(0.05)
                assert fired == [chosen], fired
                scope.cancel()


if __name__ == '__main__':
    tonio.run(scenario(), current_thread=True)
    sys.stdout.write('ok\n')
