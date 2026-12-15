"""Experimental Linux owned TCP operations on TonIO's existing readiness loop."""

import errno
import os
from threading import Lock
from typing import Self

from ..._tonio import TcpIdle, TcpLease, _accept_tcp_batch
from .. import sleep
from ..io import register
from .owned import OwnedListener


__all__ = ['NativeIdlePool', 'TcpLease', 'accept_batch', 'recv', 'send_all']


async def accept_batch(listener: OwnedListener, limit: int = 64) -> list[TcpLease]:
    """Wait for at least one client. The caller owns every returned stream."""
    with listener._lock:
        if listener._reading:
            raise RuntimeError('another accept is in progress')
        listener._reading = True
    try:
        while True:
            with listener._lock:
                fd = listener._socket().fileno()
                if (io := listener._io) is None:
                    io = listener._io = register(fd)
                # Consume before accepting. An edge after this point survives
                # until the arm below, so an empty queue costs one accept4.
                io.consume_r()
                children, status = _accept_tcp_batch(fd, limit)
            if children:
                return children
            if status == errno.EAGAIN:
                if (waiter := io.arm_r()) is not None:
                    await waiter
            elif status:
                raise OSError(status, os.strerror(status))
            else:
                await sleep(0)
    finally:
        with listener._lock:
            listener._reading = False


async def _wait(stream: TcpLease, writing: bool) -> None:
    waiter = stream._arm(writing)
    if waiter is not None:
        await waiter
    stream._consume(writing)


async def recv(stream: TcpLease, size: int) -> bytes:
    """Read up to size bytes. A short read is normal. Empty bytes mean EOF."""
    stream._begin(False)
    try:
        while True:
            try:
                return stream._read(size)
            except BlockingIOError:
                pass
            await _wait(stream, False)
    finally:
        stream._end(False)


async def send_all(stream: TcpLease, data: bytes) -> None:
    """Write the full buffer. Cancellation can leave a prefix on the wire."""
    stream._begin(True)
    try:
        offset = 0
        while offset < len(data):
            try:
                sent = stream._write(data, offset)
            except BlockingIOError:
                await _wait(stream, True)
                continue
            if not sent:
                raise BrokenPipeError('socket send made no progress')
            offset += sent
    finally:
        stream._end(True)


class NativeIdlePool:
    """One collector. Every successful park permanently invalidates the old lease."""

    def __init__(self, capacity: int) -> None:
        self._pool = TcpIdle(capacity)
        self._collector = Lock()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        self._pool.close()

    def try_park(self, stream: TcpLease) -> bool:
        return self._pool.try_park(stream)

    async def ready(self, limit: int = 64) -> list[TcpLease]:
        if not self._collector.acquire(blocking=False):
            raise RuntimeError('another collector is already waiting')
        try:
            while True:
                if batch := self._pool._drain(limit):
                    return batch
                if (waiter := self._pool._arm()) is not None:
                    await waiter
        finally:
            self._collector.release()
