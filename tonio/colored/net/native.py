"""Experimental Linux owned TCP operations on TonIO's existing readiness loop."""

import errno
import os
from threading import Lock
from typing import Self

from ..._tonio import TcpIdle, TcpLease, _accept_tcp_batch, _accept_tcp_one
from .. import io, sleep, yield_now
from .owned import OwnedListener


__all__ = ['NativeIdlePool', 'TcpLease', 'accept_batch', 'accept_one', 'recv', 'send_all']


async def accept_one(listener: OwnedListener) -> TcpLease:
    """Wait for one client. The caller owns the returned stream."""
    reserved = False
    pending: io.ScheduledIO | None = None
    try:
        while True:
            with listener._lock:
                if not reserved and listener._reading:
                    raise RuntimeError('another accept is in progress')
                sock = listener._socket()
                if pending is not None:
                    pending.consume_r()
                    pending = None
                result = _accept_tcp_one(sock)
                if isinstance(result, TcpLease):
                    if reserved:
                        listener._reading = reserved = False
                    return result

                # Arm before consuming, as in _Endpoint._wait. Fold arming into
                # the syscall lock and consumption into the retry lock.
                waiter = None
                if result == errno.EAGAIN:
                    if listener._io is None:
                        listener._io = io.register(sock.fileno())
                    waiter = listener._io.arm_r()
                    if waiter is None:
                        listener._io.consume_r()
                    else:
                        pending = listener._io
                elif result:
                    raise OSError(result, os.strerror(result))
                listener._reading = reserved = True
            if waiter is not None:
                await waiter
            else:
                # Cached readiness may be stale, or the retry budget ran out.
                await yield_now()
    finally:
        if reserved:
            with listener._lock:
                listener._reading = False


async def accept_batch(listener: OwnedListener, limit: int = 64) -> list[TcpLease]:
    """Wait for at least one client. The caller owns every returned stream."""
    with listener._lock:
        if listener._reading:
            raise RuntimeError('another accept is in progress')
        listener._reading = True
    try:
        while True:
            with listener._lock:
                children, status = _accept_tcp_batch(listener._socket().fileno(), limit)
            if children:
                return children
            if status == errno.EAGAIN:
                await listener._wait()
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
