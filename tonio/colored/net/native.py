"""Experimental Linux owned TCP operations on TonIO's existing readiness loop."""

import errno
import os
from threading import Lock
from typing import Self

from ..._tonio import TcpIdle, TcpLease, _accept_tcp_batch
from .. import sleep
from .owned import OwnedListener


__all__ = ['NativeIdlePool', 'NativeStream', 'TcpLease', 'accept_batch', 'accept_stream', 'recv', 'send_all']


async def accept_batch(listener: OwnedListener, limit: int = 64, *, nodelay: bool = True) -> list[TcpLease]:
    """Wait for at least one client. The caller owns every returned stream."""
    with listener._lock:
        if listener._reading:
            raise RuntimeError('another accept is in progress')
        listener._reading = True
    try:
        while True:
            with listener._lock:
                children, status = _accept_tcp_batch(listener._socket().fileno(), limit, nodelay)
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


class NativeStream:
    """An owned TCP stream. One reader and one writer may run concurrently."""

    __slots__ = ('_lease',)

    def __init__(self, lease: TcpLease) -> None:
        self._lease = lease

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        self._lease.close()

    async def recv(self, size: int) -> bytes:
        """Read up to size bytes. Empty bytes mean EOF."""
        if size <= 0:
            raise ValueError('size must be positive')
        try:
            return self._lease.recv_nowait(size)
        except BlockingIOError:
            pass
        return await recv(self._lease, size)

    async def send_all(self, data: bytes, *parts: bytes) -> None:
        """Send in order. Cancellation can leave a prefix on the wire."""
        lease = self._lease
        # Reserve before the first syscall: even a short write must not let
        # another writer or an idle transfer interleave with the remainder.
        lease._begin(True)
        try:
            index = offset = 0
            while True:
                second = parts[index] if index < len(parts) else None
                if offset < len(data) or second:
                    try:
                        sent = lease._write(data, offset, second)
                    except BlockingIOError:
                        await _wait(lease, True)
                        continue
                    if not sent:
                        raise BrokenPipeError(errno.EPIPE, 'socket send made no progress')
                    offset += sent
                    if offset < len(data):
                        continue
                if second is None:
                    return
                offset -= len(data)
                data = second
                index += 1
        finally:
            lease._end(True)


async def accept_stream(listener: OwnedListener, *, nodelay: bool = True) -> NativeStream:
    """Accept exactly one connection without taking ownership of the listener."""
    (lease,) = await accept_batch(listener, 1, nodelay=nodelay)
    try:
        return NativeStream(lease)
    except BaseException:
        lease.close()
        raise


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

    def try_park_stream(self, stream: NativeStream) -> bool:
        """On success the old stream can no longer access the connection."""
        return self.try_park(stream._lease)

    async def ready_streams(self, limit: int = 64) -> list[NativeStream]:
        leases = await self.ready(limit)
        try:
            return [NativeStream(lease) for lease in leases]
        except BaseException:
            for lease in leases:
                lease.close()
            raise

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
