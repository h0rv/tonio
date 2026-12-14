"""Exclusive TCP endpoints. One reader and one writer may run concurrently."""

import errno
import socket
import sys
from contextlib import ExitStack
from threading import Lock
from types import TracebackType
from typing import Never, Self

import tonio.colored as t


__all__ = ['OwnedListener', 'OwnedStream', 'open_owned_listeners']


class _Endpoint:
    __slots__ = ('_io', '_lock', '_reading', '_sock', '_writing')

    _sock: socket.socket | None
    _io: t.io.ScheduledIO | None
    _lock: Lock
    _reading: bool
    _writing: bool

    def __new__(cls) -> Never:
        raise TypeError('use open_owned_listeners() or accept()')

    @classmethod
    def _from_socket(cls, sock: socket.socket) -> Self:
        """Adopt an exclusively owned nonblocking socket, even on failure."""
        try:
            if sock.getblocking():
                raise ValueError('expected a nonblocking socket')
            lock = Lock()
            self = object.__new__(cls)
            self._lock = lock
            self._sock = sock
            self._io = None
            self._reading = self._writing = False
            return self
        except BaseException:
            sock.close()
            raise

    # Caller holds _lock for the entire syscall, not just this check. Otherwise
    # close or transfer could recycle the descriptor while the syscall runs.
    def _socket(self) -> socket.socket:
        if self._sock is None:
            raise OSError(errno.EBADF, 'endpoint is closed')
        return self._sock

    def _release(self) -> socket.socket:
        sock = self._socket()
        self._sock = None
        if self._io is not None:
            io, self._io = self._io, None
            try:
                io.close()  # Deregister and wake both directions before fd reuse.
            except BaseException:
                sock.close()
                raise
        return sock

    def __del__(self) -> None:
        if self._sock is not None:
            self.close()

    def close(self) -> None:
        with self._lock:
            if self._sock is not None:
                self._release().close()

    async def _wait(self, *, writing: bool = False) -> None:
        with self._lock:
            if self._io is None:
                self._io = t.io.register(self._socket().fileno())
            io = self._io
            waiter = io.arm_w() if writing else io.arm_r()

        # Arm before consuming: an edge since EAGAIN must force a retry.
        # A cancelled waiter can be replaced by the next arm in its direction.
        if waiter is not None:
            await waiter
        with self._lock:
            self._socket()
            if writing:
                io.consume_w()
            else:
                io.consume_r()
        if waiter is None:
            # Cached readiness can be stale. Never spin on immediate arms.
            await t.yield_now()

    def _begin_read(self) -> None:
        with self._lock:
            if self._reading:
                raise RuntimeError('another read or accept is in progress')
            self._reading = True

    def _end_read(self) -> None:
        with self._lock:
            self._reading = False


class OwnedStream(_Endpoint):
    """An accepted connection. Cancelling send_all may leave a prefix sent."""

    __slots__ = ()

    def __enter__(self) -> Self:
        with self._lock:
            self._socket()
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self.close()

    def _take_socket(self) -> socket.socket:
        """Move a quiescent connection out, permanently invalidating this stream."""
        with self._lock:
            if self._reading or self._writing:
                raise RuntimeError('cannot transfer a busy stream')
            return self._release()

    async def recv(self, size: int) -> bytes:
        if size <= 0:
            raise ValueError('size must be positive')
        self._begin_read()
        try:
            while True:
                with self._lock:
                    try:
                        return self._socket().recv(size)
                    except BlockingIOError:
                        pass
                await self._wait()
        finally:
            self._end_read()

    async def send_all(self, data: bytes, *parts: bytes) -> None:
        with self._lock:
            self._socket()
            if self._writing:
                raise RuntimeError('another write is in progress')
            self._writing = True
        try:
            if not parts:
                if not data:
                    return
                with self._lock:
                    try:
                        written = self._socket().send(data)
                    except BlockingIOError:
                        written = None
                if written == len(data):
                    return
                if written is None:
                    await self._wait(writing=True)
                elif written == 0:
                    raise BrokenPipeError(errno.EPIPE, 'socket send made no progress')
                else:
                    await self._send_remaining([memoryview(data)[written:]])
                    return
            await self._send_remaining([part for part in (data, *parts) if part])
        finally:
            with self._lock:
                self._writing = False

    async def _send_remaining(self, buffers: list[bytes | memoryview]) -> None:
        # POSIX guarantees at least 16 iovecs. Slice views only on short writes.
        start = 0
        while start < len(buffers):
            with self._lock:
                sock = self._socket()
                try:
                    if sys.platform == 'win32' or start + 1 == len(buffers):
                        sent = sock.send(buffers[start])
                    else:
                        sent = sock.sendmsg(buffers[start : start + 16])
                except BlockingIOError:
                    sent = None
            if sent is None:
                await self._wait(writing=True)
                continue
            if not sent:
                raise BrokenPipeError(errno.EPIPE, 'socket send made no progress')
            while sent and sent >= len(buffers[start]):
                sent -= len(buffers[start])
                start += 1
            if sent:
                buffers[start] = memoryview(buffers[start])[sent:]


class OwnedListener(_Endpoint):
    __slots__ = ()

    @property
    def port(self) -> int:
        with self._lock:
            return self._socket().getsockname()[1]

    async def accept(self) -> OwnedStream:
        self._begin_read()
        try:
            while True:
                try:
                    with self._lock:
                        sock, _ = self._socket().accept()
                except BlockingIOError:
                    await self._wait()
                except ConnectionAbortedError:
                    await t.yield_now()
                else:
                    try:
                        sock.setblocking(False)
                        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                    except BaseException:
                        sock.close()
                        raise
                    return OwnedStream._from_socket(sock)
        finally:
            self._end_read()


async def open_owned_listeners(port: int, *, host: str) -> list[OwnedListener]:
    """Listen on each distinct TCP address, sharing one port even for port zero."""
    if not 0 <= port <= 65535:
        raise OverflowError('port must be in 0..65535')
    addresses = await t.spawn_blocking(socket.getaddrinfo, host, port, 0, socket.SOCK_STREAM, 0, socket.AI_PASSIVE)
    listeners: list[OwnedListener] = []
    with ExitStack() as cleanup:
        for family, kind, proto, _, address in dict.fromkeys(addresses):
            try:
                sock = socket.socket(family, kind, proto)
            except OSError as exc:
                if exc.errno == errno.EAFNOSUPPORT:
                    continue
                raise
            cleanup.callback(sock.close)
            sock.setblocking(False)
            if sys.platform != 'win32':
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            if family == socket.AF_INET6:
                sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
            sock.bind((address[0], port, *address[2:]))
            sock.listen(4096)
            listener = OwnedListener._from_socket(sock)
            listeners.append(listener)
            if port == 0:
                port = listener.port
        if not listeners:
            raise OSError(errno.EAFNOSUPPORT, 'no supported TCP address')
        cleanup.pop_all()
    return listeners
