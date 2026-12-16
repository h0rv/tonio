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

    async def _wait(self, *, writing: bool = False, after_eagain: bool = False) -> bool:
        with self._lock:
            if self._io is None:
                self._io = t.io.register(self._socket().fileno())
            io = self._io
            waiter = io.arm_w() if writing else io.arm_r()

        # Arm before consuming: an edge since EAGAIN must force a retry.
        # A cancelled waiter can be replaced by the next arm in its direction.
        if waiter is not None:
            await waiter
        wiped = False
        with self._lock:
            self._socket()
            if writing:
                io.consume_w()
            elif waiter is None and after_eagain:
                io.consume_r()
                wiped = True
            else:
                # Keep a close or error edge: a short read does not report it, and the
                # next recv skips its syscall after a short read.
                io.consume_readable()
        if waiter is None:
            # Cached readiness can be stale. Never spin on immediate arms.
            await t.yield_now()
        return wiped


class OwnedStream(_Endpoint):
    """An accepted connection. Cancelling send_all may leave a prefix sent."""

    __slots__ = ('_drained', '_watched', 'disconnected')
    _drained: bool
    disconnected: bool
    _watched: bool

    @classmethod
    def _from_socket(cls, sock: socket.socket) -> Self:
        stream = super()._from_socket(sock)
        stream._drained = False
        stream._watched = False
        stream.disconnected = False
        return stream

    def __enter__(self) -> Self:
        with self._lock:
            self._socket()
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self.close()

    def _move_to_pool(self) -> OwnedStream:
        """Keep the socket's lock but never reuse a reference visible to callers."""
        with self._lock:
            if self._reading or self._writing:
                raise RuntimeError('cannot transfer a busy stream')
            owner = object.__new__(OwnedStream)
            owner._sock = None
            owner._lock = self._lock
            owner._io = None
            owner._reading = owner._writing = False
            owner._drained = False
            owner.disconnected = False
            owner._watched = True
            owner._sock = self._release()
            return owner

    def recv_nowait(self, size: int) -> bytes:
        """Read once without waiting. BlockingIOError means no data yet."""
        if size <= 0:
            raise ValueError('size must be positive')
        with self._lock:
            if self._reading:
                raise RuntimeError('another read is in progress')
            return self._socket().recv(size)

    def send_nowait(self, data: bytes, *parts: bytes) -> int:
        """Try one write. Return the prefix length or raise BlockingIOError."""
        with self._lock:
            if self._writing:
                raise RuntimeError('another write is in progress')
            sock = self._socket()
            if not parts:
                return sock.send(data)
            if sys.platform != 'win32':
                if len(parts) <= 15:
                    return sock.sendmsg((data, *parts))
                buffers = (data, *parts)
                for start in range(0, len(buffers), 16):
                    batch = buffers[start : start + 16]
                    if any(batch):
                        return sock.sendmsg(batch)
                return 0
            for part in (data, *parts):
                if part:
                    return sock.send(part)
            return 0

    async def recv(self, size: int = 65536) -> bytes:
        if size <= 0:
            raise ValueError('size must be positive')
        try:
            # A successful syscall never suspends. The lock alone reserves this
            # direction until we actually need to wait outside it.
            with self._lock:
                if self._reading:
                    raise RuntimeError('another read is in progress')
                # A short read emptied the socket buffer. Wait for the next edge
                # instead of paying for a read that can only say "try again".
                tried = not self._drained
                if tried:
                    try:
                        data = self._socket().recv(size)
                        self._drained = 0 < len(data) < size
                        return data
                    except BlockingIOError:
                        pass
                self._reading = True
            try:
                while True:
                    wiped = await self._wait(after_eagain=tried)
                    with self._lock:
                        try:
                            data = self._socket().recv(size)
                            self._drained = not wiped and 0 < len(data) < size
                            return data
                        except BlockingIOError:
                            tried = True
            finally:
                with self._lock:
                    self._reading = False
        except ConnectionError:
            self.disconnected = True
            raise

    async def send_all(self, data: bytes, *parts: bytes) -> None:
        try:
            with self._lock:
                sock = self._socket()
                if self._writing:
                    raise RuntimeError('another write is in progress')
                if not data and not any(parts):
                    return
                try:
                    if not parts:
                        written = sock.send(data)
                        if written == len(data):
                            return
                        if not written:
                            raise BrokenPipeError(errno.EPIPE, 'socket send made no progress')
                    elif sys.platform != 'win32' and len(parts) == 1:
                        written = sock.sendmsg((data, parts[0]))
                        if written == len(data) + len(parts[0]):
                            return
                        if not written:
                            raise BrokenPipeError(errno.EPIPE, 'socket send made no progress')
                    else:
                        written = 0
                except BlockingIOError:
                    written = None
                self._writing = True
            try:
                if written is None:
                    await self._wait(writing=True)
                    written = 0
                buffers: list[bytes | memoryview] = []
                for part in (data, *parts):
                    if written >= len(part):
                        written -= len(part)
                    else:
                        buffers.append(memoryview(part)[written:] if written else part)
                        written = 0
                await self._send_remaining(buffers)
            finally:
                with self._lock:
                    self._writing = False
        except ConnectionError:
            self.disconnected = True
            raise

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
        waiting = False
        try:
            while True:
                with self._lock:
                    if not waiting and self._reading:
                        raise RuntimeError('another accept is in progress')
                    try:
                        sock, _ = self._socket().accept()
                        break
                    except BlockingIOError:
                        aborted = False
                    except ConnectionAbortedError:
                        aborted = True
                    self._reading = waiting = True
                if aborted:
                    await t.yield_now()
                else:
                    await self._wait(after_eagain=True)
        finally:
            if waiting:
                with self._lock:
                    self._reading = False
        try:
            sock.setblocking(False)
            if sys.platform != 'linux':
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except BaseException:
            sock.close()
            raise
        return OwnedStream._from_socket(sock)


async def bind_listening_sockets(port: int, *, host: str) -> list[socket.socket]:
    """Bind a nonblocking listening socket per distinct TCP address, sharing one port even for port zero."""
    if not 0 <= port <= 65535:
        raise OverflowError('port must be in 0..65535')
    addresses = await t.spawn_blocking(socket.getaddrinfo, host, port, 0, socket.SOCK_STREAM, 0, socket.AI_PASSIVE)
    sockets: list[socket.socket] = []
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
            # Accepted sockets inherit this on Linux. No call per connection.
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sock.listen(4096)
            sockets.append(sock)
            if port == 0:
                port = sock.getsockname()[1]
        if not sockets:
            raise OSError(errno.EAFNOSUPPORT, 'no supported TCP address')
        cleanup.pop_all()
    return sockets


async def open_owned_listeners(port: int, *, host: str) -> list[OwnedListener]:
    """Listen on each distinct TCP address, sharing one port even for port zero."""
    sockets = await bind_listening_sockets(port, host=host)
    with ExitStack() as cleanup:
        for sock in sockets:
            cleanup.callback(sock.close)
        listeners = [OwnedListener._from_socket(sock) for sock in sockets]
        cleanup.pop_all()
    return listeners
