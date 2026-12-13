"""Linux io_uring streams. Run the pump and all socket owners on one TonIO worker."""

import errno
import os
from collections import deque
from socket import socket

import tonio.colored as t
from tonio._tonio import UringTransport, get_runtime


_BATCH = 256
# Leave space for completions already in flight when we pause a multishot.
_ACCEPT_PAUSE = 128
_ACCEPT_LIMIT = 512
_READ_PAUSE = 64 * 1024
_READ_LIMIT = 1024 * 1024


def _error(result: int) -> OSError:
    return OSError(-result, os.strerror(-result))


class Ring:
    """Run pump() once. Keep borrowed listening sockets open until close() returns."""

    def __init__(self) -> None:
        runtime = get_runtime()
        if t.worker_kind() != 'async' or runtime._io_backend != 'mio' or runtime._async_workers != 1:
            raise RuntimeError('Ring requires a single TonIO async worker with the Mio backend')
        self._ops: dict[int, Listener | Stream] = {}
        self._listeners: list[Listener] = []
        self._streams: set[Stream] = set()
        self._dirty = t.Event()
        self._closed = False
        self._transport = UringTransport()
        try:
            self._poll = t.io.register(self._transport.fileno())
        except BaseException:
            self._transport.close()
            raise

    def listen(self, sock: socket) -> Listener:
        if self._closed:
            raise _error(-errno.EBADF)
        listener = Listener(self, sock)
        self._listeners.append(listener)
        return listener

    def _queue(self, op: int, owner: Listener | Stream) -> int:
        self._ops[op] = owner
        self._dirty.set()
        return op

    def _cancel(self, op: int) -> None:
        self._transport.cancel(op)
        self._dirty.set()

    def _reap(self) -> int:
        batch = self._transport.drain(_BATCH)
        pending = iter(batch)
        try:
            for op, result, data, more in pending:
                owner = self._ops[op] if more else self._ops.pop(op)
                owner._complete(op, result, data, more)
        except BaseException:
            # Rust no longer owns any accept in this batch, even on a dispatch failure.
            for op, result, _, _ in pending:
                if result >= 0 and isinstance(self._ops.get(op), Listener):
                    os.close(result)
            raise
        return len(batch)

    async def pump(self) -> None:
        runtime = get_runtime()
        resume = t.Event()
        try:
            while not self._closed:
                if self._dirty.clear():
                    self._transport.flush()
                if self._reap():
                    # Local wakeups are LIFO. Put the pump behind all owners we
                    # just woke so they can queue a batch before the next flush.
                    # Drain again without waiting for another edge on the ring.
                    resume.clear()
                    runtime._defer_event(resume)
                    await resume.wait()
                    continue
                if (waiter := self._poll.arm_r()) is not None:
                    # One wakeup submits all work queued by owners, even on an idle ring.
                    await (waiter | self._dirty.wait())
                self._poll.consume_r()
        finally:
            self.close()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._dirty.set()
        try:
            self._poll.close()
        finally:
            # Stop all kernel access before releasing descriptors to the process.
            try:
                self._transport.close()
            finally:
                self._ops.clear()
                for listener in self._listeners:
                    listener._close()
                self._listeners.clear()
                while self._streams:
                    self._streams.pop().close()


class Listener:
    """Single consumer of a bounded queue of accepted descriptors."""

    __slots__ = ('_op', '_paused', '_pending', '_ready', '_ring', '_sock')

    def __init__(self, ring: Ring, sock: socket) -> None:
        self._ring = ring
        self._sock = sock
        self._pending: deque[int] = deque()
        self._ready = t.Event()
        self._op: int | None = None
        self._paused = False

    def _complete(self, op: int, result: int, data: bytes | None, more: bool) -> None:
        if not more:
            self._op = None
            self._paused = False
        if len(self._pending) == _ACCEPT_LIMIT:
            if result >= 0:
                os.close(result)
        elif result not in (-errno.ECANCELED, -errno.ECONNABORTED):
            self._pending.append(result)
            if more and not self._paused and (result < 0 or len(self._pending) >= _ACCEPT_PAUSE):
                self._ring._cancel(op)
                self._paused = True
        self._ready.set()

    async def accept(self) -> Stream:
        while not self._pending:
            if self._ring._closed:
                raise _error(-errno.EBADF)
            if self._op is None:
                self._op = self._ring._queue(self._ring._transport.listen(self._sock.fileno()), self)
            self._ready.clear()
            await self._ready.wait()
        fd = self._pending.popleft()
        if fd < 0:
            raise _error(fd)
        try:
            return Stream(self._ring, fd)
        except BaseException:
            os.close(fd)
            raise

    def _close(self) -> None:
        self._ready.set()
        while self._pending:
            if (fd := self._pending.popleft()) >= 0:
                os.close(fd)


class Stream:
    """One coroutine owns the stream. send() reports the actual, possibly short, count."""

    __slots__ = (
        '_buffered',
        '_chunks',
        '_end',
        '_fd',
        '_paused',
        '_ready',
        '_receive',
        '_ring',
        '_send',
        '_sent',
        '_waiting',
    )

    def __init__(self, ring: Ring, fd: int) -> None:
        self._ring = ring
        self._fd = fd
        self._ready = t.Event()
        self._waiting = False
        self._receive: int | None = None
        self._paused = False
        self._chunks: deque[bytes] = deque()
        self._buffered = 0
        self._end: int | None = None
        self._send: int | None = None
        self._sent = 0
        ring._streams.add(self)

    def _complete(self, op: int, result: int, data: bytes | None, more: bool) -> None:
        if self._fd < 0:
            return
        if op == self._send:
            self._sent = result
            self._send = None
            self._ready.set()
            return
        if not more:
            self._receive = None
            self._paused = False
        if self._end is not None:
            return
        if result > 0:
            assert data is not None
            if self._buffered + result > _READ_LIMIT:
                # Never present a stream with a hole if the peer outruns cancellation.
                self._end = -errno.ENOBUFS
            else:
                self._chunks.append(data)
                self._buffered += result
        elif result not in (-errno.ENOBUFS, -errno.ECANCELED):
            self._end = result
        if more and not self._paused and (self._buffered >= _READ_PAUSE or self._end is not None):
            self._ring._cancel(op)
            self._paused = True
        if self._waiting and self._send is None:
            self._ready.set()

    def _check_owner(self) -> None:
        if self._fd < 0:
            raise _error(-errno.EBADF)
        if self._waiting:
            raise RuntimeError('concurrent I/O on a single-owner stream')

    async def recv(self, size: int, /) -> bytes:
        self._check_owner()
        if size < 0:
            raise ValueError('negative receive size')
        if size == 0:
            return b''
        while not self._chunks:
            if self._end is not None:
                if self._end == 0:
                    return b''
                raise _error(self._end)
            # Reissue only after a terminal CQE and after draining earlier bytes.
            if self._receive is None:
                self._receive = self._ring._queue(self._ring._transport.receive(self._fd), self)
            self._waiting = True
            self._ready.clear()
            try:
                await self._ready.wait()
            finally:
                self._waiting = False
            if self._fd < 0:
                raise _error(-errno.EBADF)
        data = self._chunks.popleft()
        if len(data) > size:
            self._chunks.appendleft(data[size:])
            data = data[:size]
        self._buffered -= len(data)
        return data

    async def send(self, data: bytes, /) -> int:
        self._check_owner()
        if not data:
            return 0
        self._send = self._ring._queue(self._ring._transport.send(self._fd, data), self)
        self._waiting = True
        self._ready.clear()
        try:
            await self._ready.wait()
        except BaseException:
            # The caller cannot know how much was sent after cancellation.
            self.close()
            raise
        finally:
            self._waiting = False
        if self._fd < 0:
            raise _error(-errno.EBADF)
        if self._sent < 0:
            raise _error(self._sent)
        return self._sent

    def close(self) -> None:
        if self._fd < 0:
            return
        fd, self._fd = self._fd, -1
        self._ring._streams.discard(self)
        self._ready.set()
        self._chunks.clear()
        try:
            if not self._ring._closed:
                # cancel submits queued adds before the descriptor can be reused.
                if self._receive is not None and not self._paused:
                    self._ring._cancel(self._receive)
                if self._send is not None:
                    self._ring._cancel(self._send)
        except BaseException:
            self._ring.close()
            raise
        finally:
            os.close(fd)
