"""Linux one-shot readiness for idle, exclusively owned TCP streams."""

import select
from threading import Lock
from typing import Never, Self

from ..io import register
from .owned import OwnedStream


_READ = select.EPOLLIN | select.EPOLLRDHUP | select.EPOLLONESHOT


class IdlePool:
    """Park connected streams without keeping a waiting coroutine per socket.

    Use as a context manager inside the runtime. Producers can park concurrently,
    but only one task may collect batches. A batch transfers ownership to the
    caller. Closing the pool never closes streams already returned to a caller.
    """

    def __init__(self, capacity: int) -> None:
        if capacity < 1:
            raise ValueError('capacity must be positive')
        self._capacity = capacity
        self._lock = Lock()
        self._waiting = False
        self._parked: dict[int, OwnedStream] = {}
        self._poll = select.epoll()
        try:
            self._io = register(self._poll.fileno())
        except BaseException:
            self._poll.close()
            raise

    def __copy__(self) -> Never:
        raise TypeError('idle pools cannot be copied')

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _check_open(self) -> None:
        if self._poll.closed:
            raise RuntimeError('idle pool is closed')

    def try_park(self, stream: OwnedStream) -> bool:
        """Return False if full, leaving the stream untouched.

        Otherwise consume the stream. If kernel registration fails after the
        move, close the socket and propagate the error rather than orphaning it.
        """
        with self._lock:
            self._check_open()
            if len(self._parked) >= self._capacity:
                return False
            owner = stream._move_to_pool()
            try:
                # Only this pool can access the new owner until collection.
                fd = owner._socket().fileno()
                if stream._watched:
                    try:
                        self._poll.modify(fd, _READ)
                    except FileNotFoundError:
                        # A stream can move between pools.
                        self._poll.register(fd, _READ)
                else:
                    self._poll.register(fd, _READ)
                self._parked[fd] = owner
            except BaseException:
                owner.close()
                raise
            return True

    def _collect(self, limit: int) -> list[OwnedStream]:
        # Poll and remove under the same lock. No concurrent close or reuse
        # can change what a returned descriptor means before the transfer.
        events = self._poll.poll(0, limit)
        if not events:
            return []
        batch: list[OwnedStream] = []
        try:
            for fd, _ in events:
                batch.append(self._parked.pop(fd))
        except BaseException:
            # The kernel already disabled every watch in this batch.
            for stream in batch:
                stream.close()
            for fd, _ in events:
                if (pending := self._parked.pop(fd, None)) is not None:
                    pending.close()
            raise
        return batch

    async def ready(self, limit: int = 64) -> list[OwnedStream]:
        """Wait for up to limit readable streams, including EOF and errors."""
        if not 1 <= limit <= 256:
            raise ValueError('limit must be in 1..256')
        with self._lock:
            self._check_open()
            if self._waiting:
                raise RuntimeError('another task is already collecting streams')
            # Consume before polling. A new edge after the poll is either
            # cached for arm_r or delivered to its waiter. A full queue can
            # return immediately without reserving a sleeping collector.
            self._io.consume_r()
            if batch := self._collect(limit):
                return batch
            waiter = self._io.arm_r()
            self._waiting = True
        try:
            while True:
                if waiter is not None:
                    await waiter
                with self._lock:
                    self._check_open()
                    self._io.consume_r()
                    if batch := self._collect(limit):
                        return batch
                    waiter = self._io.arm_r()
        finally:
            with self._lock:
                self._waiting = False

    def close(self) -> None:
        """Wake the collector and release only sockets still owned here."""
        with self._lock:
            if self._poll.closed:
                return
            try:
                self._io.close()
            finally:
                self._poll.close()
                parked, self._parked = self._parked, {}
        error: OSError | None = None
        for stream in parked.values():
            try:
                stream.close()
            except OSError as exc:
                error = exc
        if error is not None:
            raise error
