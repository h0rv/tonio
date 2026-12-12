from types import TracebackType

from .._sync import _LockImpl, _SemaphoreImpl
from .._tonio import (
    Barrier as _Barrier,
    CancelledError as _CancelledError,
    Channel as _Channel,
    ChannelReceiver as _ChannelReceiver,
    ChannelSender as _ChannelSender,
    UnboundedChannel as _UnboundedChannel,
    UnboundedChannelReceiver as _UnboundedChannelReceiver,
    UnboundedChannelSender as UnboundedChannelSender,
)


class Lock(_LockImpl):
    async def __aenter__(self):
        if event := self.acquire():
            try:
                await event.waiter(None)
            except _CancelledError:
                if not event.set():
                    self.release()
                raise

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ):
        self.release()


class Semaphore(_SemaphoreImpl):
    async def __aenter__(self):
        if event := self.acquire():
            try:
                await event.waiter(None)
            except _CancelledError:
                if not event.set():
                    self.release()
                raise

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ):
        self.release()


class Barrier(_Barrier):
    async def wait(self) -> int:
        count = self.ack()
        await self._event.waiter(None)
        return count


class ChannelSender[T](_ChannelSender[T]):
    async def send(self, message: T) -> None:
        while (event := self._send_or_wait(message)) is not None:
            await event.waiter(None)


class ChannelReceiver[T](_ChannelReceiver[T]):
    async def receive(self) -> T:
        while True:
            result = self._receive()
            if not result[1]:
                return result[2]
            await result[0].waiter(None)


class UnboundedChannelReceiver[T](_UnboundedChannelReceiver[T]):
    async def receive(self) -> T:
        while True:
            result = self._receive()
            if not result[1]:
                return result[2]
            await result[0].waiter(None)


def channel[T](size: int) -> tuple[ChannelSender[T], ChannelReceiver[T]]:
    if size <= 0:
        raise ValueError('A colored channel needs a positive capacity')
    inner = _Channel(size)
    return ChannelSender(inner), ChannelReceiver(inner)


def unbounded_channel[T]() -> tuple[UnboundedChannelSender[T], UnboundedChannelReceiver[T]]:
    inner = _UnboundedChannel()
    return UnboundedChannelSender(inner), UnboundedChannelReceiver(inner)
