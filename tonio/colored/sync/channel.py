from math import ceil
from time import monotonic
from typing import Protocol

from ..._colored._sync import channel as channel, unbounded_channel as unbounded
from ..._tonio import Event, Waiter, WouldBlock


__all__ = ['channel', 'select_receive', 'unbounded']


class _Receiver[T](Protocol):
    def readable(self) -> Event | None: ...
    def try_receive(self) -> T: ...


async def select_receive[T](*receivers: _Receiver[T], timeout: float | None = None) -> tuple[int, T]:
    """Receive once, in argument order on ties. Only the winning queue is changed."""
    if not receivers:
        raise ValueError('select_receive requires at least one receiver')
    deadline = None if timeout is None else monotonic() + timeout
    while True:
        events: list[Event] = []
        for index, receiver in enumerate(receivers):
            event = receiver.readable()
            if event is None:
                try:
                    return index, receiver.try_receive()
                except WouldBlock:
                    # A competing consumer got the message. Recheck before sleeping.
                    break
            events.append(event)
        else:
            remaining = None if deadline is None else ceil((deadline - monotonic()) * 1_000_000)
            if remaining is not None and remaining <= 0:
                raise TimeoutError
            await Waiter.any(*events, timeout=remaining)
        if deadline is not None and monotonic() >= deadline:
            raise TimeoutError
