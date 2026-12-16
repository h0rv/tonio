from types import TracebackType
from typing import Self

from .._tonio import CancelledError, PyAsyncGenScope as _Scope, Waiter


class Scope(_Scope):
    async def __aenter__(self) -> Self:
        if not self._incr(0, False):
            raise RuntimeError('Cannot enter the same scope multiple times.')
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        if exc_type is CancelledError:
            self.cancel()
        self._incr(1, exc_type is not None)
        if (waiter := self._exit()) is None:
            return
        try:
            await waiter
        except CancelledError:
            # If our parent cancelled the join, let the children finish their
            # synchronous cleanup before restoring terminal cancellation.
            self.cancel()
            if (pending := self._pending()) is not None:
                cleanup = Waiter.checkpoint()
                await cleanup
                try:
                    await pending
                finally:
                    cleanup.abort()
            raise
        finally:
            self._finish()


def scope(cancel_on_exc: bool = False, *, immediate: bool = False) -> Scope:
    return Scope(cancel_on_exc, immediate=immediate)
