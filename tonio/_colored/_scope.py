from collections.abc import Awaitable, Callable
from types import CoroutineType, TracebackType
from typing import Self

from .._tonio import CancelledError, Event, PyAsyncGenScope as _Scope, Waiter, get_runtime


class Scope(_Scope):
    def spawn(
        self,
        coro: Awaitable[object],
        *,
        on_error: Callable[[BaseException], None] | None = None,
        on_done: Callable[[], None] | None = None,
    ) -> None:
        # on_done runs once the child has finished or been cancelled, before the scope counts it as joined.
        async def wrapper(event: Event, waiter: Waiter) -> None:
            started = False
            try:
                await waiter
                # The first resume may already have been queued when cancel() ran.
                if not self._cancelled:
                    started = True
                    await coro
            except CancelledError:
                pass
            except BaseException as exc:
                if on_error is None:
                    raise
                on_error(exc)
            finally:
                try:
                    if not started and isinstance(coro, CoroutineType):
                        coro.close()
                finally:
                    try:
                        if on_done is not None:
                            on_done()
                    finally:
                        event.set()

        if (wrapped_coro := self._track(wrapper)) is not None:
            get_runtime()._spawn_pyasyncgen(wrapped_coro)
        else:
            if isinstance(coro, CoroutineType):
                coro.close()
            if on_done is not None:
                on_done()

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
