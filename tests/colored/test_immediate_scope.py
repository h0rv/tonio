import inspect

import pytest

import tonio.colored as t


def test_cancel_before_exit_is_immediate_and_terminal(run):
    started, done, never = t.Event(), t.Event(), t.Event()
    seen = []

    async def child():
        started.set()
        try:
            try:
                await never.wait(1)
            except t.exceptions.CancelledError:
                seen.append('cancelled')
            async with t.scope(immediate=True):
                pass
            try:
                await never.wait(1)
            except t.exceptions.CancelledError:
                seen.append('cancelled')
        finally:
            done.set()

    async def main():
        async with t.scope(cancel_on_exc=True, immediate=True) as scope:
            scope.spawn(child())
            await started.wait()
            assert scope.cancel()
            assert not scope.cancel()
            await done.wait(1)
            assert done.is_set()

    run(main())
    assert seen == ['cancelled', 'cancelled']


def test_child_can_cancel_sibling_during_join(run, monkeypatch):
    scope = t.scope(immediate=True)
    started, joining, never = t.Event(), t.Event(), t.Event()
    seen = []
    exit_scope = scope._exit

    def begin_join():
        # Don't release the cancelling child until the join has taken its snapshot.
        waiter = exit_scope()
        joining.set()
        return waiter

    monkeypatch.setattr(scope, '_exit', begin_join)

    async def child():
        started.set()
        try:
            await never.wait(1)
            seen.append('resumed')
        except t.exceptions.CancelledError:
            seen.append('cancelled')
        finally:
            seen.append('cleaned up')

    async def cancel():
        await joining.wait()
        scope.cancel()

    async def main():
        async with scope:
            scope.spawn(child())
            scope.spawn(cancel())
            await started.wait()
        seen.append('joined')

    run(main())
    assert seen == ['cancelled', 'cleaned up', 'joined']


def test_cancel_on_exc_joins_cleanup(run):
    started, never = t.Event(), t.Event()
    seen = []

    async def child():
        started.set()
        try:
            await never.wait(1)
            seen.append('resumed')
        finally:
            seen.append('cleaned up')

    async def main():
        with pytest.raises(ValueError, match='body'):
            async with t.scope(cancel_on_exc=True, immediate=True) as scope:
                scope.spawn(child())
                await started.wait()
                raise ValueError('body')
        seen.append('joined')

    run(main())
    assert seen == ['cleaned up', 'joined']


@pytest.mark.tonio
async def test_parent_cancels_nested_join_and_waits_for_cleanup() -> None:
    started = t.Event()
    order: list[str] = []

    async def child() -> None:
        try:
            started.set()
            await t.sleep(2)
            order.append('unexpected completion')
        finally:
            order.append('child')

    async def parent() -> None:
        try:
            async with t.scope(immediate=True) as inner:
                inner.spawn(child())
        finally:
            order.append('parent')

    async with t.scope(immediate=True) as outer:
        outer.spawn(parent())
        await started.wait()
        outer.cancel()
    assert order == ['child', 'parent']


@pytest.mark.tonio
async def test_sweeping_completed_children_preserves_live_checkpoints() -> None:
    started, cleaned, never = t.Event(), t.Event(), t.Event()

    async def long_lived() -> None:
        try:
            started.set()
            await never.wait()
        finally:
            cleaned.set()

    async def complete(done: t.Event) -> None:
        done.set()

    async with t.scope(immediate=True) as scope:
        scope.spawn(long_lived())
        await started.wait()
        for _ in range(256):
            done = t.Event()
            scope.spawn(complete(done))
            await done.wait()
        assert not cleaned.is_set()
        scope.cancel()
    assert cleaned.is_set()


def test_cancel_closes_unstarted_coroutines(run, monkeypatch):
    scope = t.scope(immediate=True)
    track = scope._track
    seen = []

    def cancel_during_tracking(wrapper):
        def factory(event, waiter):
            scope.cancel()
            return wrapper(event, waiter)

        return track(factory)

    monkeypatch.setattr(scope, '_track', cancel_during_tracking)

    async def child():
        seen.append('started')

    async def main():
        tracked, late = child(), child()
        async with scope:
            scope.spawn(tracked)
            scope.spawn(late)
        assert inspect.getcoroutinestate(tracked) == inspect.CORO_CLOSED
        assert inspect.getcoroutinestate(late) == inspect.CORO_CLOSED

    run(main())
    assert not seen
