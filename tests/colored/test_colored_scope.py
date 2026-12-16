import contextlib
import time

import pytest

import tonio.colored as tonio


def test_scope_cancel(run):
    enter = []
    exit = []
    g1, g2, b1, b2, e1, e2 = (tonio.Event() for _ in range(6))

    async def _child(idx, g, b, e):
        enter.append(idx)
        b.set()
        try:
            await g.wait()
            exit.append(idx)
        finally:
            e.set()

    async def _run():
        async with tonio.scope() as scope:
            scope.spawn(_child(1, g1, b1, e1))
            scope.spawn(_child(2, g2, b2, e2))
            await b2.wait()
            g1.set()
            await e1.wait()
            scope.cancel()

        await e2.wait()

    run(_run())

    assert set(enter) == {1, 2}
    assert set(exit) == {1}


def test_scope_cancel_on_exc(run):
    enter = []
    exit = []
    g1, g2, b1, b2, e1, e2 = (tonio.Event() for _ in range(6))

    async def _child(idx, g, b, e):
        enter.append(idx)
        b.set()
        try:
            await g.wait()
            exit.append(idx)
        finally:
            e.set()

    async def _run():
        with contextlib.suppress(RuntimeError):
            async with tonio.scope(cancel_on_exc=True) as scope:
                scope.spawn(_child(1, g1, b1, e1))
                scope.spawn(_child(2, g2, b2, e2))
                await b2.wait()
                g1.set()
                await e1.wait()
                raise RuntimeError

        await e2.wait()

    run(_run())

    assert set(enter) == {1, 2}
    assert set(exit) == {1}


def test_scope_cancel_takes_effect_on_exit(run):
    enter = []
    exit = []
    g, b, e = (tonio.Event() for _ in range(3))

    async def _child():
        enter.append(1)
        b.set()
        try:
            await g.wait()
            exit.append(1)
        finally:
            e.set()

    async def _run():
        async with tonio.scope() as scope:
            scope.cancel()
            scope.spawn(_child())
            await b.wait()

        await e.wait()

    run(_run())

    assert set(enter) == {1}
    assert not exit


@pytest.mark.parametrize('attempt', range(25))
def test_scope_exit_after_cancel_waits_for_the_children_to_finish(run, attempt):
    finished = []

    async def _child(started):
        started.set()
        try:
            await tonio.Event().wait()
        finally:
            finished.append(1)

    async def _run():
        started = tonio.Event()
        async with tonio.scope() as scope:
            scope.spawn(_child(started))
            await started.wait()
            scope.cancel()
        return len(finished)

    assert run(_run()) == 1


@pytest.mark.parametrize('attempt', range(5))
def test_scope_exit_after_cancel_waits_for_a_child_that_is_still_running(run, attempt):
    steps = []

    async def _child(started):
        started.set()
        time.sleep(0.02)
        steps.append('slept')
        try:
            await tonio.Event().wait()
            steps.append('resumed')
        except tonio.exceptions.CancelledError:
            steps.append('cancelled')
            raise

    async def _run():
        started = tonio.Event()
        async with tonio.scope() as scope:
            scope.spawn(_child(started))
            await started.wait()
            scope.cancel()
        return list(steps)

    assert run(_run()) == ['slept', 'cancelled']


def test_scope_cancellations_are_terminal(run):
    seen = []
    never, started, done = tonio.Event(), tonio.Event(), tonio.Event()

    async def _child():
        started.set()
        try:
            await never.wait()
        except tonio.exceptions.CancelledError:
            seen.append('abort1')
            try:
                await never.wait()
                seen.append('resume')
            except tonio.exceptions.CancelledError:
                seen.append('abort2')
        finally:
            try:
                await never.wait()
                seen.append('resume')
            except tonio.exceptions.CancelledError:
                seen.append('abort3')
            done.set()

    async def _run():
        async with tonio.scope() as scope:
            scope.spawn(_child())
            await started.wait()
            scope.cancel()
        await done.wait(1)

    run(_run())

    assert seen == ['abort1', 'abort2', 'abort3']
    assert done.is_set()


def test_scope_checkpoint_finalize_children(run):
    checkpoint = tonio.Waiter.checkpoint()
    done = tonio.Event()
    seen = []

    async def _probe():
        try:
            await checkpoint
            checkpoint.abort()
            await tonio.sleep(0.001)
            seen.append('resumed')
        except tonio.exceptions.CancelledError:
            seen.append('cancelled')
        finally:
            seen.append('finally')
            done.set()

    async def _run():
        tonio.spawn.without_tracking(_probe())
        await done.wait(1)

    run(_run())

    assert seen == ['cancelled', 'finally']


def test_spawn_hooks_report_failure_and_completion_before_the_join(run):
    events = []

    async def fine():
        await tonio.sleep(0)
        events.append('fine')

    async def broken():
        await tonio.sleep(0)
        raise ValueError('boom')

    async def main():
        async with tonio.scope() as scope:
            scope.spawn(fine(), on_done=lambda: events.append('done-fine'))
            scope.spawn(
                broken(),
                on_error=lambda exc: events.append(f'error-{exc}'),
                on_done=lambda: events.append('done-broken'),
            )
        events.append('joined')

    run(main())
    assert events[-1] == 'joined'
    assert sorted(events[:-1]) == ['done-broken', 'done-fine', 'error-boom', 'fine']
    assert events.index('error-boom') < events.index('done-broken')


def test_spawn_without_on_error_lets_the_failure_escape_after_on_done(run):
    done = []

    async def broken():
        raise ValueError('boom')

    async def main():
        with contextlib.suppress(ValueError):
            async with tonio.scope() as scope:
                scope.spawn(broken(), on_done=lambda: done.append(1))
        assert done == [1]

    run(main())


def test_spawn_hook_runs_once_for_a_cancelled_child_and_for_one_that_never_started(run):
    done = []

    async def wait_forever(event):
        await event.wait()

    async def never_started():
        raise AssertionError('must not run')

    async def main():
        event = tonio.Event()
        async with tonio.scope(immediate=True) as scope:
            scope.spawn(wait_forever(event), on_done=lambda: done.append('waiting'))
            await tonio.sleep(0)
            scope.spawn(never_started(), on_done=lambda: done.append('first'))
            scope.cancel()
            late = never_started()
            scope.spawn(late, on_done=lambda: done.append('late'))
        assert sorted(done) == ['first', 'late', 'waiting']

    run(main())


def test_spawn_accepts_awaitables_that_are_not_coroutines(run):
    seen = []

    class Hand:
        def __await__(self):
            async def inner():
                await tonio.sleep(0)
                seen.append('hand')

            return inner().__await__()

    async def main():
        async with tonio.scope() as scope:
            scope.spawn(Hand())
        assert seen == ['hand']

    run(main())


def test_spawn_child_resumed_with_a_value_then_finishing_is_not_rescheduled(run):
    # A waiter on several events resumes its task with a list. A child that ends right after
    # must stop, not look like a bare yield that gets resumed again and again.
    async def child(first, second, done):
        await tonio.Waiter(first, second)
        done.set()

    async def main():
        first, second, done = tonio.Event(), tonio.Event(), tonio.Event()
        async with tonio.scope() as scope:
            scope.spawn(child(first, second, done))
            await tonio.sleep(0.01)
            first.set()
            second.set()
        assert done.is_set()

    result, completed = run(tonio.time.timeout(main(), 5))
    assert completed
