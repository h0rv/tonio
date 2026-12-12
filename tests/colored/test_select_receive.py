import pytest

import tonio.colored as t
from tonio.colored.sync.channel import channel, select_receive, unbounded


@pytest.mark.tonio
async def test_only_winner_consumes_and_timeout_leaves_no_receiver() -> None:
    a, left = channel(1)
    b, right = unbounded()
    for _ in range(10):
        with pytest.raises(TimeoutError):
            await select_receive(left, right, timeout=0.001)
    await a.send(None)
    b.send(2)
    assert await select_receive(left, right) == (0, None)
    assert await select_receive(left, right) == (1, 2)
    a.close()
    with pytest.raises(BrokenPipeError):
        await select_receive(left, right)


@pytest.mark.tonio
async def test_selection_competes_with_another_receiver() -> None:
    tx, rx = channel(1)
    other, idle = unbounded()
    pair = t.spawn(select_receive(idle, rx, timeout=1), select_receive(rx, idle, timeout=1))
    await t.sleep(0.005)
    await tx.send(1)
    await tx.send(2)
    first, second = await pair
    assert first[0] == 1 and second[0] == 0
    assert {first[1], second[1]} == {1, 2}
    other.close()


@pytest.mark.tonio
async def test_worker_kind_and_deadlock_guard() -> None:
    assert t.worker_kind() == 'async'
    assert await t.spawn_blocking(t.worker_kind) == 'blocking'
    with pytest.raises(RuntimeError, match='coroutine worker'):
        t.block_on(t.yield_now())


def test_non_worker() -> None:
    assert t.worker_kind() is None
