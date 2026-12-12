import pytest

from tonio._colored._sync import ChannelSender
from tonio.colored import Event, scope, spawn, time
from tonio.colored.sync import channel
from tonio.exceptions import CancelledError, WouldBlock


@pytest.mark.parametrize('bounded', [True, False])
def test_readable_is_shared_and_never_consumes(bounded):
    tx, rx = channel.channel(1) if bounded else channel.unbounded()
    ready = rx.readable()
    assert isinstance(ready, Event)
    assert rx.readable() is ready
    assert not ready.is_set()
    with pytest.raises(WouldBlock):
        rx.try_receive()

    send = tx.try_send if isinstance(tx, ChannelSender) else tx.send
    send(None)
    assert ready.is_set()
    assert rx.readable() is None
    assert rx.try_receive() is None

    next_ready = rx.readable()
    assert next_ready is not None and next_ready is not ready
    assert not next_ready.is_set()
    tx.close()
    assert next_ready.is_set()
    assert rx.readable() is None
    with pytest.raises(BrokenPipeError):
        rx.try_receive()


def test_zero_capacity_cannot_commit_a_colored_send():
    with pytest.raises(ValueError, match='positive capacity'):
        channel.channel(0)


def test_writable_signals_space_and_close():
    tx, rx = channel.channel(1)
    assert tx.writable() is None
    tx.try_send(1)
    ready = tx.writable()
    assert isinstance(ready, Event)
    assert tx.writable() is ready
    with pytest.raises(WouldBlock):
        tx.try_send(2)
    assert not ready.is_set()
    assert rx.try_receive() == 1
    assert ready.is_set()
    assert tx.writable() is None

    tx.try_send(3)
    next_ready = tx.writable()
    assert next_ready is not None and next_ready is not ready
    assert not next_ready.is_set()
    tx.close()
    assert next_ready.is_set()
    assert tx.writable() is None
    with pytest.raises(BrokenPipeError):
        tx.try_send(4)
    assert rx.try_receive() == 3
    with pytest.raises(BrokenPipeError):
        rx.try_receive()


def test_cancelled_sender_does_not_publish(run):
    tx, rx = channel.channel(1)
    tx.try_send('original')
    started = Event()

    async def blocked():
        started.set()
        await tx.send('cancelled')

    async def cancel():
        async with scope() as group:
            group.spawn(blocked())
            await started.wait()
            group.cancel()

    run(cancel())
    assert rx.try_receive() == 'original'
    with pytest.raises(WouldBlock):
        rx.try_receive()
    tx.try_send('next')
    assert rx.try_receive() == 'next'


@pytest.mark.parametrize('bounded', [True, False])
def test_cancelled_receiver_cannot_steal_a_wakeup(run, bounded):
    tx, rx = channel.channel(1) if bounded else channel.unbounded()
    send = tx.try_send if isinstance(tx, ChannelSender) else tx.send
    started = Event()

    async def blocked():
        started.set()
        await rx.receive()

    async def main():
        async with scope() as group:
            group.spawn(blocked())
            await started.wait()
            group.cancel()
        ready = rx.readable()
        assert ready is not None
        send('next')
        assert ready.is_set()
        return await rx.receive()

    assert run(main()) == 'next'


def test_close_wakes_all_blocked_senders(run):
    tx, rx = channel.channel(1)
    tx.try_send(1)
    started = [Event(), Event()]

    async def blocked(event):
        event.set()
        with pytest.raises(BrokenPipeError):
            await tx.send(2)

    async def close():
        for event in started:
            await event.wait()
        tx.close()

    async def main():
        return await spawn(blocked(started[0]), blocked(started[1]), close())

    _, completed = run(time.timeout(main(), 2))
    assert completed
    assert rx.try_receive() == 1
    with pytest.raises(BrokenPipeError):
        rx.try_receive()


@pytest.mark.parametrize('bounded', [True, False])
def test_only_one_waiting_receiver_gets_each_message(run, bounded):
    tx, rx = channel.channel(1) if bounded else channel.unbounded()
    send = tx.try_send if isinstance(tx, ChannelSender) else tx.send
    started = [Event(), Event()]

    async def receive(event):
        event.set()
        try:
            return await rx.receive()
        except BrokenPipeError:
            return 'closed'

    async def publish():
        for event in started:
            await event.wait()
        send('first')
        tx.close()

    async def main():
        return await spawn(receive(started[0]), receive(started[1]), publish())

    results, completed = run(time.timeout(main(), 2))
    assert completed
    assert sorted(results[:2]) == ['closed', 'first']


def test_cancel_after_notification_does_not_commit():
    tx, rx = channel.channel(1)
    receive = rx.receive()
    receive.send(None)
    tx.try_send('original')
    with pytest.raises(CancelledError):
        receive.throw(CancelledError())

    send = tx.send('cancelled')
    send.send(None)
    assert rx.try_receive() == 'original'
    with pytest.raises(CancelledError):
        send.throw(CancelledError())
    with pytest.raises(WouldBlock):
        rx.try_receive()
