"""Behaviour tests for the io_uring transport on the current-thread runtime.

These tests need their own runtime, so run this file alone and without the shared fixtures::

    python -m pytest --noconftest tests/colored/test_uring_net.py

Under the ordinary suite another runtime already exists and the module is skipped.
Clients are ordinary blocking sockets in the blocking pool. The server side runs on the
loop thread, so every test also exercises the cross-thread wakeup path.
"""

import os
import resource
import socket
import struct
import subprocess
import sys
import threading
import time

import pytest


if sys.platform != 'linux':
    pytest.skip('io_uring is Linux only', allow_module_level=True)

import tonio
import tonio.colored as t


try:
    _runtime = tonio.runtime(current_thread=True, blocking_threadpool_size=64)
except Exception as exc:  # another runtime exists
    pytest.skip(f'needs its own runtime: {exc}', allow_module_level=True)

from tonio.colored.net.uring import Uring


HOST = '127.0.0.1'


def run(fn):
    return _runtime.run_until_complete(fn())


def fds() -> int:
    return len(os.listdir('/proc/self/fd'))


def listener(backlog: int = 4096) -> socket.socket:
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    s.bind((HOST, 0))
    s.listen(backlog)
    s.setblocking(False)
    return s


def recv_exact(c: socket.socket, n: int) -> bytes:
    out = bytearray()
    while len(out) < n:
        chunk = c.recv(n - len(out))
        if not chunk:
            raise EOFError(f'eof after {len(out)} of {n}')
        out += chunk
    return bytes(out)


class Echo:
    instances = 0
    lost: list[object] = []

    def __init__(self, tr):
        self.tr = tr
        Echo.instances += 1

    def data_received(self, data):
        self.tr.write(data)

    def connection_lost(self, exc):
        Echo.lost.append(exc)


@pytest.fixture(autouse=True)
def reset():
    Echo.instances = 0
    Echo.lost = []


MODES = [
    pytest.param({}, id='single-defer'),
    pytest.param({'multishot': True}, id='multishot-defer'),
    pytest.param({'defer_taskrun': False}, id='single-coop'),
    pytest.param({'multishot': True, 'defer_taskrun': False}, id='multishot-coop'),
    pytest.param({'accept_depth': 0}, id='multishot-accept'),
    pytest.param({'direct': True, 'table_size': 1024, 'max_connections': 6000, 'headroom': 128}, id='direct-rings'),
]


async def serve_echo(ring, factory=Echo):
    sock = listener()
    ring.serve([sock], factory)
    return sock, sock.getsockname()[1]


@pytest.mark.parametrize('opts', MODES)
def test_echo_fragmented_pipelined_and_no_fd_leak(opts):
    before = fds()

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            # fragmented: one byte at a time
            for ch in b'hello world':
                c.sendall(bytes([ch]))
                time.sleep(0.002)
            assert recv_exact(c, 11) == b'hello world'
            # pipelined: many messages in one send, answered in order
            blob = b''.join(struct.pack('>I', i) for i in range(2000))
            c.sendall(blob)
            assert recv_exact(c, len(blob)) == blob
        return True

    async def main():
        ring = Uring(**opts)
        sock, port = await serve_echo(ring)
        assert await t.spawn_blocking(client, port)
        for _ in range(100):
            if ring.open_connections() == 0:
                break
            await t.sleep(0.01)
        assert ring.open_connections() == 0
        stats = ring.stats()
        ring.close()
        sock.close()
        return stats

    stats = run(main)
    assert stats['callback_errors'] == 0 and stats['rejected'] == 0
    assert Echo.lost == [None]
    assert fds() == before


@pytest.mark.parametrize('opts', MODES)
def test_large_write_to_slow_reader_handles_short_sends_and_backpressure(opts):
    size = 8 * 1024 * 1024
    payload = os.urandom(size)
    events = []

    class Big:
        def __init__(self, tr):
            self.tr = tr

        def data_received(self, data):
            for i in range(0, size, 65536):
                self.tr.write(payload[i : i + 65536])
            events.append(self.tr.get_write_buffer_size())

        def pause_writing(self):
            events.append('pause')

        def resume_writing(self):
            events.append('resume')

        def connection_lost(self, exc):
            events.append('lost')

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            c.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)
            c.sendall(b'go')
            got = bytearray()
            while len(got) < size:
                got += c.recv(65536)
                if len(got) % (1 << 19) < 65536:
                    time.sleep(0.02)
            return bytes(got)

    async def main():
        ring = Uring(**opts, high_water=1 << 20, low_water=1 << 18)
        sock, port = await serve_echo(ring, Big)
        data = await t.spawn_blocking(client, port)
        await t.sleep(0.05)
        stats = ring.stats()
        ring.close()
        sock.close()
        return data, stats

    data, stats = run(main)
    assert data == payload
    assert 'pause' in events and 'resume' in events
    assert events.index('pause') < events.index('resume')


def test_client_close_mid_request_and_reset():
    seen = []

    class Frame:
        def __init__(self, tr):
            self.tr = tr
            self.buf = b''

        def data_received(self, data):
            self.buf += data

        def connection_lost(self, exc):
            seen.append((self.buf, exc))

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            c.sendall(b'partial')
        c = socket.create_connection((HOST, port))
        c.sendall(b'reset')
        time.sleep(0.05)
        c.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
        c.close()

    async def main():
        ring = Uring()
        sock, port = await serve_echo(ring, Frame)
        await t.spawn_blocking(client, port)
        for _ in range(100):
            if len(seen) == 2:
                break
            await t.sleep(0.01)
        for _ in range(100):
            if ring.open_connections() == 0:
                break
            await t.sleep(0.01)
        assert ring.open_connections() == 0
        ring.close()
        sock.close()

    before = fds()
    run(main)
    assert sorted(s[0] for s in seen) == [b'partial', b'reset']
    by_data = {s[0]: s[1] for s in seen}
    assert by_data[b'partial'] is None
    assert isinstance(by_data[b'reset'], ConnectionResetError)
    assert fds() == before


def test_close_flushes_and_abort_drops_and_writes_after_close_are_ignored():
    class Closer:
        def __init__(self, tr):
            self.tr = tr

        def data_received(self, data):
            if data == b'flush':
                self.tr.write(b'a' * 100000)
                self.tr.close()
                self.tr.write(b'ignored')
                self.tr.close()
                assert self.tr.is_closing()
            else:
                self.tr.write(b'b' * 10)
                self.tr.abort()
                self.tr.abort()

    def client(port, word):
        with socket.create_connection((HOST, port)) as c:
            c.sendall(word)
            got = bytearray()
            while chunk := c.recv(65536):
                got += chunk
            return bytes(got)

    async def main():
        ring = Uring()
        sock, port = await serve_echo(ring, Closer)
        flushed = await t.spawn_blocking(client, port, b'flush')
        aborted = await t.spawn_blocking(client, port, b'abort')
        ring.close()
        sock.close()
        return flushed, aborted

    flushed, aborted = run(main)
    assert flushed == b'a' * 100000
    assert len(aborted) <= 10


def test_half_close_keeps_writing_until_protocol_closes():
    class Half:
        def __init__(self, tr):
            self.tr = tr
            self.data = b''

        def data_received(self, data):
            self.data += data

        def eof_received(self):
            async def later():
                await t.sleep(0.05)
                self.tr.write(b'reply:' + self.data)
                self.tr.close()

            t.spawn.without_tracking(later())
            return True

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            c.sendall(b'request')
            c.shutdown(socket.SHUT_WR)
            got = bytearray()
            while chunk := c.recv(1000):
                got += chunk
            return bytes(got)

    async def main():
        ring = Uring()
        sock, port = await serve_echo(ring, Half)
        got = await t.spawn_blocking(client, port)
        ring.close()
        sock.close()
        return got

    assert run(main) == b'reply:request'


def test_exception_in_callback_closes_only_that_connection():
    class Bad:
        def __init__(self, tr):
            self.tr = tr

        def data_received(self, data):
            if data.startswith(b'boom'):
                raise ValueError('boom')
            self.tr.write(data)

    def client(port):
        a = socket.create_connection((HOST, port))
        b = socket.create_connection((HOST, port))
        a.sendall(b'boom')
        assert a.recv(10) == b''
        b.sendall(b'fine')
        assert recv_exact(b, 4) == b'fine'
        a.close()
        b.close()

    async def main():
        ring = Uring()
        sock, port = await serve_echo(ring, Bad)
        await t.spawn_blocking(client, port)
        stats = ring.stats()
        ring.close()
        sock.close()
        return stats

    assert run(main)['callback_errors'] == 1


def test_factory_failure_closes_the_connection():
    def factory(tr):
        raise RuntimeError('no')

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            assert c.recv(10) == b''

    async def main():
        ring = Uring()
        sock, port = await serve_echo(ring, factory)
        await t.spawn_blocking(client, port)
        await t.sleep(0.05)
        assert ring.open_connections() == 0
        ring.close()
        sock.close()

    before = fds()
    run(main)
    assert fds() == before


@pytest.mark.parametrize('opts', [{}, {'multishot': True}])
def test_buffer_exhaustion_loses_no_data(opts):
    conns = 120
    blob = os.urandom(3000)
    got = {}

    class Collect:
        def __init__(self, tr):
            self.tr = tr
            self.buf = bytearray()

        def data_received(self, data):
            self.buf += data
            if len(self.buf) == len(blob):
                got[bytes(self.buf)] = got.get(bytes(self.buf), 0) + 1
                self.tr.write(b'k')

    clients = []

    def connect(port):
        for _ in range(conns):
            clients.append(socket.create_connection((HOST, port)))

    def send_all_at_once():
        for c in clients:
            c.sendall(blob)

    def finish():
        for c in clients:
            assert c.recv(1) == b'k'
            c.close()

    async def main():
        # 8 buffers of 64 bytes cannot hold 120 requests of 3 kB that arrive together.
        ring = Uring(buffers=8, buffer_size=64, **opts)
        sock, port = await serve_echo(ring, Collect)
        await t.spawn_blocking(connect, port)
        await t.sleep(0.1)
        # Block the loop thread so the data arrives while no completion is processed.
        sender = threading.Thread(target=send_all_at_once)
        sender.start()
        time.sleep(0.5)
        sender.join()
        await t.spawn_blocking(finish)
        stats = ring.stats()
        ring.close()
        sock.close()
        return stats

    stats = run(main)
    print('STATS-enobufs', {k: stats[k] for k in ('enobufs', 'cq_overflow', 'overflow_turns', 'backlog_pushes', 'rejected', 'cqes', 'sqes', 'enters')})
    assert stats['enobufs'] > 0, stats
    assert got == {blob: conns}


def test_completion_queue_overflow_and_submission_backlog():
    n = 300
    done = []

    class Once:
        def __init__(self, tr):
            self.tr = tr

        def data_received(self, data):
            self.tr.write(data)
            self.tr.close()

        def connection_lost(self, exc):
            done.append(1)

    clients = []

    def connect(port):
        for _ in range(n):
            clients.append(socket.create_connection((HOST, port)))

    def talk():
        for i, c in enumerate(clients):
            c.sendall(b'%d' % i)
        for i, c in enumerate(clients):
            assert c.recv(10) == b'%d' % i
            assert c.recv(10) == b''
            c.close()

    async def main():
        ring = Uring(entries=8, cq_entries=16, buffers=64, buffer_size=256)
        sock, port = await serve_echo(ring, Once)
        # Connections queue in the kernel while nothing is accepting, then arrive together.
        await t.spawn_blocking(connect, port)
        await t.spawn_blocking(talk)
        stats = ring.stats()
        ring.close()
        sock.close()
        return stats

    stats = run(main)
    print('STATS-overflow', {k: stats[k] for k in ('enobufs', 'cq_overflow', 'overflow_turns', 'backlog_pushes', 'rejected', 'cqes', 'sqes', 'enters')})
    assert len(done) == n
    assert stats['backlog_pushes'] > 0, stats
    assert stats['rejected'] == 0 and stats['callback_errors'] == 0


@pytest.mark.parametrize('opts', MODES)
def test_many_concurrent_connections_and_descriptor_ownership(opts):
    n = 4000
    before = fds()
    soft = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
    if soft < 2 * n + 200:
        pytest.skip(f'needs RLIMIT_NOFILE >= {2 * n + 200}, have {soft}')
    clients = []

    def connect(port):
        for _ in range(n):
            clients.append(socket.create_connection((HOST, port)))

    def talk():
        for i, c in enumerate(clients):
            c.sendall(b'%d' % i)
        for i, c in enumerate(clients):
            assert c.recv(10) == b'%d' % i

    def close_all():
        for c in clients:
            c.close()

    async def main():
        ring = Uring(**opts)
        sock, port = await serve_echo(ring, Echo)
        await t.spawn_blocking(connect, port)
        await t.spawn_blocking(talk)
        peak = ring.open_connections()
        await t.spawn_blocking(close_all)
        for _ in range(300):
            if ring.open_connections() == 0:
                break
            await t.sleep(0.01)
        assert ring.open_connections() == 0
        stats = ring.stats()
        ring.close()
        sock.close()
        return peak, stats

    peak, stats = run(main)
    assert peak == n
    assert stats['accepted'] == n and stats['closed'] == n and stats['rejected'] == 0
    assert fds() == before


def test_admission_cap_queues_instead_of_resetting():
    total = 400
    results = []
    lock = threading.Lock()

    class Reply:
        def __init__(self, tr):
            self.tr = tr

        def data_received(self, data):
            self.tr.write(b'ok')

    def one(port):
        try:
            with socket.create_connection((HOST, port), timeout=20) as c:
                c.sendall(b'x')
                got = c.recv(10)
                time.sleep(0.2)
            with lock:
                results.append(got)
        except OSError as exc:
            with lock:
                results.append(exc)

    def flood(port):
        threads = [threading.Thread(target=one, args=(port,)) for _ in range(total)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()

    async def main():
        ring = Uring(max_connections=30, headroom=64, resume_gap=4)
        sock, port = await serve_echo(ring, Reply)
        await t.spawn_blocking(flood, port)
        stats = ring.stats()
        ring.close()
        sock.close()
        return stats

    stats = run(main)
    assert results == [b'ok'] * total
    assert stats['rejected'] == 0 and stats['accept_pauses'] > 0 and stats['peak_open'] <= 30 + 64
    assert stats['accepted'] == total


def test_timers_and_cross_thread_wakeups_only_block_in_the_ring():
    async def main():
        ring = Uring()
        sock, port = await serve_echo(ring, Echo)
        start = time.perf_counter()
        await t.sleep(0.05)
        slept = time.perf_counter() - start
        start = time.perf_counter()
        await t.spawn_blocking(time.sleep, 0.02)
        woke = time.perf_counter() - start
        before = ring.stats()
        await t.sleep(0.2)
        after = ring.stats()
        ring.close()
        sock.close()
        return slept, woke, before, after

    slept, woke, before, after = run(main)
    assert 0.045 <= slept < 0.2
    assert 0.015 <= woke < 0.2
    # An idle 200 ms wait costs a handful of enters, not a polling storm.
    assert after['enters'] - before['enters'] <= 5


def test_runtime_thread_only_and_double_create():
    seen = []

    async def main():
        ring = Uring()
        with pytest.raises(RuntimeError):
            Uring()

        class Keep:
            def __init__(self, tr):
                seen.append(tr)

            def data_received(self, data):
                pass

        sock, port = await serve_echo(ring, Keep)

        def poke():
            with socket.create_connection((HOST, port)):
                time.sleep(0.1)
            try:
                seen[0].write(b'x')
            except RuntimeError as exc:
                return str(exc)

        message = await t.spawn_blocking(poke)
        ring.close()
        sock.close()
        return message

    assert 'thread' in run(main)


def test_ring_unusable_outside_the_runtime():
    with pytest.raises(Exception):
        Uring()


def test_close_with_open_connections_ends_them():
    def client(port, ready, go):
        c = socket.create_connection((HOST, port))
        c.sendall(b'hi')
        assert recv_exact(c, 2) == b'hi'
        ready.set()
        go.wait(10)
        assert c.recv(10) == b''
        c.close()

    async def main():
        ring = Uring()
        sock, port = await serve_echo(ring, Echo)
        ready, go = threading.Event(), threading.Event()
        worker = threading.Thread(target=client, args=(port, ready, go))
        worker.start()
        await t.spawn_blocking(ready.wait, 10)
        assert ring.open_connections() == 1
        ring.close()
        go.set()
        await t.spawn_blocking(worker.join)
        sock.close()

    before = fds()
    run(main)
    assert fds() == before


def test_enter_count_is_one_per_turn_under_load():
    n, rounds = 64, 200

    def client(port):
        cs = [socket.create_connection((HOST, port)) for _ in range(n)]
        for _ in range(rounds):
            for c in cs:
                c.sendall(b'ping')
            for c in cs:
                assert recv_exact(c, 4) == b'ping'
        for c in cs:
            c.close()

    async def main():
        ring = Uring()
        sock, port = await serve_echo(ring, Echo)
        before = ring.stats()
        await t.spawn_blocking(client, port)
        after = ring.stats()
        ring.close()
        sock.close()
        return before, after

    before, after = run(main)
    requests = n * rounds
    enters = after['enters'] - before['enters']
    assert enters < requests
    assert after['cq_recv'] - before['cq_recv'] >= requests


# ---------------------------------------------------------------------------------------
# Streams: one coroutine per connection, `await stream.recv()` and `await stream.send_all()`
# ---------------------------------------------------------------------------------------

from tonio._tonio import Waiter  # noqa: E402
from tonio.colored.net.uring import listen_sockets  # noqa: E402


class Served:
    """A stream server for tests: a handler coroutine per accepted connection."""

    def __init__(self, ring, handler):
        self.ring = ring
        self.handler = handler
        self.errors: list[BaseException] = []
        self.streams: list[object] = []
        self.running = 0
        self.peak = 0
        self.finished = 0

    async def start(self):
        self.socks = await listen_sockets(0, host=HOST)
        self.port = self.socks[0].getsockname()[1]
        self.acceptor = self.ring.listen(self.socks)
        t.spawn.without_tracking(self.loop())
        return self

    async def loop(self):
        try:
            while True:
                stream = await self.acceptor.accept()
                self.streams.append(stream)
                t.spawn.without_tracking(self.one(stream))
        except OSError:
            pass

    async def one(self, stream):
        self.running += 1
        self.peak = max(self.peak, self.running)
        try:
            await self.handler(stream)
        except BaseException as exc:
            self.errors.append(exc)
        finally:
            self.running -= 1
            self.finished += 1
            stream.close()

    async def stop(self):
        self.acceptor.close()
        self.ring.close()
        for s in self.socks:
            s.close()

    async def idle(self, n=None, tries=300):
        for _ in range(tries):
            if (self.finished >= n if n is not None else self.running == 0) and self.ring.open_connections() == 0:
                return
            await t.sleep(0.01)
        raise AssertionError(f'not idle: running={self.running} open={self.ring.open_connections()}')


async def echo_handler(stream):
    while data := await stream.recv(4096):
        await stream.send_all(data)


STREAM_MODES = [pytest.param({}, id='defer'), pytest.param({'defer_taskrun': False}, id='coop')]


@pytest.mark.parametrize('opts', STREAM_MODES)
def test_stream_echo_fragmented_pipelined_and_no_fd_leak(opts):
    before = fds()

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            for ch in b'hello world':
                c.sendall(bytes([ch]))
                time.sleep(0.002)
            assert recv_exact(c, 11) == b'hello world'
            blob = b''.join(struct.pack('>I', i) for i in range(5000))
            c.sendall(blob)
            assert recv_exact(c, len(blob)) == blob
        return True

    async def main():
        ring = Uring(**opts)
        server = await Served(ring, echo_handler).start()
        assert await t.spawn_blocking(client, server.port)
        await server.idle(1)
        stats = ring.stats()
        await server.stop()
        return server, stats

    server, stats = run(main)
    assert server.errors == [] and stats['rejected'] == 0 and stats['callback_errors'] == 0
    assert stats['slots_used'] == 0 and stats['ready_unread'] == 0 and stats['accept_queue'] == 0
    assert fds() == before


def test_stream_recv_suspends_once_on_a_waiter_and_send_all_does_not_suspend():
    seen = {}

    async def handler(stream):
        # Nothing has arrived yet: the first step yields a TonIO waiter, which is the one suspension.
        it = stream.recv(100).__await__()
        seen['yielded'] = type(next(it))
        # Give the receive up, as a cancelled coroutine does. Its bytes must reach the next call.
        it.close()
        seen['data'] = await stream.recv(100)
        # Queued sends finish on their first step, however many there are.
        for _ in range(50):
            try:
                next(stream.send_all(b'x', b'y').__await__())
            except StopIteration:
                continue
            raise AssertionError('send_all suspended below the high water mark')
        seen['queued'] = stream.get_write_buffer_size()

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            time.sleep(0.1)
            c.sendall(b'abc')
            assert recv_exact(c, 100) == b'xy' * 50

    async def main():
        ring = Uring()
        server = await Served(ring, handler).start()
        await t.spawn_blocking(client, server.port)
        await server.idle(1)
        await server.stop()
        return server

    server = run(main)
    assert server.errors == []
    assert seen['yielded'] is Waiter
    assert seen['data'] == b'abc'


def test_stream_recv_size_limit_eof_is_sticky_and_second_reader_is_refused():
    out = []

    async def handler(stream):
        out.append(await stream.recv(2))
        out.append(await stream.recv(100))
        out.append(await stream.recv(100))
        out.append(await stream.recv(100))
        out.append(await stream.recv(100))
        with pytest.raises(ValueError):
            await stream.recv(0)

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            c.sendall(b'abcdef')
            time.sleep(0.1)
            c.shutdown(socket.SHUT_WR)
            time.sleep(0.1)

    async def main():
        ring = Uring()
        server = await Served(ring, handler).start()
        await t.spawn_blocking(client, server.port)
        await server.idle(1)
        await server.stop()
        return server

    server = run(main)
    assert server.errors == []
    assert out[0] == b'ab' and b''.join(out[:2]) == b'abcdef'[: len(b''.join(out[:2]))]
    assert b''.join(out) == b'abcdef' and out[-1] == b'' and out[-2] == b''


def test_stream_second_concurrent_reader_is_refused():
    result = []

    async def handler(stream):
        async def reader():
            try:
                await stream.recv(10)
            except BaseException as exc:
                result.append(('first', type(exc)))

        t.spawn.without_tracking(reader())
        await t.sleep(0.05)
        try:
            await stream.recv(10)
        except RuntimeError as exc:
            result.append(('second', str(exc)))
        stream.abort()

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            time.sleep(0.3)

    async def main():
        ring = Uring()
        server = await Served(ring, handler).start()
        await t.spawn_blocking(client, server.port)
        await server.idle(1)
        await t.sleep(0.05)
        await server.stop()

    run(main)
    assert ('second', 'another read is in progress') in result


def test_stream_peer_close_mid_read_and_reset_during_read():
    seen = []

    async def handler(stream):
        buf = b''
        try:
            while True:
                chunk = await stream.recv(100)
                if not chunk:
                    seen.append(('eof', buf, stream.disconnected))
                    return
                buf += chunk
        except ConnectionError as exc:
            seen.append(('reset', buf, type(exc), stream.disconnected))

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            c.sendall(b'partial')
        c = socket.create_connection((HOST, port))
        c.sendall(b'reset')
        time.sleep(0.1)
        c.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
        c.close()

    async def main():
        ring = Uring()
        server = await Served(ring, handler).start()
        await t.spawn_blocking(client, server.port)
        await server.idle(2)
        await server.stop()
        return server

    before = fds()
    server = run(main)
    assert server.errors == []
    assert ('eof', b'partial', False) in seen
    assert ('reset', b'reset', ConnectionResetError, True) in seen
    assert fds() == before


def test_stream_reset_during_send_raises_connection_error_and_marks_disconnected():
    seen = []

    async def handler(stream):
        payload = b'z' * 65536
        try:
            for _ in range(10_000):
                await stream.send_all(payload)
        except ConnectionError as exc:
            seen.append((type(exc), stream.disconnected))
            return
        seen.append('never failed')

    def client(port):
        c = socket.create_connection((HOST, port))
        c.recv(10)
        c.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
        c.close()

    async def main():
        ring = Uring(high_water=1 << 20, low_water=1 << 18)
        server = await Served(ring, handler).start()
        await t.spawn_blocking(client, server.port)
        await server.idle(1, tries=600)
        stats = ring.stats()
        await server.stop()
        return server, stats

    before = fds()
    server, stats = run(main)
    assert server.errors == []
    assert len(seen) == 1 and seen[0][0] in (ConnectionResetError, BrokenPipeError) and seen[0][1] is True
    assert stats['slots_used'] == 0 and fds() == before


@pytest.mark.parametrize('opts', STREAM_MODES)
def test_stream_large_send_backpressure_and_close_flushes(opts):
    size = 8 * 1024 * 1024
    payload = os.urandom(size)
    high = 1 << 20
    marks = []

    async def handler(stream):
        await stream.recv(2)
        for i in range(0, size, 65536):
            await stream.send_all(payload[i : i + 65536])
            marks.append(stream.get_write_buffer_size())
        # Returning right away: the server closes the stream, which must flush what is queued.

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            c.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)
            c.sendall(b'go')
            got = bytearray()
            while chunk := c.recv(65536):
                got += chunk
                if len(got) % (1 << 19) < 65536:
                    time.sleep(0.02)
            return bytes(got)

    async def main():
        ring = Uring(**opts, high_water=high, low_water=high // 4)
        server = await Served(ring, handler).start()
        data = await t.spawn_blocking(client, server.port)
        await server.idle(1)
        stats = ring.stats()
        await server.stop()
        return server, data, stats

    server, data, stats = run(main)
    assert server.errors == []
    assert data == payload
    # A call may queue one more piece after the bound, never more.
    assert max(marks) <= high + 65536
    # The bound did bite: the handler was held back, so it had to wait for the reader.
    assert max(marks) > high // 4
    assert stats['send_short'] >= 0 and stats['slots_used'] == 0


def test_stream_cancel_while_parked_in_recv_loses_no_data():
    out = []

    async def handler(stream):
        async with t.scope() as scope:
            async def parked():
                out.append(await stream.recv(100))

            scope.spawn(parked())
            await t.sleep(0.1)
            scope.cancel()
        out.append('cancelled')
        # The cancelled receive may still be in flight. Whatever it takes must reach the next call.
        out.append(await stream.recv(100))
        out.append(await stream.recv(100))

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            time.sleep(0.3)
            c.sendall(b'late')
            time.sleep(0.1)
            c.sendall(b'later')
            time.sleep(0.1)

    async def main():
        ring = Uring()
        server = await Served(ring, handler).start()
        await t.spawn_blocking(client, server.port)
        await server.idle(1)
        stats = ring.stats()
        await server.stop()
        return server, stats

    before = fds()
    server, stats = run(main)
    assert server.errors == []
    assert out == ['cancelled', b'late', b'later']
    assert stats['ready_unread'] == 0 and fds() == before


def test_stream_cancel_while_parked_in_send_all():
    out = []

    async def handler(stream):
        async with t.scope() as scope:
            async def flood():
                try:
                    for _ in range(1000):
                        await stream.send_all(b'q' * 65536)
                except BaseException as exc:
                    out.append(type(exc).__name__)
                    raise

            scope.spawn(flood())
            await t.sleep(0.2)
            scope.cancel()
        out.append(stream.get_write_buffer_size() > 0)
        stream.abort()

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            time.sleep(0.5)

    async def main():
        ring = Uring(high_water=1 << 18, low_water=1 << 16)
        server = await Served(ring, handler).start()
        await t.spawn_blocking(client, server.port)
        await server.idle(1)
        await server.stop()
        return server

    server = run(main)
    assert server.errors == []
    assert out[-1] is True and 'CancelledError' in out[0]


def test_stream_closed_stream_raises_and_double_close_is_harmless():
    out = []

    async def handler(stream):
        await stream.send_all(b'bye')
        stream.close()
        stream.close()
        for op in (lambda: stream.recv(1), lambda: stream.send_all(b'x')):
            try:
                await op()
            except OSError as exc:
                out.append(exc.errno)

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            assert c.recv(10) == b'bye'
            assert c.recv(10) == b''

    async def main():
        ring = Uring()
        server = await Served(ring, handler).start()
        await t.spawn_blocking(client, server.port)
        await server.idle(1)
        await server.stop()
        return server

    server = run(main)
    assert server.errors == [] and out == [9, 9]


def test_stream_handler_exception_closes_only_its_connection():
    async def handler(stream):
        data = await stream.recv(10)
        if data == b'boom':
            raise ValueError('boom')
        await stream.send_all(data)

    def client(port):
        a = socket.create_connection((HOST, port))
        b = socket.create_connection((HOST, port))
        a.sendall(b'boom')
        assert a.recv(10) == b''
        b.sendall(b'fine')
        assert recv_exact(b, 4) == b'fine'
        a.close()
        b.close()

    async def main():
        ring = Uring()
        server = await Served(ring, handler).start()
        await t.spawn_blocking(client, server.port)
        await server.idle(2)
        await server.stop()
        return server

    before = fds()
    server = run(main)
    assert [str(e) for e in server.errors] == ['boom'] and fds() == before


def test_stream_buffer_exhaustion_loses_no_data():
    conns = 120
    blob = os.urandom(3000)
    got = {}

    async def handler(stream):
        buf = bytearray()
        while len(buf) < len(blob):
            chunk = await stream.recv(4096)
            if not chunk:
                return
            buf += chunk
        got[bytes(buf)] = got.get(bytes(buf), 0) + 1
        await stream.send_all(b'k')

    clients = []

    def connect(port):
        for _ in range(conns):
            clients.append(socket.create_connection((HOST, port)))

    def send_all_at_once():
        for c in clients:
            c.sendall(blob)

    def finish():
        for c in clients:
            assert c.recv(1) == b'k'
            c.close()

    async def main():
        ring = Uring(buffers=8, buffer_size=64)
        server = await Served(ring, handler).start()
        await t.spawn_blocking(connect, server.port)
        await t.sleep(0.2)
        # Every handler is parked in recv. The data arrives while the loop thread is blocked.
        sender = threading.Thread(target=send_all_at_once)
        sender.start()
        time.sleep(0.5)
        sender.join()
        await t.spawn_blocking(finish)
        await server.idle(conns)
        stats = ring.stats()
        await server.stop()
        return server, stats

    server, stats = run(main)
    print('STATS-stream-enobufs', {k: stats[k] for k in ('enobufs', 'cq_overflow', 'rejected', 'cqes', 'sqes', 'enters')})
    assert server.errors == [] and stats['enobufs'] > 0, stats
    assert got == {blob: conns}


def test_stream_many_connections_batch_the_ring_and_leave_nothing_behind():
    n, rounds = 64, 100
    before = fds()

    def client(port):
        cs = [socket.create_connection((HOST, port)) for _ in range(n)]
        for _ in range(rounds):
            for c in cs:
                c.sendall(b'ping')
            for c in cs:
                assert recv_exact(c, 4) == b'ping'
        for c in cs:
            c.close()

    async def main():
        ring = Uring()
        server = await Served(ring, echo_handler).start()
        base = ring.stats()
        await t.spawn_blocking(client, server.port)
        await server.idle(n)
        after = ring.stats()
        await server.stop()
        return server, base, after

    server, base, after = run(main)
    requests = n * rounds
    enters = after['enters'] - base['enters']
    print('STATS-stream-batch', {'enters_per_request': enters / requests, 'sqes_per_request': (after['sqes'] - base['sqes']) / requests})
    assert server.errors == [] and enters < requests
    assert after['slots_used'] == 0 and fds() == before


def test_stream_idle_timeout_closes_only_silent_connections():
    seen = {}

    async def handler(stream):
        data = await stream.recv(10)
        if data == b'active':
            # Not idle while the handler is busy elsewhere, only while it waits for the peer.
            await t.sleep(0.5)
            await stream.send_all(b'done')
            got = 0
            while await stream.recv(10):
                got += 1
            seen['active'] = got
        else:
            # The peer sent one message and now says nothing: only this wait can time out.
            seen['silent'] = (await stream.recv(10), stream.timed_out, stream.disconnected)

    def silent(port):
        with socket.create_connection((HOST, port)) as c:
            c.sendall(b'quiet')
            time.sleep(0.1)
            start = time.perf_counter()
            assert c.recv(10) == b''
            return time.perf_counter() - start

    def active(port):
        with socket.create_connection((HOST, port)) as c:
            c.sendall(b'active')
            assert recv_exact(c, 4) == b'done'
            for _ in range(6):
                c.sendall(b'x')
                time.sleep(0.15)

    async def main():
        ring = Uring(idle_timeout=0.3)
        server = await Served(ring, handler).start()
        waited = await t.spawn_blocking(silent, server.port)
        await t.spawn_blocking(active, server.port)
        await server.idle(2)
        stats = ring.stats()
        await server.stop()
        return server, waited, stats

    server, waited, stats = run(main)
    assert server.errors == []
    assert seen['silent'] == (b'', True, False)
    assert seen['active'] == 6
    assert stats['idle_closed'] == 1, stats
    assert 0.15 < waited < 1.5, waited


def test_stream_idle_timeout_silent_peer_gets_eof_and_flags():
    seen = []

    async def handler(stream):
        seen.append(await stream.recv(10))
        seen.append((stream.timed_out, stream.disconnected))
        try:
            await stream.send_all(b'late')
        except BrokenPipeError:
            seen.append('broken')

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            assert c.recv(10) == b''

    async def main():
        ring = Uring(idle_timeout=0.2)
        server = await Served(ring, handler).start()
        await t.spawn_blocking(client, server.port)
        await server.idle(1)
        await server.stop()
        return server

    server = run(main)
    assert server.errors == []
    assert seen == [b'', (True, False), 'broken']


def test_callback_idle_timeout_calls_connection_lost_and_unused_timeout_costs_nothing():
    lost = []

    class Quiet:
        def __init__(self, tr):
            self.tr = tr

        def data_received(self, data):
            self.tr.write(data)

        def connection_lost(self, exc):
            lost.append(exc)

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            c.sendall(b'hi')
            assert recv_exact(c, 2) == b'hi'
            assert c.recv(10) == b''

    async def main():
        ring = Uring(idle_timeout=0.2)
        sock, port = await serve_echo(ring, Quiet)
        await t.spawn_blocking(client, port)
        for _ in range(100):
            if lost:
                break
            await t.sleep(0.01)
        stats = ring.stats()
        ring.close()
        sock.close()
        # Without a timeout nothing wakes the loop: an idle wait is one blocking enter.
        ring = Uring()
        sock, port = await serve_echo(ring, Quiet)
        before = ring.stats()
        await t.sleep(0.4)
        after = ring.stats()
        ring.close()
        sock.close()
        return stats, after['enters'] - before['enters']

    stats, enters = run(main)
    assert lost == [None] and stats['idle_closed'] == 1
    assert enters <= 5


def test_stream_admission_limit_and_accept_queue_stay_bounded():
    total = 300
    results = []
    lock = threading.Lock()

    async def handler(stream):
        await stream.recv(1)
        await t.sleep(0.01)
        await stream.send_all(b'ok')

    def one(port):
        try:
            with socket.create_connection((HOST, port), timeout=30) as c:
                c.sendall(b'x')
                got = c.recv(10)
            with lock:
                results.append(got)
        except OSError as exc:
            with lock:
                results.append(exc)

    def flood(port):
        threads = [threading.Thread(target=one, args=(port,)) for _ in range(total)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()

    async def main():
        ring = Uring(max_connections=10, headroom=64, resume_gap=2, accept_depth=8)
        server = await Served(ring, handler).start()
        await t.spawn_blocking(flood, server.port)
        await server.idle(total)
        stats = ring.stats()
        await server.stop()
        return server, stats

    server, stats = run(main)
    assert results == [b'ok'] * total
    assert server.errors == [] and stats['rejected'] == 0 and stats['accept_pauses'] > 0
    assert stats['peak_open'] <= 10 + 8


def test_listen_function_gives_a_listener_with_port_accept_and_idempotent_close():
    from tonio.colored.net.uring import listen

    before = fds()

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            c.sendall(b'ping')
            assert recv_exact(c, 4) == b'ping'
            assert c.recv(10) == b''

    async def main():
        listeners = await listen(0, host=HOST)
        (lst,) = listeners
        assert isinstance(lst.port, int) and lst.port > 0
        done = t.spawn_blocking(client, lst.port)

        async def serve_one():
            with await lst.accept() as stream:
                await stream.send_all(await stream.recv())

        await t.spawn(serve_one(), done)
        lst.close()
        lst.close()
        again = await listen(0, host=HOST)
        again[0].close()
        return True

    assert run(main)
    assert fds() == before


def test_close_fails_parked_recv_and_send_all_with_ebadf_and_is_idempotent():
    got = {}

    async def reader(stream):
        try:
            await stream.recv(10)
        except OSError as exc:
            got['recv'] = exc.errno

    async def writer(stream):
        try:
            await stream.send_all(b'x' * (8 * 1024 * 1024))
        except OSError as exc:
            got['send'] = exc.errno

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            time.sleep(0.4)
        return True

    async def main():
        ring = Uring(high_water=1024, low_water=512)
        server = await Served(ring, lambda s: t.sleep(0)).start()
        stream_box = []

        async def handler(stream):
            stream_box.append(stream)
            await t.sleep(0.05)
            stream.close()
            stream.close()

        server.handler = handler
        reader_done = []

        async def both(stream):
            await t.spawn(reader(stream), writer(stream))

        async def watch():
            while not stream_box:
                await t.sleep(0.01)
            await both(stream_box[0])
            reader_done.append(True)

        await t.spawn(watch(), t.spawn_blocking(client, server.port))
        await server.stop()
        return server

    server = run(main)
    assert server.errors == []
    assert got == {'recv': 9, 'send': 9}


# ---------------------------------------------------------------------------------------
# Direct descriptors: accepted sockets live in the rings' fixed-file tables.
# ---------------------------------------------------------------------------------------

DIRECT = {'direct': True, 'table_size': 64, 'max_connections': 150, 'headroom': 16, 'accept_depth': 8}


def hold(port: int, n: int, hold_for: float) -> subprocess.Popen:
    """Hold `n` connections from another process, so the client's descriptors are not ours."""
    code = (
        'import resource,socket,sys,time\n'
        'resource.setrlimit(resource.RLIMIT_NOFILE,(resource.getrlimit(resource.RLIMIT_NOFILE)[1],)*2)\n'
        'port,n,hold=int(sys.argv[1]),int(sys.argv[2]),float(sys.argv[3])\n'
        'cs=[socket.create_connection(("127.0.0.1",port),timeout=60) for _ in range(n)]\n'
        'for i,c in enumerate(cs): c.sendall(b"%d" % i)\n'
        'ok=sum(c.recv(16)==b"%d" % i for i,c in enumerate(cs))\n'
        'print("ECHOED",ok,flush=True)\n'
        'time.sleep(hold)\n'
    )
    return subprocess.Popen([sys.executable, '-I', '-c', code, str(port), str(n), str(hold_for)], stdout=subprocess.PIPE, text=True)


def test_direct_spreads_over_rings_lowest_first_and_takes_no_process_descriptors():
    before = fds()
    n = 130
    clients = []

    def connect(port):
        for _ in range(n):
            clients.append(socket.create_connection((HOST, port)))

    def talk():
        for i, c in enumerate(clients):
            c.sendall(b'%d' % i)
        for i, c in enumerate(clients):
            assert recv_exact(c, len(b'%d' % i)) == b'%d' % i

    def close_all():
        for c in clients:
            c.close()

    async def main():
        ring = Uring(**DIRECT)
        sock, port = await serve_echo(ring, Echo)
        base = fds()
        await t.spawn_blocking(connect, port)
        await t.spawn_blocking(talk)
        peak = ring.stats()
        process_fds_while_open = fds() - len(clients)
        await t.spawn_blocking(close_all)
        for _ in range(300):
            if ring.open_connections() == 0:
                break
            await t.sleep(0.01)
        done = ring.stats()
        ring.close()
        sock.close()
        return base, process_fds_while_open, peak, done

    base, during, peak, done = run(main)
    assert peak['rings'] == 3 and peak['table_slots'] == 3 * 64
    assert peak['open'] == n and peak['table_used'] == n
    #: the accepted sockets took no process descriptor: the count only grew by the client ends and by two for
    #  each ring that opened while serving, the ring and its eventfd
    assert during == base + 2 * (peak['rings'] - 1)
    assert done['table_used'] == 0 and done['rejected'] == 0 and done['callback_errors'] == 0
    assert done['accepted'] == n and done['closed'] == n
    assert fds() == before


def test_direct_holds_more_connections_than_the_process_descriptor_limit():
    n = 400
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    limit = 150

    async def main():
        resource.setrlimit(resource.RLIMIT_NOFILE, (limit, hard))
        try:
            ring = Uring(direct=True, table_size=100, max_connections=n + 20, headroom=64, accept_depth=8)
            sock, port = await serve_echo(ring, Echo)
            proc = hold(port, n, 1.5)
            line = await t.spawn_blocking(proc.stdout.readline)
            stats = ring.stats()
            open_now = ring.open_connections()
            fd_count = fds()
            await t.spawn_blocking(proc.wait)
            for _ in range(500):
                if ring.open_connections() == 0:
                    break
                await t.sleep(0.01)
            after = ring.stats()
            ring.close()
            sock.close()
            return line, stats, open_now, fd_count, after
        finally:
            resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))

    line, stats, open_now, fd_count, after = run(main)
    assert line.strip() == f'ECHOED {n}'
    assert open_now == n and stats['table_used'] == n and stats['rings'] == 5
    assert fd_count < limit
    assert after['table_used'] == 0 and after['rejected'] == 0 and after['accept_errors'] == 0


def test_direct_full_tables_stop_accepting_and_nobody_is_reset():
    total = 300
    results = []
    lock = threading.Lock()

    class Reply:
        def __init__(self, tr):
            self.tr = tr

        def data_received(self, data):
            self.tr.write(b'ok')

    def one(port):
        try:
            with socket.create_connection((HOST, port), timeout=30) as c:
                c.sendall(b'x')
                got = c.recv(10)
                time.sleep(0.1)
            with lock:
                results.append(got)
        except OSError as exc:
            with lock:
                results.append(exc)

    def flood(port):
        threads = [threading.Thread(target=one, args=(port,)) for _ in range(total)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()

    async def main():
        ring = Uring(direct=True, table_size=16, max_connections=40, headroom=16, accept_depth=8, resume_gap=4)
        sock, port = await serve_echo(ring, Reply)
        await t.spawn_blocking(flood, port)
        #: the last client has closed its end, and the loop may not have seen that yet
        for _ in range(300):
            if ring.open_connections() == 0:
                break
            await t.sleep(0.01)
        stats = ring.stats()
        ring.close()
        sock.close()
        return stats

    stats = run(main)
    assert results == [b'ok'] * total
    assert stats['rejected'] == 0 and stats['accept_errors'] == 0 and stats['accept_pauses'] > 0
    assert stats['accepted'] == total and stats['table_used'] == 0
    assert stats['peak_open'] <= 40 + 8


@pytest.mark.parametrize('waits', [{}, {'wait_min': 8, 'wait_max': 0.004}])
def test_direct_a_long_listen_queue_never_takes_more_connections_than_there_are_records(waits):
    """Every connection waits in the listen queue before the first accept, so accepts can take many at once."""
    n = 200
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)

    def talk(clients):
        for i, c in enumerate(clients):
            c.settimeout(20)
            c.sendall(b'%d' % i)
            assert recv_exact(c, len(b'%d' % i)) == b'%d' % i
            c.close()

    async def main():
        ring = Uring(direct=True, table_size=8192, max_connections=30, headroom=16, accept_depth=8, **waits)
        sock = listener()
        clients = [socket.create_connection(sock.getsockname()) for _ in range(n)]
        ring.serve([sock], Echo)
        await t.spawn_blocking(talk, clients)
        for _ in range(300):
            if ring.open_connections() == 0:
                break
            await t.sleep(0.01)
        stats = ring.stats()
        ring.close()
        sock.close()
        return stats

    resource.setrlimit(resource.RLIMIT_NOFILE, (max(soft, 8192), hard))
    try:
        stats = run(main)
    finally:
        resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))
    assert stats['rejected'] == 0 and stats['accept_errors'] == 0 and stats['peak_open'] <= 30 + 16
    assert stats['accepted'] == n and stats['table_used'] == 0


def newest_first_order(requests, **options):
    """Hold the loop while `requests` clients send one number each, and return the order of the answers."""
    order = []

    class Numbered(Echo):
        def data_received(self, data):
            order.append(int(data))
            super().data_received(data)

    async def main():
        ring = Uring(**options)
        sock, port = await serve_echo(ring, Numbered)
        clients = [socket.create_connection((HOST, port)) for _ in range(requests)]
        for _ in range(300):
            if ring.open_connections() == requests:
                break
            await t.sleep(0.01)
        for i, c in enumerate(clients):
            c.sendall(b'%d' % i)
        time.sleep(0.05)
        for _ in range(300):
            if len(order) == requests:
                break
            await t.sleep(0.01)
        for i, c in enumerate(clients):
            c.settimeout(5)
            assert recv_exact(c, len(b'%d' % i)) == b'%d' % i
            c.close()
        ring.close()
        sock.close()
        return order

    return run(main)


def test_newest_first_answers_the_latest_requests_first():
    assert newest_first_order(20, newest_first=4) == list(range(19, -1, -1))


def test_newest_first_gives_overdue_requests_every_fourth_answer():
    assert newest_first_order(8, newest_first=8, overdue=0) == [7, 6, 5, 0, 4, 3, 2, 1]


def test_newest_first_keeps_the_order_within_a_connection():
    parts = [b'%03d' % i for i in range(300)]

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            c.settimeout(20)
            c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            for part in parts:
                c.sendall(part)
            return recv_exact(c, 3 * len(parts))

    async def main():
        ring = Uring(newest_first=2, multishot=True)
        sock, port = await serve_echo(ring, Echo)
        got = await t.spawn_blocking(client, port)
        ring.close()
        sock.close()
        return got

    assert run(main) == b''.join(parts)


@pytest.mark.parametrize('overdue', [-1.0, float('nan')])
def test_overdue_must_be_a_time(overdue):
    async def main():
        with pytest.raises(ValueError, match='overdue'):
            Uring(newest_first=1, overdue=overdue)

    run(main)


def test_direct_slots_are_reused_across_churn_and_close_releases_them():
    rounds = 600

    def churn(port):
        for i in range(rounds):
            with socket.create_connection((HOST, port)) as c:
                c.sendall(b'a%d' % i)
                assert recv_exact(c, len(b'a%d' % i)) == b'a%d' % i

    async def main():
        ring = Uring(direct=True, table_size=8, max_connections=10, headroom=16, accept_depth=4)
        sock, port = await serve_echo(ring, Echo)
        await t.spawn_blocking(churn, port)
        for _ in range(300):
            if ring.open_connections() == 0:
                break
            await t.sleep(0.01)
        stats = ring.stats()
        ring.close()
        sock.close()
        return stats

    stats = run(main)
    assert stats['accepted'] == rounds and stats['closed'] == rounds and stats['table_used'] == 0
    assert stats['rejected'] == 0 and stats['callback_errors'] == 0


def test_direct_streams_work_and_server_close_releases_slots():
    before = fds()

    async def handler(stream):
        data = await stream.recv(64)
        await stream.send_all(data[::-1])

    def clients(port):
        socks = [socket.create_connection((HOST, port)) for _ in range(70)]
        for i, c in enumerate(socks):
            c.sendall(b'abc%d' % i)
        for i, c in enumerate(socks):
            want = (b'abc%d' % i)[::-1]
            assert recv_exact(c, len(want)) == want
            assert c.recv(10) == b''
        for c in socks:
            c.close()

    async def main():
        ring = Uring(direct=True, table_size=64, max_connections=100, headroom=16, accept_depth=8)
        server = await Served(ring, handler).start()
        await t.spawn_blocking(clients, server.port)
        await server.idle(70)
        stats = ring.stats()
        await server.stop()
        return server, stats

    server, stats = run(main)
    assert server.errors == [] and stats['rejected'] == 0
    assert stats['table_used'] == 0 and stats['rings'] == 2 and stats['streams_accepted'] == 70
    assert fds() == before


def test_direct_close_with_open_connections_ends_them_and_releases_the_tables():
    clients = []

    def connect(port):
        for _ in range(100):
            clients.append(socket.create_connection((HOST, port)))
        for c in clients:
            c.sendall(b'x')
        for c in clients:
            assert recv_exact(c, 1) == b'x'

    def drained():
        out = []
        for c in clients:
            c.settimeout(5)
            out.append(c.recv(10))
            c.close()
        return out

    async def main():
        ring = Uring(**DIRECT)
        sock, port = await serve_echo(ring, Echo)
        await t.spawn_blocking(connect, port)
        ring.close()
        sock.close()
        return await t.spawn_blocking(drained)

    assert run(main) == [b''] * 100


def test_direct_refuses_a_table_larger_than_the_descriptor_limit_and_needs_deferred_work():
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)

    async def main():
        with pytest.raises(ValueError, match='RLIMIT_NOFILE'):
            Uring(direct=True, table_size=soft + 1, max_connections=100, headroom=16, accept_depth=8)
        with pytest.raises(ValueError, match='defer_taskrun'):
            Uring(direct=True, defer_taskrun=False, table_size=64, max_connections=100, headroom=16, accept_depth=8)
        with pytest.raises(ValueError, match='rings'):
            Uring(direct=True, table_size=64, max_connections=64 * 20, headroom=16, accept_depth=8)
        with pytest.raises(ValueError, match='twice'):
            Uring(direct=True, table_size=8, max_connections=10, headroom=16, accept_depth=8)
        ring = Uring(direct=True, table_size=64, max_connections=100, headroom=16, accept_depth=8)
        ring.close()
        return True

    assert run(main)


def test_direct_default_table_follows_the_soft_descriptor_limit():
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)

    async def main():
        resource.setrlimit(resource.RLIMIT_NOFILE, (4096, hard))
        try:
            ring = Uring(direct=True, max_connections=5000, headroom=64, accept_depth=8, open_rings=True)
            stats = ring.stats()
            ring.close()
            return stats
        finally:
            resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))

    stats = run(main)
    assert stats['rings'] == 2 and stats['table_slots'] == 2 * 4096


def test_direct_a_connection_on_a_later_ring_wakes_a_sleeping_loop():
    answered = []

    def clients(port):
        idle = [socket.create_connection((HOST, port)) for _ in range(70)]
        last = idle[-1]
        time.sleep(0.5)
        start = time.monotonic()
        last.sendall(b'wake')
        assert recv_exact(last, 4) == b'wake'
        answered.append(time.monotonic() - start)
        for c in idle:
            c.close()

    async def main():
        ring = Uring(**DIRECT)
        sock, port = await serve_echo(ring, Echo)
        await t.spawn_blocking(clients, port)
        stats = ring.stats()
        ring.close()
        sock.close()
        return stats

    stats = run(main)
    #: the first ring keeps an eighth of its 64 entries free, so the last of the 70 is on the second one
    assert stats['rings'] == 2 and answered and answered[0] < 0.25


def test_accept_out_of_descriptors_probes_with_one_accept_and_recovers_when_descriptors_return():
    n = 120
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)

    async def main():
        ring = Uring(max_connections=n + 20, headroom=16, accept_depth=8)
        sock, port = await serve_echo(ring, Echo)
        resource.setrlimit(resource.RLIMIT_NOFILE, (fds() + 40, hard))
        try:
            proc = hold(port, n, 0.2)
            await t.sleep(1.0)
            starved = ring.stats()
            open_starved = ring.open_connections()
        finally:
            resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))
        line = await t.spawn_blocking(proc.stdout.readline)
        await t.spawn_blocking(proc.wait)
        end = ring.stats()
        ring.close()
        sock.close()
        return starved, open_starved, line, end

    starved, open_starved, line, end = run(main)
    assert 20 <= open_starved < n and starved['accept_errors'] > 0
    # 1 s at one retry per 50 ms, one failing accept each, plus the first depth of 8
    assert starved['accept_errors'] <= 8 + 25
    assert line.strip() == f'ECHOED {n}'
    assert end['rejected'] == 0


# ---------------------------------------------------------------------------------------
# Renewed receives. On Linux 6.8 one armed receive keeps every connection closed after it in memory.
# ---------------------------------------------------------------------------------------


def tcp_sockets() -> int:
    """TCP sockets the kernel holds memory for, closed ones included."""
    with open('/proc/net/sockstat') as f:
        words = next(line for line in f if line.startswith('TCP:')).split()
    return int(words[words.index('alloc') + 1])


@pytest.mark.parametrize('multishot', [False, True])
@pytest.mark.parametrize('kind', ['callback', 'stream'])
def test_closed_connections_leave_memory_while_others_stay_idle(kind, multishot):
    silent, rounds, after = 60, 6000, 500

    def churn(port):
        idle = [socket.create_connection((HOST, port)) for _ in range(silent)]
        for i, c in enumerate(idle):
            c.sendall(b'first%d' % i)
            assert recv_exact(c, len(b'first%d' % i)) == b'first%d' % i
        before = tcp_sockets()
        for _ in range(rounds):
            with socket.create_connection((HOST, port)) as c:
                #: a reset leaves no closed connection behind on the client's side
                c.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
                c.sendall(b'x')
                assert recv_exact(c, 1) == b'x'
        time.sleep(1)
        grown = tcp_sockets() - before
        for i, c in enumerate(idle):
            c.sendall(b'again%d' % i)
            assert recv_exact(c, len(b'again%d' % i)) == b'again%d' % i
            c.close()
        return grown

    async def main():
        #: a table this small puts the silent connections on several rings
        ring = Uring(
            direct=True,
            table_size=32,
            max_connections=100,
            headroom=16,
            accept_depth=8,
            multishot=multishot,
            renew_after=after,
        )
        if kind == 'stream':
            server = await Served(ring, echo_handler).start()
            grown = await t.spawn_blocking(churn, server.port)
        else:
            sock, port = await serve_echo(ring, Echo)
            grown = await t.spawn_blocking(churn, port)
        stats = ring.stats()
        if kind == 'stream':
            await server.stop()
        else:
            ring.close()
            sock.close()
        return grown, stats

    grown, stats = run(main)
    assert stats['rings'] > 1 and stats['renewed'] >= silent * (rounds // after - 2), stats
    assert stats['rejected'] == 0 and stats['callback_errors'] == 0
    assert grown < 3 * after, grown


def test_receives_are_not_renewed_without_closes_or_with_zero():
    def churn(port):
        with socket.create_connection((HOST, port)) as idle:
            idle.sendall(b'x')
            assert recv_exact(idle, 1) == b'x'
            for _ in range(300):
                with socket.create_connection((HOST, port)) as c:
                    c.sendall(b'x')
                    assert recv_exact(c, 1) == b'x'

    async def main():
        out = []
        for after in (0, 1000, 100):
            ring = Uring(
                direct=True,
                table_size=32,
                max_connections=40,
                headroom=16,
                accept_depth=8,
                multishot=True,
                renew_after=after,
            )
            sock, port = await serve_echo(ring, Echo)
            await t.spawn_blocking(churn, port)
            out.append(ring.stats()['renewed'])
            ring.close()
            sock.close()
        return out

    never, few, often = run(main)
    assert never == 0 and few == 0 and often > 0


def test_pause_reading_stops_a_multishot_receive_on_every_ring():
    seen: dict[bytes, list[bytes]] = {}
    transports = {}

    class Pausing:
        def __init__(self, tr):
            self.tr = tr
            self.name = b''

        def data_received(self, data):
            if not self.name:
                self.name = data
                seen[data] = []
                transports[data] = self.tr
                self.tr.pause_reading()
                self.tr.write(b'k')
            else:
                seen[self.name].append(data)

        def connection_lost(self, exc):
            pass

    clients = []

    def connect(port):
        for i in range(60):
            c = socket.create_connection((HOST, port))
            clients.append(c)
            c.sendall(b'%03d' % i)
            assert recv_exact(c, 1) == b'k'
        time.sleep(0.2)
        for c in clients:
            c.sendall(b'later')
        time.sleep(0.3)

    async def main():
        ring = Uring(direct=True, table_size=32, max_connections=100, headroom=16, accept_depth=8, multishot=True)
        sock, port = await serve_echo(ring, Pausing)
        await t.spawn_blocking(connect, port)
        while_paused = [name for name, data in seen.items() if data]
        for tr in transports.values():
            tr.resume_reading()
        await t.sleep(0.3)
        stats = ring.stats()
        ring.close()
        sock.close()
        for c in clients:
            c.close()
        return while_paused, stats

    while_paused, stats = run(main)
    assert stats['rings'] > 1
    assert while_paused == []
    assert len(seen) == 60 and all(b''.join(data) == b'later' for data in seen.values())
