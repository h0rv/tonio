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
