"""HTTP connections that the ring answers itself. Run this file alone, like test_uring_net.py::

    python -m pytest --noconftest tests/colored/test_uring_http.py
"""

import socket
import sys
import time

import pytest


if sys.platform != 'linux':
    pytest.skip('io_uring is Linux only', allow_module_level=True)

import tonio
import tonio.colored as t


try:
    _runtime = tonio.runtime(current_thread=True, blocking_threadpool_size=16)
except Exception as exc:
    pytest.skip(f'needs its own runtime: {exc}', allow_module_level=True)

from tonio.colored.net.uring import Uring
from tonio.http import HeadParser


HOST = '127.0.0.1'
OK = b'HTTP/1.1 200 OK'
GET = b'GET /a HTTP/1.1\r\n\r\n'


class Expected(Exception):
    pass


class Protocol:
    """Takes over a connection and records what it was given."""

    def __init__(self, transport, busy):
        self.transport = transport
        self.events = [('busy', busy)]
        App.adopted.append(self)

    def data_received(self, data):
        self.events.append(('data', data))
        self.transport.write(b'<adopted>')

    def eof_received(self):
        self.events.append(('eof', None))
        return self.events[0][1]

    def pause_writing(self):
        self.events.append(('pause', None))

    def answer(self, reply, close):
        self.events.append(('answer', reply))
        self.transport.write(b'<answer>')
        self.transport.close()


class App:
    adopted: list[Protocol] = []
    parked: list[object] = []

    @staticmethod
    def handler(head, body):
        match head.path:
            case b'/park':
                return None
            case b'/expected':
                raise Expected
            case b'/error':
                raise ValueError('printed by the test on purpose')
            case b'/three':
                return OK, b'', b''
            case b'/text':
                return OK, 'text'
            case b'/big':
                return OK, bytes(2_000_000)
        return OK, head.method + body

    @staticmethod
    def park(exchange, reply):
        assert reply is None
        App.parked.append(exchange)


def reply(payload, close=False):
    tail = b'\r\nConnection: close' if close else b''
    return OK + b'\r\nContent-Length: %d' % len(payload) + tail + b'\r\n\r\n' + payload


def recv_exact(c, n):
    out = bytearray()
    while len(out) < n:
        chunk = c.recv(n - len(out))
        assert chunk, bytes(out)
        out += chunk
    return bytes(out)


def ask(c, request, expected):
    c.sendall(request)
    assert recv_exact(c, len(expected)) == expected


def serve(client, during=None, adopt=Protocol, **options):
    """Run `client(port)` in a thread against one ring, and return the ring's counters."""
    App.adopted, App.parked = [], []

    async def main():
        ring = Uring(**options)
        sock = socket.create_server((HOST, 0), backlog=128)
        sock.setblocking(False)
        parser = HeadParser(['transfer-encoding'], max_head=1024, max_content_length=1000)
        ring.serve_http([sock], parser=parser, handler=App.handler, adopt=adopt, park=App.park, expected=(Expected,))
        try:
            if during is not None:
                t.spawn.without_tracking(during())
            await t.spawn_blocking(client, sock.getsockname()[1])
            for _ in range(200):
                if ring.open_connections() == 0:
                    break
                await t.sleep(0.01)
            assert ring.open_connections() == 0
            return ring.stats()
        finally:
            ring.close()
            sock.close()

    return _runtime.run_until_complete(main())


async def answer_parked(*args):
    while not App.parked:
        await t.sleep(0.002)
    await t.sleep(0.05)
    App.parked[0].answer(*args)


@pytest.mark.parametrize(
    'options',
    [{}, {'multishot': True}, {'direct': True, 'table_size': 1024, 'max_connections': 600, 'headroom': 128}],
)
def test_whole_requests_need_no_protocol(options):
    def client(port):
        with socket.create_connection((HOST, port)) as c:
            for _ in range(5):
                ask(c, GET, reply(b'GET'))
                ask(c, b'POST /b HTTP/1.1\r\nContent-Length: 3\r\n\r\nxyz', reply(b'POSTxyz'))

    stats = serve(client, **options)
    assert stats['http_direct'] == 10 and stats['http_adopted'] == 0 and stats['callback_errors'] == 0


@pytest.mark.parametrize(
    'data',
    [
        b'GET /a HT',
        GET + GET,
        b'NOT HTTP\r\n\r\n',
        b'GET /a HTTP/1.0\r\n\r\n',
        b'GET /a HTTP/1.0\r\nConnection: keep-alive\r\n\r\n',
        b'GET /a HTTP/1.1\r\nConnection: close\r\n\r\n',
        b'POST /a HTTP/1.1\r\nContent-Length: 3\r\n\r\nxy',
        b'POST /a HTTP/1.1\r\nContent-Length: 3\r\n\r\nxyzz',
        b'POST /a HTTP/1.1\r\nContent-Length: 1001\r\n\r\n',
        b'POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n',
    ],
)
def test_anything_else_reaches_a_protocol_unchanged_and_before_the_handler(data):
    def client(port):
        with socket.create_connection((HOST, port)) as c:
            ask(c, GET, reply(b'GET'))
            ask(c, data, b'<adopted>')
            ask(c, GET, b'<adopted>')

    stats = serve(client)
    assert stats['http_direct'] == 1 and stats['http_adopted'] == 1
    assert App.adopted[0].events[:3] == [('busy', False), ('data', data), ('data', GET)]


def test_a_parked_reply_goes_out_and_the_connection_stays_native():
    def client(port):
        with socket.create_connection((HOST, port)) as c:
            ask(c, b'GET /park HTTP/1.1\r\n\r\n', reply(b'late'))
            ask(c, GET, reply(b'GET'))

    stats = serve(client, lambda: answer_parked([OK, b'late'], False))
    assert stats['http_direct'] == 2 and stats['http_adopted'] == 0


def test_a_parked_reply_can_close():
    def client(port):
        with socket.create_connection((HOST, port)) as c:
            ask(c, b'GET /park HTTP/1.1\r\n\r\n', reply(b'last', close=True))
            assert c.recv(10) == b''

    serve(client, lambda: answer_parked((OK, b'last'), True))


@pytest.mark.parametrize('more', [GET, b''])
def test_input_behind_a_parked_reply_hands_the_connection_and_the_reply_over(more):
    def client(port):
        with socket.create_connection((HOST, port)) as c:
            c.sendall(b'GET /park HTTP/1.1\r\n\r\n')
            time.sleep(0.02)
            if more:
                ask(c, more, b'<adopted>')
            else:
                c.shutdown(socket.SHUT_WR)
            assert recv_exact(c, 8) == b'<answer>'
            assert c.recv(10) == b''

    serve(client, lambda: answer_parked((OK, b'late'), False))
    seen = ('data', more) if more else ('eof', None)
    assert App.adopted[0].events[:3] == [('busy', True), seen, ('answer', (OK, b'late'))]


@pytest.mark.parametrize('path, errors', [(b'/expected', 0), (b'/error', 1), (b'/three', 1), (b'/text', 1)])
def test_a_failed_request_closes_only_its_connection(path, errors):
    def client(port):
        with socket.create_connection((HOST, port)) as a, socket.create_connection((HOST, port)) as b:
            a.sendall(b'GET ' + path + b' HTTP/1.1\r\n\r\n')
            assert a.recv(10) == b''
            ask(b, GET, reply(b'GET'))

    assert serve(client)['callback_errors'] == errors


def test_a_bad_parked_reply_closes_the_connection_and_does_not_raise():
    def client(port):
        with socket.create_connection((HOST, port)) as c:
            c.sendall(b'GET /park HTTP/1.1\r\n\r\n')
            assert c.recv(10) == b''

    serve(client, lambda: answer_parked((OK, None), False))


def test_other_threads_are_refused_and_late_answers_do_nothing():
    failures = []

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            c.sendall(b'GET /park HTTP/1.1\r\n\r\n')
            while not App.parked:
                time.sleep(0.002)
            for call in (lambda: App.parked[0].answer((OK, b''), False), App.parked[0].abort):
                with pytest.raises(RuntimeError) as caught:
                    call()
                failures.append(caught.value)

    async def abort():
        while len(failures) < 2:
            await t.sleep(0.002)
        App.parked[0].abort()
        App.parked[0].answer((OK, b''), False)

    assert serve(client, abort)['http_direct'] == 1
    App.parked[0].answer((OK, b''), False)
    App.parked[0].abort()
    assert len(failures) == 2


def test_a_full_send_queue_makes_a_protocol_that_is_told():
    def client(port):
        with socket.create_connection((HOST, port)) as c:
            c.sendall(b'GET /big HTTP/1.1\r\n\r\n')
            time.sleep(0.05)
            expected = reply(bytes(2_000_000))
            assert recv_exact(c, len(expected)) == expected

    serve(client)
    assert App.adopted[0].events[:2] == [('busy', False), ('pause', None)]


def test_a_failing_adopt_closes_the_connection():
    def adopt(transport, busy):
        raise RuntimeError('printed by the test on purpose')

    def client(port):
        with socket.create_connection((HOST, port)) as c:
            c.sendall(b'GET /a')
            assert c.recv(10) == b''

    assert serve(client, adopt=adopt)['callback_errors'] == 1


def test_silent_connections_time_out():
    def client(port):
        with socket.create_connection((HOST, port)) as a, socket.create_connection((HOST, port)) as b:
            ask(b, GET, reply(b'GET'))
            assert a.recv(10) == b'' and b.recv(10) == b''

    stats = serve(client, idle_timeout=0.2)
    assert stats['idle_closed'] == 2 and stats['http_adopted'] == 0
