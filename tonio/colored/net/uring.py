"""Completion-based io_uring sockets for the current-thread runtime. Linux only.

Run the runtime with ``current_thread=True`` and create `Uring` inside a coroutine. The runtime
thread then owns one ring and blocks only in it. There are two ways to use a connection.

Streams give one coroutine per connection, with the same calls as the epoll streams::

    ring = Uring(max_connections=60_000)
    acceptor = ring.listen(await listen_sockets(8080, host='127.0.0.1'))
    stream = await acceptor.accept()
    data = await stream.recv(8192)        # b'' once the peer has closed its side
    await stream.send_all(b'reply')       # queued, goes out with the turn's one io_uring_enter
    stream.close()                        # sends what is queued first

Callbacks use a protocol like asyncio's ``Protocol``::

    class Echo:
        def __init__(self, transport):
            self.transport = transport

        def data_received(self, data: bytes) -> None:
            self.transport.write(data)

        def connection_lost(self, exc) -> None: ...

    ring.serve([listening_socket], Echo)

Optional protocol methods are ``eof_received`` (return true to stay open for writing),
``connection_lost``, ``pause_writing`` and ``resume_writing``. Every call must come from the
runtime thread. Writes queue as ring entries and leave together at the end of the loop turn.
"""

import errno
import socket
from contextlib import ExitStack

import tonio.colored as t

from ..._tonio import (
    Transport as Transport,
    Uring as Uring,
    UringAcceptor as UringAcceptor,
    UringServer as UringServer,
    UringStream as UringStream,
    ring_stats as ring_stats,
)


__all__ = ['Transport', 'Uring', 'UringAcceptor', 'UringServer', 'UringStream', 'listen_sockets', 'ring_stats']


async def listen_sockets(port: int, *, host: str) -> list[socket.socket]:
    """Listening nonblocking TCP sockets, one per distinct address, sharing one port even for port zero."""
    if not 0 <= port <= 65535:
        raise OverflowError('port must be in 0..65535')
    addresses = await t.spawn_blocking(socket.getaddrinfo, host, port, 0, socket.SOCK_STREAM, 0, socket.AI_PASSIVE)
    socks: list[socket.socket] = []
    with ExitStack() as cleanup:
        for family, kind, proto, _, address in dict.fromkeys(addresses):
            try:
                sock = socket.socket(family, kind, proto)
            except OSError as exc:
                if exc.errno == errno.EAFNOSUPPORT:
                    continue
                raise
            cleanup.callback(sock.close)
            sock.setblocking(False)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            if family == socket.AF_INET6:
                sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
            sock.bind((address[0], port, *address[2:]))
            # Accepted sockets inherit this on Linux. No call per connection.
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sock.listen(4096)
            socks.append(sock)
            if port == 0:
                port = sock.getsockname()[1]
        if not socks:
            raise OSError(errno.EAFNOSUPPORT, 'no supported TCP address')
        cleanup.pop_all()
    return socks
