"""Completion-based io_uring sockets for the current-thread runtime. Linux only.

Run the runtime with ``current_thread=True`` and create `Uring` inside a coroutine. The runtime
thread then owns one ring and blocks only in it. There are two ways to use a connection.

Streams give one coroutine per connection, with the same calls as `tonio.colored.net.tcp`::

    listener, = await listen(8080, host='127.0.0.1', max_connections=60_000)
    stream = await listener.accept()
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

``ring.serve_http`` answers whole HTTP/1.1 requests with one call to a handler and no object per
connection. It makes a protocol only for a connection that needs more, such as a request that
arrives in parts. `goroutines.serve_http` shows how to use it.
"""

import errno
import socket
from contextlib import ExitStack
from collections.abc import Awaitable

import tonio.colored as t

from ..._tonio import (
    HttpExchange as HttpExchange,
    Transport as Transport,
    Uring as Uring,
    UringAcceptor as UringAcceptor,
    UringServer as UringServer,
    UringStream as UringStream,
    ring_stats as ring_stats,
)


__all__ = [
    'HttpExchange',
    'Transport',
    'Uring',
    'UringAcceptor',
    'UringListener',
    'UringServer',
    'UringStream',
    'listen',
    'listen_sockets',
    'ring_stats',
]


async def listen_sockets(port: int, *, host: str, listeners: int = 1) -> list[socket.socket]:
    """Listening nonblocking TCP sockets, sharing one port even for port zero.

    Each distinct address gets ``listeners`` sockets. More than one share the address through ``SO_REUSEPORT``,
    and the kernel spreads new connections over their listen queues.
    """
    if not 0 <= port <= 65535:
        raise OverflowError('port must be in 0..65535')
    if listeners < 1:
        raise ValueError('listeners must be positive')
    addresses = await t.spawn_blocking(socket.getaddrinfo, host, port, 0, socket.SOCK_STREAM, 0, socket.AI_PASSIVE)
    socks: list[socket.socket] = []
    with ExitStack() as cleanup:
        for family, kind, proto, _, address in [a for a in dict.fromkeys(addresses) for _ in range(listeners)]:
            try:
                sock = socket.socket(family, kind, proto)
            except OSError as exc:
                if exc.errno == errno.EAFNOSUPPORT:
                    continue
                raise
            cleanup.callback(sock.close)
            sock.setblocking(False)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            if listeners > 1:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            if family == socket.AF_INET6:
                sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
            sock.bind((address[0], port, *address[2:]))
            # Accepted sockets inherit this on Linux. No call per connection.
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sock.listen(4096)
            # Accepted sockets acknowledge a request together with its reply. listen() resets this, so it comes after.
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_QUICKACK, 0)
            socks.append(sock)
            if port == 0:
                port = sock.getsockname()[1]
        if not socks:
            raise OSError(errno.EAFNOSUPPORT, 'no supported TCP address')
        cleanup.pop_all()
    return socks


class UringListener:
    """The listening side returned by `listen`. It owns the ring and the sockets, and closes them in order."""

    __slots__ = ('_acceptor', '_closed', '_ring', '_sockets', 'port')

    def __init__(self, ring: Uring, sockets: list[socket.socket]) -> None:
        self._ring = ring
        self._sockets = sockets
        self._acceptor = ring.listen(sockets)
        self._closed = False
        self.port: int = sockets[0].getsockname()[1]

    def accept(self) -> Awaitable[UringStream]:
        return self._acceptor.accept()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self._acceptor.close()
        finally:
            try:
                self._ring.close()
            finally:
                for sock in self._sockets:
                    sock.close()


async def listen(
    port: int,
    *,
    host: str,
    max_connections: int = 60_000,
    idle_timeout: float | None = None,
    direct: bool = False,
    table_size: int | None = None,
    listeners: int = 1,
    wait_min: int = 1,
    wait_max: float | None = None,
    lazy_rings: bool = False,
    open_rings: bool = False,
) -> list[UringListener]:
    """Create this thread's ring and listen on it. One listener serves every address of the host.

    ``listeners`` sockets share each address through ``SO_REUSEPORT``. A listen queue holds at most
    ``net.core.somaxconn`` connections, and 64 accepts stay in flight per socket, so more sockets hold more
    waiting connections and accept faster during a burst.

    With ``wait_min`` above one, an idle loop sleeps until that many completions are ready or ``wait_max``
    seconds pass, so a busy server handles more requests per pass and enters the kernel less often.

    With ``lazy_rings=True``, the loop enters each extra ring at most once per pass and skips idle rings.
    The loop checks for ready completions on every ring before it waits on the first ring.
    A completion that arrives during the wait may still need the next pass.

    With ``open_rings=True`` every ring ``max_connections`` needs is opened now, not while serving. That takes
    memory for rings that may stay empty.

    With ``direct=True`` accepted sockets are io_uring direct descriptors: they live in fixed-file tables
    of the rings, not in the process descriptor table, so ``max_connections`` may exceed ``RLIMIT_NOFILE``.
    The kernel refuses a table larger than the soft ``RLIMIT_NOFILE`` (io_sqe_files_register), so each ring
    holds at most that many connections and rings are added to reach ``max_connections`` (``table_size``
    sets the entries per ring; it defaults to the soft limit). Accepting stops, nothing is reset, when every
    table is full or ``max_connections`` is open.

    Raises RuntimeError if the kernel has no usable io_uring, if the runtime is not the current-thread
    runtime, or if this thread already has a ring. Close the listener last, after its streams.
    """
    try:
        ring = Uring(
            max_connections=max_connections,
            idle_timeout=idle_timeout,
            direct=direct,
            table_size=table_size,
            wait_min=wait_min,
            wait_max=wait_max,
            lazy_rings=lazy_rings,
            open_rings=open_rings,
        )
    except OSError as exc:
        raise RuntimeError(f'io_uring is not available here: {exc}') from exc
    try:
        sockets = await listen_sockets(port, host=host, listeners=listeners)
        try:
            return [UringListener(ring, sockets)]
        except BaseException:
            for sock in sockets:
                sock.close()
            raise
    except BaseException:
        ring.close()
        raise
