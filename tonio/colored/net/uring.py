"""Completion-based io_uring sockets for the current-thread runtime. Linux only.

Run the runtime with ``current_thread=True`` and create `Uring` inside a coroutine. The runtime
thread then owns one ring and blocks only in it. Connections use a callback protocol like
asyncio's ``Protocol``::

    class Echo:
        def __init__(self, transport):
            self.transport = transport

        def data_received(self, data: bytes) -> None:
            self.transport.write(data)

        def connection_lost(self, exc) -> None: ...

    ring = Uring(max_connections=60_000)
    ring.serve([listening_socket], Echo)

Optional protocol methods are ``eof_received`` (return true to stay open for writing),
``connection_lost``, ``pause_writing`` and ``resume_writing``. Every call must come from the
runtime thread. Writes queue as ring entries and leave together at the end of the loop turn.
"""

from ..._tonio import Transport as Transport, Uring as Uring, UringServer as UringServer


__all__ = ['Transport', 'Uring', 'UringServer']
