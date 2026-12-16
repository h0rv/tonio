"""A close edge that arrives with the last bytes must survive the retry after EAGAIN."""

import socket
import time
from collections.abc import Awaitable, Callable
from typing import Any

import tonio.colored as tonio
from tonio.colored.net.owned import OwnedStream


type Run = Callable[[Awaitable[None]], None]


class _Interposed:
    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self.after_eagain: Callable[[], None] | None = None

    def recv(self, size: int) -> bytes:
        if self.after_eagain is not None:
            hook, self.after_eagain = self.after_eagain, None
            hook()
            raise BlockingIOError
        return self._sock.recv(size)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._sock, name)


def test_close_edge_seen_after_eagain_is_not_erased_by_a_short_read(run: Run) -> None:
    # The reader gets EAGAIN. Before it arms, the last bytes and the close of the peer arrive and the
    # poller records both. The retry after EAGAIN reads the bytes, a short read. The next recv must
    # still return the end of the stream and must not wait for an edge that was already delivered.
    reader, writer = socket.socketpair()
    reader.setblocking(False)
    proxy = _Interposed(reader)
    stream = OwnedStream._from_socket(proxy)  # type: ignore[arg-type]

    def peer_sends_the_tail_and_closes() -> None:
        writer.send(b'x')
        writer.shutdown(socket.SHUT_WR)
        time.sleep(0.2)

    async def main() -> None:
        async def warm_up() -> None:
            await tonio.sleep(0.05)
            writer.send(b'w')

        async with tonio.scope() as scope:
            scope.spawn(warm_up())
            assert await stream.recv(1) == b'w'
        proxy.after_eagain = peer_sends_the_tail_and_closes
        assert await stream.recv(10) == b'x'
        rest, completed = await tonio.time.timeout(stream.recv(10), 3)
        assert completed, 'recv waited for a close edge that had already been delivered'
        assert rest == b''

    try:
        run(main())
    finally:
        stream.close()
        writer.close()
