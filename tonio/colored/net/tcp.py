"""TCP streams and listeners for servers that own each connection.

On Linux `recv`, `send_all` and `accept` run natively: one await per operation,
no Python locks. Other platforms get the same interface from `owned`.
"""

import sys

from .owned import bind_listening_sockets


__all__ = ['TcpListener', 'TcpStream', 'listen']


if sys.platform == 'linux':
    from ..._tonio import TcpListener, TcpStream

    async def listen(port: int, *, host: str) -> list[TcpListener]:
        """Listen on each distinct TCP address, sharing one port even for port zero."""
        sockets = await bind_listening_sockets(port, host=host)
        listeners: list[TcpListener] = []
        try:
            for sock in sockets:
                listeners.append(TcpListener(sock.fileno()))
                # The listener owns the descriptor now. Do not close it twice.
                sock.detach()
        except BaseException:
            for sock in sockets:
                sock.close()
            for listener in listeners:
                listener.close()
            raise
        return listeners

else:
    from .owned import OwnedListener as TcpListener, OwnedStream as TcpStream, open_owned_listeners as listen
