import socket

import tonio.colored as tonio
from tonio.colored import net


def _pair():
    left, right = socket.socketpair()
    right.setblocking(False)
    sock = net.socket.socket(socket.AF_UNIX, socket.SOCK_STREAM, 0, left.detach())
    return net.SocketStream(sock), right


def test_nowait_read_after_eagain_leaves_no_stale_readiness(run):
    async def main():
        stream, peer = _pair()
        with stream.socket, peer:
            peer.send(b'x')
            assert await stream.wait_readable(1)
            assert stream.receive_some_nowait() == b'x'
            assert stream.receive_some_nowait() is stream.NotReady
            return await stream.wait_readable(0.05)

    assert run(main()) is False


def test_nowait_read_clears_readiness_after_an_edge_the_reader_never_saw(run):
    # An armed wait that found readiness cached stores its tick. A write edge then moves the tick on,
    # and the clear after EAGAIN must still use the tick of its own syscall, not the stored one.
    async def main():
        stream, peer = _pair()
        with stream.socket, peer:
            peer.send(b'x')
            assert await stream.wait_readable(1)
            assert await stream.wait_readable(1)
            assert stream.receive_some_nowait() == b'x'
            filled = 0
            while True:
                try:
                    filled += stream.socket._sock.send(b'0' * 65536)
                except BlockingIOError:
                    break
            while filled > 0:
                try:
                    filled -= len(peer.recv(1 << 20))
                except BlockingIOError:
                    break
            await tonio.sleep(0.2)
            assert stream.receive_some_nowait() is stream.NotReady
            return await stream.wait_readable(0.05)

    assert run(main()) is False
