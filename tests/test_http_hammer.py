import random
import re
import threading

import pytest

from tonio.http import BodyTooLarge, Head, HeadError, HeadParser, HeadTooLarge


SEEDS = [
    b'GET /feed HTTP/1.1\r\nHost: localhost:3000\r\nAccept: application/json\r\nUser-Agent: local\r\n\r\n',
    b'POST /items/12/update HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer abc.def.ghi\r\nContent-Type: application/json\r\nContent-Length: 0\r\n\r\n',
    b'POST /items?x=1&y=2 HTTP/1.1\r\nauthorization:   Bearer t  \r\nCONTENT-LENGTH: 16\r\nConnection: keep-alive, Close\r\n\r\n{"body":"hello"}',
    b'GET / HTTP/1.0\r\nConnection: keep-alive\r\nX-A: 1\r\nX-A: 2\r\n\r\n',
    b'PUT /a HTTP/1.1\nHost: x\nTransfer-Encoding: chunked\n\n',
    b'GET /feed HTTP/1.1\r\nAuthorization: a\r\nauthorization: b\r\nAUTHORIZATION: c\r\n\r\nGET /feed HTTP/1.1\r\n\r\n',
]
WANTED = [[], ['authorization'], ['authorization', 'transfer-encoding'], ['host', 'x-a', 'cookie', 'content-type']]
LIMITS = [
    (16388, 100, 16384, True),
    (16388, 100, None, False),
    (64, 8, 5, True),
    (300, 512, 100, True),
    (1, 1, 0, False),
]
LINE = re.compile(rb'\A(?:\r?\n)*([^ \r\n]+) ([^ \r\n]+) HTTP/1\.([01])\r?\n')
TOKEN = set(b"!#$%&'*+-.^_`|~0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")


def mutate(rng: random.Random, data: bytes) -> bytes:
    data = bytearray(data)
    for _ in range(rng.randrange(0, 6)):
        if not data:
            data = bytearray(rng.choice(SEEDS))
        i = rng.randrange(len(data))
        match rng.randrange(7):
            case 0:
                data[i] = rng.randrange(256)
            case 1:
                data.insert(i, rng.choice([0, 9, 10, 13, 32, 58, 127, 128, 255, 44, 63, 59]))
            case 2:
                del data[i]
            case 3:
                data[i : i + 1] = data[i : i + 1] * rng.randrange(2, 40)
            case 4:
                j = rng.randrange(len(data))
                data[min(i, j) : max(i, j)] = b''
            case 5:
                data[i:i] = rng.choice(SEEDS)
            case _:
                data[i:i] = b'X-%d: %s\r\n' % (rng.randrange(1000), b'v' * rng.randrange(0, 200))
    return bytes(data)


def generate(rng: random.Random) -> bytes:
    match rng.randrange(10):
        case 0:
            return bytes(rng.randrange(256) for _ in range(rng.randrange(0, 500)))
        case 1:
            return rng.choice(SEEDS) + bytes(rng.randrange(256) for _ in range(rng.randrange(0, 50)))
        case 2:
            return (
                b'GET / HTTP/1.1\r\n'
                + b''.join(b'H%d: %d\r\n' % (i, i) for i in range(rng.randrange(0, 700)))
                + b'\r\n'
            )
        case 3:
            return b'GET /' + b'a' * rng.randrange(0, 40000) + rng.choice([b'', b' HTTP/1.1\r\n\r\n'])
        case _:
            return mutate(rng, rng.choice(SEEDS))


def check(wanted: list[str], data: bytes, start: int, head: Head) -> None:
    assert 0 < head.size <= len(data) - start
    raw = data[start : start + head.size]
    assert re.search(rb'\n\r?\n\Z', raw), raw[-8:]
    match = LINE.match(raw)
    assert match, raw[:60]
    assert head.method == match.group(1)
    assert head.target == match.group(2)
    assert head.minor_version == int(match.group(3))
    path, sep, query = head.target.partition(b'?')
    assert head.path == path
    assert head.query == (query if sep else None)
    assert all(b in TOKEN for b in head.method)
    assert len(head.headers) == len(wanted)
    assert isinstance(head.keep_alive, bool)
    if head.all_headers is None:
        return
    lowered = [(n.lower(), v) for n, v in head.all_headers]
    assert all(n and all(b in TOKEN for b in n) for n, _ in head.all_headers)
    for slot, name in enumerate(wanted):
        values = [v for n, v in lowered if n == name.encode()]
        assert head.headers[slot] == (b', '.join(values) if values else None), name
    lengths = [v for n, v in lowered if n == b'content-length']
    assert (head.content_length is None) == (not lengths)
    if lengths:
        assert len(lengths) == 1
        assert lengths[0].isdigit()
        assert head.content_length == int(lengths[0])
    tokens = {t.strip().lower() for n, v in lowered if n == b'connection' for t in v.split(b',')}
    assert head.keep_alive == (b'close' not in tokens and (head.minor_version == 1 or b'keep-alive' in tokens))
    assert not (any(n == b'transfer-encoding' for n, _ in lowered) and lengths)


def fuzz_worker(
    index: int,
    rounds: int,
    parsers: list[tuple[list[str], HeadParser]],
    failures: list[BaseException],
    parsed: list[int],
):
    rng = random.Random(1000 + index)
    try:
        for _ in range(rounds):
            wanted, parser = rng.choice(parsers)
            data = generate(rng)
            start = rng.choice([0, 0, 0, rng.randrange(0, len(data) + 1), len(data) + rng.randrange(0, 3)])
            try:
                head = parser.parse(data, start)
            except HeadTooLarge, BodyTooLarge, HeadError:
                continue
            except ValueError:
                assert start > len(data)
                continue
            if head is not None:
                check(wanted, data, start, head)
                parsed[index] += 1
    except BaseException as error:
        failures.append(error)


def test_random_and_mutated_heads_from_four_threads():
    parsers = [
        (
            wanted,
            HeadParser(wanted, max_head=head, max_headers=headers, max_content_length=length, all_headers=everything),
        )
        for wanted in WANTED
        for head, headers, length, everything in LIMITS
    ]
    failures: list[BaseException] = []
    parsed = [0] * 4
    pool = [threading.Thread(target=fuzz_worker, args=(i, 6000, parsers, failures, parsed)) for i in range(4)]
    for thread in pool:
        thread.start()
    for thread in pool:
        thread.join()
    assert not failures, failures[:3]
    assert all(count > 100 for count in parsed), parsed


CASES = [
    (b'GET /feed HTTP/1.1\r\nHost: h\r\nAccept: a\r\n\r\n', (b'GET', b'/feed', None, None, True, None)),
    (
        b'POST /items/9/update?x=1 HTTP/1.1\r\nAuthorization: Bearer q\r\nContent-Length: 0\r\n\r\n',
        (b'POST', b'/items/9/update', b'x=1', b'Bearer q', True, 0),
    ),
    (
        b'POST /items HTTP/1.1\r\nauthorization: Bearer r\r\nConnection: close\r\nContent-Length: 12\r\n\r\nbodybodybody',
        (b'POST', b'/items', None, b'Bearer r', False, 12),
    ),
]


def test_one_parser_shared_by_many_threads():
    parser = HeadParser(['authorization', 'transfer-encoding'], all_headers=True)
    failures: list[str] = []

    def work():
        for i in range(3000):
            data, want = CASES[i % len(CASES)]
            head = parser.parse(data)
            got = (head.method, head.path, head.query, head.headers[0], head.keep_alive, head.content_length)
            if got != want or head.size != data.find(b'\r\n\r\n') + 4 or head.headers[1] is not None:
                failures.append(repr((got, want)))
                return

    pool = [threading.Thread(target=work) for _ in range(4)]
    for thread in pool:
        thread.start()
    for thread in pool:
        thread.join()
    assert not failures, failures[:3]


@pytest.mark.parametrize('cut', range(1, 40, 7))
def test_parse_of_a_growing_buffer_matches_the_whole(cut):
    parser = HeadParser(['authorization'])
    data = CASES[1][0]
    buf = b''
    head = None
    for i in range(0, len(data), cut):
        buf += data[i : i + cut]
        head = parser.parse(buf)
        if head is not None:
            break
    assert head is not None
    assert head.size == data.find(b'\r\n\r\n') + 4
