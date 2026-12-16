import sys

import pytest

from tonio.http import BodyTooLarge, Head, HeadError, HeadParser, HeadTooLarge


GET = b'GET /feed?limit=5 HTTP/1.1\r\nHost: x\r\nAuthorization:  Bearer t \r\nX-A: 1\r\nx-a: 2\r\n\r\n'


def test_fields():
    head = HeadParser(['authorization', 'x-a', 'missing']).parse(GET)
    assert isinstance(head, Head)
    assert (head.method, head.target, head.path, head.query) == (b'GET', b'/feed?limit=5', b'/feed', b'limit=5')
    assert head.minor_version == 1
    assert head.keep_alive
    assert head.content_length is None
    assert head.size == len(GET)
    assert head.headers == (b'Bearer t', b'1, 2', None)
    assert head.all_headers is None


def test_wanted_names_are_case_insensitive_and_ordered():
    head = HeadParser(['X-A', 'HOST']).parse(GET)
    assert head.headers == (b'1, 2', b'x')


def test_target_without_query():
    head = HeadParser().parse(b'GET /a HTTP/1.1\r\n\r\n')
    assert head.path == b'/a'
    assert head.query is None
    assert head.headers == ()
    head = HeadParser().parse(b'GET /a? HTTP/1.1\r\n\r\n')
    assert head.path == b'/a'
    assert head.query == b''


def test_partial_and_start():
    parser = HeadParser()
    assert parser.parse(b'') is None
    assert parser.parse(GET[:-1]) is None
    two = GET + b'POST /p HTTP/1.1\r\nContent-Length: 3\r\n\r\nabc'
    first = parser.parse(two)
    second = parser.parse(two, first.size)
    assert second.method == b'POST'
    assert second.content_length == 3
    assert two[first.size + second.size :] == b'abc'
    assert parser.parse(two, len(two)) is None
    with pytest.raises(ValueError):
        parser.parse(two, len(two) + 1)


def test_every_split_gives_the_same_head():
    parser = HeadParser(['authorization'])
    whole = parser.parse(GET)
    for cut in range(len(GET)):
        assert parser.parse(GET[:cut]) is None
    again = parser.parse(GET + b'tail')
    assert again.size == whole.size
    assert again.headers == whole.headers


@pytest.mark.parametrize(
    ('version', 'line', 'expected'),
    [
        (b'HTTP/1.1', b'', True),
        (b'HTTP/1.1', b'Connection: close\r\n', False),
        (b'HTTP/1.1', b'Connection: Keep-Alive, CLOSE\r\n', False),
        (b'HTTP/1.1', b'Connection: keep-alive\r\n', True),
        (b'HTTP/1.1', b'Connection: closed\r\n', True),
        (b'HTTP/1.0', b'', False),
        (b'HTTP/1.0', b'Connection: keep-alive\r\n', True),
        (b'HTTP/1.0', b'Connection: keep-alive, close\r\n', False),
    ],
)
def test_keep_alive(version, line, expected):
    head = HeadParser().parse(b'GET / ' + version + b'\r\n' + line + b'\r\n')
    assert head.keep_alive is expected


def test_content_length():
    parser = HeadParser(max_content_length=100)
    assert parser.parse(b'POST / HTTP/1.1\r\ncontent-length:  42 \r\n\r\n').content_length == 42
    assert parser.parse(b'POST / HTTP/1.1\r\nContent-Length: 100\r\n\r\n').content_length == 100


@pytest.mark.parametrize('bad', [b'-1', b'+1', b'1,1', b'0x1', b'', b'1 1', b'99999999999999999999999'])
def test_bad_content_length(bad):
    with pytest.raises(HeadError):
        HeadParser(max_content_length=100).parse(b'POST / HTTP/1.1\r\nContent-Length: ' + bad + b'\r\n\r\n')


def test_content_length_conflicts():
    parser = HeadParser(max_content_length=100)
    with pytest.raises(HeadError):
        parser.parse(b'POST / HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 1\r\n\r\n')
    with pytest.raises(HeadError):
        parser.parse(b'POST / HTTP/1.1\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n')
    with pytest.raises(BodyTooLarge):
        parser.parse(b'POST / HTTP/1.1\r\nContent-Length: 101\r\n\r\n')
    assert HeadParser().parse(b'POST / HTTP/1.1\r\nContent-Length: 101\r\n\r\n').content_length == 101


def test_exception_hierarchy():
    assert issubclass(HeadTooLarge, HeadError)
    assert issubclass(BodyTooLarge, HeadError)
    assert issubclass(HeadError, ValueError)


def test_limits():
    parser = HeadParser(max_head=64, max_headers=2)
    with pytest.raises(HeadTooLarge):
        parser.parse(b'GET / HTTP/1.1\r\nX: ' + b'a' * 100)
    with pytest.raises(HeadTooLarge):
        parser.parse(b'GET / HTTP/1.1\r\nX: ' + b'a' * 100 + b'\r\n\r\n')
    with pytest.raises(HeadError):
        parser.parse(b'GET / HTTP/1.1\r\nA: 1\r\nB: 2\r\nC: 3\r\n\r\n')
    assert parser.parse(b'GET / HTTP/1.1\r\nA: 1\r\nB: 2\r\n\r\n') is not None


def test_head_size_limit_applies_from_start():
    parser = HeadParser(max_head=40)
    first = b'GET / HTTP/1.1\r\nX: 1\r\n\r\n'
    assert parser.parse(first * 3, len(first)).size == len(first)


@pytest.mark.parametrize(
    'make',
    [
        lambda: HeadParser(max_headers=0),
        lambda: HeadParser(max_headers=513),
        lambda: HeadParser(['a b']),
        lambda: HeadParser(['']),
        lambda: HeadParser(['a', 'A']),
        lambda: HeadParser(['x'] * 17),
    ],
)
def test_bad_parser_arguments(make):
    with pytest.raises(ValueError):
        make()


def test_wanted_must_be_a_sequence_of_names():
    with pytest.raises(TypeError):
        HeadParser('authorization')


@pytest.mark.parametrize(
    'bad',
    [
        b'GET / HTTP/2.0\r\n\r\n',
        b'G@T / HTTP/1.1\r\n\r\n',
        b'GET /a b HTTP/1.1\r\n\r\n',
        b'GET / HTTP/1.1\r\nbad line\r\n\r\n',
        b'GET / HTTP/1.1\r\nHost : x\r\n\r\n',
        b'GET / HTTP/1.1\r\nX: a\rb\r\n\r\n',
        b'GET / HTTP/1.1\r\nX: 1\r\n folded\r\n\r\n',
        b'GET / HTTP/1.1\r\nX: \x00\r\n\r\n',
    ],
)
def test_malformed(bad):
    with pytest.raises(HeadError):
        HeadParser().parse(bad)


def test_lenient_forms():
    parser = HeadParser(['host'])
    leading = b'\r\nGET / HTTP/1.1\r\nHost: x\r\n\r\n'
    assert parser.parse(leading).size == len(leading)
    assert parser.parse(b'GET / HTTP/1.1\nHost: x\n\n').headers == (b'x',)
    assert parser.parse(b'GET /\xc3\xa9 HTTP/1.1\r\n\r\n').target == b'/\xc3\xa9'


def test_repeated_wanted_headers_join_with_a_comma():
    head = HeadParser(['x-a']).parse(b'GET / HTTP/1.1\r\nx-a:  1 \r\nX-A: 2\r\nX-a: 3\r\n\r\n')
    assert head.headers == (b'1, 2, 3',)


def test_known_methods_are_shared_objects():
    parser = HeadParser()
    one = parser.parse(b'GET / HTTP/1.1\r\n\r\n')
    two = parser.parse(b'GET /b HTTP/1.1\r\n\r\n')
    assert one.method is two.method
    assert parser.parse(b'BREW / HTTP/1.1\r\n\r\n').method == b'BREW'


def test_all_headers():
    head = HeadParser(all_headers=True).parse(GET)
    assert head.all_headers == ((b'Host', b'x'), (b'Authorization', b'Bearer t'), (b'X-A', b'1'), (b'x-a', b'2'))


def test_gil_stays_off_when_free_threaded():
    if not hasattr(sys, '_is_gil_enabled'):
        pytest.skip('no GIL switch')
    assert not sys._is_gil_enabled()
