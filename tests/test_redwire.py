import asyncio
import re

import pytest

from redwire import Error, Keyspace, ProtocolError, RequestParser, Server, SimpleString, encode
from redwire.resp import split_inline


class FakeClock:
    def __init__(self, t=1_700_000_000.0):
        self.t = t

    def __call__(self):
        return self.t


@pytest.fixture
def ks():
    clock = FakeClock()
    k = Keyspace(clock)
    k.clock_obj = clock
    return k


def run(ks, *args):
    return ks.execute([a if isinstance(a, bytes) else str(a).encode() for a in args])


# protocol

def test_parser_handles_split_and_pipelined_input():
    p = RequestParser()
    wire = b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n*1\r\n$4\r\nPING\r\n"
    got = []
    for i in range(len(wire)):  # feed one byte at a time
        got += p.feed(wire[i:i + 1])
    assert got == [[b"GET", b"foo"], [b"PING"]]
    assert p.buf == bytearray()


def test_bulk_strings_are_binary_safe():
    p = RequestParser()
    assert p.feed(b"*2\r\n$3\r\nSET\r\n$4\r\na\r\nb\r\n") == [[b"SET", b"a\r\nb"]]


def test_inline_commands_and_quotes():
    p = RequestParser()
    assert p.feed(b"SET k \"hello world\"\r\n\r\nGET k\n") == [
        [b"SET", b"k", b"hello world"], [b"GET", b"k"]]
    assert split_inline(rb'"\x41\n" ' + b"'it\\'s'") == [b"A\n", b"it's"]
    with pytest.raises(ProtocolError, match="unbalanced"):
        split_inline(b'"abc')
    with pytest.raises(ProtocolError, match="unbalanced"):
        split_inline(b'"abc"def')


@pytest.mark.parametrize("wire,msg", [
    (b"*x\r\n", "invalid multibulk length"),
    (b"*1\r\n:3\r\n", "expected '$', got ':'"),
    (b"*1\r\n$-5\r\n", "invalid bulk length"),
])
def test_protocol_errors(wire, msg):
    with pytest.raises(ProtocolError, match=re.escape(msg)):
        RequestParser().feed(wire)


def test_encode():
    assert encode([b"a", None, 3, SimpleString("OK"), Error("ERR x"), []]) == (
        b"*6\r\n$1\r\na\r\n$-1\r\n:3\r\n+OK\r\n-ERR x\r\n*0\r\n")


# commands

def test_set_get_and_options(ks):
    assert run(ks, "SET", "k", "v") == SimpleString("OK")
    assert run(ks, "GET", "k") == b"v"
    assert run(ks, "SET", "k", "w", "NX") is None
    assert run(ks, "SET", "k", "w", "XX", "GET") == b"v"
    assert run(ks, "SET", "new", "x", "XX") is None
    assert run(ks, "SET", "k", "v", "NX", "XX") == Error("ERR syntax error")
    assert run(ks, "SET", "k", "v", "EX", "0") == Error(
        "ERR invalid expire time in 'set' command")
    assert run(ks, "SET", "k", "v", "EX", "1.5") == Error(
        "ERR value is not an integer or out of range")
    assert run(ks, "SET", "k") == Error("ERR wrong number of arguments for 'set' command")


def test_expiry_is_lazy_and_exact(ks):
    run(ks, "SET", "k", "v", "PX", "1500")
    assert run(ks, "TTL", "k") == 2  # Redis rounds to the nearest second
    assert run(ks, "PTTL", "k") == 1500
    ks.clock_obj.t += 1.499
    assert run(ks, "GET", "k") == b"v"
    ks.clock_obj.t += 0.001
    assert run(ks, "GET", "k") is None
    assert run(ks, "TTL", "k") == -2
    assert "k" not in ks.data


def test_expire_flags_and_keepttl(ks):
    run(ks, "SET", "k", "v")
    assert run(ks, "TTL", "k") == -1
    assert run(ks, "EXPIRE", "k", "100", "XX") == 0
    assert run(ks, "EXPIRE", "k", "100", "GT") == 0  # no TTL counts as infinite
    assert run(ks, "EXPIRE", "k", "100", "NX") == 1
    assert run(ks, "EXPIRE", "k", "50", "GT") == 0
    assert run(ks, "EXPIRE", "k", "50", "LT") == 1
    assert run(ks, "EXPIRE", "k", "5", "GT", "LT") == Error(
        "ERR GT and LT options at the same time are not compatible")
    assert run(ks, "EXPIRE", "k", "5", "FOO") == Error("ERR Unsupported option FOO")
    run(ks, "SET", "k", "w", "KEEPTTL")
    assert run(ks, "TTL", "k") == 50
    run(ks, "SET", "k", "x")
    assert run(ks, "TTL", "k") == -1
    assert run(ks, "EXPIRE", "k", "-1") == 1
    assert run(ks, "EXISTS", "k") == 0


@pytest.mark.parametrize("value,ok", [
    ("10", True), ("-3", True), ("007", False), (" 1", False), ("+1", False), ("1e3", False),
    ("9223372036854775807", True), ("9223372036854775808", False), ("-0", False), ("", False),
])
def test_incr_integer_parsing(ks, value, ok):
    run(ks, "SET", "n", value)
    reply = run(ks, "INCRBY", "n", "0")
    assert (reply == Error("ERR value is not an integer or out of range")) != ok


def test_incr_overflow_and_types(ks):
    assert run(ks, "INCR", "c") == 1
    assert run(ks, "DECRBY", "c", "5") == -4
    run(ks, "SET", "big", "9223372036854775807")
    assert run(ks, "INCR", "big") == Error("ERR increment or decrement would overflow")
    assert run(ks, "APPEND", "c", "0") == 3
    assert run(ks, "GET", "c") == b"-40"
    assert run(ks, "STRLEN", "missing") == 0


def test_multi_key_commands(ks):
    assert run(ks, "MSET", "a", "1", "b", "2") == SimpleString("OK")
    assert run(ks, "MGET", "a", "nope", "b") == [b"1", None, b"2"]
    assert sorted(run(ks, "KEYS", "*")) == [b"a", b"b"]
    assert run(ks, "EXISTS", "a", "a", "z") == 2
    assert run(ks, "DEL", "a", "z") == 1
    assert run(ks, "DBSIZE") == 1
    assert run(ks, "TYPE", "b") == SimpleString("string")
    assert run(ks, "TYPE", "a") == SimpleString("none")


def test_unknown_command_text(ks):
    assert run(ks, "FOO", "x", "y") == Error(
        "ERR unknown command 'FOO', with args beginning with: 'x' 'y' ")


def test_over_tcp():
    async def scenario():
        srv = await Server().start("127.0.0.1", 0)
        port = srv.sockets[0].getsockname()[1]
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\nhi\r\nGET k\r\nPING\r\n")
        await writer.drain()
        want = b"+OK\r\n$2\r\nhi\r\n+PONG\r\n"
        got = b""
        while len(got) < len(want):
            got += await reader.read(100)
        writer.close()
        srv.close()
        await srv.wait_closed()
        return got

    assert asyncio.run(scenario()) == b"+OK\r\n$2\r\nhi\r\n+PONG\r\n"
