"""RESP2 protocol: an incremental request parser and a reply encoder.

The parser is fed raw bytes as they arrive from a socket and yields complete commands. It
accepts both forms real clients send: multibulk arrays (`*2\\r\\n$3\\r\\nGET\\r\\n...`) and
inline commands (`PING\\r\\n`, as typed into telnet).
"""

from __future__ import annotations

from dataclasses import dataclass

CRLF = b"\r\n"
MAX_BULK = 512 * 1024 * 1024
MAX_INLINE = 64 * 1024


class ProtocolError(Exception):
    """The client sent bytes that are not valid RESP. Redis replies with an error and closes."""


@dataclass(frozen=True)
class SimpleString:
    value: str


@dataclass(frozen=True)
class Error:
    message: str  # including the prefix, e.g. "ERR unknown command"


class RequestParser:
    def __init__(self):
        self.buf = bytearray()

    def feed(self, data: bytes) -> list[list[bytes]]:
        """Add bytes and return every command that is now complete."""
        self.buf += data
        commands = []
        while True:
            cmd = self._parse_one()
            if cmd is None:
                return commands
            if cmd:  # empty inline lines are skipped, like Redis does
                commands.append(cmd)

    def _parse_one(self) -> list[bytes] | None:
        if not self.buf:
            return None
        if self.buf[0:1] != b"*":
            return self._inline()
        end = self.buf.find(CRLF)
        if end < 0:
            if len(self.buf) > MAX_INLINE:
                raise ProtocolError("Protocol error: too big mbulk count string")
            return None
        count = _int(self.buf[1:end], "Protocol error: invalid multibulk length")
        if count > 1024 * 1024:
            raise ProtocolError("Protocol error: invalid multibulk length")
        pos = end + 2
        if count <= 0:
            del self.buf[:pos]
            return []
        args = []
        for _ in range(count):
            if pos >= len(self.buf):
                return None
            if self.buf[pos:pos + 1] != b"$":
                got = chr(self.buf[pos])
                raise ProtocolError(f"Protocol error: expected '$', got '{got}'")
            end = self.buf.find(CRLF, pos)
            if end < 0:
                return None
            size = _int(self.buf[pos + 1:end], "Protocol error: invalid bulk length")
            if size < 0 or size > MAX_BULK:
                raise ProtocolError("Protocol error: invalid bulk length")
            start = end + 2
            if len(self.buf) < start + size + 2:
                return None
            args.append(bytes(self.buf[start:start + size]))
            pos = start + size + 2
        del self.buf[:pos]
        return args

    def _inline(self) -> list[bytes] | None:
        end = self.buf.find(b"\n")
        if end < 0:
            if len(self.buf) > MAX_INLINE:
                raise ProtocolError("Protocol error: too big inline request")
            return None
        line = bytes(self.buf[:end]).rstrip(b"\r")
        del self.buf[:end + 1]
        return split_inline(line)


def split_inline(line: bytes) -> list[bytes]:
    """Split an inline command like redis' sdssplitargs: quotes and escapes are honoured."""
    args: list[bytes] = []
    i, n = 0, len(line)
    while True:
        while i < n and line[i:i + 1].isspace():
            i += 1
        if i >= n:
            return args
        cur = bytearray()
        quote = None
        while True:
            if i >= n:
                if quote:
                    raise ProtocolError("Protocol error: unbalanced quotes in request")
                break
            c = line[i:i + 1]
            if quote == b'"':
                if c == b"\\" and i + 3 < n and line[i + 1:i + 2] == b"x" and \
                        _ishex(line[i + 2:i + 4]):
                    cur.append(int(line[i + 2:i + 4], 16))
                    i += 3
                elif c == b"\\" and i + 1 < n:
                    e = line[i + 1:i + 2]
                    cur += {b"n": b"\n", b"r": b"\r", b"t": b"\t", b"b": b"\b",
                            b"a": b"\a"}.get(e, e)
                    i += 1
                elif c == b'"':
                    if i + 1 < n and not line[i + 1:i + 2].isspace():
                        raise ProtocolError("Protocol error: unbalanced quotes in request")
                    quote = None
                    i += 1
                    break
                else:
                    cur += c
            elif quote == b"'":
                if c == b"\\" and line[i + 1:i + 2] == b"'":
                    cur += b"'"
                    i += 1
                elif c == b"'":
                    if i + 1 < n and not line[i + 1:i + 2].isspace():
                        raise ProtocolError("Protocol error: unbalanced quotes in request")
                    quote = None
                    i += 1
                    break
                else:
                    cur += c
            else:
                if c.isspace():
                    break
                if c in (b'"', b"'"):  # like redis, a quote starts quoting mid-word too
                    quote = c
                else:
                    cur += c
            i += 1
        args.append(bytes(cur))


def _ishex(b: bytes) -> bool:
    return len(b) == 2 and all(ch in b"0123456789abcdefABCDEF" for ch in b)


def _int(raw: bytes | bytearray, err: str) -> int:
    try:
        return int(bytes(raw))
    except ValueError:
        raise ProtocolError(err) from None


def encode(value) -> bytes:
    """Encode a Python reply value as RESP2.

    None -> null bulk, bytes/str -> bulk string, int/bool -> integer, list -> array,
    SimpleString -> +status, Error -> -error.
    """
    if value is None:
        return b"$-1\r\n"
    if isinstance(value, SimpleString):
        return b"+" + value.value.encode() + CRLF
    if isinstance(value, Error):
        return b"-" + value.message.encode() + CRLF
    if isinstance(value, bool):
        return b":1\r\n" if value else b":0\r\n"
    if isinstance(value, int):
        return b":" + str(value).encode() + CRLF
    if isinstance(value, str):
        value = value.encode()
    if isinstance(value, (bytes, bytearray)):
        return b"$" + str(len(value)).encode() + CRLF + bytes(value) + CRLF
    if isinstance(value, (list, tuple)):
        return b"*" + str(len(value)).encode() + CRLF + b"".join(encode(v) for v in value)
    raise TypeError(f"cannot encode {type(value).__name__}")


OK = SimpleString("OK")
