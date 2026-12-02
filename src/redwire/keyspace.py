"""The keyspace and the first command set: strings, keys and expiry.

Replies and error texts are written to match Redis 7.2, because the success bar is a
differential test against a real redis-server (not yet run: no server on the dev machine). The clock is injected so expiry can be tested without
sleeping.
"""

from __future__ import annotations

import fnmatch
import time
from typing import Callable

from .resp import OK, Error, SimpleString

WRONGTYPE = Error("WRONGTYPE Operation against a key holding the wrong kind of value")
NOT_INT = Error("ERR value is not an integer or out of range")
SYNTAX = Error("ERR syntax error")
OVERFLOW = Error("ERR increment or decrement would overflow")
INT64_MIN, INT64_MAX = -(2**63), 2**63 - 1


def wrong_args(name: str) -> Error:
    return Error(f"ERR wrong number of arguments for '{name}' command")


def parse_int(raw: bytes) -> int | None:
    """Parse like Redis' string2ll: no spaces, no '+', no leading zeros, 64-bit range."""
    s = raw.decode("latin-1")
    if not s or len(s) > 20:
        return None
    body = s[1:] if s[0] == "-" else s
    if not body.isdigit() or not body.isascii() or (len(body) > 1 and body[0] == "0"):
        return None
    if s == "-0":
        return None
    v = int(s)
    return v if INT64_MIN <= v <= INT64_MAX else None


class Keyspace:
    def __init__(self, clock: Callable[[], float] = time.time):
        self.data: dict[bytes, object] = {}
        self.expires: dict[bytes, int] = {}  # key -> absolute unix time in ms
        self.clock = clock

    def now_ms(self) -> int:
        return int(self.clock() * 1000)

    # low level access with lazy expiry

    def get(self, key: bytes):
        exp = self.expires.get(key)
        if exp is not None and exp <= self.now_ms():
            self.delete(key)
            return None
        return self.data.get(key)

    def delete(self, key: bytes) -> bool:
        self.expires.pop(key, None)
        return self.data.pop(key, None) is not None

    def set(self, key: bytes, value, keep_ttl: bool = False):
        self.data[key] = value
        if not keep_ttl:
            self.expires.pop(key, None)

    def get_str(self, key: bytes):
        v = self.get(key)
        if v is not None and not isinstance(v, bytes):
            return WRONGTYPE
        return v

    # command dispatch

    def execute(self, args: list[bytes]):
        if not args:
            return Error("ERR empty command")
        name = args[0].decode("latin-1").lower()
        spec = COMMANDS.get(name)
        if spec is None:
            shown = " ".join(f"'{a.decode('latin-1')}'" for a in args[1:])
            return Error(f"ERR unknown command '{args[0].decode('latin-1')}', "
                         f"with args beginning with: {shown}" + (" " if shown else ""))
        handler, arity = spec
        if (arity >= 0 and len(args) != arity) or (arity < 0 and len(args) < -arity):
            return wrong_args(name)
        return handler(self, args[1:])

    # strings

    def cmd_get(self, a):
        return self.get_str(a[0])

    def cmd_set(self, a):
        key, value = a[0], a[1]
        nx = xx = get = keepttl = False
        expire_at: int | None = None
        i = 2
        while i < len(a):
            opt = a[i].upper()
            if opt == b"NX" and not xx:
                nx = True
            elif opt == b"XX" and not nx:
                xx = True
            elif opt == b"GET":
                get = True
            elif opt == b"KEEPTTL" and expire_at is None:
                keepttl = True
            elif opt in (b"EX", b"PX", b"EXAT", b"PXAT") and expire_at is None and \
                    not keepttl and i + 1 < len(a):
                n = parse_int(a[i + 1])
                if n is None:
                    return NOT_INT
                if n <= 0:
                    return Error("ERR invalid expire time in 'set' command")
                now = self.now_ms()
                expire_at = {b"EX": now + n * 1000, b"PX": now + n,
                             b"EXAT": n * 1000, b"PXAT": n}[opt]
                i += 1
            else:
                return SYNTAX
            i += 1
        old = self.get(key)
        if get and old is not None and not isinstance(old, bytes):
            return WRONGTYPE
        if (nx and old is not None) or (xx and old is None):
            return old if get else None
        self.set(key, value, keep_ttl=keepttl)
        if expire_at is not None:
            self.expires[key] = expire_at
        return old if get else OK

    def cmd_setnx(self, a):
        if self.get(a[0]) is not None:
            return 0
        self.set(a[0], a[1])
        return 1

    def cmd_getdel(self, a):
        v = self.get_str(a[0])
        if isinstance(v, bytes):
            self.delete(a[0])
        return v

    def cmd_append(self, a):
        v = self.get_str(a[0])
        if v is WRONGTYPE:
            return v
        new = (v or b"") + a[1]
        self.set(a[0], new, keep_ttl=True)
        return len(new)

    def cmd_strlen(self, a):
        v = self.get_str(a[0])
        return v if v is WRONGTYPE else len(v or b"")

    def cmd_mget(self, a):
        out = []
        for k in a:
            v = self.get(k)
            out.append(v if isinstance(v, bytes) else None)
        return out

    def cmd_mset(self, a):
        if len(a) % 2:
            return wrong_args("mset")
        for k, v in zip(a[::2], a[1::2]):
            self.set(k, v)
        return OK

    def _incr(self, key: bytes, delta: int):
        v = self.get_str(key)
        if v is WRONGTYPE:
            return v
        cur = 0 if v is None else parse_int(v)
        if cur is None:
            return NOT_INT
        new = cur + delta
        if not INT64_MIN <= new <= INT64_MAX:
            return OVERFLOW
        self.set(key, str(new).encode(), keep_ttl=True)
        return new

    def cmd_incr(self, a):
        return self._incr(a[0], 1)

    def cmd_decr(self, a):
        return self._incr(a[0], -1)

    def cmd_incrby(self, a):
        n = parse_int(a[1])
        return NOT_INT if n is None else self._incr(a[0], n)

    def cmd_decrby(self, a):
        n = parse_int(a[1])
        if n is None:
            return NOT_INT
        if n == INT64_MIN:
            return Error("ERR decrement would overflow")
        return self._incr(a[0], -n)

    # keys and expiry

    def cmd_del(self, a):
        return sum(1 for k in a if self.get(k) is not None and self.delete(k))

    def cmd_exists(self, a):
        return sum(1 for k in a if self.get(k) is not None)

    def cmd_type(self, a):
        v = self.get(a[0])
        if v is None:
            return SimpleString("none")
        return SimpleString("string" if isinstance(v, bytes) else type(v).__name__)

    def cmd_keys(self, a):
        pattern = a[0].decode("latin-1")
        keys = [k for k in list(self.data) if self.get(k) is not None]
        return [k for k in keys if fnmatch.fnmatchcase(k.decode("latin-1"), pattern)]

    def _expire(self, a, unit_ms: int, absolute: bool):
        n = parse_int(a[1])
        if n is None:
            return NOT_INT
        if self.get(a[0]) is None:
            return 0
        flags = set()
        for f in a[2:]:
            if f.upper() not in (b"NX", b"XX", b"GT", b"LT"):
                return Error(f"ERR Unsupported option {f.decode('latin-1')}")
            flags.add(f.upper())
        if b"NX" in flags and len(flags) > 1:
            return Error("ERR NX and XX, GT or LT options at the same time are not compatible")
        if {b"GT", b"LT"} <= flags:
            return Error("ERR GT and LT options at the same time are not compatible")
        when = n * unit_ms if absolute else self.now_ms() + n * unit_ms
        cur = self.expires.get(a[0])
        if (b"NX" in flags and cur is not None) or (b"XX" in flags and cur is None):
            return 0
        # A key without a TTL counts as an infinite TTL for GT and LT.
        if b"GT" in flags and (cur is None or when <= cur):
            return 0
        if b"LT" in flags and cur is not None and when >= cur:
            return 0
        if when <= self.now_ms():
            self.delete(a[0])
        else:
            self.expires[a[0]] = when
        return 1

    def cmd_expire(self, a):
        return self._expire(a, 1000, False)

    def cmd_pexpire(self, a):
        return self._expire(a, 1, False)

    def cmd_expireat(self, a):
        return self._expire(a, 1000, True)

    def cmd_pexpireat(self, a):
        return self._expire(a, 1, True)

    def _ttl(self, key: bytes, unit_ms: int):
        if self.get(key) is None:
            return -2
        exp = self.expires.get(key)
        if exp is None:
            return -1
        left = exp - self.now_ms()
        return (left + 500) // 1000 if unit_ms == 1000 else left

    def cmd_ttl(self, a):
        return self._ttl(a[0], 1000)

    def cmd_pttl(self, a):
        return self._ttl(a[0], 1)

    def cmd_persist(self, a):
        if self.get(a[0]) is None or a[0] not in self.expires:
            return 0
        del self.expires[a[0]]
        return 1

    # server

    def cmd_ping(self, a):
        if len(a) > 1:
            return wrong_args("ping")
        return a[0] if a else SimpleString("PONG")

    def cmd_echo(self, a):
        return a[0]

    def cmd_dbsize(self, a):
        return sum(1 for k in list(self.data) if self.get(k) is not None)

    def cmd_flushall(self, a):
        self.data.clear()
        self.expires.clear()
        return OK


# name -> (handler, arity). Arity counts the command name; negative means "at least".
COMMANDS: dict[str, tuple[Callable, int]] = {
    "get": (Keyspace.cmd_get, 2),
    "set": (Keyspace.cmd_set, -3),
    "setnx": (Keyspace.cmd_setnx, 3),
    "getdel": (Keyspace.cmd_getdel, 2),
    "append": (Keyspace.cmd_append, 3),
    "strlen": (Keyspace.cmd_strlen, 2),
    "mget": (Keyspace.cmd_mget, -2),
    "mset": (Keyspace.cmd_mset, -3),
    "incr": (Keyspace.cmd_incr, 2),
    "decr": (Keyspace.cmd_decr, 2),
    "incrby": (Keyspace.cmd_incrby, 3),
    "decrby": (Keyspace.cmd_decrby, 3),
    "del": (Keyspace.cmd_del, -2),
    "exists": (Keyspace.cmd_exists, -2),
    "type": (Keyspace.cmd_type, 2),
    "keys": (Keyspace.cmd_keys, 2),
    "expire": (Keyspace.cmd_expire, -3),
    "pexpire": (Keyspace.cmd_pexpire, -3),
    "expireat": (Keyspace.cmd_expireat, -3),
    "pexpireat": (Keyspace.cmd_pexpireat, -3),
    "ttl": (Keyspace.cmd_ttl, 2),
    "pttl": (Keyspace.cmd_pttl, 2),
    "persist": (Keyspace.cmd_persist, 2),
    "ping": (Keyspace.cmd_ping, -1),
    "echo": (Keyspace.cmd_echo, 2),
    "dbsize": (Keyspace.cmd_dbsize, 1),
    "flushall": (Keyspace.cmd_flushall, -1),
}
