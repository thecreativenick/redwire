# redwire

A Redis-compatible server in pure Python. `redis-cli`, `redis-benchmark` and any Redis client
library should not be able to tell it apart from the real server for the commands it supports.

## Status

Early scaffold. Done so far:

- RESP2 request parser that is fed bytes as they arrive (split packets, pipelining,
  binary-safe bulk strings) and also takes inline commands with Redis' quoting rules.
- Reply encoder for all RESP2 types.
- A keyspace with lazy expiry and an injected clock, and the first 27 commands: strings
  (`SET` with all options, `INCR` family with Redis' strict integer parsing, `APPEND`, ...),
  keys (`DEL`, `EXISTS`, `KEYS`, `TYPE`) and expiry (`EXPIRE` with NX/XX/GT/LT, `TTL`,
  `PERSIST`, ...). Error texts are written to match Redis 7.2.
- An asyncio TCP server: `python -m redwire.server --port 6380`.

## Planned milestones

1. Differential test harness: send the same random command streams to `redis-server` and to
   redwire, and compare every reply byte for byte.
2. Data types: lists, hashes, sets and sorted sets (with a skip list), plus active expiry
   (Redis' sampling algorithm) so memory is freed without reads.
3. Persistence: RDB snapshots that real Redis can load (and the reverse), and an append-only
   file with fsync policies and rewrite. Crash tests kill the server mid-write.
4. Transactions (`MULTI`/`EXEC`/`WATCH`), pub/sub, blocking commands (`BLPOP`) and RESP3.
5. Replication: redwire as a replica of a real Redis master (PSYNC, backlog, partial resync).

## Success bar

For 100,000 random commands per data type, redwire's replies are byte-identical to
redis-server 7.2, real Redis loads redwire's RDB files (and the other way round), and no
acknowledged write is lost after `kill -9` with `appendfsync always`.

## Development

```bash
pip install -e .[dev]
pytest
```
