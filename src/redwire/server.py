"""A minimal asyncio TCP server. One keyspace, commands run one at a time like Redis."""

from __future__ import annotations

import argparse
import asyncio

from .keyspace import Keyspace
from .resp import Error, ProtocolError, RequestParser, encode


class Server:
    def __init__(self, keyspace: Keyspace | None = None):
        self.keyspace = keyspace or Keyspace()

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        parser = RequestParser()
        try:
            while data := await reader.read(65536):
                try:
                    commands = parser.feed(data)
                except ProtocolError as e:
                    writer.write(encode(Error(f"ERR {e}")))
                    await writer.drain()
                    return
                for args in commands:
                    if args[0].lower() == b"quit":
                        writer.write(b"+OK\r\n")
                        await writer.drain()
                        return
                    writer.write(encode(self.keyspace.execute(args)))
                await writer.drain()
        except ConnectionError:
            pass
        finally:
            writer.close()

    async def start(self, host: str = "127.0.0.1", port: int = 6380) -> asyncio.Server:
        return await asyncio.start_server(self.handle, host, port)


def main(argv=None):
    ap = argparse.ArgumentParser(description="redwire: a Redis-compatible server")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=6380)
    args = ap.parse_args(argv)

    async def run():
        srv = await Server().start(args.host, args.port)
        print(f"redwire listening on {args.host}:{args.port}")
        async with srv:
            await srv.serve_forever()

    asyncio.run(run())


if __name__ == "__main__":
    main()
