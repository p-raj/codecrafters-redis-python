"""End-to-end replication test: Rust master + Rust slave (and optionally
cross-implementation). Verifies:
  1. slave handshake completes (PING/REPLCONF/PSYNC → FULLRESYNC + RDB)
  2. writes on the master arrive on the slave
  3. the slave serves GET (Q12: replicas answer client commands normally on
     their *client* port — silencing applies only to the replication stream)
  4. WAIT returns the acked replica count
  5. master_repl_offset advances (Q11)
"""
import asyncio
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
RUST = REPO / "redis-rust/target/debug/cc-redis"


def enc(*parts):
    buf = b""
    parts = [p.encode() if isinstance(p, str) else p for p in parts]
    buf += f"*{len(parts)}\r\n".encode()
    for p in parts:
        buf += f"${len(p)}\r\n".encode() + p + b"\r\n"
    return buf


class Conn:
    def __init__(self, reader, writer):
        self.r, self.w = reader, writer

    @classmethod
    async def connect(cls, port):
        r, w = await asyncio.open_connection("localhost", port)
        return cls(r, w)

    async def cmd(self, *parts, timeout=2.0):
        self.w.write(enc(*parts))
        await self.w.drain()
        return await asyncio.wait_for(self.r.read(65536), timeout=timeout)


async def main():
    master = subprocess.Popen([str(RUST), "--port", "6440"],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    slave = subprocess.Popen([str(RUST), "--port", "6441", "--replicaof", "localhost 6440"],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    failures = []
    try:
        await asyncio.sleep(2.5)  # handshake + bootstrap

        m = await Conn.connect(6440)
        s = await Conn.connect(6441)

        # 1. master INFO shows connected replica offset growing? (we can't see
        #    connected_slaves in this implementation's INFO — check role only)
        info = await m.cmd("INFO", "replication")
        print("master INFO:", info)
        assert b"role:master" in info, "master role wrong"

        # 2. write on master → replicate to slave
        resp = await m.cmd("SET", "repl_key", "repl_value")
        print("SET on master:", resp)
        assert resp == b"+OK\r\n", resp
        await asyncio.sleep(0.5)  # broadcast + slave apply

        # 3. read from the slave's client port
        resp = await s.cmd("GET", "repl_key")
        print("GET from slave:", resp)
        if resp != b"$10\r\nrepl_value\r\n":
            failures.append(("GET from slave", resp))

        # 4. WAIT on master
        resp = await m.cmd("WAIT", "1", "500")
        print("WAIT:", resp)
        if resp != b":1\r\n":
            failures.append(("WAIT", resp))

        # 5. offset advanced (Q11)
        info2 = await m.cmd("INFO", "replication")
        print("master INFO after:", info2)
        offset = int(info2.split(b"master_repl_offset:")[1].split(b"\r\n")[0])
        if offset <= 0:
            failures.append(("offset", offset))

        # 6. second write also replicates
        await m.cmd("SET", "repl_key2", "v2")
        await asyncio.sleep(0.3)
        resp = await s.cmd("GET", "repl_key2")
        print("GET repl_key2 from slave:", resp)
        if resp != b"$2\r\nv2\r\n":
            failures.append(("GET repl_key2", resp))
    finally:
        master.terminate(); slave.terminate()
        master.wait(); slave.wait()

    if failures:
        print("\nFAILURES:")
        for f in failures:
            print(" ", f)
        sys.exit(1)
    print("\nALL REPLICATION CHECKS PASSED")


if __name__ == "__main__":
    asyncio.run(main())