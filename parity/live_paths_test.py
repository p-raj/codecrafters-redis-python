"""Remaining live-path verification:
  1. Cross-implementation replication (Rust master + Python slave and vice versa)
  2. Pub/sub delivery between two connections
  3. BLPOP wakeup by RPUSH from another connection
  4. XREAD BLOCK wakeup by XADD from another connection
  5. AOF restart round-trip (appendonly=always → restart → data survives)
"""
import asyncio
import subprocess
import sys
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
RUST = REPO / "redis-rust/target/debug/cc-redis"
PY = ["uv", "run", "--quiet", "python", "-m", "app.main"]


def enc(*parts):
    buf = b""
    parts = [p.encode() if isinstance(p, str) else p for p in parts]
    buf += f"*{len(parts)}\r\n".encode()
    for p in parts:
        buf += f"${len(p)}\r\n".encode() + p + b"\r\n"
    return buf


class Conn:
    def __init__(self, r, w):
        self.r, self.w = r, w

    @classmethod
    async def connect(cls, port):
        return cls(*await asyncio.open_connection("localhost", port))

    async def cmd(self, *parts, timeout=2.0):
        self.w.write(enc(*parts))
        await self.w.drain()
        return await asyncio.wait_for(self.r.read(65536), timeout=timeout)


async def wait_conn(port, tries=30):
    for _ in range(tries):
        try:
            return await Conn.connect(port)
        except OSError:
            await asyncio.sleep(0.4)
    raise RuntimeError(f"cannot connect to {port}")


async def test_pubsub(port):
    sub = await wait_conn(port)
    pub = await wait_conn(port)
    r1 = await sub.cmd("SUBSCRIBE", "channel")
    r2 = await pub.cmd("PUBLISH", "channel", "hello")
    # subscriber gets the message frame (may arrive with slight delay)
    try:
        frame = await asyncio.wait_for(sub.r.read(65536), timeout=1.0)
    except asyncio.TimeoutError:
        frame = b"<TIMEOUT>"
    ok = (r1 == b"*3\r\n$9\r\nsubscribe\r\n$7\r\nchannel\r\n:1\r\n"
          and r2 == b":1\r\n"
          and frame == b"*3\r\n$7\r\nmessage\r\n$7\r\nchannel\r\n$5\r\nhello\r\n")
    print(f"  pubsub: subscribe={r1!r} publish={r2!r} frame={frame!r} -> {'OK' if ok else 'FAIL'}")
    return ok


async def test_blpop_wakeup(port):
    """BLPOP on one connection; RPUSH from another must wake it."""
    blocker = await wait_conn(port)
    pusher = await wait_conn(port)
    task = asyncio.create_task(blocker.cmd("BLPOP", "wake_q", "3"))
    await asyncio.sleep(0.3)  # let the BLPOP start polling
    await pusher.cmd("RPUSH", "wake_q", "item")
    resp = await asyncio.wait_for(task, timeout=3)
    ok = resp == b"*2\r\n$6\r\nwake_q\r\n$4\r\nitem\r\n"
    print(f"  blpop wakeup: {resp!r} -> {'OK' if ok else 'FAIL'}")
    return ok


async def test_xread_block_wakeup(port):
    blocker = await wait_conn(port)
    pusher = await wait_conn(port)
    await pusher.cmd("XADD", "wake_s", "1-1", "f", "seed")
    task = asyncio.create_task(
        blocker.cmd("XREAD", "BLOCK", "3000", "STREAMS", "wake_s", "$"))
    await asyncio.sleep(0.3)
    await pusher.cmd("XADD", "wake_s", "2-1", "f", "new_data")
    try:
        resp = await asyncio.wait_for(task, timeout=4)
    except asyncio.TimeoutError:
        resp = b"<TIMEOUT>"
    print(f"  xread block wakeup: {resp!r} -> {'OK' if resp != b'<TIMEOUT>' and b'new_data' in resp else 'FAIL'}")
    return resp != b"<TIMEOUT>" and b"new_data" in resp


async def test_replication_pair(master_cmd, slave_cmd, label):
    master = subprocess.Popen(master_cmd, cwd=REPO,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    await asyncio.sleep(1.0)
    slave = subprocess.Popen(slave_cmd, cwd=REPO,
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    ok = True
    try:
        await asyncio.sleep(2.5)  # handshake + RDB
        m = await wait_conn(6600)
        s = await wait_conn(6601)
        set_resp = await m.cmd("SET", "cross_key", "cross_val")
        await asyncio.sleep(0.6)
        get_resp = await s.cmd("GET", "cross_key")
        ok = (set_resp == b"+OK\r\n" and get_resp == b"$9\r\ncross_val\r\n")
        print(f"  {label}: SET={set_resp!r} slave GET={get_resp!r} -> {'OK' if ok else 'FAIL'}")
    finally:
        master.terminate(); slave.terminate()
        master.wait(); slave.wait()
    return ok


async def test_aof_restart():
    with tempfile.TemporaryDirectory() as tmp:
        cmd = [str(RUST), "--port", "6602", "--dir", tmp,
               "--dbfilename", "rdb.hex", "--appendonly", "yes", "--appendfsync", "always"]
        p = subprocess.Popen(cmd, cwd=REPO, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        ok = False
        try:
            await asyncio.sleep(1.0)
            c = await wait_conn(6602)
            await c.cmd("SET", "persist_me", "survives")
            await c.cmd("RPUSH", "plist", "a", "b")
            p.terminate(); p.wait()  # graceful-ish stop
        finally:
            if p.poll() is None:
                p.terminate(); p.wait()
        # Restart and read back
        p = subprocess.Popen(cmd, cwd=REPO, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            await asyncio.sleep(1.0)
            c = await wait_conn(6602)
            v1 = await c.cmd("GET", "persist_me")
            v2 = await c.cmd("LRANGE", "plist", "0", "-1")
            ok = (v1 == b"$8\r\nsurvives\r\n"
                  and v2 == b"*2\r\n$1\r\na\r\n$1\r\nb\r\n")
            print(f"  aof restart: GET={v1!r} LRANGE={v2!r} -> {'OK' if ok else 'FAIL'}")
        finally:
            p.terminate(); p.wait()
        return ok


async def main():
    results = {}

    print("single-server live paths (Rust):")
    p = subprocess.Popen([str(RUST), "--port", "6603"], cwd=REPO,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        await asyncio.sleep(1.0)
        results["pubsub"] = await test_pubsub(6603)
        results["blpop"] = await test_blpop_wakeup(6603)
        results["xread_block"] = await test_xread_block_wakeup(6603)
    finally:
        p.terminate(); p.wait()

    print("cross-implementation replication:")
    results["rs_master+py_slave"] = await test_replication_pair(
        [str(RUST), "--port", "6600"],
        PY + ["--port", "6601", "--replicaof", "localhost 6600"],
        "rust-master + python-slave")
    results["py_master+rs_slave"] = await test_replication_pair(
        PY + ["--port", "6600"],
        [str(RUST), "--port", "6601", "--replicaof", "localhost 6600"],
        "python-master + rust-slave")

    print("persistence restart:")
    results["aof_restart"] = await test_aof_restart()

    failed = [k for k, v in results.items() if not v]
    print()
    for k, v in results.items():
        print(f"  {k}: {'PASS' if v else 'FAIL'}")
    if failed:
        sys.exit(1)
    print("\nALL LIVE-PATH CHECKS PASSED")


if __name__ == "__main__":
    asyncio.run(main())