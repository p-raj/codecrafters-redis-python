#!/usr/bin/env python3
"""Parity harness: replay identical command scripts against the Python and
Rust servers, diffing the raw response bytes.

Usage:
    uv run --quiet python parity/harness.py

Starts both servers on scratch ports, runs a battery of command scripts
(strings/lists/streams/zsets/geo/txn/pubsub/config/replication-info — every
quirk in PLAN.md §3 that is observable over a single connection), and
reports byte-level diffs.

Known intentional deviations (the 4 confirmed bug fixes + the XADD */XRANGE
missing-key crashes) are marked EXPECTED-DIFF in the output.
"""
import asyncio
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
PY_PORT = 6471
RS_PORT = 6472


async def send_cmd(writer, *parts):
    buf = b""
    parts = [p.encode() if isinstance(p, str) else p for p in parts]
    buf += f"*{len(parts)}\r\n".encode()
    for p in parts:
        buf += f"${len(p)}\r\n".encode() + p + b"\r\n"
    writer.write(buf)
    await writer.drain()


async def rd(reader, timeout=1.5):
    try:
        return await asyncio.wait_for(reader.read(65536), timeout=timeout)
    except asyncio.TimeoutError:
        return b"<TIMEOUT>"


# ─────────────────────────────── test scripts ───────────────────────────────
# Each script is a list of (command-tuple, diff-expected?) entries. The diff
# flag marks the intentional bug-fix deviations.
SCRIPTS = {
    "strings_basic": [
        (( "PING",), False),
        (("ECHO", "hey"), False),
        (("SET", "grape", "284"), False),
        (("GET", "grape"), False),
        (("GET", "missing"), False),
        (("TYPE", "grape"), False),
        (("TYPE", "missing"), False),
        (("INCR", "n"), False),
        (("INCR", "n"), False),
        (("SET", "abc", "notanumber"), False),
        (("INCR", "abc"), False),
        (("SET", "f", "2.5"), False),
        (("INCR", "f"), False),
        (("KEYS", "*"), False),
        (("KEYS", "gr"), False),
        (("SET", "num", "12345"), False),
        (("TYPE", "num"), False),
        (("TYPE", "f"), False),
        (("TYPE", "n"), False),
    ],
    "strings_expiry": [
        # BUG FIX #2/#3: EX/PX parse correctly in Rust.
        (("SET", "ex_key", "v", "EX", "100"), "RUST"),  # both +OK
        (("GET", "ex_key"), "RUST"),   # PY: $-1 (instant expiry) | RS: value
        (("SET", "px_key", "v", "PX", "50000"), "RUST"),
        (("GET", "px_key"), "RUST"),
    ],
    "lists": [
        (("RPUSH", "q", "a", "b", "c"), False),
        (("LLEN", "q"), False),
        (("LRANGE", "q", "0", "-1"), False),
        (("LRANGE", "q", "1", "2"), False),
        (("LRANGE", "q", "-2", "-1"), False),
        (("LRANGE", "q", "0", "99"), False),
        (("LRANGE", "q", "5", "9"), False),
        (("LRANGE", "missing", "0", "-1"), False),
        (("LPUSH", "q2", "x", "y"), False),
        (("LRANGE", "q2", "0", "-1"), False),
        (("LPOP", "q", "2"), False),
        (("LPOP", "q"), False),
        # BUG FIX #1: exhausted list → PY answers the unpack error ONCE, then
        # the connection dies (later commands get no reply). RS answers
        # $-1 and stays alive.
        (("LPOP", "q"), "RUST"),
        (("LPOP", "q"), "RUST"),
        (("PING",), "RUST"),
    ],
    "streams": [
        (("XADD", "s", "1-1", "f", "v1"), False),
        (("XADD", "s", "1-2", "f", "v2"), False),
        (("XADD", "s", "2-0", "g", "v3"), False),
        (("XRANGE", "s", "-", "+"), False),
        (("XRANGE", "s", "1-1", "1-1"), False),
        (("XRANGE", "s", "2-0", "+"), False),
        (("XREAD", "STREAMS", "s", "0-0"), False),
        (("XREAD", "STREAMS", "s", "1-1"), False),   # Q3 inclusive
        (("XREAD", "STREAMS", "s", "9-9"), False),
        (("TYPE", "s"), False),
        (("XADD", "s", "0-0", "f", "v"), False),
        (("XADD", "s", "1-1", "f", "v"), False),     # equal → error
        (("XADD", "s", "1-9", "f", "v"), False),
        (("XADD", "s", "5-*", "f", "v"), False),
        # XADD * on non-empty: PY crashes (live bug), RS generates next id.
        (("XADD", "s", "*", "f", "v"), "RUST"),
        # XRANGE on missing key: PY crashes, RS returns empty array.
        (("XRANGE", "nosuch", "-", "+"), "RUST"),
        (("PING",), "RUST"),
    ],
    "zsets": [
        (("ZADD", "z", "10", "a"), False),
        (("ZADD", "z", "5", "b"), False),
        (("ZADD", "z", "10", "c"), False),
        (("ZADD", "z", "10", "a"), False),   # update → :0
        (("ZRANGE", "z", "0", "-1"), False),
        (("ZRANGE", "z", "0", "1"), False),
        (("ZRANK", "z", "b"), False),
        (("ZRANK", "z", "nope"), False),
        (("ZSCORE", "z", "b"), False),
        (("ZCARD", "z"), False),
        (("ZREM", "z", "b"), False),
        (("ZREM", "z", "b"), False),
        (("TYPE", "z"), False),              # Q6: sorted_sets
        (("ZRANK", "missing", "x"), False),
        (("ZSCORE", "missing", "x"), False),
        (("ZCARD", "missing"), False),
        (("ZRANGE", "missing", "0", "-1"), False),
    ],
    "geo": [
        (("GEOADD", "g", "-0.0884948", "51.506479", "London"), False),
        (("GEOADD", "g", "2.352222", "48.856614", "Paris"), False),
        (("GEOADD", "g", "999", "48.8", "Bad"), False),
        (("GEOPOS", "g", "London"), False),
        (("GEOPOS", "g", "London", "Paris", "nope"), False),
        (("GEODIST", "g", "London", "Paris"), False),
        (("GEOSEARCH", "g", "FROMLONLAT", "2.352222", "48.856614", "BYRADIUS", "500", "km"), False),
        (("TYPE", "g"), False),
    ],
    "txn": [
        (("MULTI",), False),
        (("SET", "m1", "v1"), False),
        (("INCR", "cnt"), False),
        (("EXEC",), False),
        (("GET", "m1"), False),
        (("GET", "cnt"), False),
        (("MULTI",), False),
        (("SET", "m2", "v2"), False),
        (("DISCARD",), False),
        (("GET", "m2"), False),
        (("EXEC",), "BOTH"),   # EXEC without MULTI (error both)
        (("DISCARD",), "BOTH"),
        (("MULTI",), False),
        (("SET", "w", "1"), False),
        (("GET", "w"), False),  # GET is registered → queued too
        (("EXEC",), False),
    ],
    "watch": [
        (("WATCH", "wk"), False),
        (("MULTI",), False),
        (("SET", "wk", "changed"), False),
        (("EXEC",), False),  # nobody touched wk → succeeds
        (("WATCH", "wk2"), False),
        (("MULTI",), False),
        (("SET", "wk2", "a"), False),
        (("UNWATCH",), False),
        (("DISCARD",), False),
    ],
    "pubsub": [
        (("SUBSCRIBE", "ch1"), False),
        (("GET", "x"), False),
        (("PING",), False),
        (("UNSUBSCRIBE", "ch1"), False),
        (("GET", "x"), False),
        (("PUBLISH", "nobody", "msg"), False),
    ],
    "config_info": [
        (("CONFIG", "GET", "appendonly"), False),
        (("CONFIG", "GET", "appenddirname"), False),
        (("CONFIG", "GET", "appendfilename"), False),
        (("CONFIG", "GET", "appendfsync"), False),
        (("INFO", "replication"), "ROLE"),  # offset differs by timing
    ],
    "errors_and_unknown": [
        (("NOSUCHCMD",), False),   # no response both
        (("QUIT",), False),
        (("RESET",), False),
        (("PSUBSCRIBE", "x"), False),
        (("PING",), False),
    ],
}


async def run_script(port, script):
    """Run one script against the server; return list of raw responses.

    Connection failures mid-script are recorded as b'<CONN-DEAD>' so a
    server death (the Python LPOP bug) doesn't abort the whole harness.
    """
    try:
        reader, writer = await asyncio.open_connection("localhost", port)
    except OSError as e:
        return [b"<CONN-DEAD: %s>" % str(e).encode() for _ in script]
    responses = []
    for cmd, _diff in script:
        try:
            await send_cmd(writer, *cmd)
            responses.append(await rd(reader))
        except (ConnectionError, OSError):
            responses.append(b"<CONN-DEAD>")
    writer.close()
    try:
        await writer.wait_closed()
    except Exception:
        pass
    return responses


def start_python(port):
    return subprocess.Popen(
        [sys.executable, "-m", "app.main", "--port", str(port)],
        cwd=REPO,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def start_rust(port):
    return subprocess.Popen(
        [str(REPO / "redis-rust/target/debug/cc-redis"), "--port", str(port)],
        cwd=REPO,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


async def main():
    py = start_python(PY_PORT)
    rs = start_rust(RS_PORT)
    total_same, total_diff, unexpected = 0, 0, 0
    try:
        await asyncio.sleep(2)  # both servers up

        for name, script in SCRIPTS.items():
            # Fresh connections per script; the Python server may have died
            # mid-script (LPOP/XADD bugs) — restart it so later scripts run.
            if py.poll() is not None:
                py = start_python(PY_PORT)
                await asyncio.sleep(1.0)
            if rs.poll() is not None:
                rs = start_rust(RS_PORT)
                await asyncio.sleep(1.0)

            py_res = await run_script(PY_PORT, script)
            rs_res = await run_script(RS_PORT, script)
            print(f"== {name} ==")
            for (cmd, diff_flag), pyb, rsb in zip(script, py_res, rs_res):
                same = pyb == rsb
                cmd_str = " ".join(cmd)
                if same:
                    total_same += 1
                    continue
                total_diff += 1
                if diff_flag:
                    print(f"  EXPECTED-DIFF [{diff_flag}] {cmd_str}")
                    print(f"    PY: {pyb!r}")
                    print(f"    RS: {rsb!r}")
                else:
                    unexpected += 1
                    print(f"  *** UNEXPECTED DIFF: {cmd_str}")
                    print(f"    PY: {pyb!r}")
                    print(f"    RS: {rsb!r}")
        print()
        print(f"identical: {total_same}, expected diffs: {total_diff - unexpected}, "
              f"UNEXPECTED diffs: {unexpected}")
    finally:
        py.terminate()
        rs.terminate()
        try:
            py.wait(timeout=5)
        except Exception:
            pass
        try:
            rs.wait(timeout=5)
        except Exception:
            pass


if __name__ == "__main__":
    asyncio.run(main())