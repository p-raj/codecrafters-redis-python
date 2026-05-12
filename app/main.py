import traceback
from pathlib import Path
from argparse import ArgumentParser
from copy import deepcopy
import asyncio
import inspect
from functools import partial
import time
import math
import uuid
import io
import types
from typing import Literal
from .resp import RespParser, RespEncoder, Error
from .cmd import setk, getk, push, lrange, pop, blpop, xadd, xrange_, xread, incr, multi

BASE_DIR = Path(__file__).resolve().parent

MAP_CALL_FN = {
    # b"ECHO": () #inline # RO
    b"SET": {
        "_kind": "w",
        "fn": setk,
        "get_key": lambda x: x[1],
    },
    b"GET": {
        "_kind": "r",
        "fn": getk,
        "get_key": lambda x: x[1],
    },
    b"RPUSH": {
        "_kind": "w",
        "fn": push,
        "get_key": lambda x: x[1],
    },
    b"LPUSH": {
        "_kind": "w",
        "fn": push,
        "get_key": lambda x: x[1],
    },
    b"LRANGE": {
        "_kind": "r",
        "fn": lrange,
        "get_key": lambda x: x[1],
    },  # RO
    # b"LLEN": (), #inline # RO
    b"LPOP": {
        "_kind": "w",
        "fn": pop,
        "get_key": lambda x: x[1],
    },
    # b"TYPE": (), #inline # RO
    b"XADD": {
        "_kind": "w",
        "fn": xadd,
        "get_key": lambda x: x[1],
    },
    # b"XRANGE": xrange_, # RO
    # note there could be multiple keys in XREAD
    # b"XREAD": () # blocking # RO
    b"INCR": {
        "_kind": "w",
        "fn": incr,
        "get_key": lambda x: x[1],
    },
    b"REPLCONF": {
        "_kind": "i",
        "fn": lambda: ().throw(NotImplementedError),
        "get_key": lambda x: x[1],
    },
}

MAP_CALL_RESPONSE = {
    # b"ECHO": () #inline # RO
    b"SET": {"hint": "simple"},
    b"GET": {"hint": None},
    b"RPUSH": {"hint": None},
    b"LPUSH": {"hint": None},
    b"LRANGE": {"hint": None},
    # b"LLEN": {"hint": None},
    b"LPOP": {"hint": None},
    # b"TYPE": {"hint": None},
    b"XADD": {"hint": None},
    # b"XRANGE": {"hint": None},
    # b"XREAD": {"hint": None},
    b"INCR": {"hint": None},
}


SLAVE_RESPONDS_TO = [b"REPLCONF", b"GET", b"INFO"]

REPL_CONF_STAR_SIZE = 37


async def get_slave_bootstrap_req_res(serving_port: int):
    return [
        {
            "req": [b"PING"],
            "res": b"PONG",
        },
        {
            "req": [b"REPLCONF", b"listening-port", f"{serving_port}"],
            "res": b"OK",
        },
        {
            "req": [b"REPLCONF", b"capa", b"psync2"],
            "res": b"OK",
        },
        {"req": [b"PSYNC", b"?", b"-1"], "res": lambda x: b"FULLRESYNC" in x},
    ]


async def is_bootstrap_sequence(msg):
    msg_seq = [x["req"] for x in await get_slave_bootstrap_req_res(0)]
    msg_seq = list(filter(lambda x: len(x) > 1, msg_seq))
    if (
        (isinstance(msg, list) and len(msg) > 1)
        and (isinstance(msg, list), len(msg) > 1)
        and (msg[0].upper() in map(lambda x: x[0].upper(), msg_seq))
        and (msg[1] and msg[1].upper() in map(lambda x: x[1].upper(), msg_seq))
    ):
        print("is_bootstrap_sequence ", msg)
        return True
    return False


async def is_broadcast_message(msg):
    if (
        isinstance(msg, list)
        and msg[0].upper() in MAP_CALL_FN
        and MAP_CALL_FN[msg[0].upper()]["_kind"] in {"w", "i"}
        and not await is_bootstrap_sequence(msg)
        and len(msg) > 1
        and msg[1] not in [b"ACK"]
    ):
        return True
    return False


async def read_rdb():
    file_path = BASE_DIR / "rdb.hex"
    data = await asyncio.to_thread(lambda: open(file_path).read())
    return data


async def hex_to_bin(hex_str):
    data = bytes.fromhex(hex_str)
    return data


async def client_connected(
    kv: dict,
    meta: dict,
    blpop_wait: dict,
    callbacks: dict,
    pending_messages: list,
    connection_type: Literal["client", "replication"],
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
) -> None:
    print("--" * 30)
    print(f"Starting {connection_type=} Connection")
    multi_wait = None
    kv_watched = {}
    client_snapshot = {}
    client_id = uuid.uuid4().hex
    bytes_processed = 0

    # snapshot
    async def _load_snapshot() -> dict:
        nonlocal client_snapshot
        return client_snapshot

    async def _init_snapshot() -> dict:
        nonlocal client_snapshot
        nonlocal kv
        client_snapshot = kv.copy()
        return client_snapshot

    async def _update_snapshot(res_kv) -> dict:
        nonlocal client_snapshot
        client_snapshot.update(res_kv)
        return client_snapshot

    async def _discard_snapshot() -> dict:
        nonlocal client_snapshot
        client_snapshot = dict()
        return client_snapshot

    async def _flush_snapshot():
        nonlocal client_snapshot
        nonlocal kv
        kv.update(client_snapshot)

    async def _compare_snapshot(comp_key: bytes) -> bool:
        nonlocal client_snapshot
        nonlocal kv
        return (
            (comp_key in kv and comp_key in client_snapshot)
            and (kv[comp_key] == client_snapshot[comp_key])
            or (comp_key not in kv or comp_key not in client_snapshot)
        )

    # multi
    async def _init_multi_wait() -> list:
        nonlocal multi_wait
        multi_wait = list()
        return multi_wait

    async def _load_multi_wait() -> list | None:
        nonlocal multi_wait
        return multi_wait

    async def _iter_multi_wait() -> list | None:
        nonlocal multi_wait
        return iter(multi_wait)

    async def _update_multi_wait(msg) -> list:
        nonlocal multi_wait
        multi_wait.append(msg)
        return multi_wait

    async def _discard_multi_wait() -> None:
        nonlocal multi_wait
        multi_wait = None
        return multi_wait

    # watch
    async def _load_kv_watched() -> dict:
        nonlocal kv_watched
        return kv_watched

    async def _update_kv_watched(key, val=None) -> dict:
        nonlocal kv_watched
        if val:
            kv_watched[key] = val
        else:
            kv_watched[key] = deepcopy(kv[key]) if key in kv else None
        return kv_watched

    async def _discard_kv_watched() -> None:
        nonlocal kv_watched
        kv_watched = dict()

    # rdb
    async def _send_rdb() -> None:
        # FIX this when working with RDB
        contents = await read_rdb()
        binary = await hex_to_bin(contents)
        buffer = io.BytesIO()
        buffer.seek(0)
        buffer.write(f"${len(binary)}\r\n".encode())
        buffer.write(binary)
        return buffer.getvalue()

    role = meta["replication"]["role"]
    is_master = role == "master"
    is_slave = role == "slave"

    async def _add_slave():
        await callbacks["slave"]["add"](client_id, reader, writer)

    async def _list_slaves():
        return await callbacks["slave"]["list"]()

    async def _broadcast_to_slaves(msg, bytes_processed=0):
        await callbacks["slave"]["broadcast"](msg, bytes_processed)

    async def _update_slave_bytes_proc(bytes_processed):
        await callbacks["slave"]["update_bytes"](client_id, bytes_processed)

    async def _update_connection_bytes_processed(val):
        nonlocal bytes_processed
        bytes_processed = val

    try:
        while True:
            if not pending_messages:
                # client data
                data = await reader.read(1024)
                print(data)
                if not data:
                    print("[client_connected] | Client Disconnected")
                    break
                parser = RespParser()
                parser.feed(data)
                bytes_processed += parser.bsize
                pending_messages = parser.parse_all()

            while pending_messages:
                now_ = time.time()
                # risky - align msgs
                msg = pending_messages.pop(0)
                print(f"[REQ] [PARSED]: {msg}")
                print(f"[REQ] [..KV..]: {kv}")

                response = await _message_handler(
                    msg,
                    kv,
                    meta,
                    blpop_wait,
                    client_id,
                    now_,
                    {
                        # TODO: cant change the idenxes here
                        # think of naming these as enums
                        "snap": [
                            _init_snapshot,
                            _load_snapshot,
                            _compare_snapshot,
                            _update_snapshot,
                            _flush_snapshot,
                            _discard_snapshot,
                        ],
                        "multi": [
                            _init_multi_wait,
                            _load_multi_wait,
                            _iter_multi_wait,
                            _update_multi_wait,
                            # X
                            _discard_multi_wait,
                        ],
                        "watch": [
                            _load_kv_watched,
                            _update_kv_watched,
                            _discard_kv_watched,
                        ],
                        "slave": [
                            _add_slave,
                            _list_slaves,
                            _broadcast_to_slaves,
                            _update_slave_bytes_proc,
                        ],
                        "rdb": [
                            _send_rdb,
                        ],
                        "bytes": [
                            _update_connection_bytes_processed,
                        ],
                    },
                    bytes_processed,
                )

                if not response:
                    continue

                # print("[Master?] ", is_master)
                # print("[RESP]: ", response, " ? ", isinstance(response, tuple))
                if is_slave and connection_type == "replication":
                    if (
                        isinstance(msg, list)
                        and msg[0].upper() not in SLAVE_RESPONDS_TO
                    ):
                        # process silently
                        continue

                if isinstance(response, tuple):
                    res, cbs = response[0], response[1]
                    if res:
                        writer.write(res)
                        await writer.drain()
                    for kind, cb in cbs:
                        res = await cb()
                        if kind == "external":
                            writer.write(res)
                            await writer.drain()
                else:
                    if response:
                        writer.write(response)
                        await writer.drain()

                if is_master and await is_broadcast_message(msg):
                    if MAP_CALL_FN[msg[0].upper()]["_kind"] == "w":
                        mp = RespParser()
                        mp.feed(RespEncoder().encode(msg))
                        meta["replication"][role]["master_repl_offset"] += mp.bsize
                    await _broadcast_to_slaves(data, 0)

                if is_master:
                    print(f"{meta['replication'][role]['master_repl_offset']=}")

    finally:
        multi_wait = None
        client_id = None
        writer.close()
        await writer.wait_closed()
        print(f"Closing {connection_type=} Connection")
        print("--" * 30)


async def _message_handler(
    msg,
    kv: dict,
    meta: dict,
    blpop_wait: dict,
    client_id: str,
    now: float,
    callbacks: list,
    bytes_processed: int,
):
    bl_xread_wait = dict()

    (
        _init_multi_wait,
        _load_multi_wait,
        _iter_multi_wait,
        _update_multi_wait,
        _discard_multi_wait,
    ) = callbacks["multi"]

    (
        _init_snapshot,
        _load_snapshot,
        _compare_snapshot,
        _update_snapshot,
        _flush_snapshot,
        _discard_snapshot,
    ) = callbacks["snap"]

    _load_kv_watched, _update_kv_watched, _discard_kv_watched = callbacks["watch"]

    _add_slave, _list_slaves, _broadcast_slaves, _update_slave_bytes = callbacks[
        "slave"
    ]

    role = meta["replication"]["role"]
    is_master = role == "master"
    is_slave = role == "slave"

    async def _check_if_in_txn():
        return await _load_multi_wait() is not None

    async def _discard_txn():
        await _discard_multi_wait()
        await _discard_snapshot()
        await _discard_kv_watched()

    async def _flush_txn():
        await _flush_snapshot()
        await _discard_multi_wait()

    if (
        await _check_if_in_txn()
        or (isinstance(msg, list) and msg[0].upper() == b"MULTI")
        or (isinstance(msg, list) and msg[0].upper() == b"EXEC")
        or (isinstance(msg, list) and msg[0].upper() == b"DISCARD")
    ):
        if msg[0].upper() == b"DISCARD":
            try:
                if not await _check_if_in_txn():
                    raise Exception("DISCARD without MULTI")
                return RespEncoder().encode("OK", hint="simple")
            except Exception:
                return RespEncoder().encode(Error("ERR DISCARD without MULTI"))
            finally:
                await _discard_txn()

        if msg[0].upper() == b"EXEC":
            try:
                if not await _check_if_in_txn():
                    raise Exception("EXEC without MULTI")
                responses = []
                await _init_snapshot()
                # snapshot of db
                snap_kv = await _load_snapshot()
                watch_kv = await _load_kv_watched()
                for msg in await _iter_multi_wait():
                    if not msg:
                        # this is the None when we initilized multi
                        continue
                    fn = MAP_CALL_FN[msg[0].upper()]["fn"]
                    key = MAP_CALL_FN[msg[0].upper()]["get_key"](msg)
                    is_w = MAP_CALL_FN[msg[0].upper()]["_kind"] == "w"
                    hint = MAP_CALL_RESPONSE[msg[0].upper()]["hint"]
                    res_kv = {}
                    try:
                        if inspect.iscoroutinefunction(fn):
                            res_kv, res = await fn(msg, snap_kv, now)
                        else:
                            res_kv, res = fn(msg, snap_kv, now)
                        # this got updated
                        if is_w:
                            snap_kv = await _update_snapshot(res_kv)
                            # extract what got updated
                            key, val = list(res_kv.items())[0]
                            if watch_kv and key in watch_kv:
                                if not await _compare_snapshot(key):
                                    raise ValueError
                            watch_kv = await _update_kv_watched(key, val)
                        for k, v in watch_kv.items():
                            if k in snap_kv and snap_kv[k] != v:
                                raise ValueError
                        responses.append((res, hint))
                    except TypeError as e:
                        responses.append((Error(e), None))
                    except ValueError:
                        await _discard_txn()
                        return RespEncoder().encode([], hint="nil")
                return RespEncoder().encode(responses, multi_hints=True)
            except Exception:
                await _discard_txn()
                return RespEncoder().encode(Error("ERR EXEC without MULTI"))
            finally:
                await _flush_txn()

        if msg[0].upper() == b"MULTI":
            await _init_multi_wait()

        if (await _check_if_in_txn() and msg[0].upper() in MAP_CALL_FN) or (
            msg[0].upper() == b"MULTI"
        ):
            try:
                msg, resp = await multi(msg, kv, client_id, await _load_multi_wait())
                await _update_multi_wait(msg)
                return RespEncoder().encode(resp, hint="simple")
            except Exception as e:
                traceback.print_exc()
                return RespEncoder().encode(Error(e))

    if isinstance(msg, list) and msg[0].upper() == b"WATCH":
        if await _check_if_in_txn():
            return RespEncoder().encode(Error("ERR WATCH inside MULTI is not allowed"))
        for key in msg[1:]:
            await _update_kv_watched(key)
        return RespEncoder().encode("OK", hint="simple")

    if isinstance(msg, list) and msg[0].upper() == b"UNWATCH":
        await _discard_kv_watched()
        return RespEncoder().encode("OK", hint="simple")

    # inline
    if isinstance(msg, list) and msg[0].upper() == b"PING":
        return RespEncoder().encode("PONG", hint="simple")

    # inline
    if isinstance(msg, list) and msg[0].upper() == b"ECHO":
        response = bytearray()
        for m in msg[1:]:
            response.extend(RespEncoder().encode(m.decode()))
        return bytes(response)

    if isinstance(msg, list) and msg[0].upper() == b"SET":
        _, has_set = await setk(msg, kv, now)
        return RespEncoder().encode(has_set, hint="simple")

    if isinstance(msg, list) and msg[0].upper() == b"GET":
        _, val_or_none = await getk(msg, kv, now)
        return RespEncoder().encode(val_or_none)

    if isinstance(msg, list) and msg[0].upper() in (b"RPUSH", b"LPUSH"):
        _, arr = await push(msg, kv)
        return RespEncoder().encode(len(arr))

    if isinstance(msg, list) and msg[0].upper() == b"LRANGE":
        _, arr = await lrange(msg, kv)
        return RespEncoder().encode(arr)

    # inline
    if isinstance(msg, list) and msg[0].upper() == b"LLEN":
        lname = msg[1]
        larr = kv.get(lname, [])
        return RespEncoder().encode(len(larr))

    if isinstance(msg, list) and msg[0].upper() == b"LPOP":
        _, elem = await pop(msg, kv)
        return RespEncoder().encode(elem)

    if isinstance(msg, list) and msg[0].upper() == b"BLPOP":
        sleep_time = 0.01
        wait_time = 0.0
        timeout = math.inf

        # Note: --
        async def _update_client_list(lname, client_id, timeout):
            # update wait client list
            if lname not in blpop_wait:
                blpop_wait[lname] = {}
            if client_id not in blpop_wait[lname]:
                blpop_wait[lname][client_id] = timeout

        # --
        while True:
            resp_kv, timeout = await blpop(msg, kv)
            lname = list(resp_kv.keys())[0]
            elem = list(resp_kv.values())[0]
            await _update_client_list(lname, client_id, timeout)
            for cid in blpop_wait[lname].keys():
                if cid != client_id:
                    continue
                if not blpop_wait[lname]:
                    return RespEncoder().encode([], hint="nil")

                if elem and wait_time <= blpop_wait[lname][cid]:
                    blpop_wait[lname].pop(cid, None)
                    return RespEncoder().encode([lname, elem])
                elif not elem and wait_time > blpop_wait[lname][cid]:
                    return RespEncoder().encode([], hint="nil")

            await asyncio.sleep(sleep_time)
            wait_time += sleep_time
            timeout -= 1

    # inline
    if isinstance(msg, list) and msg[0].upper() == b"TYPE":
        key = msg[1]
        kind = kv.get(key, {"_kind": None}).get("_kind", None)
        if kind is None:
            kind = "none"
        return RespEncoder().encode(kind, hint="simple")

    if isinstance(msg, list) and msg[0].upper() == b"XADD":
        # XADD stream_key 1526919030474-0 temperature 36 humidity 95
        # "1526919030474-0"
        try:
            _, key = await xadd(msg, kv, now)
            return RespEncoder().encode(key)
        except Exception as e:
            traceback.print_exc()
            return RespEncoder().encode(Error(message=str(e)))

    if isinstance(msg, list) and msg[0].upper() == b"XRANGE":
        _, res = await xrange_(msg, kv)
        return RespEncoder().encode(res)

    if isinstance(msg, list) and msg[0].upper() == b"XREAD":
        sleep_time = 0.001

        # Note: --
        async def _update_client_list(sname, client_id, timeout):
            # update wait client list
            if sname not in bl_xread_wait:
                bl_xread_wait[sname] = {}
            if client_id not in bl_xread_wait[sname]:
                bl_xread_wait[sname][client_id] = timeout

        # handle blocking case
        waited_for = 0.0
        timeout = math.inf
        is_blocking = False
        sname = None
        if msg[1].upper() == b"BLOCK":
            is_blocking = True
            sname = msg[4]
            if msg[2] != b"0":
                # there is a timeout
                timeout = float(msg[2]) / 1000.0
            await _update_client_list(sname, client_id, timeout)
        if is_blocking:
            msg = [msg[0]] + msg[3:]
        while True:
            _, resp = await xread(msg, kv, now, is_blocking)
            if not is_blocking:
                return RespEncoder().encode(resp, hint=("nil" if not resp else ""))

            if client_id in bl_xread_wait[sname]:
                if (resp and waited_for <= bl_xread_wait[sname][client_id]) or (
                    not resp and waited_for > bl_xread_wait[sname][client_id]
                ):
                    bl_xread_wait[sname].pop(client_id, None)
                    return RespEncoder().encode(resp, hint=("nil" if not resp else ""))
                waited_for += sleep_time
                await asyncio.sleep(sleep_time)

    if isinstance(msg, list) and msg[0].upper() == b"INCR":
        try:
            _, resp = await incr(msg, kv)
            return RespEncoder().encode(resp)
        except Exception as e:
            traceback.print_exc()
            return RespEncoder().encode(Error(e))

    # INFO
    if isinstance(msg, list) and msg[0].upper() == b"INFO":
        info = f"role:{role}"
        resp = [info]
        for k, v in meta.get("replication", {}).get(role, {}).items():
            resp.append(f"{k}:{v}")
        return RespEncoder().encode("\r\n".join(resp))

    # REPLCONF # master
    if isinstance(msg, list) and msg[0].upper() == b"REPLCONF":
        # slave bootstrap
        # REPLCONF listening-port <PORT> — expecting +OK\r\n
        if msg[1].upper() == b"LISTENING-PORT":
            if is_slave:
                return
            return RespEncoder().encode("OK", hint="simple")
        # REPLCONF capa psync2 — expecting +OK\r\n
        elif msg[1].upper() == b"CAPA":
            if is_slave:
                return
            return RespEncoder().encode("OK", hint="simple")
        elif msg[1].upper() == b"ACK":
            try:
                proc = int(msg[2].decode())
            except ValueError:
                proc = 0
            return None, [("internal", partial(_update_slave_bytes, proc))]
        # master -> slave
        elif msg[1].upper() == b"GETACK":
            if is_master:
                return
            proc = (
                0
                if bytes_processed <= REPL_CONF_STAR_SIZE
                else bytes_processed - REPL_CONF_STAR_SIZE
            )
            await callbacks["bytes"][0](proc + REPL_CONF_STAR_SIZE)
            res = ["REPLCONF", "ACK", f"{proc}"]
            return RespEncoder().encode(res)
        else:
            raise NotImplementedError

    # PSYNC # master
    if isinstance(msg, list) and msg[0].upper() == b"PSYNC":
        if is_slave:
            return
        # slave bootstrap
        # "PSYNC", "?", "-1" - +FULLRESYNC <REPL_ID> 0\r\n
        replid = meta["replication"][role]["master_replid"]
        offset = str(meta["replication"][role]["master_repl_offset"])
        res = ["FULLRESYNC", replid, offset]
        return RespEncoder().encode(" ".join(res), hint="simple"), [
            ("external", callbacks["rdb"][0]),
            ("internal", _add_slave),
        ]

    # WAIT # master
    if isinstance(msg, list) and msg[0].upper() == b"WAIT":
        if is_slave:
            return
        # WAIT <numreplicas> <timeout>
        # ["REPLCONF" "GETACK" "*"]
        # broadcast
        connected_slaves = await _list_slaves()

        if not len(connected_slaves.keys()):
            return RespEncoder().encode(0)

        await _broadcast_slaves(RespEncoder().encode(["REPLCONF", "GETACK", "*"]))

        numreplicas = int(msg[1].decode())
        timeout = float(msg[2].decode())

        sleep_time = 0.1
        start_ = 0
        responded = set()
        while len(responded) < numreplicas and start_ < timeout:
            connected_slaves = await _list_slaves()
            for clid, (_, _, bp) in connected_slaves.items():
                if clid in responded:
                    continue
                if (
                    bp is not None
                    and bp >= meta["replication"][role]["master_repl_offset"]
                ):
                    responded.add(clid)
            await asyncio.sleep(sleep_time)
            start_ += 100
        print(
            "WAIT | ",
            len(responded),
            bytes_processed,
            meta["replication"][role]["master_repl_offset"],
        )
        return RespEncoder().encode(len(responded))


async def slave_bootstrap(
    kv: dict,
    meta: dict,
    blpop_wait: dict,
    callbacks: dict,
):

    if meta["replication"]["role"] != "slave":
        return

    replica_of = meta["replication"]["slave"]["replica_of"]
    _, serving_port = (
        meta["replication"]["info"]["host"],
        meta["replication"]["info"]["port"],
    )

    master, port = replica_of.split(" ")
    parser = RespParser()

    pending_messages = []
    reader, writer = await asyncio.open_connection(master, int(port))
    for req_res in await get_slave_bootstrap_req_res(serving_port):
        req, res = req_res["req"], req_res["res"]
        print(f"[SLAVE]: {req[0]} ->")
        writer.write(RespEncoder().encode(req))
        await writer.drain()
        payload = await reader.read(1024)
        parser.feed(payload)
        for msg in parser.parse_all():
            if (isinstance(res, bytes) and msg != res) or (
                isinstance(res, types.FunctionType) and not res(msg)
            ):
                if isinstance(msg, bytes):
                    print(f"[SLAVE][RDB]: {msg}")
                else:
                    print(f"[SLAVE][NOP]: {msg}")
                    pending_messages.append(msg)
            else:
                print(f"[SLAVE][RES]: {msg}")

    await client_connected(
        kv,
        meta,
        blpop_wait,
        callbacks,
        pending_messages,
        "replication",
        reader,
        writer,
    )


async def main() -> None:
    connected_slaves = {}

    # slaves
    async def _ad_slave(client_id, r, w):
        nonlocal connected_slaves
        print("[_ad_slave] ", client_id)
        connected_slaves[client_id] = (r, w, 0)

    async def _rm_slave(client_id):
        nonlocal connected_slaves
        print("[_rm_slave] ", client_id)
        try:
            _, w, _ = connected_slaves.pop(client_id, None)
            w.close()
            await w.wait_closed()
        except:  # noqa
            pass

    async def _broadcast_to_slaves(msg, bytes_processed=0):
        nonlocal connected_slaves
        for clid, (r, w, prev) in connected_slaves.items():
            print("[_broadcast_to_slaves] ", clid, msg, bytes_processed)
            try:
                w.write(msg)
                await w.drain()
                connected_slaves[clid] = (r, w, prev + bytes_processed)
            except Exception as e:
                traceback.print_exc()
                print("[_broadcast_to_slaves] ", e)

    async def _close_slaves():
        nonlocal connected_slaves
        for clid in connected_slaves:
            try:
                await _rm_slave(clid)
            except Exception as e:
                traceback.print_exc()
                print("[_close_slaves] ", e)
        connected_slaves = {}

    async def _get_slaves():
        nonlocal connected_slaves
        print(
            "_get_slaves ",
            dict(
                zip(
                    list(connected_slaves.keys()),
                    list(map(lambda x: x[2], connected_slaves.values())),
                )
            ),
        )
        return connected_slaves

    async def _update_slave_bytes_proc(client_id: str, count_proc: int):
        nonlocal connected_slaves
        if client_id in connected_slaves:
            r, w, _ = connected_slaves[client_id]
            connected_slaves[client_id] = (r, w, count_proc)

    slave_fns = {
        "add": _ad_slave,
        "del": _rm_slave,
        "broadcast": _broadcast_to_slaves,
        "disconnect": _close_slaves,
        "list": _get_slaves,
        "update_bytes": _update_slave_bytes_proc,
    }
    # ----------------
    _HOST_ = "localhost"
    parser = ArgumentParser()
    parser.add_argument(
        "-p",
        "--port",
        dest="port",
        help="start on specified PORT",
        metavar="PORT",
        type=int,
        default=6379,
    )
    # --replicaof
    parser.add_argument(
        "--replicaof",
        dest="replica_of",
        help="Describe the replica",
        metavar="Replication",
    )
    args = parser.parse_args()
    kv = {}
    meta = {
        "replication": {
            "id": uuid.uuid4().hex,
            "role": "master" if args.replica_of is None else "slave",
            "info": {
                "host": _HOST_,
                "port": args.port,
            },
            "master": {
                "master_replid": "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb",
                "master_repl_offset": 0,
            },
            "slave": {
                "replica_of": args.replica_of,
            },
        }
    }

    blpop_wait = dict()
    cc = partial(
        client_connected,
        kv,
        meta,
        blpop_wait,
        {"slave": slave_fns},
        [],
        "client",
    )

    server = await asyncio.start_server(
        cc,
        host=_HOST_,
        port=args.port,
    )

    async with server:
        async with asyncio.TaskGroup() as tg:
            tg.create_task(server.serve_forever())
            tg.create_task(slave_bootstrap(kv, meta, blpop_wait, {"slave": slave_fns}))

        await _close_slaves()


if __name__ == "__main__":
    asyncio.run(main())
