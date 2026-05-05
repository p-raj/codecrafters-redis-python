import asyncio
import inspect
from functools import partial
import time
import math
import uuid
from .resp import RespParser, RespEncoder, Error
from .cmd import setk, getk, push, lrange, pop, blpop, xadd, xrange_, xread, incr, multi


async def client_connected(
    kv: dict,
    blpop_wait: dict,
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
) -> None:
    try:
        client_id = uuid.uuid4().hex
        while True:
            data = await reader.read(1024)
            if not data:
                print("Client Disconnected")
                break
            print(f"[PAYLOAD]: {data}")
            response = await _message_handler(
                data, kv, blpop_wait, client_id, time.time()
            )
            print(f"[RESPONSE]: {response}")
            writer.write(response)
            await writer.drain()
    finally:
        client_id = None
        writer.close()
        await writer.wait_closed()


MAP_CALL_FN = {
    # b"ECHO": () #inline # RO
    b"SET": setk,
    b"GET": getk,  # RO
    b"RPUSH": push,
    b"LPUSH": push,
    b"LRANGE": lrange,  # RO
    # b"LLEN": (), #inline # RO
    b"LPOP": pop,
    # b"TYPE": (), #inline # RO
    b"XADD": xadd,
    # b"XRANGE": xrange_, # RO
    # b"XREAD": () # blocking # RO
    b"INCR": incr,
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


async def _resp_protocol(
    payload: bytes, kv: dict, blpop_wait: dict, client_id: str, now: float
):
    parser = RespParser()
    parser.feed(payload)
    msg = parser.parse()
    print(f"[PARSED]: {msg} | [Client Id]: {client_id} | [AT]: {now}")
    print(f"[KV]: {kv}")

    print(f"[BLPOP]: {blpop_wait}")

    bl_xread_wait = dict()
    print(f"[XREAD]: {bl_xread_wait}")

    is_in_transaction = kv["MULTI"].get(client_id, False) is not False

    # transactions would need their own client snapshots
    client_snapshot = None
    print(f"[SNAP]: {client_snapshot}")

    keys_watched = list()
    print(f"[WATCH]: {keys_watched}")

    def _check_if_in_txn():
        nonlocal is_in_transaction
        return is_in_transaction

    def _start_txn():
        nonlocal is_in_transaction
        is_in_transaction = True

    def _flush_txn():
        nonlocal is_in_transaction
        kv["MULTI"].pop(client_id, None)
        is_in_transaction = False

    def _store_snapshot():
        nonlocal client_snapshot
        nonlocal kv
        client_snapshot = kv.copy()

    def _discard_snapshot():
        nonlocal client_snapshot
        client_snapshot = None

    def _compare_snapshot(comp_key: bytes) -> bool:
        nonlocal client_snapshot
        nonlocal kv

        return (
            (comp_key in kv and comp_key in client_snapshot)
            and (kv[comp_key] == client_snapshot[comp_key])
            or (comp_key not in kv or comp_key not in client_snapshot)
        )

    if (
        _check_if_in_txn()
        or (isinstance(msg, list) and msg[0].upper() == b"MULTI")
        or (isinstance(msg, list) and msg[0].upper() == b"EXEC")
        or (isinstance(msg, list) and msg[0].upper() == b"DISCARD")
    ):
        encoder = RespEncoder()
        if msg[0].upper() == b"DISCARD":
            try:
                kv["MULTI"][client_id]
                return encoder.encode("OK", hint="simple")
            except Exception as e:
                print(f"[DISCARD]: {e=}")
                return encoder.encode(Error("ERR DISCARD without MULTI"))
            finally:
                _flush_txn()

        if msg[0].upper() == b"EXEC":
            try:
                responses = []
                for msg in kv["MULTI"][client_id]:
                    fn = MAP_CALL_FN[msg[0].upper()]
                    try:
                        if inspect.iscoroutinefunction(fn):
                            res = await fn(msg, kv, now)
                        else:
                            res = fn(msg, kv, now)
                        responses.append(
                            (res, MAP_CALL_RESPONSE[msg[0].upper()]["hint"])
                        )
                    except TypeError as e:
                        responses.append((Error(e), None))
                return encoder.encode(responses, multi_hints=True)
            except Exception as e:
                print(f"[EXEC]: {e=}")
                return encoder.encode(Error("ERR EXEC without MULTI"))
            finally:
                _flush_txn()

        if msg[0].upper() == b"MULTI":
            _start_txn()

        if (_check_if_in_txn() and msg[0].upper() in MAP_CALL_FN) or (
            msg[0].upper() == b"MULTI"
        ):
            try:
                resp = multi(msg, kv, client_id)
                return encoder.encode(resp, hint="simple")
            except Exception as e:
                print(e)
                return encoder.encode(Error(e))

    if isinstance(msg, list) and msg[0].upper() == b"WATCH":
        encoder = RespEncoder()
        if _check_if_in_txn():
            return encoder.encode(Error("ERR WATCH inside MULTI is not allowed"))
        _store_snapshot()
        keys_watched = msg[1:]
        return encoder.encode("OK", hint="simple")

    if isinstance(msg, list) and msg[0].upper() == b"ECHO":
        encoder = RespEncoder()
        response = bytearray()
        for m in msg[1:]:
            response.extend(encoder.encode(m.decode()))
        return bytes(response)

    if isinstance(msg, list) and msg[0].upper() == b"SET":
        has_set = setk(msg, kv, now)
        encoder = RespEncoder()
        return encoder.encode(has_set, hint="simple")

    if isinstance(msg, list) and msg[0].upper() == b"GET":
        val_or_none = getk(msg, kv, now)
        encoder = RespEncoder()
        return encoder.encode(val_or_none)

    if isinstance(msg, list) and msg[0].upper() in (b"RPUSH", b"LPUSH"):
        arr = push(msg, kv)
        encoder = RespEncoder()
        return encoder.encode(len(arr))

    if isinstance(msg, list) and msg[0].upper() == b"LRANGE":
        arr = lrange(msg, kv)
        encoder = RespEncoder()
        return encoder.encode(arr)

    if isinstance(msg, list) and msg[0].upper() == b"LLEN":
        lname = msg[1]
        larr = kv.get(lname, [])
        return RespEncoder().encode(len(larr))

    if isinstance(msg, list) and msg[0].upper() == b"LPOP":
        elem = pop(msg, kv)
        encoder = RespEncoder()
        return encoder.encode(elem)

    if isinstance(msg, list) and msg[0].upper() == b"BLPOP":
        sleep_time = 0.01
        wait_time = 0.0
        timeout = math.inf
        encoder = RespEncoder()

        # Note: --
        def _update_client_list(lname, client_id, timeout):
            # update wait client list
            if lname not in blpop_wait:
                blpop_wait[lname] = {}
            if client_id not in blpop_wait[lname]:
                blpop_wait[lname][client_id] = timeout

        # --
        while True:
            lname, elem, timeout = blpop(msg, kv)
            _update_client_list(lname, client_id, timeout)
            for cid in blpop_wait[lname].keys():
                if cid != client_id:
                    continue
                if not blpop_wait[lname]:
                    return encoder.encode([], hint="nil")

                if elem and wait_time <= blpop_wait[lname][cid]:
                    blpop_wait[lname].pop(cid, None)
                    return encoder.encode([lname, elem])
                elif not elem and wait_time > blpop_wait[lname][cid]:
                    return encoder.encode([], hint="nil")

            await asyncio.sleep(sleep_time)
            wait_time += sleep_time
            timeout -= 1

    if isinstance(msg, list) and msg[0].upper() == b"TYPE":
        key = msg[1]
        kind = kv.get(key, {"_kind": None}).get("_kind", None)
        if kind is None:
            kind = "none"
        encoder = RespEncoder()
        return encoder.encode(kind, hint="simple")

    if isinstance(msg, list) and msg[0].upper() == b"XADD":
        # XADD stream_key 1526919030474-0 temperature 36 humidity 95
        # "1526919030474-0"
        encoder = RespEncoder()
        try:
            key = xadd(msg, kv, now)
            return encoder.encode(key)
        except Exception as e:
            print(e)
            return encoder.encode(Error(message=str(e)))

    if isinstance(msg, list) and msg[0].upper() == b"XRANGE":
        encoder = RespEncoder()
        return encoder.encode(xrange_(msg, kv))

    if isinstance(msg, list) and msg[0].upper() == b"XREAD":
        sleep_time = 0.001

        # Note: --
        def _update_client_list(sname, client_id, timeout):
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
            _update_client_list(sname, client_id, timeout)
        if is_blocking:
            msg = [msg[0]] + msg[3:]
        encoder = RespEncoder()
        while True:
            resp = xread(msg, kv, now, is_blocking)
            if not is_blocking:
                return encoder.encode(resp, hint=("nil" if not resp else ""))

            if client_id in bl_xread_wait[sname]:
                if (resp and waited_for <= bl_xread_wait[sname][client_id]) or (
                    not resp and waited_for > bl_xread_wait[sname][client_id]
                ):
                    bl_xread_wait[sname].pop(client_id, None)
                    return encoder.encode(resp, hint=("nil" if not resp else ""))
                waited_for += sleep_time
                await asyncio.sleep(sleep_time)

    if isinstance(msg, list) and msg[0].upper() == b"INCR":
        encoder = RespEncoder()
        try:
            resp = await incr(msg, kv)
            return encoder.encode(resp)
        except Exception as e:
            return encoder.encode(Error(e))


async def _message_handler(
    msg: bytes,
    kv: dict,
    blpop_wait: dict,
    client_id: str,
    now: float,
) -> bytes | None:
    if b"PING" in msg:
        return b"+PONG\r\n"
    return await _resp_protocol(msg, kv, blpop_wait, client_id, now)


async def main() -> None:
    kv = {"MULTI": dict()}
    blpop_wait = dict()
    cc = partial(client_connected, kv, blpop_wait)

    server = await asyncio.start_server(
        cc,
        host="localhost",
        port=6379,
    )

    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
