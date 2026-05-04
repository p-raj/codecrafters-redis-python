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
    bl_xread_wait: dict,
    multi_wait: dict,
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
                data, kv, client_id, blpop_wait, time.time(), bl_xread_wait, multi_wait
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
    payload: bytes,
    kv: dict,
    client_id: str,
    blpop_wait: dict,
    now: float,
    bl_xread_wait: dict,
    multi_wait: dict,
):
    parser = RespParser()
    parser.feed(payload)
    msg = parser.parse()
    print(f"[PARSED]: {msg} | [Client Id]: {client_id} | [AT]: {now}")
    print(f"[KV]: {kv}")
    print(f"[BLPOP]: {blpop_wait}")
    print(f"[XREAD]: {bl_xread_wait}")
    print(f"[MULTI]: {multi_wait}")

    def _check_if_client_in_multi():
        return client_id in multi_wait

    def _multi_cleanup():
        if multi_wait:
            kv["MULTI"].pop(client_id, None)
            multi_wait.pop(client_id, None)

    if (
        _check_if_client_in_multi()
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
                _multi_cleanup()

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
                        print(f"[EXEC FN EXP]: {e=}")
                        responses.append((Error(e), None))
                return encoder.encode(responses, multi_hints=True)
            except Exception as e:
                print(f"[EXEC]: {e=}")
                return encoder.encode(Error("ERR EXEC without MULTI"))
            finally:
                _multi_cleanup()

        in_txn = client_id in multi_wait  # this is the one that has the transaction
        if msg[0].upper() == b"MULTI":
            multi_wait[client_id] = now
        if (in_txn and msg[0].upper() in MAP_CALL_FN) or (msg[0].upper() == b"MULTI"):
            try:
                resp = multi(msg, kv, client_id)
                return encoder.encode(resp, hint="simple")
            except Exception as e:
                return encoder.encode(Error(e))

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
    client_id: str,
    blpop_wait: dict,
    now: float,
    bl_xread_wait: dict,
    multi_wait: dict,
) -> bytes | None:
    if b"PING" in msg:
        return b"+PONG\r\n"
    return await _resp_protocol(
        msg, kv, client_id, blpop_wait, now, bl_xread_wait, multi_wait
    )


async def main() -> None:
    kv = {}
    blpop_wait = {}
    bl_xread_wait = {}
    multi_wait = {}
    cc = partial(client_connected, kv, blpop_wait, bl_xread_wait, multi_wait)
    server = await asyncio.start_server(
        cc,
        host="localhost",
        port=6379,
    )

    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
