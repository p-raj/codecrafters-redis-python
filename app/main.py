import asyncio
from functools import partial
import time
import math
import uuid
from .resp import RespParser, RespEncoder
from .cmd import setk, getk, push, lrange, pop, blpop

async def client_connected(
    kv: dict,
    blpop_wait: dict,
    client_id: str,
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter
) -> None:
    try:
        while True:
            data = await reader.read(1024)
            if not data:
                print("Client Disconnected")
                break
            print(f"{data=}")
            response = await _message_handler(data, kv, client_id, blpop_wait, time.time())

            if response is not None:
                writer.write(response)
                await writer.drain()
    finally:
        writer.close()
        await writer.wait_closed()


async def _resp_protocol(payload: bytes, kv: dict, client_id: str, blpop_wait: dict, now: float):
    parser = RespParser()
    parser.feed(payload)
    msg = parser.parse()
    print(f"[PAYLOAD]: {msg=}. [AT]: {now}")
    print(kv)
    
    if isinstance(msg, list) and msg[0].upper() == b'ECHO':
        encoder = RespEncoder()
        response = bytearray()
        for m in msg[1:]:
            response.extend(encoder.encode(m.decode()))
        return bytes(response)

    if isinstance(msg, list) and msg[0].upper() == b'SET':
        is_set = setk(msg, kv, now)
        encoder = RespEncoder()
        if is_set:
            return encoder.encode('OK', hint="simple")
        return encoder.encode(None)

    if isinstance(msg, list) and msg[0].upper() == b'GET':
        val_or_none = getk(msg, kv, now)
        encoder = RespEncoder()
        if val_or_none:
            return encoder.encode(val_or_none)
        return encoder.encode(None)

    if isinstance(msg, list) and msg[0].upper() in (b'RPUSH', b'LPUSH'):
        arr = push(msg, kv)
        encoder = RespEncoder()
        return encoder.encode(len(arr))

    if isinstance(msg, list) and msg[0].upper() == b'LRANGE':
        arr = lrange(msg, kv)
        encoder = RespEncoder()
        return encoder.encode(arr)

    if isinstance(msg, list) and msg[0].upper() == b'LLEN':
        lname = msg[1]
        larr = kv.get(lname, [])
        return RespEncoder().encode(len(larr))

    if isinstance(msg, list) and msg[0].upper() == b'LPOP':
        elem = pop(msg, kv)
        encoder = RespEncoder()
        return encoder.encode(elem)

    if isinstance(msg, list) and msg[0].upper() == b'BLPOP':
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

    if isinstance(msg, list) and msg[0].upper() == b'TYPE':
        key = msg[1]
        val = kv.get(key, {'value': None}).get('value', None)
        if val == None:
            val = "none"
        else:
            val = val.decode()
            # string, list, set, zset, hash, stream, and vectorset.
            if isinstance(val, str):
                val = "string"
            elif isinstance(val, list):
                val = "list"
            elif isinstance(val, set):
                val = "set"
            else:
                val = "none"
        encoder = RespEncoder()
        return encoder.encode(val, hint="simple")


async def _message_handler(msg: bytes, kv: dict, client_id: str, blpop_wait: dict, now: float) -> bytes | None:
    if b"PING" in msg:
        return b"+PONG\r\n"
    else:
        return await _resp_protocol(msg, kv, client_id, blpop_wait, now)
    return None


async def main() -> None:
    kv = {}
    blpop_wait = {}
    client_id = uuid.uuid4().hex
    cc = partial(
        client_connected,
        kv,
        blpop_wait,
        client_id
    )
    server = await asyncio.start_server(
        cc,
        host="localhost",
        port=6379,
    )

    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
