import asyncio
from functools import partial
import time
import math
import uuid
from .resp import RespParser, RespEncoder, Error
from .cmd import setk, getk, push, lrange, pop, blpop, xadd, xrange_, xread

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
            print(f"[PAYLOAD]: {data}")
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
    print(f"[PARSED]: {msg}. [AT]: {now}")
    print(f"[KV]: {kv}")
    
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
        kind = kv.get(key, {'_kind': None}).get('_kind', None)
        if kind == None:
            kind = "none"
        encoder = RespEncoder()
        return encoder.encode(kind, hint="simple")

    if isinstance(msg, list) and msg[0].upper() == b'XADD':
        # XADD stream_key 1526919030474-0 temperature 36 humidity 95
        # "1526919030474-0"
        encoder = RespEncoder()
        try:
            key = xadd(msg, kv, now)
            return encoder.encode(key)
        except Exception as e:
            print(e)
            return encoder.encode(Error(message=str(e)))
    
    if isinstance(msg, list) and msg[0].upper() == b'XRANGE':
        encoder = RespEncoder()
        return encoder.encode(xrange_(msg, kv))

    if isinstance(msg, list) and msg[0].upper() == b'XREAD':
        encoder = RespEncoder()
        return encoder.encode(xread(msg, kv))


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
