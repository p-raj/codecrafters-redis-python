import asyncio
from functools import partial
import time

from .resp import RespParser, RespEncoder
from .cmd import setk, getk, push, lrange

async def client_connected(
    kv: dict,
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
            response = _message_handler(data, kv, time.time())

            if response is not None:
                writer.write(response)
                await writer.drain()
    finally:
        writer.close()
        await writer.wait_closed()


def _resp_protocol(payload: bytes, kv: dict, now: float):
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
        lname = msg[1]
        larr = kv.get(lname, [])
        elem = None
        if not len(larr):
            return RespEncoder().encode(None)

        if len(msg) > 2:
            splice_at = int(msg[2])
            if splice_at > len(larr):
                splice_at = len(arr)
            elif splice_at < 0:
                splice_at = 0
            pop, rem = larr[:splice_at], larr[splice_at:]
            kv[lname] = rem
            return RespEncoder().encode(pop)
        else:
            elem = larr.pop(0)
            kv[lname] = larr
            return RespEncoder().encode(elem)
            
        

def _message_handler(msg: bytes, kv: dict, now: float) -> bytes | None:
    if b"PING" in msg:
        return b"+PONG\r\n"
    else:
        return _resp_protocol(msg, kv, now)
    return None


async def main() -> None:
    kv = {}
    cc = partial(
        client_connected,
        kv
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
