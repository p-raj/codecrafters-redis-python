import asyncio
from app.utils.literal_eval import get_primitive_type, get_primitive_val, to_bytes


async def incr(msg: bytes, kv: dict, *args, **kwargs):
    lock = asyncio.Lock()
    await lock.acquire()
    try:
        key = msg[1]
        if key not in kv:
            kv[key] = {
                "_kind": "number",
                "value": to_bytes(1),
                "ttl": -1,
            }
        else:
            v = get_primitive_val(kv[key]["value"]) + 1
            kv[key] = {
                "_kind": get_primitive_type(kv[key]["value"]),
                "value": to_bytes(v),
                "ttl": -1,
            }
        return {key: kv[key]}, get_primitive_val(kv[key]["value"])
    except TypeError:
        raise TypeError("ERR value is not an integer or out of range")
    finally:
        lock.release()
