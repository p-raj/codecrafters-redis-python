import asyncio
from app.utils.literal_eval import get_primitive_type, get_primitive_val

async def incr(msg: bytes, kv: dict):
    lock = asyncio.Lock()
    await lock.acquire()
    try:
        key = msg[1]
        if key not in kv:
            kv[key] = {
                '_kind': "number",
                'value': 1,
            }
        else:
            kv[key] = {
                '_kind': get_primitive_type(kv[key]['value']),
                'value': get_primitive_val(kv[key]['value']) + 1,
            }
        return kv[key]['value']
    finally:
        lock.release()