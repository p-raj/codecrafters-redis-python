import re


async def keys(msg: bytes, kv: dict, now: float, *args, **kwargs):
    key = msg[1]
    keys = list(kv.keys())
    ret_val = []
    if key == b"*":
        ret_val = keys
    else:
        ret_val = list(filter(lambda x: re.match(key, x), keys))
    return {key: ret_val}, ret_val
