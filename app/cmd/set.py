from app.utils.literal_eval import get_primitive_type


async def setk(msg: bytes, kv: dict, now: float, *args, **kwargs):
    # SET mykey value EX 10
    key = msg[1]
    v = msg[2]
    ex = None
    timeout = -1
    if len(msg) > 4:
        ex = msg[3].upper()
    if len(msg) > 5:
        timeout = msg[4]
    if ex == b"PX":
        timeout = timeout / 1000
    ttl = now + timeout + 0.1 if ex else -1
    kv[key] = {
        # TODO: add support for int, float, big numbers
        "_kind": get_primitive_type(v),
        "value": v,
        "ttl": ttl,
        "_ex": ex,
    }
    return {key: kv[key]}, "OK"
