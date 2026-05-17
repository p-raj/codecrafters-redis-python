from app.utils.literal_eval import get_primitive_type
from app.constants import NO_EXPIRY
from app.store import scalar_record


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
    ttl = now + timeout + 0.1 if ex else NO_EXPIRY
    kv[key] = scalar_record(
        v,
        kind=get_primitive_type(v),
        ttl=ttl,
        expiry_unit=ex,
    )
    return {key: kv[key]}, "OK"
