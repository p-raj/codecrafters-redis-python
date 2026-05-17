from app.constants import NO_EXPIRY
from app.store import TTL, VALUE


async def getk(msg: bytes, kv: dict, now: float, *args, **kwargs):
    key = msg[1]
    entry = kv.get(key)
    if not entry:
        return {key: None}, None

    ttl = entry.get(TTL)
    if ttl == NO_EXPIRY or ttl >= now:
        return {key: kv[key]}, kv[key][VALUE]
    return {key: None}, None
