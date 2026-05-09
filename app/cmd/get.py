async def getk(msg: bytes, kv: dict, now: float, *args, **kwargs):
    key = msg[1]
    v = kv.get(key)
    if not v:
        return {key: None}, None
    else:
        ttl = v.get("ttl")
        print(now, ttl, ttl >= now)
        if ttl == -1 or (ttl >= now):
            return {key: kv[key]}, kv[key]["value"]
        else:
            return {key: None}, None
