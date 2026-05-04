def getk(msg: bytes, kv: dict, now: float, *args, **kwargs):
    k = msg[1]
    v = kv.get(k)
    if not v:
        return None
    else:
        ttl = v.get("ttl")
        print(now, ttl, ttl >= now)
        if ttl == -1 or (ttl >= now):
            return v["value"]
        else:
            return None
