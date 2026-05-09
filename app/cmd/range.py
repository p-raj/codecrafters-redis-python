async def lrange(msg, kv, *args, **kwargs):
    key = msg[1]
    start = int(msg[2].decode())
    end = int(msg[3].decode())
    larr = kv.get(key)
    if not larr or start >= len(larr):
        return {key: []}, []
    else:
        if start < 0:
            s = len(larr) + start
            if s < 0:
                s = 0
            start = s
        end = len(larr) if end >= len(larr) else end
        if end < 0:
            e = len(larr) + end
            if e < 0:
                e = 0
            end = e
        return {key: larr[start : end + 1]}, larr[start : end + 1]
