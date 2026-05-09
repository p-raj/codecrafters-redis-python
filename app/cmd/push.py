async def push(msg: bytes, kv: dict, *args, **kwargs):
    rev_ = msg[0].upper() == b"LPUSH"
    key = msg[1]
    larr = kv.get(key, [])
    if not larr:
        kv[key] = larr
    count_vals = len(msg) - 2
    i = 2
    vals = []
    while count_vals:
        vals.append(msg[i])
        count_vals -= 1
        i += 1
    if rev_:
        vals.reverse()
        vals.extend(larr)
        kv[key] = vals
    else:
        larr.extend(vals)
        kv[key] = larr
    return {key: kv[key]}, kv[key]
