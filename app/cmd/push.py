def push(msg: bytes, kv: dict, *args, **kwargs):
    rev_ = msg[0].upper() == b"LPUSH"
    lname = msg[1]
    larr = kv.get(lname, [])
    if not larr:
        kv[lname] = larr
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
        kv[lname] = vals
    else:
        larr.extend(vals)
        kv[lname] = larr
    return kv[lname]
