def pop(msg: bytes, kv: dict, *args, **kwargs):
    lname = msg[1]
    larr = kv.get(lname, [])
    elem = None
    if not len(larr):
        return None

    if len(msg) > 2:
        splice_at = int(msg[2])
        if splice_at > len(larr):
            splice_at = len(larr)
        elif splice_at < 0:
            splice_at = 0
        pop_, rem_ = larr[:splice_at], larr[splice_at:]
        kv[lname] = rem_
        return pop_
    else:
        elem = larr.pop(0)
        kv[lname] = larr
        return elem
