def blpop(msg: bytes, kv: dict) -> tuple(str, Any, int):
    lname = msg[1]
    larr = kv.get(lname, [])
    timeout = 0
    elem = None

    if not len(larr):
        return lname, elem, timeout

    if len(msg) > 2:
        timeout = int(msg[-1])
    
    elem = larr.pop(0)
    kv[lname] = larr
    return lname, elem, timeout
