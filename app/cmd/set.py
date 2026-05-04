from app.utils.literal_eval import get_primitive_type, get_primitive_val


def setk(msg: bytes, kv: dict, now: float, *args, **kwargs) -> bool:
    # SET mykey value EX 10
    k = msg[1]
    v = msg[2]
    ex = None
    timeout = -1
    if len(msg) > 4:
        ex = msg[3]
    if len(msg) > 5:
        timeout = msg[4]
    if ex == b"PX":
        timeout = timeout / 1000
    ttl = now + timeout + 0.1 if ex else -1
    _kind = get_primitive_type(v)
    _val = get_primitive_val(v)
    kv[k] = {
        # TODO: add support for int, float, big numbers
        "_kind": _kind,
        "value": _val,
        "ttl": ttl,
        "_ex": ex,
    }
    return True
