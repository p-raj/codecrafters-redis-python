def setk(msg: bytes, kv: dict, now: float)-> bool:
    # SET mykey value EX 10
    k = msg[1]
    v = msg[2]
    ex = None
    timeout = -1
    if len(msg) > 4:
        ex = msg[3]
    if len(msg) > 5:
        timeout = msg[4]
    if ex == b'PX':
        timeout = timeout / 1000
    ttl = now + timeout + 0.1 if ex else -1
    _kind = "string"
    try:
        v_ = ast.literal_eval(v.decode())
        if isinstance(v_, int):
            _kind = "number"
        elif isinstance(v_, float):
            _kind = "float"
    except Exception as e:
        print(e)
    kv[k] = {
        # TODO: add support for int, float, big numbers
        '_kind': _kind,
        'value': v,
        'ttl': ttl,
        '_ex': ex
    }
    return True