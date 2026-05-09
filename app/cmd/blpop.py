from typing import Any
import math


async def blpop(msg: bytes, kv: dict, *args, **kwargs) -> tuple(str, Any, int):
    lname = msg[1]
    larr = kv.get(lname, [])
    timeout = math.inf
    elem = None
    if len(msg) > 2:
        if float(msg[-1]) > 0.0:
            timeout = float(msg[-1])

    if not len(larr):
        return {lname: elem}, timeout

    elem = larr.pop(0)
    kv[lname] = larr
    return {lname: elem}, timeout
