async def acl(msg: bytes, kv: dict, *args, **kwargs):
    if msg[1] == b"WHOAMI":
        return await whoami(msg, kv, *args, **kwargs)
    return {}, "default"


async def whoami(msg: bytes, kv: dict, *args, **kwargs):
    return {}, "default"
