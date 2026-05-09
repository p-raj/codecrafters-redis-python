async def multi(
    msg: bytes, kv: dict, client_id: str, multi_wait: list, *args, **kwargs
):
    if len(multi_wait) == 0:
        return None, "OK"
    return msg, "QUEUED"
