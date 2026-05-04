def multi(msg: bytes, kv: dict, client_id: str, *args, **kwargs):
    if "MULTI" not in kv:
        kv["MULTI"] = {}
    if client_id not in kv["MULTI"]:
        kv["MULTI"][client_id] = list()
        return "OK"
    kv["MULTI"][client_id].append(msg)
    return "QUEUED"
