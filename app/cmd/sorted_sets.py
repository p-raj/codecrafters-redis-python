async def zadd(msg: bytes, kv: dict, *args, **kwargs):
    # ZADD racer_scores 8.0 "Sam"
    key = msg[1]
    if key not in kv:
        kv[key] = {
            "_kind": "sorted_sets",
            "value": set(),
            "_value": list(),
            "_sorted": False,
        }

    score = msg[2]
    value = msg[3]

    sv = (score, value)
    new_keys = 0
    if value not in kv[key]["value"]:
        kv[key]["value"].add(value)
        new_keys += 1

    if not new_keys:
        for idx, val in enumerate(kv[key]["_value"]):
            if val[1] == value:
                kv[key]["_value"][idx] = sv
    else:
        kv[key]["_value"].append(sv)
    kv[key]["_sorted"] = False

    return {key: kv[key]}, new_keys


async def zrank(msg: bytes, kv: dict, *args, **kwargs):
    key = msg[1]
    if key not in kv:
        return {key: None}, None
    set_ = kv[key]["value"]
    value = msg[2]
    if value not in set_:
        return {key: None}, None

    sv_ = kv[key]["_value"]
    if not kv[key]["_sorted"]:
        sv_.sort()
        kv[key]["_value"] = sv_
        kv[key]["_sorted"] = True
    rank = 0
    while rank < len(sv_) and sv_[rank][1] != value:
        rank += 1
    return {key: kv[key]}, rank


async def zrange(msg: bytes, kv: dict, *args, **kwargs):
    key = msg[1]
    if key not in kv:
        return {key: None}, []

    # dupe
    sv_ = kv[key]["_value"]
    if not kv[key]["_sorted"]:
        sv_.sort()
        kv[key]["_value"] = sv_
        kv[key]["_sorted"] = True

    srank, erank = int(msg[2].decode()), int(msg[3].decode())
    len_ = len(sv_)
    if srank < 0:
        srank += len_
    if erank < 0:
        erank += len_
    resp = []
    for idx, val in enumerate(sv_):
        if srank <= idx and idx <= erank:
            resp.append(val[1])
    return {key: kv[key]}, resp


async def zcard(msg: bytes, kv: dict, *args, **kwargs):
    key = msg[1]
    if key not in kv:
        return {key: None}, 0

    return {key: kv[key]}, len(kv[key]["value"])


async def zscore(msg: bytes, kv: dict, *args, **kwargs):
    key = msg[1]
    if key not in kv:
        return {key: None}, None

    value = msg[2]
    sv_ = kv[key]["_value"]
    for sv in sv_:
        if sv[1] == value:
            return {key: kv[key]}, sv[0]
    return {key: None}, None
