async def zadd(msg: bytes, kv: dict, *args, **kwargs):
    # ZADD racer_scores 8.0 "Sam"
    key = msg[1]
    if key not in kv:
        kv[key] = {
            "_kind": "sorted_sets",
            "value": set(),
            "_value": list(),
        }

    score = msg[2]
    value = msg[3]

    sv = (score, value)
    new_keys = 0
    if value not in kv[key]["value"]:
        kv[key]["value"].add(value)
        new_keys += 1
        kv[key]["_value"].append(sv)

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
    sv_.sort()
    rank = 0
    while rank < len(sv_) and sv_[rank][1] != value:
        rank += 1
    return {key: kv[key]}, rank
