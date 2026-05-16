async def zadd(msg: bytes, kv: dict, *args, **kwargs):
    # ZADD racer_scores 8.0 "Sam"
    key = msg[1]
    if key not in kv:
        kv[key] = {
            "_kind": "sorted_sets",
            "value": set(),
        }

    score = msg[2]
    value = msg[3]
    v = (score, value)
    new_keys = 0
    if v not in kv[key]["value"]:
        kv[key]["value"].add(v)
        new_keys += 1

    return {key: kv[key]}, new_keys
