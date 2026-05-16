import heapq


async def zadd(msg: bytes, kv: dict, *args, **kwargs):
    # ZADD racer_scores 8.0 "Sam"
    key = msg[1]
    if key not in kv:
        kv[key] = {
            "_kind": "sorted_sets",
            "value": set(),
            "_value": list(),
        }
        heapq.heapify(kv[key]["_value"])

    score = msg[2]
    value = msg[3]
    v = (score, value)
    new_keys = 0
    if value not in kv[key]["value"]:
        kv[key]["value"].add(value)
        new_keys += 1
        kv[key]["_value"].append(v)

    return {key: kv[key]}, new_keys
