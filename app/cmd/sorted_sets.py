from app.store import IS_SORTED, SORTED_VALUES, VALUE, sorted_set_record


def _score_member_key(scored_member):
    score, member = scored_member
    return float(score), member


def _sorted_members(zset: dict):
    if not zset[IS_SORTED]:
        zset[SORTED_VALUES].sort(key=_score_member_key)
        zset[IS_SORTED] = True
    return zset[SORTED_VALUES]


def _normalize_rank(rank: int, member_count: int) -> int:
    return rank + member_count if rank < 0 else rank


async def zadd(msg: bytes, kv: dict, *args, **kwargs):
    key = msg[1]
    if key not in kv:
        kv[key] = sorted_set_record()

    score = msg[2]
    value = msg[3]

    scored_member = (score, value)
    new_keys = 0
    if value not in kv[key][VALUE]:
        kv[key][VALUE].add(value)
        new_keys += 1

    if not new_keys:
        for index, existing_member in enumerate(kv[key][SORTED_VALUES]):
            if existing_member[1] == value:
                kv[key][SORTED_VALUES][index] = scored_member
    else:
        kv[key][SORTED_VALUES].append(scored_member)
    kv[key][IS_SORTED] = False

    return {key: kv[key]}, new_keys


async def zrank(msg: bytes, kv: dict, *args, **kwargs):
    key = msg[1]
    if key not in kv:
        return {key: None}, None
    value = msg[2]
    if value not in kv[key][VALUE]:
        return {key: None}, None

    sorted_members = _sorted_members(kv[key])
    rank = 0
    while rank < len(sorted_members) and sorted_members[rank][1] != value:
        rank += 1
    return {key: kv[key]}, rank


async def zrange(msg: bytes, kv: dict, *args, **kwargs):
    key = msg[1]
    if key not in kv:
        return {key: None}, []

    sorted_members = _sorted_members(kv[key])

    member_count = len(sorted_members)
    start_rank = _normalize_rank(int(msg[2].decode()), member_count)
    end_rank = _normalize_rank(int(msg[3].decode()), member_count)
    if end_rank > member_count:
        end_rank = member_count

    members = [
        member
        for index, (_, member) in enumerate(sorted_members)
        if start_rank <= index <= end_rank
    ]
    return {key: kv[key]}, members


async def zcard(msg: bytes, kv: dict, *args, **kwargs):
    key = msg[1]
    if key not in kv:
        return {key: None}, 0

    return {key: kv[key]}, len(kv[key][VALUE])


async def zscore(msg: bytes, kv: dict, *args, **kwargs):
    key = msg[1]
    if key not in kv:
        return {key: None}, None

    value = msg[2]
    for score, member in kv[key][SORTED_VALUES]:
        if member == value:
            return {key: kv[key]}, score
    return {key: None}, None


async def zrem(msg: bytes, kv: dict, *args, **kwargs):
    key = msg[1]
    if key not in kv:
        return {key: None}, 0

    value = msg[2]
    set_ = kv[key][VALUE]
    if value not in set_:
        return {key: None}, 0

    _, r = await zrank(msg, kv, *args, **kwargs)
    if r is None:
        return {key: None}, 0

    set_.remove(value)
    list_ = kv[key][SORTED_VALUES]
    list_.pop(r)
    kv[key].update(
        {
            VALUE: set_,
            SORTED_VALUES: list_,
            IS_SORTED: False,
        }
    )
    return {key: kv[key]}, 1
