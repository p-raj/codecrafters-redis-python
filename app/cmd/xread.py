from app.store import VALUE, ValueKind, entry_kind


def _get_stream_by_key(key: bytes, tuples: tuple(bytes, list[bytes])) -> list[bytes]:
    for k, v in tuples:
        if k == key:
            return v


def _gt(a: bytes, b: bytes) -> bool:
    am, asq = map(int, a.split(b"-"))
    bm, bsq = map(int, b.split(b"-"))
    return (am > bm) or (am == bm and asq > bsq)


def _eq(a: bytes, b: bytes) -> bool:
    am, asq = map(int, a.split(b"-"))
    bm, bsq = map(int, b.split(b"-"))
    return am == bm


def _is_zero(a: bytes) -> bool:
    return a == b"0-0"


async def xread(
    msg: bytes, kv: dict, now: float, is_blocking: bool = False, *args, **kwargs
) -> list | None:
    # msg[0] == XREAD
    # msg[1] == STREAMS
    # msg[2] == some_key
    streams = {}
    for k, v in kv.items():
        if entry_kind(v) != ValueKind.STREAM.value:
            continue
        # values.append((k, kv[k].get('value', [])))
        if not kv[k][VALUE]:
            continue
        if k not in streams:
            streams[k] = list()
        streams[k].extend(kv[k][VALUE])

    if not streams:
        return {}, None
    # values = tuple:(stream-key, [data])
    # [KV]: {b'orange': {'_kind': 'stream', 'value': [(b'0-1', {b'temperature': b'78'})]}}
    start_idx = 2
    time_idx = start_idx
    is_blocking_for_new = False
    while time_idx < len(msg) and msg[time_idx].find(b"-") == -1:
        time_idx += 1

    if is_blocking and msg[time_idx - 1] == b"$":
        time_idx -= 1
        is_blocking_for_new = True

    requested_streams = msg[start_idx:time_idx]
    if is_blocking_for_new:
        requested_times = [b"$"] * len(requested_streams)
    else:
        requested_times = msg[time_idx:]

    response = []
    for stream_key, req_time in zip(requested_streams, requested_times):
        if stream_key not in streams:
            continue
        stream_values = streams[stream_key]
        # stream_values=[(b'0-1', {b'temperature': b'88'})]
        if not stream_values:
            continue
        # [(b'0-1', {b'temperature': b'78'}), (b'0-2', {b'temperature': b'78'})]
        start_time = None
        if is_blocking_for_new:
            start_time = stream_values[-1][0]
        elif _is_zero(req_time):
            start_time = stream_values[0][0]
        else:
            start_time = req_time
        # we need req_time as xx-xx
        # or the code below fails
        req_time = start_time

        if _gt(req_time, stream_values[-1][0]):
            # requested time is bigger than the last element
            continue

        query_time_at_idx = 0
        for rt, _, _ in stream_values:
            if _eq(rt, req_time):
                break
            query_time_at_idx += 1

        resp = []
        resp_values = stream_values[query_time_at_idx:]
        if not resp_values:
            continue
        for val in resp_values:
            rvs = []
            for k, v in val[1].items():
                if (
                    is_blocking
                    and _gt(val[0], req_time)
                    or (not is_blocking)
                    or (is_blocking_for_new and val[2] > now)
                ):
                    rvs.extend([k, v])
            if rvs:
                resp.extend([stream_key, [[val[0], rvs]]])
        if resp:
            response.append(resp)
    return {}, response
