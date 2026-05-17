from app.store import VALUE


async def xrange_(msg: bytes, kv: dict, *args, **kwargs) -> list | None:
    key = msg[1]
    if key not in kv:
        return None
    values = kv[key][VALUE]
    if not values:
        return key, None

    if msg[2] == b"-" or msg[2] == b"0-0":
        srt, srt_seq = values[0][0].split(b"-")
    else:
        srt, srt_seq = msg[2].split(b"-")
    if len(msg) == 4:
        if msg[3] == b"+":
            end, end_seq = values[-1][0].split(b"-")
        else:
            end, end_seq = msg[3].split(b"-")
    else:
        end, end_seq = values[-1][0].split(b"-")

    srt_seq = srt_seq or b"0"
    end_seq = end_seq or b"0"
    start, end = (
        f"{srt.decode()}-{srt_seq.decode()}".encode(),
        f"{end.decode()}-{end_seq.decode()}".encode(),
    )
    i = 0
    while i < len(values):
        if start == values[i][0]:
            break
        i += 1
    j = i
    while j < len(values):
        if end == values[j][0]:
            break
        j += 1

    resp = []
    for val in values[i : j + 1]:
        r = [val[0]]
        for k, v in val[1].items():
            r.append([k, v])
        resp.append(r)
    return {key: resp}, resp
