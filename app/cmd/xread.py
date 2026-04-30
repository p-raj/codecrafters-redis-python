def _get_stream_by_key(key: bytes, tuples: tuple(bytes, list[bytes])) -> list[bytes]:
    for k, v in tuples:
        if k == key:
            return v

def xread(msg: bytes, kv: dict) -> list | None:
    # msg[0] == XREAD
    # msg[1] == STREAMS
    # msg[2] == some_key
    values = []
    for k,v in kv.items():
        if kv[k].get('_kind') == 'stream':
            values.append((k, kv[k].get('value', [])))

    if not values:
        return None
    # values = tuple:(stream-key, [data])

    idx = 2
    while msg[idx].find(b'-') == -1:
        idx += 1

    streams = msg[2:idx]
    entry_ids = msg[idx:]
    # try to get the msg id from there the 0-0 0-1 start
    # and stream_key other_stream_key end

    all_resp = []
    for stream, entry_id in zip(streams, entry_ids):
        resp = []
        val_arr = _get_stream_by_key(stream, values)
        val_start_id, val_start_seq = val_arr[0][0].split(b'-')
        if entry_id == b'0-0':
            srt, srt_seq = val_start_id, val_start_seq
        else:
            srt, srt_seq = entry_id.split(b'-')
            if srt < val_start_id:
                srt = val_start_id
            else:
                srt_seq = val_start_seq

        srt_seq = srt_seq or b'0'
        start= f'{srt.decode()}-{srt_seq.decode()}'.encode()

        i = 0
        while i < len(val_arr):
            if start == val_arr[i][0]:
                break
            i += 1
        
        for val in val_arr[i:]:
            r = [val[0]]
            for k,v in val[1].items():
                r.append([k, v])
            resp.append(r)
        all_resp.append([stream, resp])
    return all_resp