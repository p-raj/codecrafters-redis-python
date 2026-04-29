def xread(msg: bytes, kv: dict) -> list | None:
    values = []
    for k,v in kv.items():
        if kv[k].get('_kind') == 'stream':
            values.append((k, kv[k].get('value', [])))

    if not values:
        return None

    all_resp = []
    for tup in values:
        resp = []
        key = tup[0]
        val_arr = tup[1]
        if msg[3] == b'0-0':
            srt, srt_seq = val_arr[0][0].split(b'-')
        else:
            srt, srt_seq = msg[3].split(b'-')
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
        all_resp.append([key, resp])
    return all_resp