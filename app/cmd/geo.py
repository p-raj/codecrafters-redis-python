async def geoadd(msg: bytes, kv: dict, *args, **kwargs):
    # GEOADD places -0.0884948 51.506479 "London"
    key = msg[1]
    if key not in kv:
        kv[key] = {
            "_kind": "geo",
            "value": set(),
            "_sorted": False,
        }

    lat = msg[2]
    lon = msg[3]
    plc = msg[4]

    kv[key]["value"].add((plc, lat, lon))
    return {key: kv[key]}, 1