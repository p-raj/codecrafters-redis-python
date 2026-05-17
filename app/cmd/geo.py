def _valid_lat(lat: bytes) -> bool:
    # Valid latitudes are from -85.05112878° to +85.05112878°
    # Both of these limits are inclusive, so -85.05112878° and +85.05112878° are both valid.
    # The reason these limits are not -/+90° is because of the Web Mercator projection that Redis uses.
    lat = float(lat.decode())
    return -85.05112878 <= lat and lat <= +85.05112878

def _valid_lon(lon: bytes) -> bool:
    # Valid longitudes are from -180° to +180°
    # Both these limits are inclusive, so -180° and +180° are both valid.
    # Valid latitudes are from -85.05112878° to +85.05112878°
    # Both of these limits are inclusive, so -85.05112878° and +85.05112878° are both valid.
    # The reason these limits are not -/+90° is because of the Web Mercator projection that Redis uses.
    lon = float(lon.decode())
    return -180 <= lon and lon <= +180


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

    if not _valid_lat(lat) or not _valid_lon(lon):
        raise TypeError(f"ERR invalid longitude,latitude pair {lat.decode()},{lon.decode()}")

    kv[key]["value"].add((plc, lat, lon))
    return {key: kv[key]}, 1