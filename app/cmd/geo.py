from .sorted_sets import zadd

from typing import Final


MIN_LAT: Final = -85.05112878
MAX_LAT: Final = 85.05112878

MIN_LON: Final = -180.0
MAX_LON: Final = 180.0


def _parse_float(value: bytes) -> float | None:
    try:
        return float(value.decode())
    except (UnicodeDecodeError, ValueError):
        return None


def _valid_lat(lat: bytes) -> bool:
    value = _parse_float(lat)

    if value is None:
        return False

    return MIN_LAT <= value <= MAX_LAT


def _valid_lon(lon: bytes) -> bool:
    value = _parse_float(lon)

    if value is None:
        return False

    return MIN_LON <= value <= MAX_LON

async def geoadd(msg: bytes, kv: dict, *args, **kwargs):
    # GEOADD places -0.0884948 51.506479 "London"
    key = msg[1]
    if key not in kv:
        kv[key] = {
            "_kind": "geo",
            "value": set(),
            "_value": list(),
            "_sorted": False,
        }

    lon = msg[2]
    lat = msg[3]
    plc = msg[4]

    if not _valid_lat(lat) or not _valid_lon(lon):
        raise TypeError(f"ERR invalid longitude,latitude pair {lat.decode()},{lon.decode()}")

    score = b'0'
    # ZADD racer_scores 8.0 "Sam"

    zmsg = [msg[0], msg[1], score, plc]
    return await zadd(zmsg, kv)
