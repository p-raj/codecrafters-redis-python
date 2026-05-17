from .sorted_sets import zadd, zscore

from typing import Final


MIN_LATITUDE: Final = -85.05112878
MAX_LATITUDE: Final = 85.05112878
MIN_LONGITUDE: Final = -180
MAX_LONGITUDE: Final = 180

def _parse_float(value: bytes) -> float | None:
    try:
        return float(value.decode())
    except (UnicodeDecodeError, ValueError):
        return None


def _valid_lat(lat: bytes) -> bool:
    value = _parse_float(lat)

    if value is None:
        return False

    return MIN_LATITUDE <= value <= MAX_LATITUDE


def _valid_lon(lon: bytes) -> bool:
    value = _parse_float(lon)

    if value is None:
        return False

    return MIN_LONGITUDE <= value <= MAX_LONGITUDE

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

    score = f"{encode(float(lat.decode()), float(lon.decode()))}".encode()
    # ZADD racer_scores 8.0 "Sam"

    zmsg = [msg[0], msg[1], score, plc]
    return await zadd(zmsg, kv)

async def geopos(msg: bytes, kv: dict, *args, **kwargs):
    res = []
    key = msg[1]
    if key not in kv:
        for plc in msg[2:]:
            res.append([])
        return {}, res

    for plc in msg[2:]:
        _, pos = await zscore([msg[0], msg[1], plc], kv)
        if pos is None:
            res.append([])
        else:
            lat, lon = decode(int(pos.decode()))
            res.append([lon, lat])
    return {}, res

async def geodist(msg: bytes, kv: dict, *args, **kwargs):
    plc1 = msg[2]
    plc2 = msg[3]
    _, pos1 = await zscore([msg[0], msg[1], plc1], kv)
    _, pos2 = await zscore([msg[0], msg[1], plc2], kv)
    lat1, lon1 = decode(int(pos1.decode()))
    lat2, lon2 = decode(int(pos2.decode()))
    d = haversine(lat1, lon1, lat2, lon2)
    return {}, str(d)

async def geosearch(msg: bytes, kv: dict, *args, **kwargs):
    key = msg[1]
    lat1 = float(msg[4].decode())
    lon1 = float(msg[3].decode())
    dist = float(msg[6].decode())
    res = []

    for plc in kv[key]["value"]:
        print(plc)
        _, pos1 = await zscore([msg[0], msg[1], plc], kv)
        print(pos1)
        if not pos1:
            continue
        lat2, lon2 = decode(int(pos1.decode()))
        if haversine(lat1, lon1, lat2, lon2) <= dist:
            res.append(plc)
    return {}, res


###########################################################
## UTILS
###########################################################

from math import radians, sin, cos, sqrt, asin

def haversine(lat1, lon1, lat2, lon2):
    R = 6372797.560856  # Earth radius in kilometers

    dLat = radians(lat2 - lat1)
    dLon = radians(lon2 - lon1)
    lat1 = radians(lat1)
    lat2 = radians(lat2)

    a = sin(dLat / 2)**2 + cos(lat1) * cos(lat2) * sin(dLon / 2)**2
    c = 2 * asin(sqrt(a))

    return round((R * c), 4)


###########################################################
## UTILS
###########################################################
LATITUDE_RANGE = MAX_LATITUDE - MIN_LATITUDE
LONGITUDE_RANGE = MAX_LONGITUDE - MIN_LONGITUDE


def encode(latitude: float, longitude: float) -> int:
    # Normalize to the range 0-2^26
    normalized_latitude = 2**26 * (latitude - MIN_LATITUDE) / LATITUDE_RANGE
    normalized_longitude = 2**26 * (longitude - MIN_LONGITUDE) / LONGITUDE_RANGE

    # Truncate to integers
    normalized_latitude = int(normalized_latitude)
    normalized_longitude = int(normalized_longitude)

    return interleave(normalized_latitude, normalized_longitude)


def interleave(x: int, y: int) -> int:
    x = spread_int32_to_int64(x)
    y = spread_int32_to_int64(y)

    y_shifted = y << 1
    return x | y_shifted


def spread_int32_to_int64(v: int) -> int:
    v = v & 0xFFFFFFFF

    v = (v | (v << 16)) & 0x0000FFFF0000FFFF
    v = (v | (v << 8)) & 0x00FF00FF00FF00FF
    v = (v | (v << 4)) & 0x0F0F0F0F0F0F0F0F
    v = (v | (v << 2)) & 0x3333333333333333
    v = (v | (v << 1)) & 0x5555555555555555

    return v

def decode(geo_code: int) -> (float, float):
    """
    decode converts geo code(WGS84) to tuple of (latitude, longitude)
    """
    # Align bits of both latitude and longitude to take even-numbered position
    y = geo_code >> 1
    x = geo_code
    
    # Compact bits back to 32-bit ints
    grid_latitude_number = compact_int64_to_int32(x)
    grid_longitude_number = compact_int64_to_int32(y)
    
    return convert_grid_numbers_to_coordinates(grid_latitude_number, grid_longitude_number)


def compact_int64_to_int32(v: int) -> int:
    """
    Compact a 64-bit integer with interleaved bits back to a 32-bit integer.
    This is the reverse operation of spread_int32_to_int64.
    """
    v = v & 0x5555555555555555
    v = (v | (v >> 1)) & 0x3333333333333333
    v = (v | (v >> 2)) & 0x0F0F0F0F0F0F0F0F
    v = (v | (v >> 4)) & 0x00FF00FF00FF00FF
    v = (v | (v >> 8)) & 0x0000FFFF0000FFFF
    v = (v | (v >> 16)) & 0x00000000FFFFFFFF
    return v


def convert_grid_numbers_to_coordinates(grid_latitude_number, grid_longitude_number) -> (float, float):
    # Calculate the grid boundaries
    grid_latitude_min = MIN_LATITUDE + LATITUDE_RANGE * (grid_latitude_number / (2**26))
    grid_latitude_max = MIN_LATITUDE + LATITUDE_RANGE * ((grid_latitude_number + 1) / (2**26))
    grid_longitude_min = MIN_LONGITUDE + LONGITUDE_RANGE * (grid_longitude_number / (2**26))
    grid_longitude_max = MIN_LONGITUDE + LONGITUDE_RANGE * ((grid_longitude_number + 1) / (2**26))
    
    # Calculate the center point of the grid cell
    latitude = (grid_latitude_min + grid_latitude_max) / 2
    longitude = (grid_longitude_min + grid_longitude_max) / 2
    return (latitude, longitude)
