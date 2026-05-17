from app.utils.literal_eval import get_primitive_type, get_primitive_val, to_bytes
from app.store import VALUE, ValueKind, scalar_record


async def incr(msg: bytes, kv: dict, *args, **kwargs):
    try:
        key = msg[1]
        if key not in kv:
            kv[key] = scalar_record(to_bytes(1), kind=ValueKind.NUMBER.value)
        else:
            v = get_primitive_val(kv[key][VALUE]) + 1
            kv[key] = scalar_record(
                to_bytes(v),
                kind=get_primitive_type(kv[key][VALUE]),
            )
        return {key: kv[key]}, get_primitive_val(kv[key][VALUE])
    except TypeError:
        raise TypeError("ERR value is not an integer or out of range")
