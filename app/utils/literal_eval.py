import ast

from app.store import ValueKind


def get_primitive_type(v: bytes) -> str:
    _kind = ValueKind.STRING.value
    if isinstance(v, bytes):
        v = v.decode()
    if isinstance(v, int):
        _kind = ValueKind.NUMBER.value
    if isinstance(v, float):
        _kind = ValueKind.NUMBER.value
    try:
        v_ = ast.literal_eval(v)
        if isinstance(v_, int):
            _kind = ValueKind.NUMBER.value
        elif isinstance(v_, float):
            _kind = ValueKind.FLOAT.value
    except (ValueError, SyntaxError):
        pass
    return _kind


def get_primitive_val(v: bytes | int | float) -> int | float | None:
    if isinstance(v, bytes):
        v = v.decode()
    try:
        return ast.literal_eval(v)
    except (ValueError, SyntaxError):
        return None


def to_bytes(v: int | float) -> bytes:
    if isinstance(v, bytes):
        return v
    return str(v).encode()
