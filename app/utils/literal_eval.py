import ast
from typing import Literal


def get_primitive_type(v: bytes) -> Literal["number", "float", "string"]:
    _kind = "string"
    if isinstance(v, bytes):
        v = v.decode()
    if isinstance(v, int):
        _kind = "number"
    if isinstance(v, float):
        _kind = "number"
    try:
        v_ = ast.literal_eval(v)
        if isinstance(v_, int):
            _kind = "number"
        elif isinstance(v_, float):
            _kind = "float"
    except Exception as e:
        print(f"get_primitive_type | {e}")
    return _kind


def get_primitive_val(v: bytes | int | float) -> int | float:
    if isinstance(v, bytes):
        v = v.decode()
    v_ = v
    try:
        v_ = ast.literal_eval(v_)
    except Exception as e:
        print(f"get_primitive_val | {e}")
    return v_


def to_bytes(v: int | float) -> bytes:
    if isinstance(v, bytes):
        return v
    return str(v).encode()
