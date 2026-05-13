from .utils.literal_eval import get_primitive_type
from pathlib import Path
import asyncio
import io
from enum import Enum

BASE_DIR = Path(__file__).resolve().parent


class Opcode(int, Enum):
    EOF = 0xFF
    SELECTDB = 0xFE
    EXPIRETIME = 0xFD
    EXPIRETIMEMS = 0xFC
    RESIZEDB = 0xFB
    AUX = 0xFA


class ValueType(int, Enum):
    STRING = 0
    LIST = 1
    SET = 2
    SORTED_SET = 3
    HASH = 4
    ZIP_MAP = 9
    ZIP_LIST = 10
    INT_SET = 11
    SORTED_SET_ZIP_LIST = 12
    HASH_ZIP_LIST = 13
    LIST_QUICK_LIST = 14


async def read_rdb(directory=BASE_DIR, filename="rdb.hex", mode="r"):
    if isinstance(directory, str):
        directory = Path(directory)
    file_path = directory / filename
    data = await asyncio.to_thread(lambda: open(file_path, mode).read())
    return data.strip()


async def hex_to_bin(hex_str):
    try:
        data = bytes.fromhex(hex_str)
        return data
    except ValueError:
        return hex_str


async def parse_rdb(directory=BASE_DIR, filename="rdb.hex"):

    # =========================================================
    # Debug Helpers
    # =========================================================
    def debug_stream(stream, n=32):
        pos = stream.tell()
        data = stream.read(n)
        print(f"[DEBUG] pos={pos}")
        print(data)
        print(data.hex(" "))
        stream.seek(pos)

    def peek(stream, n=1):
        pos = stream.tell()
        data = stream.read(n)
        stream.seek(pos)
        if not data:
            return None
        return data[0]

    # =========================================================
    # Primitive Readers
    # =========================================================
    def read_u8(stream):
        return stream.read(1)[0]

    def read_u32_be(stream):
        return int.from_bytes(
            stream.read(4),
            byteorder="big",
        )

    def read_i8(stream):
        return int.from_bytes(
            stream.read(1),
            byteorder="little",
            signed=True,
        )

    def read_i16(stream):
        return int.from_bytes(
            stream.read(2),
            byteorder="little",
            signed=True,
        )

    def read_i32(stream):
        return int.from_bytes(
            stream.read(4),
            byteorder="little",
            signed=True,
        )

    def read_u32(stream):
        return int.from_bytes(
            stream.read(4),
            byteorder="little",
            signed=False,
        )

    def read_u64(stream):
        return int.from_bytes(
            stream.read(8),
            byteorder="little",
            signed=False,
        )

    # =========================================================
    # Redis Descriptor Parsing
    # =========================================================
    def read_length(stream):
        """
        Handles:
            00xxxxxx
            01xxxxxx
            10xxxxxx
        Returns:
            integer length
        """
        first = read_u8(stream)
        enc_type = first >> 6
        lower_6 = first & 0b00111111
        # 00xxxxxx
        if enc_type == 0b00:
            return lower_6
        # 01xxxxxx [next byte]
        elif enc_type == 0b01:
            second = read_u8(stream)
            return (lower_6 << 8) | second
        # 10xxxxxx [next 4 bytes]
        elif enc_type == 0b10:
            return read_u32_be(stream)
        # 11xxxxxx
        else:
            raise ValueError("special encoding encountered")

    def read_special_encoding(stream, first):
        """
        Handles:
            11xxxxxx
        """
        subtype = first & 0b00111111
        # int8
        if subtype == 0:
            return read_i8(stream)
        # int16
        elif subtype == 1:
            return read_i16(stream)
        # int32
        elif subtype == 2:
            return read_i32(stream)
        # compressed string
        elif subtype == 3:
            raise NotImplementedError("compressed strings")
        else:
            raise ValueError("unknown special encoding")

    # =========================================================
    # Value Type
    # =========================================================
    def read_value_type(stream):
        # Value Type
        # A one byte flag indicates encoding used to save the Value.

        # 0 = String Encoding
        # 1 = List Encoding
        # 2 = Set Encoding
        # 3 = Sorted Set Encoding
        # 4 = Hash Encoding
        # 9 = Zipmap Encoding
        # 10 = Ziplist Encoding
        # 11 = Intset Encoding
        # 12 = Sorted Set in Ziplist Encoding
        # 13 = Hashmap in Ziplist Encoding (Introduced in RDB version 4)
        # 14 = List in Quicklist encoding (Introduced in RDB version 7)
        return ValueType(read_u8(stream))

    # =========================================================
    # Higher-Level Readers
    # =========================================================
    def read_string(stream):
        first = peek(stream)
        enc_type = first >> 6
        # special encoding
        if enc_type == 0b11:
            first = read_u8(stream)
            return read_special_encoding(
                stream,
                first,
            )
        # normal string
        else:
            length = read_length(stream)
            return stream.read(length)

    # =========================================================
    # Section Parsers
    # =========================================================
    def parse_metadata(stream):
        kv = {}
        while True:
            nxt = peek(stream)
            if nxt in Opcode:
                break
            key = read_string(stream)
            value = read_string(stream)
            print("[META][KEY]", key)
            print("[META][VAL]", value)
            kv[key] = value
            debug_stream(stream)
            print("--" * 30)
        return kv

    def parse_no_expire_time(stream, value_type):
        kv = {}
        while True:
            nxt = peek(stream)
            if nxt in Opcode:
                break
            match value_type:
                case ValueType.STRING:
                    key = read_string(stream)
                    value = read_string(stream)
                case _:
                    raise NotImplementedError(value_type)
            print("[NO EXPIRE][KEY]", key)
            print("[NO EXPIRE][VAL]", value)
            kv[key] = {
                "_kind": get_primitive_type(value),
                "value": value,
                "ttl": -1,
                "_ex": "EX",
            }
            debug_stream(stream)
            print("--" * 30)
        return kv

    def parse_expiretime(stream):
        kv = {}
        while True:
            nxt = peek(stream)
            if nxt in Opcode:
                break
            ttl = read_u32(stream)
            value_type = read_value_type(stream)
            match value_type:
                case ValueType.STRING:
                    key = read_string(stream)
                    value = read_string(stream)
                case _:
                    raise NotImplementedError(value_type)
            print("[EXPIRE][KEY]", key)
            print("[EXPIRE][VAL]", value)
            kv[key] = {
                "_kind": get_primitive_type(value),
                "value": value,
                "ttl": ttl,
                "_ex": "EX",
            }
            debug_stream(stream)
            print("--" * 30)
        return kv

    def parse_expiretime_ms(stream):
        kv = {}
        while True:
            nxt = peek(stream)
            if nxt in Opcode:
                break
            ttl = read_u64(stream)
            value_type = read_value_type(stream)
            match value_type:
                case ValueType.STRING:
                    key = read_string(stream)
                    value = read_string(stream)
                case _:
                    raise NotImplementedError(value_type)
            print("[MS EXPIRE][KEY]", key)
            print("[MS EXPIRE][VAL]", value)
            kv[key] = {
                "_kind": get_primitive_type(value),
                "value": value,
                "ttl": ttl / 1000.0,
                "_ex": "PX",
            }
            debug_stream(stream)
            print("--" * 30)
        return kv

    # =========================================================
    # Main Parser
    # =========================================================
    data = await hex_to_bin(
        await read_rdb(
            directory,
            filename,
            "rb",
        )
    )
    stream = io.BytesIO(data)
    # ---------------------------------------------------------
    # Header
    # ---------------------------------------------------------
    header = stream.read(9)
    print("[HEADER]", header)
    metadata = {}
    dbs = {}
    current_db = 0
    dbs[current_db] = {}
    # ---------------------------------------------------------
    # Main Opcode Loop
    # ---------------------------------------------------------
    while True:
        opcode_or_type = stream.read(1)
        if not opcode_or_type:
            break
        opcode_or_type = opcode_or_type[0]
        # -----------------------------------------------------
        # AUX
        # -----------------------------------------------------
        if opcode_or_type == Opcode.AUX:
            print("[OPCODE] AUX")
            metadata.update(parse_metadata(stream))
        # -----------------------------------------------------
        # SELECTDB
        # -----------------------------------------------------
        elif opcode_or_type == Opcode.SELECTDB:
            print("[OPCODE] SELECTDB")
            db_idx = read_length(stream)
            print("[DB IDX]", db_idx)
            current_db = db_idx
            if current_db not in dbs:
                dbs[current_db] = {}
        # -----------------------------------------------------
        # RESIZEDB
        # -----------------------------------------------------
        elif opcode_or_type == Opcode.RESIZEDB:
            print("[OPCODE] RESIZEDB")
            ht_size = read_length(stream)
            exp_ht_size = read_length(stream)
            print("[HT SIZE]", ht_size)
            print("[EXP HT SIZE]", exp_ht_size)
        # -----------------------------------------------------
        # EXPIRETIME
        # -----------------------------------------------------
        elif opcode_or_type == Opcode.EXPIRETIME:
            # FD $unsigned-int            # "expiry time in seconds", followed by 4 byte unsigned int
            # $value-type                 # 1 byte flag indicating the type of value
            # $string-encoded-key         # The key, encoded as a redis string
            # $encoded-value              # The value, encoding depends on $value-type
            print("[OPCODE] EXPIRETIME")
            dbs[current_db].update(parse_expiretime(stream))
        elif opcode_or_type == Opcode.EXPIRETIMEMS:
            # FC $unsigned long           # "expiry time in ms", followed by 8 byte unsigned long
            # $value-type                 # 1 byte flag indicating the type of value
            # $string-encoded-key         # The key, encoded as a redis string
            # $encoded-value              # The value, encoding depends on $value-type
            print("[OPCODE] EXPIRETIMEMS")
            dbs[current_db].update(parse_expiretime_ms(stream))
        # -----------------------------------------------------
        # EOF
        # -----------------------------------------------------
        elif opcode_or_type == Opcode.EOF:
            print("[OPCODE] EOF")
            break
        else:
            # $value-type                 # key-value pair without expiry
            # $string-encoded-key
            # $encoded-value
            print("[OPCODE] NO EXPIRE")
            dbs[current_db].update(
                parse_no_expire_time(stream, ValueType(opcode_or_type))
            )
    print()
    print("[FINAL METADATA]")
    print(metadata)
    print("[DATA]")
    print(dbs)
    return metadata, dbs
