import typing


class Node:
    def __init__(self, key: str, val: typing.dict, *args, **kwargs):
        self.key = key
        self.val = val
        self.prv = None
        self.nxt = None

    def __repr__(self):
        return f"Node({self.key=}, {self.val=})"


class LL:
    def __init__(self):
        self.head = None
        self.tail = None

    def __repr__(self):
        curr = self.head
        parts = []
        while curr:
            parts.append(repr(curr))
            curr = curr.nxt
        return " <-> ".join(parts) if parts else "Empty"

    def insert(self, key: str, val: dict):
        new = Node(key, val)

        # Case 0: empty list
        if not self.head:
            self.head = self.tail = new
            return

        curr = self.head

        # Find insertion point
        while curr and curr.key < key:
            curr = curr.nxt

        # Case 1: insert at head
        if curr is self.head:
            new.nxt = self.head
            self.head.prv = new
            self.head = new
            return

        # Case 2: insert at tail
        if curr is None:
            self.tail.nxt = new
            new.prv = self.tail
            self.tail = new
            return

        # Case 3: insert in middle
        prev = curr.prv
        prev.nxt = new
        new.prv = prev
        new.nxt = curr
        curr.prv = new


def test_ll():
    ll = LL()
    ll.insert(2, {2: 2})
    print(ll)
    ll.insert(1, {1: 1})
    print(ll)
    ll.insert(4, {4: 4})
    print(ll)
    ll.insert(0, {0: 0})
    print(ll)
    ll.insert(3, {3: 3})
    print(ll)


def _time_ms(now: float) -> int:
    return int(now * 1000)


def _not_zero(stream_key: bytes):
    prefix, suffix = stream_key.split(b"-")
    if prefix == b"0" and suffix == b"0":
        raise TypeError("ERR The ID specified in XADD must be greater than 0-0")
    return stream_key


def _get_last_key(value: list) -> tuple(int, int):
    last_key = value[-1][0]
    last_key_pre, last_key_suf = last_key.split(b"-")
    return int(last_key_pre.decode()), int(last_key_suf.decode())


def _is_valid(value: list, stream_key: bytes, now: float) -> bool:
    prefix, suffix = stream_key.split(b"-")
    prefix = int(prefix.decode())
    suffix = int(suffix.decode())
    if value:
        last_key_pre, last_key_suf = _get_last_key(value)
        if (last_key_pre == prefix and suffix > last_key_suf) or (
            prefix > last_key_pre
        ):
            return True
        return False
    return True


def _generate_full_sequence(value: list, now: float) -> bytes:
    if value:
        last_key_pre, last_key_suf = _get_last_key(value)
        return f"{last_key_pre.decode()}-{last_key_suf}".encode()
    else:
        return f"{_time_ms(now)}-{0}".encode()


def _generate_half_sequence(value: list, stream_key: bytes):
    prefix, suffix = stream_key.split(b"-")
    prefix = int(prefix.decode())
    suffix = 0
    if prefix == 0:
        suffix = 1
    if value:
        last_key_pre, last_key_suf = _get_last_key(value)
        if last_key_pre > prefix:
            raise TypeError(
                "ERR The ID specified in XADD is equal or smaller than the target stream top item"
            )
        elif last_key_pre == prefix:
            suffix = last_key_suf + 1

    return f"{prefix}-{suffix}".encode()


def _handle_stream_key(value: list, stream_key: bytes, now: float) -> bytes:
    if stream_key == b"*":
        stream_key = _generate_full_sequence(value, now)
    else:
        parts = stream_key.split(b"-")
        if parts[1] == b"*":
            stream_key = _generate_half_sequence(value, stream_key)
        else:
            stream_key = _not_zero(stream_key)
            if not _is_valid(value, stream_key, now):
                raise TypeError(
                    "ERR The ID specified in XADD is equal or smaller than the target stream top item"
                )
    return stream_key


async def xadd(msg: bytes, kv: dict, now: float) -> bytes:
    # XADD stream_key 1526919030474-0 temperature 36 humidity 95
    # "1526919030474-0"
    key = msg[1]
    if key not in kv:
        kv[key] = {"_kind": "stream", "value": list()}
    try:
        stream_key = _handle_stream_key(kv[key]["value"], msg[2], now)
    except Exception as e:
        raise e
    i = 3
    set_kv = {}
    while i < len(msg):
        set_kv[msg[i]] = msg[i + 1]
        i += 2
    kv[key]["value"].append((stream_key, set_kv, now))
    return {key: kv[key]}, stream_key
