import time
import typing

class Node:
    def __init__(self, key: str, val: typing.dict):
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
    ll.insert(2, {2:2})
    print(ll)
    ll.insert(1, {1:1})
    print(ll)
    ll.insert(4, {4:4})
    print(ll)
    ll.insert(0, {0:0})
    print(ll)
    ll.insert(3, {3:3})
    print(ll)

def _time_ms(now: float) -> int:
    return int(now * 1000)

def _is_valid_stream_key(value: list, stream_key: bytes) -> bool:
    stream_time, stream_seq = stream_key.split(b'-')
    stream_time = int(stream_time.decode())
    stream_seq = int(stream_seq.decode())
    if stream_time == 0 and stream_seq == 0:
        raise Exception("ERR The ID specified in XADD must be greater than 0-0")
    if not value:
        return True
    else:
        last_key = value[-1]
        time_, seq_ = last_key[0].split(b'-')
        time_ = int(time_.decode())
        seq_ = int(seq_.decode())
        print(f"{(stream_time > time_)=} or {(stream_time == time_ and stream_seq > seq_)=}")
        return (stream_time > time_) or (stream_time == time_ and stream_seq > seq_)

def _generate_stream_key(value: list, now:float) -> str:
    last_key: tuple(bytes, dict) | None = None
    now_ = _time_ms(now)
    if value:
        last_key = value[-1]
    if last_key:
        time_, idx = last_key[0].split(b'-')
        time_ = int(time.decode())
        idx_ = int(idx.decode())
        if time_ > now_:
            idx_ += 1
            return f'{time_}-{idx}'.encode()
    else:
        return f'{now_}-{0}'.encode()

def _generate_stream_sequence(value: list, now:float) -> str:
    last_key: tuple(bytes, dict) | None = None
    now_ = _time_ms(now)
    if not value:
        return _generate_stream_key(value, now)
    else:
        time_, idx = last_key[0].split(b'-')
        idx_ = int(idx.decode())
        idx_ += 1
        return f'{time_}-{idx}'.encode()


def _handle_stream_key(value: list, stream_key: bytes, now:float) -> str:
    if stream_key == b'*':
        return _generate_stream_key(value, now)
    else:
        parts = stream_key.split(b'-')
        if parts[1] == b'*':
            return _generate_stream_sequence(value, now)
        else:
            if not _is_valid_stream_key(value, stream_key):
                raise ValueError
            return stream_key

def xadd(msg: bytes, kv: dict, now: float) -> str:
    # XADD stream_key 1526919030474-0 temperature 36 humidity 95
    # "1526919030474-0"
    k = msg[1]
    if k not in kv:
        kv[k] = {
            "_kind": "stream",
            "value": list()
        }
    try:
        stream_key = _handle_stream_key(kv[k]["value"], msg[2], now)
    except ValueError:
        raise Exception("ERR The ID specified in XADD is equal or smaller than the target stream top item")
    except Exception as e:
        raise e
    i = 3
    set_kv = {}
    while i < len(msg):
        set_kv[msg[i]] = msg[i+1]
        i += 2
    kv[k]["value"].append((stream_key, set_kv))
    return stream_key