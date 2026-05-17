import io

from typing import Union, Any, Optional
from collections import namedtuple

Error = namedtuple("Error", ("message",))


class RespParser:
    CR = b"\r\n"

    def __init__(self):
        self.bstr: Optional[Union[io.BytesIO | str | bytes]] = None
        self.bsize = 0

    def feed(self, bstr: Union[io.BytesIO | str | bytes]):
        if isinstance(bstr, str):
            bstr = str.encode()
        if isinstance(bstr, bytes):
            bstr = io.BytesIO(bstr)
        if not isinstance(bstr, io.BytesIO):
            raise NotImplementedError

        self.bsize = bstr.getbuffer().nbytes
        self.bstr = bstr

    def parse(self) -> Any:
        first_byte = self.bstr.read(1)
        handler = self.handler(first_byte)
        return handler(self.bstr)

    def parse_all(self):
        messages = []
        while True:
            try:
                messages.append(self.parse())
            except EOFError:
                break
        return messages

    def handler(self, first_byte: bytes):
        map_ = {
            b"": self.eof,
            b"+": self.handle_simple_strings,
            b"-": self.handle_simple_errors,
            b":": self.handle_integers,
            b"_": self.handle_nulls,
            b"#": self.handle_bools,
            b",": self.handle_doubles,
            b"(": self.handle_big_nums,
            b"*": self.handle_arrays,
            b"%": self.handle_dicts,
            b"$": self.bulk_strings,
            # b'$-1\r\n': self.null_bulk_strings,
            # ... and more
        }
        if first_byte not in map_:
            raise NotImplementedError
        return map_[first_byte]

    def eof(self, payload: io.BytesIO):
        raise EOFError

    def handle_simple_strings(self, payload: io.BytesIO):
        return payload.readline().rstrip(self.CR)

    def handle_simple_errors(self, payload: io.BytesIO):
        return Error(payload.readline().rstrip(self.CR))

    def handle_integers(self, payload: io.BytesIO):
        return int(payload.readline().rstrip(self.CR))

    def handle_nulls(self, payload: io.BytesIO):
        payload.readline().rstrip(self.CR)
        return None

    def handle_bools(self, payload: io.BytesIO):
        return payload.readline().rstrip(self.CR)

    def handle_doubles(self, payload: io.BytesIO):
        return float(payload.readline().rstrip(self.CR))

    def handle_big_nums(self, payload: io.BytesIO):
        return int(payload.readline().rstrip(self.CR))

    def handle_arrays(self, payload: io.BytesIO):
        size = int(payload.readline().rstrip(self.CR))
        return [self.handler(payload.read(1))(payload) for _ in range(size)]

    def handle_dicts(self, payload: io.BytesIO):
        size = int(payload.readline().rstrip(self.CR))
        elements = [self.handler(payload.read(1))(payload) for _ in range(size * 2)]
        return dict(zip(elements[::2], elements[1::2]))

    def bulk_strings(self, payload: io.BytesIO):
        size = int(payload.readline().rstrip(self.CR))
        if size == -1:
            return None
        # Read RDB vs READ string
        initial_pos = payload.tell()
        payload.read(size)
        read_2 = payload.read(2)
        if read_2 == self.CR:
            payload.seek(initial_pos)
            return payload.read(size + 2).rstrip(self.CR)
        else:
            payload.seek(initial_pos)
            return payload.read(size).rstrip(self.CR)


class RespEncoder:
    def __init__(self):
        self.buffer = io.BytesIO()
        self.buffer.seek(0)

    def encode(self, payload, *, hint=None, multi_hints=False):
        self._encode(payload, hint, multi_hints)
        return self.buffer.getvalue()

    def _encode(self, data, hint=None, multi_hints=False):
        if isinstance(data, str):
            data = data.encode("utf-8")

        if isinstance(data, bytes):
            if hint == "simple":
                _s = f"+{data.decode()}\r\n"
            else:
                _s = f"${len(data)}\r\n{data.decode()}\r\n"
            self.buffer.write(_s.encode())
        elif isinstance(data, float):
            print(data, hint)
            if hint == "bulk":
                _s = self._encode(str(data))
            else:
                _s = ",%s\r\n" % data
            self.buffer.write(_s.encode())
        elif isinstance(data, int):
            _s = ":%s\r\n" % data
            self.buffer.write(_s.encode())
        elif isinstance(data, Error):
            _s = "-%s\r\n" % data.message
            self.buffer.write(_s.encode())
        elif isinstance(data, (list, tuple)):
            if hint == "nil":
                _s = "*-1\r\n"
                self.buffer.write(_s.encode())
            else:
                _s = "*%s\r\n" % len(data)
                self.buffer.write(_s.encode())
                if multi_hints:
                    for item, hint in data:
                        self._encode(item, hint)
                else:
                    for item in data:
                        self._encode(item)
        elif isinstance(data, dict):
            _s = "%%%s\r\n" % len(data)
            self.buffer.write(_s.encode())
            for key in data:
                self._encode(key)
                self._encode(data[key])
        elif data is None:
            self.buffer.write(b"$-1\r\n")
        else:
            print(data)
            raise NotImplementedError
