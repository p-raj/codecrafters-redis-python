import io

import typing
from typing import Union, Any, Optional
from collections import namedtuple

Error = namedtuple('Error', ('message',))

class RespParser:
    CR = b'\r\n'
    def __init__(self):
        self.bstr: Optional[Union[io.BytesIO | str | bytes]] = None

    def feed(self, bstr: Union[io.BytesIO | str | bytes]):
        if isinstance(bstr, str):
            bstr = str.encode()
        if isinstance(bstr, bytes):
            bstr = io.BytesIO(bstr)
        if not isinstance(bstr, io.BytesIO):
            raise NotImplemented
        self.bstr = bstr

    def parse(self) -> Any:
        first_byte = self.bstr.read(1)
        handler = self.handler(first_byte)
        return handler(self.bstr)

    def handler(self, first_byte: bytes):
        map_ = {
            b'+': self.handle_simple_strings,
            b'-': self.handle_simple_errors,
            b':': self.handle_integers,
            b'_': self.handle_nulls,
            b'#': self.handle_bools,
            b',': self.handle_doubles,
            b'(': self.handle_big_nums,
            b'*': self.handle_arrays,
            b'%': self.handle_dicts,
            b'$': self.bulk_strings,
            # b'$-1\r\n': self.null_bulk_strings,
            # ... and more
        }
        if first_byte not in map_:
            raise NotImplemented
        return map_[first_byte]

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
        return payload.readline().rstrip(self.CR)

    def handle_arrays(self, payload: io.BytesIO):
        size = int(payload.readline().rstrip(self.CR))
        return [
            self.handler(payload.read(1))(payload)
            for _ in range(size)
        ]

    def handle_dicts(self, payload: io.BytesIO):
        size = int(payload.readline().rstrip(self.CR))
        elements = [self.handler(payload.read(1))(payload) for _ in range(size * 2)]
        return dict(zip(elements[::2], elements[1::2]))

    def bulk_strings(self, payload: io.BytesIO):
        size = int(payload.readline().rstrip(self.CR))
        if size == -1:
            return None
        return payload.read(size+2).rstrip(self.CR)

class RespEncoder:
    def __init__(self):
        self.data = None
        self.buffer = io.BytesIO()
        self.buffer.seek(0)

    def encode(self, payload):
        self.data = payload
        self._encode(self.data)
        return self.buffer.getvalue()

    def _encode(self, data):
        if isinstance(data, str):
            data = data.encode('utf-8')

        if isinstance(data, bytes):
            _s = f'${len(data)}\r\n{data.decode()}\r\n'
            self.buffer.write(_s.encode())
        elif isinstance(data, int):
            _s = ':%s\r\n' % data
            self.buffer.write(_s.encode())
        elif isinstance(data, Error):
            _s = '-%s\r\n' % error.message
            self.buffer.write(_s.encode())
        elif isinstance(data, (list, tuple)):
            _s = '*%s\r\n' % len(data)
            self.buffer.write(_s.encode())
            for item in data:
                self._encode(item)
        elif isinstance(data, dict):
            _s = '%%%s\r\n' % len(data)
            self.buffer.write(_s.encode())
            for key in data:
                self._encode(key)
                self._encode(data[key])
        elif data is None:
            self.buffer.write(b'$-1\r\n')
        else:
            raise CommandError('unrecognized type: %s' % type(data))

if __name__ == "__main__":
    # test = b"+OK\r\n"
    # test = b"+-Error message\r\n"
    # test = b":0\r\n"
    # test = b"$0\r\n\r\n"
    # test = b"$-1\r\n"
    # test = b"$5\r\nhello\r\n"
    # test = b"*3\r\n:1\r\n:2\r\n:3\r\n"
    test = b"*5\r\n:1\r\n:2\r\n:3\r\n:4\r\n$5\r\nhello\r\n"
    # test = b'*2\r\n$4\r\nECHO\r\n$10\r\nstrawberry\r\n'
    # test = b"*2\r\n*3\r\n:1\r\n:2\r\n:3\r\n*2\r\n+Hello\r\n-World\r\n"
    # test = b"%2\r\n+first\r\n:1\r\n+second\r\n:2\r\n"
    # test = b"*2\r\n*1\r\n+OK\r\n+DONE\r\n"
    # test = b"*2\r\n$4\r\nECHO\r\n"
    # test = b"$5\r\nhello\r\n"
    parser = RespParser()
    parser.feed(test)
    msg = parser.parse()
    print(msg)
    # msgs => [['ECHO', b'hello']]

    encoder = RespEncoder()
    resp = encoder.encode(msg)
    print(resp, resp == test)

    # resp => b"$5\r\nhello\r\n"