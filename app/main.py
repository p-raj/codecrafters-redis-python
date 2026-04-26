import asyncio
import io

from typing import Union, Any, Optional
from collections import namedtuple
from functools import partial
import time

Error = namedtuple('Error', ('message',))


async def client_connected(
    kv: dict,
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter
) -> None:
    try:
        while True:
            data = await reader.read(1024)
            if not data:
                print("Client Disconnected")
                break
            print(f"{data=}")
            response = _message_handler(data, kv, time.time())

            if response is not None:
                writer.write(response)
                await writer.drain()
    finally:
        writer.close()
        await writer.wait_closed()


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
            raise NotImplementedError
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
            raise NotImplementedError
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
        return int(payload.readline().rstrip(self.CR))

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

    def encode(self, payload, hint=None):
        self.data = payload
        self._encode(self.data, hint)
        return self.buffer.getvalue()

    def _encode(self, data, hint=None):
        if isinstance(data, str):
            data = data.encode('utf-8')

        if isinstance(data, bytes):
            if hint == "simple":
                _s = f'+{data.decode()}\r\n'
            else:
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
            raise NotImplementedError


def _resp_protocol(payload: bytes, kv: dict, now: float):
    parser = RespParser()
    parser.feed(payload)
    msg = parser.parse()
    print(f"[PAYLOAD]: {msg=}. [AT]: {now}")
    print(kv)
    
    if isinstance(msg, list) and msg[0].upper() == b'ECHO':
        encoder = RespEncoder()
        response = bytearray()
        for m in msg[1:]:
            response.extend(encoder.encode(m.decode()))
        return bytes(response)

    if isinstance(msg, list) and msg[0].upper() == b'SET':
        # SET mykey value EX 10
        k = msg[1]
        v = msg[2]
        ex = None
        timeout = -1
        if len(msg) > 4:
            ex = msg[3]
        if len(msg) > 5:
            timeout = msg[4]
        if ex == b'PX':
            timeout = timeout / 1000
        ttl = now + timeout + 0.1 if ex else -1
        kv[k] = {
            'value': v,
            'ttl': ttl,
            '_ex': ex
        }
        encoder = RespEncoder()
        return encoder.encode('OK', hint="simple")

    if isinstance(msg, list) and msg[0].upper() == b'GET':
        k = msg[1]
        v = kv.get(k)
        encoder = RespEncoder()
        if not v:
            return encoder.encode(v)
        else:
            ttl = v.get('ttl')
            print(now, ttl, ttl >= now)
            if ttl == -1 or (ttl >= now):
                return encoder.encode(v['value'])
            else:
                return encoder.encode(None)

    if isinstance(msg, list) and msg[0].upper() in (b'RPUSH', b'LPUSH'):
        rev_ = msg[0].upper() == b'LPUSH'
        lname = msg[1]
        larr = kv.get(lname, [])
        if not larr:
            kv[lname] = larr
        count_vals = len(msg) - 2
        i = 2
        vals = []
        while count_vals:
            vals.append(msg[i])
            count_vals -= 1
            i += 1
        if rev_:
            vals.reverse()
            vals.extend(larr)
            kv[lname] = vals
        else:
            larr.extend(vals)
            kv[lname] = larr

        encoder = RespEncoder()
        return encoder.encode(len(kv[lname]))

    if isinstance(msg, list) and msg[0].upper() == b'LRANGE':
        lname = msg[1]
        start = int(msg[2].decode())
        end = int(msg[3].decode())
        larr = kv.get(lname)
        if not larr or start >= len(larr):
            return RespEncoder().encode([])
        else:
            if start < 0:
                s = len(larr) + start
                if s < 0:
                    s = 0
                start = s
            end = len(larr) if end >= len(larr) else end
            if end < 0:
                e = len(larr) + end
                if e < 0:
                    e = 0
                end = e
            return RespEncoder().encode(larr[start:end+1])

    if isinstance(msg, list) and msg[0].upper() == b'LLEN':
        lname = msg[1]
        larr = kv.get(lname, [])
        return RespEncoder().encode(len(larr))

def _message_handler(msg: bytes, kv: dict, now: float) -> bytes | None:
    if b"PING" in msg:
        return b"+PONG\r\n"
    else:
        return _resp_protocol(msg, kv, now)
    return None


async def main() -> None:
    kv = {}
    cc = partial(
        client_connected,
        kv
    )
    server = await asyncio.start_server(
        cc,
        host="localhost",
        port=6379,
    )

    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
