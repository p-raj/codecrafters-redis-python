import asyncio

async def client_connected(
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
            response = _message_handler(data)

            if response is not None:
                writer.write(response)
                await writer.drain()
    finally:
        writer.close()
        await writer.wait_closed()

SIMPLE = ["+", "-", ":", "#", ",", "(", "_"]

def _parse_msg_list(msg_list: list[str], start: int=0, in_arr: bool = False, arr_len: int = 0) -> tuple[list[tuple], int]:
    items: list[tuple] = []
    idx = start
    if in_arr and idx < len(msg_list):
        print(f"{msg_list[idx: idx+arr_len]} | {arr_len=}")
    while (idx < len(msg_list)-1) and ((not in_arr) or (in_arr and arr_len > 0)):
        jump = 1
        ch = msg_list[idx]
        if not ch:
            break
        else:
            if ch[0] in SIMPLE:
                items.append((ch[0], ch[1:]))
            elif ch[0] == "$":
                if ch == "$-1":
                    jump = 1
                    items.append((ch[0], 'nil'))
                else:
                    len_ = int(ch[1:])
                    items.append((ch[0], msg_list[idx+1]))
                    jump = 2
            elif ch[0] == "*":
                arr = []
                arr_len = int(ch[1:])
                e, j = _parse_msg_list(msg_list, start=idx+jump)
                jump = j
                items.append(("*", e))
        arr_len -= 1
        idx += jump
    return (items, idx)

def _resp_protocol(msg: bytes) -> bytes:
    msg_str = msg.decode()
    msg_list = msg_str.split("\r\n")
    request, _ = _parse_msg_list(msg_list)
    if request[0][0] == '*' and isinstance(request[0][1][0][1], str) and request[0][1][0][1].upper() == 'ECHO':
        # process array
        return _prepare_echo(request)

def _prepare_echo(request) -> bytes:
    # ([('*', [('$', 'ECHO'), ('$', 'strawberry')])], 5)
    response = bytearray()
    print(request)
    echos = request[0][1][1:]
    for echo in echos:
        sym = echo[0]
        w = echo[1]
        wlen = len(w)
        response.extend(f"{sym}{wlen}\r\n{w}\r\n".encode())
    return bytes(response)


def _message_handler(msg: bytes) -> bytes | None:
    if b"PING" in msg:
        return b"+PONG\r\n"
    else:
        return _resp_protocol(msg)
    return None


async def main() -> None:
    server = await asyncio.start_server(
        client_connected,
        host="localhost",
        port=6379,
    )

    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
