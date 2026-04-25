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

def _resp_protocol(msg: bytes) -> tuple[list[tuple], int]:
    msg_str = msg.decode()
    msg_list = msg_str.split("\r\n")
    request, _ = _parse_msg_list(msg_list)
    if request[0][0] == '*' and isinstance(request[0][1][0][1], str) and request[0][1][0][1].upper() == 'ECHO':
        # process array
        _prepare_echo(request)


def _prepare_echo(request) -> bytes:
    # ([('*', [('$', 'ECHO'), ('$', 'strawberry')])], 5)
    response = bytearray()
    print(request)
    echos = request[0][1][1:]
    for echo in echos:
        sym = echo[0]
        w = echo[1]
        wlen = len(w)
        response.append(f"{sym}{wlen}\r\n{w}\r\n".encode())
    return response

if __name__ == "__main__":
    # test = b"+OK\r\n"
    # test = b"+-Error message\r\n"
    # test = b":0\r\n"
    # test = b"$0\r\n\r\n"
    # test = b"$-1\r\n"
    # test = b"$5\r\nhello\r\n"
    # test = b"*3\r\n:1\r\n:2\r\n:3\r\n"
    # test = b"*5\r\n:1\r\n:2\r\n:3\r\n:4\r\n$5\r\nhello\r\n"
    test = b'*2\r\n$4\r\nECHO\r\n$10\r\nstrawberry\r\n'
    # test = b"*2\r\n*3\r\n:1\r\n:2\r\n:3\r\n*2\r\n+Hello\r\n-World\r\n"
    print(_resp_protocol(test))