import socket  # noqa: F401


def main():
    # You can use print statements as follows for debugging, they'll be visible when running tests.
    print("Logs from your program will appear here!")

    # Uncomment the code below to pass the first stage
    #
    server_socket = socket.create_server(("localhost", 6379), reuse_port=True)
    while True:
        conn, addr = server_socket.accept() # wait for client
        with conn:
            while True:
                data = conn.recv(1024)
                if not data:
                    break
                resp = _message_handler(data)
                print(f"{data} | {resp}")
                conn.sendall(resp)


def _message_handler(msg: bytes):
    if msg == b'*1\r\n$4\r\nPING\r\n':
        return _handle_pong()

def _handle_pong():
    return b"+PONG\r\n"

if __name__ == "__main__":
    main()
