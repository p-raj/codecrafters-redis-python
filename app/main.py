import asyncio

async def client_connected(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter
) -> None:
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

    writer.close()
    await writer.wait_closed()


def _message_handler(msg: bytes) -> bytes | None:
    if b"PING" in msg:
        return b"+PONG\r\n"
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
