from .commands import Command, CommandKind, MAP_CALL_FN, parse_command


async def get_slave_bootstrap_req_res(serving_port: int):
    return [
        {
            "req": [b"PING"],
            "res": b"PONG",
        },
        {
            "req": [b"REPLCONF", b"listening-port", f"{serving_port}"],
            "res": b"OK",
        },
        {
            "req": [b"REPLCONF", b"capa", b"psync2"],
            "res": b"OK",
        },
        {"req": [b"PSYNC", b"?", b"-1"], "res": lambda x: b"FULLRESYNC" in x},
    ]


async def is_bootstrap_sequence(msg):
    msg_seq = [x["req"] for x in await get_slave_bootstrap_req_res(0)]
    msg_seq = list(filter(lambda x: len(x) > 1, msg_seq))
    if (
        (isinstance(msg, list) and len(msg) > 1)
        and (isinstance(msg, list), len(msg) > 1)
        and (msg[0].upper() in map(lambda x: x[0].upper(), msg_seq))
        and (msg[1] and msg[1].upper() in map(lambda x: x[1].upper(), msg_seq))
    ):
        return True
    return False


async def is_broadcast_message(msg):
    command = parse_command(msg[0]) if isinstance(msg, list) and msg else None
    if (
        isinstance(msg, list)
        and command in MAP_CALL_FN
        and MAP_CALL_FN[command]["_kind"] in {CommandKind.WRITE, CommandKind.INTERNAL}
        and not await is_bootstrap_sequence(msg)
        and len(msg) > 1
        and msg[1] not in [b"ACK"]
    ):
        return True
    return False


SLAVE_RESPONDS_TO = {Command.REPLCONF, Command.GET, Command.INFO}
