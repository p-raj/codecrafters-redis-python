from dataclasses import dataclass
from enum import Enum
from typing import Callable

from .cmd import (
    blpop,
    geoadd,
    geodist,
    geosearch,
    getk,
    incr,
    keys,
    lrange,
    pop,
    push,
    setk,
    xadd,
    xrange_,
    xread,
    zadd,
    zcard,
    zrank,
    zrange,
    zrem,
    zscore,
)


class Command(bytes, Enum):
    BLPOP = b"BLPOP"
    DISCARD = b"DISCARD"
    ECHO = b"ECHO"
    EXEC = b"EXEC"
    GET = b"GET"
    INCR = b"INCR"
    INFO = b"INFO"
    LLEN = b"LLEN"
    LPOP = b"LPOP"
    LPUSH = b"LPUSH"
    LRANGE = b"LRANGE"
    MULTI = b"MULTI"
    PING = b"PING"
    PSYNC = b"PSYNC"
    REPLCONF = b"REPLCONF"
    RPUSH = b"RPUSH"
    SET = b"SET"
    TYPE = b"TYPE"
    UNWATCH = b"UNWATCH"
    WAIT = b"WAIT"
    WATCH = b"WATCH"
    XADD = b"XADD"
    XRANGE = b"XRANGE"
    XREAD = b"XREAD"
    CONFIG = b"CONFIG"
    KEYS = b"KEYS"
    SUBSCRIBE = b"SUBSCRIBE"
    UNSUBSCRIBE = b"UNSUBSCRIBE"
    PSUBSCRIBE = b"PSUBSCRIBE"
    PUNSUBSCRIBE = b"PUNSUBSCRIBE"
    QUIT = b"QUIT"
    RESET = b"RESET"
    PUBLISH = b"PUBLISH"
    ZADD = b"ZADD"
    ZRANK = b"ZRANK"
    ZRANGE = b"ZRANGE"
    ZCARD = b"ZCARD"
    ZSCORE = b"ZSCORE"
    ZREM = b"ZREM"
    GEOADD = b"GEOADD"
    GEOPOS = b"GEOPOS"
    GEODIST = b"GEODIST"
    GEOSEARCH = b"GEOSEARCH"
    ACL = b"ACL"
    AUTH = b"AUTH"


class CommandKind(Enum):
    READ = "r"
    WRITE = "w"
    INTERNAL = "i"
    REPLICATION = "s"


def parse_command(value: bytes) -> Command | None:
    try:
        return Command(value.upper())
    except ValueError:
        return None


def _identity(value):
    return value


@dataclass(frozen=True)
class CommandSpec:
    kind: CommandKind
    fn: Callable
    get_key: Callable
    hint: str | None = None
    response_value: Callable = _identity
    catch_errors: bool = False


COMMANDS = {
    Command.SET: CommandSpec(CommandKind.WRITE, setk, lambda x: x[1], hint="simple"),
    Command.GET: CommandSpec(CommandKind.READ, getk, lambda x: x[1]),
    Command.RPUSH: CommandSpec(
        CommandKind.WRITE, push, lambda x: x[1], response_value=len
    ),
    Command.LPUSH: CommandSpec(
        CommandKind.WRITE, push, lambda x: x[1], response_value=len
    ),
    Command.LRANGE: CommandSpec(CommandKind.READ, lrange, lambda x: x[1]),
    Command.LPOP: CommandSpec(CommandKind.WRITE, pop, lambda x: x[1]),
    Command.XADD: CommandSpec(CommandKind.WRITE, xadd, lambda x: x[1]),
    Command.INCR: CommandSpec(
        CommandKind.WRITE, incr, lambda x: x[1], catch_errors=True
    ),
    Command.REPLCONF: CommandSpec(
        CommandKind.INTERNAL, lambda: ().throw(NotImplementedError), lambda x: x[1]
    ),
    Command.CONFIG: CommandSpec(
        CommandKind.READ, lambda: ().throw(NotImplementedError), lambda x: x[1]
    ),
    Command.KEYS: CommandSpec(CommandKind.READ, keys, lambda x: x[1]),
    Command.ZADD: CommandSpec(CommandKind.WRITE, zadd, lambda x: x[1], hint="simple"),
    Command.ZRANK: CommandSpec(CommandKind.READ, zrank, lambda x: x[1], hint="nil"),
    Command.ZRANGE: CommandSpec(CommandKind.READ, zrange, lambda x: x[1]),
    Command.ZCARD: CommandSpec(CommandKind.READ, zcard, lambda x: x[1]),
    Command.ZSCORE: CommandSpec(CommandKind.READ, zscore, lambda x: x[1]),
    Command.ZREM: CommandSpec(CommandKind.WRITE, zrem, lambda x: x[1]),
    Command.GEOADD: CommandSpec(CommandKind.WRITE, geoadd, lambda x: x[1]),
    Command.GEOPOS: CommandSpec(
        CommandKind.READ, lambda: ().throw(NotImplementedError), lambda x: x[1]
    ),
    Command.GEODIST: CommandSpec(CommandKind.READ, geodist, lambda x: x[1]),
    Command.GEOSEARCH: CommandSpec(CommandKind.READ, geosearch, lambda x: x[1]),
}

MAP_CALL_FN = {
    command: {
        "_kind": spec.kind,
        "fn": spec.fn,
        "get_key": spec.get_key,
    }
    for command, spec in COMMANDS.items()
}

MAP_CALL_RESPONSE = {
    command: {"hint": spec.hint}
    for command, spec in COMMANDS.items()
    if command is not Command.REPLCONF
}

REGISTERED_DISPATCH_COMMANDS = {
    Command.SET,
    Command.GET,
    Command.RPUSH,
    Command.LPUSH,
    Command.LRANGE,
    Command.LPOP,
    Command.INCR,
    Command.KEYS,
    Command.ZADD,
    Command.ZRANK,
    Command.ZRANGE,
    Command.ZCARD,
    Command.ZSCORE,
    Command.ZREM,
    Command.GEOADD,
    Command.GEODIST,
    Command.GEOSEARCH,
}

SLAVE_RESPONDS_TO = {Command.REPLCONF, Command.GET, Command.INFO}

SUBSCRIBE_MODE_COMMANDS = {
    Command.SUBSCRIBE,
    Command.UNSUBSCRIBE,
    Command.PSUBSCRIBE,
    Command.PUNSUBSCRIBE,
    Command.PING,
    Command.QUIT,
    Command.RESET,
}
