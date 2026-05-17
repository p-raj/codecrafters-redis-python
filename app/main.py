import sys
from pathlib import Path
from argparse import ArgumentParser
from copy import deepcopy
from dataclasses import dataclass
from enum import Enum
import asyncio
import inspect
from functools import partial
import time
import math
import uuid
import io
import types
from typing import Callable, Literal
from loguru import logger
from .resp import RespParser, RespEncoder, Error
from .cmd import (
    setk,
    getk,
    push,
    lrange,
    pop,
    blpop,
    xadd,
    xrange_,
    xread,
    incr,
    multi,
    keys,
    zadd,
    zrank,
    zrange,
    zcard,
    zscore,
    zrem,
    geoadd,
    geopos,
    geodist,
    geosearch,
)
from .rdb import read_rdb, hex_to_bin, parse_rdb

BASE_DIR = Path(__file__).resolve().parent


class Role(Enum):
    MASTER = "master"
    SLAVE = "slave"


class ConnectionType(Enum):
    CLIENT = "client"
    REPLICATION = "replication"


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
    PSUBSCRIBE = b"UNSUBSCRIBE"
    PUNSUBSCRIBE = b"UNSUBSCRIBE"
    QUIT = b"QUIT"
    RESET = b"RESET"
    PUBLISH = b"PUBLISH"
    # Sorted Sets
    ZADD = b"ZADD"
    ZRANK = b"ZRANK"
    ZRANGE = b"ZRANGE"
    ZCARD = b"ZCARD"
    ZSCORE = b"ZSCORE"
    ZREM = b"ZREM"
    # Geo
    GEOADD = b"GEOADD"
    GEOPOS = b"GEOPOS"
    GEODIST = b"GEODIST"
    GEOSEARCH = b"GEOSEARCH"
    # ACL
    ACL = b"ACL"
    # AUTH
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


@dataclass(frozen=True)
class SnapshotCallbacks:
    init: Callable
    load: Callable
    compare: Callable
    update: Callable
    flush: Callable
    discard: Callable


@dataclass(frozen=True)
class TransactionCallbacks:
    init: Callable
    load: Callable
    iter: Callable
    update: Callable
    discard: Callable


@dataclass(frozen=True)
class WatchCallbacks:
    load: Callable
    update: Callable
    discard: Callable


@dataclass(frozen=True)
class SlaveCallbacks:
    add: Callable
    list: Callable
    broadcast: Callable
    update_bytes: Callable


@dataclass(frozen=True)
class RdbCallbacks:
    send: Callable


@dataclass(frozen=True)
class BytesCallbacks:
    update_connection: Callable


@dataclass(frozen=True)
class ChannelCallbacks:
    subscribe: Callable
    unsubscribe: Callable
    list: Callable
    count: Callable
    publish: Callable


@dataclass(frozen=True)
class ServerChannelCallbacks:
    subscribe: Callable
    unsubscribe: Callable
    publish: Callable


@dataclass(frozen=True)
class AuthCallbacks:
    login: Callable
    needs_auth: Callable
    has_auth: Callable


@dataclass(frozen=True)
class HandlerCallbacks:
    snap: SnapshotCallbacks
    multi: TransactionCallbacks
    watch: WatchCallbacks
    slave: SlaveCallbacks
    rdb: RdbCallbacks
    bytes: BytesCallbacks
    channel: ChannelCallbacks
    auth: AuthCallbacks


@dataclass(frozen=True)
class ServerCallbacks:
    slave: SlaveCallbacks
    channel: ServerChannelCallbacks


@dataclass
class ReplicationInfo:
    host: str
    port: int


@dataclass
class MasterReplication:
    master_replid: str
    master_repl_offset: int = 0


@dataclass
class SlaveReplication:
    replica_of: str | None = None


@dataclass
class ReplicationMeta:
    id: str
    role: Role
    info: ReplicationInfo
    master: MasterReplication
    slave: SlaveReplication

    def current_role_items(self):
        if self.role is Role.MASTER:
            return {
                "master_replid": self.master.master_replid,
                "master_repl_offset": self.master.master_repl_offset,
            }.items()
        return {"replica_of": self.slave.replica_of}.items()


@dataclass
class ConfigMeta:
    db_directory: str
    db_filename: str
    appendonly: Literal["yes", "no"] = "no"
    appenddirname: str = "appendonlydir"
    appendfilename: str = "appendonly.aof"
    appendfsync: Literal["everysec", "always"] = "everysec"


@dataclass
class ServerMeta:
    config: ConfigMeta
    replication: ReplicationMeta
    acl: dict


@dataclass
class HandlerContext:
    kv: dict
    meta: ServerMeta
    blpop_wait: dict
    client_id: str
    now: float
    callbacks: HandlerCallbacks
    bytes_processed: int
    bl_xread_wait: dict

    @property
    def role(self):
        return self.meta.replication.role

    @property
    def is_master(self):
        return self.role is Role.MASTER

    @property
    def is_slave(self):
        return self.role is Role.SLAVE


class ClientSession:
    def __init__(
        self,
        kv: dict,
        meta: ServerMeta,
        server_callbacks: ServerCallbacks,
        connection_type: ConnectionType,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ):
        self.kv = kv
        self.meta = meta
        self.server_callbacks = server_callbacks
        self.slave_callbacks = self.server_callbacks.slave
        self.connection_type = connection_type
        self.reader = reader
        self.writer = writer
        self.multi_wait = None
        self.kv_watched = {}
        self.snapshot = {}
        self.client_id = uuid.uuid4().hex
        self.bytes_processed = 0
        self.channels = set()
        self.user = "default"

    async def load_snapshot(self) -> dict:
        return self.snapshot

    async def init_snapshot(self) -> dict:
        self.snapshot = self.kv.copy()
        return self.snapshot

    async def update_snapshot(self, res_kv) -> dict:
        self.snapshot.update(res_kv)
        return self.snapshot

    async def discard_snapshot(self) -> dict:
        self.snapshot = dict()
        return self.snapshot

    async def flush_snapshot(self):
        self.kv.update(self.snapshot)

    async def compare_snapshot(self, comp_key: bytes) -> bool:
        return (
            (comp_key in self.kv and comp_key in self.snapshot)
            and (self.kv[comp_key] == self.snapshot[comp_key])
            or (comp_key not in self.kv or comp_key not in self.snapshot)
        )

    async def init_multi_wait(self) -> list:
        self.multi_wait = list()
        return self.multi_wait

    async def load_multi_wait(self) -> list | None:
        return self.multi_wait

    async def iter_multi_wait(self) -> list | None:
        return iter(self.multi_wait)

    async def update_multi_wait(self, msg) -> list:
        self.multi_wait.append(msg)
        return self.multi_wait

    async def discard_multi_wait(self) -> None:
        self.multi_wait = None
        return self.multi_wait

    async def load_kv_watched(self) -> dict:
        return self.kv_watched

    async def update_kv_watched(self, key, val=None) -> dict:
        if val:
            self.kv_watched[key] = val
        else:
            self.kv_watched[key] = deepcopy(self.kv[key]) if key in self.kv else None
        return self.kv_watched

    async def discard_kv_watched(self) -> None:
        self.kv_watched = dict()

    async def send_rdb(self) -> None:
        contents = await read_rdb(
            self.meta.config.db_directory, self.meta.config.db_filename
        )
        binary = await hex_to_bin(contents)
        buffer = io.BytesIO()
        buffer.seek(0)
        buffer.write(f"${len(binary)}\r\n".encode())
        buffer.write(binary)
        return buffer.getvalue()

    async def add_slave(self):
        await self.slave_callbacks.add(self.client_id, self.reader, self.writer)

    async def list_slaves(self):
        return await self.slave_callbacks.list()

    async def broadcast_to_slaves(self, msg, bytes_processed=0):
        await self.slave_callbacks.broadcast(msg, bytes_processed)

    async def update_slave_bytes_proc(self, bytes_processed):
        await self.slave_callbacks.update_bytes(self.client_id, bytes_processed)

    async def update_connection_bytes_processed(self, val):
        self.bytes_processed = val

    # channels and subscription
    async def add_channel(self, channel):
        self.channels.add(channel)
        await self.server_callbacks.channel.subscribe(
            self.client_id, channel, self.reader, self.writer
        )

    async def rm_channel(self, channel):
        self.channels.remove(channel)
        await self.server_callbacks.channel.unsubscribe(self.client_id, channel)

    async def list_channel(self):
        return self.channels

    async def count_channel(self):
        return len(self.channels)

    async def publish_to_channel(self, channel, message):
        return await self.server_callbacks.channel.publish(channel, message)

    async def login(self, set_auth=False):
        if set_auth or not len(self.meta.acl[self.user]["passwords"]):
            self.meta.acl["loggedin"][self.client_id] = self.user

    async def needs_auth(self):
        return len(self.meta.acl[self.user]["passwords"])

    async def has_auth(self):
        return bool(self.meta.acl["loggedin"].get(self.client_id))

    def handler_callbacks(self) -> HandlerCallbacks:
        return HandlerCallbacks(
            snap=SnapshotCallbacks(
                init=self.init_snapshot,
                load=self.load_snapshot,
                compare=self.compare_snapshot,
                update=self.update_snapshot,
                flush=self.flush_snapshot,
                discard=self.discard_snapshot,
            ),
            multi=TransactionCallbacks(
                init=self.init_multi_wait,
                load=self.load_multi_wait,
                iter=self.iter_multi_wait,
                update=self.update_multi_wait,
                discard=self.discard_multi_wait,
            ),
            watch=WatchCallbacks(
                load=self.load_kv_watched,
                update=self.update_kv_watched,
                discard=self.discard_kv_watched,
            ),
            slave=SlaveCallbacks(
                add=self.add_slave,
                list=self.list_slaves,
                broadcast=self.broadcast_to_slaves,
                update_bytes=self.update_slave_bytes_proc,
            ),
            rdb=RdbCallbacks(send=self.send_rdb),
            bytes=BytesCallbacks(
                update_connection=self.update_connection_bytes_processed
            ),
            channel=ChannelCallbacks(
                subscribe=self.add_channel,
                unsubscribe=self.rm_channel,
                list=self.list_channel,
                count=self.count_channel,
                publish=self.publish_to_channel,
            ),
            auth=AuthCallbacks(
                login=self.login, needs_auth=self.needs_auth, has_auth=self.has_auth
            ),
        )


COMMANDS = {
    # BLPOP = b"BLPOP"
    # DISCARD = b"DISCARD"
    # ECHO = b"ECHO"
    # EXEC = b"EXEC"
    # LLEN = b"LLEN"
    # MULTI = b"MULTI"
    # PING = b"PING"
    # PSYNC = b"PSYNC"
    # TYPE = b"TYPE"
    # UNWATCH = b"UNWATCH"
    # WAIT = b"WAIT"
    # WATCH = b"WATCH"
    # XRANGE = b"XRANGE"
    # XREAD = b"XREAD"
    # Command.ECHO: () #inline # RO
    Command.SET: CommandSpec(CommandKind.WRITE, setk, lambda x: x[1], hint="simple"),
    Command.GET: CommandSpec(CommandKind.READ, getk, lambda x: x[1]),
    Command.RPUSH: CommandSpec(
        CommandKind.WRITE, push, lambda x: x[1], response_value=len
    ),
    Command.LPUSH: CommandSpec(
        CommandKind.WRITE, push, lambda x: x[1], response_value=len
    ),
    Command.LRANGE: CommandSpec(CommandKind.READ, lrange, lambda x: x[1]),  # RO
    # Command.LLEN: (), #inline # RO
    Command.LPOP: CommandSpec(CommandKind.WRITE, pop, lambda x: x[1]),
    # Command.TYPE: (), #inline # RO
    Command.XADD: CommandSpec(CommandKind.WRITE, xadd, lambda x: x[1]),
    # Command.XRANGE: xrange_, # RO
    # note there could be multiple keys in XREAD
    # Command.XREAD: () # blocking # RO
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

REPL_CONF_STAR_SIZE = 37

SUBSCRIBE_MODE_COMMANDS = {
    Command.SUBSCRIBE,
    Command.UNSUBSCRIBE,
    Command.PSUBSCRIBE,
    Command.PUNSUBSCRIBE,
    Command.PING,
    Command.QUIT,
    Command.RESET,
}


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


async def write_to_aof(meta, msg, data):
    command = parse_command(msg[0])
    try:
        spec = COMMANDS[command]
    except Exception as e:
        logger.info(e)
        return
    if spec.kind != CommandKind.WRITE:
        return
    if meta.config.appendonly == "no":
        return
    if meta.config.appendfsync == "always":
        file_path = (
            Path(meta.config.db_directory)
            / meta.config.appenddirname
            / Path(f"{meta.config.appendfilename}.1.incr.aof")
        )
        with open(file_path, "ab") as f:
            f.write(data)


async def read_from_aof(meta):
    pending_messages = []
    config = meta.config
    if config.appendonly == "yes":
        folder = Path(config.db_directory) / config.appenddirname
        manifest = folder / Path(f"{config.appendfilename}.manifest")

        filenames = []
        with open(manifest, "r") as f:
            for line in f:
                line = line.strip()
                filenames.append(line.split(" ")[1])

        for file_name in filenames:
            file_path = (
                Path(config.db_directory) / config.appenddirname / Path(f"{file_name}")
            )
            with open(file_path, "rb") as f:
                parser = RespParser()
                parser.feed(f.read())
                pending_messages.extend(parser.parse_all())
    return pending_messages


async def client_connected(
    kv: dict,
    meta: ServerMeta,
    blpop_wait: dict,
    server_callbacks: ServerCallbacks,
    pending_messages: list,
    connection_type: ConnectionType,
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
) -> None:
    logger.info("Starting connection_type='{}' Connection", connection_type.value)
    session = ClientSession(
        kv,
        meta,
        server_callbacks,
        connection_type,
        reader,
        writer,
    )
    role = meta.replication.role
    is_master = role is Role.MASTER
    is_slave = role is Role.SLAVE

    try:
        await session.handler_callbacks().auth.login()
        if not await session.handler_callbacks().auth.has_auth():
            writer.write(RespEncoder().encode(Error("NOAUTH Authentication required.")))
            await writer.drain()
        else:
            while True:
                if not pending_messages:
                    # client data
                    data = await reader.read(1024)
                    logger.debug("Raw request payload: {}", data)
                    if not data:
                        logger.info("Client disconnected")
                        break
                    parser = RespParser()
                    parser.feed(data)
                    session.bytes_processed += parser.bsize
                    pending_messages = parser.parse_all()

                while pending_messages:
                    now_ = time.time()
                    # risky - align msgs
                    msg = pending_messages.pop(0)
                    logger.debug("[REQ] [PARSED]: {}", msg)
                    logger.debug("[REQ] [..KV..]: {}", kv)

                    response = await _message_handler(
                        msg,
                        kv,
                        meta,
                        blpop_wait,
                        session.client_id,
                        now_,
                        session.handler_callbacks(),
                        session.bytes_processed,
                    )
                    logger.debug("[RES] [ENCODE]: {}", response)
                    if not response:
                        continue

                    msg_encoded = RespEncoder().encode(msg)
                    await write_to_aof(meta, msg, msg_encoded)

                    if is_slave and connection_type is ConnectionType.REPLICATION:
                        command = (
                            parse_command(msg[0]) if isinstance(msg, list) else None
                        )
                        if isinstance(msg, list) and command not in SLAVE_RESPONDS_TO:
                            # process silently
                            continue

                    if not isinstance(response, Error) and isinstance(response, tuple):
                        res, cbs = response[0], response[1]
                        if res:
                            writer.write(res)
                            await writer.drain()
                        for kind, cb in cbs:
                            res = await cb()
                            if kind == "external":
                                writer.write(res)
                                await writer.drain()
                    else:
                        if response:
                            writer.write(response)
                            await writer.drain()

                    if is_master and await is_broadcast_message(msg):
                        command = parse_command(msg[0])
                        if MAP_CALL_FN[command]["_kind"] is CommandKind.WRITE:
                            mp = RespParser()
                            mp.feed(msg_encoded)
                            meta.replication.master.master_repl_offset += mp.bsize
                        await session.broadcast_to_slaves(msg_encoded, 0)

                    if is_master:
                        logger.debug(
                            "meta.replication.master.master_repl_offset={}",
                            meta.replication.master.master_repl_offset,
                        )

    finally:
        session.multi_wait = None
        session.client_id = None
        writer.close()
        await writer.wait_closed()
        logger.info("Closing connection_type='{}' Connection", connection_type.value)


async def _run_command(spec: CommandSpec, msg, kv: dict, now: float):
    if inspect.iscoroutinefunction(spec.fn):
        return await spec.fn(msg, kv, now)
    return spec.fn(msg, kv, now)


async def _check_if_in_subscribe(callbacks: HandlerCallbacks):
    return bool(await callbacks.channel.count())


async def _check_if_in_txn(callbacks: HandlerCallbacks):
    return await callbacks.multi.load() is not None


async def _discard_txn(callbacks: HandlerCallbacks):
    await callbacks.multi.discard()
    await callbacks.snap.discard()
    await callbacks.watch.discard()


async def _flush_txn(callbacks: HandlerCallbacks):
    await callbacks.snap.flush()
    await callbacks.multi.discard()


def _is_transaction_command(command: bytes):
    return command in {Command.MULTI, Command.EXEC, Command.DISCARD}


async def _handle_transaction_command(command: bytes, msg, ctx: HandlerContext):
    callbacks = ctx.callbacks
    if command is Command.DISCARD:
        try:
            if not await _check_if_in_txn(callbacks):
                raise Exception("DISCARD without MULTI")
            return RespEncoder().encode("OK", hint="simple")
        except Exception:
            return RespEncoder().encode(Error("ERR DISCARD without MULTI"))
        finally:
            await _discard_txn(callbacks)

    if command is Command.EXEC:
        try:
            if not await _check_if_in_txn(callbacks):
                raise Exception("EXEC without MULTI")
            responses = []
            await callbacks.snap.init()
            snap_kv = await callbacks.snap.load()
            watch_kv = await callbacks.watch.load()
            for queued_msg in await callbacks.multi.iter():
                if not queued_msg:
                    continue
                queued_command = parse_command(queued_msg[0])
                spec = COMMANDS[queued_command]
                spec.get_key(queued_msg)
                hint = MAP_CALL_RESPONSE[queued_command]["hint"]
                try:
                    res_kv, res = await _run_command(spec, queued_msg, snap_kv, ctx.now)
                    if spec.kind is CommandKind.WRITE:
                        snap_kv = await callbacks.snap.update(res_kv)
                        key, val = list(res_kv.items())[0]
                        if watch_kv and key in watch_kv:
                            if not await callbacks.snap.compare(key):
                                raise ValueError
                        watch_kv = await callbacks.watch.update(key, val)
                    for k, v in watch_kv.items():
                        if k in snap_kv and snap_kv[k] != v:
                            raise ValueError
                    responses.append((res, hint))
                except TypeError as e:
                    responses.append((Error(e), None))
                except ValueError:
                    await _discard_txn(callbacks)
                    return RespEncoder().encode([], hint="nil")
            return RespEncoder().encode(responses, multi_hints=True)
        except Exception:
            await _discard_txn(callbacks)
            return RespEncoder().encode(Error("ERR EXEC without MULTI"))
        finally:
            await _flush_txn(callbacks)

    if command is Command.MULTI:
        await callbacks.multi.init()

    if (
        await _check_if_in_txn(callbacks)
        and command in COMMANDS
        or command is Command.MULTI
    ):
        try:
            queued_msg, resp = await multi(
                msg, ctx.kv, ctx.client_id, await callbacks.multi.load()
            )
            await callbacks.multi.update(queued_msg)
            return RespEncoder().encode(resp, hint="simple")
        except Exception as e:
            logger.exception("Failed to queue transaction command")
            return RespEncoder().encode(Error(e))


async def _handle_watch_command(command: bytes, msg, ctx: HandlerContext):
    if command is Command.WATCH:
        if await _check_if_in_txn(ctx.callbacks):
            return RespEncoder().encode(Error("ERR WATCH inside MULTI is not allowed"))
        for key in msg[1:]:
            await ctx.callbacks.watch.update(key)
        return RespEncoder().encode("OK", hint="simple")

    if command is Command.UNWATCH:
        await ctx.callbacks.watch.discard()
        return RespEncoder().encode("OK", hint="simple")


async def _handle_registered_command(command: bytes, msg, ctx: HandlerContext):
    spec = COMMANDS[command]
    try:
        _, result = await _run_command(spec, msg, ctx.kv, ctx.now)
    except Exception as e:
        if not spec.catch_errors:
            raise
        logger.exception("Registered command failed")
        return RespEncoder().encode(Error(e))
    return RespEncoder().encode(spec.response_value(result), hint=spec.hint)


async def _handle_basic_command(command: bytes, msg, ctx: HandlerContext):
    if command is Command.PING:
        return RespEncoder().encode("PONG", hint="simple")

    if command is Command.ECHO:
        response = bytearray()
        for m in msg[1:]:
            response.extend(RespEncoder().encode(m.decode()))
        return bytes(response)

    if command is Command.TYPE:
        key = msg[1]
        kind = ctx.kv.get(key, {"_kind": None}).get("_kind", None)
        if kind is None:
            kind = "none"
        return RespEncoder().encode(kind, hint="simple")


async def _handle_list_command(command: bytes, msg, ctx: HandlerContext):
    if command is Command.LLEN:
        lname = msg[1]
        larr = ctx.kv.get(lname, [])
        return RespEncoder().encode(len(larr))

    if command is Command.BLPOP:
        sleep_time = 0.01
        wait_time = 0.0

        async def _update_client_list(lname, client_id, timeout):
            if lname not in ctx.blpop_wait:
                ctx.blpop_wait[lname] = {}
            if client_id not in ctx.blpop_wait[lname]:
                ctx.blpop_wait[lname][client_id] = timeout

        while True:
            resp_kv, timeout = await blpop(msg, ctx.kv)
            lname = list(resp_kv.keys())[0]
            elem = list(resp_kv.values())[0]
            await _update_client_list(lname, ctx.client_id, timeout)
            for cid in ctx.blpop_wait[lname].keys():
                if cid != ctx.client_id:
                    continue
                if not ctx.blpop_wait[lname]:
                    return RespEncoder().encode([], hint="nil")

                if elem and wait_time <= ctx.blpop_wait[lname][cid]:
                    ctx.blpop_wait[lname].pop(cid, None)
                    return RespEncoder().encode([lname, elem])
                elif not elem and wait_time > ctx.blpop_wait[lname][cid]:
                    return RespEncoder().encode([], hint="nil")

            await asyncio.sleep(sleep_time)
            wait_time += sleep_time
            timeout -= 1


async def _handle_stream_command(command: bytes, msg, ctx: HandlerContext):
    if command is Command.XADD:
        try:
            _, key = await xadd(msg, ctx.kv, ctx.now)
            return RespEncoder().encode(key)
        except Exception as e:
            logger.exception("XADD command failed")
            return RespEncoder().encode(Error(message=str(e)))

    if command is Command.XRANGE:
        _, res = await xrange_(msg, ctx.kv)
        return RespEncoder().encode(res)

    if command is Command.XREAD:
        sleep_time = 0.001

        async def _update_client_list(sname, client_id, timeout):
            if sname not in ctx.bl_xread_wait:
                ctx.bl_xread_wait[sname] = {}
            if client_id not in ctx.bl_xread_wait[sname]:
                ctx.bl_xread_wait[sname][client_id] = timeout

        waited_for = 0.0
        timeout = math.inf
        is_blocking = False
        sname = None
        if msg[1].upper() == b"BLOCK":
            is_blocking = True
            sname = msg[4]
            if msg[2] != b"0":
                timeout = float(msg[2]) / 1000.0
            await _update_client_list(sname, ctx.client_id, timeout)
        if is_blocking:
            msg = [msg[0]] + msg[3:]
        while True:
            _, resp = await xread(msg, ctx.kv, ctx.now, is_blocking)
            if not is_blocking:
                return RespEncoder().encode(resp, hint=("nil" if not resp else ""))

            if ctx.client_id in ctx.bl_xread_wait[sname]:
                if (resp and waited_for <= ctx.bl_xread_wait[sname][ctx.client_id]) or (
                    not resp and waited_for > ctx.bl_xread_wait[sname][ctx.client_id]
                ):
                    ctx.bl_xread_wait[sname].pop(ctx.client_id, None)
                    return RespEncoder().encode(resp, hint=("nil" if not resp else ""))
                waited_for += sleep_time
                await asyncio.sleep(sleep_time)


async def _handle_replication_command(command: bytes, msg, ctx: HandlerContext):
    if command is Command.INFO:
        info = f"role:{ctx.role.value}"
        resp = [info]
        for k, v in ctx.meta.replication.current_role_items():
            resp.append(f"{k}:{v}")
        return RespEncoder().encode("\r\n".join(resp))

    if command is Command.REPLCONF:
        if msg[1].upper() == b"LISTENING-PORT":
            if ctx.is_slave:
                return
            return RespEncoder().encode("OK", hint="simple")
        elif msg[1].upper() == b"CAPA":
            if ctx.is_slave:
                return
            return RespEncoder().encode("OK", hint="simple")
        elif msg[1].upper() == b"ACK":
            try:
                proc = int(msg[2].decode())
            except ValueError:
                proc = 0
            return None, [("internal", partial(ctx.callbacks.slave.update_bytes, proc))]
        elif msg[1].upper() == b"GETACK":
            if ctx.is_master:
                return
            proc = (
                0
                if ctx.bytes_processed <= REPL_CONF_STAR_SIZE
                else ctx.bytes_processed - REPL_CONF_STAR_SIZE
            )
            await ctx.callbacks.bytes.update_connection(proc + REPL_CONF_STAR_SIZE)
            res = ["REPLCONF", "ACK", f"{proc}"]
            return RespEncoder().encode(res)
        else:
            raise NotImplementedError

    if command is Command.PSYNC:
        if ctx.is_slave:
            return
        replid = ctx.meta.replication.master.master_replid
        offset = str(ctx.meta.replication.master.master_repl_offset)
        res = ["FULLRESYNC", replid, offset]
        return RespEncoder().encode(" ".join(res), hint="simple"), [
            ("external", ctx.callbacks.rdb.send),
            ("internal", ctx.callbacks.slave.add),
        ]

    if command is Command.WAIT:
        if ctx.is_slave:
            return
        connected_slaves = await ctx.callbacks.slave.list()

        if not len(connected_slaves.keys()):
            return RespEncoder().encode(0)

        await ctx.callbacks.slave.broadcast(
            RespEncoder().encode(["REPLCONF", "GETACK", "*"])
        )

        numreplicas = int(msg[1].decode())
        timeout = float(msg[2].decode())

        sleep_time = 0.1
        start_ = 0
        responded = set()
        while len(responded) < numreplicas and start_ < timeout:
            connected_slaves = await ctx.callbacks.slave.list()
            for clid, (_, _, bp) in connected_slaves.items():
                if clid in responded:
                    continue
                if (
                    bp is not None
                    and bp >= ctx.meta.replication.master.master_repl_offset
                ):
                    responded.add(clid)
            await asyncio.sleep(sleep_time)
            start_ += 100
        logger.debug(
            "WAIT | responded={} bytes_processed={} master_repl_offset={}",
            len(responded),
            ctx.bytes_processed,
            ctx.meta.replication.master.master_repl_offset,
        )
        return RespEncoder().encode(len(responded))


async def _handle_config_command(command: bytes, msg, ctx: HandlerContext):
    # redis-cli CONFIG GET dir
    if command is Command.CONFIG:
        if msg[1].upper() == b"GET":
            if msg[2].upper() == b"DIR":
                if isinstance(ctx.meta.config.db_directory, Path):
                    resp = ["dir", f"/{ctx.meta.config.db_directory.name}"]
                else:
                    resp = ["dir", ctx.meta.config.db_directory]
                return RespEncoder().encode(resp)
            else:
                attr = msg[2].decode().lower()
                if hasattr(ctx.meta.config, attr):
                    resp = [attr, getattr(ctx.meta.config, attr)]
                    return RespEncoder().encode(resp)
        # if msg[1].upper() == b"GET" and msg[2].upper() == b"DIR":
        # , ctx.meta.config.db_filename


async def _handle_subscribe_command(command: bytes, msg, ctx: HandlerContext):
    if command is Command.SUBSCRIBE:
        channel = msg[1]
        await ctx.callbacks.channel.subscribe(channel)
        count = await ctx.callbacks.channel.count()
        resp = [Command.SUBSCRIBE.decode().lower(), channel.decode().lower(), count]
        return RespEncoder().encode(resp)
    if command is Command.UNSUBSCRIBE:
        channel = msg[1]
        await ctx.callbacks.channel.unsubscribe(channel)
        count = await ctx.callbacks.channel.count()
        resp = [Command.UNSUBSCRIBE.decode().lower(), channel.decode().lower(), count]
        return RespEncoder().encode(resp)


async def _handle_publish_command(command: bytes, msg, ctx: HandlerContext):
    if command is Command.PUBLISH:
        channel = msg[1]
        contents = msg[2]
        count = await ctx.callbacks.channel.publish(channel, contents)
        return RespEncoder().encode(count)


async def _handle_geo_command(command: bytes, msg, ctx: HandlerContext):
    # Command.GEOPOS,
    if command is Command.GEOPOS:
        responses = []
        _, res = await geopos(msg, ctx.kv, ctx.now)
        print(res)
        for r in res:
            if len(r) == 2:
                responses.append(([str(r[0]), str(r[1])], None))
            else:
                responses.append((r, "nil"))
    return RespEncoder().encode(responses, multi_hints=True)


async def _handle_acl_command(command: bytes, msg, ctx: HandlerContext):
    async def acl(msg: bytes, kv: dict, *args, **kwargs):
        if msg[1] == b"WHOAMI":
            return await whoami(msg, kv, *args, **kwargs)
        elif msg[1] == b"GETUSER":
            user = msg[2].decode() if len(msg) > 2 else "default"
            return await getuser(msg, kv, user, *args, **kwargs)
        elif msg[1] == b"SETUSER":
            user = msg[2].decode()
            pawd = msg[3].decode()[1:]
            return await setpass(msg, kv, user, pawd)
        return {}, RespEncoder().encode("default")

    async def whoami(msg: bytes, kv: dict, *args, **kwargs):
        return {}, RespEncoder().encode("default")

    async def getuser(msg: bytes, kv: dict, user: str, *args, **kwargs):
        resp = []
        passwds_ = ctx.meta.acl[user]["passwords"]
        for k, v in ctx.meta.acl[user].items():
            if passwds_ and k == "flags":
                if "nopass" in v:
                    v.pop(v.index("nopass"))
            resp.extend([k, v])
        print(resp)
        return {}, RespEncoder().encode(resp)

    async def setpass(msg: bytes, kv: dict, user: str, pawd: str):
        hex_dig = get_hash(pawd)
        passwords = ctx.meta.acl[user]["passwords"]
        passwords.append(hex_dig)
        ctx.meta.acl[user]["passwords"] = passwords
        return {}, RespEncoder().encode("OK", hint="simple")

    if command is Command.ACL:
        _, resp = await acl(msg, ctx.kv)
        return resp


async def _handle_auth_command(command: bytes, msg, ctx: HandlerContext):
    if command is Command.AUTH:
        user = msg[1].decode()
        pwds = msg[2].decode()
        hex_dig = get_hash(pwds)
        if hex_dig in ctx.meta.acl[user]["passwords"]:
            return RespEncoder().encode("OK", hint="simple")
        else:
            return RespEncoder().encode(
                Error("WRONGPASS invalid username-password pair or user is disabled.")
            )


def get_hash(data):
    import hashlib

    hash_object = hashlib.sha256(data.encode())
    hex_dig = hash_object.hexdigest()
    return hex_dig


async def _message_handler(
    msg,
    kv: dict,
    meta: ServerMeta,
    blpop_wait: dict,
    client_id: str,
    now: float,
    callbacks: HandlerCallbacks,
    bytes_processed: int,
):
    if not isinstance(msg, list):
        return

    command = parse_command(msg[0])
    if command is None:
        return
    ctx = HandlerContext(
        kv=kv,
        meta=meta,
        blpop_wait=blpop_wait,
        client_id=client_id,
        now=now,
        callbacks=callbacks,
        bytes_processed=bytes_processed,
        bl_xread_wait={},
    )

    if await _check_if_in_subscribe(callbacks):
        if command not in SUBSCRIBE_MODE_COMMANDS:
            e = f"ERR Can't execute '{command.decode().lower()}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
            return RespEncoder().encode(Error(message=e))
        # Subscribe mode handling
        if command is Command.PING:
            return RespEncoder().encode(["pong", ""])

    if await _check_if_in_txn(callbacks) or _is_transaction_command(command):
        resp = await _handle_transaction_command(command, msg, ctx)
        # Note: this goes to {Command.WATCH, Command.UNWATCH}
        # hanlder next if the resp is None
        if resp:
            return resp

    if command in {Command.WATCH, Command.UNWATCH}:
        return await _handle_watch_command(command, msg, ctx)

    if command in REGISTERED_DISPATCH_COMMANDS:
        try:
            return await _handle_registered_command(command, msg, ctx)
        except TypeError as e:
            return RespEncoder().encode(Error(e))

    if command in {Command.PING, Command.ECHO, Command.TYPE}:
        return await _handle_basic_command(command, msg, ctx)

    if command in {Command.LLEN, Command.BLPOP}:
        return await _handle_list_command(command, msg, ctx)

    if command in {Command.XADD, Command.XRANGE, Command.XREAD}:
        return await _handle_stream_command(command, msg, ctx)

    if command in {Command.INFO, Command.REPLCONF, Command.PSYNC, Command.WAIT}:
        return await _handle_replication_command(command, msg, ctx)

    if command in {Command.CONFIG}:
        return await _handle_config_command(command, msg, ctx)

    if command in {Command.SUBSCRIBE, Command.UNSUBSCRIBE}:
        return await _handle_subscribe_command(command, msg, ctx)

    if command in {Command.PUBLISH}:
        return await _handle_publish_command(command, msg, ctx)

    if command in {Command.GEOPOS}:
        return await _handle_geo_command(command, msg, ctx)

    if command in {Command.ACL}:
        return await _handle_acl_command(command, msg, ctx)

    if command in {Command.AUTH}:
        return await _handle_auth_command(command, msg, ctx)


async def slave_bootstrap(
    kv: dict, meta: ServerMeta, blpop_wait: dict, server_callbacks: ServerCallbacks
):

    if meta.replication.role is not Role.SLAVE:
        return

    replica_of = meta.replication.slave.replica_of
    _, serving_port = meta.replication.info.host, meta.replication.info.port

    master, port = replica_of.split(" ")
    parser = RespParser()

    pending_messages = []
    reader, writer = await asyncio.open_connection(master, int(port))
    for req_res in await get_slave_bootstrap_req_res(serving_port):
        req, res = req_res["req"], req_res["res"]
        writer.write(RespEncoder().encode(req))
        await writer.drain()
        payload = await reader.read(1024)
        parser.feed(payload)
        for msg in parser.parse_all():
            if (isinstance(res, bytes) and msg != res) or (
                isinstance(res, types.FunctionType) and not res(msg)
            ):
                if isinstance(msg, bytes):
                    logger.debug("[SLAVE][RDB]: {}", msg)
                else:
                    logger.debug("[SLAVE][NOP]: {}", msg)
                    pending_messages.append(msg)
            else:
                logger.debug("[SLAVE][RES]: {}", msg)

    await client_connected(
        kv,
        meta,
        blpop_wait,
        server_callbacks,
        pending_messages,
        ConnectionType.REPLICATION,
        reader,
        writer,
    )


def setup_aof(config: ConfigMeta) -> ConfigMeta:
    def _update_manifest(manifest: Path, aoffile: Path):
        exists = False
        seq = 1
        with open(manifest, "r") as file:
            for line in file:
                if f"file {aoffile.name}" in line:
                    exists = True
                    break
                seq += 1
        if not exists:
            # file appendonly.aof.1.incr.aof seq 1 type i
            template = f"file {aoffile.name} seq {seq} type i"
            with open(manifest, "a") as file:
                file.write(template)

    if config.appendonly == "yes":
        appenddirname = config.appenddirname
        folder = Path(config.db_directory) / appenddirname
        if not folder.is_dir():
            Path(folder).mkdir(parents=True, exist_ok=True)

            manifest = folder / Path(f"{config.appendfilename}.manifest")
            if not manifest.exists():
                manifest.touch(exist_ok=True)

            file_path = folder / Path(f"{config.appendfilename}.1.incr.aof")
            if not file_path.exists():
                file_path.touch(exist_ok=True)

            # update manifest with the new file
            _update_manifest(manifest, file_path)

    return config


async def async_noop(*args, **kwargs):
    return None


async def main() -> None:
    # logger
    logger.remove()
    logger.add(sys.stderr, level="INFO")

    connected_slaves = {}
    server_id = uuid.uuid4().hex

    # #########################
    # slaves
    # #########################
    async def _ad_slave(client_id, r, w):
        nonlocal connected_slaves
        logger.debug("[_ad_slave] {}", client_id)
        connected_slaves[client_id] = (r, w, 0)

    async def _rm_slave(client_id):
        nonlocal connected_slaves
        logger.debug("[_rm_slave] {}", client_id)
        try:
            _, w, _ = connected_slaves.pop(client_id, None)
            w.close()
            await w.wait_closed()
        except:  # noqa
            pass

    async def _broadcast_to_slaves(msg, bytes_processed=0):
        nonlocal connected_slaves
        for clid, (r, w, prev) in connected_slaves.items():
            logger.debug(
                "[_broadcast_to_slaves] client_id={} msg={} bytes_processed={}",
                clid,
                msg,
                bytes_processed,
            )
            try:
                w.write(msg)
                await w.drain()
                connected_slaves[clid] = (r, w, prev + bytes_processed)
            except Exception:
                logger.exception("[_broadcast_to_slaves] failed")

    async def _close_slaves():
        nonlocal connected_slaves
        for clid in connected_slaves:
            try:
                await _rm_slave(clid)
            except Exception:
                logger.exception("[_close_slaves] failed")
        connected_slaves = {}

    async def _get_slaves():
        nonlocal connected_slaves
        logger.debug(
            "_get_slaves {}",
            dict(
                zip(
                    list(connected_slaves.keys()),
                    list(map(lambda x: x[2], connected_slaves.values())),
                )
            ),
        )
        return connected_slaves

    async def _update_slave_bytes_proc(client_id: str, count_proc: int):
        nonlocal connected_slaves
        if client_id in connected_slaves:
            r, w, _ = connected_slaves[client_id]
            connected_slaves[client_id] = (r, w, count_proc)

    slave_callbacks = SlaveCallbacks(
        add=_ad_slave,
        list=_get_slaves,
        broadcast=_broadcast_to_slaves,
        update_bytes=_update_slave_bytes_proc,
    )
    # #########################
    # Channels
    # #########################
    subscribed_channels = {
        "channels": {},
        "clients": {},
    }

    async def _subscribe(client_id, channel, r, w):
        nonlocal subscribed_channels
        if channel not in subscribed_channels["channels"]:
            subscribed_channels["channels"][channel] = set()
        subscribed_channels["channels"][channel].add((client_id))

        if client_id not in subscribed_channels["clients"]:
            subscribed_channels["clients"][client_id] = ()
        subscribed_channels["clients"][client_id] = (r, w)

    async def _unsubscribe(client_id, channel):
        nonlocal subscribed_channels
        if channel not in subscribed_channels["channels"]:
            return
        subscribed_channels["channels"][channel].remove(client_id)
        subscribed_channels["clients"].pop(client_id, None)

    async def _publish(channel, message):
        nonlocal subscribed_channels
        count = 0
        if channel not in subscribed_channels["channels"]:
            return count

        for client_id in subscribed_channels["channels"][channel]:
            r, w = subscribed_channels["clients"][client_id]
            logger.debug(
                "[_publish] client_id={} channel={} message={}",
                client_id,
                channel,
                message,
            )
            try:
                w.write(RespEncoder().encode(["message", channel, message]))
                await w.drain()
                count += 1
            except Exception as e:  # noqa
                logger.exception(e)
        return count

    server_channel_callbacks = ServerChannelCallbacks(
        subscribe=_subscribe,
        unsubscribe=_unsubscribe,
        publish=_publish,
    )

    # #########################
    # Args
    # #########################
    _HOST_ = "localhost"
    parser = ArgumentParser()
    parser.add_argument(
        "-p",
        "--port",
        dest="port",
        help="start on specified PORT",
        metavar="PORT",
        type=int,
        default=6379,
    )
    # --replicaof
    parser.add_argument(
        "--replicaof",
        dest="replica_of",
        help="Describe the replica",
        metavar="Replication",
    )
    # --dir
    parser.add_argument(
        "--dir",
        dest="directory",
        help="DB Directory",
        metavar="RDB",
        default=BASE_DIR,
    )
    # --dbfilename
    parser.add_argument(
        "--dbfilename",
        dest="db_filename",
        help="DB Filename",
        metavar="RDB",
        default="rdb.hex",
    )
    # -- appendonly
    parser.add_argument(
        "--appendonly",
        dest="appendonly",
        help="DB Filename",
        metavar="RDB",
        default="no",
    )
    # -- appenddirname
    parser.add_argument(
        "--appenddirname",
        dest="appenddirname",
        help="DB Filename",
        metavar="RDB",
        default="appendonlydir",
    )
    # -- appendfilename
    parser.add_argument(
        "--appendfilename",
        dest="appendfilename",
        help="DB Filename",
        metavar="RDB",
        default="appendonly.aof",
    )
    # appendfsync
    parser.add_argument(
        "--appendfsync",
        dest="appendfsync",
        help="DB Filename",
        metavar="RDB",
        default="everysec",
    )
    args = parser.parse_args()
    kv = {}
    meta = ServerMeta(
        config=ConfigMeta(
            db_directory=args.directory,
            db_filename=args.db_filename,
            appendonly=args.appendonly,
            appenddirname=args.appenddirname,
            appendfilename=args.appendfilename,
            appendfsync=args.appendfsync,
        ),
        replication=ReplicationMeta(
            id=server_id,
            role=Role.MASTER if args.replica_of is None else Role.SLAVE,
            info=ReplicationInfo(host=_HOST_, port=args.port),
            master=MasterReplication(
                master_replid="8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"
            ),
            slave=SlaveReplication(replica_of=args.replica_of),
        ),
        acl={
            "loggedin": {},
            "default": {
                "flags": ["nopass"],
                "passwords": [],
            },
        },
    )

    # read RDB
    try:
        metadata, dbs = await parse_rdb(args.directory, args.db_filename)
        kv = dbs[0].copy()
    except FileNotFoundError:
        ...
    # setup aof
    meta.config = setup_aof(meta.config)

    # read from aof
    pending_messages = await read_from_aof(meta)
    for msg in pending_messages:
        await _message_handler(
            msg,
            kv,
            meta,
            {},
            server_id,
            time.time(),
            HandlerCallbacks(
                snap=SnapshotCallbacks(
                    init=async_noop,
                    load=async_noop,
                    compare=async_noop,
                    update=async_noop,
                    flush=async_noop,
                    discard=async_noop,
                ),
                multi=TransactionCallbacks(
                    init=async_noop,
                    load=async_noop,
                    iter=async_noop,
                    update=async_noop,
                    discard=async_noop,
                ),
                watch=WatchCallbacks(
                    load=async_noop,
                    update=async_noop,
                    discard=async_noop,
                ),
                slave=SlaveCallbacks(
                    add=async_noop,
                    list=async_noop,
                    broadcast=async_noop,
                    update_bytes=async_noop,
                ),
                rdb=RdbCallbacks(
                    send=async_noop,
                ),
                bytes=BytesCallbacks(
                    update_connection=async_noop,
                ),
                channel=ChannelCallbacks(
                    subscribe=async_noop,
                    unsubscribe=async_noop,
                    list=async_noop,
                    count=async_noop,
                    publish=async_noop,
                ),
                auth=AuthCallbacks(
                    login=async_noop,
                    has_auth=async_noop,
                    needs_auth=async_noop,
                ),
            ),
            0,
        )

    blpop_wait = dict()
    cc = partial(
        client_connected,
        kv,
        meta,
        blpop_wait,
        ServerCallbacks(
            slave=slave_callbacks,
            channel=server_channel_callbacks,
        ),
        [],
        ConnectionType.CLIENT,
    )

    server = await asyncio.start_server(
        cc,
        host=_HOST_,
        port=args.port,
    )

    async with server:
        async with asyncio.TaskGroup() as tg:
            tg.create_task(server.serve_forever())
            tg.create_task(
                slave_bootstrap(
                    kv,
                    meta,
                    blpop_wait,
                    ServerCallbacks(
                        slave=slave_callbacks,
                        channel=server_channel_callbacks,
                    ),
                )
            )

        await _close_slaves()


if __name__ == "__main__":
    asyncio.run(main())
