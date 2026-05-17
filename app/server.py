"""Async Redis server runtime.

This module owns process-level orchestration: parse CLI flags, build server
metadata, load RDB/AOF state, accept TCP clients, and bootstrap replicas. RESP
command semantics live in `handler.py` and individual command implementations
live in `app/cmd/`, keeping the entry point and runtime wiring separate from
business behavior.
"""

import asyncio
import sys
import time
import types
import uuid
from argparse import ArgumentParser, Namespace
from functools import partial

from loguru import logger

from .aof import read_from_aof, setup_aof, write_to_aof
from .client_session import ClientSession
from .commands import (
    MAP_CALL_FN,
    SLAVE_RESPONDS_TO,
    CommandKind,
    parse_command,
)
from .constants import (
    BASE_DIR,
    DEFAULT_APPEND_DIRNAME,
    DEFAULT_APPEND_FILENAME,
    DEFAULT_APPEND_FSYNC,
    DEFAULT_APPENDONLY,
    DEFAULT_DB_FILENAME,
    DEFAULT_HOST,
    DEFAULT_MASTER_REPL_ID,
    DEFAULT_PORT,
    INITIAL_REPLICATION_OFFSET,
    READ_CHUNK_SIZE,
)
from .handler import _message_handler
from .models import (
    AuthCallbacks,
    BytesCallbacks,
    ChannelCallbacks,
    ConfigMeta,
    ConnectionType,
    HandlerCallbacks,
    MasterReplication,
    RdbCallbacks,
    ReplicationInfo,
    ReplicationMeta,
    Role,
    ServerCallbacks,
    ServerMeta,
    SlaveCallbacks,
    SlaveReplication,
    SnapshotCallbacks,
    TransactionCallbacks,
    WatchCallbacks,
)
from .rdb import parse_rdb
from .replication import get_slave_bootstrap_req_res, is_broadcast_message
from .resp import Error, RespEncoder, RespParser
from .server_state import PubSubRegistry, SlaveRegistry

logger.disable(__name__)


def configure_logging() -> None:
    logger.remove()
    logger.enable("app")
    logger.add(sys.stderr, level="INFO")


def parse_args() -> Namespace:
    parser = ArgumentParser()
    parser.add_argument(
        "-p",
        "--port",
        dest="port",
        help="start on specified PORT",
        metavar="PORT",
        type=int,
        default=DEFAULT_PORT,
    )
    parser.add_argument(
        "--replicaof",
        dest="replica_of",
        help="Describe the replica",
        metavar="Replication",
    )
    parser.add_argument(
        "--dir",
        dest="directory",
        help="DB Directory",
        metavar="RDB",
        default=BASE_DIR,
    )
    parser.add_argument(
        "--dbfilename",
        dest="db_filename",
        help="DB Filename",
        metavar="RDB",
        default=DEFAULT_DB_FILENAME,
    )
    parser.add_argument(
        "--appendonly",
        dest="appendonly",
        help="Enable append-only-file persistence",
        metavar="yes|no",
        default=DEFAULT_APPENDONLY,
    )
    parser.add_argument(
        "--appenddirname",
        dest="appenddirname",
        help="Append-only-file directory name",
        metavar="DIR",
        default=DEFAULT_APPEND_DIRNAME,
    )
    parser.add_argument(
        "--appendfilename",
        dest="appendfilename",
        help="Append-only-file base filename",
        metavar="FILE",
        default=DEFAULT_APPEND_FILENAME,
    )
    parser.add_argument(
        "--appendfsync",
        dest="appendfsync",
        help="Append-only-file fsync policy",
        metavar="everysec|always",
        default=DEFAULT_APPEND_FSYNC,
    )
    return parser.parse_args()


def build_server_meta(args: Namespace, server_id: str) -> ServerMeta:
    return ServerMeta(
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
            info=ReplicationInfo(host=DEFAULT_HOST, port=args.port),
            master=MasterReplication(
                master_replid=DEFAULT_MASTER_REPL_ID,
                master_repl_offset=INITIAL_REPLICATION_OFFSET,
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


async def async_noop(*args, **kwargs):
    return None


def noop_handler_callbacks() -> HandlerCallbacks:
    return HandlerCallbacks(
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
        rdb=RdbCallbacks(send=async_noop),
        bytes=BytesCallbacks(update_connection=async_noop),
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
    )


async def load_initial_store(meta: ServerMeta) -> dict:
    try:
        _, dbs = await parse_rdb(meta.config.db_directory, meta.config.db_filename)
        return dbs[0].copy()
    except FileNotFoundError:
        return {}


async def replay_aof(meta: ServerMeta, kv: dict, server_id: str) -> None:
    pending_messages = await read_from_aof(meta)
    for msg in pending_messages:
        await _message_handler(
            msg,
            kv,
            meta,
            {},
            server_id,
            time.time(),
            noop_handler_callbacks(),
            0,
            is_aof=True,
        )


async def persist_and_replicate_committed_messages(
    meta: ServerMeta,
    session: ClientSession,
    messages: list,
    *,
    is_master: bool,
) -> None:
    if not messages:
        return

    async with meta.replication_lock:
        for message in messages:
            encoded_message = RespEncoder().encode(message)
            await write_to_aof(meta, message, encoded_message)

            if not is_master or not await is_broadcast_message(message):
                continue

            command = parse_command(message[0])
            if MAP_CALL_FN[command]["_kind"] is CommandKind.WRITE:
                parser = RespParser()
                parser.feed(encoded_message)
                meta.replication.master.master_repl_offset += parser.bsize
            await session.broadcast_to_slaves(encoded_message, 0)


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
    is_master = meta.replication.role is Role.MASTER
    is_slave = meta.replication.role is Role.SLAVE

    try:
        await session.handler_callbacks().auth.login()
        while True:
            if not pending_messages:
                data = await reader.read(READ_CHUNK_SIZE)
                logger.debug("Raw request payload: {}", data)
                if not data:
                    logger.info("Client disconnected")
                    break
                parser = RespParser()
                parser.feed(data)
                pending_messages = parser.parse_all()

            while pending_messages:
                now = time.time()
                msg = pending_messages.pop(0)
                msg_encoded = RespEncoder().encode(msg) if isinstance(msg, list) else b""
                logger.debug("[REQ] [PARSED]: {}", msg)
                logger.debug("[REQ] [..KV..]: {}", kv)

                command = parse_command(msg[0]) if isinstance(msg, list) else None
                committed_messages = []

                response = await _message_handler(
                    msg,
                    kv,
                    meta,
                    blpop_wait,
                    session.client_id,
                    now,
                    session.handler_callbacks(),
                    session.bytes_processed,
                    committed_messages=committed_messages,
                )
                logger.debug("[RES] [ENCODE]: {}", response)
                if msg_encoded:
                    session.bytes_processed += len(msg_encoded)
                if not response:
                    continue

                await persist_and_replicate_committed_messages(
                    meta,
                    session,
                    committed_messages,
                    is_master=is_master,
                )

                if is_slave and connection_type is ConnectionType.REPLICATION:
                    if isinstance(msg, list) and command not in SLAVE_RESPONDS_TO:
                        continue

                if not isinstance(response, Error) and isinstance(response, tuple):
                    result, callbacks = response
                    if result:
                        writer.write(result)
                        await writer.drain()
                    for kind, callback in callbacks:
                        callback_result = await callback()
                        if kind == "external":
                            writer.write(callback_result)
                            await writer.drain()
                else:
                    writer.write(response)
                    await writer.drain()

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
        payload = await reader.read(READ_CHUNK_SIZE)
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


async def run_server(args: Namespace) -> None:
    server_id = uuid.uuid4().hex
    meta = build_server_meta(args, server_id)
    kv = await load_initial_store(meta)
    meta.config = setup_aof(meta.config)
    await replay_aof(meta, kv, server_id)

    slave_registry = SlaveRegistry()
    pubsub_registry = PubSubRegistry()
    server_callbacks = ServerCallbacks(
        slave=slave_registry.callbacks(),
        channel=pubsub_registry.callbacks(),
    )
    blpop_wait = {}

    connection_handler = partial(
        client_connected,
        kv,
        meta,
        blpop_wait,
        server_callbacks,
        [],
        ConnectionType.CLIENT,
    )

    server = await asyncio.start_server(
        connection_handler,
        host=DEFAULT_HOST,
        port=args.port,
    )

    async with server:
        async with asyncio.TaskGroup() as task_group:
            task_group.create_task(server.serve_forever())
            task_group.create_task(
                slave_bootstrap(
                    kv,
                    meta,
                    blpop_wait,
                    server_callbacks,
                )
            )

        await slave_registry.close_all()
