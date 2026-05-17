"""RESP command dispatch.

Handlers translate parsed RESP arrays into command calls, enforce auth,
transactions, replication, and pub/sub context rules, then encode Redis
responses. Command-specific state changes stay in `app/cmd/`; this module owns
transport-facing orchestration and locking around those calls.
"""

import asyncio
import inspect
import math
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path

from loguru import logger

from .cmd import blpop, geopos, multi, xadd, xrange_, xread
from .commands import (
    COMMANDS,
    MAP_CALL_RESPONSE,
    REGISTERED_DISPATCH_COMMANDS,
    SUBSCRIBE_MODE_COMMANDS,
    Command,
    CommandKind,
    CommandSpec,
    parse_command,
)
from .constants import (
    BLPOP_POLL_INTERVAL_SECONDS,
    WAIT_POLL_INTERVAL_MILLISECONDS,
    WAIT_POLL_INTERVAL_SECONDS,
    XREAD_POLL_INTERVAL_SECONDS,
)
from .models import HandlerCallbacks, Role, ServerMeta
from .resp import Error, RespEncoder
from .security import get_hash
from .store import entry_kind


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
    committed_messages: list = field(default_factory=list)

    @property
    def role(self):
        return self.meta.replication.role

    @property
    def is_master(self):
        return self.role is Role.MASTER

    @property
    def is_slave(self):
        return self.role is Role.SLAVE


async def _run_command(spec: CommandSpec, msg, kv: dict, now: float):
    if inspect.iscoroutinefunction(spec.fn):
        return await spec.fn(msg, kv, now)
    return spec.fn(msg, kv, now)


async def _check_if_in_subscribe(callbacks: HandlerCallbacks):
    return bool(await callbacks.channel.count())


async def _check_if_in_txn(callbacks: HandlerCallbacks):
    return await callbacks.multi.load() is not None


def _xread_keys(msg) -> list[bytes]:
    if len(msg) < 3:
        return []

    start_index = 4 if msg[1].upper() == b"BLOCK" else 2
    time_index = start_index
    while (
        time_index < len(msg)
        and msg[time_index].find(b"-") == -1
        and msg[time_index] != b"$"
    ):
        time_index += 1
    return msg[start_index:time_index]


def _key_for_command(command: Command | None, msg) -> list[bytes]:
    if command is None:
        return []
    if command in COMMANDS and command is not Command.KEYS:
        return [COMMANDS[command].get_key(msg)]
    if command in {Command.TYPE, Command.LLEN, Command.BLPOP, Command.XADD, Command.XRANGE}:
        return [msg[1]]
    if command is Command.GEOPOS:
        return [msg[1]]
    if command is Command.WATCH:
        return msg[1:]
    if command is Command.XREAD:
        return _xread_keys(msg)
    return []


def _keys_for_messages(messages) -> list[bytes]:
    keys = []
    for message in messages:
        if not message:
            continue
        keys.extend(_key_for_command(parse_command(message[0]), message))
    return keys


async def _keys_for_transaction(callbacks: HandlerCallbacks, queued_messages) -> list[bytes]:
    keys = _keys_for_messages(queued_messages)
    watched_keys = await callbacks.watch.load()
    if watched_keys:
        keys.extend(watched_keys.keys())
    return keys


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
            queued_messages = list(await callbacks.multi.iter())
            transaction_keys = await _keys_for_transaction(callbacks, queued_messages)
            async with ctx.meta.key_locks.hold(transaction_keys):
                await callbacks.snap.init()
                snap_kv = await callbacks.snap.load()
                watch_kv = await callbacks.watch.load()
                for queued_msg in queued_messages:
                    if not queued_msg:
                        continue
                    queued_command = parse_command(queued_msg[0])
                    spec = COMMANDS[queued_command]
                    spec.get_key(queued_msg)
                    hint = MAP_CALL_RESPONSE[queued_command]["hint"]
                    try:
                        res_kv, res = await _run_command(
                            spec, queued_msg, snap_kv, ctx.now
                        )
                        if spec.kind is CommandKind.WRITE:
                            snap_kv = await callbacks.snap.update(res_kv)
                            ctx.committed_messages.append(queued_msg)
                            key, val = list(res_kv.items())[0]
                            if watch_kv and key in watch_kv:
                                if not await callbacks.snap.compare(key):
                                    raise ValueError
                            watch_kv = await callbacks.watch.update(key, val)
                        for key, value in watch_kv.items():
                            if key in snap_kv and snap_kv[key] != value:
                                raise ValueError
                        responses.append((res, hint))
                    except TypeError as e:
                        responses.append((Error(e), None))
                    except ValueError:
                        ctx.committed_messages.clear()
                        await _discard_txn(callbacks)
                        await _flush_txn(callbacks)
                        return RespEncoder().encode([], hint="nil")
                await _flush_txn(callbacks)
            return RespEncoder().encode(responses, multi_hints=True)
        except Exception:
            ctx.committed_messages.clear()
            await _discard_txn(callbacks)
            await _flush_txn(callbacks)
            return RespEncoder().encode(Error("ERR EXEC without MULTI"))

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
        async with ctx.meta.key_locks.hold(_key_for_command(command, msg)):
            for key in msg[1:]:
                await ctx.callbacks.watch.update(key)
        return RespEncoder().encode("OK", hint="simple")

    if command is Command.UNWATCH:
        await ctx.callbacks.watch.discard()
        return RespEncoder().encode("OK", hint="simple")


async def _handle_registered_command(command: bytes, msg, ctx: HandlerContext):
    spec = COMMANDS[command]
    async with ctx.meta.key_locks.hold(_key_for_command(command, msg)):
        try:
            _, result = await _run_command(spec, msg, ctx.kv, ctx.now)
        except Exception as e:
            if not spec.catch_errors:
                raise
            logger.exception("Registered command failed")
            return RespEncoder().encode(Error(e))
    if spec.kind is CommandKind.WRITE:
        ctx.committed_messages.append(msg)
    return RespEncoder().encode(spec.response_value(result), hint=spec.hint)


async def _handle_basic_command(command: bytes, msg, ctx: HandlerContext):
    if command is Command.PING:
        return RespEncoder().encode("PONG", hint="simple")

    if command is Command.ECHO:
        response = bytearray()
        for part in msg[1:]:
            response.extend(RespEncoder().encode(part.decode()))
        return bytes(response)

    if command is Command.TYPE:
        key = msg[1]
        async with ctx.meta.key_locks.hold(_key_for_command(command, msg)):
            kind = entry_kind(ctx.kv.get(key))
        if kind is None:
            kind = "none"
        return RespEncoder().encode(kind, hint="simple")


async def _handle_list_command(command: bytes, msg, ctx: HandlerContext):
    if command is Command.LLEN:
        list_name = msg[1]
        async with ctx.meta.key_locks.hold(_key_for_command(command, msg)):
            values = ctx.kv.get(list_name, [])
        return RespEncoder().encode(len(values))

    if command is Command.BLPOP:
        sleep_time = BLPOP_POLL_INTERVAL_SECONDS
        wait_time = 0.0

        async def _update_client_list(list_name, client_id, timeout):
            if list_name not in ctx.blpop_wait:
                ctx.blpop_wait[list_name] = {}
            if client_id not in ctx.blpop_wait[list_name]:
                ctx.blpop_wait[list_name][client_id] = timeout

        while True:
            async with ctx.meta.key_locks.hold(_key_for_command(command, msg)):
                resp_kv, timeout = await blpop(msg, ctx.kv)
            list_name = list(resp_kv.keys())[0]
            elem = list(resp_kv.values())[0]
            await _update_client_list(list_name, ctx.client_id, timeout)
            for client_id in ctx.blpop_wait[list_name].keys():
                if client_id != ctx.client_id:
                    continue
                if not ctx.blpop_wait[list_name]:
                    return RespEncoder().encode([], hint="nil")

                if elem and wait_time <= ctx.blpop_wait[list_name][client_id]:
                    ctx.blpop_wait[list_name].pop(client_id, None)
                    return RespEncoder().encode([list_name, elem])
                elif not elem and wait_time > ctx.blpop_wait[list_name][client_id]:
                    return RespEncoder().encode([], hint="nil")

            await asyncio.sleep(sleep_time)
            wait_time += sleep_time
            timeout -= 1


async def _handle_stream_command(command: bytes, msg, ctx: HandlerContext):
    if command is Command.XADD:
        try:
            async with ctx.meta.key_locks.hold(_key_for_command(command, msg)):
                _, key = await xadd(msg, ctx.kv, ctx.now)
            ctx.committed_messages.append(msg)
            return RespEncoder().encode(key)
        except Exception as e:
            logger.exception("XADD command failed")
            return RespEncoder().encode(Error(message=str(e)))

    if command is Command.XRANGE:
        async with ctx.meta.key_locks.hold(_key_for_command(command, msg)):
            _, res = await xrange_(msg, ctx.kv)
        return RespEncoder().encode(res)

    if command is Command.XREAD:
        sleep_time = XREAD_POLL_INTERVAL_SECONDS

        async def _update_client_list(stream_name, client_id, timeout):
            if stream_name not in ctx.bl_xread_wait:
                ctx.bl_xread_wait[stream_name] = {}
            if client_id not in ctx.bl_xread_wait[stream_name]:
                ctx.bl_xread_wait[stream_name][client_id] = timeout

        waited_for = 0.0
        timeout = math.inf
        is_blocking = False
        stream_name = None
        if msg[1].upper() == b"BLOCK":
            is_blocking = True
            stream_name = msg[4]
            if msg[2] != b"0":
                timeout = float(msg[2]) / 1000.0
            await _update_client_list(stream_name, ctx.client_id, timeout)
        if is_blocking:
            msg = [msg[0]] + msg[3:]
        while True:
            async with ctx.meta.key_locks.hold(_key_for_command(command, msg)):
                _, resp = await xread(msg, ctx.kv, ctx.now, is_blocking)
            if not is_blocking:
                return RespEncoder().encode(resp, hint=("nil" if not resp else ""))

            if ctx.client_id in ctx.bl_xread_wait[stream_name]:
                if (resp and waited_for <= ctx.bl_xread_wait[stream_name][ctx.client_id]) or (
                    not resp and waited_for > ctx.bl_xread_wait[stream_name][ctx.client_id]
                ):
                    ctx.bl_xread_wait[stream_name].pop(ctx.client_id, None)
                    return RespEncoder().encode(resp, hint=("nil" if not resp else ""))
                waited_for += sleep_time
                await asyncio.sleep(sleep_time)


async def _handle_replication_command(command: bytes, msg, ctx: HandlerContext):
    if command is Command.INFO:
        info = f"role:{ctx.role.value}"
        resp = [info]
        for key, value in ctx.meta.replication.current_role_items():
            resp.append(f"{key}:{value}")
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
                processed = int(msg[2].decode())
            except ValueError:
                processed = 0
            return None, [("internal", partial(ctx.callbacks.slave.update_bytes, processed))]
        elif msg[1].upper() == b"GETACK":
            if ctx.is_master:
                return
            res = ["REPLCONF", "ACK", f"{ctx.bytes_processed}"]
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

        start = 0
        responded = set()
        while len(responded) < numreplicas and start < timeout:
            connected_slaves = await ctx.callbacks.slave.list()
            for client_id, (_, _, bytes_processed) in connected_slaves.items():
                if client_id in responded:
                    continue
                if (
                    bytes_processed is not None
                    and bytes_processed >= ctx.meta.replication.master.master_repl_offset
                ):
                    responded.add(client_id)
            await asyncio.sleep(WAIT_POLL_INTERVAL_SECONDS)
            start += WAIT_POLL_INTERVAL_MILLISECONDS
        logger.debug(
            "WAIT | responded={} bytes_processed={} master_repl_offset={}",
            len(responded),
            ctx.bytes_processed,
            ctx.meta.replication.master.master_repl_offset,
        )
        return RespEncoder().encode(len(responded))


async def _handle_config_command(command: bytes, msg, ctx: HandlerContext):
    if command is Command.CONFIG and msg[1].upper() == b"GET":
        if msg[2].upper() == b"DIR":
            if isinstance(ctx.meta.config.db_directory, Path):
                resp = ["dir", f"/{ctx.meta.config.db_directory.name}"]
            else:
                resp = ["dir", ctx.meta.config.db_directory]
            return RespEncoder().encode(resp)

        attr = msg[2].decode().lower()
        if hasattr(ctx.meta.config, attr):
            resp = [attr, getattr(ctx.meta.config, attr)]
            return RespEncoder().encode(resp)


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
    if command is Command.GEOPOS:
        responses = []
        async with ctx.meta.key_locks.hold(_key_for_command(command, msg)):
            _, res = await geopos(msg, ctx.kv, ctx.now)
        for item in res:
            if len(item) == 2:
                responses.append(([str(item[0]), str(item[1])], None))
            else:
                responses.append((item, "nil"))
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
            password = msg[3].decode()[1:]
            return await setpass(msg, kv, user, password)
        return {}, RespEncoder().encode("default")

    async def whoami(msg: bytes, kv: dict, *args, **kwargs):
        return {}, RespEncoder().encode("default")

    async def getuser(msg: bytes, kv: dict, user: str, *args, **kwargs):
        resp = []
        passwords = ctx.meta.acl[user]["passwords"]
        for key, value in ctx.meta.acl[user].items():
            if passwords and key == "flags":
                if "nopass" in value:
                    value.pop(value.index("nopass"))
            resp.extend([key, value])
        return {}, RespEncoder().encode(resp)

    async def setpass(msg: bytes, kv: dict, user: str, password: str):
        hex_digest = get_hash(password)
        passwords = ctx.meta.acl[user]["passwords"]
        passwords.append(hex_digest)
        ctx.meta.acl[user]["passwords"] = passwords
        return {}, RespEncoder().encode("OK", hint="simple")

    if command is Command.ACL:
        _, resp = await acl(msg, ctx.kv)
        return resp


async def _handle_auth_command(command: bytes, msg, ctx: HandlerContext):
    if command is Command.AUTH:
        user = msg[1].decode()
        password = msg[2].decode()
        hex_digest = get_hash(password)
        if hex_digest in ctx.meta.acl[user]["passwords"]:
            await ctx.callbacks.auth.login(True)
            return RespEncoder().encode("OK", hint="simple")
        return RespEncoder().encode(
            Error("WRONGPASS invalid username-password pair or user is disabled.")
        )


async def _message_handler(
    msg,
    kv: dict,
    meta: ServerMeta,
    blpop_wait: dict,
    client_id: str,
    now: float,
    callbacks: HandlerCallbacks,
    bytes_processed: int,
    is_aof: bool = False,
    committed_messages: list | None = None,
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
        committed_messages=committed_messages if committed_messages is not None else [],
    )

    if not is_aof:
        if command is Command.AUTH:
            return await _handle_auth_command(command, msg, ctx)

        if await callbacks.auth.needs_auth() and not await callbacks.auth.has_auth():
            return RespEncoder().encode(Error("NOAUTH Authentication required."))

    if await _check_if_in_subscribe(callbacks):
        if command not in SUBSCRIBE_MODE_COMMANDS:
            error = (
                f"ERR Can't execute '{command.decode().lower()}': only "
                "(P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET "
                "are allowed in this context"
            )
            return RespEncoder().encode(Error(message=error))
        if command is Command.PING:
            return RespEncoder().encode(["pong", ""])

    if await _check_if_in_txn(callbacks) or _is_transaction_command(command):
        resp = await _handle_transaction_command(command, msg, ctx)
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
