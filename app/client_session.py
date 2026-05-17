import asyncio
import io
import uuid
from copy import deepcopy

from .models import (
    AuthCallbacks,
    BytesCallbacks,
    ChannelCallbacks,
    ConnectionType,
    HandlerCallbacks,
    RdbCallbacks,
    ServerCallbacks,
    ServerMeta,
    SlaveCallbacks,
    SnapshotCallbacks,
    TransactionCallbacks,
    WatchCallbacks,
)
from .rdb import hex_to_bin, read_rdb


class ClientSession:
    def __init__(
        self,
        kv: dict,
        meta: ServerMeta,
        server_callbacks: ServerCallbacks,
        connection_type: ConnectionType,
        reader: asyncio.StreamReader | None,
        writer: asyncio.StreamWriter | None,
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
        self.snapshot_updates = {}
        self.client_id = uuid.uuid4().hex
        self.bytes_processed = 0
        self.channels = set()
        self.user = "default"

    async def load_snapshot(self) -> dict:
        return self.snapshot

    async def init_snapshot(self) -> dict:
        self.snapshot = deepcopy(self.kv)
        self.snapshot_updates = {}
        return self.snapshot

    async def update_snapshot(self, res_kv) -> dict:
        self.snapshot.update(res_kv)
        self.snapshot_updates.update(res_kv)
        return self.snapshot

    async def discard_snapshot(self) -> dict:
        self.snapshot = {}
        self.snapshot_updates = {}
        return self.snapshot

    async def flush_snapshot(self):
        self.kv.update(self.snapshot_updates)

    async def compare_snapshot(self, comp_key: bytes) -> bool:
        return (
            (comp_key in self.kv and comp_key in self.snapshot)
            and (self.kv[comp_key] == self.snapshot[comp_key])
            or (comp_key not in self.kv or comp_key not in self.snapshot)
        )

    async def init_multi_wait(self) -> list:
        self.multi_wait = []
        return self.multi_wait

    async def load_multi_wait(self) -> list | None:
        return self.multi_wait

    async def iter_multi_wait(self):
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
        self.kv_watched = {}

    async def send_rdb(self) -> bytes:
        contents = await read_rdb(
            self.meta.config.db_directory, self.meta.config.db_filename
        )
        binary = await hex_to_bin(contents)
        buffer = io.BytesIO()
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
                login=self.login,
                needs_auth=self.needs_auth,
                has_auth=self.has_auth,
            ),
        )
