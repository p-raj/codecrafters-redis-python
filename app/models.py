import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Callable, Literal

from .constants import (
    DEFAULT_APPEND_DIRNAME,
    DEFAULT_APPEND_FILENAME,
    DEFAULT_APPEND_FSYNC,
    DEFAULT_APPENDONLY,
)


class Role(Enum):
    MASTER = "master"
    SLAVE = "slave"


class ConnectionType(Enum):
    CLIENT = "client"
    REPLICATION = "replication"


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
    db_directory: str | Path
    db_filename: str
    appendonly: Literal["yes", "no"] = DEFAULT_APPENDONLY
    appenddirname: str = DEFAULT_APPEND_DIRNAME
    appendfilename: str = DEFAULT_APPEND_FILENAME
    appendfsync: Literal["everysec", "always"] = DEFAULT_APPEND_FSYNC


class KeyLocks:
    def __init__(self):
        self._locks: dict[bytes, asyncio.Lock] = {}

    def _lock_for(self, key: bytes) -> asyncio.Lock:
        if key not in self._locks:
            self._locks[key] = asyncio.Lock()
        return self._locks[key]

    @asynccontextmanager
    async def hold(self, keys):
        locks = [self._lock_for(key) for key in sorted(set(keys))]
        acquired = []
        try:
            for lock in locks:
                await lock.acquire()
                acquired.append(lock)
            yield
        finally:
            for lock in reversed(acquired):
                lock.release()


@dataclass
class ServerMeta:
    config: ConfigMeta
    replication: ReplicationMeta
    acl: dict
    key_locks: KeyLocks = field(default_factory=KeyLocks)
    replication_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
