"""Lock-aware registries for shared server state.

Client commands run concurrently, so replica and pub/sub bookkeeping need a
single owner that snapshots state under a lock and performs network I/O after
the lock is released. This keeps state consistent without letting slow sockets
block unrelated clients.
"""

import asyncio
from dataclasses import dataclass

from loguru import logger

from .models import ServerChannelCallbacks, SlaveCallbacks
from .resp import RespEncoder

logger.disable(__name__)


@dataclass
class ConnectedSlave:
    reader: asyncio.StreamReader | None
    writer: asyncio.StreamWriter | None
    bytes_processed: int = 0

    def as_tuple(self):
        return self.reader, self.writer, self.bytes_processed


class SlaveRegistry:
    def __init__(self):
        self._slaves: dict[str, ConnectedSlave] = {}
        self._lock = asyncio.Lock()
        self._broadcast_lock = asyncio.Lock()

    async def add(self, client_id: str, reader, writer) -> None:
        logger.debug("[SlaveRegistry.add] {}", client_id)
        async with self._lock:
            self._slaves[client_id] = ConnectedSlave(reader, writer)

    async def remove(self, client_id: str) -> None:
        logger.debug("[SlaveRegistry.remove] {}", client_id)
        async with self._lock:
            slave = self._slaves.pop(client_id, None)

        if slave is None or slave.writer is None:
            return

        try:
            slave.writer.close()
            await slave.writer.wait_closed()
        except (ConnectionError, OSError, RuntimeError) as exc:
            logger.exception("[SlaveRegistry.remove] failed: {}", exc)

    async def list(self) -> dict:
        async with self._lock:
            return {
                client_id: slave.as_tuple()
                for client_id, slave in self._slaves.items()
            }

    async def update_bytes(self, client_id: str, count_processed: int) -> None:
        async with self._lock:
            if client_id in self._slaves:
                self._slaves[client_id].bytes_processed = count_processed

    async def broadcast(self, msg: bytes, bytes_processed: int = 0) -> None:
        async with self._broadcast_lock:
            async with self._lock:
                recipients = tuple(self._slaves.items())

            for client_id, slave in recipients:
                if slave.writer is None:
                    continue
                logger.debug(
                    "[SlaveRegistry.broadcast] client_id={} msg={} bytes_processed={}",
                    client_id,
                    msg,
                    bytes_processed,
                )
                try:
                    slave.writer.write(msg)
                    await slave.writer.drain()
                except (ConnectionError, OSError, RuntimeError) as exc:
                    logger.exception("[SlaveRegistry.broadcast] failed: {}", exc)
                    continue

                async with self._lock:
                    if client_id in self._slaves:
                        self._slaves[client_id].bytes_processed += bytes_processed

    async def close_all(self) -> None:
        async with self._lock:
            slave_ids = tuple(self._slaves)

        for client_id in slave_ids:
            await self.remove(client_id)

        async with self._lock:
            self._slaves = {}

    def callbacks(self) -> SlaveCallbacks:
        return SlaveCallbacks(
            add=self.add,
            list=self.list,
            broadcast=self.broadcast,
            update_bytes=self.update_bytes,
        )


class PubSubRegistry:
    def __init__(self):
        self._channels: dict[bytes, set[str]] = {}
        self._clients: dict[str, tuple[asyncio.StreamReader | None, asyncio.StreamWriter | None]] = {}
        self._lock = asyncio.Lock()

    async def subscribe(self, client_id: str, channel: bytes, reader, writer) -> None:
        async with self._lock:
            self._channels.setdefault(channel, set()).add(client_id)
            self._clients[client_id] = (reader, writer)

    async def unsubscribe(self, client_id: str, channel: bytes) -> None:
        async with self._lock:
            subscribers = self._channels.get(channel)
            if subscribers is None:
                return

            subscribers.discard(client_id)
            if not subscribers:
                self._channels.pop(channel, None)
            if not any(client_id in clients for clients in self._channels.values()):
                self._clients.pop(client_id, None)

    async def publish(self, channel: bytes, message: bytes) -> int:
        async with self._lock:
            subscribers = tuple(self._channels.get(channel, ()))
            recipients = tuple(
                (client_id, self._clients.get(client_id))
                for client_id in subscribers
            )

        delivered = 0
        for client_id, client in recipients:
            if client is None:
                continue
            _, writer = client
            if writer is None:
                continue

            logger.debug(
                "[PubSubRegistry.publish] client_id={} channel={} message={}",
                client_id,
                channel,
                message,
            )
            try:
                writer.write(RespEncoder().encode(["message", channel, message]))
                await writer.drain()
                delivered += 1
            except (ConnectionError, OSError, RuntimeError) as exc:
                logger.exception("[PubSubRegistry.publish] failed: {}", exc)

        return delivered

    def callbacks(self) -> ServerChannelCallbacks:
        return ServerChannelCallbacks(
            subscribe=self.subscribe,
            unsubscribe=self.unsubscribe,
            publish=self.publish,
        )
