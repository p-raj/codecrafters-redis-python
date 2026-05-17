import asyncio
import unittest

from loguru import logger

from app.main import ConnectionType, Role, client_connected, get_hash
from app.resp import RespEncoder
from app.models import ServerCallbacks, ServerChannelCallbacks, SlaveCallbacks

from tests.helpers import make_meta, make_server_callbacks


class FakeReader:
    def __init__(self, payload: bytes):
        self.payload = payload

    async def read(self, size: int) -> bytes:
        payload = self.payload
        self.payload = b""
        return payload


class FakeWriter:
    def __init__(self):
        self.buffer = bytearray()

    def write(self, payload: bytes):
        self.buffer.extend(payload)

    async def drain(self):
        return None

    def close(self):
        return None

    async def wait_closed(self):
        return None


class BlockingDrainWriter(FakeWriter):
    def __init__(self):
        super().__init__()
        self.drain_started = asyncio.Event()
        self.release_drain = asyncio.Event()

    async def drain(self):
        self.drain_started.set()
        await self.release_drain.wait()


async def async_noop(*args, **kwargs):
    return None


def make_recording_server_callbacks(broadcasts):
    async def broadcast(msg, bytes_processed=0):
        broadcasts.append(msg)

    return ServerCallbacks(
        slave=SlaveCallbacks(
            add=async_noop,
            list=async_noop,
            broadcast=broadcast,
            update_bytes=async_noop,
        ),
        channel=ServerChannelCallbacks(
            subscribe=async_noop,
            unsubscribe=async_noop,
            publish=async_noop,
        ),
    )


class ReplicationAckTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        logger.disable("app.main")

    async def asyncTearDown(self):
        logger.enable("app.main")

    async def test_getack_counts_only_messages_processed_before_it(self):
        payload = (
            RespEncoder().encode(["REPLCONF", "GETACK", "*"])
            + RespEncoder().encode(["SET", "foo", "123"])
        )
        reader = FakeReader(payload)
        writer = FakeWriter()
        meta = make_meta()
        meta.replication.role = Role.SLAVE

        await client_connected(
            {},
            meta,
            {},
            make_server_callbacks(),
            [],
            ConnectionType.REPLICATION,
            reader,
            writer,
        )

        self.assertEqual(
            bytes(writer.buffer),
            RespEncoder().encode(["REPLCONF", "ACK", "0"]),
        )

    async def test_raw_bootstrap_payload_is_ignored_before_commands(self):
        payload = RespEncoder().encode(["REPLCONF", "GETACK", "*"])
        reader = FakeReader(payload)
        writer = FakeWriter()
        meta = make_meta()
        meta.replication.role = Role.SLAVE

        await client_connected(
            {},
            meta,
            {},
            make_server_callbacks(),
            [b"\xfa\xff\x00raw-rdb"],
            ConnectionType.REPLICATION,
            reader,
            writer,
        )

        self.assertEqual(
            bytes(writer.buffer),
            RespEncoder().encode(["REPLCONF", "ACK", "0"]),
        )

    async def test_master_orders_replication_before_client_response_drain(self):
        meta = make_meta()
        kv = {}
        broadcasts = []
        server_callbacks = make_recording_server_callbacks(broadcasts)
        first_writer = BlockingDrainWriter()
        first_client = asyncio.create_task(
            client_connected(
                kv,
                meta,
                {},
                server_callbacks,
                [],
                ConnectionType.CLIENT,
                FakeReader(RespEncoder().encode(["SET", "key", "one"])),
                first_writer,
            )
        )
        await asyncio.wait_for(first_writer.drain_started.wait(), timeout=0.5)

        second_writer = FakeWriter()
        await client_connected(
            kv,
            meta,
            {},
            server_callbacks,
            [],
            ConnectionType.CLIENT,
            FakeReader(RespEncoder().encode(["SET", "key", "two"])),
            second_writer,
        )
        first_writer.release_drain.set()
        await first_client

        self.assertEqual(
            broadcasts,
            [
                RespEncoder().encode(["SET", "key", "one"]),
                RespEncoder().encode(["SET", "key", "two"]),
            ],
        )

    async def test_rejected_write_is_not_replicated(self):
        meta = make_meta()
        meta.acl["default"]["flags"] = []
        meta.acl["default"]["passwords"] = [get_hash("secret")]
        broadcasts = []

        await client_connected(
            {},
            meta,
            {},
            make_recording_server_callbacks(broadcasts),
            [],
            ConnectionType.CLIENT,
            FakeReader(RespEncoder().encode(["SET", "key", "value"])),
            FakeWriter(),
        )

        self.assertEqual(broadcasts, [])

    async def test_discarded_transaction_write_is_not_replicated(self):
        meta = make_meta()
        kv = {}
        broadcasts = []
        payload = (
            RespEncoder().encode(["MULTI"])
            + RespEncoder().encode(["SET", "tx-key", "value"])
            + RespEncoder().encode(["DISCARD"])
        )

        await client_connected(
            kv,
            meta,
            {},
            make_recording_server_callbacks(broadcasts),
            [],
            ConnectionType.CLIENT,
            FakeReader(payload),
            FakeWriter(),
        )

        self.assertEqual(kv, {})
        self.assertEqual(broadcasts, [])

    async def test_successful_transaction_write_is_replicated_after_exec(self):
        meta = make_meta()
        kv = {}
        broadcasts = []
        payload = (
            RespEncoder().encode(["MULTI"])
            + RespEncoder().encode(["SET", "tx-key", "value"])
            + RespEncoder().encode(["EXEC"])
        )

        await client_connected(
            kv,
            meta,
            {},
            make_recording_server_callbacks(broadcasts),
            [],
            ConnectionType.CLIENT,
            FakeReader(payload),
            FakeWriter(),
        )

        self.assertEqual(kv[b"tx-key"]["value"], b"value")
        self.assertEqual(broadcasts, [RespEncoder().encode(["SET", "tx-key", "value"])])
