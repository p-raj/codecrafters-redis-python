import tempfile
import unittest
from pathlib import Path

from app.aof import setup_aof
from app.cmd.xread import xread
from app.models import ConfigMeta
from app.server_state import PubSubRegistry, SlaveRegistry
from app.store import (
    EXPIRY_UNIT,
    IS_SORTED,
    KIND,
    SORTED_VALUES,
    TTL,
    VALUE,
    ValueKind,
    entry_kind,
    geo_record,
    scalar_record,
    sorted_set_record,
    stream_record,
)


class FakeWriter:
    def __init__(self):
        self.buffer = bytearray()
        self.closed = False

    def write(self, payload: bytes):
        self.buffer.extend(payload)

    async def drain(self):
        return None

    def close(self):
        self.closed = True

    async def wait_closed(self):
        return None


class StoreRecordTests(unittest.TestCase):
    def test_scalar_record_uses_named_store_fields(self):
        record = scalar_record(
            b"284",
            kind=ValueKind.NUMBER.value,
            ttl=123.0,
            expiry_unit=b"PX",
        )

        self.assertEqual(record[KIND], ValueKind.NUMBER.value)
        self.assertEqual(record[VALUE], b"284")
        self.assertEqual(record[TTL], 123.0)
        self.assertEqual(record[EXPIRY_UNIT], b"PX")

    def test_collection_records_use_consistent_shapes(self):
        self.assertEqual(stream_record(), {KIND: ValueKind.STREAM.value, VALUE: []})

        sorted_set = sorted_set_record()
        self.assertEqual(sorted_set[KIND], ValueKind.SORTED_SET.value)
        self.assertEqual(sorted_set[VALUE], set())
        self.assertEqual(sorted_set[SORTED_VALUES], [])
        self.assertFalse(sorted_set[IS_SORTED])

        geo = geo_record()
        self.assertEqual(geo[KIND], ValueKind.GEO.value)

    def test_entry_kind_handles_legacy_raw_lists(self):
        self.assertEqual(entry_kind([b"a", b"b"]), ValueKind.LIST.value)


class StoreCompatibilityTests(unittest.IsolatedAsyncioTestCase):
    async def test_xread_ignores_legacy_list_values(self):
        kv = {
            b"queue": [b"item"],
            b"events": {
                KIND: ValueKind.STREAM.value,
                VALUE: [(b"1-0", {b"name": b"created"}, 1.0)],
            },
        }

        _, response = await xread([b"XREAD", b"STREAMS", b"events", b"0-0"], kv, 1.0)

        self.assertEqual(response, [[b"events", [[b"1-0", [b"name", b"created"]]]]])


class AofSetupTests(unittest.TestCase):
    def test_setup_aof_creates_files_and_manifest_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = ConfigMeta(
                db_directory=tmp,
                db_filename="rdb.hex",
                appendonly="yes",
                appenddirname="appendonlydir",
                appendfilename="appendonly.aof",
                appendfsync="always",
            )

            setup_aof(config)
            setup_aof(config)

            folder = Path(tmp) / "appendonlydir"
            manifest = folder / "appendonly.aof.manifest"
            aof_file = folder / "appendonly.aof.1.incr.aof"

            self.assertTrue(aof_file.exists())
            self.assertEqual(
                manifest.read_text().splitlines(),
                ["file appendonly.aof.1.incr.aof seq 1 type i"],
            )


class ServerStateTests(unittest.IsolatedAsyncioTestCase):
    async def test_slave_registry_broadcasts_and_closes_registered_writers(self):
        registry = SlaveRegistry()
        writer = FakeWriter()
        await registry.add("slave-1", None, writer)

        await registry.broadcast(b"SET foo 1", bytes_processed=9)
        slaves = await registry.list()
        await registry.close_all()

        self.assertEqual(bytes(writer.buffer), b"SET foo 1")
        self.assertEqual(slaves["slave-1"][2], 9)
        self.assertTrue(writer.closed)

    async def test_pubsub_unsubscribe_preserves_client_with_other_channels(self):
        registry = PubSubRegistry()
        writer = FakeWriter()
        await registry.subscribe("client-1", b"first", None, writer)
        await registry.subscribe("client-1", b"second", None, writer)

        await registry.unsubscribe("client-1", b"first")
        delivered = await registry.publish(b"second", b"hello")

        self.assertEqual(delivered, 1)
        self.assertIn(b"hello", bytes(writer.buffer))
