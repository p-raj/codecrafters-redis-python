import tempfile
import time
import unittest
from pathlib import Path

from app.main import ConfigMeta, _message_handler, read_from_aof

from tests.helpers import make_callbacks, make_meta


class AofReplayTests(unittest.IsolatedAsyncioTestCase):
    async def test_aof_replay_bypasses_client_auth_gate(self):
        with tempfile.TemporaryDirectory() as tmp:
            append_dir = Path(tmp) / "pineapple"
            append_dir.mkdir()
            (append_dir / "orange.aof.manifest").write_text(
                "file apple.aof.1.incr.aof seq 1 type i\n"
            )
            (append_dir / "apple.aof.1.incr.aof").write_bytes(
                b"*3\r\n$3\r\nSET\r\n$5\r\ngrape\r\n$3\r\n266\r\n"
                b"*3\r\n$3\r\nSET\r\n$9\r\nraspberry\r\n$3\r\n185\r\n"
                b"*3\r\n$3\r\nSET\r\n$5\r\ngrape\r\n$3\r\n284\r\n"
            )
            meta = make_meta(
                ConfigMeta(
                    db_directory=tmp,
                    db_filename="rdb.hex",
                    appendonly="yes",
                    appenddirname="pineapple",
                    appendfilename="orange.aof",
                    appendfsync="always",
                )
            )
            callbacks = make_callbacks(needs_auth=True, has_auth=False)
            kv = {}

            for message in await read_from_aof(meta):
                await _message_handler(
                    message,
                    kv,
                    meta,
                    {},
                    "test-client",
                    time.time(),
                    callbacks,
                    0,
                    is_aof=True,
                )

        self.assertEqual(kv[b"grape"]["value"], b"284")
        self.assertEqual(kv[b"raspberry"]["value"], b"185")


class AuthGateTests(unittest.IsolatedAsyncioTestCase):
    async def test_client_command_requires_auth_when_password_is_configured(self):
        response = await _message_handler(
            [b"GET", b"grape"],
            {},
            make_meta(),
            {},
            "test-client",
            time.time(),
            make_callbacks(needs_auth=True, has_auth=False),
            0,
        )

        self.assertEqual(response, b"-NOAUTH Authentication required.\r\n")

    async def test_client_command_without_password_does_not_require_auth(self):
        kv = {b"grape": {"_kind": "string", "value": b"284", "ttl": -1}}

        response = await _message_handler(
            [b"GET", b"grape"],
            kv,
            make_meta(),
            {},
            "test-client",
            time.time(),
            make_callbacks(needs_auth=False, has_auth=False),
            0,
        )

        self.assertEqual(response, b"$3\r\n284\r\n")
