import asyncio
import time
import unittest

from app.main import (
    COMMANDS,
    Command,
    CommandKind,
    CommandSpec,
    ConnectionType,
    ClientSession,
    KeyLocks,
    _message_handler,
)

from tests.helpers import make_callbacks, make_meta, make_server_callbacks


class KeyLockTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.original_get = COMMANDS[Command.GET]
        self.original_set = COMMANDS[Command.SET]

    async def asyncTearDown(self):
        COMMANDS[Command.GET] = self.original_get
        COMMANDS[Command.SET] = self.original_set

    async def test_same_key_registered_commands_do_not_overlap(self):
        active_writers = 0
        overlapped = False

        async def slow_set(msg, kv, now):
            nonlocal active_writers, overlapped
            active_writers += 1
            if active_writers > 1:
                overlapped = True
            await asyncio.sleep(0.01)
            kv[msg[1]] = {"_kind": "string", "value": msg[2], "ttl": -1}
            active_writers -= 1
            return {msg[1]: kv[msg[1]]}, "OK"

        COMMANDS[Command.SET] = CommandSpec(
            CommandKind.WRITE, slow_set, lambda message: message[1], hint="simple"
        )
        meta = make_meta()
        kv = {}

        await asyncio.gather(
            _message_handler(
                [b"SET", b"grape", b"266"],
                kv,
                meta,
                {},
                "client-1",
                time.time(),
                make_callbacks(),
                0,
            ),
            _message_handler(
                [b"SET", b"grape", b"284"],
                kv,
                meta,
                {},
                "client-2",
                time.time(),
                make_callbacks(),
                0,
            ),
        )

        self.assertFalse(overlapped)

    async def test_same_key_read_and_write_commands_do_not_overlap(self):
        active_handlers = 0
        overlapped = False

        async def slow_get(msg, kv, now):
            nonlocal active_handlers, overlapped
            active_handlers += 1
            if active_handlers > 1:
                overlapped = True
            await asyncio.sleep(0.01)
            active_handlers -= 1
            return {msg[1]: kv[msg[1]]}, kv[msg[1]]["value"]

        async def slow_set(msg, kv, now):
            nonlocal active_handlers, overlapped
            active_handlers += 1
            if active_handlers > 1:
                overlapped = True
            await asyncio.sleep(0.01)
            kv[msg[1]] = {"_kind": "string", "value": msg[2], "ttl": -1}
            active_handlers -= 1
            return {msg[1]: kv[msg[1]]}, "OK"

        COMMANDS[Command.GET] = CommandSpec(
            CommandKind.READ, slow_get, lambda message: message[1]
        )
        COMMANDS[Command.SET] = CommandSpec(
            CommandKind.WRITE, slow_set, lambda message: message[1], hint="simple"
        )
        meta = make_meta()
        kv = {b"grape": {"_kind": "string", "value": b"266", "ttl": -1}}

        await asyncio.gather(
            _message_handler(
                [b"GET", b"grape"],
                kv,
                meta,
                {},
                "client-1",
                time.time(),
                make_callbacks(),
                0,
            ),
            _message_handler(
                [b"SET", b"grape", b"284"],
                kv,
                meta,
                {},
                "client-2",
                time.time(),
                make_callbacks(),
                0,
            ),
        )

        self.assertFalse(overlapped)

    async def test_different_key_registered_commands_can_overlap(self):
        active_writers = 0
        both_writers_active = asyncio.Event()
        release_writers = asyncio.Event()

        async def slow_set(msg, kv, now):
            nonlocal active_writers
            active_writers += 1
            if active_writers == 2:
                both_writers_active.set()
            await release_writers.wait()
            kv[msg[1]] = {"_kind": "string", "value": msg[2], "ttl": -1}
            active_writers -= 1
            return {msg[1]: kv[msg[1]]}, "OK"

        COMMANDS[Command.SET] = CommandSpec(
            CommandKind.WRITE, slow_set, lambda message: message[1], hint="simple"
        )
        meta = make_meta()
        kv = {}
        tasks = [
            asyncio.create_task(
                _message_handler(
                    [b"SET", b"grape", b"266"],
                    kv,
                    meta,
                    {},
                    "client-1",
                    time.time(),
                    make_callbacks(),
                    0,
                )
            ),
            asyncio.create_task(
                _message_handler(
                    [b"SET", b"raspberry", b"185"],
                    kv,
                    meta,
                    {},
                    "client-2",
                    time.time(),
                    make_callbacks(),
                    0,
                )
            ),
        ]

        try:
            await asyncio.wait_for(both_writers_active.wait(), timeout=0.5)
        finally:
            release_writers.set()
            await asyncio.gather(*tasks)

        self.assertEqual(kv[b"grape"]["value"], b"266")
        self.assertEqual(kv[b"raspberry"]["value"], b"185")

    async def test_blpop_does_not_hold_key_lock_while_waiting(self):
        meta = make_meta()
        kv = {}
        blpop_wait = {}
        blocking_pop = asyncio.create_task(
            _message_handler(
                [b"BLPOP", b"queue", b"1"],
                kv,
                meta,
                blpop_wait,
                "client-1",
                time.time(),
                make_callbacks(),
                0,
            )
        )

        try:
            await asyncio.sleep(0.02)
            push_response = await asyncio.wait_for(
                _message_handler(
                    [b"RPUSH", b"queue", b"item"],
                    kv,
                    meta,
                    blpop_wait,
                    "client-2",
                    time.time(),
                    make_callbacks(),
                    0,
                ),
                timeout=0.1,
            )
            pop_response = await asyncio.wait_for(blocking_pop, timeout=0.2)
        finally:
            if not blocking_pop.done():
                blocking_pop.cancel()

        self.assertEqual(push_response, b":1\r\n")
        self.assertEqual(pop_response, b"*2\r\n$5\r\nqueue\r\n$4\r\nitem\r\n")

    async def test_cancelled_multi_key_wait_releases_acquired_locks(self):
        key_locks = KeyLocks()
        hold_second_key = key_locks._lock_for(b"b")
        await hold_second_key.acquire()

        async def wait_for_two_keys():
            async with key_locks.hold([b"a", b"b"]):
                pass

        waiter = asyncio.create_task(wait_for_two_keys())
        await asyncio.sleep(0)
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter
        hold_second_key.release()

        async with key_locks.hold([b"a", b"b"]):
            self.assertTrue(True)

    async def test_transaction_flush_does_not_overwrite_unrelated_key(self):
        entered_transaction_set = asyncio.Event()
        release_transaction_set = asyncio.Event()

        async def slow_set(msg, kv, now):
            if msg[1] == b"a":
                entered_transaction_set.set()
                await release_transaction_set.wait()
            kv[msg[1]] = {"_kind": "string", "value": msg[2], "ttl": -1}
            return {msg[1]: kv[msg[1]]}, "OK"

        COMMANDS[Command.SET] = CommandSpec(
            CommandKind.WRITE, slow_set, lambda message: message[1], hint="simple"
        )
        meta = make_meta()
        kv = {
            b"a": {"_kind": "string", "value": b"old-a", "ttl": -1},
            b"b": {"_kind": "string", "value": b"old-b", "ttl": -1},
        }
        session = ClientSession(
            kv,
            meta,
            make_server_callbacks(),
            ConnectionType.CLIENT,
            None,
            None,
        )
        callbacks = session.handler_callbacks()

        await _message_handler(
            [b"MULTI"],
            kv,
            meta,
            {},
            session.client_id,
            time.time(),
            callbacks,
            0,
        )
        await _message_handler(
            [b"SET", b"a", b"new-a"],
            kv,
            meta,
            {},
            session.client_id,
            time.time(),
            callbacks,
            0,
        )
        exec_task = asyncio.create_task(
            _message_handler(
                [b"EXEC"],
                kv,
                meta,
                {},
                session.client_id,
                time.time(),
                callbacks,
                0,
            )
        )

        await asyncio.wait_for(entered_transaction_set.wait(), timeout=0.5)
        await _message_handler(
            [b"SET", b"b", b"new-b"],
            kv,
            meta,
            {},
            "other-client",
            time.time(),
            make_callbacks(),
            0,
        )
        release_transaction_set.set()
        await exec_task

        self.assertEqual(kv[b"a"]["value"], b"new-a")
        self.assertEqual(kv[b"b"]["value"], b"new-b")

    async def test_aborted_transaction_does_not_mutate_live_list(self):
        meta = make_meta()
        kv = {
            b"watched": {"_kind": "string", "value": b"old", "ttl": -1},
            b"queue": [b"existing"],
        }
        session = ClientSession(
            kv,
            meta,
            make_server_callbacks(),
            ConnectionType.CLIENT,
            None,
            None,
        )
        callbacks = session.handler_callbacks()

        await _message_handler(
            [b"WATCH", b"watched"],
            kv,
            meta,
            {},
            session.client_id,
            time.time(),
            callbacks,
            0,
        )
        await _message_handler(
            [b"SET", b"watched", b"new"],
            kv,
            meta,
            {},
            "other-client",
            time.time(),
            make_callbacks(),
            0,
        )
        await _message_handler(
            [b"MULTI"],
            kv,
            meta,
            {},
            session.client_id,
            time.time(),
            callbacks,
            0,
        )
        await _message_handler(
            [b"RPUSH", b"queue", b"queued"],
            kv,
            meta,
            {},
            session.client_id,
            time.time(),
            callbacks,
            0,
        )

        response = await _message_handler(
            [b"EXEC"],
            kv,
            meta,
            {},
            session.client_id,
            time.time(),
            callbacks,
            0,
        )

        self.assertEqual(response, b"*-1\r\n")
        self.assertEqual(kv[b"queue"], [b"existing"])
