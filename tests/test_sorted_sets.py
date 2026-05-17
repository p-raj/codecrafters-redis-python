import unittest

from app.cmd.sorted_sets import zadd, zrange, zrank


class SortedSetTests(unittest.IsolatedAsyncioTestCase):
    async def test_zrange_orders_members_by_numeric_score(self):
        kv = {}

        await zadd([b"ZADD", b"orange", b"63.29317273693866", b"apple"], kv)
        await zadd([b"ZADD", b"orange", b"7.876344868227571", b"banana"], kv)
        await zadd([b"ZADD", b"orange", b"98.81487979685309", b"grape"], kv)
        await zadd([b"ZADD", b"orange", b"98.81487979685309", b"mango"], kv)

        _, members = await zrange([b"ZRANGE", b"orange", b"0", b"1"], kv)

        self.assertEqual(members, [b"banana", b"apple"])

    async def test_zrange_uses_member_name_to_break_score_ties(self):
        kv = {}

        await zadd([b"ZADD", b"letters", b"1", b"b"], kv)
        await zadd([b"ZADD", b"letters", b"1", b"a"], kv)

        _, members = await zrange([b"ZRANGE", b"letters", b"0", b"-1"], kv)

        self.assertEqual(members, [b"a", b"b"])

    async def test_zrank_uses_same_order_as_zrange(self):
        kv = {}

        await zadd([b"ZADD", b"scores", b"10", b"later"], kv)
        await zadd([b"ZADD", b"scores", b"2", b"first"], kv)

        _, rank = await zrank([b"ZRANK", b"scores", b"later"], kv)

        self.assertEqual(rank, 1)
