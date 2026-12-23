"""Bounded real-process stress regressions; no external dependencies."""
import asyncio
import unittest

from raftkv.client import Client
from tests.cluster_harness import Cluster


class RepeatedFailoverTests(unittest.IsolatedAsyncioTestCase):
    async def exercise(self, size):
        c = Cluster(size)
        self.addCleanup(c.close)
        c.start()
        leader = await c.leader()
        expected = {}
        # Eight concurrent clients, 32 writes per round, two leader crashes.
        for round_id in range(3):
            async def worker(worker_id):
                cli = Client(c.config)
                cli.leader = leader
                for i in range(4):
                    key = f"{round_id}-{worker_id}-{i}"
                    value = f"value-{key}"
                    self.assertTrue((await cli.put(key, value, f"put-{key}")).ok)
                    self.assertEqual((await cli.get(key)).value, value)
                    expected[key] = value
            await asyncio.gather(*(worker(i) for i in range(8)))
            await c.converged()
            if round_id < 2:
                old = leader
                c.kill(old)
                leader = await c.leader(set(c.members)-{old})
                self.assertNotEqual(old, leader)
                self.assertEqual((await c.client.get("0-0-0")).value, "value-0-0-0")
                c.start(old)
                await c.converged()
        # Verify every key after both failovers, then compare all durable logs.
        sem = asyncio.Semaphore(8)
        async def verify(k, v):
            async with sem:
                cli = Client(c.config)
                cli.leader = leader
                self.assertEqual((await cli.get(k)).value, v)
        await asyncio.gather(*(verify(k, v) for k,v in expected.items()))
        await c.converged()
        for p in c.members:
            c.kill(p)
        observed = c.committed_replays()
        first = next(iter(observed.values()))
        self.assertEqual(first[1], expected)
        self.assertTrue(all(item == first for item in observed.values()))
        self.assertEqual(len(expected), 96)

    async def test_three_node_repeated_failover(self):
        await self.exercise(3)

    async def test_five_node_repeated_failover(self):
        await self.exercise(5)
