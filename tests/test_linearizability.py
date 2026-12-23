import asyncio
from time import monotonic_ns
import unittest

from raftkv.client import Client
from tests.cluster_harness import Cluster
from tests.linearizability import Operation, witness


class OracleTests(unittest.TestCase):
    def test_impossible_completed_read(self):
        history=[Operation("put","new",0,1),Operation("get",None,2,3,"old",True)]
        self.assertIsNone(witness(history,"old"))

    def test_overlapping_read_before_put_is_possible(self):
        history=[Operation("put","new",0,5),Operation("get",None,1,3,"old",True)]
        self.assertEqual(witness(history,"old"),[1,0])

    def test_delete_found_observation_constrains_order(self):
        history=[Operation("delete",None,1,3,None,False),Operation("get",None,4,5,None,False)]
        self.assertIsNone(witness(history,"old"))

    def test_empty_history(self):
        self.assertEqual(witness([]),[])


class RealHistoryTests(unittest.IsolatedAsyncioTestCase):
    async def test_concurrent_completed_histories_across_leader_change(self):
        c=Cluster(3)
        self.addCleanup(c.close)
        c.start()
        leader=await c.leader()
        await c.client.put("shared","initial")
        await c.converged()
        async def one(op,value=None):
            cli=Client(c.config)
            started=monotonic_ns()
            if op=="put":
                r=await cli.put("shared",value)
            elif op=="delete":
                r=await cli.delete("shared")
            else:
                r=await cli.get("shared")
            returned=monotonic_ns()
            self.assertTrue(r.ok)
            return Operation(op,value,started,returned,r.value,r.found)

        # Both overlapping and strict real-time orders. No timed-out commands.
        history=list(await asyncio.gather(one("put","a"),one("get"),one("delete"),one("put","b"),one("get")))
        c.kill(leader)
        await c.leader(set(c.members)-{leader})
        history.extend(await asyncio.gather(one("get"),one("put","c"),one("delete"),one("get")))
        history.append(await one("get"))
        self.assertIsNotNone(witness(history,"initial"),f"nonlinearizable completed history: {history}")
        c.start(leader)
        await c.converged()
