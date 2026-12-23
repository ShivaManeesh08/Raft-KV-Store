import asyncio
import unittest

from raftkv.client import Client
from raftkv.model import Command
from raftkv.protocol import receive, call
from tests.cluster_harness import Cluster


class MultiProcessTests(unittest.IsolatedAsyncioTestCase):
    async def cluster(self,size):
        c=Cluster(size)
        self.addCleanup(c.close)
        c.start()
        try:
            await c.leader()
        except TimeoutError:
            self.fail(c.diagnostics())
        return c

    async def test_nested_json_does_not_stop_nodes(self):
        c=await self.cluster(3)
        depth=10_000
        for node in c.members:
            addr=c.config.nodes[node]
            reader,writer=await asyncio.open_connection(addr.host,addr.port)
            try:
                writer.write(b'{"x":'+b'['*depth+b'0'+b']'*depth+b'}\n')
                await writer.drain()
                reply=await asyncio.wait_for(receive(reader),2)
                self.assertEqual(reply["status"],"error")
                self.assertEqual(reply["error"],"JSON nesting too deep")
                self.assertEqual((await call(addr,{"kind":"status"},2))["status"],"ok")
                self.assertIsNone(c.processes[node].poll())
            finally:
                writer.close()
                await writer.wait_closed()
        self.assertTrue((await c.client.put("after","healthy")).ok)
        self.assertEqual((await c.client.get("after")).value,"healthy")

    async def test_three_nodes_failover_dedup_and_restart(self):
        c=await self.cluster(3)
        cli=c.client
        lead=await c.leader()
        self.assertTrue((await cli.put("x","one","write1")).ok)
        self.assertEqual((await cli.get("x","read1")).value,"one")
        self.assertTrue((await cli.put("x","two","write2")).ok)
        self.assertTrue((await cli.put("x","one","write1")).ok)
        self.assertEqual((await cli.get("x","read1")).value,"one")
        self.assertEqual((await cli.get("x")).value,"two")
        await c.converged()
        c.kill(lead)
        await c.leader(set(c.members)-{lead})
        self.assertEqual((await cli.get("x")).value,"two")
        self.assertTrue((await cli.delete("x")).found)
        c.start(lead)
        await c.converged()
        self.assertFalse((await cli.get("x")).found)
        # Stop every process; recover all durable logs from their original files.
        await c.converged()
        for p in c.members:c.kill(p)
        observed=c.committed_replays()
        first=next(iter(observed.values()))
        self.assertEqual(first[1],{})
        self.assertTrue(all(item==first for item in observed.values()))
        c.start()
        await c.leader()
        self.assertFalse((await cli.get("x")).found)
        self.assertTrue((await cli.put("x","one","write1")).ok)
        self.assertFalse((await cli.get("x")).found)

    async def test_partition_minority_cannot_read_or_write(self):
        c=await self.cluster(3)
        leader=await c.leader()
        await c.client.put("x","initial")
        await c.converged()
        await c.isolate(leader)
        stale_read,stale_write=await asyncio.gather(
            c.direct(leader,Command("get","x",request_id="stale-read")),
            c.direct(leader,Command("put","x","minority","stale-write")))
        self.assertNotEqual(stale_read["status"],"ok")
        self.assertNotEqual(stale_write["status"],"ok")
        fresh=await c.leader(set(c.members)-{leader})
        reply=await c.direct(fresh,Command("put","x","majority","majority-write"))
        self.assertEqual(reply["status"],"ok")
        await c.heal()
        await c.converged()
        self.assertEqual((await c.client.get("x")).value,"majority")

    async def test_five_nodes_concurrent_clients_and_loss_of_majority(self):
        c=await self.cluster(5)
        lead=await c.leader()
        others=[p for p in c.members if p!=lead]
        for p in others[:2]:c.kill(p)
        results=await asyncio.gather(*(Client(c.config).put(f"k{i}",str(i),f"id{i}") for i in range(12)))
        self.assertTrue(all(r.ok for r in results))
        reads=await asyncio.gather(*(Client(c.config).get(f"k{i}") for i in range(12)))
        self.assertEqual([r.value for r in reads],[str(i) for i in range(12)])
        c.kill(others[2])
        reply=await c.direct(lead,Command("put","blocked","no","minority"))
        self.assertNotEqual(reply["status"],"ok")
        for p in others[:3]:c.start(p)
        await c.leader()
        await c.converged()
        # Timeout is not proof of failure: the minority write might now have committed.
        self.assertEqual((await c.client.get("k7")).value,"7")

    async def test_ack_survives_immediate_leader_crash_and_id_conflict(self):
        c=await self.cluster(3)
        old=await c.leader()
        command=Command("put","durable","acknowledged","ack-id")
        # Direct leader response, no convergence wait before SIGKILL.
        reply=await c.direct(old,command)
        self.assertEqual(reply["status"],"ok")
        self.assertTrue(reply["result"]["ok"])
        c.kill(old)
        await c.leader(set(c.members)-{old})
        self.assertEqual((await c.client.get("durable")).value,"acknowledged")
        duplicate=await c.client.execute(command)
        self.assertTrue(duplicate.ok)
        conflict=await c.client.put("durable","different","ack-id")
        self.assertFalse(conflict.ok)
        self.assertEqual(conflict.error,"request_id_conflict")
        self.assertEqual((await c.client.get("durable")).value,"acknowledged")
        c.start(old)
        await c.converged()
        for p in c.members:c.kill(p)
        observed=c.committed_replays()
        first=next(iter(observed.values()))
        self.assertEqual(first[1],{"durable":"acknowledged"})
        self.assertTrue(all(item==first for item in observed.values()))
