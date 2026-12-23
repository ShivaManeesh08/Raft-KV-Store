import asyncio
from pathlib import Path
from random import Random
import subprocess
import sys
import tempfile
from time import monotonic, sleep
import unittest

from raftkv.config import Address, Config
from raftkv.model import Command, Entry, VoteReply
from raftkv.protocol import encode, receive
from raftkv.raft import Raft
from raftkv.simulation import Simulation
from raftkv.storage import Storage


class FaultRegressionTests(unittest.TestCase):
    def test_duplicate_votes_cannot_create_five_node_majority(self):
        members=("a","b","c","d","e")
        storage=Storage(":memory:","a",members)
        self.addCleanup(storage.close)
        node=Raft("a",members,storage,rng=Random(2))
        node.tick(1)
        req=node.outbound("b")
        for _ in range(8):
            node.on_reply("b",req,VoteReply(req.term,True),1)
        self.assertEqual(node.role,"candidate")
        node.on_reply("c",node.outbound("c"),VoteReply(req.term,True),1)
        self.assertEqual(node.role,"leader")

    def test_old_votes_cannot_elect_new_term(self):
        members=("a","b","c")
        storage=Storage(":memory:","a",members)
        self.addCleanup(storage.close)
        node=Raft("a",members,storage)
        node.tick(1)
        old=node.outbound("b")
        node.tick(2)
        node.on_reply("b",old,VoteReply(old.term,True),2)
        self.assertEqual(node.role,"candidate")

    def test_interrupted_transaction_rolls_back(self):
        # Child opens SQLite through the real adapter, stages a multi-row change
        # without commit, announces that state, then is killed.
        members=("a","b","c")
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/"node.sqlite"
            s=Storage(path,"a",members)
            s.term_vote(1,"a")
            first=Entry(1,Command("put","a","committed","one"))
            s.change_log(0,[first],1)
            s.close()
            code="""import sys,time
from pathlib import Path
from raftkv.storage import Storage
s=Storage(sys.argv[1],"a",("a","b","c"))
s.db.execute("BEGIN")
s.db.execute("UPDATE meta SET term=2, vote='b', committed=2 WHERE id=1")
s.db.execute("INSERT INTO entries VALUES (2,2,?)", ('{"op":"noop","key":"","value":null,"request_id":""}',))
Path(sys.argv[2]).write_text("staged")
time.sleep(60)
"""
            marker=Path(directory)/"staged"
            proc=subprocess.Popen([sys.executable,"-c",code,str(path),str(marker)])
            try:
                deadline=monotonic()+5
                while not marker.exists() and proc.poll() is None and monotonic()<deadline:
                    sleep(.02)
                self.assertTrue(marker.exists(),"child did not stage transaction")
            finally:
                if proc.poll() is None:proc.kill()
                proc.wait(timeout=5)
            s=Storage(path,"a",members)
            try:self.assertEqual(s.load(),(1,"a",1,[first]))
            finally:s.close()

    def test_mixed_random_fault_schedule_preserves_invariants(self):
        for seed in range(12):
            sim=Simulation(size=(3 if seed%2 else 5),seed=seed,loss=.1,duplicates=.2,max_delay=.12)
            try:
                rng=Random(seed)
                for step in range(18):
                    leader=sim.leader()
                    if leader:
                        leader.propose(Command("put",f"k{step}",str(step),f"r{step}"))
                    if rng.random()<.35:
                        p=rng.choice(sim.members)
                        if p in sim.online:sim.crash(p)
                        else:sim.restart(p)
                    if rng.random()<.3:sim.isolate(rng.choice(sim.members))
                    if rng.random()<.4:sim.heal()
                    sim.run(.3)
                for p in sim.members:
                    if p not in sim.online:sim.restart(p)
                sim.heal()
                sim.loss=0
                sim.run(3)
                leader=sim.leader()
                self.assertIsNotNone(leader)
                leader.propose(Command("put","final","done","final"))
                sim.run(2)
                self.assertTrue(all(n.state.values==leader.state.values for n in sim.nodes.values()))
                self.assertTrue(all(n.state.values.get("final")=="done" for n in sim.nodes.values()))
            finally:sim.close()


class ProtocolTests(unittest.IsolatedAsyncioTestCase):
    async def test_duplicate_fields_and_missing_frame_rejected(self):
        for payload in (b'{"kind":"a","kind":"b"}\n',b'{"kind":"a"}'):
            reader=asyncio.StreamReader()
            reader.feed_data(payload)
            reader.feed_eof()
            with self.assertRaises(ValueError):
                await receive(reader)

    async def test_unicode_round_trip(self):
        reader=asyncio.StreamReader()
        reader.feed_data(encode({"key":"नमस्ते","value":"🌱"}))
        reader.feed_eof()
        self.assertEqual(await receive(reader),{"key":"नमस्ते","value":"🌱"})

    async def test_invalid_config(self):
        with self.assertRaises(ValueError):
            Config({"a":Address("127.0.0.1",1234)})
        with self.assertRaises(ValueError):
            Config({p:Address("127.0.0.1",1234) for p in ("a","b","c")})
        with self.assertRaises(ValueError):
            Config({p:Address("127.0.0.1",1234+i) for i,p in enumerate(("a","b","c"))},heartbeat=float("nan"))
