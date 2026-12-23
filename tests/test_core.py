import tempfile
import unittest
from pathlib import Path
from raftkv.model import Append, AppendReply, Command, Entry, StateMachine, Vote, VoteReply
from raftkv.raft import Raft, NotLeader
from raftkv.storage import Storage, StorageError
from raftkv.simulation import Simulation


class DurableTests(unittest.TestCase):
    def test_replay_and_single_owner(self):
        members = ("a","b","c")
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)/"node.sqlite"
            store = Storage(path, "a", members)
            with self.assertRaises(StorageError):
                Storage(path, "a", members)
            store.term_vote(2,"b")
            entry = Entry(2, Command("put", "x", "1", "r"))
            store.change_log(0, [entry], 1)
            store.close()
            store = Storage(path, "a", members)
            with self.assertRaises(StorageError):
                store.change_log(0, [], 0)
            with self.assertRaises(StorageError):
                store.term_vote(2,"c")
            node = Raft("a",members,store)
            self.assertEqual((node.term,node.voted_for,node.commit_index,node.state.values),
                             (2,"b",1,{"x":"1"}))
            self.assertEqual(node.state.completed["r"][1].ok,True)
            store.close()
            with self.assertRaises(StorageError):
                Storage(path,"b",members)

    def test_state_machine_dedup(self):
        sm = StateMachine()
        cmd = Command("put","x","one","one")
        self.assertTrue(sm.apply(cmd).ok)
        sm.apply(Command("put","x","two","two"))
        self.assertTrue(sm.apply(cmd).ok)
        self.assertEqual(sm.values["x"],"two")
        get = Command("get","x",request_id="read")
        self.assertEqual(sm.apply(get).value,"two")
        sm.apply(Command("delete","x",request_id="del"))
        self.assertEqual(sm.apply(get).value,"two")
        self.assertEqual(sm.apply(Command("put","x","bad","one")).error,"request_id_conflict")
        self.assertFalse(sm.apply(Command("get","x",request_id="new")).found)


class CoreTests(unittest.TestCase):
    def setUp(self):
        self.members=("a","b","c")
        self.store=Storage(":memory:","a",self.members)
        self.addCleanup(self.store.close)
        self.node=Raft("a",self.members,self.store)

    def test_vote_once_per_term_and_restart(self):
        self.assertTrue(self.node.on_vote(Vote(1,"b",0,0),1).granted)
        self.assertTrue(self.node.on_vote(Vote(1,"b",0,0),1).granted)
        self.assertFalse(self.node.on_vote(Vote(1,"c",0,0),1).granted)
        self.node=Raft("a",self.members,self.store)
        self.assertFalse(self.node.on_vote(Vote(1,"c",0,0),2).granted)
        self.assertTrue(self.node.on_vote(Vote(2,"c",0,0),2).granted)

    def test_heartbeat_checks_previous_entry(self):
        reply=self.node.on_append(Append(1,"b",3,1,(),0),1)
        self.assertFalse(reply.success)
        self.assertEqual(reply.next_hint,1)

    def test_stale_vote_and_log_freshness(self):
        self.node.on_append(Append(2,"b",0,0,(Entry(2,Command("noop")),),1),1)
        self.assertFalse(self.node.on_vote(Vote(1,"c",1,1),2).granted)
        self.assertFalse(self.node.on_vote(Vote(3,"c",12,1),2).granted)
        self.assertTrue(self.node.on_vote(Vote(3,"b",1,2),2).granted)

    def test_empty_and_delayed_appends_do_not_truncate(self):
        one=Entry(1,Command("noop"))
        other=Entry(2,Command("put","x","1","r"))
        self.node.on_append(Append(2,"b",0,0,(one,other),1),1)
        self.node.on_append(Append(2,"b",1,1,(),2),2)
        self.assertEqual(self.node.log,[one,other])
        self.assertEqual(self.node.commit_index,1)
        self.node.on_append(Append(2,"b",1,1,(other,),2),3)
        self.assertEqual(self.node.state.values,{"x":"1"})

    def test_conflicting_uncommitted_suffix_replaced(self):
        one=Entry(1,Command("noop"))
        other=Entry(1,Command("put","x","1","r"))
        self.node.on_append(Append(1,"b",0,0,(one,other),1),1)
        replacement=Entry(2,Command("put","x","2","r2"))
        self.node.on_append(Append(2,"c",1,1,(replacement,),2),2)
        self.assertEqual(self.node.log,[one,replacement])
        self.assertEqual(self.node.state.values,{"x":"2"})

    def test_majority_and_duplicate_votes(self):
        self.node.tick(1)
        req=self.node.outbound("b")
        self.node.on_reply("b",req,VoteReply(req.term,True),1)
        self.assertEqual(self.node.role,"leader")
        idx,entry=self.node.propose(Command("put","x","v","r"))
        self.assertIsNone(self.node.result(idx,entry))
        app=self.node.outbound("b")
        self.node.on_reply("b",app,AppendReply(app.term,True,app.prev_index+len(app.entries)),1)
        self.assertTrue(self.node.result(idx,entry).ok)
        self.assertEqual(self.node.commit_index,idx)
        self.node.on_reply("b",app,AppendReply(app.term,False,next_hint=1),1)
        self.assertEqual(self.node.next_index["b"],idx+1)

    def test_higher_response_steps_down(self):
        self.node.tick(1)
        req=self.node.outbound("b")
        self.node.on_reply("b",req,VoteReply(3,False),1)
        self.assertEqual((self.node.role,self.node.term),("follower",3))
        with self.assertRaises(NotLeader):
            self.node.propose(Command("get","x",request_id="r"))

    def test_current_term_rule(self):
        old=Entry(1,Command("put","x","old","r"))
        self.node.on_append(Append(1,"b",0,0,(old,),0),1)
        self.node.tick(2)
        vote=self.node.outbound("b")
        self.node.on_reply("b",vote,VoteReply(2,True),2)
        # Follower confirmed only an older-term entry, not the new no-op.
        self.node.match_index["b"]=1
        self.node._advance_commit()
        self.assertEqual(self.node.commit_index,0)
        app=self.node.outbound("b")
        self.node.on_reply("b",app,AppendReply(2,True,2),2)
        self.assertEqual(self.node.commit_index,2)
        self.assertEqual(self.node.state.values,{"x":"old"})


class SimulationTests(unittest.TestCase):
    def test_partition_and_repair(self):
        sim=Simulation(seed=23)
        self.addCleanup(sim.close)
        sim.run(2)
        first=sim.leader()
        self.assertIsNotNone(first)
        idx,entry=first.propose(Command("put","x","one","r1"))
        sim.run(.8)
        self.assertTrue(first.result(idx,entry).ok)
        sim.isolate(first.node_id)
        idx,entry=first.propose(Command("put","x","two","r2"))
        sim.run(2)
        self.assertIsNone(first.result(idx,entry))
        new=sim.leader(set(sim.members)-{first.node_id})
        self.assertIsNotNone(new)
        idx2,e2=new.propose(Command("put","x","three","r3"))
        sim.run(1)
        self.assertTrue(new.result(idx2,e2).ok)
        sim.heal()
        sim.run(2)
        for n in sim.nodes.values():
            self.assertEqual(n.state.values,{"x":"three"})
        self.assertIsNone(first.result(idx,entry))

    def test_five_nodes_loss_and_recovery(self):
        sim=Simulation(5,seed=12)
        self.addCleanup(sim.close)
        sim.run(2)
        leader=sim.leader()
        self.assertIsNotNone(leader)
        dead=[p for p in sim.members if p!=leader.node_id][:3]
        for p in dead:sim.crash(p)
        idx,e=leader.propose(Command("put","x","v","r"))
        sim.run(1)
        self.assertIsNone(leader.result(idx,e))
        for p in dead:sim.restart(p)
        sim.run(3)
        final=sim.leader()
        self.assertIsNotNone(final)
        final.propose(Command("put","x","v2","r2"))
        sim.run(1)
        self.assertTrue(all(n.state.values.get("x")=="v2" for n in sim.nodes.values()))

    def test_seeded_drop_duplicate_reorder(self):
        for seed in range(5):
            with self.subTest(seed=seed):
                sim=Simulation(seed=seed,loss=.15,duplicates=.25,max_delay=.13)
                try:
                    sim.run(3)
                    leader=sim.leader()
                    self.assertIsNotNone(leader)
                    leader.propose(Command("put","x",str(seed),"r"))
                    sim.run(2)
                    sim.crash(leader.node_id)
                    sim.run(3)
                    sim.restart(leader.node_id)
                    sim.loss=0
                    sim.run(3)
                    self.assertTrue(all(n.state.values.get("x")==str(seed) for n in sim.nodes.values()))
                finally:sim.close()
