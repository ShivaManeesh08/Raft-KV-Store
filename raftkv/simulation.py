"""Deterministic virtual-time driver with a genuinely reorderable message queue."""
from dataclasses import dataclass, field
import heapq
from random import Random

from .model import Append, AppendReply, Vote, VoteReply
from .raft import Raft
from .storage import Storage


@dataclass(order=True)
class Event:
    at: float
    sequence: int
    src: str = field(compare=False)
    dst: str = field(compare=False)
    request: Append | Vote = field(compare=False)
    reply: AppendReply | VoteReply | None = field(default=None, compare=False)


class Simulation:
    def __init__(self, size=3, seed=0, loss=0., duplicates=0., max_delay=.04):
        self.rng = Random(seed)
        self.members = tuple(str(i) for i in range(size))
        self.stores = {p: Storage(":memory:", p, self.members) for p in self.members}
        self.now = 0.
        self.nodes = {p: self._new(p) for p in self.members}
        self.online = set(self.members)
        self.blocked: set[tuple[str, str]] = set()
        self.loss, self.duplicates, self.max_delay = loss, duplicates, max_delay
        self.events: list[Event] = []
        self.seq = 0
        self.elected: dict[int, str] = {}
        self.committed: dict[int, object] = {}
        self.leader_logs: dict[tuple[str, int], tuple] = {}

    def _new(self, p):
        return Raft(p, self.members, self.stores[p], self.now, rng=Random(self.rng.randrange(2**32)))

    def crash(self, p):
        self.online.discard(p)

    def restart(self, p):
        self.nodes[p] = self._new(p)
        self.online.add(p)
        self.assert_safety()

    def isolate(self, p):
        self.blocked |= {(p, q) for q in self.members if q != p}
        self.blocked |= {(q, p) for q in self.members if q != p}

    def heal(self):
        self.blocked.clear()

    def _send(self, src, dst, request, reply=None):
        if self.rng.random() < self.loss or (src, dst) in self.blocked:
            return
        copies = 2 if self.rng.random() < self.duplicates else 1
        for _ in range(copies):
            self.seq += 1
            heapq.heappush(self.events, Event(self.now + self.rng.uniform(.001, self.max_delay),
                                             self.seq, src, dst, request, reply))

    def step(self, dt=.025):
        until = self.now + dt
        while self.events and self.events[0].at <= until:
            e = heapq.heappop(self.events)
            self.now = e.at
            if e.src not in self.online or e.dst not in self.online or (e.src, e.dst) in self.blocked:
                continue
            node = self.nodes[e.dst]
            if e.reply is None:
                reply = node.on_vote(e.request, self.now) if isinstance(e.request, Vote) else node.on_append(e.request, self.now)
                self._send(e.dst, e.src, e.request, reply)
            else:
                node.on_reply(e.src, e.request, e.reply, self.now)
            self.assert_safety()
        self.now = until
        for p in sorted(self.online):
            node = self.nodes[p]
            node.tick(self.now)
            self.assert_safety()
            for q in node.peers:
                request = node.outbound(q)
                if request is not None:
                    self._send(p, q, request)

    def run(self, seconds):
        until = self.now + seconds
        while self.now < until:
            self.step(min(.025, until-self.now))

    def leader(self, eligible=None):
        candidates = self.online if eligible is None else self.online.intersection(eligible)
        leaders = [self.nodes[p] for p in candidates if self.nodes[p].role == "leader"]
        return max(leaders, key=lambda n: n.term) if leaders else None

    def assert_safety(self):
        nodes = list(self.nodes.values())
        for node in nodes:
            assert node.last_applied == node.commit_index <= node.last_index
            if node.role == "leader" and node.node_id in self.online:
                previous = self.elected.get(node.term)
                assert previous in (None, node.node_id), "election safety"
                if previous is None:
                    for idx, value in self.committed.items():
                        assert node.last_index >= idx and node.log[idx-1] == value, "leader completeness"
                self.elected[node.term] = node.node_id
                key = node.node_id, node.term
                prior = self.leader_logs.get(key, ())
                assert tuple(node.log[:len(prior)]) == prior, "leader append-only"
                self.leader_logs[key] = tuple(node.log)
            for idx, entry in enumerate(node.log[:node.commit_index], 1):
                assert self.committed.setdefault(idx, entry) == entry, "state machine safety"
        for i, a in enumerate(nodes):
            for b in nodes[i+1:]:
                # Checking the largest common index with equal term checks
                # its entire prefix, implying every earlier such check.
                for j in range(min(a.last_index,b.last_index)-1,-1,-1):
                    if a.log[j].term == b.log[j].term:
                        assert a.log[:j+1] == b.log[:j+1], "log matching"
                        break

    def close(self):
        for store in self.stores.values():
            store.close()
