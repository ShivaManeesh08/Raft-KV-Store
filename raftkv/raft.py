"""Synchronous Raft event machine, derived from Figure 2 of the extended Raft paper."""
from random import Random
from typing import Literal
from .model import Append, AppendReply, Command, Entry, Result, StateMachine, Vote, VoteReply
from .storage import Storage, StorageError

Role = Literal["follower", "candidate", "leader"]


class NotLeader(RuntimeError):
    def __init__(self, leader: str | None):
        super().__init__("not leader")
        self.leader = leader


class Raft:
    def __init__(self, node_id: str, members: tuple[str, ...], storage: Storage,
                 now: float = 0, election_min: float = .35, election_max: float = .7,
                 rng: Random | None = None, batch: int = 32):
        if (len(members) not in (3, 5) or len(set(members)) != len(members)
                or node_id not in members or not 0 < election_min < election_max or batch < 1):
            raise ValueError("invalid fixed cluster or timers")
        self.node_id, self.members, self.storage = node_id, members, storage
        self.peers = tuple(p for p in members if p != node_id)
        self.majority = len(members) // 2 + 1
        self.election_min, self.election_max = election_min, election_max
        self.rng, self.batch = rng or Random(), batch
        self.term, self.voted_for, self.commit_index, self.log = storage.load()
        if self.voted_for is not None and self.voted_for not in members:
            raise StorageError("vote outside fixed membership")
        self.role: Role = "follower"
        self.leader: str | None = None
        self.votes: set[str] = set()
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self.state = StateMachine()
        self.last_applied = 0
        self.results: dict[int, Result] = {}
        self._apply()
        self._reset(now)

    @property
    def last_index(self) -> int:
        return len(self.log)

    def log_term(self, index: int) -> int:
        return 0 if index == 0 else self.log[index-1].term

    def _reset(self, now: float) -> None:
        self.deadline = now + self.rng.uniform(self.election_min, self.election_max)

    def _apply(self) -> None:
        while self.last_applied < self.commit_index:
            idx = self.last_applied + 1
            self.results[idx] = self.state.apply(self.log[idx-1].command)
            self.last_applied = idx

    def _follower(self, term: int, now: float, leader: str | None = None) -> None:
        if term < self.term:
            raise ValueError("term regression")
        if term > self.term:
            self.storage.term_vote(term, None)
            self.term, self.voted_for = term, None
        self.role, self.leader = "follower", leader
        self.votes.clear()
        self.next_index.clear()
        self.match_index.clear()
        self._reset(now)

    def tick(self, now: float) -> None:
        if self.role != "leader" and now >= self.deadline:
            new = self.term + 1
            self.storage.term_vote(new, self.node_id)
            self.term, self.voted_for = new, self.node_id
            self.role, self.leader = "candidate", None
            self.votes = {self.node_id}
            self._reset(now)

    def _become_leader(self) -> None:
        self.role, self.leader = "leader", self.node_id
        self.next_index = {p: self.last_index + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        # Establish a current-term commit even when there are no client writes.
        self._append_local(Command("noop"))

    def _append_local(self, command: Command) -> int:
        entry = Entry(self.term, command)
        self.storage.change_log(self.last_index, [entry], self.commit_index)
        self.log.append(entry)
        return self.last_index

    def propose(self, command: Command) -> tuple[int, Entry]:
        if self.role != "leader":
            raise NotLeader(self.leader)
        if command.op == "noop":
            raise ValueError("no-op is internal")
        idx = self._append_local(command)
        return idx, self.log[idx-1]

    def result(self, index: int, entry: Entry) -> Result | None:
        # Index may have been overwritten after stepdown. Never acknowledge that attempt.
        if 0 < index <= self.last_applied and self.log[index-1] == entry:
            return self.results[index]
        return None

    def outbound(self, peer: str) -> Vote | Append | None:
        if peer not in self.peers:
            raise ValueError("unknown peer")
        if self.role == "candidate":
            return Vote(self.term, self.node_id, self.last_index, self.log_term(self.last_index))
        if self.role == "leader":
            prev = self.next_index[peer] - 1
            return Append(self.term, self.node_id, prev, self.log_term(prev),
                          tuple(self.log[prev: prev+self.batch]), self.commit_index)
        return None

    def on_vote(self, req: Vote, now: float) -> VoteReply:
        if (req.sender not in self.peers or req.term < 1 or req.last_index < 0
                or req.last_term < 0 or req.last_term > req.term
                or (req.last_index == 0) != (req.last_term == 0)):
            raise ValueError("invalid vote request")
        if req.term > self.term:
            self._follower(req.term, now)
        granted = (req.term == self.term and self.voted_for in (None, req.sender) and
                   (req.last_term, req.last_index) >= (self.log_term(self.last_index), self.last_index))
        if granted:
            if self.voted_for != req.sender:
                self.storage.term_vote(self.term, req.sender)
                self.voted_for = req.sender
            self._reset(now)
        return VoteReply(self.term, granted)

    def on_append(self, req: Append, now: float) -> AppendReply:
        if (req.sender not in self.peers or req.term < 1 or req.prev_index < 0
                or req.prev_term < 0 or req.prev_term > req.term or req.leader_commit < 0
                or (req.prev_index == 0) != (req.prev_term == 0)
                or len(req.entries) > self.batch):
            raise ValueError("invalid append request")
        terms = [req.prev_term] + [e.term for e in req.entries]
        if terms != sorted(terms) or terms[-1] > req.term:
            raise ValueError("invalid entry terms")
        if req.term < self.term:
            return AppendReply(self.term, False, next_hint=self.last_index+1)
        if req.term > self.term or self.role != "follower":
            self._follower(req.term, now, req.sender)
        else:
            self.leader = req.sender
            self._reset(now)
        # Even an empty heartbeat must match its predecessor.
        if req.prev_index > self.last_index:
            return AppendReply(self.term, False, next_hint=self.last_index+1)
        if self.log_term(req.prev_index) != req.prev_term:
            conflict_term = self.log_term(req.prev_index)
            first = req.prev_index
            while first > 1 and self.log_term(first-1) == conflict_term:
                first -= 1
            return AppendReply(self.term, False, next_hint=first)
        # Remove a suffix only at the FIRST conflicting new entry. An old or
        # empty request never deletes an otherwise matching follower suffix.
        keep = req.prev_index
        remaining: tuple[Entry, ...] = ()
        for offset, incoming in enumerate(req.entries):
            idx = req.prev_index + offset + 1
            if idx > self.last_index or self.log_term(idx) != incoming.term:
                remaining = req.entries[offset:]
                break
            if self.log[idx-1] != incoming:
                raise StorageError("same index/term with different command: safety violation")
            keep = idx
        matched = req.prev_index + len(req.entries)
        commit = max(self.commit_index, min(req.leader_commit, matched))
        if remaining:
            self.storage.change_log(keep, remaining, commit)
            self.log[keep:] = remaining
        elif commit > self.commit_index:
            self.storage.change_log(self.last_index, (), commit)
        self.commit_index = commit
        self._apply()
        return AppendReply(self.term, True, match_index=matched)

    def on_reply(self, peer: str, request: Vote | Append, reply: VoteReply | AppendReply,
                 now: float) -> None:
        if peer not in self.peers or request.sender != self.node_id:
            raise ValueError("invalid response context")
        # Higher terms from even obsolete requests must be observed.
        if reply.term > self.term:
            self._follower(reply.term, now)
            return
        if request.term != self.term or reply.term != self.term:
            return
        if isinstance(request, Vote) and isinstance(reply, VoteReply):
            if self.role == "candidate" and reply.granted:
                self.votes.add(peer)
                if len(self.votes) >= self.majority:
                    self._become_leader()
            return
        if not isinstance(request, Append) or not isinstance(reply, AppendReply):
            raise ValueError("RPC type mismatch")
        if self.role != "leader":
            return
        if reply.success:
            expected = request.prev_index + len(request.entries)
            if reply.match_index != expected or not 0 <= expected <= self.last_index:
                raise ValueError("invalid match response")
            self.match_index[peer] = max(self.match_index[peer], expected)
            self.next_index[peer] = max(self.next_index[peer], expected+1)
            self._advance_commit()
        elif self.next_index[peer] == request.prev_index+1:
            # Never let delayed failures invalidate known successful replication.
            self.next_index[peer] = max(self.match_index[peer]+1, min(request.prev_index, reply.next_hint))

    def _advance_commit(self) -> None:
        # Only commit by counting replicas for a current-term entry.
        counts = sorted([self.last_index, *self.match_index.values()], reverse=True)
        candidate = counts[self.majority-1]
        if candidate > self.commit_index and self.log_term(candidate) == self.term:
            self.storage.change_log(self.last_index, (), candidate)
            self.commit_index = candidate
            self._apply()

    def status(self) -> dict:
        return {"node": self.node_id, "role": self.role, "term": self.term, "leader": self.leader,
                "commit_index": self.commit_index, "last_applied": self.last_applied,
                "last_index": self.last_index}
