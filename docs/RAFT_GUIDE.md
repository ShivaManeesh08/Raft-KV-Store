# Raft fundamentals and implementation walkthrough

The purpose of the consensus layer is to choose one common ordered command history,
not merely keep several copies of a dictionary. Each node has a log of entries
(term, command), an integer current term, vote, commit index, and the deterministic
state machine. Log positions are one-based; index 0 has sentinel term 0.

## Election

Initially every process is a follower. A valid leader message resets its randomized
election deadline. If no such message arrives, a node starts a new term, votes for
itself durably and requests votes. A recipient first observes any higher term and
steps down. In each term it grants at most one candidate a vote, and only if the
candidate's last log entry is at least as up to date, comparing (last term, last
index) lexicographically. A three-node leader needs two distinct votes; a five-node
leader needs three. Majority intersection and persistent single voting rule out
two independently elected leaders in the same term under the stated fault model.
A candidate may time out and start a later term.

Code: `Raft.tick`, `Raft.on_vote`, `Raft.on_reply`, `Raft._become_leader`.
Election costs O(n) messages per voting round (n is cluster size). Concurrent
candidates and network delays can cause additional rounds.

## Replication

A leader appends a client command locally and durably. For each peer it tracks the
next index to send and the highest known matching index. AppendEntries checks the
preceding (index, term) even when no new entries are carried. If a follower lacks
that predecessor or has a conflicting term, it rejects. The leader backs up
next-index using a hint and retries. Once the predecessor agrees, entries are
compared in order. Matching entries are retained, the first conflicting uncommitted
entry truncates the suffix atomically, and the replacement entries are persisted.
An old matching heartbeat does not erase later entries. The committed prefix
cannot be removed; an attempted truncation of it is a fatal invariant violation.

Example: leader L has entries [(1,A),(1,B),(3,C)], follower F has [(1,A),(2,X)].
L sending after index 2 with predecessor term 1 receives a conflict response,
backs up to index 1, and sends B and C. F retains A and replaces X if uncommitted.
The next reply confirms the matching suffix.

Code: `Raft.outbound`, `Raft.on_append`, `Raft.on_reply`, `Storage.change_log`.
Replicating a new entry normally uses O(n) messages; catch-up after a long
disconnection is proportional to the missing entries/batches. Finding a conflict
term's first position is linear in that conflicting run. SQLite work and payload
serialization also depend on the suffix and entry sizes.

## Commit and apply

A leader does not acknowledge after its own append. It sorts match indexes,
including itself, to find the largest position present on a majority. It may
advance commit by counting replicas only when that entry belongs to its current
term. A newly elected leader appends a no-op for this reason. Committing that entry
also commits every preceding entry, including valid entries from older terms.
Followers receive leader_commit and advance only through the confirmed matching
prefix. Every newly committed entry is applied in log order after the local commit
index has been persisted. Commit and apply indexes are monotonic.

Code: `Raft._advance_commit`, `Raft._apply`, `Storage.change_log`.
Finding the quorum position is O(n log n) in this implementation; applying k
newly committed entries is O(k) state operations for the bounded strings.

## Successful operations and consistency

Every new GET, PUT and DELETE is an ordered command. A leader waits for that exact
entry to be committed and applied before replying. Conceptually, completion of
each logical operation is linearized at its committed position. A later invocation
must be ordered after operations already completed because every later leader has
the committed prefix. A minority old leader can accept commands into its local
log but cannot newly commit them or return success. The implementation does not
use follower reads or leader leases.

A duplicate ID is not a new logical operation: the first application stores the
command and result; an identical retry returns that original result. If the ID is
reused with different arguments, the state machine returns a deterministic conflict.
An unknown outcome at a timeout can later appear in the committed log, so clients
must retry exactly the same ID/command. This makes retry safety independent of
the client knowing whether the first response was lost.

## Crash recovery

Term and vote are durable before granting a vote; entries are durable before
AppendEntries success. Commit advancement is durable before apply. On restart,
load all durable entries and reconstruct values, deduplication results and applied
index by replaying the committed prefix. Retain uncommitted entries for normal
Raft reconciliation. If the node fails after the commit transaction but before
applying or acknowledging, replay performs the application; if it fails before
the transaction finishes, SQLite recovers the previous consistent transaction.

## Space trade-offs

For L log entries, K live keys, R distinct committed request IDs and n members,
per-node space is O(L + K + R + n), in addition to entry payload sizes and SQLite
overhead. The volatile log and applied-results map are retained intentionally;
deduplication and snapshots are not yet compacted. This is a correctness-oriented
portfolio implementation, not an unlimited storage engine.
