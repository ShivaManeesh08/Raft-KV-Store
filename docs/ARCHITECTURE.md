# Architecture and design baseline

## Scope and model
A fixed-membership, crash-fault-tolerant, non-Byzantine Raft cluster of three or five independent
Python 3.12 processes. Local trusted networks only; no TLS/authentication, reconfiguration,
log compaction, external coordination or production service claims in the baseline.
The authoritative algorithm is Ongaro and Ousterhout, [extended Raft paper](https://web.stanford.edu/~ouster/cgi-bin/papers/raft-extended.pdf), Figure 2 and sections 5–8.

```mermaid
flowchart LR
  CLI[CLI / client] --> A[Node A]
  CLI --> B[Node B]
  CLI --> C[Node C]
  A <-->|TCP JSON RPC| B
  A <-->|TCP JSON RPC| C
  B <-->|TCP JSON RPC| C
  A --> A1[Raft core -> SQLite WAL -> state machine]
  B --> B1[Raft core -> SQLite WAL -> state machine]
  C --> C1[Raft core -> SQLite WAL -> state machine]
```

## ADR-001: Core/transport boundary
The synchronous core performs atomic event transitions and has no sockets or wall-clock access.
Time is supplied by the caller; randomized election deadlines use an injected PRNG.
A production asyncio adapter serializes transitions in one event loop and performs one
in-flight RPC per peer. The simulator drives exactly the same core with deterministic
virtual time and scheduled messages. No await occurs across a core mutation.
Expired responses are fenced by term and exact request context. Failed appends backtrack
without regressing known match indices. AppendEntries heartbeats check log consistency.

## ADR-002: Durability
SQLite (standard library) with WAL and synchronous=FULL stores term, vote, fixed cluster
identity, indexed entries and committed index. Each logical durable transition is a
transaction, including suffix replacement with commit advancement. Stable writes
finish before success RPCs are produced. A committed prefix is never truncated.
Replay the durable committed prefix from an empty deterministic state machine at restart;
only committed entries are applied. Storage failure is fatal, not an RPC success.
Durability assumes SQLite's documented filesystem guarantees and intact stable storage;
disk loss/corruption and torn-storage hardware behavior are outside the fault model.
Optional snapshots/compaction are deferred until the core correctness gates pass.

## ADR-003: Consistency and duplicate requests
All GET, PUT and DELETE operations are serialized through the replicated log, including
reads. The leader returns success only after the corresponding entry is committed
and applied; a minority cannot acknowledge a fresh read or write. Current-term majority
commit rule and a leader-election no-op establish safe commitment of prior-term entries.
GET is slower and grows the log but avoids lease assumptions or a premature ReadIndex.
Requests carry a globally unique ID; deterministic state caches the original operation
and response. Identical retries return that response (even GET); conflicting reuse yields
an explicit error. Client retries preserve ID. A timeout means outcome unknown, not proof
of failure. No garbage collection of IDs until a future session/compaction protocol.
Diagnostic status is local and not a linearizable read.

## ADR-004: Protocol / processes
Length-bounded newline-delimited UTF-8 JSON over TCP, one request and response per connection.
Peer messages: RequestVote (term, candidate, last index/term), AppendEntries (term,
leader, predecessor index/term, entries, commit). Responses contain term and outcome.
Peer identity verified against static configured membership, not cryptographic.
Localhost bind by default; deployment on untrusted networks is unsupported.
Client uses configured endpoints, status and leader hints, bounded attempt timeouts and retries.
Test-only link blockade is opt-in and not a production API.

## Planned milestones and acceptance gates
1. Core storage + state machine + deterministic Raft transitions; explicit invariant tests.
2. TCP transport, config, process lifecycle, async clients and CLI; 3/5 node smoke tests.
3. Fault simulation and process tests: partition, majority loss, kill/restart, delayed,
   dropped, duplicate and reordered messages; concurrent histories and safety checks.
4. Reproducible benchmarks, review, docs, Windows commands, reproducible source package.
5. Independent review stops development. Report actual environment, measurements and gaps.


## ADR-005: Peer configuration fencing and operational visibility
The TCP adapter checks a deterministic fingerprint of configured member IDs/addresses
and batch size, plus the response's expected peer ID. This reduces accidental
cross-cluster/configuration mix-ups, not malicious traffic. The core remains independent
of wire serialization. JSON structured role-transition logs expose observed facts
without client keys or values. Disk failure stops the node rather than issuing acknowledgments.

## Additional implementation references
- [SQLite WAL](https://www.sqlite.org/wal.html) and [synchronous pragma](https://www.sqlite.org/pragma.html#pragma_synchronous).
  Use local files only and never allow outside writers/checkpointers on an active database.
  A 2026 WAL-reset fix applies to a rare multi-connection write/checkpoint race;
  this design uses one live connection per data file and an independent lifetime lock.
  The verified Linux SQLite runtime was 3.55.0. Prefer a maintained Python 3.12 patch
  release, and report `python -c "import sqlite3; print(sqlite3.sqlite_version)"`.
- [Python 3.12 asyncio streams](https://docs.python.org/3.12/library/asyncio-stream.html) and
  [Windows platform support](https://docs.python.org/3.12/library/asyncio-platforms.html).
  TCP and standard subprocesses are portable; Unix event-loop signal handlers
  are skipped on Windows. The Windows refinement evidence is in [REFINEMENT.md](REFINEMENT.md).
- [Algorithm guide](RAFT_GUIDE.md) explains the specific implementation and basic complexities.
