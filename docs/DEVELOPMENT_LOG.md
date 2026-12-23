# Development milestones

- Initial design: fixed three/five-node membership, independent Raft state
  machine, synchronous persistent SQLite transitions and deterministic simulation.
- Core implementation: election, replication, commit/apply, conflict repair,
  duplicate request handling and durable recovery.
- Integration: TCP transport, async client, CLI, real process fault tests,
  linearizability checker and benchmarks.
- Original Linux handover: 36 tests passed; full benchmark and demo recorded.
- Independent Windows review: 36 tests passed on the unchanged source.
- Refinement: malformed JSON handling, two parser/node regressions, two
  repeated-failover stress scenarios, and separate failover diagnostics;
  40 tests passed on Windows 11. See [REFINEMENT.md](REFINEMENT.md).
- Publication preparation: private assignment and handover details omitted,
  cross-platform CI configured; no remote execution claimed.

The private development repository and original release remain unchanged.
