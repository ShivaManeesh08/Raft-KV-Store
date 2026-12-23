# Known limitations and assumptions

- Fixed cluster size/identity (3 or 5); no joint consensus, dynamic membership,
  automatic discovery outside configured endpoints or cluster bootstrapping service.
- Crash-stop/crash-recovery and non-Byzantine message faults, not malicious peers.
  Trusted local networks only; no TLS, credentials, access control, DoS protection
  or multi-tenancy. Configuration fingerprints do not authenticate peer identity.
- Successful logged operations are designed to be linearizable. Finite test histories
  and simulation assertions are evidence, not a formal proof of the implementation.
  Clients must preserve unique request IDs and exact payload across retries.
  Timed-out operations may have committed; a retry resolves outcome.
- Every read and write appends a log entry. The log, operation result map, and dedup
  map grow; no snapshots/compaction, dedup pruning, session expiry or large-dataset
  persistence strategy. Snapshots are optional in the brief and intentionally deferred
  rather than implemented unsafely. Restart replays the committed prefix.
- SQLite FULL/WAL durability assumes functioning local storage and OS/filesystem
  guarantees. Whole-disk loss, filesystem corruption, arbitrary hardware faults and
  backup restoration to obsolete state are not tolerated. Do not manually edit
  persisted logs or run both copies of one member. Stable identities require intact
  data directories; the separate lock file must not be deleted while running.
- The event loop performs synchronous disk transactions. Severe stalls can delay
  heartbeats and hurt liveness. Short default timeouts are for local demonstrations,
  not wide-area networks. Quorum is necessary but not sufficient during arbitrary
  prolonged delays; the system requires eventual timeliness for election/availability.
- Values are bounded strings, not arbitrary large blobs, transactions, conditional
  mutations, ranges or scans. No general service discovery, observability backend,
  UI or hosted deployment.
- A single local SQLite store is not independently replicated aside from the Raft
  protocol. Recovery from interrupted uncommitted transactions has a real kill test;
  power-loss testing and long-term soak tests remain outside scope.
- Windows-compatible design: Python stdlib, portable paths, asyncio TCP, subprocesses,
  no external dependencies, and Unix signal registration avoided on Windows.
  Independent Windows 11/Python 3.12.0 tests were subsequently conducted; see
  [REFINEMENT.md](REFINEMENT.md). Interactive Ctrl+C handling, power interruption,
  and long-duration operation remain outside that verification.
