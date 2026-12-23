# Correctness verification

**Historical development evidence:** The original Linux suite is described below. See [REFINEMENT.md](REFINEMENT.md) and [WINDOWS_REFINEMENT_TESTS.txt](WINDOWS_REFINEMENT_TESTS.txt) for the subsequent Windows run, including two JSON regressions and two repeated-failover stress tests.

From the project root with Python 3.12:

```text
python -m unittest discover -v
python -m unittest tests.test_core -v
python -m unittest tests.test_adversarial -v
python -m unittest tests.test_wire -v
python -m unittest tests.test_process -v
python -m unittest tests.test_linearizability -v
python -m unittest tests.test_cli -v
python -m scripts.demo
```

These commands work without external dependencies. The tests use temporary directories,
ephemeral loopback ports, separate child processes, deterministic virtual time and seeded
pseudorandom schedules. Tests that spawn processes need local loopback networking and
permission to launch Python. No access to personal data, credentials or GitHub
is required.

## What the tests establish (bounded evidence)

| Property / requirement | Evidence |
|---|---|
| Election safety | Simulator records each term's elected leader on every event; duplicate and obsolete votes tested |
| Leader append-only | Simulator checks a leader's log prefix within its term |
| Log matching | Independent pairwise comparison of common equal-term prefix |
| Leader completeness | Simulator checks every newly observed leader for already observed committed entries |
| State machine safety | Committed entry by index compared across all nodes; recovery state convergence checked |
| Current-term majority | Unit test prevents older-term-only advancement, commits via current-term no-op |
| Heartbeats and conflict repair | Unit tests check missing predecessor, delayed/empty append, conflicting suffix |
| Persistence | Replay/identity/single-open/vote regression; killed in-flight SQLite transaction; full cluster restart |
| Minority safety | Actual TCP process blockade; no fresh successful read or write without quorum |
| Crash/failover | Actual process kills, new leader discovery, reads and writes, restarted follower convergence |
| Concurrent clients | Concurrent distinct operations in 5-node cluster; same-key completed history checked by independent bounded exhaustive oracle |
| Duplicate IDs | Exact original result on retry, conflicts rejected; replay and process recovery |
| Wire robustness | Duplicate fields/nonfinite numeric rejection, identity/fingerprint fences, worst-case maximum batch |
| CLI and configuration | Subprocess commands, invalid request rejection, default-disabled fault control |
| Randomized network faults | Seeded drops, delays, duplicates, reorder, repeated partitions, crash/restart followed by healing |

A 12-seed test mixes crashes and partitions, in addition to five separate seeded
drop/duplicate/reorder scenarios. The virtual-time oracle uses the same production
core, not alternate consensus logic. The linearizability checker reconstructs a
possible legal sequential history for small **completed** histories respecting
real-time order; separate minority tests verify unknown outcome rather than pretending
timed-out operations never happened. It is not a model checker proving all possible
histories. Never infer system correctness beyond the tested assumptions and scenarios.

Test execution logs are in [TEST_RESULTS.txt](TEST_RESULTS.txt). Benchmarks are not tests
of consensus safety. The verified system executes in cloud Linux/Python 3.12; Windows
verification is explicitly pending. Run the commands above on Windows before claiming
platform-specific validation.
