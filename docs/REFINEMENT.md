# Independent refinement report - December 23, 2026

## Provenance and changes

The original implementation was AI-assisted and subsequently independently audited and refined.
The private development history is retained separately; this source snapshot is prepared for publication review.

- Convert JSON-decoder RecursionError into a controlled validation error at the
  shared receive boundary, covering inbound requests and received peer replies.
- Add parser regression and real-process regression requiring the exact validation
  error, continued node health, and subsequent successful PUT/GET.
- Add two repeated-failover stress tests with eight concurrent clients, three
  rounds of 32 distinct writes and readbacks per cluster, two leader crashes,
  final readback of all 96 keys, and comparison of every committed durable log.
- Add failover stage diagnostic. Preserve the original Raft algorithm, client
  retry policy, timers, storage engine, and zero dependencies.

## Windows verification

Windows 11 (10.0.26300), Python 3.12.0 (64-bit), SQLite 3.42.0.
Original audited baseline: 36/36 tests in 42.042 seconds.
Refinement: 40/40 tests in 72.746 seconds; targeted JSON regressions 2/2 in
1.735 seconds. A preliminary test used an insufficient nesting depth to reliably
trigger the decoder limit on Python 3.12: 39/40 passed. The test input was increased
and the exact error asserted in the real-node test; the complete corrected suite
then passed. Machine-specific home path prefixes are redacted in the packaged
test log. The failed preliminary run is not represented as a passing run.

Across the two new stress tests: 192 distinct writes, 192 immediate readbacks,
192 final readbacks, four deliberate leader crashes, additional recovery reads,
and eight node durable-prefix comparisons against each cluster's reference.
The tests are bounded scenarios, not a long-duration soak test or formal proof.
The live demo also passed (PUT, GET, crash, re-election, GET, catch-up, DELETE).

Evidence: [WINDOWS_REFINEMENT_TESTS.txt](WINDOWS_REFINEMENT_TESTS.txt) and
[WINDOWS_REFINEMENT_DEMO.txt](WINDOWS_REFINEMENT_DEMO.txt).

## Original Windows baseline benchmark

100 operations per main workload, eight concurrent clients, two trials per size;
64-character values, loopback TCP, SQLite WAL FULL, same original benchmark script.
All latencies in milliseconds. These numbers were recorded on original commit
407d3ed before refining, not a new throughput benchmark of the refined build.

| Nodes | Trial | PUT p50 ms | GET p50 ms | Concurrent PUT/s | Crash-to-read ms |
|---:|---:|---:|---:|---:|---:|
| 3 | 1 | 43.67 | 44.91 | 150.10 | 3572.61 |
| 5 | 1 | 42.16 | 44.64 | 151.78 | 3520.99 |
| 3 | 2 | 46.37 | 41.94 | 167.58 | 4568.62 |
| 5 | 2 | 46.41 | 46.25 | 153.85 | 3565.75 |

Raw observations with all percentiles: [WINDOWS_BASELINE_BENCHMARK.json](WINDOWS_BASELINE_BENCHMARK.json).
Windows per-node CPU and RSS were not measured by the Linux-specific resource code.

## Refined build: failover diagnostic (four trials)

Run python -m benchmarks.failover --repeats 2. Independent concurrent probes begin
after killing the old leader; all three observations are timed from immediately
before the kill. Healthy-only polling knows which node was deliberately killed.
All-node polling uses the unchanged test harness, and cached-client reads use
the unchanged client retry logic. Dead endpoint probe duration starts at its own
invocation. Measurements include event-loop scheduling and polling delay.

| Nodes | Trial | Kill ms | Healthy leader seen ms | All-status leader seen ms | Cached client read ms | Dead status ms |
|---:|---:|---:|---:|---:|---:|---:|
| 3 | 1 | 19.33 | 421.06 | 2488.81 | 1111.13 | 1208.66 |
| 3 | 2 | 11.44 | 524.89 | 2456.26 | 1072.75 | 1181.27 |
| 5 | 1 | 22.24 | 530.07 | 2447.31 | 2118.20 | 1178.89 |
| 5 | 2 | 9.92 | 469.46 | 2448.09 | 1114.89 | 1178.16 |

The dead endpoint consistently timed out at approximately 1.18 seconds per probe.
Healthy-only observations took 0.42-0.53 seconds; all-status observations took
2.45-2.49 seconds. This confirms the original status polling waited for dead
endpoints, contributing substantial measurement overhead; client retries add
additional latency. The probes are concurrent, not additive. The original
benchmark performs discovery then a read sequentially, so its total is not
directly comparable to the concurrent diagnostic. No timing change was made
to the protocol or production client and no speedup is claimed. A future
optimization could investigate separately bounded connect timeouts and
progressive discovery, subject to new correctness/availability tests.

Raw results: [WINDOWS_FAILOVER_DIAGNOSTICS.json](WINDOWS_FAILOVER_DIAGNOSTICS.json).

## Remaining limitations and release status

Core local educational/portfolio baseline passes the independent Windows suite.
Fixed membership, logged reads, unbounded logs and deduplication, no compaction,
no TLS/auth, no Byzantine or disk-loss recovery, no formal verification.
Recursion conversion is not general DoS protection. No WAN testing, power loss,
long soak tests, Windows resource measurements or refined throughput rerun.
Graceful interactive Ctrl+C on Windows was not independently exercised.
See [LIMITATIONS.md](LIMITATIONS.md).

## Publication snapshot verification

All 40 tests passed again in 75.503 seconds on Windows 11/Python 3.12.0.
See [PUBLICATION_TESTS.txt](PUBLICATION_TESTS.txt). The 28 tracked runtime, test,
benchmark, script and configuration Git blobs match the privately refined version.
Cross-platform GitHub Actions configuration is included, but hosted CI has not yet run.
No public remote is configured.
