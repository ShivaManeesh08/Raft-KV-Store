# Measured benchmark results

**Historical Linux benchmark:** For the independent Windows audit of the original commit, see [WINDOWS_BASELINE_BENCHMARK.json](WINDOWS_BASELINE_BENCHMARK.json). For the refined build's failover diagnostics, see [REFINEMENT.md](REFINEMENT.md) and [WINDOWS_FAILOVER_DIAGNOSTICS.json](WINDOWS_FAILOVER_DIAGNOSTICS.json). The diagnostics are a different workload and must not be treated as a throughput comparison.

Run: December 22, 2026. Cloud Linux loopback, Python 3.12.16; not the user's Windows laptop.
Platform: `Linux-6.18.64-x86_64-with-glibc2.41`. Reported logical CPU count: 9; shared host, not reserved CPU capacity.

Command:

```text
python -m benchmarks.run --operations 100 --parallel 8 --repeats 2
```

Local TCP, SQLite WAL FULL, 40ms heartbeat, 350–700ms election, 64-character writes. GETs logged. Replication completion is polled via status at 50ms cadence; startup includes process creation; failover includes kill/wait and status polling. Resource samples are point-in-time; killed leader's resource totals excluded. Percentiles use nearest rank; results are not laptop or production estimates.

100 completed serial writes, 100 serial logged reads, and 100 concurrent writes per trial.
Two trials per size, 20 all-node replication observations per trial. Report each trial rather than silently selecting the best.
The 100-sample p99 is an order statistic with limited stability, not a tail-latency guarantee.

## End-to-end operation latency (ms)

| Nodes | Trial | Operation | N | p50 | p95 | p99 | Mean |
|---:|---:|---|---:|---:|---:|---:|---:|
| 3 | 1 | PUT serial | 100 | 43.70 | 52.39 | 57.84 | 39.91 |
| 3 | 1 | GET serial | 100 | 43.45 | 53.01 | 66.05 | 38.20 |
| 3 | 1 | PUT concurrent | 100 | 19.48 | 32.54 | 33.47 | 22.05 |
| 3 | 1 | All nodes observed | 20 | 93.04 | 113.97 | 115.99 | 93.74 |
| 5 | 1 | PUT serial | 100 | 44.11 | 97.45 | 123.41 | 47.34 |
| 5 | 1 | GET serial | 100 | 43.98 | 52.79 | 79.89 | 40.15 |
| 5 | 1 | PUT concurrent | 100 | 40.82 | 61.77 | 62.57 | 38.35 |
| 5 | 1 | All nodes observed | 20 | 91.08 | 107.72 | 156.01 | 91.77 |
| 3 | 2 | PUT serial | 100 | 46.35 | 81.35 | 106.88 | 52.25 |
| 3 | 2 | GET serial | 100 | 43.74 | 142.84 | 197.19 | 55.85 |
| 3 | 2 | PUT concurrent | 100 | 43.83 | 59.70 | 64.11 | 40.63 |
| 3 | 2 | All nodes observed | 20 | 142.49 | 360.55 | 602.10 | 201.50 |
| 5 | 2 | PUT serial | 100 | 44.55 | 120.93 | 150.17 | 51.10 |
| 5 | 2 | GET serial | 100 | 46.07 | 74.38 | 99.58 | 48.44 |
| 5 | 2 | PUT concurrent | 100 | 47.32 | 70.53 | 71.14 | 46.89 |
| 5 | 2 | All nodes observed | 20 | 99.37 | 140.77 | 340.62 | 116.47 |

## Throughput and failover

| Nodes | Trial | Serial PUT/s | Serial GET/s | Concurrent PUT/s | Start to leader (ms) | Crash to new leader (ms) | Crash to successful read (ms) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | 1 | 25.1 | 26.2 | 344.4 | 776.4 | 434.3 | 608.6 |
| 5 | 1 | 21.1 | 24.9 | 196.4 | 844.0 | 559.4 | 692.6 |
| 3 | 2 | 19.1 | 17.9 | 179.6 | 766.8 | 820.3 | 1016.8 |
| 5 | 2 | 19.6 | 20.6 | 161.0 | 1890.1 | 407.6 | 533.7 |

## Resource observations

| Nodes | Trial | RSS range across live nodes (MiB) | CPU seconds summed over live processes |
|---:|---:|---:|---:|
| 3 | 1 | 20.57–20.77 | 2.61 |
| 5 | 1 | 20.57–20.79 | 6.02 |
| 3 | 2 | 20.57–20.79 | 11.43 |
| 5 | 2 | 20.57–20.79 | 16.03 |

## Interpretation

- Serial operation medians are close to the chosen heartbeat interval. Logged reads incur the same quorum path as writes; this is deliberate for correctness.
- Concurrent throughput differs between trials, reflecting batching, scheduling and shared-host load. Five-node tests incur additional replication work and require a quorum of three. Two trials cannot establish universal scaling behavior.
- All-node latency includes client submission/acknowledgment plus polling delay; it is not a wire-only RTT.
- Failover recovery includes OS process termination, election, status polling and one successful logged read. Timings vary with randomized election deadlines and CPU contention.
- RSS snapshots are not peaks; cumulative CPU seconds omit the killed generation of the old leader. Child CPU snapshots are not utilization percentages.
- No claim about Windows throughput, real WAN behavior, large values, long-running compaction, or production workloads.

Raw results: [BENCHMARK_RESULTS.json](BENCHMARK_RESULTS.json). Preliminary exploratory results are not used in the table.
