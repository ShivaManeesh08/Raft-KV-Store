# Distributed Key-Value Store — Raft Consensus

A dependency-free Python 3.12 distributed key-value store, implementing Raft from first principles rather than using a consensus library. Intended for technical review and learning; not production-ready.

- Three- and five-node independent TCP clusters
- Persistent log, majority replication, and leader failover
- Linearizable fresh GET/PUT/DELETE design with request deduplication
- 40 automated tests passed on Windows 11 / Python 3.12.0; 36 passed on the original Linux baseline
- No third-party Python dependencies

Development was AI-assisted, with independent verification and refinement. This public-facing snapshot is separate from the private development history.

## Verification and performance

See [REFINEMENT.md](docs/REFINEMENT.md) for the current audit, regression tests, stress tests,
Windows measurements and remaining limitations. Original Linux results are preserved as historical evidence.
To investigate failover timing separately, run `python -m benchmarks.failover --repeats 2`.

## Quick start (Windows 11 / PowerShell)

Prerequisites: Python 3.12 (64 bit), a terminal, and the extracted project directory. No third-party packages, GPU, cloud account or Docker required. VS Code is optional.

1. Open the extracted project folder in VS Code. Open a terminal from that folder.
2. Check Python:
   ```powershell
   python --version
   ```
   If Windows only recognizes the Python launcher, substitute `py -3.12` for `python`. A virtual environment is optional because the dependency list is empty.
3. Run the complete test suite:
   ```powershell
   python -m unittest discover -v
   ```
4. Run the automatic three-process failover demo:
   ```powershell
   python -m scripts.demo
   ```
   The demo starts three local independent processes, writes and reads a value, kills the leader, finds a replacement, verifies the value, restarts the old leader and checks catch-up, then deletes the value. It cleans up its temporary data. Keep the terminal open until it finishes.

### Start a three-node cluster manually

Open three terminals in this folder, and run one command in each. Each node must have its own data directory.

```powershell
# Terminal 1
python -m raftkv --config configs/cluster3.json node --id n1 --data .runtime/cluster3/n1

# Terminal 2
python -m raftkv --config configs/cluster3.json node --id n2 --data .runtime/cluster3/n2

# Terminal 3
python -m raftkv --config configs/cluster3.json node --id n3 --data .runtime/cluster3/n3
```

In a fourth terminal:

```powershell
python -m raftkv --config configs/cluster3.json status
python -m raftkv --config configs/cluster3.json put language Python --request-id write-001
python -m raftkv --config configs/cluster3.json get language
python -m raftkv --config configs/cluster3.json delete language
python -m raftkv --config configs/cluster3.json get language
```

Use a fresh request ID for a new logical operation. The CLI generates one automatically if omitted. A timeout prints the request ID; repeat the **same command with the same ID** to recover its original result safely.

To demonstrate failover, identify the leader using status. Stop its terminal with Ctrl+C, leave a majority running, issue a new GET/PUT, and restart the stopped node using its original command and data directory. Status is diagnostic and may show an isolated old leader in a lower term. An operation must commit before it can succeed. A missing key has `found: false`; a found empty string is distinct.

### Five nodes

Use `configs/cluster5.json` and five separate terminals with IDs n1 through n5 and directories `.runtime/cluster5/n1` ... `.runtime/cluster5/n5`. The first three port numbers overlap the 3-node configuration, so stop the other cluster first or choose a different set of ports. Five members require a majority of three; three members require two.

Stop each interactive process with Ctrl+C. Never delete or reuse a running node's database or lock file. To start a fresh cluster, shut down all nodes and use entirely new data directories. Retain the existing directories to demonstrate durable recovery. Do not change membership in an existing data directory.

Linux/macOS commands are the same (use `python3.12` if needed). The actual verification environment and Windows verification status are in [the test report](docs/TESTING.md).

## Programmatic client

```python
import asyncio
from raftkv.client import Client, UncertainOutcome
from raftkv.config import load_config

async def main():
    client = Client(load_config("configs/cluster3.json"))
    try:
        await client.put("course", "distributed systems", request_id="unique-write-id")
        print(await client.get("course"))
        print(await client.delete("course"))
        print(await client.status())
    except UncertainOutcome as exc:
        # Save the exact operation and this ID before retrying.
        print(exc.request_id)

asyncio.run(main())
```

Keys and values are strings. Each operation returns a typed result with `ok`, optional `value`, `found` and `error`. Repeating a previously committed ID with different arguments returns `request_id_conflict`; a repeated identical ID returns the original result, even for GET. The time during which a client sees a timeout is not sufficient evidence that the operation did not commit.

## Architecture

```mermaid
flowchart TD
    C[Client] -->|TCP JSON| N[Node event loop]
    N --> R[Raft core]
    R --> D[(SQLite durable term vote log commit)]
    R --> S[Deterministic KV + dedup state]
    N <-->|RequestVote / AppendEntries| P[Other independent nodes]
    SIM[Virtual-time fault simulator] --> R
```

- **Consensus:** followers, candidates, randomized election, terms, majority vote, heartbeats, log replication and conflict repair. Leaders advance commitment only for a current-term entry replicated on a majority.
- **Durability:** SQLite WAL and FULL synchronization; term/vote/log and commit persisted before response; replay committed prefix on restart.
- **Consistency:** successful fresh reads, writes and deletes are ordered in the same committed Raft log. No local stale-read API. No clock-based leases.
- **Fault injection:** virtual-time drop, delay, duplication, reordering, process crash and network partitions. Real-process test harness includes opt-in loopback peer blockade.
- **Concurrency:** one asyncio event loop per node; core state transitions are synchronous, with one active outbound RPC per peer. Concurrent client operations wait without holding a mutable state lock.

Original reference: Ongaro and Ousterhout, [In Search of an Understandable Consensus Algorithm (extended)](https://web.stanford.edu/~ouster/cgi-bin/papers/raft-extended.pdf).
See [algorithm guide](docs/RAFT_GUIDE.md), [architecture and ADRs](docs/ARCHITECTURE.md), [protocol](docs/PROTOCOL.md), [tests](docs/TESTING.md), [limitations](docs/LIMITATIONS.md), [measured benchmark results](docs/BENCHMARKS.md), and [development log](docs/DEVELOPMENT_LOG.md).

## Repository map

| Path | Responsibility |
|---|---|
| raftkv/raft.py | Raft transition engine |
| raftkv/storage.py | SQLite durable storage |
| raftkv/model.py | Commands, messages, and deterministic state machine |
| raftkv/config.py | Fixed cluster settings |
| raftkv/protocol.py | JSON TCP framing and validation |
| raftkv/node.py | Async node runtime |
| raftkv/client.py | Leader-aware async client |
| raftkv/__main__.py | Command-line interface |
| raftkv/simulation.py | Seeded virtual-time faults and safety checks |
| raftkv/logging_utils.py | JSON operational logs |
| tests/ | Unit tests, oracle, and real-process cluster tests |
| configs/ | Three- and five-node examples |
| scripts/demo.py | Reproducible failover demo |
| benchmarks/run.py | Local metrics runner |
| docs/ | Architecture, decisions, result evidence and review instructions |

## Benchmarks

Run from the project root, without the manual cluster running:

```powershell
python -m benchmarks.run --operations 100 --parallel 8 --repeats 2 > results.json
```

The benchmark starts and stops its own local processes and reports measurements of serial write/read latency and throughput, concurrent write latency/throughput, leader start/election and failover recovery, observed all-node commit latency, and resource measurements if available. Test hardware, workload and statistical caveats belong with the results, not in claimed production capacity.

## Security and constraints

Run on trusted localhost only. TCP messages are not authenticated or encrypted. A cluster-configuration fingerprint and peer identity fields detect accidental misconfiguration, **not** adversarial impersonation. Never expose the service publicly. The optional test-only fault endpoint is disabled by default. This is a fixed-membership crash-fault-tolerant design; snapshots/compaction, membership changes, storage loss, unbounded log mitigation and production hardening are outside the baseline. Read the limitations before evaluating the system.
