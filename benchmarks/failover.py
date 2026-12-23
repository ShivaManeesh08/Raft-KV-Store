"""Measure failover stages independently; run python -m benchmarks.failover."""
import argparse
import asyncio
import json
import platform
import sqlite3
import sys
from time import perf_counter

from raftkv.protocol import call
from tests.cluster_harness import Cluster


async def trial(size):
    c = Cluster(size)
    try:
        c.start()
        old = await c.leader()
        assert (await c.client.put("warmup", "one")).ok
        await c.converged()
        assert c.client.leader == old
        start = perf_counter()
        c.kill(old)
        killed = perf_counter()
        live = set(c.members) - {old}

        async def healthy_only():
            deadline = perf_counter() + 10
            async def status(p):
                try:
                    return await call(c.config.nodes[p], {"kind":"status"}, .25)
                except (OSError, TimeoutError, ValueError):
                    return {}
            while perf_counter() < deadline:
                states = await asyncio.gather(*(status(p) for p in sorted(live)))
                if any(s.get("role") == "leader" for s in states):
                    return (perf_counter()-start)*1000
                await asyncio.sleep(.025)
            raise TimeoutError("No live leader observed")

        async def all_nodes():
            await c.leader(live)
            return (perf_counter()-start)*1000

        async def cached_read():
            result = await c.client.get("warmup")
            assert result.ok and result.value == "one"
            return (perf_counter()-start)*1000

        async def dead_probe():
            t = perf_counter()
            try:
                await call(c.config.nodes[old], {"kind":"status"}, c.config.rpc_timeout+1)
            except (OSError, TimeoutError, ValueError) as exc:
                return {"ms":(perf_counter()-t)*1000,"error":type(exc).__name__}
            raise AssertionError("Killed node unexpectedly answered")

        healthy, full, read, dead = await asyncio.gather(
            healthy_only(), all_nodes(), cached_read(), dead_probe())
        c.start(old)
        await c.converged()
        return {"nodes":size,"kill_ms":(killed-start)*1000,
                "healthy_leader_observed_ms":healthy,"all_status_leader_observed_ms":full,
                "cached_client_read_ms":read,"dead_status_probe":dead}
    finally:
        c.close()


async def main(repeats):
    rows = []
    for size in (3,5):
        for number in range(1,repeats+1):
            rows.append({"trial":number,**await trial(size)})
    return {"python":sys.version,"sqlite":sqlite3.sqlite_version,
            "platform":platform.platform(),"results":rows}


if __name__ == "__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--repeats",type=int,default=2)
    args=p.parse_args()
    if args.repeats < 1:
        p.error("repeats must be positive")
    print(json.dumps(asyncio.run(main(args.repeats)),indent=2))
