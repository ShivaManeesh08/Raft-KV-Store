"""Reproducible local TCP benchmark; outputs actual observations as JSON."""
import argparse
import asyncio
import json
import math
import os
import platform
import statistics
import sys
from time import perf_counter, process_time
from tests.cluster_harness import Cluster
from raftkv.client import Client


def distribution(samples):
    s=sorted(samples)
    def percentile(p):return s[max(0,math.ceil(p*len(s))-1)]
    return {"count":len(s),"mean_ms":statistics.mean(s)*1000,
            **{f"p{p}_ms":percentile(p/100)*1000 for p in (50,95,99)}}


async def measure(size,n,parallel):
    c=Cluster(size)
    try:
        started=perf_counter()
        c.start()
        leader=await c.leader()
        election=perf_counter()-started
        client=c.client
        await client.put("warmup","one")
        await c.converged()
        writes=[]
        reads=[]
        for i in range(n):
            start=perf_counter()
            r=await client.put(f"serial-{i}","x"*64)
            if not r.ok:raise RuntimeError(r)
            writes.append(perf_counter()-start)
        for i in range(n):
            start=perf_counter()
            r=await client.get(f"serial-{i}")
            if r.value!="x"*64:raise RuntimeError(r)
            reads.append(perf_counter()-start)
        sem=asyncio.Semaphore(parallel)
        async def operation(i):
            async with sem:
                cli=Client(c.config)
                cli.leader=leader
                start=perf_counter()
                r=await cli.put(f"concurrent-{i}","y"*64)
                if not r.ok:raise RuntimeError(r)
                return perf_counter()-start
        start=perf_counter()
        concurrent=await asyncio.gather(*(operation(i) for i in range(n)))
        throughput=n/(perf_counter()-start)
        # Observe replication to every follower after each acknowledged operation.
        replication=[]
        for i in range(min(n,20)):
            start=perf_counter()
            await client.put(f"replica-{i}","z")
            await c.converged()
            replication.append(perf_counter()-start)
        start=perf_counter()
        c.kill(leader)
        new=await c.leader(set(c.members)-{leader})
        failover_election=perf_counter()-start
        r=await client.get("warmup")
        if r.value!="one":raise RuntimeError(r)
        recovery=perf_counter()-start
        c.start(leader)
        await c.converged()
        # Linux only optional RSS / CPU time, no claim for Windows/past process.
        resources={}
        for node,proc in c.processes.items():
            try:
                with open(f"/proc/{proc.pid}/status",encoding="utf-8") as f:
                    rss=next(line.split()[1] for line in f if line.startswith("VmRSS:"))
                with open(f"/proc/{proc.pid}/stat",encoding="utf-8") as f:
                    fields=f.read().rsplit(")",1)[-1].split()
                cpu=(int(fields[11])+int(fields[12]))/os.sysconf("SC_CLK_TCK")
                resources[node]={"rss_kib":int(rss),"user_plus_system_cpu_seconds":cpu}
            except (OSError,StopIteration,ValueError,IndexError,AttributeError):
                pass
        return {"nodes":size,"serial_write":distribution(writes),"serial_read":distribution(reads),
                "sequential_write_ops_sec":n/sum(writes),"sequential_read_ops_sec":n/sum(reads),
                "concurrent_write":distribution(concurrent),"concurrent_write_ops_sec":throughput,
                "all_nodes_commit_observed":distribution(replication),
                "startup_to_leader_ms":election*1000,"crash_to_new_leader_ms":failover_election*1000,
                "crash_to_successful_read_ms":recovery*1000,"new_leader":new,"resources":resources}
    finally:
        c.close()


async def main(n,parallel,repeats):
    start=process_time()
    results=[]
    for trial in range(repeats):
        for size in (3,5):
            results.append({"trial":trial+1,**await measure(size,n,parallel)})
    return {"python":sys.version,"platform":platform.platform(),"cpu_count":os.cpu_count(),
            "sample_per_workload":n,"concurrent_clients":parallel,"repeats_per_size":repeats,
            "client_process_cpu_seconds":process_time()-start,
            "notes":"Local TCP, SQLite WAL FULL, 40ms heartbeat, 350–700ms election, 64-character writes. "
                    "GETs logged. Replication completion is polled via status at 50ms cadence; "
                    "startup includes process creation; failover includes kill/wait and status polling. "
                    "Resource samples are point-in-time; killed leader's resource totals excluded. "
                    "Percentiles use nearest rank; results are not laptop or production estimates.",
            "results":results}


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--operations",type=int,default=100)
    p.add_argument("--parallel",type=int,default=8)
    p.add_argument("--repeats",type=int,default=2)
    a=p.parse_args()
    if min(a.operations,a.parallel,a.repeats)<1:p.error("positive integer arguments required")
    print(json.dumps(asyncio.run(main(a.operations,a.parallel,a.repeats)),indent=2))
