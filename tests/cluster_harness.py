"""Shared real-process harness for tests, demos and benchmark scripts."""
import asyncio
from contextlib import ExitStack
import json
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
from time import monotonic

from raftkv.client import Client
from raftkv.config import load_config
from raftkv.protocol import call


class Cluster:
    def __init__(self,size=3,heartbeat=.04,election_min=.35,election_max=.7,fault_control=True):
        self.fault_control=fault_control
        self.tmp=tempfile.TemporaryDirectory(prefix="raftkv-")
        self.root=Path(self.tmp.name)
        with ExitStack() as stack:
            sockets=[stack.enter_context(socket.socket()) for _ in range(size)]
            for s in sockets:s.bind(("127.0.0.1",0))
            raw={"nodes":{f"n{i+1}":{"host":"127.0.0.1","port":s.getsockname()[1]} for i,s in enumerate(sockets)},
                 "heartbeat":heartbeat,"election_min":election_min,"election_max":election_max,
                 "rpc_timeout":.18,"client_timeout":.7}
            self.cfg_path=self.root/"cluster.json"
            self.cfg_path.write_text(json.dumps(raw),encoding="utf-8")
        self.config=load_config(self.cfg_path)
        self.client=Client(self.config)
        self.processes={}
        self.logs={}
        self.members=list(self.config.nodes)

    def start(self,p=None):
        for n in self.members if p is None else [p]:
            if n in self.processes and self.processes[n].poll() is None:
                raise RuntimeError("already started")
            out=open(self.root/f"{n}.log","ab")
            self.logs[n]=out
            try:
                self.processes[n]=subprocess.Popen(
                    [sys.executable,"-m","raftkv","--config",str(self.cfg_path),"node","--id",n,
                     "--data",str(self.root/n)]+(["--enable-test-faults"] if self.fault_control else []),
                    stdout=out,stderr=subprocess.STDOUT)
            except BaseException:
                out.close()
                raise

    def kill(self,p):
        proc=self.processes[p]
        if proc.poll() is None:proc.kill()
        proc.wait(timeout=5)
        self.logs.pop(p).close()

    async def leader(self, eligible=None,timeout=10):
        eligible=set(self.members if eligible is None else eligible)
        end=monotonic()+timeout
        while monotonic()<end:
            states=await self.client.status()
            valid=[(p,v) for p,v in states.items() if p in eligible and v.get("role")=="leader"]
            if valid:
                return max(valid,key=lambda kv:kv[1]["term"])[0]
            await asyncio.sleep(.05)
        raise TimeoutError(f"leader not found; {states}")

    async def block(self,p,peers):
        reply=await call(self.config.nodes[p],{"kind":"fault","blocked":list(peers)},1)
        if reply.get("status")!="ok":raise RuntimeError(reply)

    async def isolate(self,p):
        others=[n for n in self.members if n!=p]
        await self.block(p,others)
        await asyncio.gather(*(self.block(n,[p]) for n in others))

    async def heal(self):
        await asyncio.gather(*(self.block(p,[]) for p in self.members))

    async def direct(self,p,command):
        from dataclasses import asdict
        return await call(self.config.nodes[p],{"kind":"client","command":asdict(command)},2)

    async def converged(self,timeout=8):
        end=monotonic()+timeout
        while monotonic()<end:
            values=list((await self.client.status()).values())
            if all(v.get("status")=="ok" for v in values):
                commits={v["commit_index"] for v in values}
                lengths={v["last_index"] for v in values}
                if len(commits)==len(lengths)==1 and commits==lengths:return commits.pop()
            await asyncio.sleep(.05)
        raise TimeoutError(f"not converged: {values}")

    def committed_replays(self):
        # Independent, read-only observation of persisted committed prefixes.
        # Call after all nodes are stopped for a stable cross-node snapshot.
        from raftkv.model import Command, StateMachine
        result={}
        for p in self.members:
            if self.processes[p].poll() is None:
                raise RuntimeError("stop all processes before examining durable state")
            uri=(self.root/p/"raft.sqlite").resolve().as_uri()+"?mode=ro"
            with sqlite3.connect(uri,uri=True) as db:
                committed,=db.execute("SELECT committed FROM meta WHERE id=1").fetchone()
                rows=tuple(db.execute("SELECT idx,term,command FROM entries WHERE idx<=? ORDER BY idx",(committed,)))
            db.close()
            if len(rows)!=committed or any(row[0]!=i for i,row in enumerate(rows,1)):
                raise AssertionError("persisted committed prefix is incomplete")
            state=StateMachine()
            for _,_,command in rows:
                state.apply(Command(**json.loads(command)))
            result[p]=(rows,state.values)
        return result

    def close(self):
        for p,proc in self.processes.items():
            if proc.poll() is None:proc.terminate()
        for p,proc in self.processes.items():
            try:proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3)
        for fp in self.logs.values():fp.close()
        self.logs.clear()
        self.tmp.cleanup()

    def diagnostics(self):
        return "\n".join(f"{p}:\n{(self.root/f'{p}.log').read_text(errors='replace')[-2500:]}"
                         for p in self.members if (self.root/f"{p}.log").exists())
