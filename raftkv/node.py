"""Asyncio process adapter. Raft transitions never await and share one event loop."""
import asyncio
from dataclasses import asdict
import logging
import sqlite3
from pathlib import Path
from .config import Config
from .model import Command, Vote
from .protocol import MAX_FRAME, call, encode, parse_reply, parse_request, receive, rpc_request
from .raft import Raft, NotLeader
from .storage import Storage, StorageError

LOG=logging.getLogger("raftkv.node")


class Node:
    def __init__(self, config: Config, node_id: str, path: str|Path, fault_control=False):
        self.config,self.node_id=config,node_id
        self.fingerprint=config.fingerprint
        if node_id not in config.nodes:
            raise ValueError("unknown node")
        self.loop=asyncio.get_running_loop()
        self.storage=Storage(path,node_id,tuple(config.nodes))
        try:
            self.raft=Raft(node_id,tuple(config.nodes),self.storage,self.loop.time(),
                           config.election_min,config.election_max,batch=config.batch)
        except BaseException:
            self.storage.close()
            raise
        self.fault_control=fault_control
        self.blocked:set[str]=set()
        self.server=None
        self.tasks:set[asyncio.Task]=set()
        self.connections:set[asyncio.Task]=set()
        self.writers:set[asyncio.StreamWriter]=set()
        self.stopping=asyncio.Event()
        self.changed=asyncio.Event()
        self.failed:BaseException|None=None

    def _notify(self):
        self.changed.set()
        self.changed=asyncio.Event()

    def _fatal(self, exc):
        LOG.critical("fatal",extra={"node":self.node_id,"error":type(exc).__name__},exc_info=exc)
        self.failed=exc
        self.stopping.set()
        if self.server:
            self.server.close()
        self._notify()

    async def start(self):
        addr=self.config.nodes[self.node_id]
        self.server=await asyncio.start_server(self._handle,addr.host,addr.port,limit=MAX_FRAME,backlog=128)
        self.tasks={asyncio.create_task(self._tick())}
        self.tasks.update(asyncio.create_task(self._peer(p)) for p in self.raft.peers)
        LOG.info("listening",extra={"node":self.node_id,"host":addr.host,"port":addr.port})

    def _trace(self,before):
        after=(self.raft.term,self.raft.role)
        if before!=after:
            LOG.info("role_transition",extra={"node":self.node_id,"term":after[0],"role":after[1]})
            self._notify()

    async def _tick(self):
        try:
            while not self.stopping.is_set():
                before=(self.raft.term,self.raft.role)
                self.raft.tick(self.loop.time())
                self._trace(before)
                await asyncio.sleep(min(.025,self.config.heartbeat/2))
        except Exception as exc:
            self._fatal(exc)

    async def _peer(self,p):
        try:
            while not self.stopping.is_set():
                req=self.raft.outbound(p)
                if req is not None and p not in self.blocked:
                    try:
                        raw=await call(self.config.nodes[p],rpc_request(req,self.fingerprint),self.config.rpc_timeout)
                        reply=parse_reply(req,raw,p,self.fingerprint)
                    except (OSError,TimeoutError,ValueError,TypeError,KeyError,AttributeError):
                        pass
                    else:
                        if p not in self.blocked:
                            before=(self.raft.term,self.raft.role)
                            self.raft.on_reply(p,req,reply,self.loop.time())
                            self._trace(before)
                            self._notify()
                await asyncio.sleep(self.config.heartbeat)
        except Exception as exc:
            self._fatal(exc)

    async def _operation(self, raw):
        cmd=Command(**raw)
        try:
            idx,entry=self.raft.propose(cmd)
        except NotLeader as exc:
            return {"status":"redirect","leader":exc.leader}
        deadline=self.loop.time()+self.config.client_timeout
        while True:
            if self.failed or self.stopping.is_set():
                return {"status":"unavailable"}
            result=self.raft.result(idx,entry)
            if result is not None:
                return {"status":"ok","result":asdict(result)}
            if self.raft.role!="leader" or self.raft.term!=entry.term:
                return {"status":"redirect","leader":self.raft.leader}
            remaining=deadline-self.loop.time()
            if remaining<=0:
                return {"status":"timeout"}
            signal=self.changed
            try:
                await asyncio.wait_for(signal.wait(),remaining)
            except TimeoutError:
                return {"status":"timeout"}

    async def _dispatch(self,payload,writer):
        kind=payload["kind"]
        if kind in ("vote","append"):
            req=parse_request(payload,self.fingerprint)
            if req.sender in self.blocked:
                return {"status":"blocked"}
            before=(self.raft.term,self.raft.role)
            reply=self.raft.on_vote(req,self.loop.time()) if isinstance(req,Vote) else self.raft.on_append(req,self.loop.time())
            self._trace(before)
            self._notify()
            return {**asdict(reply),"sender":self.node_id,"cluster":self.fingerprint}
        if kind=="status":
            return {"status":"ok",**self.raft.status()}
        if kind=="client":
            return await self._operation(payload["command"])
        if kind=="fault":
            peer=writer.get_extra_info("peername")
            if not self.fault_control or not peer or peer[0] not in ("127.0.0.1","::1"):
                return {"status":"error","error":"fault control disabled"}
            blocked=payload["blocked"]
            if not isinstance(blocked,list) or not all(p in self.raft.peers for p in blocked):
                raise ValueError("invalid peer blockade")
            self.blocked=set(blocked)
            return {"status":"ok","blocked":sorted(self.blocked)}
        raise ValueError("unknown RPC kind")

    async def _handle(self,reader,writer):
        task=asyncio.current_task()
        if self.stopping.is_set() or len(self.connections)>=256:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass
            return
        self.connections.add(task)
        self.writers.add(writer)
        try:
            try:
                payload=await asyncio.wait_for(receive(reader),self.config.rpc_timeout+1)
                result=await self._dispatch(payload,writer)
            except (ValueError,TypeError,KeyError,AttributeError) as exc:
                result={"status":"error","error":str(exc)[:256]}
            except (StorageError,sqlite3.Error) as exc:
                self._fatal(exc)
                return
            except (TimeoutError,OSError):
                return
            if not self.failed:
                writer.write(encode(result))
                await asyncio.wait_for(writer.drain(),self.config.rpc_timeout+1)
        except (TimeoutError,OSError,ValueError):
            pass
        except Exception as exc:
            self._fatal(exc)
        finally:
            self.connections.discard(task)
            self.writers.discard(writer)
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass

    async def stop(self):
        self.stopping.set()
        self._notify()
        if self.server:
            self.server.close()
            await self.server.wait_closed()
        for writer in self.writers.copy():
            writer.close()
        tasks=self.tasks|self.connections
        for t in tasks:t.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)
        self.storage.close()
