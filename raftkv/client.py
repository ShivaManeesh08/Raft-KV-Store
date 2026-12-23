"""Async programmatic client with idempotent retry and explicit unknown outcome."""
import asyncio
import math
from dataclasses import asdict
from uuid import uuid4
from .config import Config
from .model import Command, Result
from .protocol import call


class UncertainOutcome(TimeoutError):
    def __init__(self, request_id):
        self.request_id=request_id
        super().__init__(f"no confirmed outcome; retry using request_id={request_id}")


class Client:
    def __init__(self,config: Config):
        self.config=config
        self.leader: str|None=None

    async def status(self) -> dict:
        async def one(p,a):
            try:
                return p,await call(a,{"kind":"status"},self.config.rpc_timeout+1)
            except (OSError,TimeoutError,ValueError):
                return p,{"status":"unreachable"}
        return dict(await asyncio.gather(*(one(p,a) for p,a in self.config.nodes.items())))

    async def execute(self,command: Command,timeout: float=8.) -> Result:
        if command.op=="noop" or not math.isfinite(timeout) or timeout<=0:
            raise ValueError("invalid operation or timeout")
        loop=asyncio.get_running_loop()
        deadline=loop.time()+timeout
        nodes=list(self.config.nodes)
        preferred=self.leader
        cursor=0
        hinted=set()
        while (remaining:=deadline-loop.time())>0:
            p=preferred if preferred in self.config.nodes else nodes[cursor%len(nodes)]
            if preferred not in self.config.nodes:
                cursor+=1
                if cursor % len(nodes)==0:
                    hinted.clear()
            preferred=None
            try:
                reply=await call(self.config.nodes[p],{"kind":"client","command":asdict(command)},
                                 min(remaining,self.config.client_timeout+.25))
            except (OSError,TimeoutError,ValueError):
                if self.leader==p:self.leader=None
            else:
                status=reply.get("status")
                if status=="ok":
                    self.leader=p
                    return Result(**reply["result"])
                if status=="error":
                    raise ValueError(reply.get("error","invalid request"))
                hint=reply.get("leader")
                if self.leader==p:self.leader=None
                if hint in self.config.nodes and hint!=p and hint not in hinted:
                    hinted.add(hint)
                    preferred=hint
            await asyncio.sleep(min(.04,max(0.,deadline-loop.time())))
        raise UncertainOutcome(command.request_id)

    async def put(self,key,value,request_id=None,timeout=8.):
        return await self.execute(Command("put",key,value,request_id or uuid4().hex),timeout)

    async def get(self,key,request_id=None,timeout=8.):
        return await self.execute(Command("get",key,request_id=request_id or uuid4().hex),timeout)

    async def delete(self,key,request_id=None,timeout=8.):
        return await self.execute(Command("delete",key,request_id=request_id or uuid4().hex),timeout)
