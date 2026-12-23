"""Bounded single-frame JSON RPC on trusted networks."""
import asyncio
from dataclasses import asdict
import json
from .model import Append, AppendReply, Vote, VoteReply, Entry, Command
from .config import Address

MAX_FRAME = 4 * 1024 * 1024


def encode(obj: dict) -> bytes:
    data=json.dumps(obj,ensure_ascii=False,allow_nan=False,separators=(",",":")).encode("utf-8")+b"\n"
    if len(data)>MAX_FRAME:
        raise ValueError("RPC frame too large")
    return data


def _pairs(pairs):
    result={}
    for k,v in pairs:
        if k in result:
            raise ValueError("duplicate JSON field")
        result[k]=v
    return result


def _reject_constant(value):
    raise ValueError("non-finite JSON number")


async def receive(reader: asyncio.StreamReader) -> dict:
    data=await reader.readline()
    if not data.endswith(b"\n") or len(data)>MAX_FRAME:
        raise ValueError("incomplete or oversized RPC frame")
    try:
        parsed=json.loads(data,object_pairs_hook=_pairs,parse_constant=_reject_constant)
    except RecursionError as exc:
        # Treat excessive nesting as a bad wire message, not a node failure.
        raise ValueError("JSON nesting too deep") from exc
    if not isinstance(parsed,dict):
        raise ValueError("expected JSON object")
    return parsed


async def call(addr: Address, payload: dict, timeout: float) -> dict:
    writer=None
    async with asyncio.timeout(timeout):
        try:
            reader,writer=await asyncio.open_connection(addr.host,addr.port,limit=MAX_FRAME)
            writer.write(encode(payload))
            await writer.drain()
            return await receive(reader)
        finally:
            if writer is not None:
                writer.close()
                try:
                    await writer.wait_closed()
                except OSError:
                    pass


def _integer(x):
    if type(x) is not int or not 0<=x<=2**63-1:
        raise ValueError("invalid integer")
    return x


def rpc_request(req: Vote|Append, fingerprint: str) -> dict:
    return {"kind":"vote" if isinstance(req,Vote) else "append","body":asdict(req),
            "cluster":fingerprint}


def parse_request(payload: dict, fingerprint: str) -> Vote|Append:
    if payload.get("cluster") != fingerprint:
        raise ValueError("cluster configuration does not match")
    raw=payload["body"].copy()
    if not isinstance(raw["sender"],str):
        raise ValueError("invalid sender")
    for key in ("term","last_index","last_term","prev_index","prev_term","leader_commit"):
        if key in raw:
            _integer(raw[key])
    if payload["kind"]=="vote":
        return Vote(**raw)
    if payload["kind"]=="append":
        if not isinstance(raw["entries"],list) or len(raw["entries"])>32:
            raise ValueError("invalid entries")
        raw["entries"]=tuple(Entry(_integer(e["term"]),Command(**e["command"])) for e in raw["entries"])
        return Append(**raw)
    raise ValueError("unknown peer RPC")


def parse_reply(req: Vote|Append, raw: dict, peer: str, fingerprint: str) -> VoteReply|AppendReply:
    if raw.get("cluster") != fingerprint or raw.get("sender") != peer:
        raise ValueError("reply identity/cluster does not match")
    raw={k:v for k,v in raw.items() if k not in ("sender","cluster")}
    _integer(raw["term"])
    if isinstance(req,Vote):
        if type(raw["granted"]) is not bool:
            raise ValueError("invalid grant")
        return VoteReply(**raw)
    if type(raw["success"]) is not bool:
        raise ValueError("invalid append result")
    for k in ("match_index","next_hint"):
        _integer(raw[k])
    if raw["success"] and raw["match_index"] != req.prev_index + len(req.entries):
        raise ValueError("invalid match index")
    return AppendReply(**raw)
