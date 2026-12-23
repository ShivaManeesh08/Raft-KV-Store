"""Strict static-cluster JSON configuration."""
from dataclasses import dataclass
import json
import hashlib
from pathlib import Path


@dataclass(frozen=True)
class Address:
    host: str
    port: int

    def __post_init__(self):
        if not isinstance(self.host,str) or not self.host or type(self.port) is not int or not 1 <= self.port <= 65535:
            raise ValueError("invalid host/port")


@dataclass(frozen=True)
class Config:
    nodes: dict[str, Address]
    election_min: float = .35
    election_max: float = .7
    heartbeat: float = .07
    rpc_timeout: float = .20
    client_timeout: float = 2.
    batch: int = 32

    def __post_init__(self):
        import math
        if len(self.nodes) not in (3,5) or len(set(self.nodes.values())) != len(self.nodes):
            raise ValueError("three or five distinct addresses required")
        if any(not isinstance(p,str) or not p or len(p)>64 or not isinstance(a,Address)
               for p,a in self.nodes.items()):
            raise ValueError("invalid node identities")
        for value in (self.election_min,self.election_max,self.heartbeat,self.rpc_timeout,self.client_timeout):
            if type(value) not in (int,float) or not math.isfinite(value) or value <= 0:
                raise ValueError("time bounds must be finite and positive")
        if not self.heartbeat < self.election_min < self.election_max or self.rpc_timeout >= self.election_min:
            raise ValueError("require heartbeat and RPC timeout < min election < max election")
        if type(self.batch) is not int or not 1 <= self.batch <= 32:
            raise ValueError("batch must be 1..32")

    @property
    def fingerprint(self) -> str:
        # A mismatch is a configuration error, NOT authentication.
        encoded=json.dumps({"members":[[p,a.host,a.port] for p,a in sorted(self.nodes.items())],
                            "batch":self.batch},separators=(",",":"),ensure_ascii=True)
        return hashlib.sha256(encoded.encode()).hexdigest()


def load_config(path: str | Path) -> Config:
    raw=json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw,dict) or not isinstance(raw.get("nodes"),dict):
        raise ValueError("configuration requires nodes object")
    nodes={p:Address(**a) for p,a in raw.pop("nodes").items()}
    return Config(nodes,**raw)
