"""Run one node or issue one cluster command with python -m raftkv."""
import argparse
import asyncio
from dataclasses import asdict
import json
from pathlib import Path
import signal
import sys
from uuid import uuid4

from .client import Client, UncertainOutcome
from .config import load_config
from .node import Node
from .logging_utils import configure
from .storage import StorageError


async def run_node(args,config):
    node=Node(config,args.id,Path(args.data)/"raft.sqlite",args.enable_test_faults)
    loop=asyncio.get_running_loop()
    installed=[]
    for sig in (signal.SIGINT,signal.SIGTERM):
        try:
            loop.add_signal_handler(sig,node.stopping.set)
            installed.append(sig)
        except NotImplementedError:
            # Windows asyncio.run handles KeyboardInterrupt/cancellation;
            # no Unix-only loop signal handler is required.
            pass
    try:
        await node.start()
        await node.stopping.wait()
        if node.failed:
            raise StorageError(f"node stopped after fatal error: {node.failed}")
    finally:
        await node.stop()
        for sig in installed:loop.remove_signal_handler(sig)


async def run(args):
    config=load_config(args.config)
    if args.action=="node":
        await run_node(args,config)
        return 0
    client=Client(config)
    if args.action=="status":
        print(json.dumps(await client.status(),indent=2))
        return 0
    rid=args.request_id or uuid4().hex
    if args.action=="put":
        result=await client.put(args.key,args.value,rid,args.timeout)
    elif args.action=="get":
        result=await client.get(args.key,rid,args.timeout)
    else:
        result=await client.delete(args.key,rid,args.timeout)
    print(json.dumps({"request_id":rid,**asdict(result)},ensure_ascii=True))
    return 0 if result.ok else 2


def main():
    p=argparse.ArgumentParser(description="Raft replicated key-value store")
    p.add_argument("--config",required=True)
    sub=p.add_subparsers(dest="action",required=True)
    n=sub.add_parser("node")
    n.add_argument("--id",required=True)
    n.add_argument("--data",required=True)
    n.add_argument("--enable-test-faults",action="store_true")
    sub.add_parser("status")
    for action in ("put","get","delete"):
        cp=sub.add_parser(action)
        cp.add_argument("key")
        if action=="put":cp.add_argument("value")
        cp.add_argument("--request-id")
        cp.add_argument("--timeout",type=float,default=8.)
    args=p.parse_args()
    configure()
    try:
        return asyncio.run(run(args))
    except KeyboardInterrupt:
        return 130
    except (OSError,ValueError,TypeError,StorageError,UncertainOutcome) as exc:
        print(str(exc),file=sys.stderr)
        return 1


if __name__=="__main__":
    raise SystemExit(main())
