from dataclasses import asdict
import asyncio
import unittest

from raftkv.config import Address, Config
from raftkv.model import Append, AppendReply, Command, Entry, Vote
from raftkv.protocol import encode, parse_reply, parse_request, receive, rpc_request
from raftkv.storage import Storage, StorageError


class WireTests(unittest.IsolatedAsyncioTestCase):
    def test_fingerprint_is_order_invariant_and_detects_misconfiguration(self):
        nodes={p:Address("127.0.0.1",9000+i) for i,p in enumerate(("a","b","c"))}
        cfg=Config(nodes)
        self.assertEqual(cfg.fingerprint,Config(dict(reversed(list(nodes.items())))).fingerprint)
        self.assertNotEqual(cfg.fingerprint,Config(nodes,batch=16).fingerprint)

    def test_peer_identity_and_configuration_fencing(self):
        req=Vote(1,"a",0,0)
        self.assertEqual(parse_request(rpc_request(req,"group"),"group"),req)
        with self.assertRaises(ValueError):
            parse_request(rpc_request(req,"other"),"group")
        with self.assertRaises(ValueError):
            parse_reply(req,{"cluster":"group","sender":"c","term":1,"granted":True},"b","group")
        self.assertTrue(parse_reply(req,{"cluster":"group","sender":"b","term":1,"granted":True},"b","group").granted)

    def test_append_response_must_match_exact_request_range(self):
        req=Append(1,"a",0,0,(Entry(1,Command("noop")),),0)
        raw={"cluster":"g","sender":"b",**asdict(AppendReply(1,True,2))}
        with self.assertRaises(ValueError):
            parse_reply(req,raw,"b","g")

    async def test_nonfinite_json_rejected(self):
        reader=asyncio.StreamReader()
        reader.feed_data(b'{"x":NaN}\n')
        reader.feed_eof()
        with self.assertRaises(ValueError):
            await receive(reader)

    async def test_deeply_nested_json_rejected(self):
        depth=10_000
        reader=asyncio.StreamReader()
        reader.feed_data(b'{"x":'+b'['*depth+b'0'+b']'*depth+b'}\n')
        reader.feed_eof()
        with self.assertRaisesRegex(ValueError,"JSON nesting too deep"):
            await receive(reader)

    async def test_maximum_batch_uses_bounded_frame(self):
        # NUL expands to six UTF-8 bytes in JSON; worst-case valid command text.
        e=Entry(1,Command("put","\x00"*1024,"\x00"*16384,"\x00"*128))
        buf=encode(rpc_request(Append(1,"a",0,0,(e,)*32,0),"g"))
        self.assertLessEqual(len(buf),4*1024*1024)
        reader=asyncio.StreamReader(limit=4*1024*1024)
        reader.feed_data(buf)
        reader.feed_eof()
        self.assertEqual(len(parse_request(await receive(reader),"g").entries),32)

    def test_storage_invalid_suffix_is_atomic(self):
        s=Storage(":memory:","a",("a","b","c"))
        self.addCleanup(s.close)
        s.term_vote(1,"a")
        e=Entry(1,Command("noop"))
        s.change_log(0,[e],1)
        with self.assertRaises(StorageError):
            s.change_log(1,[Entry(2,Command("noop"))],2)
        self.assertEqual(s.load(),(1,"a",1,[e]))
