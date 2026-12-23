import asyncio
import json
import subprocess
import sys
import unittest
from raftkv.protocol import call
from tests.cluster_harness import Cluster


class CLIIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_cli_end_to_end_and_fault_control_disabled(self):
        c=Cluster(3,fault_control=False)
        self.addCleanup(c.close)
        c.start()
        lead=await c.leader()
        async def cli(*args):
            proc=await asyncio.to_thread(subprocess.run,
                 [sys.executable,"-m","raftkv","--config",str(c.cfg_path),*args],
                 capture_output=True,text=True,encoding="utf-8",timeout=12)
            self.assertEqual(proc.returncode,0,proc.stderr)
            return json.loads(proc.stdout)
        self.assertTrue((await cli("put","key","value","--request-id","w1"))["ok"])
        self.assertEqual((await cli("get","key"))["value"],"value")
        status=await cli("status")
        self.assertIn(lead,status)
        self.assertTrue((await cli("delete","key"))["found"])
        self.assertFalse((await cli("get","key"))["found"])
        denied=await call(c.config.nodes[lead],{"kind":"fault","blocked":[]},1)
        self.assertEqual(denied["status"],"error")
        invalid=await call(c.config.nodes[lead],{"kind":"client","command":{"op":"put","key":1}},1)
        self.assertEqual(invalid["status"],"error")
        self.assertEqual((await cli("get","key"))["found"],False)
