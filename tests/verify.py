import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

APP=[str(Path(sys.executable).parent/"tl-pipeline")] if os.environ.get("PIPELINE_INSTALLED") else [sys.executable,"-m","tl_pipeline.cli"]
ROOT=Path(__file__).resolve().parents[1]
CSV=(ROOT/"fixtures/sales.csv").read_bytes()


class Integration(unittest.TestCase):
    def setUp(self):
        t=tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.db=Path(t.name)/"sales.db"

    def call(self,args,data=b"",grant="write",code=0):
        opts=["--grant",grant] if grant else []
        p=subprocess.run([*APP,"--db",str(self.db),*opts,*args],
                         input=data,capture_output=True,timeout=120)
        self.assertEqual((p.returncode,p.stderr),(code,b""),(p.stdout,p.stderr))
        return json.loads(p.stdout)

    def ingest(self,data=CSV,kind="csv",job="june",extra=(),grant="write",code=0):
        return self.call(["ingest",job,"--format",kind,*extra],data,grant,code)

    def inspect(self,job="june",extra=(),grant="read",code=0):
        return self.call(["inspect",job,*extra],b"",grant,code)

    def disk(self):
        return hashlib.sha256(self.db.read_bytes()).hexdigest()

    def test_01_csv_calculation_and_reject(self):
        self.assertEqual(self.ingest(),{"processed":3,"complete":True,"accepted_this_run":2,"rejected_this_run":1})
        report=self.inspect()
        self.assertEqual([r["total_cents"] for r in report["rows"]],[597,1000])
        self.assertEqual(report["rejects"],[{"line":3,"reason":"invalid_quantity"}])

    def test_02_resume_and_parallel_order(self):
        self.assertFalse(self.ingest(extra=["--batch-size","1"])["complete"])
        self.assertTrue(self.ingest(extra=["--batch-size","1","--batches","2","--workers","2"])["complete"])
        self.assertEqual(self.ingest()["accepted_this_run"],0)
        resumed=self.inspect()
        self.ingest(job="repeated",extra=["--batch-size","1","--batches","3","--workers","3"])
        self.assertEqual(resumed,self.inspect("repeated"))

    def test_03_checkpoint_input_conflict(self):
        self.ingest()
        before=self.disk()
        self.assertEqual(self.ingest(CSV+b"new,1,5\n",code=2)["error"],"checkpoint_input_mismatch")
        self.assertEqual(self.disk(),before)

    def test_04_json_formats(self):
        j=b'{"sku":"ok","quantity":2,"unit_cents":33}'
        report=self.ingest(j+b'\n{wrong\n',"jsonl")
        self.assertEqual(report["rejected_this_run"],1)
        self.assertEqual(self.inspect()["rows"][0]["total_cents"],66)
        self.assertEqual(self.ingest(b"["+j+b"]","json","array")["accepted_this_run"],1)

    def test_05_denial_and_validation(self):
        self.assertEqual(self.ingest(grant="read",code=2)["error"],"authority_or_policy_refused")
        self.assertFalse(self.db.exists())
        self.assertEqual(self.ingest(b" "*1048577,code=2)["error"],"input_limit")
        self.assertEqual(self.ingest(b"sku,sku,unit_cents\nyes,1,5",code=2)["error"],"invalid_input")
        self.assertFalse(self.db.exists())

    def test_06_failed_receipt_rolls_back(self):
        self.ingest(extra=["--batch-size","1"])
        with sqlite3.connect(self.db) as d:
            d.execute("CREATE TRIGGER reject_receipt BEFORE INSERT ON receipts BEGIN SELECT RAISE(ABORT,'test refusal'); END")
        before=self.disk()
        self.assertEqual(self.ingest(code=3)["error"],"storage_error")
        self.assertEqual(self.disk(),before)
        self.assertEqual(self.inspect()["checkpoint"],1)

    def test_07_reject_no_echo_and_inspection_denial(self):
        private=b'sku,quantity,unit_cents\nignored note with private text,2,5\n'
        self.ingest(private)
        report=self.inspect()
        self.assertEqual(report["rows"],[])
        self.assertEqual(report["rejects"],[{"line":1,"reason":"invalid_sku"}])
        self.assertNotIn("private",json.dumps(report))
        self.assertEqual(self.inspect(grant="write",code=2)["error"],"authority_or_policy_refused")


if __name__=="__main__":
    unittest.main(verbosity=2)
