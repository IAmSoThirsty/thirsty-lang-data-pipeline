from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import csv
import hashlib
import io
import json
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys

ROOT=Path(__file__).resolve().parent
CAP=1024*1024
MAX_ROWS=10000
FIELDS={"sku","quantity","unit_cents"}
REASONS={"invalid_fields","invalid_sku","invalid_quantity","invalid_unit_cents"}


class Refused(Exception):
    pass


def encode(obj):
    return json.dumps(obj,sort_keys=True,ensure_ascii=True,allow_nan=False,separators=(",",":"))


def pairs(fields):
    d={}
    for k,v in fields:
        if k in d:
            raise ValueError
        d[k]=v
    return d


def invalid_constant(_):
    raise ValueError


def decode(text):
    return json.loads(text,object_pairs_hook=pairs,parse_constant=invalid_constant)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def readable_format(raw,kind):
    text=raw.decode("utf-8")
    if kind=="csv":
        csv.field_size_limit(4096)
        items=csv.DictReader(io.StringIO(text,newline=""),strict=True)
        if not items.fieldnames or len(items.fieldnames)!=len(FIELDS) or set(items.fieldnames)!=FIELDS:
            raise ValueError
        yield from items
    elif kind=="jsonl":
        for line in io.StringIO(text):
            if line.strip():
                try:
                    if len(line)>4096:
                        raise ValueError
                    yield decode(line)
                except (ValueError,RecursionError):
                    yield None
    else:
        rows=decode(text)
        if type(rows) is not list:
            raise ValueError
        yield from rows


def parse_rows(raw, kind):
    rows=[]
    for number,row in enumerate(readable_format(raw,kind),1):
        if number>MAX_ROWS:
            raise Refused("row_limit")
        rows.append(normalize(number,row,kind))
    return rows


def numeric(val,csv_mode):
    if csv_mode and type(val) is str and re.fullmatch(r"[0-9]{1,8}",val):
        val=int(val)
    return val if type(val) is int and -100000000 <= val <= 100000000 else 0


def normalize(number,row,kind):
    if type(row) is not dict or set(row)!=FIELDS:
        return {"row":number,"shape":False}
    sku=row["sku"]
    good=type(sku) is str and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,31}",sku) is not None
    return {"row":number,"shape":True,"sku_valid":good,"sku":sku.upper() if good else "",
            "quantity":numeric(row["quantity"],kind=="csv"),
            "unit_cents":numeric(row["unit_cents"],kind=="csv")}


class Guest:
    def __init__(self,grants):
        self.bin=shutil.which("thirsty")
        self.grants=grants
        if not self.bin or self.run(["--version"])!=b"Thirsty-Lang 0.9.25\n":
            raise Refused("runtime_mismatch")

    def run(self, command, data=b""):
        try:
            p=subprocess.run([self.bin,*command],input=data,capture_output=True,timeout=25)
        except (OSError,subprocess.TimeoutExpired) as e:
            raise Refused("runtime_unavailable") from e
        if p.returncode or p.stderr:
            raise Refused("runtime_refused")
        return p.stdout

    def evaluate(self,op,rows=()):
        data={"op":op,"rows":rows,**{x:x in self.grants for x in ("read","write")}}
        raw=self.run(["run","--policy",str(ROOT/"runner.tarl"),"--authority","local-sales-fixture",
                      "--max-stdin-bytes","16384","--max-stdout-bytes","16384","--max-steps","40000",
                      str(ROOT/"transform.thirsty")],encode(data).encode()+b"\n")
        value=decode(raw)
        if type(value) is not dict or value.get("action")!=op:
            raise Refused("authority_or_policy_refused")
        if op=="inspect":
            if set(value)!={"action"}:
                raise Refused("runtime_result_invalid")
            return []
        values=value.get("rows")
        if type(values) is not list or len(values)!=len(rows):
            raise Refused("runtime_result_invalid")
        for i,r in zip(rows,values):
            if type(r) is not dict or type(r.get("row")) is not int or r["row"]!=i["row"]:
                raise Refused("runtime_result_invalid")
            if r.get("status")=="reject" and set(r)=={"status","reason","row"} and r["reason"] in REASONS:
                continue
            if (r.get("status")!="ok" or set(r)!={"row","status","sku","quantity","unit_cents","total_cents"}
                    or r["sku"]!=i.get("sku") or any(type(r[k]) is not int for k in ("quantity","unit_cents","total_cents"))
                    or r["quantity"]!=i.get("quantity") or r["unit_cents"]!=i.get("unit_cents")
                    or r["total_cents"]!=r["quantity"]*r["unit_cents"] or not 1<=r["quantity"]<=10000
                    or not 1<=r["unit_cents"]<=1000000):
                raise Refused("runtime_result_invalid")
        return values


def tables(db):
    db.execute("CREATE TABLE IF NOT EXISTS checkpoint(job TEXT PRIMARY KEY, identity TEXT NOT NULL, processed INTEGER NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS rows(job TEXT, line INTEGER, sku TEXT NOT NULL, quantity INTEGER NOT NULL, unit_cents INTEGER NOT NULL, total_cents INTEGER NOT NULL, PRIMARY KEY(job,line))")
    db.execute("CREATE TABLE IF NOT EXISTS rejects(job TEXT, line INTEGER, reason TEXT NOT NULL, PRIMARY KEY(job,line))")
    db.execute("CREATE TABLE IF NOT EXISTS receipts(job TEXT, through_line INTEGER, accepted INTEGER NOT NULL, rejected INTEGER NOT NULL, PRIMARY KEY(job,through_line))")


def connection(path,mode):
    db=sqlite3.connect(path.resolve().as_uri()+"?mode="+mode,uri=True,timeout=3,isolation_level=None)
    db.row_factory=sqlite3.Row
    db.execute("PRAGMA trusted_schema=OFF")
    return db


def checkpoint(db,job):
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='checkpoint'").fetchone() is None:
        return None
    return db.execute("SELECT identity,processed FROM checkpoint WHERE job=?",(job,)).fetchone()


def ingest(args, guest):
    guest.evaluate("ingest")
    raw=sys.stdin.buffer.read(CAP+1)
    if len(raw)>CAP:
        raise Refused("input_limit")
    allrows=parse_rows(raw,args.format)
    if not allrows:
        raise Refused("empty_input")
    identity=digest(args.format.encode()+b"\0"+raw+b"\0"+(ROOT/"transform.thirsty").read_bytes()+
                    b"\0"+(ROOT/"runner.tarl").read_bytes()+b"\0runtime-0.9.25")
    with closing(connection(args.db,"rwc")) as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            tables(db)
            prior=checkpoint(db,args.job)
            if prior is not None and prior["identity"]!=identity:
                raise Refused("checkpoint_input_mismatch")
            processed=prior["processed"] if prior is not None else 0
            end=min(processed+args.batch_size*args.batches,len(allrows))
            batches=[allrows[i:min(i+args.batch_size,end)] for i in range(processed,end,args.batch_size)]
            accepted=rejected=0
            with ThreadPoolExecutor(max_workers=args.workers) as workers:
                for batch in workers.map(lambda rows:guest.evaluate("ingest",rows),batches):
                    batch_ok=batch_bad=0
                    for record in batch:
                        if record["status"]=="ok":
                            db.execute("INSERT INTO rows VALUES (?,?,?,?,?,?)",(args.job,record["row"],record["sku"],
                                       record["quantity"],record["unit_cents"],record["total_cents"]))
                            batch_ok+=1
                        else:
                            db.execute("INSERT INTO rejects VALUES (?,?,?)",(args.job,record["row"],record["reason"]))
                            batch_bad+=1
                    accepted+=batch_ok; rejected+=batch_bad
                    db.execute("INSERT INTO receipts VALUES (?,?,?,?)",(args.job,batch[-1]["row"],batch_ok,batch_bad))
            db.execute("INSERT INTO checkpoint VALUES (?,?,?) ON CONFLICT(job) DO UPDATE SET processed=excluded.processed",
                       (args.job,identity,end))
            db.commit()
            return {"processed":end,"complete":end==len(allrows),"accepted_this_run":accepted,"rejected_this_run":rejected}
        except BaseException:
            db.rollback()
            raise


def inspect(args,guest):
    guest.evaluate("inspect")
    with closing(connection(args.db,"ro")) as db:
        db.execute("BEGIN")
        state=checkpoint(db,args.job)
        if state is None:
            raise Refused("unknown_job")
        return {"checkpoint":state["processed"],"sha256":state["identity"],
                "rows":[dict(x) for x in db.execute("SELECT line,sku,quantity,unit_cents,total_cents FROM rows WHERE job=? ORDER BY line LIMIT ? OFFSET ?",(args.job,args.limit,args.offset))],
                "rejects":[dict(x) for x in db.execute("SELECT line,reason FROM rejects WHERE job=? ORDER BY line LIMIT ? OFFSET ?",(args.job,args.limit,args.offset))]}


def bounded(lo,hi):
    def check(value):
        n=int(value)
        if not lo<=n<=hi:
            raise argparse.ArgumentTypeError(f"expected {lo}..{hi}")
        return n
    return check


def main(argv=None):
    ap=argparse.ArgumentParser(description="Governed local CSV and JSON sales pipeline")
    ap.add_argument("--db",type=Path,required=True)
    ap.add_argument("--grant",action="append",choices=("read","write"),default=[])
    cmd=ap.add_subparsers(dest="op",required=True)
    one=cmd.add_parser("ingest"); one.add_argument("job"); one.add_argument("--format",choices=("csv","jsonl","json"),required=True)
    one.add_argument("--batch-size",type=bounded(1,64),default=32); one.add_argument("--batches",type=bounded(1,16),default=1)
    one.add_argument("--workers",type=bounded(1,4),default=1)
    two=cmd.add_parser("inspect"); two.add_argument("job"); two.add_argument("--limit",type=bounded(1,100),default=50)
    two.add_argument("--offset",type=bounded(0,10000),default=0)
    args=ap.parse_args(argv)
    try:
        if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,47}",args.job) is None:
            raise ValueError
        guest=Guest(args.grant)
        print(encode(ingest(args,guest) if args.op=="ingest" else inspect(args,guest)))
        return 0
    except Refused as e:
        print(encode({"error":str(e)}));return 2
    except (ValueError,TypeError,RecursionError,csv.Error):
        print(encode({"error":"invalid_input"}));return 2
    except (OSError,sqlite3.Error):
        print(encode({"error":"storage_error"}));return 3


if __name__=="__main__":
    raise SystemExit(main())
