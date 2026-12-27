"""Group recovery CLI. Trust pins and approvals supplied outside the backup directory."""
from argparse import ArgumentParser
import json
from pathlib import Path
import sys

from bifrost import Unresolved
from bifrost_admin import connect
from bifrost_bundle import seal, verify
from bifrost_dataset import Isolated
from bifrost_failover import plan, fence, activate, status


def paths(spec):
    root = spec.parent
    data = json.loads(spec.read_bytes())
    files = {k:root/data[k] for k in ("report","business")}
    for group in ("controls","sqlite"):
        files[group] = {k:root/v for k,v in data[group].items()}
    return data,root/data["manifest"],files


def run(args):
    data,path,files = paths(args.spec)
    if args.operation=="seal":
        return {"pin":seal(path,**files)}
    manifest = verify(path,args.pin,**files)
    if args.operation=="verify":
        return manifest
    def group(field):
        return [connect(args.spec.parent/config) for config in data[field]]
    old,new = group("old"),group("new")
    if args.operation=="plan":
        return plan(old,new,path,args.pin,files)
    doc = json.loads(args.plan.read_bytes())["plan"]
    if doc["bundle"]!=args.pin:
        raise ValueError("different group")
    inputs = old,new,path,files,doc,args.approval
    if args.operation=="status":
        return status(*inputs)
    if args.operation=="fence":
        return fence(*inputs)
    return activate(*inputs,json.loads(args.receipt.read_bytes()))


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("spec",type=Path)
    verbs = parser.add_subparsers(dest="operation",required=True)
    for op in ("seal","verify","plan","status","fence","activate"):
        command = verbs.add_parser(op)
        if op!="seal":
            command.add_argument("pin")
        if op in ("status","fence","activate"):
            command.add_argument("plan",type=Path)
            command.add_argument("--approval",required=True)
        if op=="activate":
            command.add_argument("--receipt",type=Path,required=True)
    try:
        print(json.dumps(run(parser.parse_args()),sort_keys=True))
    except Exception as exc:
        message = dict(error=type(exc).__name__)
        if isinstance(exc, Isolated):
            message["reason"] = str(exc)
        if isinstance(exc, Unresolved):
            message["request_hex"] = exc.ticket.id.hex()
        print(json.dumps(message),file=sys.stderr)
        return 2
    return 0


if __name__=="__main__":
    raise SystemExit(main())
