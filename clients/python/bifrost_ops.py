"""Read-only reports and explicitly approved P25 operations. IDs use hex."""
from argparse import ArgumentParser
import json
import sys

from bifrost import Unresolved
from bifrost_admin import connect
from bifrost_audit import check
from bifrost_managed import operation, proposal, register, advance


def run(args):
    p = connect(args.producer)
    if args.command == "check":
        return check(p, [connect(f) for f in args.all])
    member = connect(args.member)
    oid = bytes.fromhex(args.id)
    if args.command == "plan":
        return proposal(p, member, oid, args.action)
    if args.command == "register":
        return register(p, member, oid, args.action, args.approval)
    if args.command == "recover":
        return advance(p, member, oid, args.approval)
    return operation(p, member, oid)


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("producer")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check").add_argument("--all", required=True, nargs="+")
    for name in ("operation","plan","register","recovery-plan","recover"):
        command = commands.add_parser(name)
        command.add_argument("member")
        command.add_argument("id")
        if name in ("plan","register"):
            command.add_argument("action", choices=("add","remove","exit"))
        if name in ("register","recover"):
            command.add_argument("--approval", required=True)
    try:
        print(json.dumps(run(parser.parse_args()), sort_keys=True))
    except Exception as exc:
        error = dict(error=type(exc).__name__)
        if isinstance(exc,Unresolved):
            error.update(request_hex=exc.ticket.id.hex(), key_hex=exc.ticket.key.hex())
        print(json.dumps(error), file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
