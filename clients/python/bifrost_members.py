"""Manage P24 membership using existing P18/P19 JSON route files."""
from argparse import ArgumentParser
from hashlib import sha256
import json
import sys

from bifrost import Unresolved
from bifrost_admin import connect
from bifrost_control import pack
from bifrost_dataset import InFlight, Isolated
from bifrost_dynamic import Dynamic
from bifrost_subscriptions import _identity


def describe(stream, eid=None):
    chain, publications, facts = stream._current()
    version = (stream._publication(eid,(chain,publications,facts))[0]
               if eid is not None else chain.versions[-1])
    members = [dict(consumer=r[1], source_dataset=r[4], target_dataset=r[5])
               for r in version.members.values()]
    return dict(version=version.number, token=version.token.hex(), members=members)


def plan(stream, control, action):
    producer = stream._flow.control
    current = [c.current() for c in (producer,control)]
    chain, _, _ = stream._current()
    row = _identity(control)
    state = stream.status(control)
    members = stream._active.members.values()
    if action == "add" and state in ("joining","absent"):
        chain.observe(chain.propose([*members,row]))
    elif action == "remove" and state=="active":
        chain.observe(chain.propose(other for other in members if other!=row))
    elif action == "exit" and state=="draining":
        chain.exit_record(row)
    else:
        raise Isolated("unexpected membership state")
    if current != [c.current() for c in (producer,control)]:
        raise InFlight("membership changed during planning")
    change = dict(action=action, producer=chain.producer, member=row, state=state,
                  before=stream._active.token.hex(), after=chain.head.hex(),
                  generations=[s["generation"] for s,_ in current])
    return dict(change, approval=sha256(pack(change)).hexdigest())


def run(args):
    p = connect(args.producer)
    op = args.op
    if op in ("enroll","upgrade"):
        peers = [connect(cfg) for cfg in args.subscribers]
        return describe(getattr(Dynamic,op)(p,peers))
    stream = Dynamic(p)
    if op=="roster":
        return describe(stream,bytes.fromhex(args.event) if args.event is not None else None)
    member = connect(args.subscriber)
    if op=="status":
        return dict(status=stream.status(member), member=_identity(member))
    change = plan(stream,member,args.action)
    if op=="plan":
        return change
    if args.approval != change["approval"]:
        raise Isolated("membership plan changed")
    # The SDK still checks the pinned version in the actual transaction.
    # Exit rechecks every event even if the plan was made while draining.
    getattr(stream,args.action)(member)
    current = Dynamic(p)
    return dict(describe(current), status=current.status(member))


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("producer")
    commands = parser.add_subparsers(dest="op", required=True)
    for op in ("enroll","upgrade"):
        commands.add_parser(op).add_argument("subscribers", nargs="+")
    commands.add_parser("roster").add_argument("event", nargs="?", help="hex event ID")
    commands.add_parser("status").add_argument("subscriber")
    for op in ("plan","apply"):
        child = commands.add_parser(op)
        child.add_argument("action", choices=("add","remove","exit"))
        child.add_argument("subscriber")
        if op=="apply":
            child.add_argument("approval")
    try:
        print(json.dumps(run(parser.parse_args()), sort_keys=True))
    except Exception as exc:
        error = dict(error=type(exc).__name__)
        if isinstance(exc,Unresolved):
            error["request_id"] = exc.ticket.id.decode("ascii")
        print(json.dumps(error),file=sys.stderr)
        return 2
    return 0


if __name__=="__main__":
    raise SystemExit(main())
