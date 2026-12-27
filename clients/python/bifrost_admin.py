"""Explicit P18 recovery actions. Configuration uses hex for all application names."""
from argparse import ArgumentParser
from contextlib import closing
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path
import json
import sqlite3
import sys

from bifrost import Client
from bifrost_control import Control, Isolated, InFlight, pack
from bifrost_evidence import Evidence
from bifrost_guard import Relay
from bifrost_queue import Queue
from bifrost_recovery import inspect, resolve
from bifrost_sqlite import SQLiteInbox


def connect(config, *, create=False, ledger_factory=None, attach=False):
    path = Path(config).absolute()
    cfg = json.loads(path.read_bytes())

    if attach and (create or not isinstance(cfg["control"],dict)):
        raise ValueError("attach requires an existing shared authority")

    def file(name, tables, *, journal=False):
        p = (path.parent/name).resolve()
        if not create and not (attach and journal):
            # A status check with a typo must not create an empty destination or journal.
            with closing(sqlite3.connect(p.as_uri()+"?mode=ro", uri=True)) as db:
                names = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                if not set(tables) <= names:
                    raise Isolated("missing recovery tables")
        return p

    def queue(desc):
        client = Client(file(desc["journal"], ["writes", "grants"], journal=True),
                        host=desc.get("host", "127.0.0.1"), port=desc["port"])
        protected = desc.get("protected", False)
        if type(protected) is not bool:
            raise ValueError("protected must be a boolean")
        if protected:
            from bifrost_p20 import ProtectedQueue
            return ProtectedQueue(client, bytes.fromhex(desc["name"]))
        return Queue(client, bytes.fromhex(desc["name"]))

    if isinstance(cfg["control"], dict):
        desc = cfg["control"]
        if ledger_factory is not None or desc.get("backend") != "tikv":
            raise ValueError("unknown or ambiguous authority")
        from bifrost_authority import Authority
        client = Client(file(desc["journal"], ["writes", "grants"], journal=True),
                        host=desc.get("host", "127.0.0.1"), port=desc["port"])
        control = Authority(client, bytes.fromhex(desc["name"]), desc["location"])
    elif ledger_factory is not None:
        control = ledger_factory((path.parent/cfg["control"]).resolve())
    else:
        control = file(cfg["control"], ["history", "tip"])
    src = queue(cfg["source"])
    dst = cfg["target"]
    if "sqlite" in dst:
        if "protected" in dst:
            raise ValueError("SQLite uses its own transaction guard")
        target = SQLiteInbox(file(dst["sqlite"], ["relay_inbox", "relay_retired", "relay_data"]),
                             bytes.fromhex(dst["name"]))
    else:
        target = queue(dst)
    return Control(control, src, target, source=bytes.fromhex(cfg["origin"]),
                   consumer=bytes.fromhex(cfg["consumer"]))


def confirmation(control, eid, approval=None, ms=60000):
    """Bind approval to the exact route, generation, dispatch nonce and complete credit."""
    w = Relay(control)
    proof = Evidence(control)
    status = proof.require_consistent().get(eid)
    if status not in ("confirmable", "delivered"):
        raise Isolated("target receipt required")
    attempt = proof.attempts[eid]
    token = sha256(pack([control.route, w.generation, attempt.nonce.hex(),
                         attempt.intent.encode().hex(),
                         [site.read().stamp.dataset.hex() for site in control.sites]])).hexdigest()
    if approval is not None:
        if token != approval:
            raise Isolated("different confirmation")
        if status == "confirmable":
            delivery = w.box.claim(eid, ms)
            if delivery is None:
                raise InFlight("lease held, inspect again after expiry")
            w.resume(delivery)
            status = w.audit(eid)
            if status != "delivered":
                raise Isolated("confirmation changed")
    return dict(event=eid.hex(), status=status, approval=token)


def command(c, op, args):
    if op == "enroll":
        return {"plan": c.provision()}
    if op == "attach":
        state, _ = c.check()
        return dict(mode=state["mode"],generation=state["generation"])
    if op in ("control-pending","control-result"):
        from bifrost_authority import Authority
        if not isinstance(c.log,Authority):
            raise ValueError("requires a TiKV control journal")
    if op == "control-pending":
        return {"requests": [ticket.id.decode() for ticket in c.log.client.pending()
                             if ticket.key == c.log.head]}
    if op == "control-result":
        return {"outcome": c.log.query(args.token.encode("ascii"))}
    if op == "status":
        state, _ = c.current()
        return dict(mode=state["mode"], generation=state["generation"], plan=state["plan"],
                    result=asdict(inspect(c)))
    if op == "audit":
        report = Evidence(c).audit()
        return dict(result=asdict(inspect(c)), events={k.hex(): v for k, v in report.items()})
    if op == "freeze":
        c.freeze()
        return {"mode": "frozen"}
    if op == "plan":
        return c.preview()
    if op == "apply":
        return {"generation": c.rotate(args.token)}
    if op == "resume":
        return {"generation": c.resume(args.token)}
    if op == "resolve":
        report = inspect(c)
        if args.token != report.tip:
            raise Isolated("old control history")
        resolve(c, report)
        return {"result": report.outcome}
    if op in ("export", "verify"):
        proof = Evidence(c)
        getattr(proof, op)(args.file)
        return dict(tip=proof.tip, receipts=len(proof.accepted), fences=len(proof.fences))
    if op in ("plan-ack", "ack"):
        return confirmation(c, bytes.fromhex(args.event), args.token if op == "ack" else None)
    raise ValueError("unknown recovery action")


def main(argv=None, *, ledger_factory=None):
    p = ArgumentParser(description=__doc__)
    p.add_argument("config")
    subs = p.add_subparsers(dest="op", required=True)
    for op in ("enroll", "attach", "status", "audit", "freeze", "plan", "control-pending"):
        subs.add_parser(op)
    for op in ("apply", "resume", "resolve", "control-result"):
        subs.add_parser(op).add_argument("token")
    for op in ("export", "verify"):
        subs.add_parser(op).add_argument("file")
    subs.add_parser("plan-ack").add_argument("event")
    ack = subs.add_parser("ack")
    ack.add_argument("event")
    ack.add_argument("token")
    args = p.parse_args(argv)
    try:
        c = connect(args.config, create=args.op == "enroll", ledger_factory=ledger_factory, attach=args.op == "attach")
        print(json.dumps(command(c, args.op, args), sort_keys=True))
    except Exception as exc:
        # Configuration and records may contain application data. Do not echo payloads.
        print(json.dumps(dict(error=type(exc).__name__, operation=args.op)), file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
