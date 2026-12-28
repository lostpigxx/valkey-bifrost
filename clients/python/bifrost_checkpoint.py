"""Operator-held recovery ledger. Keep it and the latest receipt outside restore media."""
from argparse import ArgumentParser
from pathlib import Path
import json
import secrets
import sys

import bifrost_failover as dr
from bifrost import Unresolved
from bifrost_admin import connect
from bifrost_bundle import verify
from bifrost_control import Ledger, digest, pack
from bifrost_dataset import Isolated
from bifrost_dr import paths
from bifrost_durable import sync_directory
from bifrost_preflight import reconcile
from bifrost_transfer import _verify


def _frontier(group):
    result = {}
    for k, c in group.items():
        state, tip = c.current()
        result[k] = dict(authority=dr._authority(c), generation=state["generation"],
                         tip=tip, length=sum(1 for _ in c.log.history()))
        if c.current()[1] != tip:
            raise Isolated("control changed during checkpoint")
    return result


class Witness:
    """One trusted SQLite writer domain per producer. No implicit bootstrap."""

    formats = ("W35",)

    def __init__(self, path):
        self.log = Ledger(path)

    def initialize(self, producer):
        if len(bytes.fromhex(producer)) != 16 or bytes.fromhex(producer).hex() != producer:
            raise ValueError("expected producer dataset id")
        self.log.create(dict(format="W35", producer=producer, instance=secrets.token_hex(16),
                             seq=0, phase="open", frontier={}, parent=None))
        sync_directory(self.log.path.parent)
        return self.inspect()

    def inspect(self, latest=None):
        if not self.log.exists():
            raise Isolated("independent checkpoint missing")
        parent = None
        for n, row in enumerate(self.log.history()):
            if (row["format"] not in self.formats or row["seq"] != n or row["parent"] != parent
                    or (n and (row["instance"], row["producer"]) != identity)):
                raise Isolated("broken checkpoint sequence")
            identity = row["instance"], row["producer"]
            parent = digest(n, bytes.fromhex(parent) if parent else bytes(32), pack(row)).hex()
        if self.log.snapshot() != (row, parent):
            raise Isolated("checkpoint changed during inspection")
        if latest is not None and latest != parent:
            raise Isolated("stale independent checkpoint receipt")
        return dict(latest=parent, state=row)

    def _read(self, latest, *allowed):
        if not latest:
            raise Isolated("independent receipt required")
        row = self.inspect(latest)["state"]
        if row["phase"] not in allowed:
            raise Isolated("checkpoint phase is " + row["phase"])
        return row

    def _advance(self, row, latest, **changes):
        successor = dict(row, parent=latest, seq=row["seq"]+1, **changes)
        with self.log.edit() as current:
            if current != row:
                raise Isolated("competing checkpoint decision")
            current.update(successor)
        tip = digest(successor["seq"], bytes.fromhex(latest), pack(successor)).hex()
        return self.inspect(tip)

    def publish(self, latest, old, path, pin, files):
        row = self._read(latest, "open")
        manifest = verify(path, pin, **files)
        inventory = dr._inventory(files, manifest)
        group = dr._indexed(old, manifest)
        if inventory["producer"][4] != row["producer"] or not row["frontier"].keys() <= group.keys():
            raise Isolated("wrong producer or lost historical member")
        tips = dr._tips(group, group)
        entries = {}
        for k, c in group.items():
            meta = manifest["controls"][k]
            history = _verify(c, files["controls"][k], meta["digest"])
            if history != list(c.log.history()) or tips[0][k] != meta["tip"]:
                raise Isolated("control backup does not match live authority")
            prior = row["frontier"].get(k)
            if prior:
                link = bytes(32)
                for n, state in enumerate(history[:prior["length"]]):
                    link = digest(n, link, pack(state))
                if (link.hex() != prior["tip"] or prior["authority"] != dr._authority(c)
                        or len(history) <= prior["length"]
                        or history[-1]["generation"] < prior["generation"]):
                    raise Isolated("backup does not extend the last control frontier")
            entries[k] = dict(move=c.preview())
        audit = reconcile(inventory, group, group, entries, tips)
        frontier = _frontier(group)
        if {k: v["tip"] for k, v in frontier.items()} != tips[0]:
            raise Isolated("freeze changed")
        return self._advance(row, latest, phase="ready", bundle=pin, frontier=frontier,
                             audit=audit, approval=None)

    def withdraw(self, latest):
        """Invalidate the current backup BEFORE allowing the original workers to resume."""
        row = self._read(latest, "ready")
        return self._advance(row, latest, phase="open")

    def verify(self, latest, path, files):
        row = self._read(latest, "ready", "claimed")
        return verify(path, row["bundle"], **files)

    @staticmethod
    def _bind(row, doc):
        if (row["bundle"] != doc["bundle"] or row["audit"] != doc["audit"]
                or set(row["frontier"]) != set(doc["targets"])):
            raise Isolated("different checkpoint or inventory")
        for k, item in row["frontier"].items():
            entry = doc["targets"][k]
            if (entry["original"] != ["shared", *item["authority"]]
                    or entry["move"]["generation"] != item["generation"]+1):
                raise Isolated("different original authority or generation")

    def plan(self, latest, old, new, path, files, *, rebind=False):
        row = self._read(latest, "ready")
        proposal = dr.plan(old, new, path, row["bundle"], files, checkpoint=latest, rebind=rebind)
        self._bind(row, proposal["plan"])
        self._read(latest, "ready")
        return proposal

    def _claim(self, row, latest, doc, approval):
        return self._advance(row, latest, phase="claimed", approval=approval)

    def execute(self, op, latest, old, new, path, files, doc, approval, receipt=None):
        row = self._read(latest, "ready", "claimed")
        claimed = row["phase"] == "claimed"
        checkpoint = row["parent"] if claimed else latest
        if claimed and approval != row["approval"]:
            raise Isolated("another decision owns the checkpoint")
        self._bind(row, doc)
        args = old, new, path, files, doc, approval
        if op in ("status", "claim"):
            status = dr.status(*args, checkpoint=checkpoint)
            self._read(latest, row["phase"])
            if op == "status":
                return dict(status, phase=row["phase"])
            if claimed or set(status["original"].values()) != {"frozen"}:
                raise Isolated("claim requires a fresh freeze")
            return self._claim(row, latest, doc, approval)
        if not claimed:
            raise Isolated("checkpoint approval required")
        if op == "fence":
            return dr.fence(*args, checkpoint=checkpoint)
        if op != "activate":
            raise ValueError("unknown action")
        report = dr.activate(*args, receipt, checkpoint=checkpoint)
        group = dr._indexed(new, self.verify(latest, path, files))
        frontier = _frontier(group)
        if {k: v["tip"] for k, v in frontier.items()} != report["frontier"]:
            raise Isolated("new traffic before handoff completed")
        result = self._advance(row, latest, phase="open", frontier=frontier)
        return dict(result, report=report)


def run(args, w=None):
    if w is None:
        w = Witness(args.witness)
    op = args.operation
    if op == "init":
        return w.initialize(args.producer)
    if op == "inspect":
        return w.inspect(args.latest)
    if not args.latest:
        raise Isolated("independent receipt required")
    if op == "withdraw":
        return w.withdraw(args.latest)
    data, path, files = paths(args.spec)
    if op == "verify":
        return w.verify(args.latest, path, files)
    def group(name):
        return [connect(args.spec.parent/c) for c in data[name]]
    if op == "publish":
        return w.publish(args.latest, group("old"), path, args.pin, files)
    w.verify(args.latest, path, files)
    inputs = args.latest, group("old"), group("new"), path, files
    if op == "plan":
        return w.plan(*inputs, rebind=args.rebind)
    return w.execute(op, *inputs, json.loads(args.plan.read_bytes())["plan"], args.approval,
                     json.loads(args.receipt.read_bytes()) if args.receipt else None)


def arguments(parser, extra=()):
    parser.add_argument("witness", type=Path)
    parser.add_argument("operation", choices=["inspect", "publish", "withdraw", "verify", "plan", "status", "claim", "fence", "activate", *extra])
    parser.add_argument("--producer")
    parser.add_argument("--latest")
    parser.add_argument("--spec", type=Path)
    parser.add_argument("--pin")
    parser.add_argument("--rebind", action="store_true")
    parser.add_argument("--plan", type=Path)
    parser.add_argument("--approval")
    parser.add_argument("--receipt", type=Path)


def main():
    parser = ArgumentParser(description=__doc__)
    arguments(parser, ["init"])
    try:
        print(json.dumps(run(parser.parse_args()), sort_keys=True))
    except Exception as exc:
        error = dict(error=type(exc).__name__, isolated=True, reason=str(exc))
        if isinstance(exc, Unresolved):
            error["request_hex"] = exc.ticket.id.hex()
        print(json.dumps(error), file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
