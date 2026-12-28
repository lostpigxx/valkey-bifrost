"""Operate a single independent registry. Supply its identity and latest W receipt out of band."""
from argparse import ArgumentParser
from hashlib import sha256
from pathlib import Path
import json
import os
import secrets
import sys
import time

import bifrost_checkpoint as checkpoint
from bifrost import Unresolved
from bifrost_control import Ledger, digest, pack
from bifrost_dataset import Isolated
from bifrost_durable import sync_directory


def identity(path):
    info = path.stat()
    if (not path.is_file() or path.is_symlink() or info.st_nlink != 1
            or info.st_mode & 0o077 or info.st_uid != os.geteuid()):
        raise Isolated("expected a private owner-only ledger")
    return [str(path.resolve()), info.st_dev, info.st_ino]


def initialize_registry(path):
    log = Ledger(path)
    anchor = secrets.token_hex(32)
    log.create(dict(format="R41", anchor=anchor, producers={}))
    sync_directory(log.path.parent)
    return sha256(pack([anchor, identity(log.path)])).hexdigest()


def successor(row):
    return digest(row["seq"], bytes.fromhex(row["parent"]), pack(row)).hex()


class Registered(checkpoint.Witness):
    """W35 upgrade and D35 with a registry-bound expiry and serialized decision intent."""

    formats = ("W35", "W41")

    def __init__(self, path, registry, anchor, producer, *, operator, expires=None):
        super().__init__(path)
        self.registry = Ledger(registry)
        self.anchor, self.producer = anchor, producer
        if not operator or not operator.strip():
            raise Isolated("authenticated operator required")
        self.operator, self.expires = operator, expires

    def initialize(self, producer):
        raise Isolated("enroll the original open checkpoint once")

    def _records(self, state):
        name = sha256(pack([state["anchor"], identity(self.registry.path)])).hexdigest()
        if state["format"] != "R41" or self.anchor != name:
            raise Isolated("different independent registry")
        return state["producers"]

    def _entry(self, state):
        entry = self._records(state).get(self.producer)
        if not entry or entry["witness"] != identity(self.log.path):
            raise Isolated("unregistered or copied checkpoint")
        return entry

    def _snapshot(self):
        rows = list(self.registry.history())
        state, _ = self.registry.snapshot()
        if not rows or state != rows[-1]:
            raise Isolated("registry changed during inspection")
        return state

    def inspect(self, latest=None):
        if not latest:
            raise Isolated("independent latest receipt required")
        entry = self._entry(self._snapshot())
        if entry["pending"] or latest != entry["latest"]:
            raise Isolated("pending decision or stale receipt")
        view = super().inspect(latest)
        row = view["state"]
        if (row["format"] != "W41" or row["registry"] != self.anchor
                or row["instance"] != entry["instance"] or row["producer"] != self.producer
                or row["seq"] != entry["seq"]):
            raise Isolated("different checkpoint identity")
        return view

    def enroll(self, latest):
        if not latest:
            raise Isolated("trusted original receipt required")
        row = checkpoint.Witness(self.log.path).inspect(latest)["state"]
        if row["producer"] != self.producer or row["phase"] != "open":
            raise Isolated("enroll only a verified open original")
        return self._reserve(row, latest, {}, enroll=True)

    def plan(self, *args, **kwargs):
        proposal = super().plan(*args, **kwargs)
        self._valid_until(self.expires)
        doc = proposal["plan"]
        doc.update(registry=self.anchor, producer=self.producer, expires=self.expires)
        return dict(plan=doc, approval=sha256(pack(doc)).hexdigest())

    @staticmethod
    def _valid_until(expires):
        if type(expires) is not int or expires <= time.time_ns() // 10**9:
            raise Isolated("expired or absent approval deadline")

    def execute(self, op, latest, old, new, path, files, doc, approval, receipt=None):
        if (doc.get("registry") != self.anchor or doc.get("producer") != self.producer
                or sha256(pack(doc)).hexdigest() != approval):
            raise Isolated("unapproved registry, producer or target")
        if op == "claim":
            self._valid_until(doc.get("expires"))
        return super().execute(op, latest, old, new, path, files, doc, approval, receipt)

    def _claim(self, row, latest, doc, approval):
        return self._advance(row, latest, phase="claimed", approval=approval,
                             decision=dict(operator=self.operator, plan=doc))

    def _advance(self, row, latest, **changes):
        self.inspect(latest)
        return self._reserve(row, latest, changes)

    def _reserve(self, row, latest, changes, *, enroll=False):
        child = dict(row, **changes)
        child.update(format="W41", registry=self.anchor, seq=row["seq"]+1, parent=latest,
                     operator=self.operator)
        if child["phase"] == "ready":
            child.pop("decision", None)
        tip = successor(child)
        self._snapshot()
        with self.registry.edit() as state:
            records = self._records(state)
            if enroll:
                if self.producer in records:
                    raise Isolated("already enrolled")
                records[self.producer] = dict(witness=identity(self.log.path), instance=row["instance"],
                                              latest=latest, seq=row["seq"], pending=None)
            entry = self._entry(state)
            if (entry["pending"] or entry["latest"] != latest or entry["seq"] != row["seq"]
                    or super().inspect(latest)["state"] != row):
                raise Isolated("competing decision")
            if child["phase"] == "claimed":
                self._valid_until(child["decision"]["plan"]["expires"])
            entry["pending"] = dict(latest=tip, state=child)
        return self.resume(latest, tip)

    def receipt(self, latest):
        """Lost output after registry commit. Require the independently held parent."""
        if not latest:
            raise Isolated("independent predecessor required")
        entry = self._entry(self._snapshot())
        child = self.inspect(entry["latest"])
        if child["state"]["parent"] != latest:
            raise Isolated("not the direct successor")
        return child

    def pending(self, latest):
        entry = self._entry(self._snapshot())
        if not latest or entry["latest"] != latest or not entry["pending"]:
            raise Isolated("expected independent predecessor and registered decision")
        child = entry["pending"]["state"]
        if (child["parent"] != latest or child["seq"] != entry["seq"]+1
                or child["instance"] != entry["instance"] or child["producer"] != self.producer
                or child["registry"] != self.anchor or successor(child) != entry["pending"]["latest"]):
            raise Isolated("broken registered successor")
        return entry["pending"]

    def resume(self, latest, expected):
        """Complete only a previously reserved successor. No control or business I/O."""
        pending = self.pending(latest)
        if pending["latest"] != expected:
            raise Isolated("review the exact reserved successor first")
        child = pending["state"]
        current = super().inspect()
        if current["latest"] == latest:
            with self.log.edit() as row:
                if row != current["state"]:
                    raise Isolated("checkpoint changed during repair")
                row.clear()
                row.update(child)
        if super().inspect(expected) != pending:
            raise Isolated("unexpected checkpoint successor")
        self._ack(latest, pending)
        return self.inspect(expected)

    def _ack(self, latest, pending):
        with self.registry.edit() as state:
            entry = self._entry(state)
            if entry["latest"] != latest or entry["pending"] != pending:
                raise Isolated("different reserved decision")
            entry.update(latest=pending["latest"], seq=pending["state"]["seq"], pending=None,
                         acknowledged_by=self.operator)


def run(args):
    if args.operation == "bootstrap":
        return {"registry": initialize_registry(args.registry)}
    w = Registered(args.witness, args.registry, args.anchor, args.producer,
                   operator=args.operator, expires=args.expires)
    if args.operation in ("enroll", "pending", "receipt"):
        return getattr(w, args.operation)(args.latest)
    if args.operation == "resume":
        return w.resume(args.latest, args.successor)
    return checkpoint.run(args, w)


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("registry", type=Path)
    checkpoint.arguments(parser, ["bootstrap", "enroll", "pending", "receipt", "resume"])
    parser.add_argument("--anchor")
    parser.add_argument("--operator")
    parser.add_argument("--expires", type=int)
    parser.add_argument("--successor")
    try:
        print(json.dumps(run(parser.parse_args()), sort_keys=True))
    except Exception as exc:
        error = dict(error=type(exc).__name__, isolated=True, reason=str(exc))
        if isinstance(exc, Unresolved):
            error["request_hex"] = exc.ticket.id.hex()
        print(json.dumps(error), file=sys.stderr)
        raise SystemExit(2)
