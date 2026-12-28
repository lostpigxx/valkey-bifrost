"""Independent inventory of original request IDs. Diagnostics never send business commands."""
from argparse import ArgumentParser
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import sqlite3
import sys

from bifrost import Client, Ticket, ProtocolError, ServerError, Unresolved
from bifrost_control import Ledger, pack
from bifrost_dataset import Isolated
from bifrost_durable import sync_directory


class Withheld(Exception):
    """The trusted before_send gate durably denied transmission."""


def location(peer, ticket):
    _, token = peer.read("BR.VERSION", ticket.key)
    Client._versions(ticket, 1, [token], 1)
    return token[4:36].decode()


def read_result(peer, ticket, width, target):
    if not target or location(peer, ticket) != target:
        raise Isolated("wrong cluster or restore incarnation")
    try:
        answer = peer._request((b"BR.RESULT", ticket.key, ticket.id, b"WITHSTATUS"))
    except ServerError as exc:
        if str(exc).split()[0] == "IDEXPIRED":
            return "expired", None
        raise
    if answer == [b"MISSING", None]:
        return "missing", None
    if not isinstance(answer, list) or len(answer) != 2 or answer[0] != b"COMMITTED":
        raise Isolated("malformed result")
    value = answer[1]
    grants = ()
    if ticket.command == b"BR.APPLYV":
        if not isinstance(value, list) or len(value) != 2:
            raise Isolated("missing version receipt")
        value, tokens = value
        grants = Client._versions(ticket, value, tokens, width)
    if type(value) is not int or value not in (0, 1):
        raise Isolated("invalid condition result")
    if location(peer, ticket) != target:
        raise Isolated("allocation changed during query")
    return "receipt", dict(result=value, tokens=[v.hex() for v in grants])


def local(path, ticket, width):
    """A stale local copy is a diagnostic, never proof that a request wasn't sent."""
    if not path or not Path(path).is_file():
        return "absent", None
    try:
        uri = Path(path).absolute().as_uri()+"?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            db.execute("BEGIN")
            if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                return "damaged", None
            row = db.execute("""SELECT key,command,label,result,error,width,tokens
                 FROM writes LEFT JOIN grants USING(id) WHERE id=?""", (ticket.id,)).fetchone()
    except sqlite3.Error:
        return "unreadable", None
    if row is None:
        return "absent", None
    if row[:3] != (ticket.key, ticket.command, ticket.label) or row[5] != width:
        return "contradiction", None
    if row[4] is not None:
        return "error", None
    if row[3] is None:
        return "pending", None
    grants = ()
    if width is not None:
        if not isinstance(row[6], bytes):
            return "damaged", None
        try:
            grants = Client._versions(ticket, row[3], row[6].split() if row[6] else [], width)
        except Unresolved:
            return "damaged", None
    return "terminal", dict(result=row[3], tokens=[v.hex() for v in grants])


class Inventory:
    def __init__(self, path):
        self.log = Ledger(path)

    def create(self, dataset):
        if not dataset:
            raise Isolated("pin a dataset")
        self.log.create(dict(format="Q42", dataset=dataset))
        sync_directory(self.log.path.parent)
        return self.log.snapshot()[1]

    def _read(self, pin):
        if not pin or not self.log.exists() or self.log.snapshot()[1] != pin:
            raise Isolated("missing or stale independent inventory")
        header, *history = self.log.history()
        if header.get("format") != "Q42":
            raise Isolated("different inventory")
        requests, proof = {}, {}
        for row in history:
            rid = row["id"]
            if row["event"] == "admit":
                if rid in requests:
                    raise Isolated("reused request ID")
                ticket = Ticket(*(bytes.fromhex(row[k]) for k in ("id","key","command","label")))
                requests[rid] = ticket, row["width"], row["withheld"]
            elif (row["event"] == "receipt" and rid in requests
                  and not requests[rid][2] and rid not in proof):
                proof[rid] = row["proof"]
            else:
                raise Isolated("unmatched request evidence")
        if self.log.snapshot()[1] != pin:
            raise Isolated("inventory changed")
        return header["dataset"], requests, proof

    def _append(self, pin, row):
        with self.log.edit() as current:
            if self.log.snapshot()[1] != pin:
                raise Isolated("concurrent inventory change")
            current.clear()
            current.update(row)
        state, tip = self.log.snapshot()
        if state != row:
            raise Isolated("verify the original inventory append")
        return tip

    def before_send(self, pin, ticket, *, width=None, withhold=False):
        _, requests, _ = self._read(pin)
        if (ticket.id.hex() in requests or ticket.command not in Client._writes
                or (ticket.command == b"BR.APPLYV" and (type(width) is not int or not 1 <= width <= 12))
                or (ticket.command != b"BR.APPLYV" and width is not None)):
            raise Isolated("duplicate or invalid request")
        row = dict(event="admit", id=ticket.id.hex(), key=ticket.key.hex(),
                   command=ticket.command.hex(), label=ticket.label.hex(), width=width,
                   withheld=bool(withhold))
        tip = self._append(pin, row)
        if withhold:
            raise Withheld(ticket, tip)
        return tip

    def preserve(self, pin, peer, target, request_id):
        """Explicitly retain an observed receipt before expiry. No replay, even on MISSING."""
        _, entries, proof = self._read(pin)
        rid = request_id.hex()
        ticket, width, denied = entries[rid]
        if denied:
            raise Isolated("withheld request")
        _, result = read_result(peer, ticket, width, target)
        if result is None or proof.get(rid, result) != result:
            raise Isolated("no matching terminal receipt")
        if rid in proof:
            return pin
        return self._append(pin, dict(event="receipt", id=rid, target=target, proof=result))

    def diagnose(self, pin, peer, target, journal=None):
        dataset, entries, proof = self._read(pin)
        report, quarantine = [], []
        for rid, (ticket, width, denied) in entries.items():
            state, saved = local(journal, ticket, width)
            try:
                source, seen = read_result(peer, ticket, width, target)
            except (ProtocolError, ServerError, OSError) as exc:
                source, seen = type(exc).__name__, None
            except (Isolated, Unresolved, ValueError, TypeError):
                source, seen = "invalid", None
            facts = [x for x in (proof.get(rid), seen, saved) if x is not None]
            result = proof.get(rid) or seen
            contrary = (state == "contradiction" or source == "invalid"
                        or len({pack(f) for f in facts}) > 1 or (denied and bool(facts)))
            outcome = "unknown"
            if not contrary:
                if denied:
                    outcome = "not_executed"
                elif result is not None:
                    outcome = "committed" if result["result"] else "conflict"
            if outcome == "unknown":
                quarantine.append(rid)
            report.append(dict(id=rid, key=ticket.key.hex(), command=ticket.command.decode(),
                               local=state, remote=source, retained=rid in proof, outcome=outcome,
                               contradiction=bool(contrary)))
        if self.log.snapshot()[1] != pin:
            raise Isolated("inventory changed during inspection")
        return dict(dataset=dataset, pin=pin, requests=report, quarantine=quarantine,
                    isolated=bool(quarantine))

    def require_retained(self, pin):
        _, entries, proof = self._read(pin)
        if any(not denied and rid not in proof for rid, (_, _, denied) in entries.items()):
            raise Isolated("outstanding request or sole volatile receipt")


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    for name in ("inventory", "pin", "target", "host"):
        parser.add_argument(name)
    parser.add_argument("port", type=int)
    parser.add_argument("--journal")
    args = parser.parse_args()
    try:
        with TemporaryDirectory() as tmp:
            reader = Client(Path(tmp)/"reader", host=args.host, port=args.port)
            report = Inventory(args.inventory).diagnose(args.pin, reader, args.target, args.journal)
        print(json.dumps(report, sort_keys=True))
        raise SystemExit(2 if report["isolated"] else 0)
    except Exception as exc:
        print(json.dumps(dict(isolated=True, reason=str(exc))), file=sys.stderr)
        raise SystemExit(2)
