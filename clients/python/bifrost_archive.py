"""Archive verified history prefixes of a frozen P18 SQLite authority."""
from argparse import ArgumentParser, REMAINDER
from contextlib import closing, contextmanager
from dataclasses import dataclass
from hashlib import sha256
from itertools import chain
from pathlib import Path
import json
import secrets
import sqlite3
import sys

import bifrost_admin
from bifrost_control import Ledger, digest, marker, pack
from bifrost_dataset import Isolated
from bifrost_segments import decode, publish, read


@dataclass(frozen=True)
class _History:
    segments: tuple
    layout: str
    count: int
    last: bytes
    tip: bytes

    @property
    def table(self):
        return "online22" if self.segments else "history"

    @property
    def first(self):
        return self.segments[-1][1] if self.segments else 0

    def describe(self):
        return dict(tip=self.tip.hex(), count=self.count, archived=self.first,
                    retained=self.count-self.first, segments=len(self.segments), layout=self.layout)


class ArchiveLedger(Ledger):
    """Keep the last state and the authoritative tip in SQLite, even after collection."""

    def __init__(self, path, directory):
        super().__init__(path)
        self.directory = Path(directory).resolve(strict=True)
        if not self.directory.is_dir():
            raise ValueError("an existing private archive directory is required")

    @property
    def files(self):
        return self.path, self.directory

    def _archived(self, segments):
        expected, parent = 0, bytes(32)
        for start, stop, seal in segments:
            if start != expected:
                raise Isolated("noncontiguous archive")
            for row in read(self.directory, seal, start, stop, parent):
                parent = row[3]
                yield row
            expected = stop

    def _rows(self, db, segments):
        table = "online22" if segments else "history"
        sql = "SELECT n,prev,data,hash FROM "+table+" ORDER BY n"
        return chain(self._archived(segments), db.execute(sql))

    def _checked(self, db):
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        layout = "plain"
        if "layout22" in tables:
            rows = db.execute("SELECT nonce FROM layout22").fetchall()
            if len(rows) != 1 or type(rows[0][0]) is not bytes or len(rows[0][0]) != 16:
                raise Isolated("invalid archive layout")
            layout = rows[0][0].hex()
        segments = ()
        if "segments22" in tables or "online22" in tables:
            if "history" in tables or layout == "plain" or not {"segments22", "online22"} <= tables:
                raise Isolated("incomplete archive layout")
            segments = tuple(db.execute("SELECT start,stop,seal FROM segments22 ORDER BY start"))
            if not segments:
                raise Isolated("empty archive catalog")
        elif "history" not in tables:
            raise Isolated("missing control log")

        count, head, last = 0, bytes(32), None
        for n, prev, data, link in self._rows(db, segments):
            decode(data)
            if type(n) is not int or n != count or prev != head or digest(n, prev, data) != link:
                raise Isolated("broken control history")
            count, head, last = n+1, link, data
        tip = db.execute("SELECT k,n,hash FROM tip").fetchall()
        if (not count or tip != [(1, count-1, head)]
                or (segments and segments[-1][1] >= count)):
            raise Isolated("missing live tip or truncated log")
        return _History(segments, layout, count, last, head)

    @contextmanager
    def _transaction(self, *, write=False, readonly=False):
        # Ordinary opens can recover SQLite journals after a stopped writer.
        conn = (sqlite3.connect(self.path.as_uri()+"?mode=ro", uri=True)
                if readonly else self._open())
        with closing(conn) as db, db:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db, self._checked(db)

    def verify(self):
        with self._transaction(readonly=True) as (_, history):
            return history.describe()

    def mirror(self, destination):
        """Copy immutable segments only. The database remains the sole authority."""
        destination = Path(destination).resolve(strict=True)
        if not destination.is_dir() or self.directory.samefile(destination):
            raise ValueError("use a separate existing archive directory")
        with self._transaction(readonly=True) as (_, h):
            if not h.segments:
                raise ValueError("nothing to mirror")
            parent = bytes(32)
            for start, stop, seal in h.segments:
                entries = read(self.directory, seal, start, stop, parent)

                def source():
                    nonlocal parent
                    for n, _, data, parent in entries:
                        yield n, data

                if publish(destination, start, stop, parent, source()) != seal:
                    raise Isolated("inconsistent mirror")
            return h.describe()

    def record(self, index):
        """Look up the original state by ordinal only after verifying the whole chain."""
        with self._transaction(readonly=True) as (db, h):
            if type(index) is not int or not 0 <= index < h.count:
                raise ValueError("ordinal out of range")
            for n, _, data, _ in self._rows(db, h.segments):
                if n == index:
                    return decode(data)
        raise Isolated("record disappeared")

    def history(self):
        with self._transaction() as (db, h):
            for _, _, data, _ in self._rows(db, h.segments):
                yield decode(data)

    def snapshot(self):
        with self._transaction() as (_, h):
            return decode(h.last), h.tip.hex()

    @contextmanager
    def edit(self):
        with self._transaction(write=True) as (db, h):
            state = decode(h.last)
            yield state
            data = pack(state)
            if data != h.last:
                decode(data)
                link = digest(h.count, h.tip, data)
                db.execute("INSERT INTO "+h.table+" VALUES(?,?,?,?)", (h.count, h.tip, data, link))
                db.execute("UPDATE tip SET n=?,hash=? WHERE k=1", (h.count, link))

    def _move(self, db, h, stop):
        if stop is None:
            db.executemany("INSERT INTO online22 VALUES(?,?,?,?)", self._archived(h.segments))
            db.execute("DROP TABLE segments22")
            db.execute("ALTER TABLE online22 RENAME TO history")
        else:
            first = db.execute("SELECT prev FROM "+h.table+" WHERE n=?", (h.first,)).fetchone()[0]
            rows = db.execute("SELECT n,data FROM "+h.table+" WHERE n<? ORDER BY n", (stop,))
            seal = publish(self.directory, h.first, stop, first, rows)
            if not h.segments:
                # Legacy readers and writers must fail instead of trusting a truncated chain.
                db.execute("ALTER TABLE history RENAME TO online22")
                db.execute("CREATE TABLE segments22(start INTEGER PRIMARY KEY, stop INTEGER, seal BLOB)")
            db.execute("INSERT INTO segments22 VALUES(?,?,?)", (h.first, stop, seal))
            deleted = db.execute("DELETE FROM online22 WHERE n<?", (stop,)).rowcount
            if deleted != stop-h.first:
                raise Isolated("unexpected archive prefix")
        db.execute("CREATE TABLE IF NOT EXISTS layout22(k INTEGER PRIMARY KEY CHECK(k=1), nonce BLOB)")
        db.execute("INSERT OR REPLACE INTO layout22 VALUES(1,?)", (secrets.token_bytes(16),))
        after = self._checked(db)
        if (after.tip != h.tip or after.count != h.count or after.first != (stop or 0)
                or after.last != h.last):
            raise Isolated("archive changed logical history")
        return after.describe()


def connect(config, directory):
    return bifrost_admin.connect(config, ledger_factory=lambda path: ArchiveLedger(path, directory))


def _validate(c):
    if not isinstance(c.log, ArchiveLedger):
        raise ValueError("use a SQLite archive adapter")
    state, tip = c.current()
    if state["mode"] != "frozen" or any(s["pending"] is not None for s in state["sides"]):
        raise Isolated("freeze and settle pending decisions first")
    for side, site in zip(state["sides"], c.sites):
        site.read().require(marker(side["stamp"]), side["at"])
    if c.preview()["tip"] != tip:
        raise Isolated("state changed during reconciliation")
    return tip


def _proposal(log, h, tip, keep):
    if tip != h.tip.hex():
        raise Isolated("different reconciliation tip")
    if keep is None:
        if not h.segments:
            raise ValueError("nothing to restore")
        action, start, stop = "restore", 0, h.first
    else:
        if type(keep) is not int or not 1 <= keep < h.count-h.first:
            raise ValueError("must move at least one record and keep at least the live tip")
        action, start, stop = "collect", h.first, h.count-keep
    locations = []
    for path in log.files:
        stat = path.stat()
        locations.append([stat.st_dev, stat.st_ino])
    plan = dict(h.describe(), action=action, start=start, stop=stop, locations=locations)
    return dict(plan, approval=sha256(pack(plan)).hexdigest())


def plan(control, *, keep=None):
    """With keep=N move a prefix and retain N rows. Without keep, rehydrate in place."""
    tip = _validate(control)
    with control.log._transaction() as (_, h):
        return _proposal(control.log, h, tip, keep)


def apply(control, approval, *, keep=None):
    """Recheck external evidence, then bind the exact local layout under a writer lock."""
    tip = _validate(control)
    log = control.log
    with log._transaction(write=True) as (db, h):
        p = _proposal(log, h, tip, keep)
        if p["approval"] != approval:
            raise Isolated("stale archive approval")
        return log._move(db, h, p["stop"] if keep is not None else None)


def main(argv=None):
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("directory", type=Path)
    cmds = parser.add_subparsers(dest="op", required=True)
    cmds.add_parser("verify")
    cmds.add_parser("at").add_argument("ordinal", type=int)
    cmds.add_parser("mirror").add_argument("destination", type=Path)
    for name in ("plan-collect", "collect", "plan-restore", "restore"):
        p = cmds.add_parser(name)
        if name.endswith("collect"):
            p.add_argument("keep", type=int)
        if not name.startswith("plan-"):
            p.add_argument("approval")
    cmds.add_parser("admin").add_argument("admin_command", nargs=REMAINDER)
    args = parser.parse_args(argv)
    if args.op == "admin":
        return bifrost_admin.main([str(args.config), *args.admin_command],
                                  ledger_factory=lambda p: ArchiveLedger(p, args.directory))
    try:
        if args.op in ("verify", "at", "mirror"):
            # Offline queries must open neither business endpoints nor their journals.
            control = json.loads(args.config.read_bytes())["control"]
            log = ArchiveLedger((args.config.parent/control).resolve(strict=True), args.directory)
            if args.op == "verify":
                report = log.verify()
            elif args.op == "mirror":
                report = log.mirror(args.destination)
            else:
                row = log.record(args.ordinal)
                report = dict(ordinal=args.ordinal, generation=row["generation"],
                              mode=row["mode"], event=row["event"][0])
        else:
            c = connect(args.config, args.directory)
            keep = getattr(args, "keep", None)
            if args.op.startswith("plan-"):
                report = plan(c, keep=keep)
            else:
                report = apply(c, args.approval, keep=keep)
        print(json.dumps(report, sort_keys=True))
        return 0
    except Exception as exc:
        print(json.dumps(dict(error=type(exc).__name__, operation=args.op)), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
