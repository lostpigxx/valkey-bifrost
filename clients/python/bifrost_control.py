"""Recovery authority. Keep this database outside both restore domains."""
from contextlib import closing, contextmanager
from hashlib import sha256
from pathlib import Path
from os import PathLike
from typing import ContextManager, Iterator, Protocol
import json
import secrets
import sqlite3

from bifrost import Unresolved
from bifrost_dataset import Isolated, InFlight, Stamp, Site, SQLiteSite
from bifrost_inbox import name
from bifrost_sqlite import SQLiteInbox


def pack(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True).encode("ascii")


def marker(raw):
    return None if raw is None else Stamp.parse(bytes.fromhex(raw))


def digest(index, parent, data):
    return sha256(index.to_bytes(8, "big")+parent+data).digest()


class ControlLog(Protocol):
    """An edit either extends its exact snapshot or fails. Never retry its body."""

    @property
    def files(self) -> tuple[Path, ...]: ...
    def exists(self) -> bool: ...
    def create(self, state: dict) -> None: ...
    def history(self) -> Iterator[dict]: ...
    def edit(self) -> ContextManager[dict]: ...
    def snapshot(self) -> tuple[dict, str]: ...


class Ledger:
    """Each committed state has an ordinal, parent, payload checksum and separate tip."""

    def __init__(self, path):
        self.path = Path(path).absolute()

    @property
    def files(self):
        return (self.path,)

    def exists(self):
        return self.path.exists()

    def _open(self):
        db = sqlite3.connect(self.path.as_uri()+"?mode=rw", uri=True, timeout=15)
        try:
            db.execute("PRAGMA synchronous=FULL")
            if db.execute("PRAGMA journal_mode").fetchone()[0] in ("memory", "off"):
                raise Isolated("persistent control journal required")
            return db
        except BaseException:
            db.close()
            raise

    def create(self, state):
        self.path.touch(mode=0o600, exist_ok=False)
        with closing(self._open()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("CREATE TABLE history(n INTEGER PRIMARY KEY, prev BLOB, data BLOB, hash BLOB)")
            db.execute("CREATE TABLE tip(k INTEGER PRIMARY KEY CHECK(k=1), n INTEGER, hash BLOB)")
            self._append(db, 0, bytes(32), pack(state))

    @staticmethod
    def _append(db, index, parent, data):
        link = digest(index, parent, data)
        db.execute("INSERT INTO history VALUES(?,?,?,?)", (index, parent, data, link))
        db.execute("INSERT OR REPLACE INTO tip VALUES(1,?,?)", (index, link))

    @staticmethod
    def _last(db):
        row = db.execute("SELECT n,prev,data,hash FROM history ORDER BY n DESC LIMIT 1").fetchone()
        if row is None:
            raise Isolated("empty control history")
        n, prev, data, link = row
        if (digest(n, prev, data) != link
                or db.execute("SELECT n,hash FROM tip").fetchall() != [(n, link)]):
            raise Isolated("broken control tip")
        return n, data, link

    def history(self):
        with closing(self._open()) as db, db:
            db.execute("BEGIN")
            end, _, head = self._last(db)
            parent = bytes(32)
            for i, (n, prev, data, link) in enumerate(db.execute("SELECT * FROM history ORDER BY n")):
                if n != i or parent != prev or digest(n, prev, data) != link:
                    raise Isolated("broken control history")
                parent = link
                yield json.loads(data)
            if parent != head or end != i:
                raise Isolated("truncated control history")

    @contextmanager
    def edit(self):
        with closing(self._open()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            n, raw, head = self._last(db)
            state = json.loads(raw)
            yield state
            data = pack(state)
            if data != raw:
                self._append(db, n+1, head, data)

    def snapshot(self):
        with closing(self._open()) as db, db:
            db.execute("BEGIN")
            _, raw, head = self._last(db)
            return json.loads(raw), head.hex()


def _side(stamp, view):
    return dict(stamp=stamp.encode().hex(), at=view.location, pending=None)


class Control:
    """One independent authority per route. No I/O to a peer inside a ledger transaction."""

    def __init__(self, path, source_queue, destination, *, source, consumer):
        self.log: ControlLog = Ledger(path) if isinstance(path, (PathLike, str)) else path
        target = SQLiteSite(destination) if isinstance(destination, SQLiteInbox) else Site(destination)
        self.sites = (Site(source_queue), target)
        self.source, self.consumer = source, consumer
        self.route = [name(source).decode(), name(consumer).decode(), *(s.name.hex() for s in self.sites)]
        files = [*self.log.files, source_queue.client.path,
                 destination.path if isinstance(target, SQLiteSite) else destination.client.path]
        existing = [p.stat() for p in files if p.exists()]
        if (len(set(p.resolve() for p in files)) != len(files)
                or len({(s.st_dev, s.st_ino) for s in existing}) != len(existing)):
            raise ValueError("independent storage and client journals required")
        self._datasets = None
        if self.log.exists():
            for state in self.log.history():
                self._route(state)

    def _validate_location(self, location):
        validate = getattr(self.log, "validate_site", None)
        if validate is not None and ":" not in location:
            validate(location)

    def _route(self, state):
        if state["route"] != self.route or len(state["sides"]) != 2:
            raise Isolated("different route")
        for side in state["sides"]:
            self._validate_location(side["at"])
            if "to" in side:
                self._validate_location(side["to"])
        stamps = [marker(side["stamp"]) for side in state["sides"]]
        datasets = tuple(s.dataset for s in stamps)
        if datasets[0] == datasets[1] or self._datasets not in (None, datasets):
            raise Isolated("authority dataset changed")
        self._datasets = datasets
        if state["mode"] != "changing" and any(s.generation != state["generation"] for s in stamps):
            raise Isolated("inconsistent generation")

    def current(self):
        state, tip = self.log.snapshot()
        self._route(state)
        return state, tip

    def provision(self):
        """Explicit offline creation only. Never adopt populated or unknown storage."""
        if self.sites[0].name == self.sites[1].name:
            raise ValueError("use distinct source and target queue names")
        views = [site.read() for site in self.sites]
        for view in views:
            self._validate_location(view.location)
        if any(v.stamp is not None or not s.empty() for s, v in zip(self.sites, views)):
            raise Isolated("not an empty namespace")
        plan = secrets.token_hex(16)
        sides = [_side(Stamp.fresh(), v) for v in views]
        self.log.create(dict(route=self.route, mode="enrolling", generation=1, sides=sides,
                             plan=plan, event=["enroll"]))
        self.resume(plan)
        return plan

    def read_side(self, index, generation):
        state, _ = self.current()
        if state["mode"] != "active" or state["generation"] != generation:
            raise Isolated("worker generation expired")
        if any(side["pending"] for side in state["sides"]):
            raise InFlight("pending write")
        side = state["sides"][index]
        return marker(side["stamp"]), side["at"]

    def check(self, generation=None):
        state, tip = self.current()
        if state["mode"] != "active" or generation not in (None, state["generation"]):
            raise Isolated("inactive or old generation")
        views = []
        for site, side in zip(self.sites, state["sides"]):
            if side["pending"] is not None:
                raise InFlight("unsettled operation")
            views.append(site.read().require(marker(side["stamp"]), side["at"]))
        if self.current()[1] != tip:
            raise InFlight("route changed during inspection")
        return state, views

    def freeze(self):
        """Stop admissions. A previously sent write may still arrive at a peer."""
        with self.log.edit() as state:
            self._route(state)
            if state["mode"] == "frozen":
                return
            if state["mode"] != "active":
                raise Isolated("finish the current plan")
            state.update(mode="frozen", event=["freeze"])

    @staticmethod
    def _choices(side):
        options = [side["stamp"]]
        if side["pending"]:
            options.append(side["pending"]["after"])
        return options

    def preview(self):
        """Read-only. The approval binds two observations to the exact control tip."""
        state, tip = self.current()
        if state["mode"] != "frozen":
            raise Isolated("freeze first")
        bases = []
        for site, side in zip(self.sites, state["sides"]):
            view = site.read()
            self._validate_location(view.location)
            if view.stamp is None or view.stamp.encode().hex() not in self._choices(side):
                raise Isolated("missing, foreign or rolled-back dataset")
            if (side["pending"] and view.location != side["at"]
                    and view.stamp == marker(side["stamp"])):
                # A CAS at the replacement cannot fence a command still in flight
                # on the original instance. Do not certify its absence.
                raise Isolated("unsettled original must be fenced on original storage")
            bases.append([view.location, view.stamp.encode().hex()])
        # Account for a proven but not yet locally settled remote transition.
        from bifrost_evidence import Evidence
        proof = Evidence(self)
        for index, (side, (_, observed)) in enumerate(zip(state["sides"], bases)):
            if observed != side["stamp"]:
                proof._include(index, side["pending"])
        proof.require_consistent()
        if self.current()[1] != tip:
            raise InFlight("authority changed during planning")
        return dict(plan=sha256(pack([tip, bases])).hexdigest(), tip=tip, bases=bases,
                    generation=state["generation"]+1)

    def rotate(self, plan):
        state, _ = self.current()
        if state["plan"] == plan and state["mode"] in ("changing", "active"):
            return self.resume(plan)
        approved = self.preview()
        if plan != approved["plan"]:
            raise Isolated("stale approval")
        with self.log.edit() as state:
            self._route(state)
            if state["mode"] != "frozen" or state["generation"]+1 != approved["generation"]:
                raise Isolated("plan superseded")
            for side, (at, observed) in zip(state["sides"], approved["bases"]):
                choices = self._choices(side)
                # A prepared business command can win the CAS just before the
                # fence. Distinct successors preserve which branch actually won.
                side["next"] = {raw: marker(raw).advance(rotate=True).encode().hex()
                                for raw in choices[choices.index(observed):]}
                side["to"] = at
            state.update(mode="changing", plan=plan, event=["rotate", plan])
        return self.resume(plan)

    def resume(self, plan):
        """Only conditional metadata transitions. Never resubmit a business command."""
        for i, site in enumerate(self.sites):
            state, _ = self.current()
            if plan != state["plan"] or state["mode"] not in ("enrolling", "changing", "active"):
                raise Isolated("wrong plan")
            if state["mode"] == "active":
                return self.check()[0]["generation"]
            side = state["sides"][i]
            initial = state["mode"] == "enrolling"
            if not initial and "next" not in side:
                continue
            mapping = {None: side["stamp"]} if initial else side["next"]
            at = side["at"] if initial else side["to"]
            view = site.read()
            if view.location != at:
                raise Isolated("switched storage during recovery")
            actual = view.stamp and view.stamp.encode().hex()
            if actual in mapping:
                if initial and not site.empty():
                    raise Isolated("namespace became nonempty")
                successor = marker(mapping[actual])
                try:
                    applied = site.replace(view, successor)
                except Unresolved:
                    # An exact, planned nonce on the approved instance proves
                    # the metadata transition. Never retry the send here.
                    seen = site.read()
                    if seen.location != at or seen.stamp != successor:
                        raise
                else:
                    if not applied:
                        raise InFlight("marker race, inspect plan again")
                    site.read().require(successor, at)
                actual = mapping[actual]
            reverse = {v: k for k, v in mapping.items()}
            if actual not in reverse:
                raise Isolated("unexpected recovery branch")
            if not initial:
                with self.log.edit() as now:
                    if now["plan"] != plan:
                        raise Isolated("plan changed")
                    if now["sides"][i] == side:
                        won = reverse[actual] != side["stamp"]
                        now["sides"][i] = _side(marker(actual), view)
                        now["event"] = ["fenced", i, won, side["pending"]]
        state, _ = self.current()
        for site, side in zip(self.sites, state["sides"]):
            site.read().require(marker(side["stamp"]), side["at"])
        from bifrost_evidence import Evidence
        Evidence(self).require_consistent()
        with self.log.edit() as now:
            if now != state or now["plan"] != plan or now["mode"] not in ("enrolling", "changing"):
                raise InFlight("recheck plan")
            if now["mode"] == "changing":
                now["generation"] += 1
            now.update(mode="active", event=["activated", plan])
            return now["generation"]
