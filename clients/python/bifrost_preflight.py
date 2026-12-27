"""Read-only reconciliation across a stopped group. No admission or control edits."""
from contextlib import closing
from hashlib import sha256

from bifrost_audit import check, balances, _balances
from bifrost_evidence import Evidence
from bifrost_control import pack
from bifrost_dataset import InFlight, Isolated, SQLiteSite
from bifrost_inbox import scan


class _Inspection:
    """Use actual observed markers for guarded reads, including interrupted rotations.

    Keep the real mode and history. This view deliberately has no log.edit.
    The caller validates the transition prefix and pins the exact tip and locations.
    """
    def __init__(self, control, tip, locations):
        self._control = control
        self.route, self.sites = control.route, control.sites
        self.source, self.consumer = control.source, control.consumer
        self._route = control._route
        self._state, self._tip = control.current()
        if self._tip != tip:
            raise InFlight("control changed before inspection")
        self._rows = tuple(control.log.history())
        self.log = self
        self._views = []
        for site, side, where in zip(self.sites, self._state["sides"], locations, strict=True):
            view = site.read()
            choices = {side["stamp"], *side.get("next", {}).values()}
            if (side["pending"] is not None or view.location != where or not view.stamp
                    or view.stamp.encode().hex() not in choices):
                raise Isolated("unsettled, relocated or inconsistent recovery site")
            self._views.append(view)
        self.verify()

    def verify(self):
        if ([site.read() for site in self.sites] != self._views
                or self._control.current() != self.current() or self._rows[-1] != self._state):
            raise InFlight("recovery group changed during inspection")

    def history(self):
        return iter(self._rows)

    def current(self):
        return self._state, self._tip

    def check(self, generation=None):
        if generation not in (None, self._state["generation"]):
            raise Isolated("different inspection generation")
        return self._state, self._views

    def read_side(self, index, generation):
        view = self.check(generation)[1][index]
        return view.stamp, view.location


def _contents(site):
    """Hash complete logical namespaces, excluding only separately checked DS18."""
    digest = sha256()
    def add(*fields):
        for field in fields:
            digest.update(len(field).to_bytes(8, "big"))
            digest.update(field)

    if isinstance(site, SQLiteSite):
        inbox = site.inbox
        with closing(inbox._connect()) as db:
            db.execute("BEGIN")
            for table, columns in (("relay_inbox", "k,record"), ("relay_data", "k,value"),
                                   ("relay_retired", "k,attempt,record")):
                for row in db.execute(f"SELECT {columns} FROM {table} WHERE ns=? ORDER BY {columns}",
                                      (inbox.namespace,)):
                    add(table.encode(), *row)
    else:
        q = site.queue
        for k in sorted(scan(q.client, q.prefix, 32)):
            if k == site.key:
                continue
            value, token = q.client.read("BR.GETV", k)
            if value is None or any(bytes.fromhex(token.decode())[42:50]):
                raise Isolated("wait for all leases to expire before recovery")
            add(k, value)
    return digest.hexdigest()


def reconcile(inventory, left, right, entries, tips):
    """Compare all original obligations, then every durable queue and SQLite value."""
    producer = inventory["producer"][4]
    sides = []
    for routes, frontier, original in zip((left, right), tips, (True, False), strict=True):
        group = {}
        for key, c in routes.items():
            locations = ([side["at"] for side in c.current()[0]["sides"]] if original
                         else [at for at, _ in entries[key]["move"]["bases"]])
            group[key] = _Inspection(c, frontier[key], locations)
        for key, c in group.items():
            proof = Evidence(c)
            _balances(c.sites[0], proof.completions.values())
            if key == producer:
                balances(c, proof)
        report = check(group[producer], [c for k, c in group.items() if k != producer])
        for field in ("producer", "version", "head", "members", "history"):
            if pack(inventory[field]) != pack(report[field]):
                raise Isolated(f"recovery differs from inventory in {field}")
        sides.append(group)
    hashes = {}
    for key in left:
        hashes[key] = []
        for index, (a, b) in enumerate(zip(left[key].sites, right[key].sites, strict=True)):
            fingerprint = _contents(a)
            if fingerprint != _contents(b):
                raise Isolated(f"business data differs on {key} side {index}")
            hashes[key].append(fingerprint)
    for group in sides:
        for view in group.values():
            view.verify()
    return dict(inventory=inventory["digest"], namespaces=hashes,
                events=len(inventory["history"]), members=len(inventory["members"]),
                unfinished=sum(r["status"] != "delivered" for r in inventory["history"]))
