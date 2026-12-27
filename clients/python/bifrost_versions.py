"""Canonical subscription changes. A version only joins the chain on producer commit."""
from dataclasses import dataclass
from hashlib import sha256
import json

from bifrost_business import Completion
from bifrost_control import pack
from bifrost_dataset import Isolated
from bifrost_subscriptions import _manifest, _record


RESERVED = b"\0p24:"
VERSION = RESERVED+b"v:"
EXIT = RESERVED+b"exit:"
ROOT = bytes(40)


def _op(n):
    return VERSION+n.to_bytes(8, "big")


def _route(route):
    if not isinstance(route, list) or len(route) != 6:
        raise ValueError("invalid route")
    origin, consumer, src, dst, left, right = map(bytes.fromhex, route)
    if (not 1 <= len(origin) <= 128 or not 1 <= len(consumer) <= 128
            or len(left) != 16 or len(right) != 16
            or [v.hex() for v in (origin,consumer,src,dst,left,right)] != route):
        raise ValueError("invalid route encoding")
    for endpoint in (src,dst):
        tag, identifier = endpoint.split(b":")
        if tag not in (b"bfq20", b"sqlite") or not 2 <= len(identifier) <= 256:
            raise ValueError("P24 requires protected queues")
        if bytes.fromhex(identifier.decode()).hex().encode() != identifier:
            raise ValueError("bad endpoint")
    if not src.startswith(b"bfq20:"):
        raise ValueError("P24 requires a protected source")
    return consumer


@dataclass(frozen=True)
class Version:
    number: int
    token: bytes
    record: Completion
    members: dict


class Timeline:
    """Replay canonical version and exit records in independent commit order."""
    def __init__(self, producer):
        _route(producer)
        self.producer = producer
        self.versions = []
        self.joined = {}      # source dataset -> first version
        self.identities = {}
        self.retired = {}     # source dataset -> removal version
        self.exited = set()
        self.datasets = set(producer[4:])

    @property
    def head(self):
        return self.versions[-1].token if self.versions else ROOT

    def propose(self, members):
        members = list(members)
        for row in members:
            _route(row)
        manifest = _manifest(self.producer,members)
        n = len(self.versions)+1
        body = b"V24"+self.head+manifest
        return _record(_op(n), body+sha256(body).digest())

    def _next(self, record):
        body = record.result
        _, _, rows = json.loads(body[43:-32])
        if record != self.propose(rows):
            raise ValueError("foreign, stale or noncanonical membership")
        new = {bytes.fromhex(r[1]):r for r in rows}
        old = self.versions[-1].members if self.versions else {}
        added, removed = new.keys()-old.keys(), old.keys()-new.keys()
        if self.versions and (len(added)+len(removed) != 1
                              or any(old[k] != new[k] for k in old.keys() & new.keys())):
            raise ValueError("expected one immutable membership change")
        for name in added:
            if self.datasets.intersection(new[name][4:]):
                raise ValueError("a data set already belongs to an earlier subscription")
            if any(self.identities[d][1] == name.hex() for d in self.retired.keys()-self.exited):
                raise ValueError("drain and exit the previous subscriber first")
        n = len(self.versions)+1
        v = Version(n, n.to_bytes(8,"big")+body[-32:], record, new)
        for name in added:
            row = new[name]
            self.identities[row[4]] = row
            self.joined[row[4]] = n
            self.datasets.update(row[4:])
        for name in removed:
            self.retired[old[name][4]] = n
        self.versions.append(v)
        return v

    def exit_record(self, row):
        key = row[4]
        if self.identities.get(key) != row or key not in self.retired:
            raise Isolated("not a draining subscriber")
        removed = self.versions[self.retired[key]-1]
        return _record(EXIT+bytes.fromhex(key), pack(["X24",removed.token.hex(),row]))

    def observe(self, record):
        try:
            if record.operation_id.startswith(EXIT):
                tag, token, row = json.loads(record.result)
                _route(row)
                if row[4] in self.exited or record != self.exit_record(row):
                    raise ValueError("invalid exit")
                self.exited.add(row[4])
                return None
            return self._next(record)
        except (TypeError, ValueError, IndexError, KeyError, RecursionError) as exc:
            raise Isolated("invalid subscription history") from exc

    def binding(self, token):
        # Unversioned events are legal only before the first activation.
        if token != (self.head if self.versions else b""):
            raise Isolated("publication used a different subscription version")
        return max(1,len(self.versions))

    def status(self, row):
        key = row[4]
        if self.identities.get(key) != row:
            return "absent"
        if key in self.exited:
            return "exited"
        return "draining" if key in self.retired else "active"
