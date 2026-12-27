"""Identity and conditional progress markers for dedicated Bifrost and SQLite namespaces."""
from contextlib import closing
from dataclasses import dataclass
import secrets
import struct
import zlib

from bifrost import Client, Ticket
from bifrost_inbox import Inbox, scan
from bifrost_sqlite import SQLiteInbox


class Isolated(Exception):
    """Missing, inconsistent or stale evidence. Do not dispatch."""


class InFlight(Isolated):
    """Resolve or fence the outstanding operation before proceeding."""


@dataclass(frozen=True)
class Stamp:
    dataset: bytes
    generation: int
    revision: int
    nonce: bytes

    @classmethod
    def fresh(cls):
        return cls(secrets.token_bytes(16), 1, 0, secrets.token_bytes(16))

    def advance(self, *, rotate=False):
        return Stamp(self.dataset, self.generation+int(rotate), self.revision+1,
                     secrets.token_bytes(16))

    def encode(self):
        if (not isinstance(self.dataset, bytes) or len(self.dataset) != 16
                or not isinstance(self.nonce, bytes) or len(self.nonce) != 16
                or type(self.generation) is not int or type(self.revision) is not int
                or not 1 <= self.generation <= self.revision+1 < 2**64):
            raise Isolated("invalid marker")
        raw = struct.pack(">4s16sQQ16s", b"DS18", self.dataset, self.generation,
                          self.revision, self.nonce)
        return raw+zlib.crc32(raw).to_bytes(4, "big")

    @classmethod
    def parse(cls, raw):
        if type(raw) is not bytes or len(raw) != 56:
            raise Isolated("missing or truncated marker")
        stamp = cls(*struct.unpack(">16sQQ16s", raw[4:-4]))
        if stamp.encode() != raw:
            raise Isolated("damaged marker")
        return stamp


@dataclass(frozen=True)
class View:
    stamp: Stamp | None
    location: str
    version: bytes = b""

    def require(self, stamp, location):
        if stamp is None or self.stamp != stamp or self.location != location:
            raise Isolated("wrong dataset, generation, progress or storage instance")
        return self


class Site:
    """A queue-local marker. The V1 token also binds the PD and restore identities."""

    def __init__(self, queue):
        self.queue = queue
        # Bind protected and legacy queues separately even if their user names match.
        self.name = getattr(queue, "route_name", Inbox(queue).destination)
        self.key = queue.prefix+b"dataset18"

    def read(self):
        return self.decode(self.queue.client.read("BR.GETV", self.key))

    def decode(self, row):
        raw, token = row
        Client._versions(Ticket(b"", self.key, b"", b""), 1, [token], 1)
        body = bytes.fromhex(token.decode("ascii"))
        if any(body[42:50]) or bool(body[50]) != (raw is not None):
            raise Isolated("marker cannot expire")
        return View(None if raw is None else Stamp.parse(raw), body[2:18].hex(), token)

    def empty(self):
        return next(scan(self.queue.client, self.queue.prefix, 8), None) is None

    def term(self, view, new):
        return self.key, view.version, "SET", new.encode()

    def replace(self, view, new):
        return self.queue.client.applyv(self.term(view, new), label=b"stamp:"+new.nonce).applied


class SQLiteSite:
    def __init__(self, inbox: SQLiteInbox):
        self.inbox = inbox
        self.name = inbox.destination

    def _location(self):
        info = self.inbox.path.stat()
        return f"{info.st_dev}:{info.st_ino}"

    def _read(self, db):
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='relay_identity'").fetchone():
            return View(None, self._location())
        row = db.execute("SELECT stamp FROM relay_identity WHERE ns=?", (self.inbox.namespace,)).fetchone()
        return View(None if row is None else Stamp.parse(row[0]), self._location())

    def read(self):
        with closing(self.inbox._connect()) as db:
            return self._read(db)

    def empty(self):
        with closing(self.inbox._connect()) as db:
            return self._read(db).stamp is None and not any(
                db.execute("SELECT 1 FROM "+table+" WHERE ns=? LIMIT 1", (self.inbox.namespace,)).fetchone()
                for table in ("relay_inbox", "relay_retired", "relay_data"))

    def update(self, db, view, new):
        if not db.in_transaction or self._read(db) != view:
            raise Isolated("SQLite marker changed")
        db.execute("CREATE TABLE IF NOT EXISTS relay_identity(ns BLOB PRIMARY KEY, stamp BLOB NOT NULL)")
        db.execute("INSERT INTO relay_identity VALUES(?,?) ON CONFLICT(ns) DO UPDATE SET stamp=excluded.stamp",
                   (self.inbox.namespace, new.encode()))

    def replace(self, view, new):
        with closing(self.inbox._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if self._read(db) != view:
                return False
            self.update(db, view, new)
            return True
