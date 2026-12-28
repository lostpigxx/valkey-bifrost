"""Binary RESP2 client for Bifrost conditional transactions. No implicit retry."""
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
import secrets
import socket
import sqlite3
import struct
import time
import zlib


class ServerError(Exception):
    """An explicit RESP error, including routing and authority failures."""


class ProtocolError(Exception):
    pass


@dataclass(frozen=True)
class Ticket:
    id: bytes
    key: bytes
    command: bytes
    label: bytes


@dataclass(frozen=True)
class Result:
    ticket: Ticket
    applied: bool
    versions: tuple[bytes, ...] = ()


class Unresolved(Exception):
    """Only a result query or external reconciliation can settle this write."""

    def __init__(self, ticket, reason):
        super().__init__(ticket.id, str(reason))
        self.ticket = ticket
        self.reason = reason


def _bytes(value):
    if isinstance(value, bytes):
        return value
    if isinstance(value, str):
        return value.encode("utf-8")
    if type(value) is int:
        return str(value).encode("ascii")
    raise TypeError("expected bytes, str or int")


def _read(stream, depth=0):
    line = stream.readline(8192)
    if depth > 5 or len(line) < 3 or not line.endswith(b"\r\n"):
        raise ProtocolError("truncated or malformed response")
    tag, payload = line[:1], line[1:-2]
    if tag == b"-":
        raise ServerError(payload.decode("utf-8", "replace"))
    if tag == b"+":
        return payload
    if tag not in (b":", b"*", b"$"):
        raise ProtocolError("expected a RESP2 reply")
    try:
        n = int(payload)
    except ValueError as exc:
        raise ProtocolError("invalid RESP2 number") from exc
    if str(n).encode() != payload:
        raise ProtocolError("noncanonical RESP2 number")
    if tag == b":":
        return n
    if n == -1:
        return None
    if tag == b"*" and 0 <= n <= 1024:
        return [_read(stream, depth+1) for _ in range(n)]
    if tag == b"$" and 0 <= n <= 2**20:
        data = stream.read(n)
        if len(data) == n and stream.read(2) == b"\r\n":
            return data
    raise ProtocolError("invalid RESP2 length or framing")


class Client:
    """One direct, unauthenticated DB 0 endpoint. Journal on a persistent local disk."""

    _reads = {b"BR.GETV", b"BR.MGETV", b"BR.VERSION", b"BR.MVERSION",
              b"BR.HGETV", b"BR.HMGETV", b"BR.SLOTSCAN"}
    _writes = {b"BR.CAS", b"BR.CASDEL", b"BR.HCAS", b"BR.MCAS", b"BR.CASTTL", b"BR.APPLY", b"BR.APPLYV"}

    def __init__(self, journal, *, host="127.0.0.1", port=6379, timeout=10):
        if not str(journal) or str(journal) == ":memory:":
            raise ValueError("a persistent journal file is required")
        self.path = Path(journal).absolute()
        self.address = host, port
        self.timeout = timeout
        with closing(self._db()) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS writes(
                id BLOB PRIMARY KEY, key BLOB NOT NULL, command BLOB NOT NULL,
                label BLOB NOT NULL, result INTEGER CHECK(result IN (0,1)), error TEXT,
                CHECK(result IS NULL OR error IS NULL))""")
            db.execute("""CREATE TABLE IF NOT EXISTS grants(
                id BLOB PRIMARY KEY, width INTEGER NOT NULL, tokens BLOB)""")

    def _db(self):
        db = sqlite3.connect(self.path, timeout=10)
        try:
            db.execute("PRAGMA synchronous=FULL")
            if db.execute("PRAGMA journal_mode").fetchone()[0] in ("memory", "off"):
                raise sqlite3.OperationalError("persistent client journal required")
            return db
        except BaseException:
            db.close()
            raise

    def _request(self, parts):
        raw = b"*%d\r\n" % len(parts) + b"".join(
            b"$%d\r\n" % len(v)+v+b"\r\n" for v in parts)
        with socket.create_connection(self.address, timeout=self.timeout) as sock:
            sock.sendall(raw)
            with sock.makefile("rb") as stream:
                return _read(stream)

    def read(self, command, *args):
        name = _bytes(command).upper()
        if name not in self._reads:
            raise ValueError("unsupported read")
        return self._request((name, *map(_bytes, args)))

    def pending(self):
        with closing(self._db()) as db:
            return [Ticket(*row) for row in db.execute(
                "SELECT id,key,command,label FROM writes "
                "WHERE result IS NULL AND error IS NULL ORDER BY rowid")]

    @staticmethod
    def _versions(ticket, value, tokens, width):
        if (type(value) is not int or value not in (0, 1)
                or not isinstance(tokens, list) or type(width) is not int
                or not 1 <= width <= 12 or len(tokens) != value*width):
            raise Unresolved(ticket, "invalid grant count")
        identity = None
        keys = set()
        for token in tokens:
            if (not isinstance(token, bytes) or not 110 <= len(token) <= 8302
                    or len(token) % 2 or token.strip(b"0123456789abcdef")):
                raise Unresolved(ticket, "invalid version")
            raw = bytes.fromhex(token.decode("ascii"))
            body, crc = raw[:-4], raw[-4:]
            if body[:2] != b"V1" or zlib.crc32(body).to_bytes(4, "big") != crc:
                raise Unresolved(ticket, "damaged version")
            cluster, restore, owner, epoch, _, expires, kind = struct.unpack(">6QB", body[2:51])
            key = body[51:]
            if not owner or not epoch or kind > 5 or (not kind and expires):
                raise Unresolved(ticket, "invalid version fields")
            if not keys:
                if key != ticket.key:
                    raise Unresolved(ticket, "wrong primary key")
                identity = cluster, restore, owner, epoch
            if identity != (cluster, restore, owner, epoch) or key in keys:
                raise Unresolved(ticket, "inconsistent version identities")
            keys.add(key)
        return tuple(tokens)

    def _finish(self, ticket, value=None, error=None):
        versions = ()
        versioned = error is None and ticket.command == b"BR.APPLYV"
        if versioned:
            if not isinstance(value, list) or len(value) != 2:
                raise Unresolved(ticket, "invalid versioned result")
            value, tokens = value
        if error is None and (type(value) is not int or value not in (0, 1)):
            raise Unresolved(ticket, "unexpected write result")
        try:
            with closing(self._db()) as db, db:
                db.execute("UPDATE writes SET result=?,error=? WHERE id=? "
                           "AND result IS NULL AND error IS NULL", (value, error, ticket.id))
                if versioned:
                    grant = db.execute("SELECT width,tokens FROM grants WHERE id=?", (ticket.id,)).fetchone()
                    if grant is None:
                        raise Unresolved(ticket, "missing grant metadata")
                    versions = self._versions(ticket, value, tokens, grant[0])
                    data = b" ".join(versions)
                    if grant[1] is not None and grant[1] != data:
                        raise Unresolved(ticket, "inconsistent grant")
                    db.execute("UPDATE grants SET tokens=? WHERE id=?", (data, ticket.id))
                row = db.execute("SELECT result,error FROM writes WHERE id=?", (ticket.id,)).fetchone()
                if row != (value, error):
                    raise Unresolved(ticket, "inconsistent journal outcome")
        except sqlite3.Error as exc:
            raise Unresolved(ticket, exc) from exc
        return Result(ticket, bool(value), versions)

    def write(self, command, *args, label=b"", retention_ms=3600000, before_send=None):
        name = _bytes(command).upper()
        if name not in self._writes:
            raise ValueError("unsupported write")
        parts = tuple(map(_bytes, args))
        index = int(name in (b"BR.MCAS", b"BR.APPLY", b"BR.APPLYV"))
        if len(parts) <= index or type(retention_ms) is not int or not 0 < retention_ms <= 86400000:
            raise ValueError("missing key or invalid retention")
        deadline = time.time_ns()//1000000 + retention_ms
        rid = f"{deadline}:{secrets.token_hex(16)}".encode()
        ticket = Ticket(rid, parts[index], name, _bytes(label))
        # Commit before opening the socket. The journal deliberately lacks
        # the operand list, so even process recovery cannot reissue the write.
        with closing(self._db()) as db, db:
            db.execute("INSERT INTO writes(id,key,command,label) VALUES (?,?,?,?)",
                       (rid, ticket.key, name, ticket.label))
            if name == b"BR.APPLYV":
                width = int(parts[0])
                if not 1 <= width <= 12:
                    raise ValueError("expected 1..12 actions")
                db.execute("INSERT INTO grants(id,width) VALUES (?,?)", (rid, width))
        # The recovery authority can bind this exact ticket after local durability.
        # If it refuses, leave the ticket unresolved and never open the socket.
        if before_send is not None:
            before_send(ticket)
        try:
            value = self._request((name, *parts, b"ID", rid))
        except ServerError as exc:
            if str(exc).split(" ", 1)[0] in {"UNKNOWN", "TIMEOUT", "UNBLOCKED", "IDEXPIRED"}:
                raise Unresolved(ticket, exc) from exc
            self._finish(ticket, error=str(exc))
            raise
        except (OSError, ProtocolError) as exc:
            raise Unresolved(ticket, exc) from exc
        return self._finish(ticket, value)

    def apply(self, *groups, **options):
        if not 1 <= len(groups) <= 8:
            raise ValueError("expected 1..8 actions")
        return self.write("BR.APPLY", len(groups), *(x for group in groups for x in group), **options)

    def applyv(self, *groups, **options):
        if not 1 <= len(groups) <= 12:
            raise ValueError("expected 1..12 actions")
        return self.write("BR.APPLYV", len(groups), *(x for group in groups for x in group), **options)

    def resolve(self, request_id, *, refresh=False):
        """Consult a terminal local result or send exactly one read-only query."""
        with closing(self._db()) as db:
            row = db.execute("SELECT w.id,key,command,label,result,error,width,tokens FROM writes w "
                             "LEFT JOIN grants g ON w.id=g.id WHERE w.id=?",
                             (_bytes(request_id),)).fetchone()
        if row is None:
            raise KeyError(request_id)
        ticket = Ticket(*row[:4])
        if row[5] is not None:
            raise ServerError(row[5])
        if row[4] is not None and not refresh:
            versions = ()
            if ticket.command == b"BR.APPLYV":
                if not isinstance(row[7], bytes):
                    raise Unresolved(ticket, "missing saved versions")
                tokens = row[7].split(b" ") if row[7] else []
                versions = self._versions(ticket, row[4], tokens, row[6])
            return Result(ticket, bool(row[4]), versions)
        try:
            result = self._request((b"BR.RESULT", ticket.key, ticket.id, b"WITHSTATUS"))
        except (OSError, ProtocolError, ServerError) as exc:
            raise Unresolved(ticket, exc) from exc
        if result == [b"MISSING", None]:
            raise Unresolved(ticket, "MISSING")
        if not isinstance(result, list) or len(result) != 2 or result[0] != b"COMMITTED":
            raise Unresolved(ticket, "invalid status")
        return self._finish(ticket, result[1])

    def reconcile(self):
        """Read-only remote checks of a snapshot of pending tickets. Never retry writes."""
        answers = []
        for ticket in self.pending():
            try:
                answers.append(self.resolve(ticket.id, refresh=True))
            except Unresolved as exc:
                answers.append(exc)
        return answers
