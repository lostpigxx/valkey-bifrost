"""Binary RESP2 client for Bifrost conditional transactions. No implicit retry."""
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
import secrets
import socket
import sqlite3
import time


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
    _writes = {b"BR.CAS", b"BR.CASDEL", b"BR.HCAS", b"BR.MCAS", b"BR.CASTTL", b"BR.APPLY"}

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

    def _db(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.execute("PRAGMA synchronous=FULL")
        return db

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

    def _finish(self, ticket, value=None, error=None):
        if error is None and (type(value) is not int or value not in (0, 1)):
            raise Unresolved(ticket, "unexpected write result")
        try:
            with closing(self._db()) as db, db:
                db.execute("UPDATE writes SET result=?,error=? WHERE id=? "
                           "AND result IS NULL AND error IS NULL", (value, error, ticket.id))
                row = db.execute("SELECT result,error FROM writes WHERE id=?", (ticket.id,)).fetchone()
                if row != (value, error):
                    raise Unresolved(ticket, "inconsistent journal outcome")
        except sqlite3.Error as exc:
            raise Unresolved(ticket, exc) from exc
        return Result(ticket, bool(value))

    def write(self, command, *args, label=b"", retention_ms=3600000):
        name = _bytes(command).upper()
        if name not in self._writes:
            raise ValueError("unsupported write")
        parts = tuple(map(_bytes, args))
        index = int(name in (b"BR.MCAS", b"BR.APPLY"))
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

    def resolve(self, request_id):
        """Consult a terminal local result or send exactly one read-only query."""
        with closing(self._db()) as db:
            row = db.execute("SELECT id,key,command,label,result,error FROM writes WHERE id=?",
                             (_bytes(request_id),)).fetchone()
        if row is None:
            raise KeyError(request_id)
        ticket = Ticket(*row[:4])
        if row[5] is not None:
            raise ServerError(row[5])
        if row[4] is not None:
            return Result(ticket, bool(row[4]))
        try:
            result = self._request((b"BR.RESULT", ticket.key, ticket.id, b"WITHSTATUS"))
        except (OSError, ProtocolError, ServerError) as exc:
            raise Unresolved(ticket, exc) from exc
        if result == [b"MISSING", None]:
            raise Unresolved(ticket, "MISSING")
        if not isinstance(result, list) or len(result) != 2 or result[0] != b"COMMITTED":
            raise Unresolved(ticket, "invalid status")
        return self._finish(ticket, result[1])
