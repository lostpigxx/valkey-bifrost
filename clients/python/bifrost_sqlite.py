"""One SQLite transaction for a local consumer's data, Inbox and attempt checks."""
from contextlib import closing
from pathlib import Path
import sqlite3

import bifrost_business as business
from bifrost_inbox import name, decode, match, check_attempt, Retired, EventKey, event_suffix


class SQLiteInbox:
    """One persistent database, multiple isolated binary destination namespaces."""

    def __init__(self, path, namespace):
        if not str(path) or str(path) == ":memory:":
            raise ValueError("Inbox needs a persistent database")
        self.path = Path(path).absolute()
        self.destination = b"sqlite:"+name(namespace)
        self.namespace = namespace
        with closing(self._connect()) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS relay_inbox(
                    ns BLOB, k BLOB, record BLOB NOT NULL, PRIMARY KEY(ns,k));
                CREATE TABLE IF NOT EXISTS relay_retired(
                    ns BLOB, k BLOB, attempt BLOB, record BLOB NOT NULL, PRIMARY KEY(ns,k,attempt));
                CREATE TABLE IF NOT EXISTS relay_data(
                    ns BLOB, k BLOB, value BLOB NOT NULL, PRIMARY KEY(ns,k));
            """)

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=15)
        try:
            db.execute("PRAGMA synchronous=FULL")
            if db.execute("PRAGMA journal_mode").fetchone()[0] in ("memory", "off"):
                raise ValueError("persistent rollback journal or WAL required")
            return db
        except BaseException:
            db.close()
            raise

    def _value(self, db, key):
        row = db.execute("SELECT value FROM relay_data WHERE ns=? AND k=?",
                         (self.namespace, key)).fetchone()
        return None if row is None else business.binary(row[0])

    def value(self, key):
        name(key)
        with closing(self._connect()) as db:
            return self._value(db, key)

    def _lookup(self, db, key):
        row = db.execute("SELECT record FROM relay_inbox WHERE ns=? AND k=?",
                         (self.namespace, key.encode())).fetchone()
        return None if row is None else decode(row[0], key)

    def lookup(self, key):
        with closing(self._connect()) as db:
            return self._lookup(db, key)

    def _apply(self, db, intent):
        keys = [action.name for action in intent.changes]
        rows = [(self._value(db, k), None) for k in keys]
        for key, _, kind, *args in business.plan(intent.changes, keys, rows):
            if kind == "CHECK":
                continue
            value = str(args[0]).encode() if kind == "KEEP" else args[0]
            db.execute("INSERT INTO relay_data VALUES(?,?,?) "
                       "ON CONFLICT(ns,k) DO UPDATE SET value=excluded.value",
                       (self.namespace, key, value))

    def _transaction(self, intent, attempt, retire):
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            return self._inside(db, intent, attempt, retire)

    def _inside(self, db, intent, attempt, retire):
        """Caller owns the same write transaction through commit."""
        data = intent.encode()
        identity = (self.namespace, intent.key.encode(), check_attempt(attempt))
        existing = match(intent, self._lookup(db, intent.key))
        if existing is not None:
            return existing
        row = db.execute("SELECT record FROM relay_retired WHERE ns=? AND k=? AND attempt=?",
                         identity).fetchone()
        if row is not None:
            match(intent, decode(row[0], intent.key))
            if not retire:
                raise Retired(intent.key)
            return None
        if retire:
            db.execute("INSERT INTO relay_retired VALUES(?,?,?,?)", (*identity, data))
            return None
        self._apply(db, intent)
        db.execute("INSERT INTO relay_inbox VALUES(?,?,?)", (*identity[:2], data))
        return intent

    def consume(self, intent, attempt):
        return self._transaction(intent, attempt, False)

    def retired(self, intent, attempt):
        with closing(self._connect()) as db:
            row = db.execute("SELECT record FROM relay_retired WHERE ns=? AND k=? AND attempt=?",
                             (self.namespace, intent.key.encode(), check_attempt(attempt))).fetchone()
            if row is None:
                return False
            match(intent, decode(row[0], intent.key))
            return True

    def retire(self, intent, attempt):
        return self._transaction(intent, attempt, True)

    def events(self, source, consumer, prefix, page_size):
        group = EventKey(source, consumer, prefix).prefix()
        with closing(self._connect()) as db:
            rows = db.execute("SELECT k FROM relay_inbox WHERE ns=? ORDER BY k", (self.namespace,))
            while batch := rows.fetchmany(page_size):
                for (key,) in batch:
                    if key.startswith(group+prefix.hex().encode()):
                        yield event_suffix(key[len(group):], prefix)
