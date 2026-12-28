"""Controlled file faults, no system-wide or disk-space changes."""
from contextlib import closing
import errno
import os
from pathlib import Path
from shutil import copyfile
import sqlite3
from tempfile import TemporaryDirectory
from unittest.mock import patch

from gate import control, crash
from p14_client import Client, Unresolved, fails
from p17_sqlite import SQLiteInbox, NS, INTENT, ATTEMPT, KEY
from p24_restore import cluster, queues, Dynamic, publish, Isolated
from p25_bundle import save
from p36_shards import run
from bifrost_bundle import verify, seal
from bifrost_control import pack
from bifrost_durable import backup_sqlite, check_sqlite
from bifrost_transfer import checkpoint
from bifrost_evidence import Evidence
import bifrost_durable as durable
import bifrost_segments as segments


def wal(root):
    path, old, image = root/"wal", root/"old", root/"image"
    box = SQLiteInbox(path, NS)
    with closing(box._connect()) as writer:
        assert writer.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        box.consume(INTENT, ATTEMPT)
        assert box.value(b"score") == b"10"
        fails(ValueError, lambda: check_sqlite(path))
        copyfile(path, old)
        assert SQLiteInbox(old, NS).value(b"score") is None
        writer.execute("BEGIN IMMEDIATE")
        writer.execute("UPDATE relay_data SET value=x'3939' WHERE ns=?", (NS,))
        backup_sqlite(path, image)
        fresh = SQLiteInbox(image, NS)
        assert fresh.value(b"score") == b"10" and fresh.lookup(KEY) == INTENT
        writer.rollback()
        assert fresh.value(b"score") == box.value(b"score")
        fails(FileExistsError, lambda: backup_sqlite(path, image))
        # A real SQLITE_FULL limited to this temporary database.
        before = writer.execute("PRAGMA page_count").fetchone()[0]
        writer.execute(f"PRAGMA max_page_count={before}")
        err = fails(sqlite3.OperationalError, lambda: writer.execute(
            "INSERT INTO relay_data VALUES(?,?,zeroblob(1048576))", (NS, b"capacity")))
        assert err.sqlite_errorcode == sqlite3.SQLITE_FULL
        assert box.value(b"capacity") is None and box.value(b"score") == b"10"
    print("P37 SQLite WAL main-only stale, uncommitted excluded, SQLITE_FULL rollback 10")


def short_write(out, data):
    class Short:
        def write(self, body):
            return out.write(body[:-1])
    checked_write(Short(), data)


checked_write = durable.write_full


def files(root, pd, raw):
    group = p, a, b, c = queues(root/"queues", raw)
    publish(Dynamic.enroll(p, [a, b, c]), b"first")
    path, pin, items = save(root/"media", pd, group)
    proof = Evidence(p)
    operations = [lambda dst: checkpoint(p, dst), lambda dst: seal(dst, **items),
                  lambda dst: proof.export(dst),
                  lambda dst: segments.publish(dst, 0, 1, bytes(32), [(0, pack(dict(n=0)))])]
    for i, operation in enumerate(operations):
        module = segments if i == 3 else durable
        for j, (obj, method, problem) in enumerate((
                (module, "write_full", short_write), (os, "fsync", OSError(errno.ENOSPC, "full")),
                (os, "link", OSError(errno.EROFS, "read-only")),
                (module, "sync_directory", OSError(errno.EIO, "directory")))):
            folder = root/f"case-{i}-{j}"
            folder.mkdir()
            dst = folder if i == 3 else folder/"evidence"
            with patch.object(obj, method, side_effect=problem):
                fails(OSError, lambda: operation(dst))
            saved = list(folder.iterdir())
            assert len(saved) == int(j == 3)
            if saved:
                if i == 0:
                    assert saved[0].read_bytes() == next(iter(items["controls"].values())).read_bytes()
                elif i == 1:
                    assert verify(saved[0], pin, **items)
                elif i == 2:
                    proof.verify(saved[0])
                else:
                    assert len(list(segments.read(folder, bytes.fromhex(saved[0].stem), 0, 1, bytes(32)))) == 1
    for name in ("business", "sqlite"):
        broken = root/("truncated-"+name)
        src = items[name] if name == "business" else next(iter(items[name].values()))
        broken.write_bytes(src.read_bytes()[:32])
        altered = broken if name == "business" else dict.fromkeys(items[name], broken)
        fails(Isolated, lambda: seal(root/"unsafe", **dict(items, **{name: altered})))
        assert not (root/"unsafe").exists()
    assert verify(path, pin, **items)
    print("P37 C19 B25 E18 segments 16 storage faults, two incomplete images rejected")


def journal(root, port):
    client = Client(root/"journal", port=port)
    key = b"{demo}journal"
    version = client.read("BR.GETV", key)[1]
    connect = client._db
    def readonly():
        db = connect()
        db.execute("PRAGMA query_only=ON")
        return db
    with patch.object(client, "_db", readonly), patch.object(client, "_request",
                                            side_effect=AssertionError("sent without journal")):
        err = fails(sqlite3.OperationalError, lambda: client.write("BR.CAS", key, version, b"10"))
        assert err.sqlite_errorcode == sqlite3.SQLITE_READONLY
    assert not client.pending()
    backup_sqlite(client.path, root/"stale-journal")
    request = client._request
    def lose_log(parts):
        answer = request(parts)
        client._db = readonly
        return answer
    with patch.object(client, "_request", lose_log):
        ticket = fails(Unresolved, lambda: client.applyv((key, version, "SET", b"10"))).ticket
    client = Client(client.path, port=port)
    assert client.pending() == [ticket]
    fails(KeyError, lambda: Client(root/"stale-journal", port=port).resolve(ticket.id))
    result = client.resolve(ticket.id, refresh=True)
    assert result.applied and not client.pending()
    assert client.read("BR.GETV", key) == [b"10", result.versions[0]]
    print("P37 journal", ticket.id.hex(), "COMMITTED 10 readonly before and after send")


def rust_files(root, pd):
    for op in ("export", "export-shards"):
        for i, point in enumerate(("file_written", "file_synced", "file_linked", "directory_synced")):
            path = root/(op+point)
            with control(point, op, pd, path) as (_, proc):
                crash(proc)
            if op == "export":
                assert path.exists() == (i >= 2)
            else:
                # Interrupt the timestamp anchor, before any manifest can be visible.
                assert not path.exists()
                if i >= 2:
                    run("resume-export", pd, path)
            if path.exists():
                run("verify", pd, path)
    print("P37 eight killed publications, no partial manifest")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        wal(root)
        with cluster() as (pd, raw):
            journal(root, raw.conn.getpeername()[1])
            files(root, pd, raw)
            rust_files(root, pd)
