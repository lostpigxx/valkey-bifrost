"""Read-only journal faults and interrupted storage archive publication."""
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from unittest.mock import patch

from gate import control, crash
from module import valkey
from p14_client import Client, Unresolved, fails
from p36_shards import run
from bifrost_durable import backup_sqlite
from stack import tikv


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
    with TemporaryDirectory() as tmp, tikv() as pd, valkey(f"pd_endpoints={pd}") as port:
        root = Path(tmp)
        journal(root, port)
        rust_files(root, pd)
