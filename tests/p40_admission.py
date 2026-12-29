"""An in-flight writer cannot commit across an import into an empty cluster."""
from pathlib import Path
from tempfile import TemporaryDirectory

from gate import blocked
from module import Client, valkey
from p36_shards import run, X
from receipts import token
from stack import tikv


def race(path):
    rid = token(3600000)
    with tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Client(port) as peer:
        assert peer("BR.INCRBY", X, 42, "ID", rid) == 42
        run("export-shards", pd, path)
    stale = token(3600000)
    with tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Client(port) as peer:
        with blocked(pd, "locking", ("BR.INCRBY", X, 9, "ID", stale)) as (gate, _, sock):
            run("import", pd, path)
            assert peer("BR.GET", X) == b"42"
            gate.resume()
            reply = sock.read()
        assert peer("BR.RESULT", X, rid, "WITHSTATUS") == [b"COMMITTED", 42]
        assert reply.startswith("-ERR"), reply
        assert peer("BR.GET", X) == b"42"
        assert peer("BR.RESULT", X, stale, "WITHSTATUS") == [b"MISSING", None]
        run("verify", pd, path)
        print("P40 isolated", rid.hex(), stale.hex(), "42 MISSING")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        race(Path(tmp)/"snapshot")
