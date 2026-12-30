"""Keep in-flight callers alive across a restore, including the last pre-publication cut."""
from contextlib import ExitStack
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from p4_quorum import stopped as suspend

from gate import blocked, control
from module import Client, valkey
from p36_shards import stopped, run, X
from receipts import token
from regions import split
from stack import tikv, wait

H, S, Z, L, Y = (b"{demo}"+bytes([n]) for n in b"hszly")
READS = [("GET", X), ("HGET", H, "f"), ("SISMEMBER", S, "m"),
         ("ZSCORE", Z, "m"), ("LINDEX", L, 0)]
WRITES = [("SET", X, 99), ("HSET", H, "f", 9), ("SADD", S, "n"),
          ("ZADD", Z, 9, "m"), ("RPUSH", L, 2), ("MSET", X, 1, Y, 2)]


def run_case(root):
    path, atomic = root/"shards", root/"atomic"
    rid = token(3600000)
    with tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        assert c("BR.INCRBY", X, 42, "ID", rid) == 42
        assert c("BR.HSET", H, "f", "v") == c("BR.SADD", S, "m") == 1
        assert c("BR.ZADD", Z, 2, "m") == c("BR.RPUSH", L, 1) == 1
        assert c("BR.PEXPIRE", H, 600000) == 1
        # Guarantee a second import batch without depending on queue records.
        for n in range(150):
            assert c("BR.SET", f"{{demo}}pad{n}", n) == "OK"
        # Retain a pre-restore APPLYV frame for the original physical version.
        version = c("BR.GETV", X)[1]
        frame = ("BR.APPLYV", 1, X, version, "SET", b"late", "ID", token(600000)+b"late")
        run("export-shards", pd, path)
        run("export", pd, atomic)
    with tikv() as pd, ExitStack() as stack:
        split(pd)
        opts = f"pd_endpoints={pd}", "cache_entries=64"
        c = stack.enter_context(Client(stack.enter_context(valkey(*opts))))
        plain_port = stack.enter_context(valkey(f"pd_endpoints={pd}", "cache_entries=0"))
        plain = stack.enter_context(Client(plain_port))
        assert run("recovery-status", pd).endswith("state=ready incarnation=0")
        v = c("BR.GETV", X)[1]
        assert c("BR.GET", X) is c("BR.GET", X) is None
        late, _, reader = stack.enter_context(blocked(pd, "string_fill", ("BR.GET", X),
                                                       "cache_entries=32", timeout=100000))
        cond = ("BR.APPLYV", 1, X, v, "SET", 3, "ID", token(600000)+b"held")
        calls = [("BR."+cmd, *args) for cmd, *args in WRITES]+[cond]
        writers = [stack.enter_context(blocked(pd, "locking", cmd, timeout=100000)) for cmd in calls]
        transfer, mover = stack.enter_context(control("locking", pd, 903, 1, 1, 2))
        with stopped("import_part", "import", pd, path):
            assert plain("BR.GET", X).startswith("-ERR invalid")
            status = run("recovery-status", pd)
            assert status.endswith("state=isolated rows=128 manifest="+sha256(path.read_bytes()).hexdigest())
            for cmd, *args in READS+WRITES+[
                    ("GETV", X), ("MGET", X, Y), ("SLOTSCAN", X, 0),
                    ("RESULT", X, rid, "WITHSTATUS"), ("MGETV", X, Y), ("TYPE", X)]:
                assert c("BR."+cmd, *args).startswith("-ERR invalid"), cmd
            assert c(*cond).startswith("-ERR invalid")
            for args in [(pd,903), (pd,903,"check",1,1), (pd,903,"sweep",1,1),
                         (pd,903,1,1,2), ("import",pd,atomic), ("verify",pd,path),
                         ("export-shards",pd,root/"partial")]:
                run(*args, reject="invalid")
            assert run("recovery-status", pd) == status
            gate, _, sock = writers.pop(0)
            gate.resume()
            assert sock.read().startswith("-ERR invalid")
        with stopped("import_validated", "resume-import", pd, path):
            assert plain("BR.GET", X).startswith("-ERR invalid")
            assert c("BR.GET", X).startswith("-ERR invalid")
            assert "state=isolated" in run("recovery-status", pd)
        run("resume-import", pd, path)
        assert int(run("recovery-status", pd).split("incarnation=")[1]) > 0
        assert plain("BR.GET", X) == b"42"
        transfer.resume()
        out, err = mover.communicate(timeout=12)
        assert not out and mover.returncode == 1 and "invalid" in err
        for gate, _, sock in writers:
            gate.resume()
            assert sock.read().startswith("-ERR invalid")
        for _ in range(2):
            assert [c("BR."+cmd, *args) for cmd,*args in READS] == [b"42", b"v", 1, b"2", b"1"]
        assert c("BR.PTTL", H) > 0
        late.resume()
        assert reader.read() is None and reader("BR.GET", X) == b"42"
        assert c("BR.RESULT", X, rid, "WITHSTATUS") == [b"COMMITTED", 42]
        assert c("BR.RESULT", X, cond[-1], "WITHSTATUS") == [b"MISSING", None]
        run("verify", pd, path)
        assert c("BR.CAS", X, v, 1) == 0 and c(*frame) == [0, []]
        assert c("BR.RESULT", X, frame[-1], "WITHSTATUS") == [b"COMMITTED", [0, []]]
        assert c("BR.GET", X) == b"42"
        print("P40 matrix 7 writers 5 types 7 controls 2 cuts stale token denied", rid.hex())

    with tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        with control("import_empty", "import", pd, path) as (gate, proc):
            assert c("BR.SET", b"{unrelated}x", 8) == "OK"
            gate.resume()
            out, err = proc.communicate(timeout=20)
            assert proc.returncode == 1 and not out and "empty" in err, (out, err)
        assert c("BR.GET", b"{unrelated}x") == b"8" and c("BR.GET", X) is None
        assert run("recovery-status", pd).endswith("incarnation=0")
    with tikv() as pd, blocked(pd, "locking", ("BR.MSET", X, 8, Y, 1)) as (gate, _, sock):
        run("import", pd, atomic)
        gate.resume()
        assert sock.read().startswith("-ERR invalid")
        run("verify", pd, atomic)
    # Abandon all locks, including the creation barrier. Publication must
    # invalidate the stale prewrite even when the actual user keys are disjoint.
    stale = b"{not-in-image}revived"
    with tikv() as pd:
        split(pd)
        with blocked(pd, "staged", ("BR.INCRBY", stale, 9, "ID", rid), timeout=110000) as (gate, proc, sock):
            with suspend([proc]):
                time.sleep(21)
                run("import", pd, path)
                gate.resume()
            reply = sock.read()
            assert reply.startswith(("-UNKNOWN", "-ERR")), reply
            # A different Region may have just prewritten a secondary with its
            # own remaining TTL. Only read again, never retry the old write.
            def resolved():
                value = sock("BR.GET", stale)
                if isinstance(value, str) and value.startswith("-ERR"):
                    return False
                assert value is None, value
                return True
            wait(resolved, timeout=45)
            assert sock("BR.GET", stale) is None
            assert sock("BR.RESULT", stale, rid, "WITHSTATUS") == [b"MISSING", None]
            run("verify", pd, path)
            print("P40 revived", reply.split()[0], "disjoint MISSING")
    print("P40 creator first preserved 8 atomic import preserved 42")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        run_case(Path(tmp))
