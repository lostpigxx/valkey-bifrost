"""Atomic metadata rows and hash projections including duplicates and null."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from gate import blocked
from module import Client, valkey
from p9_keys import A, B, F, KEYS, SEED, put, run
from p10_version import version
from regions import split
from stack import tikv, wait


def projection(c, port):
    for proto in (2, 3):
        assert c("HELLO", proto)
        for key, kind in zip(KEYS, SEED):
            put(c, key, kind)
        put(c, A, None)
        names = [*KEYS, A, KEYS[1]]
        cmds = ("BR.MVERSION", *names)
        assert c("COMMAND", "GETKEYS", *cmds) == names
        assert c(*cmds) == [[*c("BR.VERSION", k), -2 if k == A else -1] for k in names]
        assert c("BR.MVERSION", A, "other").startswith("-CROSSSLOT")
        assert c("BR.MVERSION", *([A]*17)).startswith("-ERR")
        assert c("BR.HMGETV", A, F, F) == [[None, None], version(c)]
        assert c("BR.HMGETV", KEYS[0], F).startswith("-WRONGTYPE")
        assert c("BR.HMGETV", A).startswith("-ERR")
        assert c("BR.HMGETV", A, *range(17)).startswith("-ERR")
        assert c("BR.HMGETV", A, bytes(1025)).startswith("-ERR")
        k = KEYS[1]
        fields = (F, b"", b"absent", F)
        assert c("COMMAND", "GETKEYS", "BR.HMGETV", k, *fields) == [k]
        vs, old = c("BR.HMGETV", k, *fields)
        assert vs == [b"", F, None, b""] and old == version(c, k)
        assert c("BR.PEXPIRE", k, 300) == 1
        a, b = c("BR.MVERSION", k, k)
        assert a == b and a[0] == "hash" and a[1] != old and 0 < a[2] <= 300
        wait(lambda: c("BR.TYPE", k) == "none")
        assert c("BR.MVERSION", k) == [["none", version(c, k), -2]]
        assert c("BR.HMGETV", k, F) == [[None], version(c, k)]
    assert c("HELLO", 2)


def race(c, port):
    put(c, A, "list")
    put(c, B, None)
    start = Barrier(2)
    def move():
        with Client(port) as other:
            start.wait()
            for i in range(200):
                x, y = (A, B) if i % 2 == 0 else (B, A)
                assert other("BR.RENAME", x, y) == "OK"
    with ThreadPoolExecutor(1) as pool:
        worker = pool.submit(move)
        start.wait()
        for _ in range(250):
            x, y, z = c("BR.MVERSION", A, B, A)
            assert x == z and {(r[0], r[2]) for r in (x, y)} == {("none", -2), ("list", -1)}
        worker.result()


def pause():
    with tikv() as pd:
        separated = split(pd)
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            put(c, A, "hash")
            v = version(c)
            with blocked(pd, "version_field", ("BR.HMGETV", A, F, b"", F)) as (gate, _, r):
                assert c("BR.DEL", A) == 1 and c("BR.HSET", A, F, "later") == 1
                gate.resume()
                assert r.read() == [[b"", F, b""], v]
            assert c("BR.HCAS", A, v, F, "stale") == 0
        assert separated()
        print("Hash replacement between lookup stages preserved the projected snapshot")


if __name__ == "__main__":
    run(projection, race)
    pause()
