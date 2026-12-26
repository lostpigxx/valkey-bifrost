"""Single winner, identical value ABA, deletion ABA and natural expiration."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from faults import same_lane
from module import Client
from p9_keys import A, B, F, SEED, put, read, run, wait
from p10_version import version


def race(port, call, n=12):
    start = Barrier(n, timeout=20)

    def work(i):
        with Client(port) as peer:
            start.wait()
            return call(peer, i)
    with ThreadPoolExecutor(n) as pool:
        return list(pool.map(work, range(n)))


def single(c, port):
    put(c, A, None)
    missing = version(c)
    assert c("BR.CASDEL", A, missing) == 0 and version(c) == missing
    assert c("BR.CAS", A, missing, F, "PX", 600000) == 1
    old = version(c)
    assert c("BR.CAS", A, old, 42, "KEEPTTL") == 1
    assert 0 < c("BR.PTTL", A) <= 600000
    assert c("BR.SET", A, F) == "OK"
    assert c("BR.CAS", A, old, "lost") == 0 and c("BR.GET", A) == F
    assert c("BR.CASDEL", A, old) == 0
    assert c("BR.CASDEL", A, version(c)) == 1
    assert c("BR.CAS", A, missing, "stale") == 0
    assert c("BR.CAS", A, version(c), F) == 1
    v = version(c)
    for args in [(v, 1, "PX", 0), (v, 1, "EX", 1), (v, 1, "KEEPTTL", "PX", 50),
                 (v[:-1], F), (v.upper(), F), (version(c, B), 1), (v, bytes(1048577))]:
        assert c("BR.CAS", A, *args).startswith("-ERR")
    assert c("BR.GETV", A) == [F, v]
    replies = race(port, lambda peer, i: peer("BR.CAS", A, v, i))
    assert sorted(replies) == [0]*11+[1], replies
    assert c("BR.GET", A) == str(replies.index(1)).encode()
    x, y = same_lane(10), same_lane(11)
    assert c("BR.MSET", x, 0, y, 0) == "OK"
    token = version(c, x)
    assert c("BR.INCR", y) == 1 and c("BR.CAS", x, token, 42) == 1
    for kind in SEED:
        put(c, A, kind)
        now = version(c)
        if kind != "string":
            assert c("BR.CAS", A, now, "alien").startswith("-WRONGTYPE")
        put(c, A, kind)
        before = read(c, A)
        assert c("BR.CASDEL", A, now) == 0 and read(c, A) == before
        assert c("BR.CASDEL", A, version(c)) == 1
        assert c("BR.TYPE", A) == "none"
    assert c("BR.CAS", A, version(c), b"", "PX", 150) == 1
    deadline = version(c)
    wait(lambda: c("BR.TYPE", A) == "none")
    assert c("BR.CAS", A, deadline, 1) == 0
    assert c("BR.CAS", A, version(c), 1) == 1 and c("BR.PTTL", A) == -1


if __name__ == "__main__":
    run(single)
