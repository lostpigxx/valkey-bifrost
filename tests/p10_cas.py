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


def multi(c, port):
    guard = b"{demo}guard"
    put(c, guard, "list")
    assert c("BR.MSET", A, 100, B, 200) == "OK"
    assert c("BR.PEXPIRE", A, 600000) == 1
    vec = c("BR.MGETV", A, B)
    x, y = (v for _, v in vec)
    g = version(c, guard)
    cmd = ("BR.MCAS", 2, A, x, 70, B, y, 230, "CHECK", 1, guard, g)
    assert c("COMMAND", "GETKEYS", *cmd) == [A, B, guard]
    assert c("BR.RPUSH", guard, "invalidate") == 4
    assert c(*cmd) == 0 and c("BR.MGETV", A, B) == vec
    for args in [(0,), (1, A, x), (2, A, x, 1, A, x, 1), (1, A, x, 1, "CHECK", 1, A, x),
                 (1, A, x, 1, "CHECK", 0), (1, A, x, 1, "CHECK", 1, guard),
                 (1, A, x, "CHECK", "CHECK", 2, guard, g), (13, A, x, 1)]:
        assert c("BR.MCAS", *args).startswith("-ERR")
    assert c("BR.MCAS", 1, A, x, 3, "CHECK", 1, "other", g).startswith("-CROSSSLOT")
    assert c("BR.MCAS", 2, A, x, 1, "other", y, 2).startswith("-CROSSSLOT")
    g = version(c, guard)
    assert c("BR.MCAS", 2, A, x, 1, guard, g, 12).startswith("-WRONGTYPE")
    assert c("BR.MGETV", A, B) == vec and version(c, guard) == g
    assert c(*cmd[:-1], g) == 1 and c("BR.MGET", A, B) == [b"70", b"230"]
    assert c(*cmd[:-1], g) == 0 and 0 < c("BR.PTTL", A) <= 600000 and version(c, guard) == g
    x, y = (v for _, v in c("BR.MGETV", A, B))
    assert c("BR.INCR", B) == 231
    assert c("BR.MCAS", 2, A, x, 0, B, y, 300) == 0
    assert c("BR.GETV", A) == [b"70", x]
    names = [same_lane(i) for i in range(12)]
    args = [v for i, key in enumerate(names) for v in (key, version(c, key), i)]
    assert c("BR.MCAS", 12, *args) == 1
    assert c("BR.MGET", *names) == [str(i).encode() for i in range(12)]
    assert c("BR.MCAS", 12, *args) == 0
    # Both a read dependency and a write can be names that never existed.
    assert c("BR.MCAS", 1, b"{demo}new", version(c, b"{demo}new"), F, "CHECK", 1,
             b"{demo}missing", version(c, b"{demo}missing")) == 1


def hashed(c, port):
    put(c, A, None)
    missing, v = c("BR.HGETV", A, F)
    assert missing is None and c("BR.HCAS", A, v, F, b"") == 1
    assert c("BR.PEXPIRE", A, 600000) == 1
    old = version(c)
    assert c("BR.HSET", A, "other", "value") == 1
    assert c("BR.HCAS", A, old, F, "stale") == 0
    value, v = c("BR.HGETV", A, F)
    assert value == b""
    replies = race(port, lambda peer, i: peer("BR.HCAS", A, v, F, i))
    assert sorted(replies) == [0]*11+[1], replies
    assert c("BR.HGET", A, F) == str(replies.index(1)).encode()
    assert c("BR.HCAS", A, version(c), b"", F) == 1
    assert c("BR.HLEN", A) == 3 and 0 < c("BR.PTTL", A) <= 600000
    for kind in SEED:
        put(c, B, kind)
        g = version(c, B)
        if kind != "hash":
            assert c("BR.HCAS", B, g, F, F).startswith("-WRONGTYPE")
        key = b"{demo}checked"
        prev = version(c, key)
        check = ("BR.MCAS", 1, key, prev, F, "CHECK", 1, B, g)
        put(c, B, kind)
        assert c(*check) == 0 and version(c, key) == prev
        assert c(*check[:-1], version(c, B)) == 1
    assert c("BR.HCAS", A, version(c), bytes(1025), F).startswith("-ERR")
    assert c("BR.HCAS", A, version(c), F, bytes(1048577)).startswith("-ERR")
    assert c("BR.HCAS", A, version(c), F, bytes(1048576)) == 1
    assert c("BR.HGETV", A, F) == [bytes(1048576), version(c)]
    assert c("BR.PEXPIRE", A, 100) == 1
    old = version(c)
    wait(lambda: c("BR.TYPE", A) == "none")
    assert c("BR.HCAS", A, old, F, 1) == 0
    assert c("BR.HCAS", A, version(c), F, 2) == 1
    assert c("BR.HLEN", A) == 1 and c("BR.PTTL", A) == -1


if __name__ == "__main__":
    run(single, multi, hashed)
