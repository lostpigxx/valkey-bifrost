"""ZSet failures across actual prewrite, primary, secondary and quorum edges."""
from gate import slot
from module import Client, valkey
from p4_commit import BEFORE, check, inject
from p4_quorum import interrupt, run
from p6_set import F
from receipts import token
from regions import local_api
from restore import ctl
from stack import tikv, wait


def split_indexes(pd):
    cut = "0600000000000000F8"
    api = local_api(pd)

    def separated():
        return any(r["start_key"].upper() == cut for r in api("regions")["regions"])

    api("regions/split", {"split_keys": [cut]})
    wait(separated)
    return separated


def initialize(c, tag, store):
    x, y = "{"+tag+"}x", "{"+tag+"}y"
    rid = token(300000)
    assert c("BR.ZADD", x, 4, F, 5, "x") == 2
    assert c("BR.ZADD", y, 2, F, 3, "y") == 2
    assert c("BR.PEXPIRE", x, 300000) == 1
    assert c("BR.ZSCORE", x, F) == c("BR.ZSCORE", x, F) == b"4"
    cmd = (("BR.ZUNIONSTORE", x, 2, x, y) if store else
           ("BR.ZINCRBY", x, "1.5", F, "ID", rid))
    return x, y, rid, cmd


def verify_state(pd, tag, data, warm, fresh, store, committed):
    x, y, rid, cmd = data
    old = [F, b"4", b"x", b"5"]
    updated = ([b"y", b"3", b"x", b"5", F, b"6"] if store else [b"x", b"5", F, b"5.5"])
    expected = updated if committed else old
    result = b"5.5" if committed and not store else None
    for c in (warm, fresh):
        assert c("BR.ZRANGE", x, 0, -1, "WITHSCORES") == expected, tag
        assert c("BR.ZSCORE", x, F) == (expected[-1] if committed else b"4")
        assert c("BR.ZRANGE", y, 0, -1, "WITHSCORES") == [F, b"2", b"y", b"3"]
        assert c("BR.RESULT", x, rid) == result
        ttl = c("BR.PTTL", x)
        assert ttl == -1 if store and committed else 0 < ttl <= 300000
    if result is not None:
        assert fresh(*cmd) == result
        assert fresh("BR.ZINCRBY", x, 2, F, "ID", rid).startswith("-IDCONFLICT")
    assert ctl(pd, slot(tag)).endswith(f" revision={3+int(committed)}")
    assert ctl(pd, slot(tag), "check", 1, 1).endswith(f"retired={4 if store and committed else 0}")
    assert fresh("BR.ZADD", x, 8, "after") == 1
    assert warm("BR.ZSCORE", x, "after") == b"8"


def prepare(pd, warm, tag, point, store):
    if tag == "p7c0":
        separated = split_indexes(pd)
    data = initialize(warm, tag, store)
    inject(pd, point, data[-1], 3 if store else b"5.5")

    def verify(fresh):
        verify_state(pd, tag, data, warm, fresh, store, point not in BEFORE)
        if tag == "p7c0":
            assert separated()
        print(tag, point, "ZUNIONSTORE" if store else "ZINCRBY", "passed", flush=True)
    return verify


def quorum(pd, api, nodes, warm, majority, _field):
    tag = "z-noquorum" if majority else "z-election"
    data = initialize(warm, tag, False)
    x, _, rid, cmd = data
    victim, reply = interrupt(pd, api, nodes, warm, majority, cmd, ("BR.ZSCORE", x, F), b"5.5")
    with valkey(f"pd_endpoints={pd}", "timeout_ms=20000") as port, Client(port) as fresh:
        fresh.conn.settimeout(25)
        result = fresh("BR.RESULT", x, rid)
        assert result in (None, b"5.5") and (reply != b"5.5" or result == b"5.5")
        verify_state(pd, tag, data, warm, fresh, False, result is not None)
        print(tag, "primary", victim, "reply", reply, "receipt", result, "passed", flush=True)


if __name__ == "__main__":
    with tikv() as endpoint:
        check(endpoint, prepare, "p7")
    run(scenario=quorum)
