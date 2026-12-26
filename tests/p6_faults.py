"""SMOVE and overlapping STORE at real transaction and quorum boundaries."""
from gate import slot
from module import Client, valkey
from p4_commit import BEFORE, check, inject
from p4_quorum import interrupt, run
from p6_set import F
from receipts import token
from restore import ctl
from stack import tikv


def initialize(warm, tag, store):
    src, dst = "{" + tag + "}x", "{" + tag + "}y"
    rid = token(300000)
    assert warm("BR.SADD", src, F, "left") == 2
    assert warm("BR.SADD", dst, "right") == 1
    for name, present in [(src, 1), (dst, 0)]:
        assert warm("BR.PEXPIRE", name, 300000) == 1
        assert warm("BR.SISMEMBER", name, F) == warm("BR.SISMEMBER", name, F) == present
    cmd = (("BR.SUNIONSTORE", dst, src, dst) if store else
           ("BR.SMOVE", src, dst, F, "ID", rid))
    return src, dst, rid, cmd


def verify_state(pd, tag, data, warm, fresh, store, committed):
    src, dst, rid, cmd = data
    left, right = {F, b"left"}, {b"right"}
    if committed:
        if store:
            right |= left
        else:
            left.remove(F)
            right.add(F)
    result = 1 if committed and not store else None
    for reader in (warm, fresh):
        for k, members in [(src, left), (dst, right)]:
            assert set(reader("BR.SMEMBERS", k)) == members, (tag, k, members)
            assert reader("BR.SISMEMBER", k, F) == int(F in members)
            assert reader("BR.SCARD", k) == len(members)
            ttl = reader("BR.PTTL", k)
            if k == dst and store and committed:
                assert ttl == -1
            else:
                assert 0 < ttl <= 300000
        assert reader("BR.RESULT", src, rid) == result
        assert set(reader("BR.SUNION", src, dst)) == left | right
        assert reader("BR.SINTERCARD", 2, src, dst) == len(left & right)
    if result == 1:
        assert fresh(*cmd) == 1
        assert fresh("BR.SMOVE", src, dst, "left", "ID", rid).startswith("-IDCONFLICT")
    revision = 4 + committed * (1 if store else 2)
    assert ctl(pd, slot(tag)).endswith(f" revision={revision}")
    # A distinct operation, issued once. On failure only gather read-only
    # evidence; never retry the write or infer rollback from a missing result.
    after = fresh("BR.SADD", src, "after")
    if after != 1:
        stats = fresh.stats()
        counters = {k: v for k, v in stats.items() if "timeout" in k or "unconfirmed" in k}
        raise AssertionError((tag, after, counters, warm("BR.SISMEMBER", src, "after")))

    assert warm("BR.SISMEMBER", src, "after") == 1


def prepare(pd, warm, tag, point, store):
    data = initialize(warm, tag, store)
    inject(pd, point, data[-1], 3 if store else 1)

    def verify(fresh):
        verify_state(pd, tag, data, warm, fresh, store, point not in BEFORE)
        print(tag, point, "SUNIONSTORE" if store else "SMOVE", "passed", flush=True)
    return verify


def quorum(pd, api, nodes, warm, majority, _field):
    tag = "set-noquorum" if majority else "set-election"
    data = initialize(warm, tag, False)
    src, _, rid, cmd = data
    read = ("BR.SISMEMBER", src, F)
    victim, reply = interrupt(pd, api, nodes, warm, majority, cmd, read, 1)
    with valkey(f"pd_endpoints={pd}", "timeout_ms=20000") as port, Client(port) as fresh:
        fresh.conn.settimeout(25)
        result = fresh("BR.RESULT", src, rid)
        assert result in (None, 1) and (reply != 1 or result == 1), (reply, result)
        verify_state(pd, tag, data, warm, fresh, False, result == 1)
        print(tag, "primary", victim, "reply", reply, "receipt", result, "passed", flush=True)


if __name__ == "__main__":
    with tikv() as pd:
        check(pd, prepare, "p6")
    run(scenario=quorum)
