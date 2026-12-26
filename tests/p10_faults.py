"""Real single and split Region boundaries for each conditional result."""
from contextlib import ExitStack
import time

from gate import slot
from module import Client, valkey
from p4_commit import AFTER, BEFORE, inject
from p4_quorum import interrupt, run
from p9_keys import F
from p10_version import version
from receipts import token
from regions import local_api, split
from restore import ctl
from stack import tikv, wait

KINDS = ("cas", "del", "pair", "hash", "conflict")


def prepare(c, tag, kind):
    x, y = ("{"+tag+"}x").encode(), ("{"+tag+"}y").encode()
    rid = token(900000)
    stale = version(c, x)
    if kind == "hash":
        assert c("BR.HSET", x, F, 10) == 1 and c("BR.SET", y, 20) == "OK"
    else:
        assert c("BR.MSET", x, 10, y, 20) == "OK"
    assert c("BR.PEXPIRE", x, 900000) == 1
    a, b = version(c, x), version(c, y)
    get = ("BR.HGET", x, F) if kind == "hash" else ("BR.GET", x)
    assert c(*get) == c(*get) == b"10" and c("BR.GET", y) == b"20"
    op, after = {
        "cas": (("BR.CAS", x, a, 11, "KEEPTTL"), [b"11", b"20"]),
        "del": (("BR.CASDEL", x, a), [None, b"20"]),
        "pair": (("BR.MCAS", 2, x, a, 9, y, b, 21), [b"9", b"21"]),
        "hash": (("BR.HCAS", x, a, F, 12), [b"12", b"20"]),
        "conflict": (("BR.CAS", x, stale, 0), [b"10", b"20"]),
    }[kind]
    return x, y, rid, (*op, "ID", rid), int(kind != "conflict"), get, after, a, b


def verify(pd, warm, fresh, tag, data, committed):
    x, y, rid, cmd, expected, get, after, a, b = data
    pair = after if committed else [b"10", b"20"]
    status = [b"COMMITTED", expected] if committed else [b"MISSING", None]
    for c in (warm, fresh):
        assert c("BR.RESULT", x, rid, "WITHSTATUS") == status
        assert [c(*get), c("BR.GET", y)] == pair, (tag, pair)
        assert (version(c, x) != a) == (pair[0] != b"10")
        assert (version(c, y) != b) == (pair[1] != b"20")
        ttl = c("BR.PTTL", x)
        assert ttl == -2 if pair[0] is None else 0 < ttl <= 900000
    if committed:
        assert fresh(*cmd) == expected
        assert fresh("BR.INCRBY", x, 1, "ID", rid).startswith("-IDCONFLICT")
    rev = 3+committed+(pair[1] != b"20")
    assert ctl(pd, slot(tag)).endswith(f" revision={rev}")
    assert ctl(pd, slot(tag), "check", 1, 1).endswith("retired=0")
    assert fresh("BR.SET", x, "independent") == "OK"
    assert warm("BR.GET", x) == b"independent" and warm("BR.GET", y) == pair[1]


def check(pd):
    with ExitStack() as stack:
        def client(cache):
            port = stack.enter_context(valkey(f"pd_endpoints={pd}", f"cache_entries={cache}"))
            return stack.enter_context(Client(port))

        warm, fresh = client(64), client(0)
        pending, slots = [], set()
        for i, point in enumerate(("one_pc",)+BEFORE+AFTER):
            if i == 1:
                separated = split(pd)
                api = local_api(pd)
                cut = "0800000000000000F8"
                api("regions/split", {"split_keys": [cut]})

                def rows():
                    return any(r["start_key"].upper() == cut for r in api("regions")["regions"])
                wait(rows)
            for j, kind in enumerate(KINDS):
                tag = f"p10-{i}-{j}"
                assert slot(tag) not in slots
                slots.add(slot(tag))
                data = prepare(warm, tag, kind)
                print('inject', point, kind, flush=True)
                inject(pd, point, data[3], data[4])
                if point in BEFORE:
                    pending.append((point, tag, kind, data))
                    deadline = time.monotonic()+21
                else:
                    verify(pd, warm, fresh, tag, data, True)
                    print(point, kind, "passed", flush=True)
        time.sleep(max(0, deadline-time.monotonic()))
        for point, tag, kind, data in pending:
            verify(pd, warm, fresh, tag, data, False)
            print(point, kind, "passed", flush=True)
        assert len(slots) == 7*len(KINDS) and separated() and rows()


def quorum(pd, api, nodes, warm, majority, _field):
    tag, kind = ("cas-noquorum", "pair") if majority else ("cas-election", "hash")
    data = prepare(warm, tag, kind)
    x, _, rid, cmd, expected = data[:5]
    victim, reply = interrupt(pd, api, nodes, warm, majority, cmd, data[5], expected)
    with valkey(f"pd_endpoints={pd}", "timeout_ms=20000") as port, Client(port) as fresh:
        fresh.conn.settimeout(25)
        status = fresh("BR.RESULT", x, rid, "WITHSTATUS")
        assert status in ([b"MISSING", None], [b"COMMITTED", expected])
        committed = status[0] == b"COMMITTED"
        assert reply != expected or committed
        verify(pd, warm, fresh, tag, data, committed)
        print(tag, "primary", victim, "reply", reply, "status", status, "passed", flush=True)


if __name__ == "__main__":
    with tikv() as pd:
        check(pd)
    run(scenario=quorum)
