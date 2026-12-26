"""Crash isolated writers at actual TiKV transaction boundaries."""
from collections import Counter
from contextlib import ExitStack
import time

from gate import slot
from module import Client, valkey
from p4_commit import AFTER, BEFORE, inject
from p4_quorum import interrupt, run
from p8_list import F, contents
from receipts import token
from regions import local_api, split
from restore import ctl
from stack import tikv, wait

X, Y = [F, b"", F, b"stay"], [b"old"]
KINDS = ("push", "pop", "move")


def initialize(c, tag, kind):
    x, y = "{"+tag+"}pending", "{"+tag+"}claimed"
    rid = token(600000)
    assert c("BR.RPUSH", x, *X) == len(X) and c("BR.RPUSH", y, *Y) == len(Y)
    for k in (x, y):
        assert c("BR.PEXPIRE", k, 600000) == 1
    assert c("BR.LINDEX", x, 0) == c("BR.LINDEX", x, 0) == F
    cmd, reply, after = {
        "push": (("BR.RPUSHID", x, rid, F, ""), 6, (X+[F, b""], Y)),
        "pop": (("BR.LPOP", x, 2, "ID", rid), X[:2], (X[2:], Y)),
        "move": (("BR.LMOVE", x, y, "LEFT", "RIGHT", "ID", rid), F, (X[1:], Y+[F])),
    }[kind]
    return x, y, rid, cmd, reply, after


def verify(pd, warm, fresh, tag, kind, data, committed):
    x, y, rid, cmd, reply, after = data
    a, b = after if committed else (X, Y)
    status = [b"COMMITTED", reply] if committed else [b"MISSING", None]
    for c in (warm, fresh):
        assert c("BR.RESULT", x, rid, "WITHSTATUS") == status, (tag, kind)
        assert contents(c, x) == a and contents(c, y) == b, (tag, kind)
        assert c("BR.LINDEX", x, 0) == a[0] and c("BR.LINDEX", y, -1) == b[-1]
        for k in (x, y):
            assert 0 < c("BR.PTTL", k) <= 600000
    if kind == "move":
        assert Counter(a+b) == Counter(X+Y)
    if committed:
        assert fresh(*cmd) == reply
        assert fresh("BR.RPOP", x, "ID", rid).startswith("-IDCONFLICT")
    revision = 4+committed*(2 if kind == "move" else 1)
    assert ctl(pd, slot(tag)).endswith(f" revision={revision}")
    assert ctl(pd, slot(tag), "check", 1, 1).endswith("retired=0")
    # Separate operation. Never resubmit a missing or unconfirmed request.
    assert fresh("BR.RPUSH", x, "after") == len(a)+1
    assert contents(warm, x) == a+[b"after"] and contents(warm, y) == b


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
                cut = "0700000000000000F8"
                api("regions/split", {"split_keys": [cut]})

                def rows():
                    return any(r["start_key"].upper() == cut for r in api("regions")["regions"])
                wait(rows)
            for kind in KINDS:
                tag = f"p8-{i}-{kind}"
                assert slot(tag) not in slots
                slots.add(slot(tag))
                data = initialize(warm, tag, kind)
                inject(pd, point, data[3], data[4])
                if point in BEFORE:
                    pending.append((point, tag, kind, data))
                    deadline = time.monotonic()+21
                else:
                    verify(pd, warm, fresh, tag, kind, data, True)
                    print(point, kind, "passed", flush=True)
        time.sleep(max(0, deadline-time.monotonic()))
        for point, tag, kind, data in pending:
            verify(pd, warm, fresh, tag, kind, data, False)
            print(point, kind, "passed", flush=True)
        assert len(slots) == 21 and separated() and rows()


def quorum(pd, api, nodes, warm, majority, _field):
    tag, kind = ("list-noquorum", "pop") if majority else ("list-election", "move")
    data = initialize(warm, tag, kind)
    x, _, rid, cmd, expected, _ = data
    victim, reply = interrupt(pd, api, nodes, warm, majority, cmd, ("BR.LINDEX", x, 0), expected)
    with valkey(f"pd_endpoints={pd}", "timeout_ms=20000") as port, Client(port) as fresh:
        fresh.conn.settimeout(25)
        status = fresh("BR.RESULT", x, rid, "WITHSTATUS")
        assert status in ([b"MISSING", None], [b"COMMITTED", expected])
        committed = status[0] == b"COMMITTED"
        assert reply != expected or committed
        verify(pd, warm, fresh, tag, kind, data, committed)
        print(tag, "primary", victim, "reply", reply, "status", status, "passed", flush=True)


if __name__ == "__main__":
    with tikv() as pd:
        check(pd)
    run(scenario=quorum)
