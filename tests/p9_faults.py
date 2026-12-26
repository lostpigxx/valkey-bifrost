"""Real single and split Region boundaries for each whole-key write form."""
from contextlib import ExitStack
import time

from gate import slot
from module import Client, valkey
from p4_commit import AFTER, BEFORE, inject
from p4_quorum import interrupt, run
from p9_keys import F, SEED, read
from receipts import token
from regions import local_api, split
from restore import ctl
from stack import tikv, wait

KINDS = ("del", "msetnx", "rename", "renamenx", "copy", "replace")
EMPTY = ("none", None)


def prepare(c, tag, kind):
    x, y = ("{"+tag+"}x").encode(), ("{"+tag+"}y").encode()
    rid = token(900000)
    assert c("BR.DEL", x, y) == 0
    revision = 2
    if kind != "msetnx":
        assert c("BR.ZADD", x, *SEED["zset"][1]) == 3
        assert c("BR.PEXPIRE", x, 900000) == 1
        assert c("BR.ZSCORE", x, F) == c("BR.ZSCORE", x, F) == b"-2.5"
        revision += 2
    if kind in ("del", "rename", "replace"):
        assert c("BR.RPUSH", y, *SEED["list"][1]) == 3
        assert c("BR.PEXPIRE", y, 300000) == 1
        assert c("BR.LINDEX", y, 0) == F
        revision += 2
    before = read(c, x), read(c, y)
    source = before[0]
    cmd, expected, after, retired = {
        "del": (("BR.DELID", rid, x, x, y), 2, (EMPTY, EMPTY), 9),
        "msetnx": (("BR.MSETNXID", rid, x, F, y, ""), 1, (("string", F), ("string", b"")), 0),
        "rename": (("BR.RENAME", x, y, "ID", rid), "OK", (EMPTY, source), 9),
        "renamenx": (("BR.RENAMENX", x, y, "ID", rid), 1, (EMPTY, source), 6),
        "copy": (("BR.COPY", x, y, "ID", rid), 1, (source, source), 0),
        "replace": (("BR.COPY", x, y, "REPLACE", "ID", rid), 1, (source, source), 3),
    }[kind]
    return x, y, rid, cmd, expected, before, after, retired, revision


def verify(pd, warm, fresh, tag, data, committed):
    x, y, rid, cmd, expected, before, after, retired, revision = data
    pair = after if committed else before
    status = [b"COMMITTED", expected] if committed else [b"MISSING", None]
    for c in (warm, fresh):
        assert c("BR.RESULT", x, rid, "WITHSTATUS") == status
        assert (read(c, x), read(c, y)) == pair, (tag, pair)
        assert c("BR.SLOTSCAN", x, 0) == [b"0", [k for k, v in zip((x, y), pair) if v != EMPTY]]
        for k, (kind, _) in zip((x, y), pair):
            ttl = c("BR.PTTL", k)
            if kind == "zset":
                assert 300000 < ttl <= 900000 and c("BR.ZSCORE", k, F) == b"-2.5"
            elif kind == "list":
                assert 0 < ttl <= 300000 and c("BR.LINDEX", k, 0) == F
            else:
                assert ttl == (-1 if kind == "string" else -2)
    if committed:
        assert fresh(*cmd) == expected
        assert fresh("BR.INCRBY", x, 1, "ID", rid).startswith("-IDCONFLICT")
    assert ctl(pd, slot(tag)).endswith(f" revision={revision+2*committed}")
    assert ctl(pd, slot(tag), "check", 1, 1).endswith(f"retired={retired*committed}")
    assert fresh("BR.SET", x, "independent") == "OK"
    assert warm("BR.GET", x) == b"independent" and read(warm, y) == pair[1]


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
                cut = "0600000000000000F8"
                api("regions/split", {"split_keys": [cut]})

                def rows():
                    return any(r["start_key"].upper() == cut for r in api("regions")["regions"])
                wait(rows)
            for j, kind in enumerate(KINDS):
                tag = f"p9-{i}-{j}"
                assert slot(tag) not in slots
                slots.add(slot(tag))
                data = prepare(warm, tag, kind)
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
        assert len(slots) == 42 and separated() and rows()


def quorum(pd, api, nodes, warm, majority, _field):
    tag, kind = ("keys-noquorum", "rename") if majority else ("keys-election", "replace")
    data = prepare(warm, tag, kind)
    x, _, rid, cmd, expected = data[:5]
    victim, reply = interrupt(pd, api, nodes, warm, majority, cmd, ("BR.ZSCORE", x, F), expected)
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
