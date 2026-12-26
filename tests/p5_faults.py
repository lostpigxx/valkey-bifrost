"""Exercise the real P4 transaction gates with multi-field mutations and receipts."""
from gate import control, crash, slot
from module import Client, valkey
from p4_commit import BEFORE, check, inject
from p4_quorum import run
from p5_hash import K, F
from receipts import token
from restore import ctl
from stack import tikv, wait


def prepare(pd, warm, tag, point, pair):
    key = "{" + tag + "}k"
    rid = token(300000)
    assert warm("BR.HSET", key, F, 40) == 1
    assert warm("BR.PEXPIRE", key, 300000) == 1
    assert warm("BR.HGET", key, F) == b"40" and warm("BR.HGET", key, "") is None
    command = (("BR.HSET", key, F, 42, "", 9) if pair else
               ("BR.HINCRBY", key, F, 2, "ID", rid))
    inject(pd, point, command, 1 if pair else 42)

    def verify(fresh):
        committed = point not in BEFORE
        number = 42 if committed else 40
        addition = committed and pair
        for c in (warm, fresh):
            fields = [str(number).encode(), b"9" if addition else None]
            assert c("BR.HMGET", key, F, "") == fields, (tag, point)
            assert [c("BR.HGET", key, f) for f in (F, "")] == fields
            assert c("BR.HLEN", key) == 1 + addition
            assert c("BR.HGETALL", key) == ([b"", b"9"] if addition else []) + [F, fields[0]]
            assert c("BR.RESULT", key, rid) == (42 if committed and not pair else None)
            assert 0 < c("BR.PTTL", key) <= 300000
        if committed and not pair:
            assert fresh(*command) == 42
            assert fresh("BR.HINCRBY", key, "", 2, "ID", rid).startswith("-IDCONFLICT")
        assert ctl(pd, slot(tag)).endswith(f" revision={2+committed}")
        assert fresh("BR.HINCRBY", key, F, 10) == number+10
        assert warm("BR.HGET", key, F) == str(number+10).encode()
        print(tag, point, "HSET" if pair else "HINCRBY", fields, flush=True)
    return verify


def cleanup(pd):
    args = (pd, 903, "sweep", 1, 1)
    with valkey(f"pd_endpoints={pd}", "cache_entries=16") as port, Client(port) as c:
        assert c("BR.HSET", K, F, 41, "", 7) == 2
        assert c("BR.PEXPIRE", K, 500) == 1
        wait(lambda: c("BR.TYPE", K) == "none")
        with control("primary", *args) as (_, proc):
            crash(proc)
        assert c("BR.HSETNX", K, F, 99) == 1
        assert ctl(*args).endswith("fields_deleted=2")
        assert c("BR.HGETALL", K) == [F, b"99"]
        print("Hash cleanup crash and recreation passed", flush=True)


if __name__ == "__main__":
    with tikv() as endpoint:
        check(endpoint, prepare, "p5")
        cleanup(endpoint)
    run(F)
