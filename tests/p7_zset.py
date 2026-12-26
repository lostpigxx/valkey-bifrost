"""ZSet correctness, binary payloads and RESP shapes on both backends."""
from module import Client, valkey
from p6_set import A, B, F, K
from regions import split
from stack import tikv


def basic(c, port):
    assert c("BR.ZCARD", K) == 0 and c("BR.ZSCORE", K, "") is None
    assert c("BR.ZADD", K, "1.5", F, "2.25", F, "-0", "", "+inf", "a") == 3
    assert c("BR.TYPE", K) == "zset" and c("BR.ZCARD", K) == 3
    assert c("BR.ZADD", K, "-.5", F) == 0 and c("BR.ZSCORE", K, F) == b"-0.5"
    assert c("BR.ZMSCORE", K, "", "a", "miss", F, "") == [b"0", b"inf", None, b"-0.5", b"0"]
    with Client(port) as resp:
        resp("HELLO", 3)
        assert resp("BR.ZMSCORE", K, F, "miss") == [-0.5, None]
    for tail in [("NaN", "a"), (1,), (0, b"x"*1025), (1, "m")*16]:
        assert c("BR.ZADD", K, 5, F, *tail).startswith("-ERR")
    assert c("BR.ZSCORE", K, F) == b"-0.5"
    assert c("BR.ZREM", K, "", F, F, "x") == 2 and c("BR.ZREM", K, "a") == 1
    assert c("BR.TYPE", K) == "none"
    for i in range(0, 1024, 16):
        assert c("BR.ZADD", K, *(n for m in range(i, i+16) for n in (i, m))) == 16
    assert c("BR.ZADD", K, 2, 0, 1, "new").startswith("-ERR")
    assert c("BR.ZCARD", K) == 1024 and c("BR.ZMSCORE", K, 0, "new") == [b"0", None]
    assert c("BR.DEL", K) == 1


def check(backend, cases):
    with valkey(backend, "cache_entries=32", "timeout_ms=15000") as port, Client(port) as c:
        c.conn.settimeout(20)
        for case in cases:
            case(c, port)
            print(case.__name__, backend, "passed", flush=True)


def run(*cases):
    check("backend=memory", cases)
    with tikv() as pd:
        separated = split(pd)
        check(f"pd_endpoints={pd}", cases)
        assert separated()


if __name__ == "__main__":
    run(basic)
