"""List semantics on native Valkey with two independent Bifrost backends."""
from module import Client, valkey
from p6_set import A, B, F, K
from regions import split
from stack import tikv


def contents(c, key=K):
    return c("BR.LRANGE", key, 0, -1)


def basic(c, port):
    assert c("BR.LLEN", K) == 0 and c("BR.LINDEX", K, -1) is None and contents(c) == []
    for prefix in ("", "BR."):
        assert c(prefix+"LPUSH", K, F, b"", "b", F) == 4
        assert c(prefix+"RPUSH", K, "a", F, "") == 7
    assert c("BR.TYPE", K) == "list" and contents(c) == [F, b"b", b"", F, b"a", F, b""]
    for i in [-2**63, -8, -7, -1, 0, 3, 6, 7, 2**63-1]:
        assert c("BR.LINDEX", K, i) == c("LINDEX", K, i)
        for j in (-20, -1, 0, 4, 2**63-1):
            assert c("BR.LRANGE", K, i, j) == c("LRANGE", K, i, j)
    assert c("BR.LPUSH", K, F, b"x"*1025).startswith("-ERR")
    assert c("BR.RPUSH", K, *range(17)).startswith("-ERR")
    assert c("BR.LLEN", K) == 7
    assert c("BR.DEL", K) == c("DEL", K) == 1
    for i in range(0, 1024, 16):
        assert c("BR.RPUSH", K, *range(i, i+16)) == i+16
    assert c("BR.LPUSH", K, "no").startswith("-ERR")
    assert contents(c) == [str(i).encode() for i in range(1024)]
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


def pop(c, port):
    from module import encode
    for version in (2, 3):
        c("HELLO", version)
        for op in ("LPOP", "RPOP"):
            for suffix, null in [((), b"$-1"), ((0,), b"*-1"), ((2,), b"*-1")]:
                c.conn.sendall(encode("BR."+op, K, *suffix))
                assert c.file.readline() == (null if version == 2 else b"_")+b"\r\n"
            assert c("BR.LPUSHX", K, F) == c("BR.RPUSHX", K, F) == 0
            for prefix in ("", "BR."):
                assert c(prefix+"LPUSH", K, F, "a") == 2
                assert c(prefix+"LPUSHX", K, "b", "") == 4
                assert c(prefix+"RPUSHX", K, F, "c") == 6
            assert c("BR."+op, K, -1).startswith("-ERR")
            for args in [(0,), (2,), (), (2**63-1,)]:
                assert c("BR."+op, K, *args) == c(op, K, *args)
                assert contents(c) == c("LRANGE", K, 0, -1)
            assert c("BR.TYPE", K) == "none"
    c("HELLO", 2)

if __name__ == "__main__":
    run(basic, pop)
