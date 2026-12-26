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
    assert c("BR.ZADD", B, 2, "new") == 1 and c("BR.PEXPIRE", B, 60000) == 1
    assert c("BR.ZUNIONSTORE", B, 2, K, B).startswith("-ERR")
    assert c("BR.ZRANGE", B, 0, -1, "WITHSCORES") == [b"new", b"2"] and c("BR.PTTL", B) > 0
    assert c("BR.DEL", B) == 1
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


def options(c, port):
    def add(*args):
        return c("BR.ZADD", K, *args)
    assert add("XX", 1, F) == 0 and add("XX", "INCR", 1, F) is None
    assert add("CH", 1, F, 2, F, 1, F) == 3
    assert add("NX", "INCR", 2, F) is None
    assert add("GT", "CH", 1, F, 0, "", 3, F, 2, F) == 2
    assert add("GT", "INCR", 0, F) is None
    assert add("XX", "LT", "INCR", -2, F) == b"1"
    assert add("INCR", 0, F) == b"1"
    for args in [("NX", "GT"), ("NX", "XX"), ("GT", "LT"), ("INCR", 1, "")]:
        assert add(*args, 8, F).startswith("-ERR")
    assert c("BR.ZSCORE", K, F) == b"1"
    assert add("+inf", F) == 0 and add("INCR", "-inf", F).startswith("-ERR")
    assert c("BR.ZSCORE", K, F) == b"inf"
    assert c("BR.ZUNION", 1, K, "WEIGHTS", 0, "WITHSCORES") == [b"", b"0", F, b"0"]
    assert c("BR.ZUNION", 2, K, K, "WEIGHTS", -1, 1, "WITHSCORES") == [b"", b"0", F, b"0"]
    assert c("BR.DEL", K) == 1

def ranges(c, port):
    members = [b"", F, b"a", b"a\0", b"\xff"]
    for m in members:
        assert c("BR.ZADD", K, 2, m) == 1
    assert c("BR.ZRANGE", K, "[", b"(a\0", "BYLEX") == members[:3]
    assert c("BR.ZRANGE", K, "+", "-", "BYLEX", "REV", "LIMIT", 1, 2) == members[-2:-4:-1]
    assert c("BR.ZADD", K, "-inf", "-", "+inf", "+", 1, "1") == 3
    all_members = [b"-", b"1", *members, b"+"]
    cases = [("0", "-1"), (-3, -2, "REV"), (-100, -50), (0, 2, "WITHSCORES"),
             ("-inf", "(2", "BYSCORE"), ("+inf", "1", "BYSCORE", "REV", "LIMIT", 1, -1)]
    for m in all_members:
        assert c("ZADD", K, c("BR.ZSCORE", K, m), m) == 1
    from module import encode
    c.conn.sendall(encode("BR.ZRANK", K, "missing", "WITHSCORE"))
    assert c.file.readline() == b"*-1\r\n"
    for version in (2, 3):
        c("HELLO", version)
        for args in cases:
            assert c("BR.ZRANGE", K, *args) == c("ZRANGE", K, *args), args
        for op in ("ZRANK", "ZREVRANK"):
            for m in all_members + [b"no"]:
                actual, expected = c("BR."+op, K, m, "WITHSCORE"), c(op, K, m, "WITHSCORE")
                assert actual == expected, (version, op, m, actual, expected)
        assert c("BR.ZCOUNT", K, "(1", "(+inf") == 5
        assert c("BR.ZCOUNT", K, "-inf", "+inf") == 8
    c("HELLO", 2)
    for args in [(0, 1, "LIMIT", 0, 1), ("-", "+", "BYLEX", "WITHSCORES"), ("nan", 1, "BYSCORE")]:
        assert c("BR.ZRANGE", K, *args).startswith("-ERR")
    assert c("DEL", K) == c("BR.DEL", K) == 1

def increments(c, port):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from receipts import token
    from stack import wait

    rid = token()
    command = ("BR.ZINCRBY", K, "0.25", F, "ID", rid)
    start = Barrier(12, timeout=12)

    def worker(i):
        with Client(port) as peer:
            start.wait()
            return peer(*command)

    assert c("BR.RESULT", K, rid) is None
    with ThreadPoolExecutor(12) as pool:
        assert list(pool.map(worker, range(12))) == [b"0.25"] * 12
    assert c("BR.ZSCORE", K, F) == c("BR.RESULT", K, rid) == b"0.25"
    assert c("BR.ZINCRBY", K, "25e-2", F, "ID", rid) == b"0.25"
    for op in [("ZINCRBY", 1, F), ("ZINCRBY", ".25", ""), ("HINCRBY", F, 1),
               ("SMOVE", A, F), ("INCRBY", 0)]:
        assert c("BR."+op[0], K, *op[1:], "ID", rid).startswith("-IDCONFLICT")
    assert c("BR.ZINCRBY", K, "+inf", F) == b"inf"
    bad = token(59000)
    assert c("BR.ZINCRBY", K, "-inf", F, "ID", bad).startswith("-ERR")
    assert c("BR.RESULT", K, bad) is None
    assert c("BR.SET", K, "replacement") == "OK"
    assert c(*command) == b"0.25" and c("BR.GET", K) == b"replacement"
    assert c("BR.DEL", K) == 1
    short = token(650)
    assert c("BR.ZINCRBY", K, "-0", "", "ID", short) == b"0"
    wait(lambda: str(c("BR.RESULT", K, short)).startswith("-IDEXPIRED"))
    assert c("BR.ZINCRBY", K, 0, "", "ID", short).startswith("-IDEXPIRED")
    assert c("BR.DEL", K) == 1

def scan_trim(c, port):
    assert c("BR.ZSCAN", K, 0) == [b"0", []]
    pairs = {b"": b"-inf", F: b"0", b"a": b"1.25", b"a\0": b"1.25", b"a\xff": b"inf"}
    for m, s in pairs.items():
        assert c("BR.ZADD", K, s, m) == 1
    for version in (2, 3):
        c("HELLO", version)
        offset, seen = 0, {}
        for _ in range(5):
            offset, page = c("BR.ZSCAN", K, offset, "COUNT", 2)
            assert len(page) <= 4 and len(page) % 2 == 0
            for m, s in zip(page[::2], page[1::2]):
                assert m not in seen
                seen[m] = s
            if offset == b"0":
                break
        assert offset == b"0" and seen == pairs, (offset, seen)
        _, page = c("BR.ZSCAN", K, 0, "MATCH", "a?")
        assert page == [b"a\0", b"1.25", b"a\xff", b"inf"]
    c("HELLO", 2)
    cursor = c("BR.ZSCAN", K, 0, "COUNT", 1)[0]
    assert c("BR.ZREMRANGEBYSCORE", K, "(1.25", "+inf") == 1
    assert c("BR.ZSCAN", K, cursor).startswith("-STALECURSOR")
    assert c("BR.ZREMRANGEBYRANK", K, -2, -1) == 2
    assert c("BR.ZRANGE", K, 0, -1) == [b"", F]
    assert c("BR.ZREMRANGEBYRANK", K, 1, 0) == 0
    assert c("BR.ZREMRANGEBYSCORE", K, "-inf", 0) == 2
    assert c("BR.TYPE", K) == "none"

def algebra(c, port):
    for prefix in ("", "BR."):
        assert c(prefix+"ZADD", A, -2, F, 3, "a", 4, "") == 3
        assert c(prefix+"SADD", B, "", F, "b") == 3
    for op in ["ZUNION", "ZINTER", "ZDIFF", "ZINTERCARD"]:
        for args in [(2, A, B), (3, A, B, A), (1, B), (2, K, A)]:
            flags = [()] if op == "ZINTERCARD" else [(), ("WITHSCORES",)]
            if op == "ZINTERCARD":
                flags.append(("LIMIT", 1))
            if op in ("ZUNION", "ZINTER"):
                for agg in ("SUM", "MAX", "MIN"):
                    flags.append(("WEIGHTS", *[-1, 2, 3][:args[0]], "AGGREGATE", agg, "WITHSCORES"))
            for tail in flags:
                actual = c("BR."+op, *args, *tail)
                expected = c(op, *args, *tail)
                assert actual == expected, (op, args, tail, actual, expected)
        assert c("BR."+op, 2, A, "different").startswith("-CROSSSLOT")
    assert c("COMMAND", "GETKEYS", "BR.ZUNION", 2, A, B, "WEIGHTS", 2, 3) == [A, B]
    for op in ["ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE"]:
        assert c("COMMAND", "GETKEYS", "BR."+op, K, 2, A, B) == [K, A, B]
        assert c("BR."+op, "other", 2, A, B).startswith("-CROSSSLOT")
        assert c("BR."+op, K, 2, A, B) == c(op, K, 2, A, B)
        assert c("BR.ZRANGE", K, 0, -1, "WITHSCORES") == c("ZRANGE", K, 0, -1, "WITHSCORES")
    assert c("BR.SET", K, "original", "PX", 60000) == "OK"
    for args in [(2, A, K), (2, A, B, "WEIGHTS", 1, "NaN"), (1, A, "WITHSCORES")]:
        assert c("BR.ZUNIONSTORE", K, *args).startswith(("-ERR", "-WRONGTYPE"))
        assert c("BR.GET", K) == b"original" and c("BR.PTTL", K) > 0
    assert c("BR.PEXPIRE", A, 60000) == 1
    assert c("BR.ZUNIONSTORE", A, 2, A, B, "WEIGHTS", 2, 3) == 4
    assert c("BR.ZMSCORE", A, F, "", "a", "b") == [b"-1", b"11", b"6", b"3"]
    assert c("BR.PTTL", A) == -1
    assert c("BR.ZDIFFSTORE", K, 2, A, A) == 0 and c("BR.TYPE", K) == "none"
    for key in [A, B, K]:
        c("DEL", key)
        c("BR.DEL", key)

def lifetime(c, port):
    from stack import wait
    assert c("BR.ZADD", K, 2, F) == 1
    for op in [("GET", K), ("HGET", K, F), ("SADD", K, F), ("INCR", K)]:
        assert c("BR."+op[0], *op[1:]).startswith("-WRONGTYPE")
    assert c("BR.MGET", K, K) == [None, None] and c("BR.EXISTS", K) == 1
    assert c("BR.PEXPIRE", K, 60000) == 1
    assert c("BR.ZINCRBY", K, 1, F) == b"3" and c("BR.PTTL", K) > 0
    assert c("BR.PERSIST", K) == 1 and c("BR.PTTL", K) == -1
    assert c("BR.ZSCORE", K, "") is None
    assert c("BR.ZADD", K, 4, "") == 1 and c("BR.ZSCORE", K, "") == b"4"
    assert c("BR.PEXPIRE", K, 450) == 1
    assert c("BR.ZSCORE", K, "") == b"4"
    wait(lambda: c("BR.ZSCORE", K, "") is None)
    assert c("BR.ZADD", K, 8, F) == 1 and c("BR.ZCARD", K) == 1
    assert c("BR.EXPIRE", K, 120) == 1 and c("BR.SET", K, "str", "XX", "KEEPTTL") == "OK"
    assert c("BR.PTTL", K) > 0 and c("BR.ZCARD", K).startswith("-WRONGTYPE")
    assert c("BR.DEL", K) == 1
    for op in [("SADD", K, F), ("HSET", K, F, 5)]:
        assert c("BR."+op[0], *op[1:]) == 1 and c("BR.ZADD", K, 1, F).startswith("-WRONGTYPE")
        assert c("BR.DEL", K) == 1
    assert c("BR.ZADD", K, 1, F) == 1 and c("BR.MSET", K, "s", A, "t") == "OK"
    assert c("BR.MGET", K, A) == [b"s", b"t"]
    assert c("BR.DEL", K) == c("BR.DEL", A) == 1

def pipeline(c, port):
    from module import encode
    ops = (("ZADD", K, 1, F), ("ZINCRBY", K, 1, F), ("ZSCORE", K, F),
           ("ZUNIONSTORE", K, 2, K, K), ("ZRANGE", K, 0, -1, "WITHSCORES"),
           ("ZREM", K, F), ("ZCARD", K))
    c.conn.sendall(b"".join(encode("BR."+cmd, *args) for cmd, *args in ops * 10))
    assert [c.read() for _ in ops * 10] == [1, b"2", b"2", 1, [F, b"4"], 1, 0] * 10

if __name__ == "__main__":
    run(basic, options, ranges, increments, scan_trim, algebra, lifetime, pipeline)
