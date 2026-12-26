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
    assert c("BR.RPUSH", A, F) == 1
    assert c("BR.LMOVE", A, K, "LEFT", "RIGHT").startswith("-ERR")
    assert contents(c, A) == [F] and c("BR.DEL", A) == 1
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

def edit(c, port):
    def both(op, *args):
        expected = c(op, K, *args)
        actual = c("BR."+op, K, *args)
        assert actual == expected, (op, args, actual, expected)
        assert contents(c) == c("LRANGE", K, 0, -1)
    both("LSET", 0, F)
    both("LTRIM", 1, -1)
    both("LINSERT", "BEFORE", "", F)
    both("RPUSH", F, "a", F, F, "", F)
    both("LSET", -99, F)
    both("LSET", -2, "v")
    both("LINSERT", "AFTER", F, "")
    both("LINSERT", "BEFORE", F, "a")
    both("LINSERT", "BEFORE", "absent", F)
    for rank in (-4, -1, 1, 3, 12):
        both("LPOS", F, "RANK", rank)
        for n in (0, 2):
            both("LPOS", F, "RANK", rank, "COUNT", n, "MAXLEN", 4)
    for flag, n in [("RANK", 0), ("MAXLEN", -1), ("COUNT", -1)]:
        assert c("BR.LPOS", K, F, flag, n).startswith("-ERR")
    both("LREM", -2, F)
    both("LREM", 1, F)
    both("LREM", 0, F)
    both("LTRIM", -3, -1)
    both("LTRIM", 2, 1)
    assert c("BR.TYPE", K) == "none"

def move(c, port):
    from collections import Counter
    assert c("COMMAND", "GETKEYS", "BR.LMOVE", A, B, "LEFT", "RIGHT") == [A, B]
    assert c("BR.LMOVE", A, "other", "LEFT", "LEFT").startswith("-CROSSSLOT")
    assert c("BR.RPOPLPUSH", A, "other").startswith("-CROSSSLOT")
    assert c("BR.SET", B, "not-list") == "OK"
    assert c("BR.RPOPLPUSH", A, B) is None
    assert c("BR.LPUSH", A, F) == 1
    assert c("BR.RPOPLPUSH", A, B).startswith("-WRONGTYPE")
    assert contents(c, A) == [F] and c("BR.GET", B) == b"not-list"
    assert c("BR.DEL", A) == c("BR.DEL", B) == 1
    items = [F, b"", b"1", F, b"1", b"2", b"3"]
    for p in ("", "BR."):
        assert c(p+"RPUSH", A, *items) == len(items)
        assert c(p+"PEXPIRE", A, 60000) == 1
    for src, dst in [(A, A), (A, B), (B, A)]:
        for x in ["LEFT", "RIGHT"]:
            for y in ["LEFT", "RIGHT"]:
                assert c("BR.LMOVE", src, dst, x, y) == c("LMOVE", src, dst, x, y)
                for k in (A, B):
                    assert contents(c, k) == c("LRANGE", k, 0, -1)
                assert Counter(contents(c, A) + contents(c, B)) == Counter(items)
    assert c("BR.PTTL", A) > 0 and c("BR.TYPE", B) == "none"
    assert c("BR.RPOPLPUSH", A, B) == c("RPOPLPUSH", A, B)
    assert c("BR.PTTL", B) == -1
    for k in (A, B):
        assert contents(c, k) == c("LRANGE", k, 0, -1)
        assert c("BR.DEL", k) == c("DEL", k) == 1

def receipts(c, port):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from receipts import token
    from stack import wait
    rid = token()
    status = lambda key, t: c("BR.RESULT", key, t, "WITHSTATUS")
    assert status(K, rid) == [b"MISSING", None]
    pop = ("BR.LPOP", K, "ID", rid)
    assert c(*pop) is None and status(K, rid) == [b"COMMITTED", None]
    assert c("BR.RPUSH", K, "ID", rid) == 2
    assert c(*pop) is None and contents(c) == [b"ID", rid]
    assert c("BR.LPOP", K, 2) == [b"ID", rid]
    assert c("BR.LPOP", K, 1, "ID", rid).startswith("-IDCONFLICT")
    for op, args in [("INCRBY", (2,)), ("HINCRBY", (F, 1)), ("SMOVE", (A, F)),
                     ("ZINCRBY", (1, F)), ("RPOP", ())]:
        assert c("BR."+op, K, *args, "ID", rid).startswith("-IDCONFLICT")
    for version in (2, 3):
        c("HELLO", version)
        base = token()+str(version).encode()
        for op in ("LPUSH", "RPUSH", "LPUSHX", "RPUSHX"):
            push_id = base+op.encode()
            assert c("BR.DEL", K) in (0, 1)
            args = ("BR."+op+"ID", K, push_id, F, "ID", b"")
            n = 0 if op.endswith("X") else 3
            assert c(*args) == n and c("BR.RPUSH", K, F) == n+1
            assert c(*args) == n and c("BR.LLEN", K) == n+1
            assert status(K, push_id) == [b"COMMITTED", n]
            assert c(*args[:-1], F).startswith("-IDCONFLICT")
        c("BR.DEL", K)
        assert c("BR.RPUSH", K, F, "", F, "stay") == 4
        batch = ("BR.LPOP", K, 3, "ID", base)
        assert c(*batch) == c(*batch) == [F, b"", F]
        assert status(K, base) == [b"COMMITTED", [F, b"", F]]
        assert contents(c) == [b"stay"]
        assert c("BR.RPOP", K, 0, "ID", base+b"z") == []
        assert status(K, base+b"z") == [b"COMMITTED", []]
        assert c("BR.DEL", K) == 1
        assert c("BR.RESULT", K, base) == [F, b"", F]
    c("HELLO", 2)
    assert c("BR.RPUSH", A, F, F, "last") == 3
    for i, op in enumerate([("BR.LMOVE", A, B, "LEFT", "RIGHT"), ("BR.RPOPLPUSH", A, B)]):
        move_id = token()+bytes([i])
        start = Barrier(12, timeout=15)

        def duplicate(_):
            with Client(port) as peer:
                start.wait()
                return peer(*op, "ID", move_id)

        with ThreadPoolExecutor(12) as pool:
            assert list(pool.map(duplicate, range(12))) == [[F, b"last"][i]]*12
        assert c("BR.LMOVE", A, B, "RIGHT", "LEFT", "ID", move_id).startswith("-IDCONFLICT")
        assert c("BR.LMOVE", A, K, "LEFT", "RIGHT", "ID", move_id).startswith("-IDCONFLICT")
        assert status(B, move_id) == [b"MISSING", None]
    assert contents(c, A) == [F] and contents(c, B) == [b"last", F]
    assert c("BR.SET", A, "new") == "OK" and c("BR.DEL", B) == 1
    assert c(*op, "ID", move_id) == b"last" and c("BR.GET", A) == b"new"
    short = token(600)
    assert c("BR.LPOP", A, "ID", short).startswith("-WRONGTYPE")
    assert status(A, short) == [b"MISSING", None]
    assert c("BR.DEL", A) == 1
    assert c("BR.LPUSHID", A, short, F) == 1
    wait(lambda: str(status(A, short)).startswith("-IDEXPIRED"))
    assert c("BR.LPUSHID", A, short, F).startswith("-IDEXPIRED")
    assert c("BR.LLEN", A) == c("BR.DEL", A) == 1
    old = token()
    assert c("BR.INCRBY", A, 3, "ID", old) == 3
    assert status(A, old) == [b"COMMITTED", 3]
    assert c("BR.LPUSHID", A, old, F).startswith("-IDCONFLICT")
    assert c("BR.DEL", A) == 1

def lifetime(c, port):
    from stack import wait
    assert c("BR.RPUSH", K, "", F, 1) == 3
    assert c("BR.MGET", K, K) == [None, None] and c("BR.EXISTS", K) == 1
    for cmd in [("GET",), ("HSET", F, 4), ("SADD", F), ("ZADD", 1, F)]:
        assert c("BR."+cmd[0], K, *cmd[1:]).startswith("-WRONGTYPE")
    assert c("BR.PEXPIRE", K, 60000) == 1
    assert c("BR.LINDEX", K, -1) == c("BR.LINDEX", K, 2) == b"1"
    assert c("BR.LPOP", K) == b"" and c("BR.LINDEX", K, 0) == F
    assert c("BR.PTTL", K) > 0 and c("BR.PERSIST", K) == 1
    assert c("BR.PTTL", K) == -1 and c("BR.PEXPIRE", K, 450) == 1
    assert c("BR.LINDEX", K, -2) == F
    wait(lambda: c("BR.LINDEX", K, -2) is None)
    assert c("BR.LPUSHX", K, F) == 0 and c("BR.RPUSH", K, 8) == 1
    assert c("BR.LINDEX", K, 0) == b"8" and c("BR.PTTL", K) == -1
    assert c("BR.EXPIRE", K, 60) == 1
    assert c("BR.SET", K, 3, "XX", "KEEPTTL") == "OK" and c("BR.PTTL", K) > 0
    for make in [("HSET", F, 1), ("SADD", F), ("ZADD", 3, F)]:
        assert c("BR.LPUSH", K, F).startswith("-WRONGTYPE")
        assert c("BR.DEL", K) == 1 and c("BR."+make[0], K, *make[1:]) == 1
        assert c("BR.LPOP", K).startswith("-WRONGTYPE")
    assert c("BR.DEL", K) == c("BR.LPUSH", K, F) == 1
    assert c("BR.MSET", K, 8, A, 9) == "OK" and c("BR.MGET", K, A) == [b"8", b"9"]
    assert c("BR.DEL", K) == c("BR.DEL", A) == 1

def pipeline(c, port):
    from module import encode
    ops = (("LPUSH", A, "", F), ("LINDEX", A, 0), ("LMOVE", A, B, "LEFT", "RIGHT"),
           ("LPOP", A), ("RPOPLPUSH", B, A), ("LRANGE", A, 0, -1), ("RPOP", A, 1))
    c.conn.sendall(b"".join(encode("BR."+cmd, *args) for cmd, *args in ops * 10))
    assert [c.read() for _ in ops * 10] == [2, F, F, b"", F, [F], [F]] * 10
    assert contents(c, A) == contents(c, B) == []

def large_receipt(c, port):
    from receipts import token
    payload = bytes(range(256))*4
    rid = token(120000)
    for i in range(64):
        assert c("BR.RPUSH", K, *([payload]*16)) == (i+1)*16
    cmd = ("BR.RPOP", K, 1024, "ID", rid)
    expected = [payload]*1024
    assert c(*cmd) == expected and c("BR.TYPE", K) == "none"
    assert c("BR.RPUSH", K, "keep") == 1
    assert c("BR.RESULT", K, rid, "WITHSTATUS") == [b"COMMITTED", expected]
    assert c(*cmd) == expected and contents(c) == [b"keep"]
    assert c("BR.DEL", K) == 1

if __name__ == "__main__":
    run(basic, pop, edit, move, receipts, lifetime, pipeline, large_receipt)
