"""Durable outcomes, ordered parameters, duplicate arrivals and key reuse."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from module import Client
from p9_keys import A, B, F, put, read, run, wait
from receipts import token


def results(c, port):
    base = token(300000)

    def result(rid, value):
        assert c("BR.RESULT", A, rid, "WITHSTATUS") == [b"COMMITTED", value]
        assert c("BR.RESULT", A, rid) == value
        assert c("BR.RESULT", B, rid, "WITHSTATUS") == [b"MISSING", None]
        assert c("BR.INCRBY", A, 1, "ID", rid).startswith("-IDCONFLICT")

    assert c("BR.INCRBY", A, 7, "ID", base) == 7
    rid = base+b"r"
    assert c("BR.RENAME", A, B, "ID", rid) == "OK"
    assert c("BR.GET", B) == b"7"
    result(base, 7)
    result(rid, "OK")
    put(c, A, "zset")
    assert c("BR.RENAME", A, B, "ID", rid) == "OK"
    assert read(c, A)[0] == "zset" and c("BR.GET", B) == b"7"
    assert c("BR.RENAMENX", A, B, "ID", rid).startswith("-IDCONFLICT")
    assert c("BR.RENAME", A, A, "ID", rid).startswith("-IDCONFLICT")
    for index, op in enumerate([("BR.RENAMENX", A, B), ("BR.COPY", A, B)]):
        ident = base+bytes([index])
        cmd = (*op, "ID", ident)
        assert c(*cmd) == 0
        result(ident, 0)
        assert c("BR.DEL", B) == 1
        assert c(*cmd) == 0 and c("BR.EXISTS", B) == 0
        put(c, B, "list")
    rid = base+b"copy"
    cmd = ("BR.COPY", A, B, "REPLACE", "ID", rid)
    assert c(*cmd) == 1 and read(c, A) == read(c, B)
    put(c, B, "hash")
    assert c(*cmd) == 1 and read(c, B)[0] == "hash"
    assert c("BR.COPY", A, B, "ID", rid).startswith("-IDCONFLICT")
    result(rid, 1)
    rid = base+b"delete"
    cmd = ("BR.DELID", rid, A, A, B)
    assert c("COMMAND", "GETKEYS", *cmd) == [A, A, B]
    assert c(*cmd) == 2
    result(rid, 2)
    put(c, A, "set")
    assert c(*cmd) == 2 and read(c, A)[0] == "set"
    assert c("BR.DELID", rid, A, B, A).startswith("-IDCONFLICT")
    assert c("BR.DEL", A) == 1
    rid = base+b"nx"
    cmd = ("BR.MSETNXID", rid, A, F, B, "ID", A, "last")
    assert c("COMMAND", "GETKEYS", *cmd) == [A, B, A]
    assert c(*cmd) == 1
    assert c("BR.MGET", A, B) == [b"last", b"ID"]
    assert c("BR.MSETNXID", rid, A, b"", B, "ID", A, "last").startswith("-IDCONFLICT")
    result(rid, 1)
    assert c("BR.MSETNXID", rid+b"n", A, F) == 0
    assert c("BR.DEL", A, B) == 2
    assert c(*cmd) == 1 and c("BR.MSETNXID", rid+b"n", A, F) == 0
    assert c("BR.EXISTS", A, B) == 0
    result(base, 7)
    assert c("BR.COPY", A, B, "ID", base+b"missing") == 0
    result(base+b"missing", 0)
    assert c("BR.RENAME", A, B, "ID", base+b"bad").startswith("-ERR")
    assert c("BR.RESULT", A, base+b"bad", "WITHSTATUS") == [b"MISSING", None]
    for cmd in [("BR.DELID", base, A, "bad"), ("BR.MSETNXID", base, A, F, "bad", F),
                ("BR.RENAME", A, "bad", "ID", base)]:
        assert c(*cmd).startswith("-CROSSSLOT")
    rid = token(600)
    assert c("BR.DELID", rid, A, B) == 0
    wait(lambda: str(c("BR.RESULT", A, rid)).startswith("-IDEXPIRED"))
    assert c("BR.DELID", rid, A, B).startswith("-IDEXPIRED")
    for i, op in enumerate([("BR.RENAME", A, B), ("BR.RENAMENX", A, B), ("BR.COPY", A, B)]):
        put(c, A, "list")
        rid = base+b"race"+bytes([i])
        start = Barrier(8, timeout=15)

        def write(_):
            with Client(port) as peer:
                start.wait()
                return peer(*op, "ID", rid)

        with ThreadPoolExecutor(8) as pool:
            replies = list(pool.map(write, range(8)))
        expected = "OK" if not i else 1
        assert replies == [expected]*8, replies
        result(rid, expected)
        assert read(c, B)[0] == "list" and c("BR.DEL", B) == 1


if __name__ == "__main__":
    run(results)
