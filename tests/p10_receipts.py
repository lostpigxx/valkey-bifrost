"""A conflict is also a durable result. Empty byte strings and literal ID are data."""
from p10_cas import race
from p10_version import version
from p9_keys import A, B, F, put, read, run, wait
from receipts import token

G = b"{demo}guard"


def examples(c):
    a, b, g = (version(c, k) for k in (A, B, G))
    return [("BR.CAS", A, a, "ID", "PX", 600000),
            ("BR.CASDEL", A, a),
            ("BR.MCAS", 2, A, a, F, B, b, b"", "CHECK", 1, G, g),
            ("BR.HCAS", A, a, b"ID", b"")]


def check(c, port):
    rid = token(600000)
    for i in range(4):
        for want in (0, 1):
            put(c, A, "hash" if i == 3 else "string")
            put(c, B, "string")
            put(c, G, "set")
            ident = rid+bytes([i, want])
            args = examples(c)[i]
            if not want:
                assert c("BR.PEXPIRE", A, 800000) == 1
            initial = [(read(c, k), version(c, k)) for k in (A, B, G)]
            cmd = (*args, "ID", ident)
            if i == 2:
                assert c("COMMAND", "GETKEYS", *cmd) == [A, B, G]
            replies = race(port, lambda peer, _: peer(*cmd), 6)
            assert replies == [want]*6, (i, want, replies)
            if not want:
                assert initial == [(read(c, k), version(c, k)) for k in (A, B, G)]
            assert c("BR.RESULT", A, ident, "WITHSTATUS") == [b"COMMITTED", want]
            assert c("BR.RESULT", B, ident) is None
            assert c("BR.DELID", ident, A).startswith("-IDCONFLICT")
            assert c("BR.INCRBY", A, 0, "ID", ident).startswith("-IDCONFLICT")
            for k in (A, B, G):
                put(c, k, "list")
            before = [(read(c, k), version(c, k)) for k in (A, B, G)]
            assert c(*cmd) == want
            assert c(*examples(c)[i], "ID", ident).startswith("-IDCONFLICT")
            assert before == [(read(c, k), version(c, k)) for k in (A, B, G)]
    put(c, A, "string")
    put(c, B, "string")
    cmd = examples(c)[2]
    assert c(*cmd, "ID", rid) == 1
    for idx, replacement in ((4, b""), (7, F), (11, version(c, A))):
        other = list(cmd)
        other[idx] = replacement
        result = c(*other, "ID", rid)
        assert result.startswith("-ERR") if idx == 11 else result.startswith("-IDCONFLICT")
    v = version(c)
    short = token(500)
    assert c("BR.CAS", A, v, "ID", "KEEPTTL", "ID", short) == 1
    assert c("BR.CAS", A, v, "ID", "ID", short).startswith("-IDCONFLICT")
    wait(lambda: str(c("BR.RESULT", A, short)).startswith("-IDEXPIRED"))
    assert c("BR.CAS", A, v, "ID", "KEEPTTL", "ID", short).startswith("-IDEXPIRED")
    put(c, A, "hash")
    assert c("BR.HCAS", A, version(c), "ID", F) == 1
    assert c("BR.HGET", A, "ID") == F
    assert c("BR.CAS", A, version(c), "n", "ID", rid+b"bad").startswith("-WRONGTYPE")
    assert c("BR.RESULT", A, rid+b"bad", "WITHSTATUS") == [b"MISSING", None]
    assert c("BR.CASDEL", A, version(c), "ID", token(90000000)).startswith("-ERR")


if __name__ == "__main__":
    run(check)
