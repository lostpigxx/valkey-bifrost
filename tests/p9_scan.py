"""Static exact coverage, filtered empty pages, binary continuation and churn."""
from module import Client
from p9_keys import A, B, F, KEYS, SEED, put, run, wait


def scan(c, port):
    def cmd(cursor=0, *opts):
        return c("BR.SLOTSCAN", A, cursor, *opts)

    def collect(*opts):
        cursor = 0
        result = []
        for _ in range(200):
            page = cmd(cursor, *opts)
            assert isinstance(page, list), page
            cursor, names = page
            result += names
            if cursor == b"0":
                return result
        raise AssertionError("scan never finished")

    assert cmd() == [b"0", []]
    assert c("COMMAND", "GETKEYS", "BR.SLOTSCAN", A, 0, "MATCH", "*") == [A]
    assert c("BR.SET", b"", "v") == "OK"
    assert c("BR.SLOTSCAN", b"", 0) == [b"0", [b""]]
    keys = [b"{demo}" + bytes([i]) for i in range(72)] + [A, A+b"\0", A+F, A+b"x"*(4096-len(A))]
    for key in keys:
        assert c("BR.SET", key, "v") == "OK"
    for name, kind in zip(KEYS, SEED):
        put(c, name, kind)
    wanted = sorted(set(keys+KEYS))
    for ver in (2, 3):
        assert c("HELLO", ver)
        for size in (1, 9, 10000):
            assert collect("COUNT", size) == wanted
        for kind in SEED:
            group = [k for k in wanted if c("BR.TYPE", k) == kind]
            assert collect("TYPE", kind.upper(), "COUNT", 4) == group
        assert collect("MATCH", b"*\x00\xff", "COUNT", 3) == [k for k in wanted if k.endswith(F)]
        assert collect("MATCH", b"{demo}[A-C]") == [b"{demo}A", b"{demo}B", b"{demo}C"]
    assert c("HELLO", 2)
    cursor, result = cmd(0, "COUNT", 1, "TYPE", "hash")
    assert cursor != b"0" and not result
    assert cmd(cursor, "TYPE", "list").startswith("-STALECURSOR")
    assert cmd(cursor, "TYPE", "hash", "MATCH", "*").startswith("-STALECURSOR")
    assert c("BR.SLOTSCAN", b"", cursor, "TYPE", "hash").startswith("-STALECURSOR")
    bad = cursor[:-1] + (b"a" if cursor[-1:] != b"a" else b"b")
    assert cmd(bad, "TYPE", "hash").startswith("-STALECURSOR")
    for args in [(b"?",), (0, "TYPE", "bogus"), (0, "COUNT", -1), (0, "NOVALUES"),
                 (0, "COUNT", 2, "count", 9), (0, "MATCH", b"x"*1025)]:
        assert cmd(*args).startswith(("-ERR", "-STALECURSOR"))
    cursor, first = cmd(0, "COUNT", 2)
    assert first == wanted[:2]
    assert c("BR.DEL", *first) == 2
    assert c("BR.SET", first[0], "new") == "OK"
    assert c("BR.PEXPIRE", KEYS[3], 3) == 1
    wait(lambda: c("BR.EXISTS", KEYS[3]) == 0)
    assert cmd(cursor, "COUNT", 3)[1] == wanted[2:5]
    assert collect() == [k for k in wanted if k not in (first[1], KEYS[3])]
    assert c("ACL", "SETUSER", "limited", "on", "nopass", "+br.slotscan", "~{demo}a") == "OK"
    with Client(port) as restricted:
        assert restricted("AUTH", "limited", "") == "OK"
        assert restricted("BR.SLOTSCAN", A, 0).startswith("-NOPERM")
    assert c("ACL", "DELUSER", "limited") == 1


if __name__ == "__main__":
    run(scan)
