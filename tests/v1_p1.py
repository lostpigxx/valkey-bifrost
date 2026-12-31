"""V1-P1. Only one compute process at a time, with a shared disposable TiKV."""
from contextlib import contextmanager
import subprocess

from module import Client, MODULE, encode, valkey
from stack import HOST, ports, server, tikv, wait

RESP = MODULE.with_name("bifrost-resp")
CTL = MODULE.with_name("bifrost-ctl")
TAGGED = b"\xff{demo}\0\r\n"
CASES = {
    b"": b"",
    TAGGED: b"old\0\xff\r\n",
    b"x{\0\xff}y": b"",
    b"{}a{demo}": b"value",
    b"k" * 4096: bytes(range(256)) * 4096,
}


@contextmanager
def candidate(pd, port=None, *, with_process=False, env=None, owner=()):
    port = port or ports(1)[0]

    def ready():
        with Client(port) as c:
            return c("HELLO", 3)[b"server"] == b"bifrost"

    with server([RESP, pd, str(port), *map(str, owner)], env=env) as proc:
        wait(ready, proc)
        yield (port, proc) if with_process else port


def cli(port, proto, *args):
    return subprocess.check_output(
        ["valkey-cli", "-h", HOST, "-p", str(port), f"-{proto}", "--raw", *args],
        timeout=10)


def rejected(port):
    # A rejected DB switch or transaction must not run queued SETs in DB 0.
    for bad in (encode("SELECT", 1), encode("MULTI"), encode("SETNX", "absent", 1),
                encode("BR.SET", "absent", 1), b"*18\r\n", b"*9\r\n", b"*1\r\n$-1\r\n",
                b"*1\r\n$9999999999\r\n", encode("SET", "absent", 1)[:-2] + b"xx"):
        with Client(port) as c:
            c.conn.sendall(bad + encode("SET", "absent", "leaked"))
            assert c.read().startswith("-ERR")
            assert c.file.read(1) == b""
    with Client(port) as c:
        assert c("SET", TAGGED, "changed", "NX").startswith("-ERR")
        assert c("SET", "absent", "changed", "EX", 0).startswith("-ERR")
        assert c("SET", "absent", "changed", "PX", 60, "NX").startswith("-ERR")
        assert c("SET", b"x" * 4097, "v").startswith("-ERR")
        assert c("SET", "absent", b"x" * (2**20 + 1)).startswith("-ERR")
        assert c("GET", "absent") is None
        assert c("GET", TAGGED) == CASES[TAGGED]


def exercise(pd):
    config = (f"pd_endpoints={pd}", "cache_entries=0")
    with candidate(pd) as port, Client(port) as c:
        assert c("PING") == "PONG" and c("SELECT", 0) == "OK"
        for version, nil in [(2, b"$-1\r\n"), (3, b"_\r\n")]:
            hello = c("HELLO", version)
            if version == 2:
                hello = dict(zip(hello[::2], hello[1::2]))
            assert hello[b"proto"] == version
            c.conn.sendall(encode("GET", "absent"))
            assert c.file.readline() == nil
        for key, value in CASES.items():
            assert c("GET", key) is None
            assert c("sEt", key, b"previous") == "OK"
            assert c("SET", key, value) == "OK"
            assert c("get", key) == value
        assert cli(port, 2, "SET", "cli", "standard") == b"OK\n"
        rejected(port)
    print("P1 standard writes, binary limits, nulls and rejection passed")

    with valkey(*config) as port, Client(port) as c:
        assert c("BR.GET", "absent") is None
        assert c("BR.GET", "cli") == b"standard"
        assert c("GET", "cli") is None
        for key, value in CASES.items():
            assert c("BR.GET", key) == value
            assert c("BR.SET", key, b"module\0" + key) == "OK"
        assert c("BR.SET", "cli", "module") == "OK"
        assert c("BR.SET", "empty", b"") == "OK"
        assert c("BR.HSET", "hash", "field", "value") == 1
        assert c("BR.SET", "ttl", "temp", "EX", 600) == "OK"
    print("P1 module read candidate values after exit, then overwrote them")

    with candidate(pd) as port, Client(port) as c:
        assert cli(port, 3, "GET", "cli") == b"module\n"
        for key in CASES:
            assert c("GET", key) == b"module\0" + key
        assert c("GET", "empty") == b"" and c("GET", "absent") is None
        assert c("GET", "hash").startswith("-WRONGTYPE")
        assert c("GET", "ttl") == b"temp"
        c.conn.sendall(encode("SET", "ttl", "fresh") + encode("GET", "ttl"))
        assert c.read() == "OK" and c.read() == b"fresh"
    print("P1 module to candidate, valkey-cli RESP2/3 and ordered replies passed")

    with valkey(*config) as port, Client(port) as c:
        assert c("BR.GET", "ttl") == b"fresh" and c("BR.PTTL", "ttl") == -1
        assert c("BR.HGET", "hash", "field") == b"value"
    # Valkey assigns {demo} to 903. An entry point hashing the whole binary
    # key instead would fail to fence both the read and the write here.
    changed = subprocess.check_output([CTL, pd, "903", "1", "1", "2"], timeout=15)
    assert b"owner=2 epoch=2" in changed
    with candidate(pd) as port, Client(port) as c:
        assert c("GET", TAGGED).startswith("-FENCED")
        assert c("SET", TAGGED, "stale").startswith("-FENCED")
    with valkey(*config, "owner=2", "epoch=2") as port, Client(port) as c:
        assert c("BR.GET", TAGGED) == b"module\0" + TAGGED
    print("P1 TTL removal, wrong-type isolation and slot handoff passed")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("P1 requires Python assertions")
    with tikv() as endpoint:
        exercise(endpoint)
