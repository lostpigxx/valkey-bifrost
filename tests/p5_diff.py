"""Native Valkey is the reference. BR. and native keys use separate storage."""
import random

from module import Client, valkey
from p5_hash import K, F
from regions import split
from stack import tikv

FIELDS = [b"", F, b"f", b"x", b"xy", b"a\0", b"a\0\xff", b"\xff", b"*"]
VALUES = [b"", b"0", b"2", b"-2", b"01", b"-0", b"x\0\xff", b"9223372036854775807",
          b"-9223372036854775808", b"999999999999999999999"]
COMMANDS = ("HSET HSET HSETNX HGET HINCRBY HDEL HMGET HGETALL HLEN HKEYS HVALS "
            "HSTRLEN HEXISTS EXISTS TYPE DEL SET GET INCRBY GETDEL MSET MGET "
            "EXPIRE PERSIST HSCAN").split()


def call(c, prefix, cmd, *args):
    if cmd == "HSCAN":
        all_items, cursor = {}, b"0"
        for _ in range(100):
            result = c(prefix+cmd, K, cursor, "COUNT", 2)
            if isinstance(result, str):
                return result.split()[0]
            cursor, items = result
            assert len(items) % 2 == 0
            all_items.update(zip(items[::2], items[1::2]))
            if cursor == b"0":
                return all_items
        raise AssertionError("scan failed to terminate")
    reply = c(prefix+cmd, K, *args)
    if isinstance(reply, str) and reply.startswith("-"):
        if reply.startswith("-WRONGTYPE"):
            return "-WRONGTYPE"
        if "overflow" in reply:
            return "overflow"
        if "integer" in reply:
            return "integer"
        raise AssertionError((cmd, args, reply))
    if cmd == "HGETALL" and isinstance(reply, list):
        assert len(reply) % 2 == 0
        return dict(zip(reply[::2], reply[1::2]))
    if cmd in ("HKEYS", "HVALS"):
        return sorted(reply)
    return reply


def compare(c, seed, count=500):
    rng = random.Random(seed)
    seen = set()

    def check(cmd, *args):
        expected = call(c, "", cmd, *args)
        actual = call(c, "BR.", cmd, *args)
        assert actual == expected, (seed, index, cmd, args, expected, actual)
        return actual

    for index in range(count):
        cmd = rng.choice(COMMANDS)
        seen.add(cmd)
        f, g = rng.choices(FIELDS, k=2)
        a, b = rng.choices(VALUES, k=2)
        n = rng.choice([-1, 0, 1, 2**63-1])
        args = {
            "HSET": (f, a, g, b), "HSETNX": (f, a), "HGET": (g,),
            "HINCRBY": (f, n), "HDEL": (g, f, g), "HMGET": (f, g, f),
            "HSTRLEN": (g,), "HEXISTS": (g,), "INCRBY": (n,),
            "SET": (a, rng.choice(["NX", "XX"])), "MSET": (a, b"{demo}z", b),
            "MGET": (b"{demo}z", K), "EXPIRE": (rng.choice([0, 3600]),),
        }.get(cmd, ())
        check(cmd, *args)
        kind = check("TYPE")
        if kind == "hash":
            check("HGETALL")
            check("HLEN")
        else:
            check("GET")
        expected_ttl, actual_ttl = c("PTTL", K), c("BR.PTTL", K)
        assert expected_ttl == actual_ttl or min(expected_ttl, actual_ttl) > 0
    assert seen == set(COMMANDS)
    print(f"native differential seed={seed} steps={count} commands={len(seen)} passed", flush=True)


def check(backend):
    with valkey(backend, "cache_entries=32") as port, Client(port) as c:
        for proto in (2, 3):
            assert c("HELLO", proto)
            compare(c, 580+proto)


if __name__ == "__main__":
    check("backend=memory")
    with tikv() as endpoint:
        separated = split(endpoint)
        check(f"pd_endpoints={endpoint}")
        assert separated()
