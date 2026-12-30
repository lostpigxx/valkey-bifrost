"""Fixed standard SET EX/PX checks. --fault requires bench-metrics,fault-injection."""
import argparse
from tempfile import TemporaryDirectory
from time import monotonic, sleep

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from gate import Gate, crash
from module import Client, encode, valkey
from regions import split
from stack import tikv
from v1_p1 import candidate
from v1_p2 import cli, client, observe
from v1_p3_replacement import expiry_window
from v1_p3_timestamps import check_delta


def commands(port, proto):
    key = f"ttl:{proto}"
    binary = b"new\x00\xff\r\n"
    with client(port, protocol=proto, retry=Retry(NoBackoff(), 0)) as c:
        assert cli(port, "sEt", key, "first", "eX", 60, proto=proto).stdout == b"OK\n"
        assert c.get(key) == b"first" and 55000 < c.pttl(key) <= 60000
        assert c.set(key, binary, px=23123) is True
        assert cli(port, "GET", key, proto=proto).stdout == binary + b"\n"
        assert 20000 < c.pttl(key) <= 23123
        assert cli(port, "SET", key, "next", "pX", 60000, proto=proto).stdout == b"OK\n"
        assert c.get(key) == b"next" and 55000 < c.pttl(key) <= 60000
        assert c.set(key, b"", ex=30) and c.get(key) == b"" and 25000 < c.pttl(key) <= 30000
        assert c.set(key, binary) and c.pttl(key) == -1
        print("RESP", proto, "EX/PX create, overwrite, empty and binary values, plain SET passed")


def errors(port, peer=None):
    key = "unchanged"
    cases = [
        ("EX",), ("PX",), ("EX", 1, "PX", 2), ("PX", 2, "EX", 1),
        ("EX", 9223372036854776),  # seconds to milliseconds overflows
        ("EX", 9223372036854775), ("PX", 2**63 - 1),  # adding current time overflows
    ]
    for unit in ("EX", "PX"):
        cases.extend((unit, n) for n in (0, -1, "01", "+1", "1.5", b"", b"1\0", 2**63))
    if peer:
        # Outside the prototype's allowlist. Valkey accepts some of these.
        cases.extend([("EX", 1, "EX", 2), ("PX", 1, "PX", 2), ("EX", 1, "NX"),
                      ("XX", "PX", 2), ("KEEPTTL",), ("EXAT", 1), ("PXAT", 1), ("GET",)])
    with Client(port) as wire, client(port, retry=Retry(NoBackoff(), 0)) as c:
        assert c.set(key, "old", px=60000)
        if peer:
            previous = peer("BR.GETV", key)
        _, earliest, latest = expiry_window(c, key)
        sleep(0.3)  # A reset to the original duration must be detectable.
        for options in cases:
            reply = wire("SET", key, "partial", *options)
            assert reply.startswith("-ERR"), (options, reply)
            assert wire("GET", key) == b"old"
            _, lower, upper = expiry_window(c, key)
            assert lower <= latest + 0.15 and upper >= earliest - 0.15, options
            if peer:
                assert peer("BR.GETV", key) == previous, options
        assert wire("SET", key, "large", "PX", 2**62) == "OK"
        assert 2**62 - 5000 < wire("PTTL", key) <= 2**62
        print(len(cases), "rejections preserved value and deadline, large signed PX accepted")


def lost_reply(target):
    for retry in (False, True):
        key = f"reply:{retry}"
        first = []

        def on_drop():
            with client(target) as reader:
                first.append(expiry_window(reader, key))
            sleep(0.4)  # A replay will now produce a visibly later deadline.

        options = {} if retry else {"retry": Retry(NoBackoff(), 0)}
        with observe(target, drop_first=(b"SET", b"+OK\r\n"), on_drop=on_drop) as (port, events):
            with client(port, **options) as c:
                try:
                    result = c.set(key, "written", px=60000)
                except redis.ConnectionError:
                    assert not retry
                else:
                    assert retry and result is True
        writes = [(args, reply, dropped) for args, reply, dropped in events if args[0] == b"SET"]
        assert [dropped for _, _, dropped in writes] == ([True, False] if retry else [True])
        assert all(args == writes[0][0] and reply == b"+OK\r\n" for args, reply, _ in writes)
        with client(target) as reader:
            assert reader.get(key) == b"written"
            _, lower, upper = expiry_window(reader, key)
        (_, earliest, latest), = first
        if retry:
            assert lower > latest + 0.25
        else:
            assert lower <= latest + 0.15 and upper >= earliest - 0.15
        print("redis-py", "default" if retry else "no retry", "confirmed writes", len(writes),
              "deadline shift ms", round((lower - earliest) * 1000))


def cut(pd, peer, point, unit):
    key = f"cut:{point}"
    assert peer("BR.SET", key, "old", "EX", 300) == "OK"
    old = peer("BR.GETV", key)
    with TemporaryDirectory() as tmp:
        gate = Gate(tmp, point)
        with candidate(pd, with_process=True, env=gate.env) as (port, proc), Client(port) as c:
            c.conn.sendall(encode("SET", key, "new", unit, 60 if unit == "EX" else 60000))
            gate.reached(proc)
            if point == "lost_ack":
                gate.resume()
                assert c.read().startswith("-UNKNOWN")
                stats = c.stats()
                assert stats["bifrost_commit_unconfirmed"] == stats["bifrost_txn_commit_calls"] == 1
            crash(proc)
    return key, old, point


def boundaries(pd, peer, port):
    # The initial SET materializes the stripe before counting a single overwrite.
    pending = []
    with Client(port) as c:
        for regions in (1, 2):
            if regions == 2:
                separated = split(pd)
            for unit, ttl in [("EX", 60), ("PX", 60000)]:
                assert c("SET", "count", "old") == "OK"
                before = c.stats()
                assert c("SET", "count", "new", unit, ttl) == "OK"
                check_delta(c, before, txn_begin_calls=1, txn_commit_calls=1,
                            txn_prewrite_calls=1, prewrite_responses=regions, lock_retries=0,
                            commit_1pc=int(regions == 1), commit_2pc=int(regions == 2),
                            commit_unconfirmed=0, reused_locks=3)
                assert peer("BR.GET", "count") == b"new" and 55000 < peer("BR.PTTL", "count") <= 60000
                print(unit, regions, "Region(s), one confirmed transaction")
            if regions == 1:
                pending.append(cut(pd, peer, "staged", "EX"))
                pending.append(cut(pd, peer, "one_pc", "PX"))
            else:
                pending.append(cut(pd, peer, "prewritten", "PX"))
                pending.append(cut(pd, peer, "primary", "EX"))
                pending.append(cut(pd, peer, "lost_ack", "PX"))
    # Let abandoned pessimistic locks expire. Do not retry any interrupted call.
    sleep(21)
    for key, old, point in pending:
        current = peer("BR.GETV", key)
        ttl = peer("BR.PTTL", key)
        if point in ("staged", "prewritten"):
            assert current == old and 240000 < ttl <= 300000, (point, current, ttl)
        else:
            assert current[0] == b"new" and current[1] != old[1] and 0 < ttl <= 60000
        print(point, current[0], "PTTL", ttl)
    assert separated()


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("This check requires Python assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--fault", action="store_true")
    args = parser.parse_args()
    if not args.fault:
        print("native Valkey")
        with valkey("backend=memory") as port:
            for proto in (2, 3):
                commands(port, proto)
            errors(port)
            lost_reply(port)
    print("Bifrost")
    with tikv() as pd, valkey(f"pd_endpoints={pd}") as module, Client(module) as peer, \
            candidate(pd) as port:
        if args.fault:
            boundaries(pd, peer, port)
        else:
            for proto in (2, 3):
                commands(port, proto)
            errors(port, peer)
            lost_reply(port)
