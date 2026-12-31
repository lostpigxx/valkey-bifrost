"""V1-P6. Fixed handoffs on a private cluster, no workload generator."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from pathlib import Path
from struct import pack
import subprocess
from tempfile import TemporaryDirectory
from threading import Barrier
from time import monotonic, sleep

from gate import Gate, blocked, complete, control, crash, slot
from module import Client, encode
from p5_restore import decode
from p6_revision import stripe
from regions import BOUNDARY, split
from replicas import cluster
from restore import ctl
from stack import HOST, ports, restartable_tikv, wait
from v1_p1 import CTL, candidate, cli
from v1_p3 import settle
from v1_p3_layout import layout

X, COUNT, GONE, NEW = (b"{demo}" + suffix for suffix in (b"\0\xff", b"n", b"d", b"z"))
VALUE = b"old\0\xff\r\n"
OTHER = b"{other}n"
A, B = (1, 1), (2, 2)
FENCED = "-FENCED slot owner or epoch mismatch"


def status(tag, owner, revision):
    return f"slot={slot(tag)} owner={owner[0]} epoch={owner[1]} revision={revision}"


def move(pd, tag, current, dest, revision):
    expected = status(tag, (dest, current[1] + 1), revision)
    result = ctl(pd, slot(tag), *current, dest)
    assert result == expected, (result, expected)


def fenced(c, key):
    for cmd in (("GET", key), ("SET", key, 0), ("INCRBY", key, 1),
                ("EXPIRE", key, 1), ("PTTL", key), ("DEL", key)):
        result = c(*cmd)
        assert result == FENCED, (cmd, result)


def snapshot(pd):
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "snapshot"
        ctl("export", pd, path)
        return decode(path.read_bytes())


def verify_change(before, after):
    root = pack(">BH", 1, slot("demo"))
    changed = {root, *(root + bytes([stripe(k)]) for k in (X, COUNT, GONE))}
    assert len(changed) == 4 and root + bytes([stripe(NEW)]) not in before
    assert before.keys() == after.keys()
    assert {k for k in before if before[k] != after[k]} == changed
    for k in changed:
        assert before[k][:16] == pack(">QQ", *A)
        assert after[k] == pack(">QQ", *B) + before[k][16:]
    entry = before[pack(">BH", 2, slot("demo")) + X]
    assert int.from_bytes(entry[:8], "big") > 0 and entry[8:] == VALUE
    print(f"portable rows={len(before)} changed={len(changed)} (root + 3 stripes), "
          "unchanged data, absolute expiry, revisions and other slot")


def replace(pd):
    key = "{cold}x"

    def confirm(label, client, remaining, start):
        assert client("GET", key) == VALUE
        read = monotonic()
        ttl = client("PTTL", key)
        assert 0 < ttl <= remaining
        assert client("SET", key, VALUE, "EX", 60) == "OK"
        written = monotonic()
        print(f"{label} last PTTL to GET={(read-start)*1000:.1f} ms, "
              f"through PTTL and confirmed SET={(written-start)*1000:.1f} ms, "
              f"PTTL before overwrite={remaining}->{ttl}")

    old, new = ports(2)
    with candidate(pd, old), Client(old) as c:
        assert c("SET", key, VALUE, "EX", 60) == "OK"
        remaining = c("PTTL", key)
        start = monotonic()
    with candidate(pd, new), Client(new) as c:
        confirm("cold", c, remaining, start)
        assert ctl(pd, slot("cold")) == status("cold", A, 2)
        with candidate(pd, owner=B) as p, Client(p) as b:
            assert b("GET", key) == FENCED
            remaining = c("PTTL", key)
            start = monotonic()
            move(pd, "cold", A, 2, 2)
            end = monotonic()
            confirm("warm", b, remaining, start)
            print(f"warm includes ctl={(end-start)*1000:.1f} ms")
            assert ctl(pd, slot("cold")) == status("cold", B, 3)
            fenced(c, key)


def handoff(pd):
    with candidate(pd) as old, candidate(pd, owner=B) as new, \
            Client(old) as a, Client(new) as b:
        assert b("HELLO", 3)[b"server"] == b"bifrost"
        fenced(b, NEW)  # no slot root yet
        assert a("SET", X, VALUE, "PX", 60000) == "OK"
        assert a("SET", COUNT, 40) == a("SET", GONE, 1) == "OK"
        assert a("DEL", GONE) == 1 and a("SET", OTHER, 0) == "OK"
        fenced(b, COUNT)
        before = snapshot(pd)
        remaining = a("PTTL", X)
        move(pd, "demo", A, 2, 4)
        assert b("GET", X) == VALUE
        ttl = b("PTTL", X)
        assert 0 < ttl <= remaining and b("GET", GONE) is None
        verify_change(before, snapshot(pd))
        fenced(a, COUNT)
        fenced(a, NEW)
        fenced(b, OTHER)
        assert b("GET", NEW) is None and b("SET", NEW, 8, "PX", 3000) == "OK"
        assert b("GET", NEW) == b"8"
        assert a("INCRBY", OTHER, 1) == 1
        assert cli(new, 2, "INCRBY", COUNT, "2") == b"42\n"
        assert cli(new, 3, "GET", COUNT) == b"42\n"
        # Ask an unmodified client in cluster mode whether it can follow the error.
        p = subprocess.run(["redis-cli", "-c", "-e", "--raw", "-h", HOST, "-p",
                            str(old), "GET", COUNT], capture_output=True, timeout=10)
        assert p.returncode != 0 and b"FENCED" in p.stdout + p.stderr, p
        assert subprocess.check_output(["redis-cli", "-c", "--raw", "-h", HOST, "-p",
                                        str(new), "GET", COUNT], timeout=10) == b"42\n"
        assert ctl(pd, slot("demo")) == status("demo", B, 6)
        move(pd, "demo", B, 1, 6)
        fenced(a, COUNT)
        fenced(b, COUNT)
        with candidate(pd, owner=A) as stale, Client(stale) as c:
            fenced(c, COUNT)
        with candidate(pd, owner=(1, 3)) as current, Client(current) as c:
            assert c("GET", X) == VALUE and 0 < c("PTTL", X) <= ttl
            assert c("INCRBY", COUNT, 1) == 43
            fenced(c, OTHER)
            assert 0 < c("PTTL", NEW) <= 3000
            wait(lambda: c("PTTL", NEW) == -2, timeout=5)
            assert c("GET", NEW) is None
        assert a("GET", OTHER) == b"1"
    print("handoff and return, old connections and stale restart fenced, "
          "expiry observed, valkey-cli RESP2/3 passed, redis-cli -c required explicit switch")


def shared_identity(pd):
    key = "{team}n"
    with candidate(pd, with_process=True) as (p, proc), candidate(pd, owner=A) as q, \
            Client(p) as first, Client(q) as second:
        assert first("SET", key, 0, "EX", 60) == "OK"
        ttl = second("PTTL", key)
        ready = Barrier(2, timeout=5)

        def increment(c):
            ready.wait()
            return c("INCRBY", key, 1)

        # One pair of conflicting operations, each on its own connection.
        with ThreadPoolExecutor(2) as pool:
            results = sorted(pool.map(increment, (first, second)))
        assert results == [1, 2], results
        assert first("GET", key) == second("GET", key) == b"2"
        crash(proc)
        assert second("INCRBY", key, 1) == 3
        with candidate(pd) as r, Client(r) as restarted:
            # Killing one participant did not revoke its authority.
            assert restarted("INCRBY", key, 1) == 4
            assert 0 < second("PTTL", key) <= ttl
            move(pd, "team", A, 2, 5)
            fenced(restarted, key)
            fenced(second, key)
    with candidate(pd, owner=B) as p, Client(p) as b:
        assert b("GET", key) == b"4"
        assert 0 < b("PTTL", key) <= ttl
    print("two 1/1 writers returned 1,2, survivor 3, restarted 4, transfer fenced both")


def mixed_epochs(pd):
    x, y = "{east}x", "{west}y"
    assert slot("east") != slot("west")
    with candidate(pd) as p, Client(p) as a:
        assert a("SET", x, 1) == a("SET", y, 2) == "OK"
        move(pd, "east", A, 2, 1)
        move(pd, "west", A, 3, 1)
        move(pd, "west", (3, 2), 2, 1)
    with candidate(pd, owner=B) as p, candidate(pd, owner=(2, 3)) as q, \
            Client(p) as left, Client(q) as right:
        assert left("INCRBY", x, 10) == 11 and right("INCRBY", y, 10) == 12
        fenced(left, y)
        fenced(right, x)
        assert left("GET", x) == b"11" and right("GET", y) == b"12"
    print("same owner, two epochs: east 2/2 and west 2/3, wrong endpoint fenced in both directions")


@contextmanager
def pending(pd, tag, point):
    with TemporaryDirectory() as tmp:
        gate = Gate(tmp, point)
        with candidate(pd, with_process=True, env=gate.env) as (port, proc), Client(port) as c:
            c.conn.sendall(encode("INCRBY", "{" + tag + "}n", 2))
            gate.reached(proc)
            yield gate, proc, c


def races(pd, a, b):
    move(pd, "independent", A, 2, 1)
    # Writer has the lock. Transfer must include the writer's new revision.
    with pending(pd, "early", "staged") as (writer, _, c):
        with control("locking", pd, slot("early"), *A, 2) as (handoff, proc):
            handoff.resume()
            assert a("GET", "{early}n") == b"40"
            assert b("INCRBY", "{independent}n", 1) == 41
            writer.resume()
            assert c.read() == 42
            assert complete(proc) == status("early", B, 2)
    assert b("GET", "{early}n") == b"42"
    fenced(a, "{early}n")

    # A request admitted before transfer has not acquired its locks yet.
    with pending(pd, "late", "locking") as (writer, _, c):
        move(pd, "late", A, 2, 1)
        assert b("INCRBY", "{late}n", 10) == 50
        writer.resume()
        assert c.read().startswith("-FENCED")
    assert b("GET", "{late}n") == b"50"
    assert ctl(pd, slot("late")) == status("late", B, 2)

    # Commit before the transfer, deliver its success to the old connection after it.
    with pending(pd, "reply", "primary") as (writer, _, c):
        move(pd, "reply", A, 2, 2)
        writer.resume()
        assert c.read() == 42
        fenced(c, "{reply}n")
    assert b("GET", "{reply}n") == b"42"
    print("writer-first 42, independent slot 41, admitted late FENCED / 50, "
          "delayed success 42 after transfer")

    # A cached module read has checked its authority at a snapshot, but has
    # not fetched the old value. It can finish after a new Rust entry writes.
    key = "{cache}n"
    with blocked(pd, "string_fill", ("BR.GET", key), "cache_entries=16") as (gate, _, c):
        move(pd, "cache", A, 2, 1)
        assert b("INCRBY", key, 2) == 42
        gate.resume()
        assert c.read() == b"40"
        assert c("BR.GET", key).startswith("-FENCED")
        assert b("GET", key) == b"42"
    print("old module snapshot returned 40 after new owner wrote 42, next read FENCED")


def interrupted(pd, b, point):
    key = "{" + point + "}n"
    with pending(pd, point, point) as (gate, proc, c):
        if point == "lost_ack":
            gate.resume()
            assert c.read().startswith("-UNKNOWN")
        crash(proc)
        assert c.file.read(1) == b""
        start = monotonic()
        # A prewrite can outlive the process. Retry only the read while TiKV
        # resolves locks. Still require a definitive fence before any transfer.
        probes = []
        while True:
            reply = b("GET", key)
            probes.append(reply)
            if reply == FENCED:
                break
            assert point == "prewritten" and reply in (
                "-ERR storage unavailable", "-ERR storage read timeout"), probes
            # The SDK's pessimistic lock TTL is 20s. Allow one extra read deadline.
            assert monotonic() - start < 25, probes
            sleep(0.1)
        resolved = monotonic()
        assert resolved - start < 25, probes
        committed = point != "prewritten"
        move(pd, point, A, 2, 1 + committed)
        expected = 42 if committed else 40
        assert b("GET", key) == str(expected).encode()
        elapsed = monotonic() - start
        assert 0 < b("PTTL", key) <= 300000
        assert b("INCRBY", key, 10) == expected + 10
        print(point, "UNKNOWN" if point == "lost_ack" else "EOF",
              f"{len(probes)-1} transient read errors before FENCED",
              f"to fence={(resolved-start)*1000:.1f} ms,",
              f"manual takeover and first GET={elapsed*1000:.1f} ms, value={expected}, "
              f"distinct +10={expected+10}")


def direct_takeover(pd, b):
    # Contrast the read-first path with an immediate control operation on
    # another slot. Do not infer success or failure from a missing reply.
    tag, key = "direct", "{direct}n"
    with pending(pd, tag, "prewritten") as (_, proc, c):
        crash(proc)
        assert c.file.read(1) == b""
        start = monotonic()
        result = subprocess.run([CTL, pd, str(slot(tag)), "1", "1", "2"],
                                capture_output=True, text=True, timeout=15)
        first = monotonic() - start
        if result.returncode == 0:
            assert result.stdout.strip() == status(tag, B, 1)
        else:
            assert result.returncode == 1 and (
                "UNKNOWN" in result.stderr or "ERR storage unavailable" in result.stderr
            ), result
            # Allow the old pessimistic lock to expire before inspecting authority.
            sleep(max(0, 21 - first))
        observed = ctl(pd, slot(tag))
        assert observed in (status(tag, A, 1), status(tag, B, 1)), observed
        if observed == status(tag, A, 1):
            assert result.returncode != 0
            move(pd, tag, A, 2, 1)
        assert ctl(pd, slot(tag)) == status(tag, B, 1)
        assert b("GET", key) == b"40" and b("INCRBY", key, 10) == 50
        print(f"direct control={first*1000:.1f} ms", (result.stdout or result.stderr).strip(),
              "observed", observed, f"verified +10 at {(monotonic()-start)*1000:.1f} ms")


def faults(pd):
    tags = ("early", "late", "reply", "prewritten", "primary", "lost_ack", "control",
            "independent", "cache", "direct")
    assert len(set(map(slot, tags))) == len(tags)
    with candidate(pd) as old, candidate(pd, owner=B) as new, \
            Client(old) as a, Client(new) as b:
        for tag in tags:
            assert a("SET", "{" + tag + "}n", 40, "PX", 300000) == "OK"
        races(pd, a, b)
        for point in ("prewritten", "primary", "lost_ack"):
            interrupted(pd, b, point)
            fenced(a, "{" + point + "}n")
        # A missing handoff acknowledgement can be resolved by reading authority.
        with control("one_pc", pd, slot("control"), *A, 2) as (_, proc):
            crash(proc)
        assert ctl(pd, slot("control")) == status("control", B, 1)
        assert b("INCRBY", "{control}n", 1) == 41
        direct_takeover(pd, b)
        for tag in tags:
            fenced(a, "{" + tag + "}n")
        print(f"lost transfer ack resolved by status, all {len(tags)} old routes fenced")


def outage():
    # A second compute process cannot substitute for the only TiKV voter.
    with restartable_tikv() as (pd, start), ExitStack() as live:
        live.enter_context(start())
        with candidate(pd) as p, candidate(pd) as q, Client(p) as a, Client(q) as b:
            key = "{out}n"
            assert a("SET", key, 40) == "OK" and b("GET", key) == b"40"
            live.close()
            for c in (a, b):
                assert c("PING") == "PONG"
                c.conn.sendall(encode("GET", key))
            replies = [c.read() for c in (a, b)]
            assert all(r in ("-ERR storage unavailable", "-ERR storage read timeout")
                       for r in replies), replies
            with start():
                wait(lambda: a("GET", key) == b"40" and b("GET", key) == b"40")
                assert b("INCRBY", key, 2) == 42 and a("GET", key) == b"42"
                print("TiKV down, two PONGs, GET errors", replies, "restart 40 -> 42")


def check(voters, fault):
    with cluster(voters) as (pd, api, nodes):
        wait(lambda: layout(api, nodes, [], voters), timeout=100)
        separated = split(pd, replicas=voters)
        wait(lambda: layout(api, nodes, [BOUNDARY], voters), timeout=100)
        # PD can still be splitting unrelated system ranges at startup.
        settle(api, nodes)
        before = layout(api, nodes, [BOUNDARY], voters)
        assert before
        print("voters", sorted(nodes), "regions covering 01..08", before)
        if fault:
            faults(pd)
        else:
            replace(pd)
            handoff(pd)
            shared_identity(pd)
            mixed_epochs(pd)
        after = layout(api, nodes, [BOUNDARY], voters)
        assert separated() and after == before, (before, after)
        print("P6 passed, layout unchanged")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("P6 requires Python assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--voters", type=int, choices=(1, 3), default=1)
    parser.add_argument("--fault", action="store_true", help="requires fault-injection")
    options = parser.parse_args()
    check(options.voters, options.fault)
    if options.fault and options.voters == 1:
        outage()
