"""Cross-check the final five local suite logs without connecting to any database."""
from pathlib import Path
from random import Random
import re
import sys


def validate(logs):
    p30, p31, p32, p33, p34 = logs
    tickets = set()

    def record(raw):
        assert raw not in tickets
        assert re.fullmatch(rb"[0-9]+:(?:[0-9a-f]{32}|\0:\xff)", bytes.fromhex(raw))
        tickets.add(raw)

    def lines(log, prefix):
        return [line for line in log.splitlines() if line.startswith(prefix)]

    race = lines(p30, "P30 original ")
    assert len(race) == 15
    for n, row in enumerate(race):
        _, _, kind, who, request, outcome = row.split()
        record(request)
        if n < 2:
            assert kind == "race" and who == "70"
        else:
            assert outcome == "committed"
            if n == 2:
                assert (kind, who) == ("disconnect", "61")
            else:
                assert who == ("61" if n < 9 else "70")
                assert kind == ("crash","crash","lost","crash","disconnect","lost")[(n-3)%6]
    assert sorted(line.split()[-1] for line in race[:2]) == ["committed", "conflict"]
    assert "P30 damaged source/target before plan, retirement and activation rejected" in p30
    assert "P30 two competing approvals, 15 original requests and all handoff boundaries passed" in p30
    assert "P31 size bounds, gap, mutation, stale approval, CLI and frozen selection passed" in p31
    page, = lines(p31, "P31 page ")
    record(page.split()[2])
    assert page.endswith(" committed")
    first, = lines(p31, "P31 sealed first batch ")
    assert first.split()[-2] == "128"
    assert bytes.fromhex(first.split()[-1]) == b"{bfq20:73686973746f7279333130}:event:0000ff:1"
    assert "P31 130 TiKV originals in acceptance order, SQLite 5 -> 15 -> 25, no replay" in p31

    # Independent schedule. Rebuild job bytes from seed, including intervening
    # draws for counter increments and subscriber amounts.
    rng = Random(32001)
    expected = []
    def event(n):
        job = b"life\0"+n.to_bytes(2, "big")+rng.randbytes(5)
        return (b"{bfq20:7330}:event:"+job.hex().encode()+b":0").hex()
    for start, members in ((1, 1), (3, 2), (5, 2), (7, 3), (9, 3), (12, 2)):
        for _ in range(16):
            rng.randint(-20, 30)
        pair = [event(start), event(start+1)]
        fault = ("project", "claim", "target", "ack")[(start+1)%4]
        expected.extend((eid, fault) for eid in reversed(pair))
        for _ in range(2*members):
            rng.randint(1, 30)
        if start in (9, 12):
            expected.append((event(start+2), "ack" if start == 9 else "target"))
            for _ in range(members):
                rng.randint(1, 30)
    for line, (eid, point) in zip(lines(p32, "P32 original "), expected, strict=True):
        _, _, actual, fault, request = line.split()
        assert (actual, fault) == (eid, point)
        record(request)
    groups = [
        ((8,), 2, 1, 16, [49,None,None]), ((9,), 2, 2, 16, [49,None,None]),
        ((19,20,21), 4, 2, 32, [79,22,None]), ((31,), 6, 2, 48, [108,42,None]),
        ((32,), 6, 3, 48, [108,42,None]), ((44,45,46,47), 8, 3, 64, [119,56,16]),
        ((59,), 10, 3, 80, [169,78,49]), ((62,63,64,65), 11, 4, 80, [185,78,49]),
        ((69,), 11, 4, 80, [185,83,74]), ((79,), 13, 4, 96, [234,83,114]),
        ((82,83,84), 14, 5, 96, [234,83,122]), ((87,), 14, 5, 96, [248,83,122]),
        ((95,), 16, 5, 112, [248,83,146]),
    ]
    assert lines(p32, "P32 checkpoint ") == [
        f"P32 checkpoint {n} jobs {jobs} version {v} receipts {receipts} balances {balances}"
        for steps, jobs, v, receipts, balances in groups for n in steps]
    assert "P32 same four datasets, two V9 moves, all original receipts passed 95" in p32
    unknown, credit = lines(p33, "P33 original ")
    new, = lines(p33, "P33 new owner ")
    record(unknown.split()[2])
    record(new.split()[3])
    value = {"COMMITTED":42, "MISSING":40}[unknown.split()[4]]
    assert unknown.endswith(f"UNKNOWN {unknown.split()[4]} observed {value}")
    assert new.endswith(f"COMMITTED {value+7} old voter and gateways fenced")
    fields = credit.split()
    record(fields[2])
    record(fields[5])
    assert fields[3:5] == ["COMMITTED", "credit"] and fields[6:] == ["MISSING", "then", "conflict"]
    assert "P33 both control gateways unavailable, two unresolved deliveries retained" in p33
    assert "P33 four orders, eight credits, both independent control readers agree" in p33
    assert "P34 original R26 continued 10/20/30, legacy reader rejected R31" in p34
    assert "P34 legacy B25/C19/V9 restored, authentic D28 rejected, live retirement required" in p34
    assert len(tickets) == 34


if __name__ == "__main__":
    if len(sys.argv) != 6 or not __debug__:
        raise SystemExit("python3 tests/p34_verify.py P30_LOG P31_LOG P32_LOG P33_LOG P34_LOG")
    logs = [Path(arg).read_text() for arg in sys.argv[1:]]
    validate(logs)
    mutations = [
        ("P30 original race ", "committed", "pending"),
        ("P31 sealed first batch ", "128", "127"),
        ("P32 checkpoint 65 ", "185", "184"),
        ("P33 original ", "UNKNOWN", "FAILED"),
        ("P34 legacy B25/", "D28", "D30"),
    ]
    for index, (prefix, before, after) in enumerate(mutations):
        log = logs[index]
        sample = next(row for row in log.splitlines() if row.startswith(prefix) and before in row)
        for replacement in ("", sample.replace(before, after, 1)):
            broken = logs.copy()
            broken[index] = log.replace(sample, replacement, 1)
            try:
                validate(broken)
            except (AssertionError, ValueError):
                continue
            raise AssertionError("accepted changed evidence")
    print("P30-P34 34 original requests, 23 checkpoints and upgrade outcomes verified, 10 damaged logs rejected")
