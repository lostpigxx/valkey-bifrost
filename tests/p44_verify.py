"""Independent standard-library reader. No SDK, live database or test model."""
from collections import defaultdict
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
from random import Random
import re
import sys

from p39_verify import event, one, rows

BASE = "ae995e9598ac602a848a86f32a92e15bd41a996c"
HASH = "([0-9a-f]{64})"
ID = "([0-9a-f]+)"


def sdk(rid):
    assert re.fullmatch(rb"[0-9]+:[0-9a-f]{32}", bytes.fromhex(rid)), rid
    return rid


def restore(log):
    one(log, "P40 negative ", BASE+" 42 -> 51")
    ids = one(log, "P40 isolated ", f"{ID} {ID} 42 MISSING")
    matrix, = one(log, "P40 matrix ", f"7 writers 5 types 7 controls 2 cuts old lease denied {ID}")
    assert len(set((*ids, matrix))) == 3
    assert all(bytes.fromhex(rid).endswith(b":\0:\xff") for rid in (*ids, matrix))
    one(log, "P40 revived ", "-(?:UNKNOWN|ERR) disjoint MISSING")
    one(log, "P40 creator ", "first preserved 8 atomic import preserved 42")
    one(log, "test storage::cross::tests::restore_after_group_admission ", r"\.\.\. ok")
    assert len(rows(log, "test result: ok. 18 passed; 0 failed;")) == 2


def registry(log):
    claims = one(log, "P41 negative ", f"duplicate producer rolled back ready two claims {HASH} {HASH}")
    _, *tips = one(log, "P41 registered ", f"([0-9a-f]{{32}}) {HASH} {HASH} {HASH} pending recovered")
    approval, claim = one(log, "P41 winner ", f"[01] {HASH} {HASH}")
    opened, = one(log, "P41 open ", f"{HASH} 4 sealed 4 active generation 3")
    assert len({*claims, *tips, approval, claim, opened}) == 8
    ids = set()
    for op, line in zip(("fence", "activate"), rows(log, "P41 cut "), strict=True):
        name, rid, state = line.split()
        assert name == op and state == "COMMITTED" and sdk(rid) not in ids
        ids.add(rid)


def requests(log):
    negative, = one(log, "P42 negative ", f"{ID} lost WAL 10 17 10 expired unknown")
    seen, total = {sdk(negative)}, 0
    expected = []
    for seed in range(42001, 42004):
        rng = Random(seed)
        order = ["unknown", "disconnect", "conflict", "missing", "denied"]
        rng.shuffle(order)
        for kind in order:
            offer = total+rng.randint(1, 99)
            result = {"missing": "unknown", "denied": "not_executed",
                      "conflict": "conflict"}.get(kind, "committed")
            if result == "committed":
                total = offer
            expected.append((str(seed), f"{kind} {offer} {total} {result}"))
    for line, (seed, body) in zip(rows(log, "P42 request "), expected, strict=True):
        actual, rid, rest = line.split(maxsplit=2)
        assert (actual, rest) == (seed, body) and sdk(rid) not in seen
        seen.add(rid)
    one(log, "P42 migration ", f"15 {total} 9 retained 3 withheld 3 quarantined")
    expired = one(log, "P42 expiry ", f"{ID} {ID} swept 2 committed unknown")
    drain, = one(log, "P42 drain ", f"{ID} lease expired exited once 10")
    control, = one(log, "P42 control ", f"{ID} expired immutable original installed rejected")
    assert len(seen.union(map(sdk, (*expired, drain, control)))) == 20
    for prefix in ("Original control tickets, lost success", "P27 pinned and live segments protected"):
        assert len(rows(log, prefix)) == 2


def capacity(log):
    one(log, "P43 negative ", "legacy inventory accepted String 1048577 Rust rejected")
    limits = []
    for kind, cap in (("part-rows", 8192), ("part-bytes", 4194304), ("artificial-parts", 512),
                      ("rows", 1048576), ("bytes", 536870912)):
        for n in (cap-1, cap, cap+1):
            status = "accepted" if n <= cap else "rejected"
            if kind == "part-bytes":
                info = (5, n-16, 1)
            elif kind == "bytes":
                info = (513, n, 171)
            else:
                parts = {"part-rows": 1, "artificial-parts": n, "rows": (n+8191)//8192}[kind]
                info = (n, 17+34*n, parts)
            limits.append(f"{kind} {n} {status} "+" ".join(map(str, info)))
    assert rows(log, "P43 limit ") == limits
    one(log, "P43 split ", f"23 {ID} five corruptions rejected oversized receipt preserved")
    one(log, "P43 child ", "file limit 65536 partial unpublished resumed")
    one(log, "P43 GC ", "scan and resume expired fresh verified")
    one(log, "test reject_expired_shard_snapshots ", r"\.\.\. ok")
    uncertain = [sdk(rid) for rid in rows(log, "P43 unknown ")]
    assert len(uncertain) == len(set(uncertain)) >= 3
    assert rows(log, "P43 resolved ") == [rid+" committed" for rid in uncertain]
    sizes = (4096, 8192, 16384)
    assert rows(log, "P43 publications ") == list(map(str, sizes))
    pages, cuts, credits, ends, pins = [], [], [], [], set()
    for n in sizes:
        approval, = one(log, f"P43 pages {n} ", f"{n//128} {n//256+1} {HASH}")
        archive, = one(log, f"P43 archive {n} ", f"{n*3//2+12} {HASH} 3 damaged 1 pinned 3 collected 1 active")
        pins.update((approval, archive))
        balance, digest = 0, sha256()
        for i in range(n):
            job, part = divmod((173*i+37) % n, 2)
            eid = event(b"history"+job.to_bytes(2, "big"), part)
            balance = 7000-i if i % 128 == 127 else balance+1+i%13
            digest.update(f"{i} {eid} {balance} {i:04x}\n".encode())
            if i in (127, n//2, n-2):
                cuts.append(f"{n} {i+1} {eid} {balance} confirmable delivered")
            if (i+1) % 128 == 0:
                pages.append(f"{n} {(i+1)//128} {balance} {digest.hexdigest()}")
            if (i+1) % 512 == 0:
                credits.append(f"{i+1} {balance}")
        ends.append(f"{n} {balance} {digest.hexdigest()}")
    assert len(pins) == 6
    for prefix, expected in (("page", pages), ("cut", cuts), ("credited", credits), ("rebuilt", ends)):
        assert rows(log, f"P43 {prefix} ") == expected, prefix


def journals(log):
    ledger, counts = {}, defaultdict(int)
    digests = [sha256() for _ in range(4)]
    totals = [0]*4
    previous = (-1,)
    for line in rows(log, "P44 ticket "):
        group, route, client, index, rid, result, width = line.split()
        g, r, c, i = map(int, (group, route, client, index))
        assert 0 <= g <= 3 and 0 <= r <= 3 and 0 <= c <= (1 if r == 2 else 2)
        assert sdk(rid) not in ledger and result == "1" and 1 <= int(width) <= 12
        assert (g,r,c,i) > previous and counts[g,r,c] == i
        previous = ledger[rid] = (g,r,c,i)
        counts[g,r,c] += 1
        totals[g] += 1
        digests[g].update((line+"\n").encode())
    assert rows(log, "P44 journal ") == [f"{g} {totals[g]} {d.hexdigest()}" for g,d in enumerate(digests)]
    for g in range(4):
        for r in range(4):
            assert counts[g,r,0] > 0
            if g:
                # Installed history contains all prior rows except the old fence.
                assert counts[g,r,0] >= counts[g-1,r,0]+4
    return ledger, counts


def campaign(log):
    producer, original, first_pin = one(log, "P44 A ", f"{BASE} ([0-9a-f]{{32}}) {ID} {HASH} W35 W41 downgrade rejected")
    ledger, counts = journals(log)
    assert ledger[original][:3] == (0,0,1)
    for label in ("data", "control"):
        ids = one(log, f"P44 C {label} ", rf"regions 2 3 (\d+) (\d+) ({label}[012]) ({label}[012])")
        assert ids[0] != ids[1] and ids[2] != ids[3]
    one(log, "P44 original ", "unreachable kept isolated")
    docs, others, previous = {first_pin}, set(), None
    for i in range(1,4):
        parent, ready = one(log, f"P44 rollback {i} ", f"{HASH} {HASH} isolated")
        assert (previous is None or previous == parent) and parent != ready
        src, size = one(log, f"P44 export {i} ", r"([0-9a-f]{32}) (\d+)")
        pin, parts, stale = one(log, f"P44 B {i} ", f"{HASH} ([0-9]+) {ID} isolated resumed stale rejected")
        assert int(parts) >= 2 and int(size) > 128 and bytes.fromhex(stale).endswith(b":\0:\xff")
        approval, tip = one(log, f"P44 D {i} ", f"{HASH} {HASH} {3+3*i} one winner 4 sealed 4 active")
        retained, = one(log, f"P44 retained {i} ", f"{ID} stale expired committed")
        docs.update((src, pin, approval, tip, ready))
        previous = tip
        others.update((stale, sdk(retained)))
        for op, line in zip(("fence","activate"), rows(log, f"P44 cut {i} "), strict=True):
            verb, ticket, ordinal = line.split()
            g, r, c, n = ledger[ticket]
            assert verb == op and c == 0 and int(ordinal) == n
            if op == "fence":
                assert (g,r,n) == (i-1,0,counts[i-1,0,0]-1)
            else:
                assert g == i and r != 0 and n == counts[i-1,r,0]
    assert len(others) == 6 and not others.intersection(ledger)
    actual = rows(log, "P39 model ")
    ids = json.loads(actual[0].split(maxsplit=1)[1])["ids"]
    assert ids[0] == producer and len(set(ids)) == len(ids) == 4
    assert all(re.fullmatch("[0-9a-f]{32}", k) for k in ids)
    first = event(b"upgrade")
    people = dict.fromkeys("123", "active")
    balances = dict.fromkeys("123")
    history = [[first, 1, dict.fromkeys("123", "unstarted"), False]]
    totals, snapshots, attempts = [], [], []
    def save(label):
        obj = dict(ids=ids, jobs=len(history), version=1 if label=="initial" else 2,
                   members=people, balance=balances, total=totals[-1] if totals else 0,
                   receipts=len(totals), history=history)
        snapshots.append((label, deepcopy(obj)))
    def issue():
        eid = event(b"life\0"+(len(history)+1).to_bytes(2, "big")+rng.randbytes(5))
        history.append([eid, min(i,2), dict.fromkeys("123" if i == 1 else "12", "unstarted"), False])
        return history[-1]
    def credit(item, only=False):
        for member in reversed(item[2]):
            if only and member != "1" or item[2][member] == "delivered":
                continue
            balances[member] = (balances[member] or 0)+rng.randint(1,30)
            item[2][member] = "delivered"
            if member == "1":
                fault = ("project","claim","target","ack")[len(history)%4]
                attempts.append((item[0], fault, i-1))
        item[3] = not only
    save("initial")
    for i in range(1,4):
        seed = 44000+i
        rng = Random(seed)
        for _ in range(16):
            totals.append((totals[-1] if totals else 0)+rng.randint(-20,30))
        if i == 1:
            credit(history[0])
        else:
            left, right = issue(), issue()
            credit(right)
            credit(left)
        pending = issue()
        credit(pending, True)
        if i == 1:
            people["3"] = "draining"
        save(f"before{i}")
        save(f"after{i}")
        rebuild, = one(log, f"P44 E {i} ", f"{len(history)} {balances['1']} {HASH} rehydrated")
        docs.add(rebuild)
        credit(pending)
        people["3"] = "exited"
        save(f"live{i}")
        one(log, f"P44 F {seed} ", f"{producer} {len(history)} {totals[-1]} {len(totals)}")
    assert len(docs) == 19
    for line, (label, expected) in zip(actual, snapshots, strict=True):
        name, body = line.split(maxsplit=1)
        assert name == label and json.loads(body) == expected, name
    seen = set()
    for line, (eid, fault, g) in zip(rows(log, "P32 original "), attempts, strict=True):
        item, action, rid = line.split()
        assert (item,action) == (eid,fault) and rid not in seen
        assert ledger[rid][:3] == (g,1,2 if fault == "target" else 1)
        seen.add(rid)
    for i, (line, total) in enumerate(zip(rows(log, "P44 counter "), totals, strict=True)):
        rid, value = line.split()
        assert bytes.fromhex(rid).endswith(b":\0:\xff"+i.to_bytes(4,"big")) and int(value) == total
        if i == 0:
            one(log, "P44 partition both ", line)
    one(log, "P44 final ", f"{producer} {len(ledger)} {len(attempts)} {totals[-1]} 12")


if __name__ == "__main__":
    if len(sys.argv) != 6 or not __debug__:
        raise SystemExit("python3 tests/p44_verify.py P40_LOG P41_LOG P42_LOG P43_LOG P44_LOG")
    for verify, name, prefix, before, after in zip(
            (restore, registry, requests, capacity, campaign), sys.argv[1:],
            ("P40 matrix ", "P41 cut fence ", "P42 request ", "P43 page 16384 128 ", "P44 ticket "),
            ("7 writers", "COMMITTED", "conflict", "-9383", " 1 "),
            ("6 writers", "unknown", "committed", "-9382", " 0 "), strict=True):
        log = Path(name).read_text()
        verify(log)
        sample = next(line for line in log.splitlines() if line.startswith(prefix))
        assert before in sample
        for replacement in ("", sample.replace(before, after, 1)):
            try:
                verify(log.replace(sample, replacement, 1))
            except (AssertionError, KeyError, ValueError):
                continue
            raise AssertionError("accepted damaged evidence")
    print("P40-P44 restore, registry, 15 requests, 28672 credits, three moves verified, 10 damaged logs rejected")
