"""Independent log reader. Use no SDK, server, test fixture or live store."""
from hashlib import sha256
import json
from pathlib import Path
from random import Random
import re
import sys


def rows(log, prefix):
    return [s.removeprefix(prefix) for s in log.splitlines() if s.startswith(prefix)]


def one(log, prefix, pattern):
    row, = rows(log, prefix)
    match = re.fullmatch(pattern, row)
    assert match, row
    return match.groups()


def event(job, index=0):
    return f"{{bfq20:7330}}:event:{job.hex()}:{index}".encode().hex()


def recovery(log):
    old, new = one(log, "P35.0 old ", r"B25 \+ co-restored pin, V9, four C19 and SQLite pass locally "
                   r"([0-9a-f]{64}) ([0-9a-f]{64}) balances 25 50")
    assert old != new
    assert rows(log, "P35 CAS ") == [f"{i} {phase} rollback and lost reply" for i, phase in
        enumerate(("ready", "open", "ready", "claimed", "open"), 1)]
    assert rows(log, "P35 publication ") == ["C19 four cuts passed", "B25 four cuts passed"]
    pins = one(log, "P35 blocked ", r"missing, expired, complete rollback and four mixtures "
               r"([0-9a-f]{64}) ([0-9a-f]{64})")
    winner, = one(log, "P35 sole winner ", r"([0-9a-f]{64}) four sealed, generation 3, SQLite 75")
    assert len({winner, *pins}) == 3


def capacity(log):
    assert rows(log, "P36 V9 ") == [
        f"{kind} {n} {'accepted' if n <= limit else 'rejected'}"
        for kind, limit, sizes in (("rows", 65536, [65535,65536,65537,90000]),
                                    ("bytes", 1 << 26, [(1 << 26)+i for i in (-1,0,1)]))
        for n in sizes]
    one(log, "P36 seven ", "damaged inventories rejected 30 shards")
    rid, = one(log, "P36 snapshot ", "66898 ([0-9a-f]+) frozen 42 live 99")
    assert bytes.fromhex(rid).endswith(b":\0:\xff")
    one(log, "P36 restored ", f"66898 {rid} committed 42, all five types and TTL")
    one(log, "P36 B36 ", "[0-9a-f]{64} versions 1 3 original receipts, exit 10 50 40")
    one(log, "P31 size ", "bounds, gap, mutation, stale approval, CLI and frozen selection passed")
    one(log, "P36 publications ", "4096")
    sizes = (127,128,129,1024,4096)
    pins = set()
    for row, size in zip(rows(log, "P36 selection "), sizes, strict=True):
        n, batches, pin = row.split()
        assert (int(n), int(batches)) == (size, (size+127)//128)
        assert re.fullmatch("[0-9a-f]{64}", pin) and pin not in pins
        pins.add(pin)
    balance, totals, samples = 0, [], []
    for i in range(4096):
        balance = 7000-i if i % 128 == 127 else balance+1+i%13
        if (i+1) % 512 == 0:
            totals.append(f"{i+1} {balance}")
        if i+1 in sizes:
            job, part = divmod((173*i+37) % 4096, 2)
            eid = event(b"history"+job.to_bytes(2,"big"), part)
            samples.append(f"{i+1} {balance} {eid}")
    assert rows(log, "P36 credited ") == totals
    assert rows(log, "P36 reconstructed ") == samples
    one(log, "P36 long history ", "6156 three segments, three corruptions")


def storage(log):
    one(log, "P37 SQLite ", "WAL main-only stale, uncommitted excluded, SQLITE_FULL rollback 10")
    rid, = one(log, "P37 journal ", "([0-9a-f]+) COMMITTED 10 readonly before and after send")
    one(log, "P37 C19 ", "B25 E18 segments 16 storage faults, two incomplete images rejected")
    one(log, "P37 eight ", "killed publications, no partial manifest")
    ids = one(log, "P37 clock ", "([0-9a-f]+) COMMITTED expired ([0-9a-f]+) MISSING conflict lease 2")
    assert len({rid,*ids}) == 3
    for line, (phase, state) in zip(rows(log, "P37 restart "),
            (("staged","MISSING 49"), ("prewritten","MISSING 40"), ("primary","COMMITTED 42")), strict=True):
        case, ticket, result = line.split(maxsplit=2)
        assert (case,result) == (phase,state) and bytes.fromhex(ticket).endswith(b":\0:\xff"+case.encode())
    one(log, "P37 stale writer ", "rejected -(?:UNKNOWN|ERR) expired TTL, old epoch fenced")


def journal(log):
    ledger, digest = {}, sha256()
    for line in rows(log, "P38 ticket "):
        rid, cmd, result, width = line.split()
        assert re.fullmatch(rb"[0-9]+:[0-9a-f]{32}", bytes.fromhex(rid))
        assert cmd == "BR.APPLYV" and rid not in ledger
        assert result in ("0","1") and 0 <= int(width) <= 16 and bool(int(width)) == bool(int(result))
        ledger[rid] = int(result)
        digest.update((line+"\n").encode())
    one(log, "P38 journal ", f"{len(ledger)} {digest.hexdigest()}")
    return ledger


def partition(log):
    for label in ("data", "control"):
        addresses, voters = one(log, f"P38 topology {label} ", r"([0-9.,:]+) leader "+label+r"[012] voters (\d+ \d+ \d+)")
        assert len(set(voters.split())) == len(set(addresses.split(","))) == 3
        assert all(a.startswith("127.0.0.1:") for a in addresses.split(","))
        leaders = one(log, f"P38 election {label} ", f"({label}[012]) ({label}[012])")
        assert len(set(leaders)) == 2
        one(log, f"P38 PD majority {label} ", "unavailable then restored")
    ledger = journal(log)
    assert len(ledger) == 548 and sum(ledger.values()) == 547
    duplicate = one(log, "P38 duplicate ", "([0-9a-f]+) ([0-9a-f]+) 1 0 41")
    assert len(set(duplicate)) == 2 and not set(duplicate).intersection(ledger)
    held, = one(log, "P38 held ", "([0-9a-f]+) MISSING fenced conflict")
    assert ledger[held] == 0
    total, ids = 0, set()
    for line, (seed, route) in zip(rows(log, "P38 schedule "),
           ((38001,"reply add"),(38002,"request remove"),(38003,"both exit")), strict=True):
        amount = Random(seed).randint(1,99)
        total += amount
        eid = event(b"order"+seed.to_bytes(4,"big"))
        rid = line.split()[4]
        assert line == f"{seed} {route} {eid} {rid} {amount} {total}"
        assert rid not in ids and ledger[rid] == 1
        ids.add(rid)
    rid, = one(log, "P38 fenced ", f"([0-9a-f]+) COMMITTED {total} 50 80")
    assert rid not in ids and ledger[rid] == 1
    prev, status, value = one(log, "P33 original ", "([0-9a-f]+) UNKNOWN (MISSING|COMMITTED) observed (40|42)")
    assert int(value) == (42 if status == "COMMITTED" else 40)
    current, = one(log, "P33 new owner ", f"([0-9a-f]+) COMMITTED {int(value)+7} old voter and gateways fenced")
    assert current != prev


def lifetime(log):
    one(log, "P39 legacy ", "9ee2e56ecc3e8579f73b8bbe8078e7cc03276b49")
    one(log, "P39 downgrade ", "rejected V10 B36")
    pin, = one(log, "P39 rollback ", "([0-9a-f]{64}) pending delivered isolated")
    newer, count = one(log, "P39 replacement ", "([0-9a-f]{64}) ([0-9]+) truncated blocked resumed 66")
    assert newer != pin and int(count) == 22
    ledger = journal(log)
    assert len(ledger) == sum(ledger.values()) == 566
    unique = set()
    for line, verb in zip(rows(log, "P39 decision "), ("fence","activate"), strict=True):
        op, rid, status = line.split()
        assert (op,status) == (verb,"COMMITTED") and ledger[rid] == 1 and rid not in unique
        unique.add(rid)
    snapshots = rows(log, "P39 model ")
    assert [line.split()[0] for line in snapshots] == ["upgraded","source","restored","live"]
    initial, source, restored, live = [json.loads(line.split(maxsplit=1)[1]) for line in snapshots]
    keys = initial["ids"]
    assert len(set(keys)) == len(keys) == 4 and all(re.fullmatch("[0-9a-f]{32}", k) for k in keys)
    first = event(b"upgrade")
    active = dict.fromkeys("123","active")
    assert initial == dict(ids=keys, jobs=1, version=1, members=active, balance=dict.fromkeys("123"),
                           total=0, receipts=0, history=[[first,1,dict.fromkeys("123","unstarted"),False]])
    totals = []
    def counters(rng):
        for _ in range(16):
            totals.append((totals[-1] if totals else 0)+rng.randint(-20,30))
    def issue(rng, n):
        return event(b"life\0"+n.to_bytes(2,"big")+rng.randbytes(5))
    rng = Random(39001)
    counters(rng)
    scores = {member:rng.randint(1,30) for member in "321"}
    second = issue(rng, 2)
    scores["1"] += rng.randint(1,30)
    history = [[first,1,dict.fromkeys("123","delivered"),True],
               [second,1,{"1":"delivered","2":"unstarted","3":"unstarted"},False]]
    active["3"] = "draining"
    assert source == restored == dict(ids=keys, jobs=2, version=2, members=active, balance=scores,
                                       total=totals[-1], receipts=16, history=history)
    for member in "32":
        scores[member] += rng.randint(1,30)
    history[1][2:] = [dict.fromkeys("123","delivered"), True]
    active["3"] = "exited"
    rng = Random(39002)
    counters(rng)
    third, fourth = issue(rng,3), issue(rng,4)
    for job in (third, fourth):
        history.append([job,2,dict.fromkeys("12","delivered"),True])
    for member in "2121":
        scores[member] += rng.randint(1,30)
    assert live == dict(ids=keys, jobs=4, version=2, members=active, balance=scores,
                        total=totals[-1], receipts=32, history=history)
    for index, (line, total) in enumerate(zip(rows(log,"P39 counter "), totals, strict=True)):
        rid, value = line.split()
        assert bytes.fromhex(rid).endswith(b":\0:\xff"+index.to_bytes(4,"big")) and int(value) == total
    for row, eid, failure in zip(rows(log, "P32 original "), (first,second,fourth,third),
                                 ("claim","target","project","project"), strict=True):
        actual, fault, ticket = row.split()
        assert (actual,fault) == (eid,failure) and ledger[ticket] == 1 and ticket not in unique
        unique.add(ticket)
    one(log, "P39 final ", f"{keys[0]} 39001 39002 {len(ledger)} 4 {totals[-1]}")


if __name__ == "__main__":
    if len(sys.argv) != 6 or not __debug__:
        raise SystemExit("python3 tests/p39_verify.py P35_LOG P36_LOG P37_LOG P38_LOG P39_LOG")
    for verify, name, prefix, before, after in zip(
            (recovery, capacity, storage, partition, lifetime), sys.argv[1:],
            ("P35 CAS 4 ", "P36 reconstructed 129 ", "P37 restart primary ", "P38 ticket ", "P39 model restored "),
            ("claimed", "6885", "COMMITTED 42", "BR.APPLYV", "draining"),
            ("open", "6886", "COMMITTED 40", "BR.CAS", "exited"), strict=True):
        log = Path(name).read_text()
        verify(log)
        sample = next(line for line in log.splitlines() if line.startswith(prefix))
        assert before in sample
        for substitute in ("", sample.replace(before, after)):
            try:
                verify(log.replace(sample, substitute, 1))
            except (AssertionError, ValueError):
                continue
            raise AssertionError("accepted damaged evidence")
    print("P35-P39 recovery, 4096 credits, storage, partitions and upgrade verified, 10 damaged logs rejected")
