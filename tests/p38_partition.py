"""Two independent six-voter deployments. Keep every original SDK ticket until audit."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from hashlib import sha256
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
import socket

from module import encode
from p33_partition import (Link, cut, frontend, wait, ServerError, counter_failure, inspect, resolve)
from p35_rollback import (original, key, Dynamic, publish, score, MAIL, Isolated, fails,
                          cluster, stage, markers)
from p36_group import backup
from p38_topology import deployment, probe, HOST
from p24_restore import AUDIT
from p25_operations import begin, operation, advance
from bifrost import Client
from bifrost_audit import check
from bifrost_business import Adjust
from bifrost_checkpoint import Witness

SEEDS = (38001, 38002, 38003)


def duplicate(root, db):
    # Duplicate a real response, never its write. Each SDK request owns a new
    # connection. The second condition must not read the first result again.
    name = b"{duplicate}k"
    version = db("BR.GETV", name)[1]
    with socket.socket() as listener, ThreadPoolExecutor(1) as pool:
        listener.bind((HOST, 0))
        listener.listen()
        listener.settimeout(10)
        def proxy():
            for expected in (b":1\r\n", b":0\r\n"):
                with listener.accept()[0] as conn:
                    conn.settimeout(5)
                    with conn.makefile("rb") as src:
                        count = int(src.readline()[1:])
                        args = []
                        for _ in range(count):
                            length = int(src.readline()[1:])
                            args.append(src.read(length))
                            assert src.read(2) == b"\r\n"
                        db.conn.sendall(encode(*args))
                        raw = db.file.readline()
                        assert raw == expected
                        conn.sendall(raw+raw)
        future = pool.submit(proxy)
        client = Client(root/"duplicate", port=listener.getsockname()[1])
        first = client.write("BR.CAS", name, version, 41)
        second = client.write("BR.CAS", name, version, 42)
        assert first.applied and not second.applied
        future.result(timeout=10)
    assert db("BR.GET", name) == b"41"
    for result in (first, second):
        assert db("BR.RESULT", name, result.ticket.id, "WITHSTATUS") == [b"COMMITTED", int(result.applied)]
    print("P38 duplicate", first.ticket.id.hex(), second.ticket.id.hex(), "1 0 41")


def journals(groups):
    seen, digest = set(), sha256()
    for group in groups:
        for route in group:
            for client in (route.log.client, *(s.queue.client for s in route.sites if hasattr(s, "queue"))):
                assert not client.pending()
                with closing(client._db()) as db:
                    rows = db.execute("SELECT id,command,result,error FROM writes ORDER BY rowid").fetchall()
                for rid, command, result, error in rows:
                    assert not error and result in (0, 1) and rid not in seen
                    seen.add(rid)
                    local = client.resolve(rid)
                    remote = client.resolve(rid, refresh=True)
                    assert local == remote and local.applied == bool(result)
                    if client is route.log.client:
                        assert route.log.result(local.ticket) == ("committed" if result else "conflict")
                    row = f"{rid.hex()} {command.decode()} {result} {len(remote.versions)}"
                    digest.update((row+"\n").encode())
                    print("P38 ticket", row)
    print("P38 journal", len(seen), digest.hexdigest())
    return seen


def ready(data, control, db, log):
    for group, peer, label in ((data, db, b"data"), (control, log, b"control")):
        group.healthy()
        wait(lambda: peer("BR.GET", "{probe}pd") == label, timeout=120)


def scenario(root, stack, data, control):
    db, log = frontend(stack, data.pd), frontend(stack, control.pd)
    probe(data, db, "data")
    probe(control, log, "control")
    duplicate(root, db)
    routes = p, a, b, c = original(root/"original", db, log)
    stream = Dynamic.enroll(p, [a, b])
    total, requests, events = 0, set(), []
    for index, seed in enumerate(SEEDS):
        rng = Random(seed)
        job = b"order"+seed.to_bytes(4, "big")
        stream = Dynamic(p)
        eid = publish(stream, job)
        events.append(eid)
        x = stream.subscribe(a)
        handle = x.claim(eid, 600000)
        amount = rng.randint(1, 99)
        ticket = cut(a.sites[1].queue.client, Link(db),
                     lambda: x.process(handle, changes=[Adjust(b"score", amount)]), sent=True)
        requests.add(ticket.id)
        total += amount
        assert score(a) == str(total).encode()
        if index == 0:
            held_link = Link(db)
            held = cut(b.sites[0].queue.client, held_link,
                       lambda: stream.subscribe(b).claim(eid, 600000), sent=False)
            requests.add(held.id)
            assert inspect(b).receipt == "missing"
        member, verb = ((c, "add"), (b, "remove"), (b, "exit"))[index]
        oid = b"membership"+bytes([index])
        approval = begin(p, member, oid, verb)["approval"]
        left = p.current()
        direction = ("reply", "request", "both")[index]
        with ExitStack() as cutset:
            if index != 1:
                cutset.enter_context(data.partition(direction))
                assert db("BR.GET", eid).startswith("-ERR storage")
            if index != 0:
                cutset.enter_context(control.partition(direction))
                assert log("BR.GET", p.log.head).startswith("-ERR storage")
            fails(ServerError, lambda: advance(p, member, oid, approval))
            fails(ServerError, lambda: stream.queue.enqueue(b"blocked", b"unsafe"))
        ready(data, control, db, log)
        assert p.current() == left and p.sites[0].queue.state(b"blocked").payload is None
        assert inspect(a).outcome == "committed"
        resolve(a, inspect(a))
        assert a.sites[1].queue.client.resolve(ticket.id, refresh=True).applied
        assert x.resume(handle)
        if index == 0:
            pending = inspect(b)
            fails(Isolated, lambda: resolve(b, pending))
            b.freeze()
            assert b.rotate(b.preview()["plan"]) == 2
            assert held_link.release() == [0, []]
            assert not b.sites[0].queue.client.resolve(held.id, refresh=True).applied
            print("P38 held", held.id.hex(), "MISSING fenced conflict")
        current = operation(p, member, oid)
        assert advance(p, member, oid, current["approval"])["state"] == "committed"
        stream = Dynamic(p)
        group = ([a,b], [a,b,c], [a,c])[index]
        if b in group:
            assert stream.subscribe(b).deliver(eid, 60000, **MAIL)
        if c in group:
            assert stream.subscribe(c).deliver(eid, 60000, **AUDIT)
        assert stream.confirm(eid, group, 60000)
        assert not stream.subscribe(a).deliver(eid, 60000, changes=[Adjust(b"score", amount)])
        assert score(a) == str(total).encode()
        print("P38 schedule", seed, direction, verb, eid.hex(), ticket.id.hex(), amount, total)

    report = check(p, [a,b,c])
    assert [row["version"] for row in report["history"]] == [1, 2, 3]
    assert [row["event"] for row in report["history"]] == [eid.hex() for eid in events]
    assert all(row["status"] == "delivered" for row in report["history"])
    assert score(b) == b"50" and score(c) == b"80"
    # Preserve P33's real pending primary, interrupted quorum, old TiKV
    # leader and gateway resurrection, with all three PD endpoints configured.
    counter_failure(stack, (data.pd, data.api, data.nodes), db)
    image = backup(root/"backup", data.pd, routes)
    path, _, files = image
    w = Witness(root/"witness")
    start = w.initialize(key(p))
    saved = w.publish(start["latest"], routes, *image)
    mark = saved["latest"]
    with cluster(files["business"]) as (_, dest), cluster() as (_, other):
        new = stage(root/"new", dest, other, image)
        doc = w.plan(mark, routes, new, path, files)
        inputs = routes, new, path, files, doc["plan"], doc["approval"]
        before = [r.current() for r in routes+new], markers(routes+new)
        with control.partition("both"):
            fails(ServerError, lambda: w.execute("claim", mark, *inputs))
        ready(data, control, db, log)
        assert before == ([r.current() for r in routes+new], markers(routes+new))
        assert w.inspect() == saved
        decision = w.execute("claim", mark, *inputs)["latest"]
        ticket = cut(p.log.client, Link(log), lambda: w.execute("fence", decision, *inputs), sent=True)
        requests.add(ticket.id)
        assert p.log.result(ticket) == "committed"
        assert p.log.client.resolve(ticket.id, refresh=True).applied
        receipt = w.execute("fence", decision, *inputs)
        with data.partition("request"), control.partition("reply"):
            assert db("BR.GET", events[0]).startswith("-ERR storage")
            fails(ServerError, lambda: w.execute("activate", decision, *inputs, receipt))
        ready(data, control, db, log)
        assert set(w.execute("status", decision, *inputs)["destination"].values()) == {"frozen"}
        restored = w.execute("activate", decision, *inputs, receipt)["report"]
        assert restored["history"] == report["history"] and restored["members"] == report["members"]
        assert [score(x) for x in new[1:]] == [str(total).encode(), b"50", b"80"]
        assert requests <= journals([routes,new])
        print("P38 fenced", ticket.id.hex(), "COMMITTED", total, 50, 80)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp, deployment("data") as data, deployment("control") as control, ExitStack() as stack:
        scenario(Path(tmp), stack, data, control)
