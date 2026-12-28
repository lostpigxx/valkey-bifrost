"""One old publication, four continuous datasets and three physical recoveries."""
from contextlib import ExitStack, closing
from hashlib import sha256
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

from p16_model import Session
from p18_resolve import answer, lost, Unresolved
from p21_migration import copy
from p22_cross import cycle, reopen
from p32_lifetime import Model, COUNTER
from p33_partition import frontend, wait, stopped
from p35_rollback import routes, ProtectedQueue, score, key, Dynamic, cluster, Isolated, fails
from p36_shards import BLOB
from p38_topology import deployment, business, replicated
from p39_campaign import FIRST, audit
from p44_recovery import upgrade, image, replace, takeover
from bifrost_durable import backup_sqlite
from bifrost_replay import plan, create, Replay
from bifrost_requests import Inventory, location
from regions import split
from stack import tikv


def topology(data, control, m):
    # Split the live data region again. Observe actual routed leaders, then
    # stop only the child owning the right daughter. Never change the host.
    for group, label in ((data, "data"), (control, "control")):
        boundary = "0300000000000000F8"
        assert len(business(group.api)) == 2
        group.api("regions/split", {"split_keys": [boundary]})
        def ready():
            rows = business(group.api)
            return (len(rows) == 3 and replicated(rows, group.nodes)
                    and any(r["start_key"].upper() == boundary for r in rows))
        wait(ready, timeout=120)
        def leader():
            return next(r["leader"]["store_id"] for r in business(group.api)
                        if r["start_key"].upper() == boundary)
        victim = leader()
        with stopped([group.nodes[victim]]):
            wait(lambda: ready() and leader() != victim, timeout=120)
            successor = leader()
        group.healthy()
        with group.elect() as (prior, current):
            peer, name = ((m.node, FIRST) if label == "data" else
                          (m.routes[0].log.client.peer, m.routes[0].log.head))
            wait(lambda: isinstance(peer("BR.GET", name), bytes), timeout=90)
        print("P44 C", label, "regions 2 3", victim, successor, prior, current)
    log = m.routes[0].log
    rid, value = next(iter(m.receipts.items()))
    with data.partition("both"), control.partition("both"):
        assert m.node("BR.RESULT", COUNTER, rid).startswith("-ERR storage")
        assert log.client.peer("BR.GET", log.head).startswith("-ERR storage")
    wait(lambda: m.node("BR.RESULT", COUNTER, rid) == value, timeout=120)
    wait(lambda: isinstance(log.client.peer("BR.GET", log.head), bytes), timeout=120)
    print("P44 partition both", rid.hex(), value)


def evidence(root, m, number):
    inv = Inventory(root/"inventory")
    pin = inv.create(m.keys[0])
    peer = Session(root/"client", m.node)
    older = root/"stale"
    backup_sqlite(peer.path, older)
    name = b"{demo}kept"
    def admit(t):
        nonlocal pin
        pin = inv.before_send(pin, t, width=1)
    version = m.node("BR.GETV", name)[1]
    with answer(peer, lost):
        t = fails(Unresolved, lambda: peer.applyv((name, version, "SET", number),
                       before_send=admit, retention_ms=5000)).ticket
    fails(Isolated, lambda: inv.require_retained(pin))
    target = location(peer, t)
    pin = inv.preserve(pin, peer, target, t.id)
    inv.require_retained(pin)
    assert peer.resolve(t.id, refresh=True).applied
    def verify(db):
        peer.peer = db
        new = location(peer, t)
        assert new != target
        view = inv.diagnose(pin, peer, new, older)
        row, = view["requests"]
        assert not view["isolated"] and row["id"] == t.id.hex()
        assert (row["local"], row["remote"], row["outcome"]) == ("absent", "expired", "committed")
        assert db("BR.GET", name) == str(number).encode()
        print("P44 retained", number, t.id.hex(), "stale expired committed")
    wait(lambda: str(m.node("BR.RESULT", name, t.id)).startswith("-IDEXPIRED"))
    return verify


def reconstruct(root, m, number):
    # Member 1 already received the last event. The producer is still
    # waiting for other subscribers. Rebuild off-route before settling it.
    p, a = m.routes[:2]
    original = [c.current() for c in m.routes]
    with cluster() as (_, peer):
        _, _, dest = routes(root, [], tag=b"shadow", peers=[peer], queue_type=ProtectedQueue)
        draft = plan(p, dest, old=a, batch_size=2)
        replay = create(p, dest, draft["approval"], old=a, batch_size=2)
        while replay.status()["next"]:
            end = replay.batch()
        assert end["delivered"] == m.jobs and score(dest) == score(a)
        shadow = cycle(reopen(dest), 2, restore=True)
        assert Replay(p, shadow).status() == end and score(shadow) == score(a)
        assert [c.current() for c in m.routes] == original
        assert len(list(Dynamic(p).pending())) == 1
        print("P44 E", number, end["delivered"], score(a).decode(), end["plan"], "rehydrated")


def tickets(group, number, seen):
    digest, count = sha256(), 0
    for i, c in enumerate(group):
        clients = [c.log.client, *(s.queue.client for s in c.sites if hasattr(s, "queue"))]
        for j, client in enumerate(clients):
            assert not client.pending()
            with closing(client._db()) as db:
                rows = db.execute("SELECT id,command,result,error FROM writes ORDER BY rowid").fetchall()
            for index, (rid, command, result, error) in enumerate(rows):
                assert rid not in seen and command == b"BR.APPLYV" and result == 1 and not error
                seen.add(rid)
                local = client.resolve(rid)
                assert local.applied and local == client.resolve(rid, refresh=True)
                if j == 0:
                    assert c.log.result(local.ticket) == "committed"
                    assert c.log._header(local.ticket.label)[0] == index
                row = f"{number} {i} {j} {index} {rid.hex()} {result} {len(local.versions)}"
                digest.update((row+"\n").encode())
                count += 1
                print("P44 ticket", row)
            if j == 0:
                assert len(rows) == len(list(c.log.history()))
    print("P44 journal", number, count, digest.hexdigest())


def campaign(root, stack, data, control):
    source = data.pd
    db, group, w, opened, stale, original_id = upgrade(root, source, control.pd, stack)
    m = Model()
    m.node, m.routes = db, group
    m.keys = [key(c) for c in group]
    m.people = dict.fromkeys((1, 2, 3), "active")
    m.history[FIRST] = [1, dict.fromkeys(m.people, "unstarted"), False]
    m.jobs = 1
    audit(m, "initial")
    seen, cuts = set(), set()
    for i, seed in enumerate((44001, 44002, 44003), 1):
        folder = root/f"round{i}"
        folder.mkdir()
        m.rng = Random(seed)
        if i == 1:
            m.writes()
            m.deliver(FIRST)
            for k in range(6):
                assert m.node("BR.SET", f"{{demo}}pad{k}", BLOB) == "OK"
        else:
            m.block()
        pending = m.issue()
        m.deliver(pending, only=1)
        if i == 1:
            m.transition(3, "remove")
        audit(m, f"before{i}")
        verify = evidence(folder, m, i)
        old = m.routes
        original = image(folder, source, old, i)
        backup_sqlite(w.log.path, folder/"predecessor")
        ready = w.publish(opened, old, *original)["latest"]
        backup_sqlite(w.log.path, folder/"current")
        # Deliberately roll W back in place, preserving device and inode.
        # Even with a matching stale receipt, the independent R must stop it.
        copy(folder/"predecessor", w.log.path)
        for tip in (opened, ready):
            fails(Isolated, lambda: w.inspect(tip))
        copy(folder/"current", w.log.path)
        assert w.inspect(ready)["state"]["phase"] == "ready"
        print("P44 rollback", i, opened, ready, "isolated")
        fails(Isolated, lambda: w.inspect(stale))
        fails(Isolated, lambda: w.verify(stale, original[0], original[2]))
        pd = stack.enter_context(tikv())
        split(pd)
        dest = frontend(stack, pd)
        mirror = replace(folder, pd, dest, original, w, ready, i)
        if i == 1:
            topology(data, control, m)
        _, authority = stack.enter_context(cluster())
        m.routes, opened, ids = takeover(folder, old, dest, authority, mirror, w,
                                         ready, i, control if i == 1 else None)
        cuts.update(ids)
        stale = ready
        m.node, source = dest, pd
        tickets(old, i-1, seen)
        verify(dest)
        audit(m, f"after{i}")
        reconstruct(folder, m, i)
        m.deliver(pending)
        if i == 1:
            m.transition(3, "exit")
        assert not list(Dynamic(m.routes[0]).pending())
        audit(m, f"live{i}")
        print("P44 F", seed, m.keys[0], m.jobs, m.total, len(m.receipts))
    tickets(m.routes, 3, seen)
    assert len(cuts) == 6 and {original_id, *cuts, *m.attempts} <= seen
    for rid, amount in m.receipts.items():
        assert dest("BR.RESULT", COUNTER, rid, "WITHSTATUS") == [b"COMMITTED", amount]
        print("P44 counter", rid.hex(), amount)
    print("P44 final", m.keys[0], len(seen), len(m.attempts), m.total, w.inspect(opened)["state"]["seq"])


if __name__ == "__main__":
    with TemporaryDirectory() as tmp, deployment("data") as data, deployment("control") as control, ExitStack() as stack:
        campaign(Path(tmp), stack, data, control)
