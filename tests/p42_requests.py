"""Journal rollback, owner change, import, sweep and repeated classification of the same IDs."""
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
from unittest.mock import patch

from module import valkey
from p42_model import Raw, Session, Request, K, fails, Unresolved
from p14_client import ServerError
from p18_resolve import answer
from p25_operations import Dynamic, ProtectedQueue
from p21_stream import routes, lost, inspect, resolve
from p21_independent import publish, CREDIT, MAIL, score, Pending
from p36_shards import run
from bifrost_durable import backup_sqlite
from bifrost_requests import Inventory, Withheld, Isolated, location
from stack import tikv, wait

SEEDS = (42001, 42002, 42003)


def exercise(root):
    inv = Inventory(root/"independent")
    start = pin = inv.create("billing")
    truth, total = {}, 0
    journal, old, backup = root/"live", root/"old", root/"image"
    with tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Raw(port) as c:
        sdk = Session(journal, c)
        backup_sqlite(journal, old)
        assert c("BR.SET", K, 0) == "OK"
        for seed in SEEDS:
            rng = Random(seed)
            order = ["unknown", "disconnect", "conflict", "missing", "denied"]
            rng.shuffle(order)
            for kind in order:
                value = total+rng.randint(1, 99)
                version = c("BR.GETV", K)[1]
                if kind == "conflict":
                    assert c("BR.SET", K, total) == "OK"
                def prepare(ticket):
                    nonlocal pin
                    pin = inv.before_send(pin, ticket, width=1, withhold=kind=="denied")
                def break_link(send, frame):
                    assert frame[0] == b"BR.APPLYV" and kind != "denied"
                    if kind == "missing":
                        raise ConnectionResetError("no delivery evidence")
                    result = send(frame)
                    assert result[0] == int(kind != "conflict")
                    if kind == "unknown":
                        raise ServerError("UNKNOWN lost commit reply")
                    raise OSError("reply lost")
                with answer(sdk, break_link):
                    error = fails((Unresolved,Withheld), lambda: sdk.applyv(
                        (K, version, "SET", value), before_send=prepare, label=kind))
                if kind == "denied":
                    ticket, pin = error.args
                else:
                    ticket = error.ticket
                assert ticket.id not in truth
                target = location(sdk, ticket)
                model = Request(kind, total, value, dict(missing=None, denied=None,
                                conflict=False).get(kind, True), kind not in ("missing","denied"),
                                False, kind=="denied")
                truth[ticket.id] = model
                total = model.effect()
                assert c("BR.GET", K) == str(total).encode()
                assert inv.diagnose(pin, sdk, target, journal)["requests"][-1]["outcome"] == model.outcome()
                print("P42 request", seed, ticket.id.hex(), kind, value, total, model.outcome())
        fails(Isolated, lambda: inv.diagnose(start, sdk, target))
        fails(Isolated, lambda: inv.require_retained(pin))
        fails(Isolated, lambda: inv.before_send(pin, ticket, width=1))
        assert all(r["contradiction"] for r in inv.diagnose(pin, sdk, "00"*16)["requests"])
        assert run(pd,903,1,1,2).startswith("slot=903 owner=2 epoch=2")
        with valkey(f"pd_endpoints={pd}", "owner=2", "epoch=2") as p, Raw(p) as peer:
            other = Session(root/"second", peer)
            check(inv, pin, other, target, truth, old)
            assert peer("BR.GET", K) == str(total).encode()
        run("export-shards", pd, backup)
    with tikv() as pd:
        run("import", pd, backup)
        with valkey(f"pd_endpoints={pd}", "owner=2", "epoch=2") as p, Raw(p) as peer:
            new = Session(root/"new", peer)
            replaced = location(new, ticket)
            assert target != replaced
            check(inv, pin, new, replaced, truth, root/"lost")
            for rid, model in truth.items():
                if model.receipt:
                    pin = inv.preserve(pin, new, replaced, rid)
                    model.proven = True
                    assert inv.preserve(pin, new, replaced, rid) == pin
                else:
                    fails(Isolated, lambda: inv.preserve(pin, new, replaced, rid))
            with patch.object(new, "_request", side_effect=ConnectionResetError()):
                check(inv, pin, new, replaced, truth, old)
            assert peer("BR.GET", K) == str(total).encode()
            fails(Isolated, lambda: inv.require_retained(pin))
            print("P42 migration", len(truth), total, "9 retained 3 withheld 3 quarantined")


def check(inv, pin, peer, target, truth, journal):
    for _ in range(2):
        view = Inventory(inv.log.path).diagnose(pin, peer, target, journal)
        assert view["isolated"] and [row["outcome"] for row in view["requests"]] == [
            m.outcome() for m in truth.values()]
        assert all(r["local"] == "absent" for r in view["requests"])
        assert view["quarantine"] == [rid.hex() for rid, m in truth.items() if m.outcome()=="unknown"]
        assert inv.log.snapshot()[1] == pin


def expiry(root):
    with tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Raw(port) as peer:
        inv = Inventory(root/"expiring")
        pin = inv.create("expire")
        sdk = Session(root/"journal", peer)
        def prepare(ticket):
            nonlocal pin
            pin = inv.before_send(pin, ticket)
        for i in range(2):
            result = sdk.write("BR.CAS", K, peer("BR.GETV", K)[1], i,
                               retention_ms=2000, before_send=prepare)
            assert result.applied
            target = location(sdk, result.ticket)
            if i == 0:
                fails(Isolated, lambda: inv.require_retained(pin))
                pin = inv.preserve(pin, sdk, target, result.ticket.id)
                inv.require_retained(pin)
        wait(lambda: str(peer("BR.RESULT", K, result.ticket.id)).startswith("-IDEXPIRED"))
        assert "receipts_deleted=2" in run(pd, 903, "sweep", 1, 1)
        view = inv.diagnose(pin, sdk, target, sdk.path)
        assert [r["outcome"] for r in view["requests"]] == ["committed", "unknown"]
        assert all(r["remote"] == "expired" for r in view["requests"])
        assert view["quarantine"] == [result.ticket.id.hex()]
        fails(Isolated, lambda: inv.require_retained(pin))
        print("P42 expiry", *(r["id"] for r in view["requests"]), "swept 2 committed unknown")


def drain(root):
    with tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Raw(port) as peer:
        p,a,b = routes(root, [], peers=[peer], queue_type=ProtectedQueue)
        stream = Dynamic.enroll(p, [a,b])
        eid = publish(stream, b"pending")
        sub = stream.subscribe(a)
        handle = sub.claim(eid, 3000)
        removed = stream.remove(a)
        with answer(a.sites[1].queue.client, lost):
            ticket = fails(Unresolved, lambda: sub.process(handle, **CREDIT)).ticket
        assert score(a) == b"10" and inspect(a).outcome == "committed"
        resolve(a, inspect(a))
        assert a.sites[1].queue.client.resolve(ticket.id, refresh=True).applied
        fails(Pending, lambda: removed.exit(a))
        from bifrost_guard import Relay
        flow = Relay(a)
        wait(lambda: flow.box.state(handle.grant.event_id).owner is None)
        assert sub.deliver(eid, 60000, **CREDIT)
        assert removed.exit(a) and not sub.deliver(eid, 60000, **CREDIT)
        assert removed.subscribe(b).deliver(eid, 60000, **MAIL)
        assert removed.confirm(eid, [a,b], 60000)
        assert score(a) == b"10"
        print("P42 drain", ticket.id.hex(), "lease expired exited once 10")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        exercise(Path(tmp))
        expiry(Path(tmp))
        drain(Path(tmp))
