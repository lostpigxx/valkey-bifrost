"""A single dataset from the P34 binary through rollover, media loss and cutover."""
from contextlib import ExitStack
import json
from pathlib import Path
from random import Random
from shutil import copytree
from tempfile import TemporaryDirectory

from p32_lifetime import Model, COUNTER, EXPIRING
from p33_partition import frontend, cut, Link, wait, ServerError
from p35_rollback import (stage, key, cluster, Dynamic, markers, Isolated, fails)
from p36_group import backup
from p36_shards import run, stopped, BLOB
from p38_topology import deployment
from p38_partition import journals
from p39_upgrade import upgrade, downgrade
from bifrost_checkpoint import Witness
from bifrost_durable import backup_sqlite
from regions import split
from stack import tikv

FIRST = b"{bfq20:7330}:event:75706772616465:0"


def audit(m, name):
    m.verify(True)
    print("P39 model", name, json.dumps(dict(ids=m.keys, jobs=m.jobs, version=m.version,
          members=m.people, balance=m.balance, total=m.total, receipts=len(m.receipts),
          history=[[k.hex(), *v] for k, v in m.history.items()]), sort_keys=True))


def snapshot(group):
    return [c.current() for c in group], markers(group)


def rollback(root, model, w, mark, early, prior):
    path, pin, files = early
    obsolete = Witness(root/"obsolete")
    assert obsolete.verify(prior, path, files)["format"] == "B25"
    fails(Isolated, lambda: obsolete.verify(mark, path, files))
    fails(Isolated, lambda: w.verify(prior, path, files))
    with cluster(files["business"]) as (_, db), cluster() as (_, authority):
        stale = stage(root/"rollback", db, authority, early)
        assert [key(c) for c in stale] == model.keys
        assert db("BR.GET", FIRST) == b"pending" and db("BR.GET", COUNTER) is None
        assert model.node("BR.GET", FIRST) == b"delivered"
        assert model.node("BR.GET", COUNTER) == str(model.total).encode()
        complete = model.routes+stale
        before = snapshot(complete)
        fails(Isolated, lambda: w.plan(mark, model.routes, stale, path, files))
        assert snapshot(complete) == before and w.inspect(mark)["state"]["phase"] == "ready"
        print("P39 rollback", pin, "pending delivered isolated")


def replace(root, pd, w, mark, image, stack):
    path, pin, files = image
    primary, replica = root/"latest", root/"copy"
    copytree(primary, replica)
    def relocate(p):
        return replica/p.relative_to(primary)
    clean = {k: ({name: relocate(p) for name, p in item.items()}
                 if isinstance(item, dict) else relocate(item)) for k, item in files.items()}
    parts = sorted((primary/"data.v10.parts").glob("*.bf10"))
    assert sum(p.stat().st_size for p in parts) > 64 << 20
    parts[0].write_bytes(parts[0].read_bytes()[:-1])
    fails(Isolated, lambda: w.verify(mark, path, files))
    run("import", pd, files["business"], reject="invalid")
    assert w.verify(mark, relocate(path), clean)["format"] == "B36"
    db = frontend(stack, pd)
    assert db("BR.GET", FIRST) is None
    with stopped("import_part", "import", pd, clean["business"]):
        assert db("BR.GET", FIRST).startswith("-ERR")
    run("resume-import", pd, clean["business"])
    run("verify", pd, clean["business"])
    for i in range(66):
        assert db("BR.GET", f"{{demo}}pad{i}") == BLOB
    assert db("BR.PTTL", EXPIRING) == -2
    print("P39 replacement", pin, len(parts), "truncated blocked resumed 66")
    return db, (relocate(path), pin, clean)


def takeover(root, data, model, log, db, authority, image, w, mark):
    old = model.routes
    new = stage(root/"destination", db, authority, image)
    path, pin, files = image
    proposal = w.plan(mark, old, new, path, files)
    args = old, new, path, files, proposal["plan"], proposal["approval"]
    before = snapshot(old+new)
    with data.partition("reply"):
        fails(ServerError, lambda: w.execute("claim", mark, *args))
    wait(lambda: model.node("BR.GET", FIRST) == b"delivered", timeout=120)
    assert snapshot(old+new) == before and w.inspect(mark)["state"]["phase"] == "ready"
    claim = w.execute("claim", mark, *args)["latest"]
    def lose(control, peer, op, *extra):
        req = cut(control.log.client, Link(peer),
                  lambda: w.execute(op, claim, *args, *extra), sent=True)
        assert control.log.result(req) == "committed"
        assert control.log.client.resolve(req.id, refresh=True).applied
        state = w.execute("status", claim, *args)
        assert state["phase"] == "claimed"
        print("P39 decision", op, req.id.hex(), "COMMITTED")
        return state, req.id
    partial, left = lose(old[0], log, "fence")
    assert list(partial["original"].values()).count("retired28") == 1
    receipt = w.execute("fence", claim, *args)
    first = min(new[1:], key=key)
    partial, right = lose(first, authority, "activate", receipt)
    assert partial["destination"][key(first)] == "changing"
    assert list(partial["destination"].values()).count("frozen") == 3
    done = w.execute("activate", claim, *args, receipt)
    assert w.inspect(done["latest"])["state"]["phase"] == "open"
    assert done["state"]["seq"] == 5 and done["state"]["bundle"] == pin
    fails(Isolated, lambda: Dynamic(old[0]))
    model.routes, model.node = new, db
    audit(model, "restored")
    return old, {left, right}


def campaign(root, stack, data, control):
    db, log, group, early = upgrade(root, data.pd, control, stack)
    run("verify", data.pd, early[2]["business"])
    w = Witness(root/"independent")
    start = w.initialize(key(group[0]))
    ready = w.publish(start["latest"], group, *early)["latest"]
    backup_sqlite(w.log.path, root/"obsolete")
    opened = w.withdraw(ready)["latest"]
    for c in group:
        assert c.rotate(c.preview()["plan"]) == 2
    m = Model()
    m.rng = Random(39001)
    m.node, m.routes = db, group
    m.keys = [key(c) for c in group]
    m.people = dict.fromkeys((1, 2, 3), "active")
    m.history[FIRST] = [1, dict.fromkeys(m.people, "unstarted"), False]
    m.jobs = 1
    audit(m, "upgraded")
    m.writes()
    m.deliver(FIRST)
    pending = m.issue()
    m.deliver(pending, only=1)
    m.transition(3, "remove")
    for i in range(66):
        assert db("BR.SET", f"{{demo}}pad{i}", BLOB) == "OK"
    run("export", data.pd, root/"overflow", reject="exceeds")
    audit(m, "source")
    image = backup(root/"latest", data.pd, group)
    downgrade(root, image)
    mark = w.publish(opened, group, *image)["latest"]
    rollback(root, m, w, mark, early, ready)
    pd = stack.enter_context(tikv())
    split(pd)
    dest, mirror = replace(root, pd, w, mark, image, stack)
    with cluster() as (_, authority):
        old, uncertain = takeover(root, data, m, log, dest, authority, mirror, w, mark)
        m.deliver(pending)
        m.transition(3, "exit")
        m.rng = Random(39002)
        m.block()
        audit(m, "live")
        seen = journals([old, m.routes])
        assert uncertain | set(m.attempts) <= seen
        for rid, total in m.receipts.items():
            assert dest("BR.RESULT", COUNTER, rid, "WITHSTATUS") == [b"COMMITTED", total]
            print("P39 counter", rid.hex(), total)
        print("P39 final", m.keys[0], "39001 39002", len(seen), len(m.attempts), m.total)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp, deployment("life") as data, tikv() as control, ExitStack() as stack:
        split(control)
        campaign(Path(tmp), stack, data, control)
