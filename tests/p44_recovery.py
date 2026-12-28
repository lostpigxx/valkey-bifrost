"""Cross-version state, sharded recovery and a single R41 decision across each move."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from hashlib import sha256
import json
import os
from pathlib import Path
from shutil import copytree
import subprocess
import sys
from threading import Barrier, Lock
import time
from unittest.mock import patch

import module
from gate import blocked
from module import ROOT
from p25_cli import cli
from p33_partition import cut, frontend, Link, ServerError, wait
from p35_rollback import (attach, key, routes, MEMBERS, ProtectedQueue, stage,
                          Dynamic, fails, Isolated)
from p36_group import backup
from p36_shards import run, stopped, validate
from p39_campaign import FIRST, snapshot
from p40_baseline import BASE, build, OLD
from bifrost_checkpoint import dr
from bifrost_dr import paths
from bifrost_registry import Registered, initialize_registry
from receipts import token


def upgrade(root, data, control, stack):
    legacy = root/"legacy"
    build(legacy)
    with patch.object(module, "MODULE", OLD), ExitStack() as prior:
        db, log = frontend(prior, data), frontend(prior, control)
        subprocess.run([sys.executable, ROOT/"tests/p44_legacy.py", legacy, data,
                        str(db.conn.getpeername()[1]), str(log.conn.getpeername()[1])],
                       check=True, env=dict(os.environ, BIFROST_MODULE=str(OLD)))
    spec, path, files = paths(root/"early.json")
    db, log = frontend(stack, data), frontend(stack, control)
    folder = root/"live"
    local = routes(folder, [], consumers=MEMBERS, provision=False,
                   peers=[db], queue_type=ProtectedQueue)
    group = [attach(folder, log, c, spec["authority"]) for c in local]
    ids = [key(c) for c in group]
    assert ids == list(files["controls"]) and [c.current()[1] for c in group] == spec["tips"]
    assert db("BR.GET", FIRST) == b"pending"
    run("verify", data, files["business"])
    client = group[0].sites[0].queue.client
    with closing(client._db()) as sql:
        rid, = sql.execute("SELECT id FROM writes ORDER BY rowid DESC LIMIT 1").fetchone()
    assert client.resolve(rid) == client.resolve(rid, refresh=True)
    witness, registry = root/"witness", root/"registry"
    w = Registered(witness, registry, initialize_registry(registry), ids[0],
                   operator="original", expires=int(time.time())+14400)
    opened = w.enroll(json.loads((root/"w35.json").read_bytes())["latest"])["latest"]
    old = legacy/"clients/python/bifrost_checkpoint.py"
    assert cli(old, witness, "inspect", "--latest", opened, ok=False)["error"] == "Isolated"
    ready = w.publish(opened, group, path, spec["pin"], files)["latest"]
    assert w.verify(ready, path, files)["format"] == "B25"
    current = w.withdraw(ready)["latest"]
    for c in group:
        assert c.rotate(c.preview()["plan"]) == 2
    print("P44 A", BASE, ids[0], rid.hex(), spec["pin"], "W35 W41 downgrade rejected")
    return db, group, w, current, ready, rid


def image(root, source, old, round_no):
    # Use exactly the production B36 sealing path, interrupting only export.
    def interrupted(action, *args):
        if action != "export-shards":
            return run(action, *args)
        pd, path = args
        folder = Path(str(path)+".parts")
        with stopped("export_part", action, pd, path):
            assert not path.exists()
            anchor = (folder/"source").read_bytes()
            first = (folder/"0000.bf10").stat().st_ino
        report = run("resume-export", pd, path)
        assert (folder/"0000.bf10").stat().st_ino == first
        assert path.read_bytes()[8:24] == anchor[:16]
        print("P44 export", round_no, anchor[:16].hex(), validate(path))
        return report
    with patch("p36_group.run", interrupted):
        return backup(root/"primary", source, old)


def replace(root, pd, db, original, w, ready, round_no):
    path, pin, files = original
    primary = root/"primary"
    replica = copytree(primary, root/"replica")
    def relocate(p):
        return replica/p.relative_to(primary)
    clean = {k: ({name: relocate(p) for name, p in item.items()}
                 if isinstance(item, dict) else relocate(item)) for k, item in files.items()}
    parts = sorted((primary/"data.v10.parts").glob("*.bf10"))
    assert len(parts) >= 2
    victim = parts[round_no % len(parts)]
    victim.write_bytes(victim.read_bytes()[:-1])
    fails(Isolated, lambda: w.verify(ready, path, files))
    run("import", pd, files["business"], reject="invalid")
    assert w.verify(ready, relocate(path), clean)["format"] == "B36"
    archive = clean["business"]
    first = (replica/"data.v10.parts/0000.bf10").read_bytes()
    # The byte budget can stop the first import batch before row 128.
    rows = min(128, int.from_bytes(first[28:32], "big"))
    assert rows > 0
    rid = token(3600000)
    stale = b"{demo}pre-restore"
    with blocked(pd, "locking", ("BR.INCRBY", stale, 9, "ID", rid), timeout=120000) as (gate, _, sock):
        with stopped("import_part", "import", pd, archive):
            status = run("recovery-status", pd)
            assert status.endswith(f"state=isolated rows={rows} manifest="+sha256(archive.read_bytes()).hexdigest())
            assert db("BR.GET", FIRST).startswith("-ERR invalid")
        with stopped("import_validated", "resume-import", pd, archive):
            assert db("BR.GET", FIRST).startswith("-ERR invalid")
        run("resume-import", pd, archive)
        gate.resume()
        assert sock.read().startswith("-ERR invalid")
    assert db("BR.GET", stale) is None
    assert db("BR.RESULT", stale, rid, "WITHSTATUS") == [b"MISSING", None]
    assert run("verify", pd, archive) == f"verified target records={validate(archive)}"
    print("P44 B", round_no, pin, len(parts), rid.hex(), "isolated resumed stale rejected")
    return relocate(path), pin, clean


def race(w, ready, old, new, path, files):
    # Two distinct approved documents with different deadlines. Serialize
    # the shared test connection, then race independent SQLite transactions.
    def operator(i):
        return Registered(w.log.path, w.registry.path, w.anchor, w.producer,
                          operator=f"review-{i}", expires=w.expires+i)
    args = old, new, path, files
    proposals = [operator(i).plan(ready, *args) for i in range(2)]
    options = [(*args, p["plan"], p["approval"]) for p in proposals]
    assert options[0][-1] != options[1][-1]
    sync, lock, status = Barrier(2), Lock(), dr.status
    def validate(*a, **kw):
        with lock:
            result = status(*a, **kw)
        sync.wait(timeout=240)
        return result
    def approve(i):
        try:
            return operator(i).execute("claim", ready, *options[i])["latest"]
        except Isolated:
            return None
    with patch.object(dr, "status", validate), ThreadPoolExecutor(2) as pool:
        results = list(pool.map(approve, range(2)))
    assert results.count(None) == 1
    loser = results.index(None)
    claimed = results[1-loser]
    fails(Isolated, lambda: w.execute("fence", claimed, *options[loser]))
    assert w.inspect(claimed)["state"]["approval"] == options[1-loser][-1]
    return claimed, options[1-loser]


def takeover(root, old, db, log, mirror, w, ready, round_no, control):
    path, pin, files = mirror
    new = stage(root/"destination", db, log, mirror)
    before = snapshot(old+new)
    claim, args = race(w, ready, old, new, path, files)
    assert snapshot(old+new) == before
    uncertain = set()
    def lose(route, verb, *extra):
        client = route.log.client
        t = cut(client, Link(client.peer), lambda: w.execute(verb, claim, *args, *extra), sent=True)
        assert route.log.result(t) == "committed" and client.resolve(t.id, refresh=True).applied
        uncertain.add(t.id)
        print("P44 cut", round_no, verb, t.id.hex(), route.log._header(t.label)[0])
        return w.execute("status", claim, *args)
    partial = lose(old[0], "fence")
    assert list(partial["original"].values()).count("retired28") == 1
    if control:
        before = snapshot(old+new)
        with control.partition("both"):
            fails(ServerError, lambda: w.execute("fence", claim, *args))
        peer = old[0].log.client.peer
        wait(lambda: isinstance(peer("BR.GET", old[0].log.head), bytes), timeout=120)
        assert snapshot(old+new) == before
        print("P44 original unreachable kept isolated")
    proof = w.execute("fence", claim, *args)
    fails(Isolated, lambda: w.execute("activate", claim, *args, dict(proof, retired={})))
    first = min(new[1:], key=key)
    partial = lose(first, "activate", proof)
    assert partial["destination"][key(first)] == "changing"
    assert list(partial["destination"].values()).count("frozen") == 3
    final = w.execute("activate", claim, *args, proof)
    assert final["state"]["phase"] == "open" and final["state"]["bundle"] == pin
    assert w.receipt(claim)["latest"] == final["latest"]
    fails(Isolated, lambda: Dynamic(old[0]))
    for src, dst in zip(old, new, strict=True):
        history = json.loads(files["controls"][key(src)].read_bytes())["history"]
        assert list(src.log.history())[:-1] == history and src.current()[0]["mode"] == "retired28"
        assert list(dst.log.history())[:-5] == history and dst.current()[0]["generation"] == 2+round_no
    print("P44 D", round_no, args[-1], final["latest"], final["state"]["seq"], "one winner 4 sealed 4 active")
    return new, final["latest"], uncertain
