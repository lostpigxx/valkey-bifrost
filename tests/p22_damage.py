"""Fail closed for an unreadable prefix, damaged tip, or missing business evidence."""
from contextlib import closing
import sqlite3

from module import Client as Raw
from p22_archive import fixture, provision, plan, apply, connect, publish, Relay, fails, Isolated, OPTIONS, score
from bifrost_evidence import Evidence


def check(root, ports):
    cfg, cold, _, c = provision(root, ports, "damage")
    w = Relay(c)
    a = publish(w.queue)
    assert w.deliver(a, 60000, **OPTIONS)
    c.freeze()
    first = plan(c, keep=2)
    # Even unchanged tip and event IDs cannot stand in for lost evidence.
    site = c.sites[1]
    key = w.inbox.marker(w.key(a))
    with Raw(ports[-1]) as raw:
        original = raw("BR.GET", key)
        assert original is not None and raw("BR.DEL", key) == 1
        fails(Isolated, lambda: apply(c, first["approval"], keep=2))
        assert not list(cold.iterdir()) and raw("BR.GET", key) is None
        assert raw("BR.SET", key, original) == "OK"
    assert Evidence(c).require_consistent() == {a: "delivered"}
    apply(c, first["approval"], keep=2)
    file = next(cold.glob("*.bf22"))
    content = file.read_bytes()
    assert c.rotate(c.preview()["plan"]) == 2
    worker = Relay(c)
    assert score(c) == b"10"
    tip = c.current()
    grant = c.sites[0].read()
    for bad in [None, content+b"x", content[:len(content)//2], content.replace(b"settled", b"settlEd")]:
        if bad is None:
            file.unlink()
        else:
            assert bad != content
            file.write_bytes(bad)
        for action in (c.current, c.log.verify, lambda: c.log.record(0), lambda: connect(cfg, cold),
                       lambda: worker.queue.enqueue(b"hidden", b"bad"), c.freeze,
                       lambda: apply(c, first["approval"], keep=2)):
            fails(Isolated, action)
        file.write_bytes(content)
        assert c.current() == tip and c.sites[0].read() == grant
        assert worker.queue.state(b"hidden").payload is None and score(c) == b"10"
    c.freeze()
    restore = plan(c)
    data = c.log.path.read_bytes()
    # Inject logical damage without changing SQLite structure.
    for sql in (
            "DELETE FROM segments22",
            "UPDATE segments22 SET start=start+1",
            "UPDATE segments22 SET stop=stop-1",
            "UPDATE segments22 SET seal=zeroblob(32)",
            "UPDATE layout22 SET nonce=zeroblob(2)",
            "UPDATE tip SET n=n+1",
            "UPDATE tip SET hash=zeroblob(32)",
            "DELETE FROM online22 WHERE n=(SELECT min(n) FROM online22)",
            "UPDATE online22 SET data=x'7B7D' WHERE n=(SELECT max(n) FROM online22)"):
        with closing(sqlite3.connect(c.log.path)) as db, db:
            assert db.execute(sql).rowcount >= 1
        try:
            fails(Isolated, c.log.verify)
            fails(Isolated, lambda: apply(c, restore["approval"]))
        finally:
            c.log.path.write_bytes(data)
        assert plan(c) == restore
    apply(c, restore["approval"])
    assert site.read().stamp.generation == 2 and score(c) == b"10"
    print("P22 missing receipt, four segment faults and nine catalog/history faults rejected")


if __name__ == "__main__":
    fixture(check)
