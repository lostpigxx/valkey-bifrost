"""Two independent PD/TiKV clusters, four real snapshots each and a SQLite cutover."""
from contextlib import closing
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory
import sqlite3

from module import valkey
from p17_restore import stores, ctl
from p18_control import Control, ROUTE, SQLiteInbox, control, fails, Isolated
from p18_guard import Relay, publish, OPTIONS, score, LostLease
from bifrost_evidence import Evidence
from bifrost_recovery import inspect


class Paused(Relay):
    def _confirm(self, delivery, attempt):
        raise InterruptedError()


def matrix(root):
    files = [(root/f"s{i}", root/f"t{i}") for i in range(4)]
    with stores(root) as (s, t, src, dst):
        def snapshot(i):
            ctl("export", s, files[i][0])
            ctl("export", t, files[i][1])

        c = Control(root/"authority", src, dst, **ROUTE)
        c.provision()
        w = Relay(c)
        snapshot(0)
        a = publish(w.queue, b"\xff\x00A")
        assert w.deliver(a, 60000, **OPTIONS)
        snapshot(1)
        b = publish(w.queue, b"B")
        h = w.box.claim(b, 600000)
        fails(InterruptedError, lambda: Paused(c).process(h, **OPTIONS))
        assert w.audit(b) == "confirmable"
        snapshot(2)
        w.resume(h)
        z = publish(w.queue, b"Z")
        assert w.deliver(z, 60000, **OPTIONS) and score(c) == b"30"
        c.freeze()
        snapshot(3)
        Evidence(c).export(root/"checkpoint")
    for x, y in product(range(4), repeat=2):
        left, right = files[x][0], files[y][1]
        with stores(root, left, right) as (s, t, src, dst):
            c = Control(root/"authority", src, dst, **ROUTE)
            proof = Evidence(c)
            proof.verify(root/"checkpoint")
            before = c.current()
            report = proof.audit()
            assert len(report) == 3 and inspect(c).outcome == "isolated"
            if x == y == 0:
                assert set(report.values()) == {"lost_both"}
            assert score(c) == [None, b"10", b"20", b"30"][y]
            fails(Isolated, lambda: Relay(c))
            assert c.current() == before
            if (x, y) != (3, 3):
                fails(Isolated, c.preview)
                assert c.current() == before
            ctl("verify", s, left)
            ctl("verify", t, right)
            if x == y == 3:
                p = c.preview()
                assert c.rotate(p["plan"]) == 2
                w = Relay(c)
                fails(LostLease, lambda: w.resume(h))
                assert Evidence(c).require_consistent() == {a: "delivered", b: "delivered", z: "delivered"}
                assert w.deliver(publish(w.queue, b"after"), 60000, **OPTIONS)
                assert score(c) == b"40"
            print("Independent restore", x, y, list(report.values()), "passed")
    print("16 dual-cluster combinations passed")


def external(root):
    with valkey("backend=memory") as port:
        c = control(root, [port], True)
        c.provision()
        w = Relay(c)
        a = publish(w.queue, b"A")
        assert w.deliver(a, 60000, **OPTIONS)
        c.freeze()
        with closing(c.sites[1].inbox._connect()) as db, closing(sqlite3.connect(root/"copy")) as backup:
            db.backup(backup)
        source = c.sites[0].queue
        wrong = Control(c.log.path, source, SQLiteInbox(root/"wrong", b"points"), **ROUTE)
        fails(Isolated, wrong.preview)
        replacement = Control(c.log.path, source, SQLiteInbox(root/"copy", b"points"), **ROUTE)
        assert replacement.rotate(replacement.preview()["plan"]) == 2
        fails(Isolated, lambda: Relay(c))
        assert Relay(replacement).audit(a) == "delivered" and score(replacement) == b"10"
        w = Relay(replacement)
        # A replacement's CAS cannot block an in-flight command at the old site.
        eid = publish(w.queue, b"B")
        target = replacement.sites[1].inbox
        target._inside = lambda *args: (_ for _ in ()).throw(InterruptedError())
        fails(InterruptedError, lambda: w.deliver(eid, 60000, **OPTIONS))
        replacement.freeze()
        with closing(target._connect()) as db, closing(sqlite3.connect(root/"second")) as backup:
            db.backup(backup)
        second = Control(c.log.path, source, SQLiteInbox(root/"second", b"points"), **ROUTE)
        fails(Isolated, second.preview)
        assert replacement.rotate(replacement.preview()["plan"]) == 3
        assert Relay(replacement).audit(eid) == "pending" and score(replacement) == b"10"
        print("SQLite same name rejected, explicit backup switch and old instance isolation passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p18-restore-") as tmp:
        external(Path(tmp))
        matrix(Path(tmp))
