"""Dropping a non-tip row hides a committed event from a tip-only reader."""
from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

from module import valkey
from p18_control import control, fails, Isolated
from p18_guard import Relay, publish, score, OPTIONS
from bifrost_evidence import Evidence


def check(root, ports):
    c = control(root, ports)
    c.provision()
    w = Relay(c)
    eid = publish(w.queue)
    assert w.deliver(eid, 60000, **OPTIONS)
    assert Evidence(c).require_consistent() == {eid: "delivered"}
    previous = c.current()
    receipt = next(n for n, row in enumerate(c.log.history())
                   if row["event"][:3] == ["settled", 1, True])
    with closing(sqlite3.connect(c.log.path)) as db, db:
        assert db.execute("DELETE FROM history WHERE n=?", (receipt,)).rowcount == 1
    assert c.current() == previous and score(c) == b"10"
    fails(Isolated, lambda: Evidence(c))
    fails(Isolated, lambda: control(root, ports))
    print("P18 negative control: tip survives unsafe receipt purge, full history rejected")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p22-gap-") as tmp, valkey("backend=memory") as p:
        check(Path(tmp), [p])
