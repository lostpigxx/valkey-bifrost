"""An independent SQLite consumer. A killed transaction rolls back both records."""
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from tempfile import TemporaryDirectory

from gate import crash
from p17_idempotency import race
from p17_inbox import INTENT, KEY, ATTEMPT, exclusion, replace
from p17_relay import (fixture, pair, publish, Worker, OPTIONS, fails, Check, ConditionFailed,
                       OperationConflict)
from stack import wait
from bifrost_sqlite import SQLiteInbox

NS = b"store\xff"


def child(folder, where):
    def pause(name):
        if name == where:
            (folder/name).touch()
            time.sleep(90)

    class Paused(SQLiteInbox):
        def _apply(self, db, intent):
            super()._apply(db, intent)
            pause("during")

    Paused(folder/"db", NS).consume(INTENT, ATTEMPT)
    pause("after")


def local(folder):
    db = folder/"db"
    boxes = [SQLiteInbox(db, NS) for _ in range(12)]
    box = boxes[0]
    for where in ("during", "after"):
        with subprocess.Popen([sys.executable, __file__, folder, where]) as proc:
            try:
                wait((folder/where).exists, proc)
                committed = where == "after"
                assert box.lookup(KEY) == (INTENT if committed else None)
                assert box.value(b"score") == (b"10" if committed else None)
            finally:
                crash(proc)
        fresh = SQLiteInbox(db, NS)
        assert fresh.lookup(KEY) == (INTENT if committed else None)
        assert fresh.value(b"score") == (b"10" if committed else None)
    assert race(boxes, [INTENT]*12) == [INTENT]*12
    fails(OperationConflict, lambda: box.consume(replace(INTENT, result=b"other"), ATTEMPT))
    assert box.value(b"score") == b"10" and box.value(b"last") == b"ok"
    exclusion(boxes, lambda: box.value(b"visits"))
    alt = SQLiteInbox(db, b"other")
    bad = replace(INTENT, changes=INTENT.changes+(Check(b"x", b"y"),))
    fails(ConditionFailed, lambda: alt.consume(bad, ATTEMPT))
    assert alt.lookup(KEY) is None and alt.value(b"score") is None
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TRIGGER refuse BEFORE INSERT ON relay_inbox "
                     "BEGIN SELECT RAISE(ABORT,'reject'); END")
    conn.close()
    fails(sqlite3.IntegrityError, lambda: alt.consume(INTENT, ATTEMPT))
    assert alt.value(b"last") is None and alt.value(b"score") is None and alt.lookup(KEY) is None
    print("SQLite process death before/after commit, rollback, 12 consumers and retirement passed")


def relay(folder, ports):
    src, _ = pair(folder, ports)
    path = folder/"consumer"
    eid = publish(src)

    class Hidden(SQLiteInbox):
        def consume(self, intent, attempt):
            super().consume(intent, attempt)
            raise TimeoutError()

    def worker(inbox):
        return Worker(src, inbox, source=b"shop", consumer=b"notify")

    old = src.outbox.claim(eid, 700)
    fails(TimeoutError, lambda: worker(Hidden(path, NS)).process(old, **OPTIONS))
    wait(lambda: src.outbox.state(eid).owner is None)
    current = src.outbox.claim(eid, 60000)
    inbox = SQLiteInbox(path, NS)
    assert worker(inbox).resume(current).result == b"yes"
    assert src.outbox.state(eid).delivered and inbox.value(b"score") == b"10"
    print("SQLite consumer response lost, fresh relay confirmed committed result once")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        child(Path(sys.argv[1]), sys.argv[2])
    else:
        with TemporaryDirectory(prefix="p17-sqlite-") as tmp:
            local(Path(tmp))
        fixture(relay)
