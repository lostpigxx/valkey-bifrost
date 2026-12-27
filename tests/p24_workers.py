"""Sixteen independent SDK journals, one shared producer authority, one admission."""
from contextlib import contextmanager, ExitStack
import json
from pathlib import Path
import subprocess
import sys

from p16_model import Session
from p18_control import Control, InFlight
from p18_resolve import answer, inspect
from p21_independent import CREDIT, MAIL, score
from p21_publish import Event, publish
from p21_stream import both, Raw, PEOPLE
from bifrost_dynamic import Dynamic
from bifrost_guard import BoundLease
from bifrost_p20 import ProtectedQueue
from stack import wait

COUNT = 16
LEASE = 600000
JOB = b"publication\0\xff"


def connect(root, ports, stack, worker):
    folder = root/worker
    folder.mkdir()
    left, right = [stack.enter_context(Raw(port)) for port in (ports[0], ports[-1])]

    def route(who):
        name = who.hex()
        src = ProtectedQueue(Session(folder/("s"+name), left), b"s"+who)
        dst = ProtectedQueue(Session(folder/("t"+name), right), b"t"+who)
        return Control(root/("control-"+name), src, dst, source=b"store", consumer=who)

    return [route(who) for who in (b"all", *PEOPLE)]


def send(stream, lease, worker):
    return stream.complete(lease, operation_id=JOB, events=[Event(b"race", worker.encode())],
                           result=b"winner-"+worker.encode())


def child(root, index, raw, *servers):
    root = Path(root)
    ports = list(map(int, servers))
    if int(index) % 2:
        ports.reverse()
    lease = BoundLease(**{k: bytes.fromhex(v) if isinstance(v, str) else v
                          for k, v in json.loads(raw).items()})
    with ExitStack() as stack:
        p, a, _ = connect(root, ports, stack, index)
        stream = Dynamic(p)
        assert stream.version == 1 and stream.consumers == PEOPLE
        original = p.log.edit

        @contextmanager
        def align():
            # Everyone has completed the reads in Guard.prepare. No SQLite
            # transaction is held across the barrier.
            p.log.edit = original
            (root/("ready-"+index)).touch()
            wait((root/"go").exists, timeout=60)
            with original() as state:
                yield state

        p.log.edit = align
        sent = []

        def record(dispatch, frame):
            if frame[0] == b"BR.APPLYV":
                sent.append(frame[-1].hex())
            return dispatch(frame)

        client = p.sites[0].queue.client
        with answer(client, record):
            try:
                if int(index) < COUNT//2:
                    assert send(stream, lease, index).result == b"winner-"+index.encode()
                else:
                    assert stream.remove(a).version == 2
            except InFlight:
                assert not sent
            else:
                assert len(sent) == 1
                (root/("winner-"+index)).write_text(sent[0])
        assert not client.pending()


def race(root, ports, lease):
    raw = json.dumps({k: v.hex() if isinstance(v, bytes) else v for k, v in vars(lease).items()})
    with ExitStack() as stack:
        workers = []
        for i in range(COUNT):
            proc = stack.enter_context(subprocess.Popen(
                [sys.executable, __file__, str(root), str(i), raw, *map(str, ports)]))
            stack.callback(lambda p=proc: p.kill() if p.poll() is None else None)
            workers.append(proc)
        for i, proc in enumerate(workers):
            wait((root/f"ready-{i}").exists, proc)
        (root/"go").touch()
        assert all(proc.wait(timeout=60) == 0 for proc in workers)
    winner, = root.glob("winner-*")
    return int(winner.name.split("-")[-1]), winner.read_text()


def check(root, ports):
    with ExitStack() as stack:
        p, a, b = connect(root, ports, stack, "setup")
        for c in (p, a, b):
            c.provision()
        stream = Dynamic.enroll(p, [a, b])
        old = publish(stream, b"before")
        assert stream.queue.enqueue(JOB, b"payload")
        lease = stream.queue.claim(JOB, LEASE)
        baseline = len(list(p.log.history()))
        index, request = race(root, ports, lease)

    with ExitStack() as stack:
        p, a, b = connect(root, ports, stack, "reopen")
        assert all(inspect(c).outcome == "clear" for c in (p, a, b))
        seen = [s["event"] for s in p.log.history()][baseline:]
        assert [e[0] for e in seen] == ["prepare", "ticket", "settled"]
        assert seen[-1][:3] == ["settled", 0, True]
        evidence = seen[-1][3]
        assert evidence["request"] == request
        with Raw(ports[0]) as peer:
            journal = Session(root/str(index)/("s"+p.consumer.hex()), peer)
            committed = journal.resolve(bytes.fromhex(request))
            assert committed.applied and committed.ticket.key.hex() == evidence["key"]
            assert committed == journal.resolve(committed.ticket.id, refresh=True)
            assert [v[102:-8].decode() for v in committed.versions] == evidence["keys"]
        current = Dynamic(p)
        event = current.queue.outbox.event_id(JOB, 0)
        won = index < COUNT//2
        if won:
            assert current.version == 1 and current.consumers == PEOPLE
            assert set(current.pending()) == {old, event}
            current = current.remove(a)
            publisher = str(index)
        else:
            assert current.version == 2 and current.consumers == (b.consumer,)
            assert list(current.pending()) == [old]
            assert current.queue.lookup(JOB) is None and current.queue.state(JOB).lease == lease.owner
            # No publisher sent a frame. Create a distinct, authorized event under v2.
            publisher = "reopened"
            send(current, lease, publisher)
        saved = current.queue.lookup(JOB)
        assert saved.result == b"winner-"+publisher.encode()
        assert saved.events == (Event(b"race", publisher.encode()),)
        assert current.status(a) == "draining" and current.status(b) == "active"
        new = publish(current, b"after")
        cases = [(old, 1), (event, 1 if won else 2), (new, 2)]
        for eid, version in cases:
            members = [a, b] if version == 1 else [b]
            assert current.version_of(eid) == version
            assert current.roster(eid) == tuple(c.consumer for c in members)
            assert current.report(eid, members) == {c.consumer: "unstarted" for c in members}
            for c in members:
                sub = current.subscribe(c)
                options = CREDIT if c == a else MAIL
                assert sub.deliver(eid, LEASE, **options)
                assert not sub.deliver(eid, LEASE, **options)
            assert current.report(eid, members) == {c.consumer: "delivered" for c in members}
            assert current.confirm(eid, members, LEASE)
            assert current.audit(eid, members) == "delivered"
        assert current.exit(a)
        assert current.status(a) == "exited" and not list(current.pending())
        assert (score(a), score(b)) == (b"20" if won else b"10", b"75")
        assert all(inspect(c).outcome == "clear" for c in (p, a, b))
        print("P24 16 processes, one", "publication" if won else "removal",
              "admitted, three historical rosters reconciled")


if __name__ == "__main__":
    if len(sys.argv) > 2:
        child(*sys.argv[1:])
    else:
        both(check)
