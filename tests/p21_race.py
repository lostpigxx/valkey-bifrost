"""Sixteen real processes compete on two independent leases and a final summary."""
from contextlib import ExitStack
from pathlib import Path
import subprocess
import sys

from p21_stream import routes, Stream, both, Isolated, Raw
from p21_publish import publish
from p21_independent import CREDIT, MAIL, score, LostLease, Pending, ConditionFailed
from stack import wait


def child(path, number, phase, event, *servers):
    with ExitStack() as stack:
        peers = [stack.enter_context(Raw(int(port))) for port in servers]
        compete(Path(path), int(number), phase, bytes.fromhex(event), peers)


def compete(folder, number, phase, eid, peers):
    p, a, b = routes(folder, [], provision=False, peers=peers)
    stream = Stream(p)
    sub = stream.subscribe((a, b)[number % 2])
    (folder/f"{phase}-{number}").touch()
    wait((folder/phase).exists)
    try:
        if phase == "acquire":
            handle = sub.claim(eid, 60000)
            if handle:
                (folder/f"won-{number}").touch()
                assert sub.process(handle, **(CREDIT, MAIL)[number % 2])
                (folder/f"done-{number}").touch()
        else:
            stream.confirm(eid, [a, b], 60000)
    except (Isolated, ConditionFailed, Pending, LostLease):
        # A competing transaction may invalidate a read or admission.
        (folder/f"rejected-{phase}-{number}").touch()


def check(root, ports):
    with ExitStack() as stack:
        peers = [stack.enter_context(Raw(port)) for port in ports]
        race(root, ports, peers)


def race(root, ports, peers):
    p, a, b = routes(root, ports, peers=peers)
    stream = Stream.enroll(p, [a, b])
    eid = publish(stream)
    for sub in (stream.subscribe(a), stream.subscribe(b)):
        sub.nack(sub.claim(eid, 60000))
    for phase in ("acquire", "confirm"):
        workers = []
        try:
            for i in range(16):
                workers.append(subprocess.Popen([sys.executable, __file__, str(root), str(i),
                                                 phase, eid.hex(), *map(str, ports)]))
            for i, w in enumerate(workers):
                wait((root/f"{phase}-{i}").exists, w)
            (root/phase).touch()
            for proc in workers:
                assert proc.wait(timeout=45) == 0
        finally:
            for proc in workers:
                if proc.poll() is None:
                    proc.kill()
                proc.wait()
        winners = [int(f.name[4:]) for f in root.glob("won-*")]
        assert sorted(i % 2 for i in winners) == [0, 1], winners
        assert all((root/f"done-{i}").exists() for i in winners)
        assert (score(a), score(b)) == (b"10", b"25")
        assert stream.report(eid, [a, b]) == {a.consumer: "delivered", b.consumer: "delivered"}
        assert stream.audit(eid, [a, b]) == ("new" if phase == "acquire" else "delivered")
    print("P21 16 processes, two independent winners, one aggregate ACK passed")


if __name__ == "__main__":
    if len(sys.argv) > 2:
        child(*sys.argv[1:])
    else:
        both(check)
