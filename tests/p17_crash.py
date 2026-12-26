"""Kill the real relay before and after every commit, then open its journals afresh."""
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from gate import crash
from module import valkey
from p14_client import Unresolved
from p17_relay import (Client, Queue, LostLease, Retired, OPTIONS, values, pair, make,
                       publish, Pending, fails)
from regions import split
from stack import tikv, wait


def child(folder, source, target, point, event):
    folder = Path(folder)

    class Paused(Client):
        def _request(self, parts):
            if parts[0] != b"BR.APPLYV":
                return super()._request(parts)
            if b":delivery:" in parts[2]:
                kind = "claim"
            elif b":inbox:" in parts[2]:
                kind = "consume"
            else:
                assert b":relay:" in parts[2]
                kind = {b"S": "reserve", b"D": "ack"}[parts[5][:1]]

            def pause(where):
                if point == where+"-"+kind:
                    (folder/"paused").touch()
                    wait((folder/"continue").exists, timeout=60)

            pause("before")
            answer = super()._request(parts)
            pause("after")
            return answer

    src = Queue(Paused(folder/"src", port=int(source)), b"orders")
    dst = Queue(Paused(folder/"dst", port=int(target)), b"points")
    try:
        assert make(src, dst).deliver(bytes.fromhex(event), 1600, **OPTIONS)
    except (LostLease, Retired):
        (folder/"stale").touch()


def check(root, ports):
    src, dst = pair(root, ports)
    w = make(src, dst)
    points = [when+"-"+what for what in ("claim", "reserve", "consume", "ack")
              for when in ("before", "after")]
    for i, point in enumerate(points+["before-consume", "before-ack"]):
        folder = root/str(i)
        folder.mkdir()
        eid = publish(src, bytes([i]))
        delayed = i >= len(points)
        with subprocess.Popen([sys.executable, __file__, folder, *map(str, ports), point, eid.hex()]) as proc:
            try:
                wait((folder/"paused").exists, proc)
                if not delayed:
                    crash(proc)
                    a, b = pair(folder, ports)
                    recovered = a.client.reconcile()+b.client.reconcile()
                    assert len(recovered) == 1
                    if point.startswith("before"):
                        assert isinstance(recovered[0], Unresolved) and recovered[0].reason == "MISSING"
                    else:
                        assert recovered[0].applied
                wait(lambda: src.outbox.state(eid).owner is None)
                if not src.outbox.state(eid).delivered:
                    fresh = src.outbox.claim(eid, 60000)
                    attempt = w.attempt(eid)
                    if attempt and w.lookup(eid):
                        assert w.resume(fresh) == attempt.intent
                    else:
                        if attempt:
                            fails(Pending, lambda: w.resume(fresh))
                            assert w.retire(fresh, attempt.nonce) is None
                        assert w.process(fresh, **OPTIONS).result == b"yes"
                if delayed:
                    (folder/"continue").touch()
                    assert proc.wait(timeout=15) == 0 and (folder/"stale").exists()
            finally:
                if proc.poll() is None:
                    crash(proc)
        assert src.outbox.state(eid).delivered and w.lookup(eid).result == b"yes"
        assert values(dst, b"score") == [str((i+1)*10).encode()]
        print("delayed" if delayed else "killed", point, "passed")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        child(*sys.argv[1:])
    else:
        with TemporaryDirectory(prefix="p17-crash-") as folder, tikv() as pd:
            boundary = split(pd)
            with valkey(f"pd_endpoints={pd}") as a, valkey(f"pd_endpoints={pd}") as b:
                check(Path(folder), [a, b])
            assert boundary()
