"""Two different Cluster primaries. Move the target after credit but before ACK."""
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
import subprocess

from cluster import cluster_ports
from module import Client as Raw, PD, valkey
from restore import ctl
from stack import HOST, wait
from p17_relay import pair, publish, slot, OPTIONS, Worker, Inbox, Client, Queue, values, make, fails
from p14_client import ServerError


class Pause(Worker):
    def _confirm(self, delivery, attempt):
        raise InterruptedError()


def legacy(src, dst, *, pause=False):
    if pause:
        return Pause(src, Inbox(dst), source=b"store", consumer=b"credit")
    return make(src, dst)


def check(folder, worker=legacy):
    assert PD
    with ExitStack() as stack:
        nodes = cluster_ports()
        for port, owner, epoch in zip(nodes, (1, 2, 3), (1, 2, 3)):
            stack.enter_context(valkey(f"owner={owner}", f"epoch={epoch}", f"pd_endpoints={PD}",
                                        port=port, cluster=True))
        subprocess.run(["valkey-cli", "--cluster", "create", *(f"{HOST}:{p}" for p in nodes),
                        "--cluster-yes"], stdout=subprocess.PIPE, check=True, timeout=30)
        a, b, c = [stack.enter_context(Raw(port)) for port in nodes]
        wait(lambda: all(b"cluster_state:ok" in r("CLUSTER", "INFO") for r in (a, b, c)))
        src, dst = pair(folder, nodes[:2])
        s = slot(dst)
        assert 0 <= slot(src) < 5461 <= s < 10923
        assert "owner=2 epoch=2" in ctl(PD, s, 1, 1, 2)
        w = worker(src, dst, pause=True)
        eid = publish(w.queue)
        d = w.box.claim(eid, 60000)
        fails(InterruptedError, lambda: w.process(d, **OPTIONS))
        assert values(dst, b"score") == [b"10"] and not src.outbox.state(eid).delivered
        w = worker(src, dst)
        old, new = b("CLUSTER", "MYID"), c("CLUSTER", "MYID")
        assert c("CLUSTER", "SETSLOT", s, "IMPORTING", old) == "OK"
        assert "owner=3 epoch=3" in ctl(PD, s, 2, 2, 3)
        assert str(fails(ServerError, lambda: w.resume(d))).startswith("FENCED")
        assert b("CLUSTER", "SETSLOT", s, "MIGRATING", new) == "OK"
        assert str(fails(ServerError, lambda: w.resume(d))).startswith("ASK ")
        for node in (b, c, a):
            assert node("CLUSTER", "SETSLOT", s, "NODE", new) == "OK"
        wait(lambda: b("BR.GET", dst.business_key(b"score")).startswith("-MOVED "))
        assert str(fails(ServerError, lambda: w.resume(d))).startswith("MOVED ")
        moved = Queue(Client(folder/"dst", port=nodes[2]), dst.name)
        assert worker(src, moved).resume(d).result == b"yes"
        assert src.outbox.state(eid).delivered and values(moved, b"score") == [b"10"]
        print("Cluster cross-slot target handoff, FENCED/ASK/MOVED and safe confirmation passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p17-cluster-") as tmp:
        check(Path(tmp))
