"""One continuous history, including two physical moves. No per-round re-enrollment."""
from contextlib import ExitStack
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

from gate import crash
from module import Client as Raw, valkey
from p17_relay import slot
from p22_cross import cycle, reopen
from p24_restore import (queues, restored, probe, Session, Dynamic, publish, Isolated, fails,
                         install, score, ctl, LostLease)
from p25_bundle import save
from p25_campaign import order, FAULTS, LEASE, Adjust
from p25_operations import change, operation
from bifrost_audit import check
from bifrost_bundle import verify
from bifrost_control import marker
from bifrost_failover import plan, fence, activate
from regions import split, assert_boundary
from stack import restartable_tikv, tikv, wait
from receipts import token

COUNTER, EXPIRING = b"{demo}life", b"{demo}short"


class Node:
    def __init__(self, scope, pd, epoch):
        self.scope, self.pd, self.epoch = scope, pd, epoch
        self.open()

    def open(self):
        port, self.proc = self.scope.enter_context(valkey(
            f"pd_endpoints={self.pd}", f"owner={self.epoch}", f"epoch={self.epoch}",
            "cache_entries=64", with_process=True))
        self.raw = self.scope.enter_context(Raw(port))

    def __call__(self, *args):
        return self.raw(*args)


class Model:
    """Expected membership, publication and credit state computed only from test inputs."""
    def __init__(self):
        self.rng = Random(32001)
        self.version = 1
        self.people = {1: "active"}
        self.history, self.receipts, self.attempts = {}, {}, {}
        self.total = 0
        self.balance = {1: None, 2: None, 3: None}
        self.jobs = 0
        self.checks = 0

    def verify(self, full=False):
        self.checks += 1
        p, *peers = self.routes
        assert [marker(c.current()[0]["sides"][0]["stamp"]).dataset.hex()
                for c in self.routes] == self.keys
        assert [score(c) for c in peers] == [None if v is None else str(v).encode()
                                             for v in self.balance.values()]
        if self.jobs:
            assert self.node("BR.GET", p.sites[0].queue.business_key(b"orders")) == str(self.jobs).encode()
        for eid, (_, _, done) in self.history.items():
            assert self.node("BR.GET", eid) == (b"delivered" if done else b"pending")
        if self.receipts:
            assert self.node("BR.GET", COUNTER) == str(self.total).encode()
        if not full:
            return
        for rid, value in self.receipts.items():
            assert self.node("BR.RESULT", COUNTER, rid, "WITHSTATUS") == [b"COMMITTED", value]
        for request, (key, grant) in self.attempts.items():
            assert self.node("BR.RESULT", key, request, "WITHSTATUS") == [b"COMMITTED", grant]
        report = check(p, [self.routes[i] for i in self.people])
        assert report["version"] == self.version
        assert {k: row["status"] for k, row in report["members"].items()} == {
            self.keys[i]: state for i, state in self.people.items()}
        assert report["history"] == [
            dict(event=eid.hex(), version=version, status="delivered" if done else "new",
                 members={self.keys[i]: status for i, status in states.items()})
            for eid, (version, states, done) in self.history.items()]
        for i in self.people:
            credits = sum(states.get(i) == "delivered" for _, states, _ in self.history.values())
            assert report["members"][self.keys[i]]["credited"] == credits
        print("P32 checkpoint", self.checks, "jobs", self.jobs, "version", self.version,
              "receipts", len(self.receipts), "balances", list(self.balance.values()))

    def transition(self, i, verb):
        oid = verb.encode()+bytes([i])
        result = change(self.routes[0], self.routes[i], oid, verb)
        self.people[i] = {"add":"active", "remove":"draining", "exit":"exited"}[verb]
        self.version += int(verb != "exit")
        assert result["effective_version"] == self.version
        self.verify(True)

    def writes(self):
        for _ in range(16):
            delta = self.rng.randint(-20, 30)
            rid = token(14400000)+len(self.receipts).to_bytes(4, "big")
            self.total += delta
            self.receipts[rid] = self.total
            assert self.node("BR.INCRBY", COUNTER, delta, "ID", rid) == self.total
            assert self.node("BR.GET", COUNTER) == str(self.total).encode()
            assert self.node("BR.RESULT", COUNTER, rid) == self.total
        assert self.node("BR.SET", EXPIRING, b"alive", "PX", 250) == "OK"
        assert self.node("BR.GET", EXPIRING) == b"alive"
        wait(lambda: self.node("BR.GET", EXPIRING) is None)
        assert self.node("BR.PTTL", EXPIRING) == -2
        self.verify()

    def issue(self):
        self.jobs += 1
        job = b"life\0"+self.jobs.to_bytes(2, "big")+self.rng.randbytes(5)
        event = publish(Dynamic(self.routes[0]), job)
        assert event == b"{bfq20:7330}:event:"+job.hex().encode()+b":0"
        assert event not in self.history
        members = {i:"unstarted" for i, s in self.people.items() if s == "active"}
        self.history[event] = [self.version, members, False]
        self.verify()
        return event

    def deliver(self, eid, only=None):
        stream = Dynamic(self.routes[0])
        _, states, _ = self.history[eid]
        for i in reversed(states):
            if only is not None and i != only or states[i] == "delivered":
                continue
            c = self.routes[i]
            amount = self.rng.randint(1, 30)
            if i == 1:
                fault = FAULTS[self.jobs % 4]
                request = order(stream, c, eid, amount, fault)
                client = c.sites[int(fault == "target")].queue.client
                result = client.resolve(request, refresh=True)
                assert result.applied and request not in self.attempts
                self.attempts[request] = result.ticket.key, [1, list(result.versions)]
                print("P32 original", eid.hex(), fault, request.hex())
            else:
                assert stream.subscribe(c).deliver(eid, LEASE, changes=[Adjust(b"score", amount)])
            self.balance[i] = (self.balance[i] or 0) + amount
            states[i] = "delivered"
            self.verify()
        if only is None:
            assert stream.confirm(eid, [self.routes[i] for i in states], LEASE)
            self.history[eid][2] = True
            self.verify()

    def block(self):
        self.writes()
        left, right = self.issue(), self.issue()
        self.deliver(right)
        self.deliver(left)
        self.verify(True)

    def archive(self):
        stale = Dynamic(self.routes[0]).queue
        self.routes = [cycle(c, c.current()[0]["generation"]+1, restore=True) for c in self.routes]
        fails(Isolated, lambda: stale.enqueue(b"obsolete", b"work"))
        self.verify(True)

    def migrate(self):
        previous = self.node
        sites = [s for c in self.routes for s in c.sites if hasattr(s, "queue")]
        n = previous.epoch
        for number in sorted({slot(s.queue) for s in sites} | {903}):
            assert f"owner={n+1} epoch={n+1}" in ctl(previous.pd, number, n, n, n+1)
        self.node = Node(self.scope, previous.pd, n+1)
        for site in sites:
            assert previous("BR.GET", site.key).startswith("-FENCED")
            site.queue.client.peer = self.node
        assert previous("BR.GET", COUNTER).startswith("-FENCED")
        self.verify(True)

    def recover(self, root, destination):
        old, previous = self.routes, self.node
        path, pin, files = save(root/"image", previous.pd, old)
        bundle = verify(path, pin, **files)
        pd = destination.enter_context(tikv())
        split(pd)
        ctl("import", pd, files["business"])
        ctl("verify", pd, files["business"])
        self.scope = destination
        self.node = Node(destination, pd, previous.epoch)
        log_pd = destination.enter_context(tikv())
        split(log_pd)
        log = Node(destination, log_pd, 1)
        loc = probe(Session(root/"probe", log), b"p32")
        new = restored(root/"new", self.node, log, loc, files["sqlite"][self.keys[2]])
        for key, c in zip(self.keys, new, strict=True):
            install(c, files["controls"][key], bundle["controls"][key]["digest"])
        doc = plan(old, new, path, pin, files)
        args = old, new, path, files, doc["plan"], doc["approval"]
        receipt = fence(*args)
        activate(*args, receipt)
        fails(Isolated, lambda: Dynamic(old[0]))
        self.routes = new
        self.verify(True)
        crash(log.proc)
        log.open()
        self.verify(True)
        assert_boundary(log_pd)


def exercise(root, outer):
    initial = outer.enter_context(ExitStack())
    pd, start = initial.enter_context(restartable_tikv())
    engine = initial.enter_context(ExitStack())
    engine.enter_context(start())
    split(pd)
    m = Model()
    m.scope = initial
    m.node = Node(initial, pd, 1)
    m.routes = list(map(reopen, queues(root/"start", m.node)))
    p, a, b, c = m.routes
    m.keys = [marker(r.current()[0]["sides"][0]["stamp"]).dataset.hex() for r in m.routes]
    stream = Dynamic.enroll(p, [a])
    m.block()
    # A queue lease expires on this very producer before any archive or move.
    q = stream.queue
    assert q.enqueue(b"expiring", b"same job")
    prior = q.claim(b"expiring", 400)
    wait(lambda: q.state(b"expiring").lease is None)
    fails(LostLease, lambda: q.renew(prior, 5000))
    current = q.claim(b"expiring", LEASE)
    assert current.attempt == 2
    q.nack(current)
    m.transition(2, "add")
    m.block()
    m.archive()
    m.migrate()
    m.block()
    m.transition(3, "add")
    m.block()
    m.archive()
    crash(m.node.proc)
    engine.close()
    initial.enter_context(start())
    m.node.open()
    m.verify(True)
    m.migrate()
    m.block()
    pending = m.issue()
    m.deliver(pending, only=1)
    m.transition(2, "remove")
    m.archive()
    for index, member in enumerate((2, 1)):
        dst = outer.enter_context(ExitStack())
        folder = root/f"restore-{index}"
        folder.mkdir()
        m.recover(folder, dst)
        assert_boundary(pd)
        initial.close()
        initial, pd = dst, m.node.pd
        m.deliver(pending)
        m.transition(member, "exit")
        m.block()
        if index == 0:
            pending = m.issue()
            m.deliver(pending, only=3)
            m.transition(1, "remove")
    assert operation(m.routes[0], m.routes[2], b"add\x02")["effective_version"] == 2
    assert not list(Dynamic(m.routes[0]).pending())
    assert m.routes[0].sites[0].queue.state(b"expiring").attempt == 2
    assert_boundary(pd)
    print("P32 same four datasets, two V9 moves, all original receipts passed", m.checks)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp, ExitStack() as outer:
        exercise(Path(tmp), outer)
