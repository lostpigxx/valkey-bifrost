"""Manifest integrity, historical fences, independent evidence and no audit repairs."""
from contextlib import closing

from module import Client as Raw
from p18_control import fixture, control, fails, Isolated
from p18_guard import Relay, publish, OPTIONS, score, Check, ConditionFailed
from bifrost_evidence import Evidence


def check(root, ports):
    for ext in (False, True):
        c = control(root, ports, ext, str(ext))
        c.provision()
        w = Relay(c)
        a = publish(w.queue, b"\x00\xff")
        p = root/("proof"+str(ext))
        early = Evidence(c)
        early.export(p)
        early.verify(p)
        assert w.deliver(a, 60000, **OPTIONS)
        b = publish(w.queue)
        h = w.box.claim(b, 60000)
        fails(ConditionFailed, lambda: w.process(h, changes=[Check(b"none", b"x")]))
        old = w.attempt(b)
        assert w.retire(h, old.nonce) is None
        proof = Evidence(c)
        assert proof.require_consistent() == {a: "delivered", b: "retired"}
        assert set(proof.accepted) == proof.confirmed == {a}
        assert list(proof.fences) == [(b, old.nonce)]
        fails(Isolated, lambda: proof.verify(p))
        fails(FileExistsError, lambda: proof.export(p))
        good = proof.encode()
        for bad in (b"", good[:-1], good+b"\n", good[1:], good.replace(b"E18", b"E19")):
            p.write_bytes(bad)
            fails(Isolated, lambda: proof.verify(p))
        p.write_bytes(good)
        proof.verify(p)
        before = c.current()
        if ext:
            with closing(c.sites[1].inbox._connect()) as db, db:
                db.execute("DELETE FROM relay_retired")
        else:
            with Raw(ports[-1]) as raw:
                assert raw("BR.DEL", w.inbox.fence(old.intent.key, old.nonce)) == 1
        assert proof.audit()[b] == "missing_fence" and c.current() == before
        c.freeze()
        before = [s.read() for s in c.sites]
        fails(Isolated, c.preview)
        assert c.current()[0]["mode"] == "frozen" and score(c) == b"10"
        assert before == [s.read() for s in c.sites]
        fails(Isolated, lambda: Relay(c))
        print("Independent evidence, stale/corrupt manifests and missing historical fence rejected", ext)


if __name__ == "__main__":
    fixture(check)
