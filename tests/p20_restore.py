"""Protected queues, v9 archive validation, caches, old owners and physical recovery."""
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from module import Client as Raw, valkey
from p5_restore import decode, encode
from p17_relay import slot
from p18_control import Isolated, fails
from p18_guard import publish, Relay, score, OPTIONS
from p18_restore import Paused
from p20_commands import reject, apply
from p20_guard import flow
from bifrost_dataset import Stamp
from bifrost_evidence import Evidence
from regions import split
from restore import ctl
from stack import tikv, wait

V9 = b"BFRST009"


def damaged(rows, marker):
    key = next(k for k in rows if k[0] == 2 and k[3:] == marker)
    v = rows[key]
    stamp = Stamp.parse(v[8:])
    assert stamp.revision >= 1
    yield encode(rows, b"BFRST008")
    yield encode({k: v for k, v in rows.items() if k != key}, V9)
    for wrong in [v[:-1], v+b"x", v[:7]+b"\x01"+v[8:], v[:8]+b"BROKEN",
                  v[:8]+Stamp.fresh().encode(), v[:8]+replace(stamp, revision=stamp.revision-1).encode(),
                  v[:8]+replace(stamp, nonce=bytes(16)).encode()]:
        yield encode({**rows, key: wrong}, V9)


def check(root):
    file, bad, empty = [root/x for x in ("snapshot", "damaged", "empty")]
    with tikv() as pd:
        ready = split(pd)
        with valkey(f"pd_endpoints={pd}", "cache_entries=64") as a, Raw(a) as old:
            c = flow(root, [a])
            c.provision()
            w = Paused(c)
            e = publish(w.queue)
            d = w.box.claim(e, 600000)
            fails(InterruptedError, lambda: w.process(d, **OPTIONS))
            src, dst = c.sites
            s = slot(dst.queue)
            assert slot(src.queue) != s
            k = dst.queue.business_key(b"score")
            marker = dst.key
            assert old("BR.GET", k) == old("BR.GET", k) == b"10"
            (v, t), (raw, u) = old("BR.MGETV", k, marker)
            pending = apply((k, t, "SET", 999), (marker, u, "SET", Stamp.parse(raw).advance().encode()))
            assert "owner=7 epoch=2" in ctl(pd, s, 1, 1, 7)
            assert old("BR.GET", k).startswith("-FENCED")
            assert old("BR.PROTECTION", k).startswith("-FENCED")
            assert old(*pending).startswith("-FENCED")
            with valkey(f"pd_endpoints={pd}", "owner=7", "epoch=2") as b, Raw(b) as fresh:
                reject(fresh, ("BR.GETDEL", k))
                assert fresh(*pending) == [0, []]
                assert fresh("BR.GET", k) == v
                moved = flow(root, [a, b])
                assert Relay(moved).resume(d).result == b"yes"
                assert Relay(moved).audit(e) == "delivered"
                q = Relay(moved).queue
                assert q.enqueue(b"expired", b"job")
                lease = q.claim(b"expired", 500)
                assert lease is not None
                wait(lambda: q.state(b"expired").lease is None)
                assert "data_deleted=1" in ctl(pd, slot(src.queue), "sweep", 1, 1)
                assert q.claim(b"expired", 600000).attempt == 2
                moved.freeze()
                assert "checked records=" in ctl(pd, s, "check", 7, 2)
        ctl("export", pd, file)
        assert "verified target" in ctl("verify", pd, file)
        rows = decode(file.read_bytes(), V9)
        # Restart the modules first, without changing the physical data.
        with valkey(f"pd_endpoints={pd}", "owner=7", "epoch=2") as b, Raw(b) as reopened:
            reject(reopened, ("BR.DEL", marker))
            assert reopened("BR.GET", k) == b"10"
        assert ready()
    with tikv() as pd:
        ready = split(pd)
        assert ctl("export", pd, empty) == "exported records=0"
        for count, data in enumerate(damaged(rows, marker), 1):
            bad.write_bytes(data)
            ctl("verify", bad, reject="invalid Bifrost record")
            ctl("import", pd, bad, reject="invalid Bifrost record")
        assert count == 9
        assert ctl("verify", pd, empty) == "verified target records=0"
        ctl("import", pd, file)
        ctl("verify", pd, file)
        with valkey(f"pd_endpoints={pd}") as a, \
                valkey(f"pd_endpoints={pd}", "owner=7", "epoch=2") as b, Raw(b) as peer:
            c = flow(root, [a, b])
            assert score(c) == b"10"
            reject(peer, ("BR.SET", k, 999))
            reject(peer, ("BR.PEXPIRE", marker, 1))
            assert peer("BR.RESULT", k, pending[-1]) == [0, []]
            fails(Isolated, lambda: Relay(c))
            assert c.rotate(c.preview()["plan"]) == 2
            assert Evidence(c).require_consistent() == {e: "delivered"}
            w = Relay(c)
            assert w.deliver(publish(w.queue, b"new"), 60000, **OPTIONS)
            assert score(c) == b"20"
        assert ready()
    print("P20 handoff, sweep, restart, 9 damaged archives, restore and new delivery passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p20-restore-") as tmp:
        check(Path(tmp))
