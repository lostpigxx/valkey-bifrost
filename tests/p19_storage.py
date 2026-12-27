"""The original file API and an injected implementation share one contract."""
from pathlib import Path
from tempfile import TemporaryDirectory
from module import valkey
from p18_admin import config, connect
from p18_guard import Relay, publish, OPTIONS, score, fails
from bifrost_control import Ledger


def check(root, p):
    seen = []
    def factory(path):
        seen.append(path)
        return Ledger(path)
    cfg = config(root, [p])
    c = connect(cfg, create=True, ledger_factory=factory)
    assert not c.log.exists()
    c.provision()
    previous = c.current()
    try:
        with c.log.edit() as state:
            state["mode"] = "frozen"
            raise InterruptedError()
    except InterruptedError:
        pass
    assert c.current() == previous
    assert c.log.files == (root.resolve()/"independent",)
    assert seen == list(c.log.files)
    w = Relay(c)
    eid = publish(w.queue)
    assert Relay(connect(cfg)).deliver(eid, 60000, **OPTIONS)
    assert score(c) == b"10" and c.current() == connect(cfg).current()
    assert list(c.log.history()) == list(connect(cfg).log.history())
    fails(ValueError, lambda: connect(cfg, ledger_factory=lambda p: Ledger(root/"src")))
    print("Injected SQLite, rollback, journal alias and legacy reader passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p19-store-") as tmp, valkey("backend=memory") as p:
        check(Path(tmp), p)
