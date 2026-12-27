"""Check counts, encoded size, selection stability, page gaps and the public CLI."""
from pathlib import Path
from tempfile import TemporaryDirectory
import json

from module import valkey
from p25_cli import setup, connect, cli, Dynamic
from p21_independent import publish, score, fails, Isolated, Adjust, Check, ConditionFailed
from bifrost_control import pack
from bifrost_guard import Relay
from bifrost_replay import plan, create, Replay, resume, _records
from bifrost_subscriptions import _append


def exercise(root, ports):
    source, member, shadow, other, bad = [setup(root, ports, k) for k in ("src","a","copy","x","gap")]
    p, a, dest = map(connect, [source, member, shadow])
    stream = Dynamic.enroll(p, [a])
    first, second, third = [publish(stream, bytes([i])) for i in range(3)]
    initial = dest.current()
    delta = [Adjust(b"score", 10)]
    items = [(eid, delta, b"") for eid in (first, second, third)]
    for n in (0, -1, 129, True):
        fails(ValueError, lambda: plan(p, dest, items, batch_size=n))
    fails(ValueError, lambda: plan(p, dest, items + items[:1], batch_size=2))
    fails(ValueError, lambda: plan(p, dest, [(first, delta, bytes(300000))]))
    fails(ConditionFailed, lambda: plan(p, dest, [items[0], (second, [Check(b"score", b"0")], b"")],
                                       batch_size=1))
    large = [(eid, delta, bytes(140000)) for eid in (first, second)]
    xl = plan(p, dest, large)
    assert xl["manifest"][0] == "R31" and len(_records(xl["manifest"])[1]) == 2
    assert dest.current() == initial
    wide = setup(root, ports, "wide")
    target = connect(wide)
    approved = plan(p, target, large)
    split = create(p, target, approved["approval"], large)
    assert split.status()["batches"] == [1, 1]
    assert split.batch()["delivered"] == 1 and score(target) == b"10"
    assert Replay(p, target).batch()["delivered"] == 2 and score(target) == b"20"
    x = connect(other)
    tiny = plan(p, x, items, batch_size=1)
    replay = create(p, x, tiny["approval"], items, batch_size=1)
    replay.body[4].reverse()
    fails(Isolated, replay.step)
    assert score(x) is None
    # A real, independently committed page 1 without page 0 cannot be filled in later.
    b = connect(bad)
    draft = plan(p, b, items, batch_size=1)
    registration, pages = _records(draft["manifest"])
    q = Relay(b).queue
    _append(q, registration)
    _append(q, pages[1], binding=registration)
    before = b.current()
    fails(Isolated, lambda: Replay(p, b))
    fails(Isolated, lambda: resume(p, b, draft, draft["approval"]))
    assert before == b.current()
    selected = root/"selection.json"
    selected.write_bytes(pack([[eid.hex(), [["add","73636f7265",10,0,100]], ""] for eid,_,_ in items]))
    def run(*args, ok=True):
        return cli("bifrost_replay.py", source, shadow, *args, ok=ok)
    args = ("--selection", selected, "--batch-size", "2")
    doc = run("plan", *args)
    proposal = root/"plan.json"
    proposal.write_text(json.dumps(doc))
    assert run("create", *args, "--approval", "obsolete", ok=False)["error"] == "Isolated"
    report = run("create", *args, "--approval", doc["approval"])
    assert report["batches"] == [2, 1]
    assert run("resume", proposal, "--approval", doc["approval"]) == report
    publish(stream, b"late")
    tips = p.current(), a.current()
    assert run("batch", "--plan", "wrong", ok=False)["error"] == "Isolated"
    assert run("batch", "--plan", report["plan"])["next"] == third.hex()
    assert score(dest) == b"20"
    end = run("batch", "--plan", report["plan"])
    assert end["next"] is None and end["delivered"] == 3 and score(dest) == b"30"
    assert end == run("status") and tips == (p.current(), a.current())
    assert len(list(stream.pending())) == 4
    print("P31 size bounds, gap, mutation, stale approval, CLI and frozen selection passed")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp, valkey("backend=memory") as port:
        exercise(Path(tmp), [port])
