"""Use distinct OS processes and journals, synchronized at a single append."""
from contextlib import ExitStack
from pathlib import Path
import subprocess
import sys

from module import Client as Raw
from p19_ledger import fixture, worker, remote, Relay, Isolated, fails
from bifrost_authority import Authority
from bifrost import Client
from bifrost_recovery import inspect

COUNT = 16


def child(path, auth, biz, loc, index):
    c = worker(Path(path), [int(biz)], Authority(Client(Path(path)/"ctl", port=int(auth)), b"route", loc))
    w = Relay(c)
    append = c.log._append

    def align(*args):
        print("ready", flush=True)
        assert input() == "append"
        return append(*args)

    c.log._append = align
    try:
        w.queue.client.prepare(b"race", w.queue.business_key(index.encode()))
        print("won")
    except Isolated:
        print("lost")
    c.log._append = append
    print("waiting", flush=True)
    plan = input()
    try:
        result = c.rotate(plan)
        assert result == 2
        print("joined")
    except Isolated:
        print("conflict")
    fails(Isolated, lambda: w.queue.enqueue(index.encode(), b"stale"))
    print("fenced")


def race(root, ports, business):
    log = remote(root, ports[0])
    c = worker(root, [business], log)
    c.provision()
    baseline = len(list(log.history()))
    with ExitStack() as stack:
        children = []
        for i in range(COUNT):
            sub = root/str(i)
            sub.mkdir()
            p = stack.enter_context(subprocess.Popen(
                [sys.executable, "-u", __file__, str(sub), str(ports[i%2]), str(business),
                 log.location.hex(), str(i)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True))
            children.append(p)
            stack.callback(lambda proc=p: proc.kill() if proc.poll() is None else None)
        def send(text):
            for p in children:
                p.stdin.write(text+"\n")
                p.stdin.flush()
        def collect():
            return [p.stdout.readline().strip() for p in children]
        assert collect() == ["ready"]*COUNT
        send("append")
        results = collect()
        assert results.count("won") == 1 and results.count("lost") == COUNT-1
        assert collect() == ["waiting"]*COUNT
        assert len(list(log.history())) == baseline+1 and inspect(c).outcome == "pending"
        c.freeze()
        plan = c.preview()["plan"]
        send(plan)
        joined = collect()
        assert "joined" in joined and set(joined) <= {"joined","conflict"}, joined
        assert collect() == ["fenced"]*COUNT
        assert all(p.wait(timeout=15) == 0 for p in children)
    assert c.check()[0]["generation"] == 2
    events = [s["event"][0] for s in log.history()][baseline:]
    assert events == ["prepare","freeze","rotate","fenced","fenced","activated"], events
    assert Relay(c).queue.enqueue(b"after", b"ok")
    with Raw(business) as raw:
        assert raw("BR.GET", c.sites[0].queue._keys(b"after")[0]) == b"ok"
    print("16 worker processes, one admission, one cutover, all old workers fenced")


if __name__ == "__main__":
    if len(sys.argv)>1:
        child(*sys.argv[1:])
    else:
        with fixture() as (folder,pd,ports,business):
            race(folder, ports, business)
