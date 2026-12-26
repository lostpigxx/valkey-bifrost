"""Three Valkey primaries, one shared TiKV, one controlled slot handoff."""
from contextlib import ExitStack
import random
import socket
import subprocess

from module import Client, PD, MODULE, valkey
from stack import HOST, wait

KEY = "{demo}counter"
SLOT = 903


def cluster_ports():
    for _ in range(50):
        candidates = random.sample(range(18000, 35000), 3)
        with ExitStack() as stack:
            try:
                for port in candidates + [p+10000 for p in candidates]:
                    stack.enter_context(socket.socket()).bind((HOST, port))
            except OSError:
                continue
            return candidates
    raise RuntimeError("no available client and bus ports")


def ctl(*args, rejected=False):
    p = subprocess.run([MODULE.parent / "bifrost-ctl", PD, str(SLOT), *map(str, args)],
                       capture_output=True, text=True, timeout=15)
    if rejected:
        assert p.returncode and "FENCED" in p.stderr, p
    else:
        assert p.returncode == 0, p
    return p.stdout.strip()


def verify():
    assert PD, "start through tests/stack.py"
    with ExitStack() as stack:
        nodes = cluster_ports()
        for port, owner, epoch in zip(nodes, (1, 2, 3), (1, 2, 1)):
            stack.enter_context(valkey(f"owner={owner}", f"epoch={epoch}",
                                        f"pd_endpoints={PD}", "cache_entries=32",
                                        port=port, cluster=True))
        subprocess.run(["valkey-cli", "--cluster", "create",
                        *(f"{HOST}:{p}" for p in nodes), "--cluster-yes"],
                       stdout=subprocess.PIPE, check=True, timeout=30)
        a, b, c = [stack.enter_context(Client(port)) for port in nodes]
        wait(lambda: all(b"cluster_state:ok" in n("CLUSTER", "INFO") for n in [a,b,c]))
        assert a("CLUSTER", "KEYSLOT", KEY) == SLOT
        assert b("BR.GET", KEY).startswith(f"-MOVED {SLOT} ")
        assert c("BR.INCRBY", KEY, 1).startswith(f"-MOVED {SLOT} ")
        assert b("BR.MGET", KEY, "{demo}b").startswith(f"-MOVED {SLOT} ")
        assert a("BR.MSET", KEY, 1, "{other}b", 2).startswith("-CROSSSLOT")
        assert a("BR.SET", KEY, 41) == "OK"
        assert a("BR.MSET", KEY, 41, "{demo}b", "abc") == "OK"
        assert a("BR.MGET", "{demo}b", KEY) == [b"abc", b"41"]
        assert a("BR.GET", KEY) == a("BR.GET", KEY) == b"41"
        assert a.stats()["bifrost_cache_hits"] == 1
        left, right = "{demo}left", "{demo}right"
        count = ("BR.SINTERCARD", 2, left, right, "LIMIT", 1)
        assert b(*count).startswith(f"-MOVED {SLOT} ")
        assert a("BR.SINTERCARD", 2, left, "{other}key").startswith("-CROSSSLOT")
        assert a("BR.SMOVE", left, "{other}key", "p").startswith("-CROSSSLOT")
        assert a("BR.SUNIONSTORE", left, right, "{other}key").startswith("-CROSSSLOT")
        assert a("BR.SADD", left, "p", "q") == 2
        assert a("BR.SADD", right, "q") == a(*count) == 1
        assert a("BR.SISMEMBER", left, "p") == 1
        assert "owner=1 epoch=1" in ctl()
        source, target = a("CLUSTER", "MYID"), b("CLUSTER", "MYID")
        assert b("CLUSTER", "SETSLOT", SLOT, "IMPORTING", source) == "OK"
        assert b("ASKING") == "OK"
        assert b("BR.GET", KEY).startswith("-FENCED")
        assert "owner=2 epoch=2" in ctl(1, 1, 2)
        ctl(1, 1, 3, rejected=True)
        # The old client still has a locally cached entry and unchanged routing.
        assert a("BR.GET", KEY).startswith("-FENCED")
        assert a("BR.SET", "{demo}other", 0).startswith("-FENCED")
        assert a("BR.MSET", KEY, 0, "{demo}b", 1).startswith("-FENCED")
        assert a("BR.SISMEMBER", left, "p").startswith("-FENCED")
        assert a("BR.SMOVE", left, right, "p").startswith("-FENCED")
        assert a("CLUSTER", "SETSLOT", SLOT, "MIGRATING", target) == "OK"
        assert a("BR.GET", KEY).startswith(f"-ASK {SLOT} ")
        assert b("ASKING") == "OK"
        assert b("BR.GET", KEY) == b"41"
        for node in (b, a, c):
            assert node("CLUSTER", "SETSLOT", SLOT, "NODE", target) == "OK"
        wait(lambda: a("BR.GET", KEY).startswith(f"-MOVED {SLOT} "))
        assert b("BR.MGET", KEY, "{demo}b") == [b"41", b"abc"]
        assert b(*count) == 1 and b("BR.SMOVE", left, right, "p") == 1
        assert b("BR.SUNIONSTORE", left, left, right) == 2
        assert b("BR.SINTERCARD", 2, left, right) == 2
        assert b("BR.INCRBY", KEY, 1) == 42
        assert b("BR.GET", KEY) == b"42"
        assert b("BR.DEL", KEY) == 1
        assert b("BR.GET", KEY) is None
        print("MOVED, ASK, cached read fencing, write fencing, stale handoff and deletion passed", ctl())


if __name__ == "__main__":
    verify()
