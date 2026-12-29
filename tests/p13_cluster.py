"""Exercise actual Valkey Cluster command key positions and a controlled handoff."""
from contextlib import ExitStack
import subprocess

from cluster import cluster_ports, ctl, SLOT
from module import Client, PD, valkey
from p9_keys import A, B, F
from receipts import token
from stack import HOST, wait


def check(command="BR.APPLY"):
    assert PD, "run with tests/stack.py"
    with ExitStack() as stack:
        nodes = cluster_ports()
        for port, owner in zip(nodes, (1, 2, 3)):
            stack.enter_context(valkey(f"owner={owner}", f"epoch={owner}",
                                        f"pd_endpoints={PD}", port=port, cluster=True))
        subprocess.run(["valkey-cli", "--cluster", "create",
                        *(f"{HOST}:{p}" for p in nodes), "--cluster-yes"],
                       stdout=subprocess.PIPE, check=True, timeout=30)
        a, b, c = [stack.enter_context(Client(port)) for port in nodes]
        wait(lambda: all(b"cluster_state:ok" in n("CLUSTER", "INFO") for n in [a, b, c]))
        rid = token(180000)
        assert a("CLUSTER", "KEYSLOT", A) == SLOT
        while a("CLUSTER", "KEYSLOT", rid) == SLOT:
            rid += b"x"
        assert a("BR.SET", A, 100) == "OK"
        old = a("BR.VERSION", A)[1]
        missing = a("BR.VERSION", B)[1]
        args = (command, 2, A, old, "PX", 600000, F, B, missing, "CHECK", "ID", rid)
        assert a("COMMAND", "GETKEYS", *args) == [A, B]
        assert b(*args).startswith(f"-MOVED {SLOT} ")
        for opt in [("SET", F), ("KEEP", b""), ("PX", 1, F), ("DEL",), ("PEXPIRE", 10), ("PERSIST",)]:
            group = (command, 2, A, old, *opt)
            assert a("COMMAND", "GETKEYS", *group, B, missing, "CHECK", "ID", rid) == [A, B]
            assert a(*group, "other", missing, "CHECK").startswith("-CROSSSLOT")
        assert a("BR.GET", A) == b"100"
        answer = a(*args)
        saved = a("BR.VERSION", A)[1]
        assert answer == (1 if command == "BR.APPLY" else [1, [saved, missing]])
        source, target = a("CLUSTER", "MYID"), b("CLUSTER", "MYID")
        assert b("CLUSTER", "SETSLOT", SLOT, "IMPORTING", source) == "OK"
        assert "owner=2 epoch=2" in ctl(1, 1, 2)
        assert a(*args).startswith("-FENCED")
        assert a("CLUSTER", "SETSLOT", SLOT, "MIGRATING", target) == "OK"
        assert a("BR.GETV", A).startswith(f"-ASK {SLOT} ")
        assert b("ASKING") == "OK" and b("BR.CASDEL", A, saved) == 0
        for node in (b, a, c):
            assert node("CLUSTER", "SETSLOT", SLOT, "NODE", target) == "OK"
        wait(lambda: a("BR.VERSION", A).startswith(f"-MOVED {SLOT} "))
        assert b("BR.CAS", B, missing, F) == 0 and b(*args) == answer
        assert b("BR.MGET", A, B) == [F, None]
        if command == "BR.APPLYV":
            # An unchanged slot root still authorizes new versions after handoff.
            current = b("BR.VERSION", A)[1]
            changed = b(command, 1, A, current, "SET", b"after", "ID", rid+b"new")
            assert changed == [1, [b("BR.VERSION", A)[1]]]
            assert b("BR.GET", A) == b"after"
        print("Mixed action cluster key positions, ASK, MOVED, stale token and receipt recovery passed")


if __name__ == "__main__":
    check()
