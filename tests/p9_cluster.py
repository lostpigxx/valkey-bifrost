"""Exercise actual Valkey Cluster command key positions and a controlled handoff."""
from contextlib import ExitStack
import subprocess

from cluster import cluster_ports, ctl, SLOT
from module import Client, PD, valkey
from p9_keys import A, B, F
from receipts import token
from stack import HOST, wait


def check():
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
        args = ("BR.MSETNXID", rid, A, "other", B, F)
        for cmd in [args, ("BR.DELID", rid, A, B), ("BR.RENAME", A, B, "ID", rid),
                    ("BR.COPY", A, B, "REPLACE"), ("BR.SLOTSCAN", A, 0, "COUNT", 1)]:
            assert b(*cmd).startswith(f"-MOVED {SLOT} "), cmd
        other = b"{else}z"
        for cmd in [("BR.DEL", A, other), ("BR.EXISTS", A, other), ("BR.DELID", rid, A, other),
                    ("BR.MSETNXID", rid, A, F, other, F), ("BR.MSETNX", A, 1, other, 2),
                    ("BR.RENAMENX", A, other), ("BR.RENAME", A, other), ("BR.COPY", A, other)]:
            assert a(*cmd).startswith("-CROSSSLOT"), cmd
        assert a(*args) == 1
        cursor, names = a("BR.SLOTSCAN", A, 0, "COUNT", 1)
        assert names == [A] and cursor != b"0"
        source, target = a("CLUSTER", "MYID"), b("CLUSTER", "MYID")
        assert b("CLUSTER", "SETSLOT", SLOT, "IMPORTING", source) == "OK"
        assert "owner=2 epoch=2" in ctl(1, 1, 2)
        assert a(*args).startswith("-FENCED")
        assert a("BR.SLOTSCAN", A, cursor).startswith("-FENCED")
        assert a("CLUSTER", "SETSLOT", SLOT, "MIGRATING", target) == "OK"
        assert a("BR.SLOTSCAN", A, cursor).startswith(f"-ASK {SLOT} ")
        assert b("ASKING") == "OK" and b("BR.SLOTSCAN", A, cursor).startswith("-STALECURSOR")
        for node in (b, a, c):
            assert node("CLUSTER", "SETSLOT", SLOT, "NODE", target) == "OK"
        wait(lambda: a("BR.SLOTSCAN", A, 0).startswith(f"-MOVED {SLOT} "))
        assert b("BR.SLOTSCAN", A, 0) == [b"0", [A, B]]
        assert b("BR.DELID", rid+b"d", A, B) == 2 and b(*args) == 1
        assert b("BR.EXISTS", A, B) == 0
        print("Whole-key cluster routing, ID key positions, ASK, MOVED, stale cursor and handoff passed")


if __name__ == "__main__":
    check()
