"""Regression for the P6 crash-followed-by-write observation."""
from gate import blocked, crash
from module import Client, valkey
from p4_commit import check
from p6_faults import prepare
from p6_set import A, B, F
from receipts import token
from regions import split
from restore import ctl
from stack import tikv


def immediate(pd):
    separated = split(pd)
    with valkey(f"pd_endpoints={pd}", "timeout_ms=45000") as port, Client(port) as c:
        c.conn.settimeout(55)
        rid = token(180000)
        assert c("BR.SADD", A, F) == 1 and c("BR.SADD", B, "keep") == 1
        with blocked(pd, "staged", ("BR.SMOVE", A, B, F, "ID", rid)) as (_, proc, _):
            crash(proc)
            # One separate request sent immediately, allowing time to resolve
            # the abandoned locks. Never replay either operation.
            reply = c("BR.SADD", A, "after")
            assert reply == 1, (reply, c.stats(), c("BR.SMEMBERS", A))
        assert c("BR.RESULT", A, rid) is None
        assert set(c("BR.SMEMBERS", A)) == {F, b"after"}
        assert c("BR.SMEMBERS", B) == [b"keep"]
        assert ctl(pd, 903).endswith(" revision=3")
        assert separated()
        print("Immediate independent SADD after writer crash passed", flush=True)


if __name__ == "__main__":
    with tikv() as endpoint:
        immediate(endpoint)
    with tikv() as endpoint:
        check(endpoint, prepare, "p6")
