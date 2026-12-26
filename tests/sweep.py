"""Only expired data and receipts in the authorized slot may disappear."""
import subprocess

from module import Client, MODULE, valkey
from receipts import token
from regions import split
from stack import tikv, wait


def sweep(pd, owner=1):
    p = subprocess.run([MODULE.parent / "bifrost-ctl", pd, "903", "sweep", str(owner), "1"],
                       capture_output=True, text=True, timeout=20)
    if owner != 1:
        assert p.returncode and "FENCED" in p.stderr, p
    else:
        assert p.returncode == 0, p
    return p.stdout.strip()


def check(pd):
    separated = split(pd)
    with valkey(f"pd_endpoints={pd}", "cache_entries=32") as port, Client(port) as c:
        keys = [b"{demo}" + b"\x00"*i for i in range(20)]
        for k in keys:
            assert c("BR.SET", k, 1, "EX", 1) == "OK"
            assert c("BR.GET", k) == b"1"
        assert c("BR.SET", keys[0], 2, "EX", 60) == "OK"
        assert c("BR.SET", keys[1], b"") == "OK"
        short, long = token(600), token()
        assert c("BR.INCRBY", keys[0], 2, "ID", short) == 4
        assert c("BR.INCRBY", keys[0], 3, "ID", long) == 7
        wait(lambda: c("BR.GET", keys[-1]) is None)
        wait(lambda: str(c("BR.RESULT", keys[0], short)).startswith("-IDEXPIRED"))
        sweep(pd, 2)
        assert sweep(pd) == "slot=903 data_deleted=18 receipts_deleted=1"
        assert sweep(pd) == "slot=903 data_deleted=0 receipts_deleted=0"
        assert c("BR.GET", keys[0]) == b"7" and c("BR.GET", keys[1]) == b""
        assert c("BR.INCRBY", keys[0], 2, "ID", short).startswith("-IDEXPIRED")
        assert c("BR.RESULT", keys[0], long) == 7
        for key in keys[2:]:
            assert c("BR.GET", key) is None
            assert c("BR.INCRBY", key, 1) == 1
        assert separated()
        print("Sweep removed 18 expired records and one receipt, preserved renewals and permanent values")


if __name__ == "__main__":
    with tikv() as endpoint:
        check(endpoint)
