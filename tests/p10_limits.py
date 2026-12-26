"""Shared-stripe rollback on second revision overflow."""
from pathlib import Path
from struct import pack
from tempfile import TemporaryDirectory

from faults import same_lane
from gate import slot
from module import Client, valkey
from p5_restore import encode
from p6_revision import stripe
from p9_keys import F
from p10_version import version
from receipts import token
from restore import ctl
from stack import tikv


def revision(pd, path):
    x, y = same_lane(1), same_lane(2)
    assert stripe(x) == stripe(y) == 0
    s = slot("restart")
    root, limit = pack(">BH", 1, s), 2**64-1
    path.write_bytes(encode({root: pack(">QQQB", 1, 1, 0, 2),
                             root+bytes(1): pack(">QQQ", 1, 1, limit-3)}, b"BFRST001"))
    ctl("import", pd, path)
    with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        rid = token()
        assert c("BR.MSET", x, "x", y, "y") == "OK"
        vx, vy = version(c, x), version(c, y)
        assert c("BR.MCAS", 2, x, vx, F, y, vy, F, "ID", rid).startswith("-ERR")
        assert c("BR.MGETV", x, y) == [[b"x", vx], [b"y", vy]]
        assert c("BR.RESULT", x, rid, "WITHSTATUS") == [b"MISSING", None]
        cmd = ("BR.CAS", x, vx, F, "ID", rid)
        assert c(*cmd) == 1
        state = ctl(pd, s)
        assert state.endswith(f" revision={limit}") and c(*cmd) == 1
        assert c("BR.CASDEL", y, vy).startswith("-ERR")
        assert c("BR.CASDEL", x, vx, "ID", rid+b"2").startswith("-ERR")
        assert c("BR.CASDEL", x, vx) == 0 and c("BR.RESULT", x, rid+b"2") is None
        assert ctl(pd, s) == state and c("BR.MGET", x, y) == [F, b"y"]
        print("Shared stripe overflow and result recovery passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-p10-max-") as folder, tikv() as pd:
        revision(pd, Path(folder)/"base")
