"""Null pop receipt at the stripe revision ceiling. Query and replay still work."""
from pathlib import Path
from struct import pack
from tempfile import TemporaryDirectory

from module import Client, valkey
from p5_restore import encode
from p6_revision import stripe
from p8_list import A, F
from receipts import token
from restore import ctl
from stack import tikv


def check(pd, path):
    root, limit = pack(">BH", 1, 903), 2**64-1
    path.write_bytes(encode({root: pack(">QQQB", 1, 1, 0, 2),
                             root+bytes([stripe(A)]): pack(">QQQ", 1, 1, limit-1)}, b"BFRST001"))
    ctl("import", pd, path)
    with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        rid = token(120000)
        cmd = ("BR.LPOP", A, "ID", rid)
        assert c("BR.LPOP", A) is None
        assert ctl(pd, 903).endswith(f" revision={limit-1}")
        assert c(*cmd) is None
        state = ctl(pd, 903)
        assert state.endswith(f" revision={limit}")
        assert c(*cmd) is None
        assert c("BR.RESULT", A, rid, "WITHSTATUS") == [b"COMMITTED", None]
        assert c("BR.RPOP", A, "ID", rid).startswith("-IDCONFLICT")
        assert c("BR.LPUSHID", A, rid+b"1", F).startswith("-ERR")
        assert c("BR.LPOP", A, "ID", rid+b"2").startswith("-ERR")
        for suffix in (b"1", b"2"):
            assert c("BR.RESULT", A, rid+suffix, "WITHSTATUS") == [b"MISSING", None]
        assert c("BR.TYPE", A) == "none" and ctl(pd, 903) == state
        assert ctl(pd, 903, "check", 1, 1).endswith("retired=0")
        print("List receipt-only revision and recovery at u64::MAX passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-list-limit-") as folder, tikv() as endpoint:
        check(endpoint, Path(folder)/"base")
