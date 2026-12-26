"""A first ID-only change consumes a revision even if the score is unchanged."""
from pathlib import Path
from struct import pack
from tempfile import TemporaryDirectory

from module import Client, valkey
from p5_restore import encode
from p6_revision import stripe
from p6_set import A, F
from receipts import token
from restore import ctl
from stack import tikv


def check(pd, path):
    root, limit = pack(">BH", 1, 903), 2**64-1
    path.write_bytes(encode({root: pack(">QQQB", 1, 1, 0, 2),
                             root+bytes([stripe(A)]): pack(">QQQ", 1, 1, limit-2)}, b"BFRST001"))
    ctl("import", pd, path)
    with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        rid = token(120000)
        assert c("BR.ZADD", A, 1, F) == 1
        assert c("BR.ZINCRBY", A, 0, F) == b"1"
        assert ctl(pd, 903).endswith(f" revision={limit-1}")
        cmd = ("BR.ZINCRBY", A, "-0", F, "ID", rid)
        assert c(*cmd) == b"1"
        state = ctl(pd, 903)
        assert state.endswith(f" revision={limit}"), state
        assert c(*cmd) == c("BR.RESULT", A, rid) == b"1"
        assert c("BR.ZINCRBY", A, 1, F, "ID", rid).startswith("-IDCONFLICT")
        for delta in (0, 1):
            fresh = rid+str(delta).encode()
            assert c("BR.ZINCRBY", A, delta, F, "ID", fresh).startswith("-ERR")
            assert c("BR.RESULT", A, fresh) is None
        assert c("BR.ZSCORE", A, F) == b"1" and ctl(pd, 903) == state
        assert ctl(pd, 903, "check", 1, 1).endswith("retired=0")
        print("ZSet receipt-only revision and recovery at u64::MAX passed")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-zlimit-") as folder, tikv() as endpoint:
        check(endpoint, Path(folder)/"base")
