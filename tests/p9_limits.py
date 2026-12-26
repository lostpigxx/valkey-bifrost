"""Shared-stripe generations, version overflow and encoded mutation limits."""
from pathlib import Path
from struct import pack
from tempfile import TemporaryDirectory

from faults import same_lane
from gate import slot
from module import Client, valkey
from p5_restore import encode
from p6_revision import stripe
from p9_keys import A, B, F, put, read, run
from receipts import token
from restore import ctl
from stack import tikv


def limits(c, port):
    rid = token(300000)
    blob = bytes(1024*1024)
    assert c("BR.MSETNXID", rid, A, blob, B, blob, A, blob, B, blob).startswith("-ERR")
    assert c("BR.EXISTS", A, B) == 0
    assert c("BR.RESULT", A, rid, "WITHSTATUS") == [b"MISSING", None]
    assert c("BR.MSETNXID", rid, A, blob, B, blob) == 1
    assert c("BR.DEL", A, B) == 2
    assert c("BR.MSETNXID", rid, A, blob, B, blob) == 1
    assert c("BR.EXISTS", A, B) == 0
    long_name = A + b"z"*(4096-len(A))
    for i in range(0, 800, 16):
        pairs = [v for n in range(i, i+16) for v in (n, n)]
        assert c("BR.ZADD", A, *pairs) == 16
    put(c, long_name, "list")
    before = (read(c, A), read(c, long_name))
    for op, opts in (("BR.RENAME", ()), ("BR.COPY", ("REPLACE",))):
        cmd = (op, A, long_name, *opts, "ID", rid+b"big")
        assert c(*cmd).startswith("-ERR key or value too large")
        assert c("BR.RESULT", A, rid+b"big") is None
        assert before == (read(c, A), read(c, long_name))
    small = B + F
    assert c("BR.RENAME", A, small) == "OK"
    assert read(c, small) == before[0] and c("BR.EXISTS", A) == 0


def revision(pd, path):
    x, y = same_lane(1), same_lane(2)
    assert stripe(x) == stripe(y) == 0
    s = slot("restart")
    root, limit = pack(">BH", 1, s), 2**64-1
    path.write_bytes(encode({root: pack(">QQQB", 1, 1, 0, 2),
                             root+bytes(1): pack(">QQQ", 1, 1, limit-4)}, b"BFRST001"))
    ctl("import", pd, path)
    with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        rid = token()
        assert c("BR.RPUSH", x, F, F) == 2
        assert c("BR.SADD", y, "old") == 1
        cmd = ("BR.RENAME", x, y, "ID", rid)
        assert c(*cmd) == "OK"
        state = ctl(pd, s)
        assert state.endswith(f" revision={limit}") and c(*cmd) == "OK"
        assert c("BR.RESULT", x, rid, "WITHSTATUS") == [b"COMMITTED", "OK"]
        assert c("BR.DELID", rid+b"d", x, y).startswith("-ERR")
        assert c("BR.RENAME", y, x).startswith("-ERR")
        assert c("BR.RESULT", x, rid+b"d") is None
        assert c("BR.LRANGE", y, 0, -1) == [F, F] and c("BR.TYPE", x) == "none"
        assert ctl(pd, s) == state and ctl(pd, s, "check", 1, 1).endswith("retired=3")
        print("Same stripe at u64::MAX, receipt lookup and overflow checks passed")


if __name__ == "__main__":
    run(limits)
    with TemporaryDirectory(prefix="bifrost-p9-max-") as folder, tikv() as pd:
        revision(pd, Path(folder)/"base")
