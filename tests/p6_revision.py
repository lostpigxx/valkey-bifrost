"""At the final stripe revision, retries can still read durable receipts."""
from pathlib import Path
from struct import pack
from tempfile import TemporaryDirectory

from module import Client, valkey
from p5_restore import encode
from p6_set import A, B, F
from receipts import token
from restore import ctl
from stack import tikv


def stripe(name):
    value = 0xc5
    for b in name:
        value = ((value ^ b) * 0x93) & 255
    return value


def check(pd, path):
    root = pack(">BH", 1, 903)
    limit = 2**64-1
    assert stripe(A) != stripe(B)
    path.write_bytes(encode({root: pack(">QQQB", 1, 1, 0, 2),
                             root+bytes([stripe(A)]): pack(">QQQ", 1, 1, limit-1)},
                            b"BFRST001"))
    ctl("import", pd, path)
    with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        rid = token(120000)
        command = ("BR.SMOVE", A, B, F, "ID", rid)
        assert c(*command) == 0
        assert c("BR.RESULT", A, rid) == 0
        replay = c(*command)
        assert replay == 0, replay
        assert c("BR.SMOVE", A, B, "other", "ID", rid).startswith("-IDCONFLICT")
        assert c("BR.HINCRBY", A, F, 0, "ID", rid).startswith("-IDCONFLICT")
        assert c("BR.INCRBY", A, 0, "ID", rid).startswith("-IDCONFLICT")
        assert c("BR.HDEL", A, F) == 0
        assert c("BR.SREM", A, F) == 0
        assert c("BR.SADD", A, F).startswith("-ERR")
        assert c("BR.TYPE", A) == "none" and c("BR.RESULT", A, rid) == 0
        assert ctl(pd, 903).endswith(f" revision={limit}")
        print("Set receipt and no-op at u64::MAX preserved, fresh mutation rejected")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="bifrost-limit-") as folder, tikv() as pd:
        check(pd, Path(folder)/"base")
