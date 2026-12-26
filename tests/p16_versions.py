"""Returned versions belong to this mutation, even after a later writer commits."""
from pathlib import Path
from tempfile import TemporaryDirectory
import zlib

from faults import same_lane
from module import Client, valkey
from p5_restore import encode, decode
from p9_keys import A, B, F, put, run
from p10_cas import race
from p10_version import version
from receipts import token
from regions import split
from restore import ctl
from stack import tikv


def exercise(c, port):
    for proto in (2, 3):
        assert c("HELLO", proto)
        keys = [same_lane(i) for i in range(1, 13)]
        c("BR.DEL", *keys)
        vs = [version(c, k) for k in keys]
        groups = [v for k, t in zip(keys, vs) for v in (k, t, "PX", 600000, F)]
        rid = token(900000)+bytes([proto])
        cmd = ("BR.APPLYV", 12, *groups, "ID", rid)
        assert len(cmd) == 64 and c("COMMAND", "GETKEYS", *cmd) == keys
        answers = race(port, lambda peer, _: peer(*cmd), 6)
        expected = [1, [version(c, k) for k in keys]]
        assert answers == [expected]*6, answers
        assert c("BR.RESULT", keys[0], rid, "WITHSTATUS") == [b"COMMITTED", expected]
        assert c(*cmd[:-1], rid+b"no") == [0, []]
        assert c("BR.RESULT", keys[0], rid+b"no") == [0, []]
        assert c("BR.SET", keys[-1], "later") == "OK"
        assert c(*cmd) == expected and expected[1][-1] != version(c, keys[-1])
        assert c("BR.APPLYV", 1, keys[0], vs[0], "SET", F, "ID", rid).startswith("-IDCONFLICT")
        assert c("BR.APPLYV", 13, *groups).startswith("-ERR")
        assert c("BR.APPLYV", 2, keys[0], vs[0], "DEL", A, version(c), "CHECK").startswith("-CROSSSLOT")
        assert c("BR.APPLYV", 1, keys[0], vs[0], "CHECK").startswith("-ERR")
        put(c, A, "hash")
        put(c, B, "list")
        x, y = version(c), version(c, B)
        cmd = ("BR.APPLYV", 2, A, x, "PEXPIRE", 200000, B, y, "CHECK", "ID", rid+b"h")
        first = c(*cmd)
        assert first == [1, [version(c), y]]
        assert c("BR.APPLY", *cmd[1:]).startswith("-IDCONFLICT")
        assert c("BR.APPLYV", 2, A, first[1][0], "PERSIST", B, y, "DEL") == [
            1, [version(c), version(c, B)]]
        assert c(*cmd) == first
    assert c("HELLO", 2)


def restore(path):
    magic = b"BFRST008"
    rid = token(900000)
    with tikv() as pd:
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            cmd = ("BR.APPLYV", 2, A, version(c), "SET", F, B, version(c, B), "CHECK", "ID", rid)
            saved = c(*cmd)
            assert saved == [1, [version(c), version(c, B)]]
            assert c(*cmd[:-1], rid+b"c") == [0, []]
        ctl("export", pd, path)
        rows = decode(path.read_bytes(), magic)
    with tikv() as pd:
        separated = split(pd)
        k, v = next((k, v) for k, v in rows.items() if k[0] == 3 and v[15] == 1)
        assert v[16:18] == bytes([255, 250])
        broken = path.with_suffix(".invalid")
        for src in (v[:-5], v[:18]+b"\xff\xff"+v[20:-4], v[:-4].replace(saved[1][0], cmd[3], 1),
                    v[:-4].replace(b"BR.APPLYV", b"BR.APPLYX"), v[:-4]+b"x",
                    v[:7]+b"\x03"+v[8:-4], v[:15]+b"\x00"+v[16:-4]):
            broken.write_bytes(encode({**rows, k: src+zlib.crc32(src).to_bytes(4, "big")}, magic))
            ctl("import", pd, broken, reject="invalid Bifrost record")
        broken.write_bytes(encode(rows, b"BFRST007"))
        ctl("verify", broken, reject="invalid Bifrost record")
        ctl("import", pd, path)
        with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
            assert c(*cmd) == saved and c("BR.RESULT", A, rid+b"c") == [0, []]
            assert c("BR.CASDEL", A, saved[1][0]) == 0 and c("BR.GET", A) == F
        ctl("verify", pd, path)
        assert separated()
    print("Eight damaged archives rejected, historical versions restored but stale")


if __name__ == "__main__":
    run(exercise)
    with TemporaryDirectory(prefix="p16-versions-") as tmp:
        restore(Path(tmp)/"backup")
