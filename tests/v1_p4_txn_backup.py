"""P4.1: fixed TxnKV BR probes, only on private clusters created here.

Build resp-prototype. Add fault-injection for --fault. See docs/p4-txn-backup.md.
"""
import argparse
from pathlib import Path
import shutil
import struct
import subprocess
from tempfile import TemporaryDirectory

from gate import blocked, crash
from module import Client, valkey
from p36_shards import run, stopped
from receipts import token
from regions import split
from stack import restartable_tikv, tikv, wait
from v1_p1 import CTL, candidate


X = b"{p41}counter"
TTL = b"{p41}ttl"
GONE = b"{p41}gone"
EXPIRED = b"{p41}expired"
MOVED = b"{demo}moved"
BINARY = bytes(range(256)) + b"\r\n"


def br_command(action, pd, folder, log):
    return ["br", action, "txn", "--pd", pd, "--storage", "local://" + str(folder),
            "--log-file", str(log), "--send-credentials-to-tikv=false"]


def br(action, pd, folder, label):
    log = folder.parent / (label + ".log")
    result = subprocess.run(br_command(action, pd, folder, log), capture_output=True,
                            text=True, timeout=45)
    if result.returncode:
        tail = log.read_text()[-3000:] if log.exists() else ""
        raise AssertionError((label, result.stdout[-1000:], result.stderr[-1000:], tail))
    summary = [line for line in log.read_text().splitlines()
               if f"Txn {action.title()} success summary" in line]
    assert summary, label
    print(label, summary[-1])


def status(pd):
    return dict(item.split("=", 1) for item in run("recovery-status", pd).split())


def version(c, key):
    encoded = c("BR.GETV", key)[1]
    raw = bytes.fromhex(encoded.decode())
    assert raw[:2] == b"V1" and raw[51:-4] == key
    # cluster, restore incarnation, owner, epoch, key revision, expiry
    return encoded, struct.unpack(">6Q", raw[2:50])


def populate(pd, rid):
    with candidate(pd) as port, Client(port) as c:
        assert c("SET", TTL, BINARY, "PX", 600000) == "OK"
        assert c("SET", EXPIRED, "short", "PX", 100) == "OK"
        assert c("SET", GONE, "remove") == "OK" and c("DEL", GONE) == 1
        assert c("SET", MOVED, "kept") == "OK"
        wait(lambda: c("PTTL", EXPIRED) == -2)
    with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        assert c("BR.INCRBY", X, 42, "ID", rid) == 42
        assert c("BR.HSET", "hash", "field", BINARY) == 1
        assert c("BR.SADD", "set", "b", "a") == 2
        assert c("BR.ZADD", "zset", 2, "b", 1, "a") == 2
        assert c("BR.RPUSH", "list", "a", "b", "a") == 3
        assert c("BR.HSET", "{demo}retired", "f", "v") == 1
        assert c("BR.DEL", "{demo}retired") == 1
        versions = {k: version(c, k) for k in (X, TTL, GONE)}
        assert all(fields[1] == 0 and fields[4] > 0 for _, fields in versions.values())
    assert "owner=2 epoch=2" in run(pd, 903, 1, 1, 2)
    assert run(pd, 903, "check", 2, 2).endswith("retired=1")
    return versions


def verify(pd, logical, count):
    assert run("verify", pd, logical) == f"verified target records={count}"


def inspect(pd, rid, versions, native):
    state = status(pd)
    assert state["state"] == "ready"
    assert (int(state["incarnation"]) == 0) == native
    audit = run(pd, 903, "check", 2, 2)
    assert audit.endswith("retired=1" if native else "retired=0"), audit
    print("restored", state, audit)
    with candidate(pd) as port, Client(port) as c:
        assert c("GET", TTL) == BINARY and 0 < c("PTTL", TTL) < 600000
        assert c("GET", X) == b"42"
        for key in (GONE, EXPIRED):
            assert c("GET", key) is None and c("PTTL", key) == -2
        assert c("GET", MOVED).startswith("-FENCED")
        assert c("SET", MOVED, "late").startswith("-FENCED")
    with valkey(f"pd_endpoints={pd}", "owner=2", "epoch=2") as port, Client(port) as c:
        assert c("BR.GET", MOVED) == b"kept" and c("BR.GET", "{demo}retired") is None
    with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        assert c("BR.HGET", "hash", "field") == BINARY
        assert sorted(c("BR.SMEMBERS", "set")) == [b"a", b"b"]
        assert c("BR.ZRANGE", "zset", 0, -1, "WITHSCORES") == [b"a", b"1", b"b", b"2"]
        assert c("BR.LRANGE", "list", 0, -1) == [b"a", b"b", b"a"]
        assert c("BR.RESULT", X, rid, "WITHSTATUS") == [b"COMMITTED", 42]
        assert c("BR.INCRBY", X, 42, "ID", rid) == 42 and c("BR.GET", X) == b"42"
        for key, (old_token, old) in versions.items():
            current_token, new = version(c, key)
            assert new[0] == int(state["cluster"]) != old[0]
            assert new[1] == int(state["incarnation"]) and new[2:4] == old[2:4]
            assert new[4] == (old[4] if native else 0) and new[5] == old[5]
            assert c("BR.CAS", key, old_token, "stale") == 0
            assert version(c, key)[0] == current_token
            print(key, "revision", old[4], "->", new[4], "deadline", new[5], "old CAS refused")
    print("five types, deletion, expiry, receipt replay and slot fencing passed")


def incomplete(root, logical, backup):
    # Withhold one SST only in a separate copy. Never retry or reuse this target.
    missing = next(backup.rglob("*_default.sst"))
    damaged = root / "incomplete"
    shutil.copytree(backup, damaged, ignore=shutil.ignore_patterns(missing.name))
    assert not (damaged / missing.relative_to(backup)).exists()
    log = root / "incomplete.log"
    node = root / "tikv.log"

    def missing_file_seen():
        return any(missing.name in line and "CannotReadExternalStorage" in line
                   for line in node.read_text().splitlines())

    with restartable_tikv() as (pd, start), start(log_file=node):
        # The importer reports missing files on TiKV before BR finishes retrying.
        with subprocess.Popen(br_command("restore", pd, damaged, log)) as proc:
            try:
                wait(missing_file_seen, timeout=20)
            finally:
                if proc.poll() is None:
                    crash(proc)
        assert proc.returncode != 0
        check = subprocess.run([CTL, "verify", pd, logical], capture_output=True,
                               text=True, timeout=15)
        assert check.returncode == 1 and ("differs" in check.stderr or "invalid" in check.stderr)
        print("TiKV CannotReadExternalStorage", missing.name, "BR exit", proc.returncode,
              "verify", check.stderr.strip(), status(pd), run(pd, 903))
        with candidate(pd) as port, Client(port) as c:
            read = c("GET", X)
            write = c("SET", "unrelated", "probe")
            print("disposable failed target GET", read, "SET", write)
            if write == "OK":
                assert c("GET", "unrelated") == b"probe"
                print("UNSAFE: incomplete native target accepted a new write")


def interruptions(root, logical, backup, count, seeded_id):
    # Intentionally violate the offline precondition on disposable targets only.
    # The admission gate is before locking; no keys have been written yet.
    for label, image in [("logical", None), ("native", backup), ("seeded", root / "seeded")]:
        rid = token(600000)
        with tikv() as pd, blocked(pd, "locking", ("BR.INCRBY", X, 9, "ID", rid)) as pending:
            gate, _, socket = pending
            assert status(pd)["incarnation"] == "0"
            if image:
                br("restore", pd, image, label + "-overlap")
            else:
                with stopped("import_part", "import", pd, logical):
                    assert status(pd)["state"] == "isolated"
                assert status(pd)["state"] == "isolated"
                with candidate(pd) as port, Client(port) as c:
                    for args in [("GET", X), ("SET", "unrelated", "probe")]:
                        assert c(*args).startswith("-ERR")
                print("stopped logical import isolated; GET and SET rejected")
                assert run("resume-import", pd, logical) == f"restored records={count}"
            verify(pd, logical, count)
            restored = status(pd)
            print(label, "before delayed write", restored)
            if label == "seeded":
                assert restored["incarnation"] == seeded_id != "0"
            gate.resume()
            reply = socket.read()
            with valkey(f"pd_endpoints={pd}") as port, Client(port) as peer:
                value = peer("BR.GET", X)
                receipt = peer("BR.RESULT", X, rid, "WITHSTATUS")
            print(label, "delayed write", reply, "value", value, "receipt", receipt)
            if image and reply == 51:
                assert value == b"51" and receipt == [b"COMMITTED", 51]
                run("verify", pd, logical, reject="differs")
                print("UNSAFE: pre-restore write committed across native restore")
            else:
                assert reply == "-ERR invalid Bifrost record" and value == b"42"
                assert receipt == [b"MISSING", None]
                verify(pd, logical, count)
    incomplete(root, logical, backup)


def exercise(root, fault):
    logical, backup = root / "logical", root / "txn"
    rid = token(3600000)
    with tikv() as pd:
        separated = split(pd)
        versions = populate(pd, rid)
        # No front end remains connected while the two backups are taken.
        exported = run("export-shards", pd, logical)
        count = int(exported.split("=")[-1])
        assert count > 0 and run("verify", logical) == f"verified file records={count}"
        br("backup", pd, backup, "source")
        verify(pd, logical, count)
        assert separated() and (backup / "backupmeta").is_file()
        print("source", status(pd), exported, "SSTs", len(list(backup.rglob("*.sst"))))
    seeded_id = None
    for native in (False, True):
        label = "native" if native else "logical"
        with tikv() as pd:
            print(label, "empty target", status(pd))
            if native:
                br("restore", pd, backup, label)
            else:
                assert run("import", pd, logical) == f"restored records={count}"
            verify(pd, logical, count)
            inspect(pd, rid, versions, native)
            verify(pd, logical, count)
            print(label, "full logical comparison passed before and after client checks")
            if fault and not native:
                # Same portable records, now with a real nonzero 08 from logical import.
                seeded_id = status(pd)["incarnation"]
                br("backup", pd, root / "seeded", "seeded-source")
                verify(pd, logical, count)
            with candidate(pd) as port, Client(port) as c:
                assert c("SET", TTL, "fresh", "EX", 60) == "OK"
            with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
                assert c("BR.GET", TTL) == b"fresh" and 0 < c("BR.PTTL", TTL) <= 60000
            print(label, "new standard SET EX confirmed by module")
    if fault:
        interruptions(root, logical, backup, count, seeded_id)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("P4.1 requires Python assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--fault", action="store_true")
    args = parser.parse_args()
    for command in ("pd-server", "tikv-server", "br"):
        result = subprocess.check_output([command, "--version"], text=True, timeout=12)
        release = next(line for line in result.splitlines() if "Release Version:" in line)
        assert release.split()[-1].lstrip("v") == "8.5.2", release
        print(command, release)
    with TemporaryDirectory(prefix="bifrost-p41-") as tmp:
        exercise(Path(tmp).resolve(), args.fault)
