"""Fixed writes with bench-metrics and fault-injection. Pass --reuse for reuse-admission-ts."""
import argparse
from pathlib import Path
from tempfile import TemporaryDirectory
import urllib.request

from gate import blocked
from module import Client, valkey
from p36_shards import run, stopped
from regions import split
from stack import tikv
from v1_p1 import candidate

A, B, C = b"{demo}a", b"{demo}b", b"{demo}c"
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def tso_requests(pd):
    # This counts PD handler calls for the entire cluster. Never use it as a correctness oracle.
    with HTTP.open(f"http://{pd}/metrics", timeout=5) as response:
        for line in response:
            if line.startswith(b"pd_server_handle_tso_duration_seconds_count "):
                return int(float(line.split()[1]))
    raise AssertionError("Missing PD TSO handler counter")


def check_delta(c, before, **expected):
    after = c.stats()
    for name, value in expected.items():
        key = "bifrost_" + name
        delta = after[key] - before[key]
        assert delta == value, (name, delta, value)


def overwrite(pd, c, prefix, regions, reuse):
    assert c(prefix+"SET", A, "initial") == "OK"
    before = c.stats()
    start = tso_requests(pd)
    assert c(prefix+"SET", A, "new") == "OK"
    calls = tso_requests(pd) - start
    # Each frontend runs in its own idle process. Count one begin, two lock
    # batches, the fresh recovery check and TTL, plus admission and 2PC if needed.
    expected = 5 + int(not reuse) + int(regions == 2)
    check_delta(c, before, sdk_timestamp_requests=expected,
                txn_begin_calls=1, txn_lock_calls=1, txn_clock_calls=1,
                lock_retries=0, commit_unconfirmed=0, commit_1pc=int(regions == 1),
                commit_2pc=int(regions == 2), prewrite_responses=regions)
    assert c(prefix+"GET", A) == b"new"
    print(prefix+"SET", regions, "Region(s), SDK calls", expected, "PD TSO handler delta", calls)


def observe(reuse):
    with tikv() as pd, valkey(f"pd_endpoints={pd}") as module, candidate(pd) as rust, \
            Client(module) as plain, Client(rust) as resp:
        overwrite(pd, plain, "BR.", 1, reuse)
        overwrite(pd, resp, "", 1, reuse)
        separated = split(pd)
        overwrite(pd, plain, "BR.", 2, reuse)
        overwrite(pd, resp, "", 2, reuse)
        assert separated()


def races(path):
    with tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        assert c("BR.SET", A, "original") == "OK"
        run("export-shards", pd, path)

    # Three distinct stripes make the first MSET lock wait just after for_update_ts.
    # Import changes A's stripe, so this attempt must conflict and then retry.
    for point, command, retries in [
        ("admission_ts", ("BR.SET", A, "late"), 0),
        ("three_key_lock", ("BR.MSET", A, 1, B, 2, C, 3), 1),
    ]:
        with tikv() as pd, blocked(pd, point, command) as (gate, _, writer):
            run("import", pd, path)
            gate.resume()
            reply = writer.read()
            assert reply == "-ERR invalid Bifrost record", reply
            stats = writer.stats()
            assert stats["bifrost_lock_retries"] == retries
            assert stats["bifrost_txn_begin_calls"] == retries + 1
            assert stats["bifrost_txn_rollback_calls"] == retries + 1
            assert stats["bifrost_rollback_failed"] == stats["bifrost_txn_commit_calls"] == 0
            assert writer("BR.MGET", A, B, C) == [b"original", None, None]
            run("verify", pd, path)
            assert writer(*command) == "OK"  # A new request can enter the published generation.
            print(point, "rejected stale writer after", retries, "retries")

    with tikv() as pd, valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        with stopped("import_validated", "import", pd, path):
            before = c.stats()
            assert c("BR.SET", A, "late") == "-ERR invalid Bifrost record"
            check_delta(c, before, sdk_timestamp_requests=1,
                        txn_begin_calls=1, txn_rollback_calls=1, rollback_failed=0,
                        txn_lock_calls=0, txn_commit_calls=0)
        run("resume-import", pd, path)
        run("verify", pd, path)
        assert c("BR.GET", A) == b"original"
        print("Incomplete import rejected before locking, empty transaction rolled back")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--reuse", action="store_true")
    args = parser.parse_args()
    observe(args.reuse)
    if args.reuse:
        with TemporaryDirectory() as tmp:
            races(Path(tmp)/"snapshot")
