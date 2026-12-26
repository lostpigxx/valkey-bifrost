"""Run a reproducible multi-key matrix on temporary Valkey and TiKV processes."""
import argparse
import binascii
import json
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from module import Client, ROOT, valkey
from stack import tikv

LOAD = ROOT / "target/perf/load"
# (layout, workload or GET percentage, clients, approximate operations)
CASES = [
    ("hot", "incr", 1, 2000),
    ("hot", "incr", 100, 3000),
    ("tag", "incr", 100, 3000),
    ("spread", "incr", 1, 2000),
    ("spread", "incr", 8, 10000),
    ("spread", "incr", 32, 20000),
    ("spread", "incr", 100, 30000),
    ("spread", "100", 100, 80000),
    ("spread", "90", 100, 60000),
    ("spread", "50", 100, 40000),
    ("spread", "0", 100, 30000),
]


def seed(port, keys, value):
    def put(part):
        with Client(port) as c:
            for key in part:
                assert c("BR.SET", key, value) == "OK"

    n = min(16, len(keys))
    with ThreadPoolExecutor(n) as pool:
        list(pool.map(put, [keys[i::n] for i in range(n)]))


def trial(ctrl, port, case, backend, index, scale, split=False):
    layout, op, clients, n = case
    prefix = "perf:{same}:" if layout == "tag" else "perf:"
    keys = [f"{prefix}{i:04d}" for i in range(1 if layout == "hot" else 1024)]
    slots = {binascii.crc_hqx(("same" if layout == "tag" else key).encode(), 0) % 16384
             for key in keys}
    assert len(slots) == (1024 if layout == "spread" else 1)
    counter = op in ("incr", "invalid")
    seed(port, keys, 0 if counter else "x" * 256)
    if op == "invalid":
        seed(port, keys[::5], "bad")
    before = ctrl.stats()
    count = max(1, round(n * scale / clients))
    p = subprocess.run([LOAD, str(port), str(clients), str(count), op],
                       input="\n".join(keys), text=True, stdout=subprocess.PIPE, check=True)
    result = json.loads(p.stdout)
    after = ctrl.stats()
    diff = {k.removeprefix("bifrost_"): v - before[k] for k, v in after.items()}
    assert diff["errors"] == result.get("expected_errors", 0), diff
    assert diff["timeouts"] == diff["rejected"] == 0, diff
    # The native driver issues a final GET for every counter after stopping its clock.
    assert diff["accepted"] == clients * count + (len(keys) if counter else 0), diff
    row = dict(backend=backend, run=index, layout=layout, keys=len(keys),
               slots=len(slots), op=op, clients=clients, **result)
    if "grouped" in diff:
        row["grouped"] = diff["grouped"]
    if "cross_batches" in diff:
        for k in ("cross_batches", "cross_keys", "cross_splits"):
            row[k] = diff[k]
        if "cross_isolated" in diff:
            row["cross_isolated"] = diff["cross_isolated"]
        if result.get("write") and backend != "memory" and op != "invalid":
            row["transactions"] = (result["write"]["n"] - diff["grouped"]
                                   - diff["cross_keys"] + diff["cross_batches"])
            assert 0 < row["transactions"] <= result["write"]["n"]
    if "read_snapshots" in diff and not counter:
        row["read_snapshots"] = diff["read_snapshots"]
        row["cache_hits"] = diff["cache_hits"]
        row["cache_loads"] = diff["cache_loads"]
    if "txn_commit_calls" in diff and "transactions" in row:
        committed = row["transactions"]
        assert diff["commit_1pc"] + diff["commit_2pc"] == committed, diff
        assert diff["txn_primary_calls"] == diff["commit_2pc"], diff
        assert diff["txn_stage_calls"] == diff["txn_commit_calls"] == committed, diff
        assert diff["txn_prewrite_calls"] == committed, diff
        assert diff["commit_unconfirmed"] == diff["unknown"] == diff["rollback_failed"] == 0, diff
        assert diff["reused_locks"] == 3 * (result["write"]["n"] - diff["grouped"]), diff
        if split:
            assert diff["commit_2pc"] == committed, diff
            assert diff["prewrite_responses"] >= 2 * committed, diff
        row["metrics"] = {k: v for k, v in diff.items() if k.startswith(
            ("txn_", "commit_", "prewrite_", "lock_", "cross_wait_", "lane_wait_",
             "cross_lock_", "cross_cold_", "rollback_", "reused_", "unknown",
             "read_lock_", "cross_relaxed", "lane_member_", "cross_member_"))
            and "_le_" not in k and not k.endswith("_p99_us")}
        if "txn_commit_le_inf" in diff:
            # Recompute the interval percentile. Never subtract two P99s.
            assert diff["lane_member_wait_calls"] == result["write"]["n"]
            assert diff["read_lock_points"] <= diff["read_lock_resolves"]
            assert after["bifrost_cross_waiting"] == after["bifrost_cross_oldest_us"] == 0
            row["stage_p99_us"] = {}
            for name in diff:
                if not name.endswith("_le_inf"):
                    continue
                prefix = name.removesuffix("_le_inf")
                total = diff[name]
                assert total == diff[prefix + "_calls"]
                limits = sorted((int(k.removeprefix(prefix + "_le_")[:-2]), v)
                                for k, v in diff.items()
                                if k.startswith(prefix + "_le_") and k.endswith("us"))
                counts = [0] + [n for _, n in limits] + [total]
                assert limits and counts == sorted(counts)
                if total:
                    row["stage_p99_us"][prefix] = next(
                        (us for us, n in limits if n >= total - total // 100), ">5000000")
    # Optional timing counters from an instrumented copy of the library.
    if diff.get("samples"):
        assert diff["samples"] == result["write"]["n"]
        row["write_us"] = {k[:-3]: round(v / diff["samples"] / 1000, 3)
                           for k, v in diff.items() if k.endswith("_ns")}
    print(json.dumps(row), flush=True)


def run(backend, cases, args):
    kind = "memory" if backend == "backend=memory" else "tikv"
    with valkey(backend, "cache_entries=0") as port, Client(port) as ctrl:
        assert ctrl("BR.SET", "warmup", 0) == "OK"
        for _ in range(50):
            assert isinstance(ctrl("BR.INCRBY", "warmup", 1), int)
        for i in range(args.rounds):
            for case in (cases if i % 2 == 0 else reversed(cases)):
                trial(ctrl, port, case, kind, i + 1, args.scale)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--scale", type=float, default=1.0)
    parser.add_argument("--hot-operations", type=int, default=3000,
                        help="100-client single-key increments per round before scaling")
    parser.add_argument("--writes-only", action="store_true")
    args = parser.parse_args()
    assert args.rounds > 0 and args.scale > 0 and args.hot_operations > 0
    LOAD.parent.mkdir(exist_ok=True, parents=True)
    subprocess.run(["rustc", "--edition=2021", "-O", Path(__file__).with_name("load.rs"),
                    "-o", LOAD], check=True)
    if args.writes_only:
        cases = [c for c in CASES if c[1] in ("incr", "0") and (c[0] == "hot" or c[2] == 100)]
    else:
        run("backend=memory", [("hot", "incr", 100, 100000),
                               ("spread", "100", 100, 100000)], args)
        cases = CASES
    cases = [(layout, op, n, args.hot_operations if layout == "hot" and n == 100 else count)
             for layout, op, n, count in cases]
    with tikv() as pd:
        run(f"pd_endpoints={pd}", cases, args)
