"""Bounded V1-P3 comparison. No external database or client retries."""
import argparse
from binascii import crc_hqx
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import gzip
import json
from math import ceil
from pathlib import Path
from random import Random
import shutil
import signal
import socket
import subprocess
import tempfile
from time import perf_counter_ns, sleep
import urllib.request

from module import Client, MODULE, encode, valkey
from regions import BOUNDARY, split
from replicas import business, cluster, replicated
from stack import wait
from v1_p1 import candidate

CLIENTS, RATE = 8, 500
KEYS = [f"v1p3:{k:04d}".encode() for k in range(256)]
STEP = 10**9 // RATE
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def check_space():
    if shutil.disk_usage(tempfile.gettempdir()).free < 40 << 30:
        raise RuntimeError("Less than 40 GiB free on temporary volume")


def layout(api, nodes):
    regions = business(api)
    assert len(regions) == 2 and replicated(regions, nodes, len(nodes)), regions
    left, right = sorted(regions, key=lambda r: r["start_key"])
    assert left["end_key"].upper() == right["start_key"].upper() == BOUNDARY
    # The shared business() filter stops at 0440, but SET also writes 08 watermarks.
    assert not right["end_key"] or right["end_key"].upper() >= "0840", right
    return [(r["id"], r["leader"]["store_id"], r["start_key"], r["end_key"])
            for r in (left, right)]


def settle(api, nodes):
    # PD may still be creating system key ranges outside the measured split.
    previous = layout(api, nodes)
    print("initial layout", previous, flush=True)
    stable = 0
    for _ in range(30):
        sleep(1)
        current = layout(api, nodes)
        if current != previous:
            print("layout changed before measurement", current, flush=True)
            previous, stable = current, 0
        else:
            stable += 1
            if stable >= 6:
                return current
    raise TimeoutError("Region layout did not settle")


def grpc(proc):
    addr = next(arg.split("=")[1] for arg in proc.args if arg.startswith("--status-addr="))
    with HTTP.open(f"http://{addr}/metrics", timeout=5) as response:
        values = [int(line.split()[-1]) for line in response
                  if line.startswith(b"tikv_grpc_resource_group_total{")]
    # A follower that has never served client traffic may omit the series.
    return sum(values)


def resources(processes):
    pids = [p.pid for p in processes]
    lines = subprocess.check_output(
        ["ps", "-p", ",".join(map(str, pids)), "-o", "pid=,time=,rss="],
        text=True, timeout=5).splitlines()
    stats = {}
    for line in lines:
        pid, clock, rss = line.split()
        seconds = 0
        for part in clock.split(":"):
            seconds = 60 * seconds + float(part)
        stats[int(pid)] = (seconds, int(rss))
    assert sorted(stats) == sorted(pids)
    return perf_counter_ns(), stats


def distribution(ns):
    x = sorted(ns)
    return dict(mean=sum(x) / len(x) / 1e6, **{
        f"p{p}": x[ceil(p * len(x) / 100) - 1] / 1e6 for p in (50, 95, 99)})


def phases(first, last, n):
    delta = {k.removeprefix("bifrost_"): v - first[k] for k, v in last.items()
             if not k.endswith("_p99_us") and "_le_" not in k}
    writes = n // 10
    assert delta["execute_read_calls"] == n - writes
    assert delta["execute_write_calls"] == delta["lane_member_wait_calls"] == writes
    commits = delta["commit_2pc"]
    assert 0 < commits <= writes
    assert delta["txn_commit_calls"] == delta["txn_primary_calls"] == commits
    assert delta["prewrite_responses"] == 2 * commits
    assert all(delta.get(k, 0) == 0 for k in (
        "commit_1pc", "commit_unconfirmed", "rollback_failed", "lock_exhausted",
        "unknown", "errors", "timeouts", "rejected", "cache_hits")), delta
    assert last["bifrost_cross_waiting"] == 0
    return delta


def prepare(c, prefix, worker, index, count):
    # Disjoint, uniformly sampled key sets permit exact online and final checks.
    keys = KEYS[worker::CLIENTS]
    rng = Random(1000 * index + worker)
    expected = {}
    for key in keys:
        value = key.ljust(256, b".")
        assert c(prefix + "SET", key, value) == "OK"
        expected[key] = value
    for key in keys:
        assert c(prefix + "GET", key) == expected[key]
    plan = []
    for offset in range(0, count // CLIENTS, 10):
        write_at = rng.randrange(10)
        for j in range(10):
            key = rng.choice(keys)
            seq = (offset + j) * CLIENTS + worker
            if j == write_at:
                value = (key + b"/" + str(seq).encode()).ljust(256, b".")
                expected[key] = value
                plan.append((seq, True, encode(prefix + "SET", key, value), "OK"))
            else:
                plan.append((seq, False, encode(prefix + "GET", key), expected[key]))
    return plan, expected


def issue(c, plan, origin):
    samples = []
    for seq, write, request, expected in plan:
        due = origin + seq * STEP
        left = due - perf_counter_ns()
        if left > 0:
            sleep(left / 1e9)
        sent = perf_counter_ns()
        c.conn.sendall(request)
        reply = c.read()
        done = perf_counter_ns()
        assert reply == expected, (seq, reply, expected)
        samples.append((seq, write, sent - due, done - sent))
    return samples


def verify(c, prefix, expected):
    for key, value in expected.items():
        assert c(prefix + "GET", key) == value, key


def trial(out, mode, index, count, endpoint, nodes, api=None, expected_layout=None):
    check_space()
    port, front = endpoint
    prefix = "BR." if mode == "module" else ""
    label = f"{mode}-{len(nodes)}-{index}"
    stores = list(nodes.values())
    with ExitStack() as stack, ThreadPoolExecutor(CLIENTS) as pool:
        clients = [stack.enter_context(Client(port)) for _ in range(CLIENTS)]
        for c in clients:
            c.conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        plans = list(pool.map(lambda i: prepare(clients[i], prefix, i, index, count), range(CLIENTS)))
        topology = layout(api, nodes) if nodes else []
        if nodes:
            assert topology == expected_layout, (expected_layout, topology)
        before = clients[0].stats() if nodes else {}
        rpc = [grpc(proc) for proc in stores]
        t0, cpu = resources([front, *stores])
        origin = perf_counter_ns() + 50_000_000
        jobs = [pool.submit(issue, c, plan, origin) for c, (plan, _) in zip(clients, plans)]
        samples = [s for job in jobs for s in job.result()]
        t1, usage = resources([front, *stores])
        calls = [grpc(p) - start for p, start in zip(stores, rpc)]
        stats = phases(before, clients[0].stats(), count) if nodes else {}
        if nodes:
            final = layout(api, nodes)
            assert topology == final, (topology, final)
            assert sum(calls) > 0 and min(calls) >= 0, calls
        checks = [pool.submit(verify, c, prefix, expected) for c, (_, expected) in zip(clients, plans)]
        for check in checks:
            check.result()

    assert len(samples) == count and sum(s[1] for s in samples) == count // 10
    ns = max(count * STEP, max(seq * STEP + lag + rtt for seq, _, lag, rtt in samples))
    row = dict(mode=mode, replicas=len(nodes), trial=index, count=count, errors=0,
               seconds=ns / 1e9, ops_s=count * 1e9 / ns, regions=topology,
               grpc=calls, counters=stats)
    for kind, group in (("front", [front]), ("tikv", stores)):
        row[kind] = dict(cpu_pct=sum(usage[p.pid][0] - cpu[p.pid][0] for p in group)
                         * 1e11 / (t1 - t0),
                         rss_mib=sum(usage[p.pid][1] for p in group) / 1024)
    for write, kind in ((False, "read"), (True, "write")):
        group = [(lag, rtt) for _, is_write, lag, rtt in samples if is_write == write]
        row[kind] = dict(n=len(group), lag_ms=distribution(lag for lag, _ in group),
                         rtt_ms=distribution(rtt for _, rtt in group),
                         total_ms=distribution(lag + rtt for lag, rtt in group))
        if nodes:
            core = stats[f"execute_{kind}_ns"] / len(group) / 1e6
            row[kind].update(core_ms=core, outside_ms=row[kind]["rtt_ms"]["mean"] - core)
    with gzip.open(out / f"{label}.json.gz", "wt") as stream:
        json.dump(sorted(samples), stream)
    with (out / "trials.jsonl").open("a") as stream:
        print(json.dumps(row), file=stream)
    print(label, f"{row['ops_s']:.1f} ops/s",
          "read/write RTT p99 ms", *(round(row[k]["rtt_ms"]["p99"], 3)
                                     for k in ("read", "write")),
          "gRPC", sum(calls), flush=True)


def run(out, smoke):
    count, rounds = (400, 1) if smoke else (4000, 3)
    assert count % (CLIENTS * 10) == 0
    assert len({crc_hqx(k, 0) % 16384 for k in KEYS}) == len(KEYS)
    with valkey("backend=memory", with_process=True) as native:
        for index in range(1, rounds + 1):
            trial(out, "native", index, count, native, {})
    for voters in (1, 3):
        check_space()
        print("starting TiKV voters", voters, flush=True)
        with cluster(voters) as (pd, api, nodes):
            wait(lambda: replicated(business(api), nodes, voters), timeout=100)
            separated = split(pd, replicas=voters)
            wait(lambda: separated() and len(business(api)) == 2
                 and replicated(business(api), nodes, voters), timeout=60)
            topology = settle(api, nodes)
            with valkey(f"pd_endpoints={pd}", "cache_entries=0", with_process=True) as module, \
                    candidate(pd, with_process=True) as rust:
                pair = [("module", module), ("resp", rust)]
                for index in range(1, rounds + 1):
                    for mode, endpoint in pair:
                        trial(out, mode, index, count, endpoint, nodes, api, topology)
                    pair.reverse()


def expire(*_):
    raise TimeoutError("P3 measurement exceeded eight minutes")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true", help="one short layout check per path")
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError("P3 requires Python assertions")
    check_space()
    folder = Path(tempfile.mkdtemp(prefix="v1-p3-", dir=MODULE.parent.parent))
    print("results", folder, flush=True)
    signal.signal(signal.SIGALRM, expire)
    signal.alarm(480)
    try:
        run(folder, args.smoke)
    finally:
        signal.alarm(0)
    print("complete", folder)
