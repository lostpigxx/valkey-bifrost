"""Three real TiKV voters on loopback, plus a data leader loss after the trials."""
import argparse
from contextlib import ExitStack, contextmanager
import json
from pathlib import Path
import subprocess

import matrix
import module
from compare import CASES
from regions import BOUNDARY, local_api, split
from stack import HOST, healthy, ports, server, tikv_server, wait


@contextmanager
def cluster(voters=3):
    assert voters in (1, 3)
    pd, peer, *stores = ports(2 + 2 * voters)
    addr = f"{HOST}:{pd}"
    with ExitStack() as stack:
        process = stack.enter_context(server([
            "pd-server", f"--client-urls=http://{addr}", f"--peer-urls=http://{HOST}:{peer}",
            "--data-dir=data", "--log-level=warn"]))
        api = local_api(addr)
        wait(lambda: healthy(f"http://{addr}/pd/api/v1/health"), process)
        if voters == 3:
            api("config", {"max-replicas": voters, "merge-schedule-limit": 0})
        nodes = {}
        for port, status in zip(stores[::2], stores[1::2]):
            endpoint = f"{HOST}:{port}"
            node = stack.enter_context(tikv_server(
                f"--pd={addr}", f"--addr={endpoint}", f"--status-addr={HOST}:{status}",
                "--data-dir=data", "--log-level=warn", fixed_layout=True))
            wait(lambda: healthy(f"http://{HOST}:{status}/status"), node)
            nodes[endpoint] = node
        wait(lambda: api("stores")["count"] == voters)
        if voters == 1:
            # PD needs the first Region before changing the default replica count.
            wait(lambda: api("regions")["count"] >= 1)
            api("config", {"max-replicas": voters, "merge-schedule-limit": 0})
        by_id = {row["store"]["id"]: nodes[row["store"]["address"]] for row in api("stores")["stores"]}
        assert len(by_id) == voters
        yield addr, api, by_id


def business(api):
    # Both Regions must include the same three full voters before we measure.
    return [r for r in api("regions")["regions"]
            if r["start_key"].upper() < "0440" and
            (not r["end_key"] or r["end_key"].upper() > "01")]


def replicated(regions, nodes, voters=3):
    return bool(regions) and all(
        not r.get("pending_peers") and not r.get("down_peers")
        and len(r["peers"]) == voters and r.get("leader", {}).get("store_id") in nodes
        and {p["store_id"] for p in r["peers"]
             if p.get("role_name", "Voter") == "Voter" and not p.get("is_learner")} == set(nodes)
        for r in regions)


def failover(api, nodes, clients):
    first, second = clients
    key = "{replicas}counter"
    assert first("BR.SET", key, 0) == "OK"
    for n in range(1, 51):
        assert first("BR.INCRBY", key, 1) == n
    assert second("BR.GET", key) == b"50"
    data = next(r for r in business(api) if r["start_key"].upper() == BOUNDARY)
    victim = data["leader"]["store_id"]
    # Only terminate the exact temporary child process started above.
    nodes[victim].kill()
    nodes[victim].wait(timeout=10)

    def elected():
        current = business(api)
        return len(current) == 2 and all(
            r.get("leader", {}).get("store_id") in set(nodes) - {victim} for r in current)

    wait(elected, timeout=80)
    for c in clients:
        assert c("BR.GET", key) == b"50"
    for n in range(51, 101):
        assert clients[n % 2]("BR.INCRBY", key, 1) == n
    assert all(c("BR.GET", key) == b"100" for c in clients)
    print(json.dumps(dict(event="reelection", before=50, after=100, surviving_voters=2)),
          flush=True)


def run(paths, rounds):
    matrix.LOAD.parent.mkdir(exist_ok=True, parents=True)
    subprocess.run(["rustc", "--edition=2021", "-O", Path(__file__).with_name("load.rs"),
                    "-o", matrix.LOAD], check=True)
    with cluster() as (pd, api, nodes), ExitStack() as stack:
        wait(lambda: replicated(business(api), nodes), timeout=100)
        separated = split(pd, replicas=3)

        def ready():
            regions = business(api)
            return len(regions) == 2 and replicated(regions, nodes) and separated()

        wait(ready, timeout=60)
        builds = []
        for path in paths:
            module.MODULE = path.resolve(strict=True)
            port = stack.enter_context(module.valkey(f"pd_endpoints={pd}"))
            ctrl = stack.enter_context(module.Client(port))
            assert ctrl("BR.SET", "warm", 0) == "OK"
            for n in range(1, 51):
                assert ctrl("BR.INCRBY", "warm", 1) == n
            builds.append((path.stem, port, ctrl))
        for index in range(rounds):
            for case in CASES["tail"]:
                for name, port, ctrl in builds[::1 if index % 2 == 0 else -1]:
                    assert ready()
                    matrix.trial(ctrl, port, case, name, index + 1, 1, split=True)
                    assert ready()
        # Reuse the final module with two independent Valkey processes.
        other = stack.enter_context(module.valkey(f"pd_endpoints={pd}", "cache_entries=32"))
        cached = stack.enter_context(module.Client(other))
        failover(api, nodes, [builds[-1][-1], cached])
        assert separated()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("modules", nargs=2, type=Path)
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    assert args.rounds > 0 and args.modules[0].stem != args.modules[1].stem
    run(args.modules, args.rounds)
