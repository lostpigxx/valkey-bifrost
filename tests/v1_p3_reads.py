"""V1-P3.2 fixed GET operations. No rate generator or latency measurement."""
import argparse
from contextlib import ExitStack

from gate import blocked
from module import Client, valkey
from regions import BOUNDARY, local_api, split
from restore import ctl
from stack import restartable_tikv, wait
from v1_p1 import candidate
from v1_p3 import grpc

KEY = b"{demo}read\0\xff"
VALUE = b"initial\0\xff"
MARKER = "0800000000000000F8"


def layout(api, cuts):
    regions = sorted((r for r in api("regions")["regions"]
                      if r["start_key"].upper() < "0840"
                      and (not r["end_key"] or r["end_key"].upper() > "01")),
                     key=lambda r: r["start_key"])
    return (len(regions) == len(cuts) + 1
            and all((r.get("leader") or {}).get("store_id") for r in regions)
            and [r["end_key"].upper() for r in regions[:-1]] == cuts
            and [r["start_key"].upper() for r in regions[1:]] == cuts)


def observe(api, cuts, kv, plain, cached, rust):
    wait(lambda: layout(api, cuts))
    messages = []
    for c, command in [(plain, "BR.GET"), (cached, "BR.GET"), (rust, "GET")]:
        # Warm the Region cache and ensure that the cached path is actually a hit.
        assert c(command, KEY) == VALUE
        before = cached.stats()["bifrost_cache_hits"]
        start = grpc(kv)
        assert c(command, KEY) == VALUE
        messages.append(grpc(kv) - start)
        assert cached.stats()["bifrost_cache_hits"] == before + int(c is cached)
    assert layout(api, cuts)
    print(len(cuts) + 1, "Region(s), gRPC delta for plain, cached, standalone", messages)


def check_locks(pd, plain):
    # The primary is committed. Leave the data locked while the GET resolves it.
    for point in (0, 1):
        value = f"locked-{point}".encode()
        with blocked(pd, "primary", ("BR.SET", KEY, value)) as (gate, _, writer), \
                valkey(f"pd_endpoints={pd}", f"point_cleanup={point}") as port, Client(port) as reader:
            assert reader("BR.GET", KEY) == value
            stats = reader.stats()
            assert stats["bifrost_read_lock_resolves"] == 1
            assert stats["bifrost_read_lock_points"] == point
            gate.resume()
            assert writer.read() == "OK"
    print("Committed secondary used the configured cleanup policy")

    # Hold the reader after the combined fetch sees a lock. A new timestamp
    # on fallback would expose the later write to this already sealed batch.
    with blocked(pd, "primary", ("BR.SET", KEY, "old")) as (commit, _, writer), \
            blocked(pd, "get_lock_fallback", ("BR.GET", KEY)) as (read, _, reader):
        commit.resume()
        assert writer.read() == "OK"
        assert plain("BR.SET", KEY, "new") == "OK"
        read.resume()
        assert reader.read() == b"old"
        assert reader("BR.GET", KEY) == b"new"
    print("Fallback retained the original snapshot across an overwrite")


def check(pd, kv, races):
    api = local_api(pd)
    with ExitStack() as stack:
        def client(endpoint):
            return stack.enter_context(Client(stack.enter_context(endpoint)))

        plain = client(valkey(f"pd_endpoints={pd}", "cache_entries=0"))
        cached = client(valkey(f"pd_endpoints={pd}", "cache_entries=16"))
        rust = client(candidate(pd))
        assert cached("BR.GET", KEY) is None
        assert rust("SET", KEY, VALUE) == "OK"
        observe(api, [], kv, plain, cached, rust)
        split(pd)
        observe(api, [BOUNDARY], kv, plain, cached, rust)
        api("regions/split", {"split_keys": [MARKER]})
        observe(api, [BOUNDARY, MARKER], kv, plain, cached, rust)
        if races:
            check_locks(pd, plain)
        assert plain("BR.SET", KEY, b"") == "OK"
        assert cached("BR.GET", KEY) == rust("GET", KEY) == b""
        assert rust("DEL", KEY) == 1
        assert cached("BR.GET", KEY) is plain("BR.GET", KEY) is None
        assert plain("BR.SET", KEY, "final") == "OK"
        assert cached("BR.GET", KEY) == b"final"
        assert "owner=2 epoch=2" in ctl(pd, 903, 1, 1, 2)
        for c, command in [(plain, "BR.GET"), (cached, "BR.GET"), (rust, "GET")]:
            assert c(command, KEY).startswith("-FENCED")
        print("Cached misses, empty values, deletion and handoff passed")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("P3.2 requires assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--races", action="store_true", help="requires batch-get-incarnation and fault-injection")
    args = parser.parse_args()
    with restartable_tikv(fixed_layout=True) as (endpoint, start), start() as node:
        check(endpoint, node, args.races)
