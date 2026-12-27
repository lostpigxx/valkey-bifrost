"""Exercise the 1PC candidate and force its multi-Region 2PC fallback."""
import json
import urllib.request

from cross import mixed
from module import Client, valkey
from stack import tikv, wait


# Prefix 02 separates metadata from data, in memcomparable encoding.
BOUNDARY = "0200000000000000F8"


def local_api(pd):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def api(path, body=None):
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(f"http://{pd}/pd/api/v1/{path}", data,
                                     headers={"Content-Type": "application/json"})
        with opener.open(req, timeout=30) as response:
            return json.load(response)

    return api


def assert_boundary(pd):
    # TiKV may split additional ranges while the model runs.
    cuts = [r["start_key"].upper() for r in local_api(pd)("regions")["regions"]]
    assert BOUNDARY in cuts, cuts
    print("Region boundaries", cuts[:12])


def split_ready(regions):
    # PD can publish the right daughter first. An import starts its scan at
    # memcomparable 01, which still needs a routable lower Region.
    lower = "0100000000000000F8"
    ready = [r for r in regions if (r.get("leader") or {}).get("store_id")]
    return (any(r["start_key"].upper() <= lower and r["end_key"].upper() == BOUNDARY
                for r in ready)
            and any(r["start_key"].upper() == BOUNDARY and
                    (not r["end_key"] or r["end_key"].upper() >= "0440") for r in ready))


def request_split(api, ready):
    try:
        api("regions/split", {"split_keys": [BOUNDARY]})
    except TimeoutError:
        # A lost PD response does not tell us if the split happened. Query
        # topology only. The original deadline and exact conditions still apply.
        print("PD split response timed out, checking both routes without resending")
    wait(ready)


def split(pd, replicas=1):
    api = local_api(pd)

    def cuts(regions):
        return [r["start_key"].upper() for r in regions
                if "01" < r["start_key"].upper() < "0440"]

    def separated():
        return cuts(api("regions")["regions"]) == [BOUNDARY]

    def ready():
        regions = api("regions")["regions"]
        return cuts(regions) == [BOUNDARY] and split_ready(regions)

    # PD may already have split unrelated system key ranges.
    wait(lambda: api("regions")["count"] >= 1)
    before = cuts(api("regions")["regions"])
    assert not before, before
    # Small test Regions are eligible for automatic merge during long trials.
    api("config", {"max-replicas": replicas, "merge-schedule-limit": 0})
    request_split(api, ready)
    return separated


def check(pd):
    with valkey(f"pd_endpoints={pd}", "cache_entries=16") as port, Client(port) as c:
        key = "{region}n"
        assert c("BR.SET", key, 0) == "OK"
        assert c("BR.INCRBY", key, 1) == 1
        assert c("BR.GET", key) == c("BR.GET", key) == b"1"
        before = c.stats()
        assert before["bifrost_commit_1pc"] == 2
        assert before["bifrost_commit_2pc"] == 0
        assert before["bifrost_reused_locks"] == 7  # root + 2 * (stripe, data, per-key stamp)
        separated = split(pd)
        for i in range(2, 52):
            assert c("BR.INCRBY", key, 1) == i
            assert c("BR.GET", key) == str(i).encode()
        after = c.stats()
        assert after["bifrost_commit_1pc"] == 2
        assert after["bifrost_commit_2pc"] == after["bifrost_txn_primary_calls"] == 50
        assert after["bifrost_prewrite_responses"] == 102
        for stage in ("begin", "lock", "clock", "stage", "commit", "prewrite"):
            assert after[f"bifrost_txn_{stage}_calls"] == 52
            assert after[f"bifrost_txn_{stage}_ns"] > 0
        # Without the cache, batch_get spans both Regions in one snapshot.
        with valkey(f"pd_endpoints={pd}") as other, Client(other) as plain:
            assert plain("BR.GET", key) == b"51"
            assert plain("BR.SET", key, "new") == "OK"
            assert c("BR.GET", key) == b"new"
            assert plain("BR.GET", "{region}absent") is None
        assert c("BR.DEL", key) == 1
        assert c("BR.GET", key) is None
        assert c.stats()["bifrost_errors"] == 0
        mixed(port)
        assert separated()
        print("Region split, cross-Region writes, read-after-write and deletion passed")


if __name__ == "__main__":
    with tikv() as endpoint:
        check(endpoint)
