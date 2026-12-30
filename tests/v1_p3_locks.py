"""V1-P3.1 correctness only. Use single-lock-batch + fault-injection for the races."""
import argparse
from time import sleep

from faults import same_lane
from gate import blocked, slot
from module import Client, valkey
from p4_commit import inject
from regions import BOUNDARY, local_api, split
from restore import ctl
from stack import restartable_tikv, wait
from v1_p3 import grpc

KEY, NEIGHBOR = same_lane(1), same_lane(2)
STAMP = "0800000000000000F8"


def overwrite(c, kv, regions):
    value = f"value-{regions}".encode()
    _, old = c("BR.GETV", KEY)
    before = c.stats()
    # These two samples are diagnostic only. Background secondary commits can lag.
    sleep(0.1)
    messages = grpc(kv)
    assert c("BR.SET", KEY, value) == "OK"
    after = c.stats()
    sleep(0.1)
    messages = grpc(kv) - messages
    data, new = c("BR.GETV", KEY)
    assert data == value and new != old
    assert c("BR.CAS", KEY, old, "stale") == 0
    assert c("BR.GETV", KEY) == [value, new]
    for metric, expected in {
        "commit_1pc": int(regions == 1), "commit_2pc": int(regions > 1),
        "prewrite_responses": regions, "reused_locks": 3,
        "commit_unconfirmed": 0, "lock_retries": 0,
    }.items():
        name = "bifrost_" + metric
        assert after[name] - before[name] == expected, (metric, before[name], after[name])
    assert c("BR.SET", KEY, "skip", "NX") is None
    assert c("BR.GETV", KEY) == [value, new]
    print(regions, "Region(s), overwrite and stale CAS passed, gRPC delta", messages)


def conflict(pd, peer, lose_cleanup):
    # Only the common stripe changes after the first lock timestamp. The
    # other two Regions must roll back the successfully locked data and stamp.
    point = "lost_partial_rollback" if lose_cleanup else "three_key_lock"
    before = peer("BR.GETV", KEY)
    with blocked(pd, point, ("BR.SET", KEY, point)) as (gate, _, writer):
        assert peer("BR.SET", NEIGHBOR, point) == "OK"
        assert peer("BR.GETV", KEY) == before
        gate.resume()
        reply = writer.read()
        stats = writer.stats()
        assert stats["bifrost_txn_rollback_calls"] == 1, stats
        assert stats["bifrost_lock_retries"] == int(not lose_cleanup), stats
        assert stats["bifrost_commit_2pc"] == int(not lose_cleanup), stats
        if lose_cleanup:
            assert reply == "-ERR storage unavailable", reply
            assert peer("BR.GETV", KEY) == before
        else:
            assert reply == "OK" and peer("BR.GET", KEY) == point.encode()
            assert peer("BR.GETV", KEY)[1] != before[1]
    assert peer("BR.GET", NEIGHBOR) == point.encode()
    print(point, "passed")


def check(pd, kv, races):
    api = local_api(pd)

    def separated():
        regions = api("regions")["regions"]
        return (any(r["start_key"].upper() == BOUNDARY and r["end_key"].upper() == STAMP
                    and r.get("leader", {}).get("store_id") for r in regions)
                and any(r["start_key"].upper() == STAMP and r.get("leader", {}).get("store_id")
                        for r in regions))

    with valkey(f"pd_endpoints={pd}") as port, Client(port) as c:
        assert c("BR.SET", KEY, "initial", "PX", 60000) == "OK"
        overwrite(c, kv, 1)
        assert c("BR.PTTL", KEY) == -1
        split(pd)
        overwrite(c, kv, 2)
        api("regions/split", {"split_keys": [STAMP]})
        wait(separated)
        overwrite(c, kv, 3)
        if races:
            conflict(pd, c, False)
            conflict(pd, c, True)
            inject(pd, "lost_ack", ("BR.SET", KEY, "committed"), "OK")
            assert c("BR.GET", KEY) == b"committed"
        seen = c("BR.GETV", KEY)
        assert "owner=2 epoch=2" in ctl(pd, slot("restart"), 1, 1, 2)
        assert c("BR.SET", KEY, "late").startswith("-FENCED")
        with valkey(f"pd_endpoints={pd}", "owner=2", "epoch=2") as current, Client(current) as owner:
            assert owner("BR.GET", KEY) == seen[0]
            assert owner("BR.CAS", KEY, seen[1], "late") == 0
        assert separated()
        print("Handoff fenced the old writer and token")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("P3.1 requires assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--races", action="store_true")
    args = parser.parse_args()
    with restartable_tikv(fixed_layout=True) as (endpoint, start), start() as node:
        check(endpoint, node, args.races)
