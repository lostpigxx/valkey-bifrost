"""V1-P3.4 fixed overwrites on disposable three-voter clusters. No load generator."""
from gate import slot
from module import Client, valkey
from p4_commit import inject
from regions import BOUNDARY
from replicas import cluster, replicated
from restore import ctl
from stack import wait
from v1_p1 import candidate
from v1_p3_timestamps import check_delta

KEY = b"v1p3:0000"
STAMP = "0800000000000000F8"
# Memcomparable bounds for the raw range [01, 0840), including all slot watermarks.
LOWER, UPPER = "0100000000000000F8", "0840000000000000F9"
BATCH = 16 * 1024
# Stripe key + state, data key + expiry, watermark key + revision.
EDGE = BATCH - (4 + 24 + 2 * (3 + len(KEY) + 8))


def layout(api, nodes, cuts, voters=3):
    # Include the watermarks. The older business() filter ends before 08.
    regions = sorted((r for r in api("regions")["regions"]
                      if r["start_key"].upper() < UPPER
                      and (not r["end_key"] or r["end_key"].upper() > LOWER)),
                     key=lambda r: r["start_key"].upper())
    if (len(regions) != len(cuts) + 1 or not replicated(regions, nodes, voters)
            or regions[0]["start_key"].upper() > LOWER
            or (regions[-1]["end_key"] and regions[-1]["end_key"].upper() < UPPER)
            or [r["end_key"].upper() for r in regions[:-1]] != cuts
            or [r["start_key"].upper() for r in regions[1:]] != cuts):
        return None
    return [(r["id"], r["start_key"], r["end_key"]) for r in regions]


def verify(module, rust, old, value):
    data, version = module("BR.GETV", KEY)
    assert data == value and version != old
    assert rust("GET", KEY) == value
    assert module("BR.CAS", KEY, old, "stale") == 0
    assert module("BR.GETV", KEY) == [value, version]


def overwrite(module, rust, size, responses):
    two_pc = int(responses > 1)
    for writer, command in [(module, "BR.SET"), (rust, "SET")]:
        _, old = module("BR.GETV", KEY)
        value = (b"\0" if writer is module else b"\xff") * size
        before = writer.stats()
        assert writer(command, KEY, value) == "OK"
        check_delta(writer, before, txn_begin_calls=1, txn_commit_calls=1, txn_rollback_calls=0,
                    reused_locks=3, lock_retries=0, commit_unconfirmed=0,
                    txn_prewrite_calls=1, prewrite_responses=responses,
                    txn_primary_calls=two_pc, commit_1pc=1 - two_pc, commit_2pc=two_pc,
                    sdk_timestamp_requests=6 + two_pc)
        verify(module, rust, old, value)
        print(command, size, "prewrite responses", responses, "primary stages", two_pc,
              "SDK timestamps", 6 + two_pc)


def missing_reply(pd, module, rust, point, size):
    _, old = module("BR.GETV", KEY)
    value = b"x" * size
    # Stop the writer after TiKV's 1PC decision, or suppress the primary
    # acknowledgement in 2PC. Never resubmit either write.
    inject(pd, point, ("BR.SET", KEY, value), "OK")
    verify(module, rust, old, value)
    print(point, size, "committed value and new version visible without replay")


def check(first):
    with cluster(3) as (pd, api, nodes), valkey(f"pd_endpoints={pd}") as port, \
            candidate(pd) as standalone, Client(port) as module, Client(standalone) as rust:
        wait(lambda: layout(api, nodes, []), timeout=100)
        print("voters", sorted(nodes), "first split", first)
        assert module("BR.SET", KEY, "seed") == "OK"
        revision = 1
        cuts = []
        # Two independent split orders distinguish an isolated stripe from
        # an isolated watermark without merging or relocating any records.
        for cut in (None, first, STAMP if first == BOUNDARY else BOUNDARY):
            if cut:
                cuts = sorted([*cuts, cut])
                api("regions/split", {"split_keys": [cut]})
            wait(lambda: layout(api, nodes, cuts), timeout=60)
            before = layout(api, nodes, cuts)
            assert before
            print("regions", before)
            cases = [(256, len(cuts) + 1), (BATCH, 3)]
            if not cuts:
                cases.extend([(EDGE - 1, 1), (EDGE, 2)])
            for size, responses in cases:
                overwrite(module, rust, size, responses)
                revision += 2
            if not cuts:
                missing_reply(pd, module, rust, "one_pc", 256)
                missing_reply(pd, module, rust, "lost_ack", EDGE)
                revision += 2
            else:
                missing_reply(pd, module, rust, "lost_ack", 256)
                revision += 1
            number = slot(KEY.decode())
            assert ctl(pd, number) == f"slot={number} owner=1 epoch=1 revision={revision}"
            assert layout(api, nodes, cuts) == before
            print("verified revision", revision, "and three voters per Region")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("This check requires Python assertions")
    check(BOUNDARY)
    check(STAMP)
