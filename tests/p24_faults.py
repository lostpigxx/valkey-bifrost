"""Crash real P24 transactions at seven TiKV gates. Never replay the captured request."""
from binascii import crc_hqx
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from diagnostics import diagnose as request_evidence
from gate import Gate
from module import Client as Raw, valkey
from p4_commit import BEFORE, AFTER, inject
from p4_quorum import interrupt, run
from p16_history import Prepared, capture
from p17_faults import slot
from p24_crash import WIDTH, actor, diagnose, issue, open_flows, snapshot, verify
from regions import assert_boundary, local_api, split
from restore import ctl
from stack import tikv


def prepare(root, warm, point, stage, used):
    # Every control has a producer and an inbox in distinct slots. A previous
    # writer may still hold its locks until the abandoned transaction expires.
    tag = f"24-{point}-{stage}-".encode()
    while True:
        names = [side+tag+str(i).encode() for side in (b"s", b"t") for i in range(3)]
        assigned = {crc_hqx(b"bfq20:"+name.hex().encode(), 0) % 16384 for name in names}
        if len(assigned) == 6 and not used & assigned:
            break
        tag += b"x"
    flows = open_flows(root, warm, tag, provision=True)
    assert {slot(s.queue) for c in flows for s in c.sites} == assigned
    used.update(assigned)

    def stop(send, frame):
        raise Prepared(frame)

    cmd = capture(lambda: issue(flows, stage, stop))
    return snapshot(point, stage, flows, warm, cmd)


def check_slots(pd, case):
    control, _ = actor(case.flows, case.stage)
    for site in control.sites:
        assert "checked records=" in ctl(pd, slot(site.queue), "check", 1, 1)


def check_fallback(root, pd, warm, fresh, used):
    # A split between preparing the final confirmation and sending it can
    # bypass one_pc entirely, even though the transaction commits. Use a
    # different request from every crash case, and send this frame only once.
    case = prepare(root, warm, "fallback", "final", used)
    split(pd)
    with request_evidence(fresh, "P24", "fallback/final", (case.keys[0], case.cmd[-1])):
        with TemporaryDirectory(prefix="p24-gate-") as tmp:
            gate = Gate(tmp, "one_pc")
            gate.resume()  # An unexpected 1PC will still leave the reached file.
            with valkey(f"pd_endpoints={pd}", env=gate.env) as port, Raw(port) as writer:
                assert case.expected == writer(*case.cmd)
                stats = writer.stats()
                assert stats["bifrost_commit_1pc"] == 0 and stats["bifrost_commit_2pc"] == 1
                assert not (gate.path / "reached").exists()
        verify(case, warm, fresh, expected=True)
        check_slots(pd, case)
    print("P24 split before final, one 2PC commit without a one_pc marker passed")


def matrix(root, pd, warm, fresh):
    used, delayed, finished = set(), [], set()
    points = ("one_pc",)+BEFORE+AFTER

    def settle(case):
        pair = case.point, case.stage
        with diagnose(warm, *pair):
            verify(case, warm, fresh, expected=case.point not in BEFORE)
            check_slots(pd, case)
            assert pair not in finished
            finished.add(pair)

    for point in points:
        if point == "locked":
            check_fallback(root, pd, warm, fresh, used)
        for stage in WIDTH:
            with diagnose(warm, point, stage):
                case = prepare(root, warm, point, stage, used)
                # inject sends this exact frame once. For lost_ack it also
                # checks UNKNOWN and exactly one unconfirmed commit call.
                with request_evidence(fresh, "P24", f"{point}/{stage}", (case.keys[0], case.cmd[-1])):
                    if point == "one_pc":
                        regions = local_api(pd)("regions")["regions"]
                        cuts = [r["start_key"].upper() for r in regions]
                        # APPLYV also locks the per-key versions under 08.
                        assert not any("01" < key < "09" for key in cuts), cuts
                    inject(pd, point, case.cmd, case.expected)
                if point == "lost_ack":
                    print("P24 UNKNOWN", point, stage, case.cmd[-1].decode(), flush=True)
            if point in BEFORE:
                delayed.append(case)
                eligible = time.monotonic()+21
            else:
                settle(case)
    assert len(delayed) == 3*len(WIDTH)
    time.sleep(max(0, eligible-time.monotonic()))
    for case in delayed:
        settle(case)
    assert_boundary(pd)
    assert len(finished) == 7*len(WIDTH) and len(used) == 6*(len(finished)+1)
    print("P24", len(finished), "commit boundaries passed, total slots with fallback", len(used))


def quorum(pd, api, nodes, warm, majority, context):
    root, used = context
    point, stage = ("noquorum", "add") if majority else ("election", "exit")
    with diagnose(warm, point, stage):
        case = prepare(root, warm, point, stage, used)
        leader, reply = interrupt(pd, api, nodes, warm, majority, case.cmd,
                                  ("BR.GET", case.keys[-1]), case.expected)
        print("P24 quorum", point, stage, case.cmd[-1].decode(), "leader", leader,
              "reply", "applied" if reply == case.expected else reply, flush=True)
        with valkey(f"pd_endpoints={pd}", "timeout_ms=20000") as port, Raw(port) as fresh:
            fresh.conn.settimeout(25)
            committed = verify(case, warm, fresh)
            assert committed or reply != case.expected
            check_slots(pd, case)
            print("P24 quorum", point, stage, "committed", committed, "passed", flush=True)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="p24-fault-") as folder:
        # Hold the initial layout until the explicit split. Automatic splits
        # are still enabled in the model, restore and concurrency suites.
        with tikv(fixed_layout=True) as pd, valkey(f"pd_endpoints={pd}", "cache_entries=64") as x, \
                valkey(f"pd_endpoints={pd}") as y, Raw(x) as a, Raw(y) as b:
            matrix(Path(folder), pd, a, b)
        run((Path(folder), set()), scenario=quorum)
