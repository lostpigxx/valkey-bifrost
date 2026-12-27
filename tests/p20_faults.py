"""Four protected transitions across all commit gates and three voter recovery."""
from binascii import crc_hqx
from dataclasses import dataclass
import time

from module import Client, valkey
from p4_commit import BEFORE, AFTER, inject
from p4_quorum import run, interrupt
from p16_faults import Expect
from p20_commands import apply, Stamp, reject
from regions import split
from restore import ctl
from stack import tikv


@dataclass
class Case:
    kind: str
    cmd: tuple
    slot: int
    marker: bytes
    key: bytes
    before: list
    expected: Expect


def prepare(c, tag, kind):
    prefix = b"{bfq20:"+tag.hex().encode()+b"}:"
    slot = crc_hqx(prefix[1:-2], 0) % 16384
    marker, key = prefix+b"dataset18", prefix+b"score"
    start = Stamp.fresh()
    (_, mt), (_, kt) = c("BR.MGETV", marker, key)
    cmd = apply((marker, mt, "SET", start.encode()))
    if kind != "init":
        ok, (mt,) = c(*cmd)
        assert ok == 1
        if kind == "rotate":
            cmd = apply((marker, mt, "SET", start.advance(rotate=True).encode()))
        else:
            if kind == "conflict":
                start = start.advance()
                ok, (_, mt) = c(*apply((key, kt, "SET", 1), (marker, mt, "SET", start.encode())))
                assert ok == 1
            cmd = apply((key, kt, "SET", 10), (marker, mt, "SET", start.advance().encode()))
    before = c("BR.MGETV", key, marker)
    for k, row in zip((key, marker), before):
        assert c("BR.GET", k) == c("BR.GET", k) == row[0]
    return Case(kind, cmd, slot, marker, key, before, Expect(cmd[1], kind != "conflict"))


def verify(pd, c, peer, case, committed):
    cmd, key, marker = case.cmd, case.key, case.marker
    status = peer("BR.RESULT", cmd[2], cmd[-1], "WITHSTATUS")
    assert c("BR.RESULT", cmd[2], cmd[-1], "WITHSTATUS") == status
    after = peer("BR.MGETV", key, marker)
    assert c("BR.MGETV", key, marker) == after
    for k, row in zip((key, marker), after):
        assert c("BR.GET", k) == row[0]
    if committed:
        assert status[0] == b"COMMITTED" and case.expected == status[1]
    else:
        assert status == [b"MISSING", None]
    if committed and case.kind != "conflict":
        assert after[1][0] == cmd[-3]
        assert after[0][0] == (b"10" if case.kind == "credit" else None)
        assert [x[1] for x in after[-cmd[1]:]] == status[1][1]
    else:
        assert after == case.before
    reject(c, ("BR.SET", key, 999))
    reject(c, ("BR.DEL", marker))
    assert "checked records=" in ctl(pd, case.slot, "check", 1, 1)
    # A missing receipt never causes an automatic retry. For the next
    # independent probe, select a different logical key and a new nonce.
    if after[1][0] is not None:
        new = key+b"-probe"
        value = Stamp.parse(after[1][0]).advance()
        token = peer("BR.GETV", new)[1]
        assert peer(*apply((new, token, "SET", 20), (marker, after[1][1], "SET", value.encode())))[0]
        assert c("BR.GET", new) == b"20" and c("BR.GET", key) == after[0][0]


def matrix(pd, warm, peer):
    delayed = []
    used = set()
    for i, point in enumerate(("one_pc",)+BEFORE+AFTER):
        if i == 1:
            ready = split(pd)
        for j, kind in enumerate(("init", "credit", "conflict", "rotate")):
            item = prepare(warm, bytes([i, j]), kind)
            assert item.slot not in used
            used.add(item.slot)
            inject(pd, point, item.cmd, item.expected)
            if point in BEFORE:
                delayed.append((point, item))
                end = time.monotonic()+21
            else:
                verify(pd, warm, peer, item, True)
                print(point, kind, "passed")
    time.sleep(max(0, end-time.monotonic()))
    for point, item in delayed:
        verify(pd, warm, peer, item, False)
        print(point, item.kind, "passed")
    assert len(used) == 28 and len(delayed) == 12 and ready()
    print("28 protected commit boundaries passed")


def quorum(pd, api, nodes, warm, majority, _):
    kind = "credit" if majority else "rotate"
    case = prepare(warm, kind.encode(), kind)
    leader, reply = interrupt(pd, api, nodes, warm, majority, case.cmd, ("BR.GET", case.marker), case.expected)
    with valkey(f"pd_endpoints={pd}", "timeout_ms=20000") as port, Client(port) as peer:
        peer.conn.settimeout(25)
        status = peer("BR.RESULT", case.cmd[2], case.cmd[-1], "WITHSTATUS")[0]
        committed = status == b"COMMITTED"
        assert committed or reply != case.expected
        verify(pd, warm, peer, case, committed)
        print("Quorum protected", kind, leader, status, "passed")


if __name__ == "__main__":
    with tikv() as pd, valkey(f"pd_endpoints={pd}", "cache_entries=64") as a, \
            valkey(f"pd_endpoints={pd}") as b, Client(a) as warm, Client(b) as fresh:
        matrix(pd, warm, fresh)
    run(scenario=quorum)
