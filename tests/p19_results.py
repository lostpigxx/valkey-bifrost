"""Resolve the control ticket by original receipt or exact immutable entry only."""
from pathlib import Path
import json

from p19_ledger import fixture, remote, fails, worker, Relay, Isolated, probe
from p18_guard import intercept
from p18_resolve import answer, lost, Unresolved
from p18_admin import cli, connect, config
from bifrost import Client


def check(root, peers, business):
    log = remote(root, peers[0])
    config_path = config(root, [business])
    cfg = json.loads(config_path.read_text())
    cfg["control"] = dict(backend="tikv",port=peers[0], journal="control.db", name=b"route".hex(),
                          location=log.location.hex())
    config_path.write_text(json.dumps(cfg))
    cli(config_path, "enroll")
    c = connect(config_path)
    log = c.log
    with answer(log.client, lost):
        ticket = fails(Unresolved, c.freeze).ticket
    rid = ticket.id.decode()
    assert cli(config_path,"control-pending")["requests"] == [rid]
    assert cli(config_path,"control-result",rid)["outcome"] == "committed"
    cli(config_path, "control-result", "absent", ok=False)
    assert c.rotate(c.preview()["plan"]) == 2
    peer = remote(root, peers[1])
    assert peer.result(ticket) == "committed"
    before = c.current()
    for response in ([b"MISSING",None], [b"COMMITTED",[0,[]]], [b"COMMITTED",[2,[]]], None):
        with answer(peer.client, lambda send, frame: response if frame[0]==b"BR.RESULT" else send(frame)):
            if response == [b"MISSING",None]:
                assert peer.result(ticket) == "committed"
            else:
                fails((Unresolved,Isolated), lambda: peer.result(ticket))
    assert c.current() == before and log.client.pending() == [ticket]
    count = []
    def stopped(send, frame):
        if frame[0] == b"BR.APPLYV":
            count.append(frame)
            raise OSError("not sent")
        return send(frame)
    with answer(log.client, stopped):
        pending = fails(Unresolved,c.freeze).ticket
    assert log.query(pending.id) == "pending" and len(count)==1
    assert c.current() == before
    # A different request wins. Only a committed rejection proves conflict.
    assert Relay(c).queue.enqueue(b"x", b"data")
    assert peer.result(pending) == "pending"
    assert log.client._request(count[0]) == [0, []]
    assert peer.result(pending) == "conflict"
    assert c.check()[0]["mode"] == "active"
    print("Original control tickets, lost success, missing, late conflict, malformed replies and CLI passed")


if __name__ == "__main__":
    with fixture() as (root,pd,peers,business):
        check(root,peers,business)
