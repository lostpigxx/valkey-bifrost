"""A lost rotation reply can only be settled by reading the planned unique successor."""
from p18_control import fixture, control, fails, Isolated
from p18_resolve import answer, Unresolved
from p18_guard import Relay, publish, OPTIONS, score
from bifrost_evidence import Evidence


def check(root, ports):
    c = control(root, ports)
    c.provision()
    w = Relay(c)
    eid = publish(w.queue)
    assert w.deliver(eid, 60000, **OPTIONS)
    for i in (0, 1):
        for landed in (False, True):
            calls = []

            def interrupt(send, frame):
                if frame[0] != b"BR.APPLYV":
                    return send(frame)
                calls.append(frame)
                if landed:
                    assert send(frame)[0] == 1
                raise OSError("injected interruption")

            c.freeze()
            plan = c.preview()
            with answer(c.sites[i].queue.client, interrupt):
                if landed:
                    assert c.rotate(plan["plan"]) == plan["generation"]
                else:
                    fails(Unresolved, lambda: c.rotate(plan["plan"]))
                    assert c.current()[0]["mode"] == "changing"
                    fails(Isolated, lambda: Relay(c))
            assert len(calls) == 1
            # A separate, approved continuation rechecks the guard before any CAS.
            assert c.resume(plan["plan"]) == plan["generation"]
            assert score(c) == b"10" and Evidence(c).require_consistent() == {eid: "delivered"}
            print("Marker confirmation", i, landed, "one attempted send, recovery passed")


if __name__ == "__main__":
    fixture(check)
