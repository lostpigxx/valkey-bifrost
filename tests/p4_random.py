"""Replayable fault schedules over one persistent, isolated TiKV data directory."""
import argparse
from contextlib import ExitStack
from pathlib import Path
import random
from tempfile import TemporaryDirectory

from gate import control, crash, slot
from module import Client, valkey
from p4_commit import inject
from p4_history import X, Y, commands_for, step
from receipts import token
from regions import split
from restore import ctl
from stack import restartable_tikv, wait

SLOT = slot("history")
FAULTS = ("lost_ack", "partial", "primary", "handoff", "valkey", "tikv", "sweep", "backup")


class Model:
    def __init__(self, pd):
        self.pd = pd
        self.owner = self.epoch = 1
        self.revision = 0
        self.state = (None, None, None)
        self.receipts = {}

    def options(self):
        return f"owner={self.owner}", f"epoch={self.epoch}"

    def advance(self, op, rid):
        old = self.state
        self.state, reply = step(old, op)
        if op == "once" and old[2] is None:
            self.receipts[rid] = reply
            self.revision += 1
        elif op == "pair":
            self.revision += 2
        elif op in ("delete", "inc") or (op in ("nx", "xx", "take") and reply is not None):
            self.revision += 1
        return reply

    def verify(self, clients):
        expected = list(self.state[:2])
        for c in clients:
            assert c("BR.MGET", X, Y) == expected
            assert [c("BR.GET", k) for k in (X, Y)] == expected
            for rid, reply in self.receipts.items():
                assert c("BR.RESULT", X, rid) == reply, (rid, reply)
        actual = ctl(self.pd, SLOT)
        assert actual == (f"slot={SLOT} owner={self.owner} epoch={self.epoch} "
                          f"revision={self.revision}"), (actual, self.revision)


def run(seed, rounds, steps):
    rng = random.Random(seed)
    deck = []
    with restartable_tikv() as (pd, start), ExitStack() as db:
        kv = db.enter_context(start())
        separated = split(pd)
        model = Model(pd)
        for cycle in range(rounds):
            if not deck:
                deck = list(FAULTS)
                rng.shuffle(deck)
            fault = deck.pop()
            cut = rng.randrange(steps+1)
            rid = token(14400000) + f"-r{cycle}".encode()
            commands = commands_for(rid)
            model.state = (*model.state[:2], None)
            plan = [(rng.randrange(2), rng.choice(tuple(commands))) for _ in range(steps)]
            print(f"seed={seed} round={cycle} steps={steps} fault={fault} at={cut}", flush=True)
            with ExitStack() as stack:
                def connect():
                    port, proc = stack.enter_context(valkey(f"pd_endpoints={pd}", *model.options(),
                                                            "cache_entries=16", with_process=True))
                    return stack.enter_context(Client(port)), proc

                a, child = connect()
                b, _ = connect()
                model.verify((a, b))
                try:
                    for index in range(steps+1):
                        if index == cut:
                            model.verify((a, b))
                            if fault in ("partial", "primary", "lost_ack"):
                                fault_id = token(14400000) + f"-f{cycle}".encode()
                                pair = fault == "partial"
                                if pair:
                                    cmd = commands["pair"]
                                else:
                                    cmd = commands_for(fault_id)["once"]
                                inject(pd, fault, cmd, "OK" if pair else None, *model.options())
                                if pair:
                                    model.advance("pair", rid)
                                else:
                                    saved = model.state[2]
                                    model.state = (*model.state[:2], None)
                                    model.advance("once", fault_id)
                                    model.state = (*model.state[:2], saved)
                            elif fault == "handoff":
                                nxt = 3 - model.owner
                                with control("one_pc", pd, SLOT, model.owner,
                                             model.epoch, nxt) as (_, proc):
                                    crash(proc)
                                model.owner, model.epoch = nxt, model.epoch+1
                                assert a("BR.GET", X).startswith("-FENCED")
                                assert b("BR.MSET", X, 9, Y, 9).startswith("-FENCED")
                                a, _ = connect()
                                b, _ = connect()
                            elif fault == "valkey":
                                crash(child)
                                a, _ = connect()
                            elif fault == "tikv":
                                crash(kv)
                                db.close()
                                assert b("BR.GET", X).startswith("-ERR storage")
                                kv = db.enter_context(start())

                                def recovered():
                                    visible = a("BR.MGET", X, Y)
                                    if visible in ("-ERR storage unavailable", "-ERR storage read timeout"):
                                        return False
                                    assert visible == list(model.state[:2]), visible
                                    return True

                                wait(recovered)
                            elif fault == "sweep":
                                assert a("BR.SET", X, 8, "PX", 350) == "OK"
                                wait(lambda: b("BR.PTTL", X) == -2)
                                with control("primary", pd, SLOT, "sweep",
                                             model.owner, model.epoch) as (_, proc):
                                    crash(proc)
                                model.state = (None, *model.state[1:])
                                model.revision += 2
                            else:
                                assert fault == "backup"
                                with TemporaryDirectory(prefix="bifrost-check-") as tmp:
                                    file = Path(tmp)/"backup"
                                    ctl("export", pd, file)
                                    ctl("verify", pd, file)
                            model.verify((a, b))
                        if index < steps:
                            side, op = plan[index]
                            expected = model.advance(op, rid)
                            reply = (a, b)[side](*commands[op])
                            assert reply == expected, (op, reply, expected)
                            assert (b, a)[side]("BR.MGET", X, Y) == list(model.state[:2])
                    model.verify((a, b))
                    assert separated()
                except Exception:
                    print("Failed at", index, "model", model.state, "history plan", plan, flush=True)
                    raise
        print(f"seed={seed} operations={steps*rounds} faults={rounds} "
              f"revision={model.revision} receipts={len(model.receipts)} verified", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, default=460)
    parser.add_argument("--rounds", type=int, default=8)
    parser.add_argument("--steps", type=int, default=64)
    args = parser.parse_args()
    if args.rounds <= 0 or args.steps <= 0:
        parser.error("positive rounds and steps required")
    run(args.seed, args.rounds, args.steps)
