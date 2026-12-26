"""Opaque tokens must track the model's generation, even across equal values."""
from random import Random

from p9_keys import A, B, F
from p8_list import check
from regions import BOUNDARY, local_api, split
from stack import tikv
from receipts import token


def assert_boundary(pd):
    # TiKV may split additional ranges while the model runs.
    cuts = [r["start_key"].upper() for r in local_api(pd)("regions")["regions"]]
    assert BOUNDARY in cuts, cuts
    print("Region boundaries", cuts[:12])


def model(c, port):
    keys = (A, B)
    for proto in (2, 3):
        seed, steps = 10000+proto, 5000
        rng = Random(seed)
        assert c("HELLO", proto)
        c("BR.DEL", *keys)
        data, gen = [None, None], [0, 0]
        seen, receipts = [{}, {}], []
        ids = token(900000)+bytes([proto])
        for i in range(steps+1):
            snapshot = c("BR.MGETV", *keys)
            assert [p[0] for p in snapshot] == data, (seed, i, snapshot, data)
            chosen = []
            for j, (_, t) in enumerate(snapshot):
                table = seen[j]
                if gen[j] not in table:
                    assert t not in table.values(), (seed, i, j)
                    table[gen[j]] = t
                assert table[gen[j]] == t
                chosen.append(gen[j] if rng.randrange(3) else rng.randrange(gen[j]+1))
            if i == steps:
                break
            x = rng.randrange(2)
            y = 1-x
            k, other = keys[x], keys[y]
            v, w = (seen[j][chosen[j]] for j in (x, y))
            a, b = rng.choices([b"", F, b"same", b"1"], k=2)
            op = rng.randrange(8)
            changes, ok = {x: a}, chosen[x] == gen[x]
            if op == 0:
                assert c("BR.SET", k, a) == "OK"
            elif op == 1:
                assert c("BR.DEL", k) == int(data[x] is not None)
                changes[x] = None
            elif op == 2 and receipts:
                cmd, result = rng.choice(receipts)
                assert c(*cmd) == result
                continue
            else:
                if op == 3:
                    cmd = ("BR.CASDEL", k, v)
                    changes[x] = None
                    ok &= data[x] is not None
                elif op == 4:
                    cmd = ("BR.MCAS", 2, k, v, a, other, w, b)
                    changes[y] = b
                    ok &= chosen[y] == gen[y]
                elif op == 5:
                    cmd = ("BR.MCAS", 1, k, v, a, "CHECK", 1, other, w)
                    ok &= chosen[y] == gen[y]
                else:
                    cmd = ("BR.CAS", k, v, a)
                if rng.randrange(3) == 0:
                    cmd += ("ID", ids+str(i).encode())
                    receipts.append((cmd, int(ok)))
                assert c(*cmd) == int(ok), (seed, i, op, data, chosen, gen)
                if not ok:
                    continue
            for j, val in changes.items():
                data[j] = val
                gen[j] += 1
        print("Conditional model seed", seed, "steps", steps, "receipts", len(receipts))


if __name__ == "__main__":
    check("backend=memory", [model])
    with tikv() as pd:
        split(pd)
        check(f"pd_endpoints={pd}", [model])
        assert_boundary(pd)
