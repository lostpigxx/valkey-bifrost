"""Independent model of the physical SQLite/segment layer below business checks."""
from hashlib import sha256
import json
from pathlib import Path
from random import Random
import sys
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"clients/python"))
from bifrost_archive import ArchiveLedger


class Abort(Exception):
    pass


def model(root, rng, operations):
    primary = root/"db"
    cold = root/"cold"
    cold.mkdir()
    log = ArchiveLedger(primary, cold)
    rows = [{"step": -1}]
    log.create(rows[0])
    cutoff = segments = 0
    for i in range(64):
        move, rollback = rng.randrange(5), rng.randrange(4) == 0
        if move == 0 or (move == 1 and len(rows)-cutoff == 1 and not segments):
            item = dict(step=i, event=rng.choice(["\x00", "☃", "delivery", "complete"]),
                        n=rng.getrandbits(128))
            with log.edit() as state:
                state.clear()
                state.update(item)
            rows.append(item)
            op = "append"
        elif (move == 1 or move == 2) and len(rows)-cutoff >= 2:
            op = "collect"
            stop = rng.randrange(cutoff+1, len(rows))
        elif move in (1, 2, 3) and segments:
            op, stop = "restore", None
        else:
            op = "reopen"
            log = ArchiveLedger(primary, cold)
        if op in ("collect", "restore"):
            try:
                with log._transaction(write=True) as (db, h):
                    log._move(db, h, stop)
                    if rollback:
                        raise Abort()
            except Abort:
                op += "-rollback"
            else:
                cutoff, segments = (stop, segments+1) if stop else (0, 0)
        operations.add(op)
        head = bytes(32)
        for n, row in enumerate(rows):
            data = json.dumps(row, sort_keys=True, separators=(",", ":")).encode("ascii")
            head = sha256(n.to_bytes(8, "big")+head+data).digest()
        info = log.verify()
        assert info["tip"] == head.hex() and info["count"] == len(rows)
        assert info["archived"] == cutoff and info["segments"] == segments
        assert info["retained"] == len(rows)-cutoff
        assert log.snapshot() == (rows[-1], head.hex())
        index = rng.randrange(len(rows))
        assert log.record(index) == rows[index]
        assert list(log.history()) == rows


if __name__ == "__main__":
    for seed in (2201, 2202, 2203, 2204):
        kinds, random = set(), Random(seed)
        for _ in range(4):
            with TemporaryDirectory(prefix="p22-state-") as tmp:
                model(Path(tmp), random, kinds)
        assert kinds == {"append", "collect", "restore", "reopen", "collect-rollback", "restore-rollback"}
        print("P22 layout model seed", seed, "steps 256 passed")
