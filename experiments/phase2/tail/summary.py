"""Validate the archived release pairs and render medians without third-party modules."""
from collections import defaultdict
import json
from pathlib import Path
from statistics import median
import sys

CASES = [("spread", "90"), ("spread", "50"), ("spread", "incr"), ("hot", "incr")]
LABELS = ["分槽 90% 读", "分槽 50% 读", "分槽 INCRBY", "单热点 INCRBY"]
ROOT = Path(__file__).resolve().parent


def summarize(path):
    trials = defaultdict(dict)
    versions = []
    elections = 0
    for line in path.read_text().splitlines():
        row = json.loads(line)
        if "event" in row:
            elections += 1
            assert row == dict(event="reelection", before=50, after=100, surviving_voters=2)
            continue
        version = row["backend"]
        if version not in versions:
            versions.append(version)
        case = (row["layout"], row["op"])
        assert case in CASES and row["clients"] == 100
        metrics = row["metrics"]
        tx = row["transactions"]
        assert metrics["commit_2pc"] == tx > 0 and metrics["commit_1pc"] == 0
        assert metrics["prewrite_responses"] >= 2 * tx
        assert metrics["commit_unconfirmed"] == metrics["unknown"] == metrics["rollback_failed"] == 0
        assert tx == row["write"]["n"] - row["grouped"] - row["cross_keys"] + row["cross_batches"]
        index = row["run"], case
        assert version not in trials[index]
        trials[index][version] = row

    assert elections == int(path.name == "replicas.jsonl")
    a, b = versions
    rounds = max(i for i, _ in trials)
    expected = {"replicas.jsonl": 3, "p23-p27.jsonl": 6, "p23-p26-complete.jsonl": 5}
    if path.parent.resolve() == ROOT:
        assert rounds == expected.get(path.name, 4)
    for i in range(1, rounds + 1):
        for case in CASES:
            pair = trials[i, case]
            assert list(pair) == ([a, b] if i % 2 else [b, a])
            for op in ("read", "write"):
                assert pair[a].get(op, {}).get("n") == pair[b].get(op, {}).get("n")
    print(f"\n### {a} → {b}（{rounds} 轮）\n")
    print("| 负载 | 总吞吐（命令/秒） | 读 P99 ms | 写 P99 ms | 写 P99 降低轮数 |")
    print("| --- | ---: | ---: | ---: | ---: |")
    for case, label in zip(CASES, LABELS):
        rows = [trials[i, case] for i in range(1, rounds + 1)]

        def pair_of_medians(op):
            if op and op not in rows[0][a]:
                return "—"
            if not op:
                return " → ".join(f"{median(r[v]['ops_s'] for r in rows):,.0f}" for v in versions)
            return " → ".join(f"{median(r[v][op]['p99_us'] for r in rows) / 1000:.2f}"
                              for v in versions)

        wins = sum(r[b]["write"]["p99_us"] < r[a]["write"]["p99_us"] for r in rows)
        print(f"| {label} | {pair_of_medians(None)} | {pair_of_medians('read')} "
              f"| {pair_of_medians('write')} | {wins}/{rounds} |")


if __name__ == "__main__":
    for filename in sys.argv[1:] or sorted(ROOT.glob("p*-p*.jsonl")) + [ROOT / "replicas.jsonl"]:
        summarize(Path(filename))
