"""Recheck a completed serial run from its console transcript and per-suite logs."""
from pathlib import Path
import subprocess
import sys

SUITES = [*range(3, 11), "11-15", *range(16, 45)]


def verify(summary):
    lines = summary.read_text().splitlines()
    assert lines[0].startswith("Local logs target/regression.")
    logs = Path(lines[0].removeprefix("Local logs "))
    expected = [f"{verb} P{n}" for n in SUITES for verb in ("Running", "Passed")]
    assert lines[1:1+len(expected)] == expected
    files = [logs/f"p{n}.log" for n in SUITES]
    assert set(logs.iterdir()) == set(files)
    for file in files:
        text = file.read_text()
        assert text.strip() and not any(line.startswith(("Traceback (most recent call last):",
            "error:", "test result: FAILED", "FAILED", "thread '")) for line in text.splitlines()), file
    proofs = []
    for n, inputs in [(29, (25,29)), (34, range(30,35)), (39, range(35,40)), (44, range(40,45))]:
        cmd = [sys.executable, f"tests/p{n}_verify.py", *(logs/f"p{i}.log" for i in inputs)]
        proofs.extend(subprocess.check_output(cmd, text=True).splitlines())
    assert lines[1+len(expected):] == proofs
    print(f"{logs} P3-P44: {len(files)} ordered suites and logs, four independent verifiers passed")


if __name__ == "__main__":
    if len(sys.argv) != 2 or not __debug__:
        raise SystemExit("python3 tests/p44_accept.py SUMMARY_LOG")
    verify(Path(sys.argv[1]))
