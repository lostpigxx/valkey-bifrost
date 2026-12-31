"""V1-P4.3. Own the primary-commit barrier and a disposable PD/TiKV pair."""
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from regions import local_api
from stack import tikv, wait


def cut(key):
    # All the boundaries used here fit in a single memcomparable group.
    return (key.ljust(8, b"\0") + bytes([0xf7 + len(key)])).hex().upper()


def split(api, keys, expected):
    def ready():
        ranges = sorted((r["start_key"].upper(), r["end_key"].upper())
                        for r in api("regions")["regions"]
                        if r["start_key"].upper() < cut(b"\x09")
                        and (not r["end_key"] or r["end_key"].upper() > cut(b"\x01"))
                        and (r.get("leader") or {}).get("store_id"))
        return (len(ranges) == len(expected) + 1
                and ranges[0][0] <= cut(b"\x01")
                and [start for start, _ in ranges[1:]] == expected
                and [end for _, end in ranges[:-1]] == expected)

    api("regions/split", {"split_keys": keys})
    wait(ready)


def serve():
    with tikv() as endpoint:
        api = local_api(endpoint)
        wait(lambda: api("regions")["count"] >= 1)
        api("config", {"max-replicas": 1, "merge-schedule-limit": 0})
        cuts = [cut(bytes([i])) for i in (2, 4, 6, 8)]
        split(api, cuts, cuts)
        print(endpoint, flush=True)
        for command in sys.stdin:
            if command.strip() != "split":
                raise ValueError(command)
            # Stale first route, plus a later boundary exactly at 08 || 00.
            extra = [cut(b"\x01\x80"), cut(b"\x08\x00")]
            split(api, extra, sorted(extra + cuts))
            print("split", flush=True)


if __name__ == "__main__":
    if sys.argv[1:] == ["serve"]:
        serve()
    elif not sys.argv[1:]:
        # Cargo starts the test in the project directory. Only the test's own
        # child can supply an endpoint, including for the GC rejection case.
        with TemporaryDirectory(prefix="bifrost-scan-") as gate:
            manifest = Path(__file__).resolve().parents[1] / "Cargo.toml"
            subprocess.run(["cargo", "test", "--manifest-path", str(manifest), "--locked",
                            "--profile", "fault", "--features", "scan-probe",
                            "--test", "v1_p4_scan", "--", "--ignored", "--nocapture"],
                           env=dict(os.environ, BIFROST_TEST_GATE="primary",
                                    BIFROST_TEST_DIR=gate), check=True)
    else:
        raise SystemExit("run without arguments")
