"""Build the archived probe without changing the checkout or Cargo registry."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

here = Path(__file__).resolve().parent
parser = argparse.ArgumentParser()
parser.add_argument("--deadlock", action="store_true", help="also apply the second patch")
args = parser.parse_args()

# Run from the repository root. Only use the exact dependency from Cargo.lock.
host = next(line.split()[1] for line in subprocess.check_output(
    ["rustc", "-vV"], text=True).splitlines() if line.startswith("host:"))
metadata = json.loads(subprocess.check_output([
    "cargo", "metadata", "--locked", "--offline", "--format-version", "1",
    "--filter-platform", host]))
sdk, = [Path(p["manifest_path"]).parent for p in metadata["packages"]
        if p["name"] == "tikv-client" and p["version"] == "0.4.0"]

target = Path("target").resolve()
target.mkdir(exist_ok=True)
dest = Path(tempfile.mkdtemp(prefix="region-probe-", dir=target))
for name in ["Cargo.toml", "Cargo.lock", "build.rs"]:
    shutil.copyfile(name, dest / name)
for name in ["src", "vendor"]:
    shutil.copytree(name, dest / name)
shutil.copytree(sdk, dest / "sdk")

patches = ["probe.patch"]
if args.deadlock:
    patches.append("deadlock.patch")
for patch in patches:
    subprocess.run(["git", "apply", "--directory", dest.relative_to(Path.cwd()), here / patch],
                   check=True)
subprocess.run(["cargo", "build", "--locked", "--offline", "--release", "--lib",
                "--manifest-path", dest / "Cargo.toml", "--target-dir", target], check=True)
print(dest)
