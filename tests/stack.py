"""Start isolated local test processes. Never reuse an existing database."""

import contextlib
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

HOST = "127.0.0.1"
TEST_CONFIG = Path(__file__).resolve().with_name("tikv.toml")
BENCH_CONFIG = Path(__file__).resolve().with_name("bench-tikv.toml")


def ports(n):
    with contextlib.ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(n)]
        for sock in sockets:
            sock.bind((HOST, 0))
        return [s.getsockname()[1] for s in sockets]


def wait(condition, process=None, timeout=30):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if process and process.poll() is not None:
            raise RuntimeError(f"{process.args[0]} exited with {process.returncode}")
        try:
            if condition():
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise TimeoutError("readiness check failed")


@contextlib.contextmanager
def server(command, *, env=None):
    with tempfile.TemporaryDirectory(prefix="bifrost-") as tmp:
        log = Path(tmp) / "test.log"
        with log.open("wb") as out:
            proc = subprocess.Popen(command, cwd=tmp, stdout=out, stderr=subprocess.STDOUT, env=env)
            try:
                yield proc
            except BaseException:
                print(log.read_text(errors="replace")[-2400:], file=sys.stderr)
                raise
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=8)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()


def healthy(url):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(url, timeout=1) as res:
        return res.status == 200


@contextlib.contextmanager
def tikv_server(*options, fixed_layout=False):
    with tempfile.NamedTemporaryFile(prefix="bifrost-", suffix=".toml", mode="w") as config:
        config.write(TEST_CONFIG.read_text())
        if fixed_layout:
            config.write("\n" + BENCH_CONFIG.read_text())
        config.flush()
        with server(["tikv-server", f"--config={config.name}", *options]) as process:
            yield process


@contextlib.contextmanager
def restartable_tikv(fixed_layout=False):
    pd, peer, kv, status = ports(4)
    addr = f"{HOST}:{pd}"
    with server(["pd-server", f"--client-urls=http://{addr}",
                 f"--peer-urls=http://{HOST}:{peer}", "--data-dir=data",
                 "--log-level=warn"]) as p:
        wait(lambda: healthy(f"http://{addr}/pd/api/v1/health"), p)
        with tempfile.TemporaryDirectory(prefix="bifrost-kv-") as data:
            @contextlib.contextmanager
            def start(*, log_file=None):
                logging = [] if log_file is None else [f"--log-file={log_file}"]
                with tikv_server(f"--pd={addr}", f"--addr={HOST}:{kv}",
                                 f"--status-addr={HOST}:{status}", f"--data-dir={data}",
                                 "--log-level=warn", *logging, fixed_layout=fixed_layout) as k:
                    wait(lambda: healthy(f"http://{HOST}:{status}/status"), k)
                    yield k

            yield addr, start


@contextlib.contextmanager
def tikv(fixed_layout=False):
    with restartable_tikv(fixed_layout) as (addr, start), start():
        yield addr


if __name__ == "__main__":
    with tikv() as endpoint:
        print("Temporary PD and TiKV are ready", flush=True)
        command = sys.argv[1:]
        if command[:1] == ["--split"]:
            # Import only after starting this throwaway database.
            from regions import split
            separated = split(endpoint)
            command = command[1:]
        else:
            separated = None
        subprocess.run(command, env=dict(os.environ, BIFROST_TEST_PD=endpoint), check=True)
        if separated:
            assert separated()
