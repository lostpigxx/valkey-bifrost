"""Competing operators and process death at every durable handoff step."""
from contextlib import ExitStack, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import json
import os
import subprocess
import sys

from module import Client as Raw, encode
from p24_restore import cluster, probe, install, publish, Dynamic, checkpoint, ctl, fails, Isolated
from p25_cli import connect, cli
from bifrost import Client, Unresolved
from bifrost_audit import check
from bifrost_bundle import seal
from bifrost_control import pack
from bifrost_dr import paths
from bifrost_failover import plan, fence, activate, status
from bifrost_subscriptions import _identity
from stack import wait


@contextmanager
def connections():
    """One socket per test endpoint in this process. Reopen after each crash."""
    with ExitStack() as stack:
        peers = {}
        def request(client, parts):
            port = client.address[1]
            if port not in peers:
                peers[port] = stack.enter_context(Raw(port))
            return peers[port](*parts)
        stack.enter_context(patch.object(Client, "_request", request))
        yield request


def inputs(spec):
    data, path, files = paths(spec)
    return ([connect(Path(f)) for f in data["old"]], [connect(Path(f)) for f in data["new"]],
            path, files, data["plan"], data["approval"])


def child(spec, verb, fault):
    with connections() as send:
        args = inputs(spec)
        def stop(client, frame):
            if frame[0] != b"BR.APPLYV":
                return send(client, frame)
            print(frame[-1].hex(), flush=True)
            if fault == "race":
                spec.with_suffix(".ready").touch()
                wait(lambda: len(list(spec.parent.glob("*.ready"))) == 2, timeout=45)
            if fault == "disconnect":
                with Raw(client.address[1]) as raw:
                    raw.conn.sendall(encode(*frame))
                    assert raw.file.read(1) == b"*"
                raise ConnectionResetError("cut the actual RESP reply")
            response = send(client, frame)
            if fault == "lost":
                assert response[0] == 1
                raise OSError("lost success")
            assert response[0] == 1 or fault == "race"
            os._exit(70 + response[0])
        with patch.object(Client, "_request", stop):
            try:
                if verb == "fence":
                    fence(*args)
                else:
                    activate(*args, json.loads((spec.parent/"receipt").read_bytes()))
            except Unresolved:
                os._exit(72)
    raise AssertionError("missed fault")


def configure(root, tag, db, authority):
    def port(peer):
        return peer.conn.getpeername()[1]
    pin = probe(Client(root/(tag+"-probe"), port=port(authority)), b"probe")
    paths = []
    for label in ("p", "a"):
        folder = root/(tag+label)
        folder.mkdir()
        path = folder/"route.json"
        def side(role):
            return dict(port=port(db), protected=True, name=(label+role).encode().hex(), journal=role)
        log = dict(backend="tikv", name=(tag+label).encode().hex(), location=pin,
                   port=port(authority), journal="journal")
        path.write_bytes(pack(dict(control=log, origin="00", consumer=label.encode().hex(),
                                   source=side("src"), target=side("dst"))))
        paths.append(str(path))
    return paths


def start(spec, verb, fault):
    return subprocess.Popen([sys.executable, __file__, spec, verb, fault], stdout=subprocess.PIPE)


def outcome(proc, routes, fault):
    out, _ = proc.communicate(timeout=90)
    assert proc.returncode in (70, 71, 72), (proc.returncode, out)
    rid = bytes.fromhex(out.decode().strip())
    matches = []
    for c in routes:
        for client in (c.log.client, *(s.queue.client for s in c.sites)):
            for ticket in client.pending():
                if ticket.id == rid:
                    if client == c.log.client:
                        verdict = c.log.result(ticket)
                        assert verdict in ("committed", "conflict")
                    else:
                        verdict = "committed"
                    result = client.resolve(rid, refresh=True)
                    assert result.applied == (verdict == "committed")
                    matches.append((c.consumer, verdict))
    assert len(matches) == 1, matches
    who, verdict = matches[0]
    print("P30 original", fault, who.hex(), rid.hex(), verdict)
    if fault == "race":
        assert proc.returncode == 70 + int(verdict == "committed")
    else:
        assert proc.returncode == (71 if fault == "crash" else 72) and verdict == "committed"
    return who, verdict


def exercise(root, pd, db, authority):
    old = configure(root, "old", db, authority)
    p, a = routes = [connect(f, create=True) for f in old]
    for c in routes:
        c.provision()
    eid = publish(Dynamic.enroll(p, [a]), b"open")
    report = root/"audit"
    report.write_bytes(pack(check(p, [a])))
    keys = [_identity(c)[4] for c in routes]
    saves, pins = {}, {}
    for key, c in zip(keys, routes):
        c.freeze()
        saves[key] = root/(key+".c19")
        pins[key] = checkpoint(c, saves[key])
    business, path = root/"data.v9", root/"manifest"
    ctl("export", pd, business)
    files = dict(report=report, business=business, controls=saves, sqlite={})
    pin = seal(path, **files)
    with cluster(business) as (_, data), cluster() as (_, shared):
        specs = []
        for tag in ("one", "two"):
            new = configure(root, tag, data, shared)
            targets = [connect(f, create=True) for f in new]
            for k, c in zip(keys, targets):
                install(c, saves[k], pins[k])
            doc = plan(routes, targets, path, pin, files)
            spec = root/(tag+".json")
            spec.write_text(json.dumps(dict(old=old if tag == "one" else old[::-1], new=new,
                                            manifest=path, **files, **doc), default=str))
            specs.append(spec)
        processes = [start(spec, "fence", "race") for spec in specs]
        decisions = [outcome(proc, routes, "race") for proc in processes]
        assert sorted(decisions) == [(b"p", "committed"), (b"p", "conflict")]
        winner = decisions.index((b"p", "committed"))
        spec = specs[winner]
        args = inputs(spec)
        fails(Isolated, lambda: fence(*inputs(specs[1-winner])))
        assert status(*args)["original"] == {keys[0]: "retired28", keys[1]: "frozen"}
        fails(Isolated, lambda: activate(*args, {}))
        assert outcome(start(spec, "fence", "disconnect"), routes, "disconnect")[0] == b"a"
        receipt = fence(*args)
        (root/"receipt").write_bytes(pack(receipt))
        assert set(cli("bifrost_dr.py", spec, "status", pin, spec, "--approval",
                       args[-1])["original"].values()) == {"retired28"}
        before = [c.current() for c in args[1]]
        with patch.object(p.log.client, "_request", side_effect=OSError("old offline")):
            fails(OSError, lambda: activate(routes, *args[1:], receipt))
        assert [c.current() for c in args[1]] == before
        for index in (1, 0):
            for step, fault in enumerate(("crash", "crash", "lost", "crash", "disconnect", "lost")):
                result = outcome(start(spec, "activate", fault), args[1], fault)
                assert result == (routes[index].consumer, "committed")
                states = status(*args)["destination"]
                assert states[keys[index]] == ("active" if step == 5 else "changing")
                if index:
                    assert states[keys[0]] == "frozen"
        result = activate(*args, receipt)
        assert result["history"][0]["event"] == eid.hex()
        assert result == activate(*args, receipt)
        assert all(c.check(2) for c in args[1])
        print("P30 two competing approvals, 15 original requests and all handoff boundaries passed")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        child(Path(sys.argv[1]), *sys.argv[2:])
    else:
        with TemporaryDirectory() as tmp, connections(), cluster() as (pd, db), cluster() as (_, log):
            exercise(Path(tmp), pd, db, log)
