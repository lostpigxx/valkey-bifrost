"""Cold control backups. A separately retained, trusted latest digest is mandatory."""
from argparse import ArgumentParser
from hashlib import sha256
from pathlib import Path
import json
import os
import sys

from bifrost_admin import connect
from bifrost_authority import Authority, LOADING
from bifrost_control import digest, marker, pack
from bifrost_dataset import InFlight, Isolated
from bifrost_evidence import Evidence


def _clean(state):
    if state["mode"] != "frozen" or any(side["pending"] for side in state["sides"]):
        raise Isolated("freeze and settle outstanding work on the original authority")


def checkpoint(control, path):
    state, tip = control.current()
    _clean(state)
    for site, side in zip(control.sites, state["sides"]):
        site.read().require(marker(side["stamp"]),side["at"])
    Evidence(control).require_consistent()
    body = pack(dict(format="C19", tip=tip, history=list(control.log.history())))
    if control.current()[1] != tip:
        raise InFlight("history changed during backup")
    with Path(path).open("xb") as out:
        out.write(body)
        out.flush()
        os.fsync(out.fileno())
    return sha256(body).hexdigest()


def _verify(control, path, trusted):
    data = Path(path).read_bytes()
    if sha256(data).hexdigest() != trusted:
        raise Isolated("untrusted, corrupt or obsolete checkpoint")
    image = json.loads(data)
    if (pack(image) != data or set(image) != {"format","tip","history"} or image["format"] != "C19"
            or not isinstance(image["history"],list) or not image["history"]):
        raise Isolated("invalid checkpoint")
    link = bytes(32)
    for n, row in enumerate(image["history"]):
        control._route(row)
        link = digest(n, link, pack(row))
    if link.hex() != image["tip"]:
        raise Isolated("incorrect checkpoint tip")
    _clean(image["history"][-1])
    return image["history"]


def install(control, path, trusted):
    """Load only a frozen image. A loading head cannot be used by ordinary clients."""
    log = control.log
    if not isinstance(log, Authority):
        raise ValueError("destination must be a dedicated TiKV authority")
    history = _verify(control, path, trusted)
    event = ["installed",trusted,log.route.hex(),log.location.hex()]
    loading = LOADING+bytes.fromhex(trusted)
    raw, token = log._read(log.head)[0]
    start = 0
    if raw is None:
        from bifrost_inbox import scan
        if next(scan(log.client, log.prefix, 8), None) is not None:
            raise Isolated("nonempty control namespace")
    elif raw.startswith(loading):
        start = log._header(raw[len(loading):])[0]+1
        if start > len(history):
            raise Isolated("invalid staged ordinal")
    else:
        state, tip = control.current()
        if state["mode"] == "frozen" and state["event"] == event:
            if list(log.history())[:-1] == history:
                return tip
        raise Isolated("occupied or different authority")
    parent = bytes(32)
    for n, row in enumerate(history):
        if n < start:
            header, prev, staged = log._entry(n)
            if (prev != parent or pack(staged) != pack(row)
                    or (n+1 == start and raw != loading+header)):
                raise Isolated("incorrect staging history")
        else:
            token = log._append(token,n,parent,row,loading=loading)
        parent = digest(n,parent,pack(row))
    # A distinct final entry binds this installation. Activation still needs the
    # operator's plan, two marker CASes and full independent reconciliation.
    frozen = dict(history[-1], event=event, plan=None)
    log._append(token,len(history),parent,frozen)
    if list(log.history()) != history+[frozen]:
        raise Isolated("history changed after installation")
    return control.current()[1]


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("config")
    sub = parser.add_subparsers(dest="action",required=True)
    sub.add_parser("checkpoint").add_argument("file")
    load = sub.add_parser("install")
    load.add_argument("file")
    load.add_argument("trusted",help="independently retained latest C19 digest")
    args = parser.parse_args()
    try:
        c = connect(args.config, create=args.action=="install")
        if args.action == "checkpoint":
            print(json.dumps(dict(checkpoint=checkpoint(c,args.file))))
        else:
            print(json.dumps(dict(frozen=install(c,args.file,args.trusted))))
    except Exception as exc:
        print(json.dumps(dict(error=type(exc).__name__)),file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
