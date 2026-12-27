"""Cold restore preflight. The caller holds the latest manifest digest independently."""
from hashlib import sha256
from pathlib import Path
import json
import os

from bifrost_control import pack, digest, marker
from bifrost_dataset import Isolated


def hashfile(file):
    h = sha256()
    with Path(file).open("rb") as src:
        while block := src.read(1048576):
            h.update(block)
    return h.hexdigest()


def _checkpoint(file, identity, tip):
    raw = Path(file).read_bytes()
    image = json.loads(raw)
    if (pack(image)!=raw or image["format"]!="C19" or not image["history"]
            or set(image)!={"format","tip","history"}):
        raise Isolated("invalid control image")
    parent = bytes(32)
    for n, state in enumerate(image["history"]):
        if [*state["route"], *(marker(s["stamp"]).dataset.hex() for s in state["sides"])] != identity:
            raise Isolated("foreign backup route")
        parent = digest(n,parent,pack(state))
    if (state["mode"]!="frozen" or any(side["pending"] for side in state["sides"])
            or state["event"]!=["freeze"] or image["tip"]!=parent.hex()
            or n<1 or tip!=digest_before_freeze(image["history"])):
        raise Isolated("expected the audited tip immediately before freeze")
    return image["tip"]


def digest_before_freeze(history):
    parent = bytes(32)
    for n,state in enumerate(history[:-1]):
        parent = digest(n,parent,pack(state))
    return parent.hex()


def describe(report, business, controls, sqlite):
    """Ordered paths follow the audit inventory. No file path comes from an image."""
    data = json.loads(Path(report).read_bytes())
    if sha256(pack({k:v for k,v in data.items() if k!="digest"})).hexdigest()!=data["digest"]:
        raise Isolated("damaged inventory")
    identities = [data["producer"], *(v["identity"] for v in data["members"].values())]
    # JSON canonicalization sorts the members by dataset. Keep the source
    # order explicit so a reordered file list cannot substitute a peer.
    keyed = {r[4]: r for r in identities}
    if len(keyed)!=len(identities) or set(controls)!=set(keyed):
        raise Isolated("missing or repeated checkpoint")
    if set(sqlite)!={k for k,r in keyed.items() if bytes.fromhex(r[3]).startswith(b"sqlite:")}:
        raise Isolated("expected the exact SQLite inventory")
    with Path(business).open("rb") as src:
        if src.read(8)!=b"BFRST009":
            raise Isolated("expected v9")
    meta = {}
    for key,file in controls.items():
        tip = _checkpoint(file,keyed[key],data["frontier"][key])
        meta[key] = dict(tip=tip, digest=hashfile(file), identity=keyed[key])
    return dict(format="B25", report=hashfile(report), business=hashfile(business),
                controls=meta, sqlite={k:hashfile(f) for k,f in sqlite.items()})


def seal(path, **files):
    raw = pack(describe(**files))
    with Path(path).open("xb") as out:
        out.write(raw)
        out.flush()
        os.fsync(out.fileno())
    return sha256(raw).hexdigest()


def verify(path, trusted, **files):
    raw = Path(path).read_bytes()
    if sha256(raw).hexdigest()!=trusted:
        raise Isolated("wrong bundle pin")
    manifest = json.loads(raw)
    for field in ("report","business"):
        if hashfile(files[field])!=manifest[field]:
            raise Isolated("different snapshot")
    for group in ("controls","sqlite"):
        pins = manifest[group]
        if set(files[group])!=set(pins):
            raise Isolated("incomplete snapshot")
        for key,file in files[group].items():
            expected = pins[key] if group=="sqlite" else pins[key]["digest"]
            if hashfile(file)!=expected:
                raise Isolated("different component")
    if pack(describe(**files)) != raw:
        raise Isolated("inconsistent manifest")
    return manifest
