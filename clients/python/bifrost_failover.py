"""Fenced, restartable cold cutover. Keep both deployments out of service until verified."""
from hashlib import sha256
import json
from pathlib import Path

from bifrost_audit import check
from bifrost_authority import Authority
from bifrost_bundle import verify
from bifrost_control import marker, pack
from bifrost_dataset import Isolated, InFlight
from bifrost_evidence import Evidence
from bifrost_transfer import _verify


def _indexed(controls, manifest):
    routes = {}
    for c in controls:
        state,_ = c.current()
        identity = [*c.route, *(marker(s["stamp"]).dataset.hex() for s in state["sides"])]
        k = identity[4]
        if k in routes or manifest["controls"].get(k,{}).get("identity")!=identity:
            raise Isolated("wrong or duplicate route")
        routes[k] = c
    if set(routes)!=set(manifest["controls"]):
        raise Isolated("incomplete restore group")
    return routes


def _authority(c):
    if not isinstance(c.log,Authority):
        raise Isolated("install on an independent shared authority first")
    return [c.log.route.hex(),c.log.location.hex()]


def _source(c):
    if isinstance(c.log,Authority):
        return ["shared",*_authority(c)]
    info = c.log.path.stat()
    return ["sqlite",info.st_dev,info.st_ino]


def _old(c, meta, approval=None):
    state, tip = c.current()
    if state["mode"]=="frozen":
        if tip!=meta["tip"] or c.preview()["tip"]!=tip:
            raise Isolated("source no longer matches freeze")
        return False
    if (not approval or state["mode"]!="retired28"
            or state["event"]!=["retired28",meta["tip"],approval]):
        raise Isolated("source not fenced for this destination")
    return True


def _installed(c, file, meta):
    route, location = _authority(c)
    history = _verify(c,file,meta["digest"])
    installed = dict(history[-1],event=["installed",meta["digest"],route,location],plan=None)
    rows = list(c.log.history())
    if rows[:len(history)+1]!=[*history,installed]:
        raise Isolated("unexpected installed control history")
    return rows[len(history)+1:]


def _validate(plan, approval):
    if plan.get("format")!="D28" or sha256(pack(plan)).hexdigest()!=approval:
        raise Isolated("unapproved destination")


def plan(old, new, path, trusted, files):
    manifest = verify(path,trusted,**files)
    left, right = (_indexed(cs,manifest) for cs in (old,new))
    entries = {}
    for key,meta in manifest["controls"].items():
        source,target = left[key],right[key]
        _old(source,meta)
        if _installed(target,files["controls"][key],meta):
            raise Isolated("target already advanced")
        move = target.preview()
        if any(s["at"]==where for s,(where,_) in zip(source.current()[0]["sides"],move["bases"])):
            raise Isolated("destination must use distinct physical storage")
        entries[key] = dict(original=_source(source),authority=_authority(target), move=move)
    doc = dict(format="D28",bundle=trusted,targets=entries)
    return dict(plan=doc,approval=sha256(pack(doc)).hexdigest())


def _target(c, file, meta, entry):
    move = entry["move"]
    if entry["authority"]!=_authority(c):
        raise Isolated("changed destination authority")
    tail = _installed(c,file,meta)
    state,tip = c.current()
    if not tail:
        if c.preview()!=move:
            raise Isolated("stale destination approval")
        return "frozen"
    if tail[-1]!=state or any(s["plan"]!=move["plan"] for s in tail):
        raise Isolated("unapproved transition")
    expected = [["rotate",move["plan"]],["fenced",0,False,None],
                ["fenced",1,False,None],["activated",move["plan"]]]
    if [r["event"] for r in tail]!=expected[:len(tail)]:
        raise Isolated("unexpected traffic or handoff")
    if len(tail)==4:
        c.check(move["generation"])
        Evidence(c).require_consistent()
        return "active"
    if state["mode"]!="changing":
        raise Isolated("expected a partial handoff")
    for site,side,(where,original) in zip(c.sites,state["sides"],move["bases"]):
        view = site.read()
        options = {side["stamp"],*side.get("next",{}).values()}
        if view.location!=where or not view.stamp or view.stamp.encode().hex() not in options:
            raise Isolated("different partial target")
    if c.current()[1]!=tip:
        raise InFlight("target changed")
    return "changing"


def _group(new, path, files, plan, approval):
    _validate(plan,approval)
    manifest = verify(path,plan["bundle"],**files)
    controls = _indexed(new,manifest)
    statuses = {}
    for k,c in controls.items():
        statuses[k] = _target(c,files["controls"][k],manifest["controls"][k],plan["targets"][k])
    return manifest,controls,statuses


def fence(old,new,path,files,plan,approval):
    """Irreversibly retire the frozen old SDK routes. A partial fence grants no handoff."""
    manifest,_,statuses = _group(new,path,files,plan,approval)
    if set(statuses.values())!={"frozen"}:
        raise Isolated("expected untouched destinations")
    left = _indexed(old,manifest)
    for key,c in left.items():
        if _source(c)!=plan["targets"][key]["original"]:
            raise Isolated("wrong original authority")
        _old(c,manifest["controls"][key],approval)
    receipt = {}
    for key,c in left.items():
        meta = manifest["controls"][key]
        if not _old(c,meta,approval):
            history = _verify(c,files["controls"][key],meta["digest"])
            with c.log.edit() as state:
                if state!=history[-1]:
                    raise InFlight("source changed before fence")
                state.update(mode="retired28",event=["retired28",meta["tip"],approval])
        if not _old(c,meta,approval):
            raise Isolated("unconfirmed fence")
        receipt[key] = c.current()[1]
    return dict(format="F28",approval=approval,retired=receipt)


def activate(old,new,path,files,plan,approval,receipt):
    """Read an independent fence receipt. Resume only the exact approved plan."""
    from bifrost_control import digest
    manifest,controls,statuses = _group(new,path,files,plan,approval)
    expected = {}
    for key,meta in manifest["controls"].items():
        rows = _verify(controls[key],files["controls"][key],meta["digest"])
        final = dict(rows[-1],mode="retired28",event=["retired28",meta["tip"],approval])
        expected[key] = digest(len(rows),bytes.fromhex(meta["tip"]),pack(final)).hex()
    if receipt!=dict(format="F28",approval=approval,retired=expected):
        raise Isolated("all independent original fence acknowledgments required")
    # A self-consistent document alone cannot prove the fence actually committed.
    for key,c in _indexed(old,manifest).items():
        if (_source(c)!=plan["targets"][key]["original"]
                or c.current()[0]["mode"]!="retired28" or c.current()[1]!=expected[key]):
            raise Isolated("original authority has not confirmed the fence")
    inventory = json.loads(Path(files["report"]).read_bytes())
    producer = inventory["producer"][4]
    # The producer opens last. No workers may be admitted until reconciliation.
    order = [*sorted(controls.keys()-{producer}),producer]
    for key in order:
        if statuses[key]!="active":
            controls[key].rotate(plan["targets"][key]["move"]["plan"])
    _,_,after = _group(new,path,files,plan,approval)
    if set(after.values())!={"active"}:
        raise Isolated("incomplete recovery")
    restored = check(controls[producer],[controls[k] for k in order[:-1]])
    for field in ("producer","version","head","members","history"):
        if inventory[field]!=restored[field]:
            raise Isolated("restored obligations differ")
    return restored
