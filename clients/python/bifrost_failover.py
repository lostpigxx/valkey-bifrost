"""Fenced, restartable cold cutover. Keep both deployments out of service until verified."""
from hashlib import sha256
import json
from pathlib import Path

from bifrost_audit import check
from bifrost_authority import Authority
from bifrost_bundle import verify
from bifrost_control import marker, pack, digest
from bifrost_preflight import reconcile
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


def _validate(plan, approval, checkpoint):
    if (plan.get("format") != ("D35" if checkpoint else "D30")
            or plan.get("checkpoint") != checkpoint or sha256(pack(plan)).hexdigest() != approval):
        raise Isolated("unapproved destination")


def plan(old, new, path, trusted, files, *, checkpoint=None, rebind=False):
    if rebind and not checkpoint:
        raise Isolated("control replacement requires a checkpoint")
    manifest = verify(path,trusted,**files)
    if manifest["format"] == "B36" and not checkpoint:
        raise Isolated("B36 requires independent checkpoint approval")
    left, right = (_indexed(cs,manifest) for cs in (old,new))
    tips = _tips(left, right)
    entries = {}
    for key,meta in manifest["controls"].items():
        source,target = left[key],right[key]
        _old(source,meta)
        if _installed(target,files["controls"][key],meta):
            raise Isolated("target already advanced")
        move = target.preview()
        if any((s["at"] == where) != rebind for s, (where, _) in
               zip(source.current()[0]["sides"], move["bases"], strict=True)):
            raise Isolated("unexpected business storage for this recovery mode")
        if checkpoint and _authority(source)[1][:16] == _authority(target)[1][:16]:
            raise Isolated("replacement authority must be independent")
        entries[key] = dict(original=_source(source),authority=_authority(target), move=move)
    inventory = _inventory(files, manifest)
    audit = reconcile(inventory, left, right, entries, tips)
    doc = dict(format="D30",bundle=trusted,targets=entries,audit=audit)
    if checkpoint:
        doc.update(format="D35", checkpoint=checkpoint, rebind=rebind)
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


def _tips(*groups):
    return [{k: c.current()[1] for k, c in group.items()} for group in groups]


def _inventory(files, manifest):
    raw = Path(files["report"]).read_bytes()
    if sha256(raw).hexdigest() != manifest["report"]:
        raise Isolated("inventory changed during recovery")
    return json.loads(raw)


def _sequence(producer, keys, retired, statuses):
    """Recovery can only resume a prefix of the approved global order."""
    members = sorted(set(keys)-{producer})
    if set(retired) != set([producer, *members][:len(retired)]):
        raise Isolated("unexpected retirement order")
    blocked = len(retired) != len(keys)
    for key in [*members, producer]:
        if blocked and statuses[key] != "frozen":
            raise Isolated("out-of-order activation")
        blocked = statuses[key] != "active"


def _group(old, new, path, files, plan, approval, *, checkpoint=None):
    _validate(plan, approval, checkpoint)
    manifest = verify(path, plan["bundle"], **files)
    if manifest["format"] == "B36" and not checkpoint:
        raise Isolated("B36 requires independent checkpoint approval")
    inventory = _inventory(files, manifest)
    left, right = (_indexed(cs, manifest) for cs in (old, new))
    tips = _tips(left, right)
    retired, statuses = {}, {}
    if set(plan["targets"]) != set(left):
        raise Isolated("different approved group")
    for key, meta in manifest["controls"].items():
        entry, file = plan["targets"][key], files["controls"][key]
        c = left[key]
        if _source(c) != entry["original"]:
            raise Isolated("wrong original authority")
        rows = _verify(c, file, meta["digest"])
        if _old(c, meta, approval):
            final = dict(rows[-1], mode="retired28", event=["retired28", meta["tip"], approval])
            retired[key] = digest(len(rows), bytes.fromhex(meta["tip"]), pack(final)).hex()
            if tips[0][key] != retired[key]:
                raise Isolated("unexpected retirement history")
        statuses[key] = _target(right[key], file, meta, entry)
    _sequence(inventory["producer"][4], left, retired, statuses)
    if checkpoint and plan["rebind"]:
        # Both authorities point to the same sites. After the first marker CAS
        # only the approved destination prefix can explain the live markers.
        for key, c in left.items():
            locations = [s["at"] for s in c.current()[0]["sides"]]
            if locations != [site.read().location for site in c.sites] or locations != [
                    at for at, _ in plan["targets"][key]["move"]["bases"]]:
                raise Isolated("control replacement moved a business site")
        if set(retired) == set(left):
            audit = reconcile(inventory, right, right, plan["targets"], [tips[1], tips[1]])
            if _tips(left, right) != tips:
                raise InFlight("control changed during rebinding")
        else:
            audit = reconcile(inventory, left, right, plan["targets"], tips)
    else:
        audit = reconcile(inventory, left, right, plan["targets"], tips)
    if pack(audit) != pack(plan["audit"]):
        raise Isolated("stale reconciliation approval")
    return inventory, manifest, left, right, retired, statuses


def status(old, new, path, files, plan, approval, *, checkpoint=None):
    """Re-read both deployments. This diagnostic is never an activation receipt."""
    _, _, left, _, retired, statuses = _group(old, new, path, files, plan, approval, checkpoint=checkpoint)
    return dict(audit=plan["audit"], original={k: "retired28" if k in retired else "frozen"
                                             for k in left}, destination=statuses)


def fence(old, new, path, files, plan, approval, *, checkpoint=None):
    """All contenders must first win the SAME original producer, regardless of input order."""
    inventory, manifest, left, _, retired, statuses = _group(old, new, path, files, plan, approval, checkpoint=checkpoint)
    if set(statuses.values()) != {"frozen"}:
        raise Isolated("expected untouched destinations")
    producer = inventory["producer"][4]
    for key in [producer, *sorted(left.keys()-{producer})]:
        c, meta = left[key], manifest["controls"][key]
        if key not in retired:
            history = _verify(c, files["controls"][key], meta["digest"])
            with c.log.edit() as state:
                if state != history[-1]:
                    raise InFlight("source changed before fence")
                state.update(mode="retired28", event=["retired28", meta["tip"], approval])
        if not _old(c, meta, approval):
            raise Isolated("unconfirmed fence")
        retired[key] = c.current()[1]
    return dict(format="F28", approval=approval, retired=retired)


def activate(old, new, path, files, plan, approval, receipt, *, checkpoint=None):
    """Require each live, original control chain as well as the independent receipt."""
    inventory, _, _, controls, retired, statuses = _group(old, new, path, files, plan, approval, checkpoint=checkpoint)
    if (set(retired) != set(controls)
            or receipt != dict(format="F28", approval=approval, retired=retired)):
        raise Isolated("all independent original fence acknowledgments required")
    producer = inventory["producer"][4]
    order = [*sorted(controls.keys()-{producer}), producer]
    for key in order:
        if statuses[key] != "active":
            controls[key].rotate(plan["targets"][key]["move"]["plan"])
    *_, after = _group(old, new, path, files, plan, approval, checkpoint=checkpoint)
    if set(after.values()) != {"active"}:
        raise Isolated("incomplete recovery")
    restored = check(controls[producer], [controls[k] for k in order[:-1]])
    for field in ("producer", "version", "head", "members", "history"):
        if inventory[field] != restored[field]:
            raise Isolated("restored obligations differ")
    return restored
