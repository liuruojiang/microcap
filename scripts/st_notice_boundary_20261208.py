"""Validate two exact December notice catalog observations with original issuer PDFs."""
from hashlib import sha256
import json
from pathlib import Path

from scripts.st_notice_boundary_20261111 import _projection
from scripts.st_notice_boundary_20261117 import canonical, stable
from scripts.st_notice_evidence import StNoticeEvidenceError

DIRECTORY = "data/st_notice_boundary_reviews/reviewed_20261208"
REGISTRY_SHA256 = "0b763d5e5e9b31fda83077ad9d215fbfe9a90cf52e6109b0d31a876dff48a0d9"
ARTIFACTS = ('AN202612021832300828.pdf', 'AN202612021832300828.receipt.json', 'AN202612041832379885.pdf', 'AN202612041832379885.receipt.json', 'AN202612041832390386.pdf', 'AN202612041832390386.receipt.json', 'AN202612041832390793.pdf', 'AN202612041832390793.receipt.json', 'AN202612071832450102.pdf', 'AN202612071832450102.receipt.json')
KNOWN_PREDECESSORS = ('ba84b0f572741293d616f1cfb06c935637e8b7dc5b9b6d8bdff7f6975bb73319', '30e48eff8a881e42bd37a904c81786f74f381a63e4b36ccee2378fb60b3d35e1')
SOURCE_FILES = ["scripts/st_notice_boundary_20261208.py", f"{DIRECTORY}/registry.json"]
SOURCE_FILES += [f"{DIRECTORY}/{name}" for name in ARTIFACTS]


def digest(raw):
    return sha256(raw).hexdigest()


def reviewed_boundary(previous, current, precision):
    old_stable = stable(previous)
    old_sha = digest(canonical(old_stable))
    if old_sha not in KNOWN_PREDECESSORS:
        return None
    folder = Path(__file__).resolve().parents[1] / DIRECTORY
    raw = (folder / "registry.json").read_bytes()
    if digest(raw) != REGISTRY_SHA256:
        raise StNoticeEvidenceError("December notice source review changed")
    registry = json.loads(raw)
    current_stable = stable(current)
    new_sha = digest(canonical(current_stable))
    profile = next((v for v in registry["profiles"].values()
                    if v["old_sha"] == old_sha and v["new_sha"] == new_sha), None)
    if profile is None:
        return None
    if set(registry["files"]) != set(ARTIFACTS):
        raise StNoticeEvidenceError("December notice evidence inventory changed")
    for name, expected in registry["files"].items():
        if digest((folder / name).read_bytes()) != expected:
            raise StNoticeEvidenceError("Original December notice document changed: " + name)
    if previous.keys() - current.keys() or sorted(current.keys() - previous.keys()) != profile["added"]:
        raise StNoticeEvidenceError("December notice identity set changed")
    # All other rows already match the recorded stable snapshots and continue
    # through the native display-time check below. Only the reviewed rows
    # are eligible for any field-level exception.
    affected = profile["reviewed"]
    before_projection = _projection({key: previous[key] for key in affected if key in previous})
    after_projection = _projection({key: current[key] for key in affected})
    if before_projection or after_projection or digest(canonical(before_projection)) != profile["risk_projection_sha"]:
        raise StNoticeEvidenceError("December reviewed row has point-in-time ST semantics")

    comparison = {identity: current[identity] for identity in previous}
    for identity, review in profile["reviewed"].items():
        if (old_stable.get(identity) != review["row_before"]
                or current_stable[identity] != review["row_after"]
                or _projection({identity: current[identity]})):
            raise StNoticeEvidenceError("December reviewed notice row changed: " + identity)
        if identity in profile["changed"]:
            before = previous[identity]
            if _projection({identity: before}):
                raise StNoticeEvidenceError("December reviewed notice has ST semantics")
            comparison[identity] = {**current[identity], **{name: before[name] for name in profile["changed"][identity]}}
    result = precision(previous, comparison)
    changed = sorted((set(current) - set(previous)) |
                     {identity for identity in previous if previous[identity] != current[identity]})
    return dict(result, policy="exact_dec03_dec04_catalog_observation_20261208_v1",
                changed_event_count=len(changed), changed_event_ids_sha256=digest(canonical(changed)),
                review_registry_sha256=REGISTRY_SHA256, reviewed_metadata_changed_ids=sorted(profile["changed"]),
                reviewed_non_st_added_ids=profile["added"], native_risk_projection_sha256=profile["risk_projection_sha"],
                reviewed_rows_risk_projection_unchanged=True, original_archive_boundary_preserved=True,
                historical_state_rewrite_authorized=False)