"""Adjudicate the reviewed December 2, 2026 provider catalog observations."""
from hashlib import sha256
import json
from pathlib import Path

from scripts.st_notice_boundary_20261111 import _projection
from scripts.st_notice_boundary_20261117 import canonical, stable
from scripts.st_notice_evidence import StNoticeEvidenceError

DIRECTORY = "data/st_notice_boundary_reviews/reviewed_20261207_dec02"
REGISTRY_SHA256 = "e73c938377139a6e09a6edd086754b911fcf174d703728b44b33a7fcb8b45e48"
PREVIOUS_STABLE = "caffe049cc77ab12f124440d28ebffe23280c195060c1fbf32310be026f9524b"
CURRENT_STABLE = "b7a0d6a5933371f5c9c775d7043198aee6bcc8d9013d8981475de44fb650479d"
ARTIFACTS = ('AN202612011832266075.issuer.json', 'AN202612011832266075.pdf', 'AN202612011832266075.receipt.json', 'AN202612011832266080.issuer.json', 'AN202612011832266080.pdf', 'AN202612011832266080.receipt.json', 'AN202612011832266115.issuer.json', 'AN202612011832266115.pdf', 'AN202612011832266115.receipt.json', 'AN202612011832267178.issuer.json', 'AN202612011832267178.receipt.json', 'AN202612011832267178.txt', 'AN202612011832267735.issuer.json', 'AN202612011832267735.pdf', 'AN202612011832267735.receipt.json', 'AN202612011832267839.issuer.json', 'AN202612011832267839.pdf', 'AN202612011832267839.receipt.json')
SOURCE_FILES = ["scripts/st_notice_boundary_20261207_dec02.py", f"{DIRECTORY}/registry.json"]
SOURCE_FILES += [f"{DIRECTORY}/{name}" for name in ARTIFACTS]


def digest(raw):
    return sha256(raw).hexdigest()


def reviewed_boundary(previous, current, precision):
    if (digest(canonical(stable(previous))) != PREVIOUS_STABLE
            or digest(canonical(stable(current))) != CURRENT_STABLE):
        return None
    folder = Path(__file__).resolve().parents[1] / DIRECTORY
    raw = (folder / "registry.json").read_bytes()
    if digest(raw) != REGISTRY_SHA256:
        raise StNoticeEvidenceError("December 2 exact notice review changed")
    record = json.loads(raw)
    if set(record["files"]) != set(ARTIFACTS):
        raise StNoticeEvidenceError("December 2 notice evidence inventory changed")
    for name, expected in record["files"].items():
        if digest((folder / name).read_bytes()) != expected:
            raise StNoticeEvidenceError("December 2 original report evidence changed: " + name)
    if previous.keys() != current.keys() or _projection(previous) != _projection(current):
        raise StNoticeEvidenceError("December 2 point-in-time ST projection changed")
    comparison = dict(current)
    for identity, change in record["changed"].items():
        before, after = previous[identity], current[identity]
        field = change["field"]
        if (before["notice_date"] != "2026-12-02 00:00:00"
                or before[field] != change["before"] or after[field] != change["after"]
                or _projection({identity: before}) or _projection({identity: after})):
            raise StNoticeEvidenceError("December 2 exact notice observation changed: " + identity)
        comparison[identity] = dict(after, **{field: before[field]})
    result = precision(previous, comparison)
    changed = sorted(k for k in previous if previous[k] != current[k])
    return dict(result, policy="exact_dec02_catalog_observation_20261207_v1",
                changed_event_count=len(changed), changed_event_ids_sha256=digest(canonical(changed)),
                review_registry_sha256=REGISTRY_SHA256, reviewed_metadata_changed_ids=sorted(record["changed"]),
                risk_projection_unchanged=True, original_archive_boundary_preserved=True,
                historical_state_rewrite_authorized=False)
