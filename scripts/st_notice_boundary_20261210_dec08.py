"""Exact Dec 8 catalog transport comparison; never rewrites prior ST history."""
from pathlib import Path
from scripts.st_notice_boundary_20261111 import _projection
from scripts.st_notice_boundary_20261117 import canonical, stable
from scripts.st_notice_evidence import StNoticeEvidenceError
from hashlib import sha256

ARCHIVE = "data/st_notice_boundary_reviews/reviewed_20261210_dec08"
OLD = "AN202612071832443417"
NEW = "AN202612101832576364"
RENAMED = ("AN202612071832452470", "AN202612071832452471")
BEFORE = "69d490867eff4008aacabb9ecc06aec27793249f80ed9a3695b33a8778508dc7"
AFTER = "39406123b3b16108933c3274467e1fc05577bce54ee8e9bc00a034fb3510f2a3"
DOCUMENTS = {
    NEW: (158508, "aee7b7718d8169c4fa1a3fd45af992b79a9c59ac2b8225b8b541ed7e949e5e8d"),
    RENAMED[0]: (116925, "33482f43e3e2890e28440d8581c89ae2ba002dd2ed0f2b9ae3190049b173e1fe"),
    RENAMED[1]: (396549, "290be11c0b840f2b3d15df7a5ed27a91fba3daa777a916537ad619761e89f75f"),
}
SOURCE_FILES = ["scripts/st_notice_boundary_20261210_dec08.py"] + [
    f"{ARCHIVE}/{identity}.pdf" for identity in DOCUMENTS
]


def digest(raw):
    return sha256(raw).hexdigest()


def require(ok, why):
    if not ok:
        raise StNoticeEvidenceError("Exact Dec 8 catalog review: " + why)


def _stocks(row):
    return {obj["stock_code"] for obj in row["codes"]}


def reviewed_boundary(previous, current, precision):
    old, new = stable(previous), stable(current)
    if digest(canonical(old)) != BEFORE or digest(canonical(new)) != AFTER:
        return None
    require(len(old) == len(new) == 1914, "snapshot count differs")
    require(old.keys()-new.keys()=={OLD} and new.keys()-old.keys()=={NEW},
            "catalog replacement identity differs")
    require({k for k in old.keys() & new.keys() if old[k] != new[k]} == set(RENAMED),
            "metadata change identity differs")
    for field in ("title", "notice_date", "columns"):
        require(old[OLD][field] == new[NEW][field], "replacement changed document metadata")
    require(_stocks(old[OLD]) == _stocks(new[NEW]) == {"300568"}, "replacement issuer differs")
    for identity in RENAMED:
        require({f for f in old[identity].keys() | new[identity].keys()
                 if old[identity].get(f) != new[identity].get(f)} == {"codes"}
                and _stocks(old[identity]) == _stocks(new[identity]) == {"603268"},
                "ordinary rename fields differ")
    before = {k: previous[k] for k in (*RENAMED, OLD)}
    after = {k: current[k] for k in (*RENAMED, NEW)}
    require(not _projection(before) and not _projection(after), "change has point-in-time ST semantics")
    root = Path(__file__).resolve().parents[1] / ARCHIVE
    for identity, (size, expected) in DOCUMENTS.items():
        raw = (root / f"{identity}.pdf").read_bytes()
        require(len(raw) == size and digest(raw) == expected and raw.startswith(b"%PDF-")
                and b"%%EOF" in raw[-4096:], "original public issuer document differs")

    # The incoming provider ID is compared as a catalog replacement ONLY.
    # Preserve the prior archived record. No normalized row is written back.
    common = {k: v for k, v in previous.items() if k != OLD}
    comparison = {k: current[k] for k in common}
    for identity in RENAMED:
        comparison[identity] = {**current[identity], "codes": previous[identity]["codes"]}
    result = precision(common, comparison)
    changed = sorted({OLD, NEW} | {k for k in common if common[k] != current[k]})
    return dict(result, policy="exact_dec08_catalog_id_and_issuer_rename_observation_v1",
                precision_changed_event_count=result["changed_event_count"],
                changed_event_count=len(changed), changed_event_ids_sha256=digest(canonical(changed)),
                reviewed_non_st_added_ids=[NEW], reviewed_non_st_removed_ids=[OLD],
                reviewed_metadata_changed_ids=sorted(RENAMED),
                previous_stable_native_sha256=BEFORE, current_stable_native_sha256=AFTER,
                reviewed_rows_risk_projection_unchanged=True, original_archive_boundary_preserved=True,
                historical_state_rewrite_authorized=False)
