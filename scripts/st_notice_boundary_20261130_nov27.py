"""Exact re-observation of the November 27 non-risk issuer catalog."""

from copy import deepcopy
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path

from scripts.st_notice_boundary_20261111 import _selectors
from scripts.st_notice_boundary_20261117 import canonical, stable
from scripts.st_notice_evidence import StNoticeEvidenceError

PREVIOUS = "ee066648c9114597fa5bd2fb4f1f1f5c62e678d6309bf0e01bb317c1d4f8905c"
OBSERVED = "015a51a0ccec443b1f01fa7d4d2d428409b2b4b4a74909b5a6e75a607a285557"
IDENTITY = "AN202611261832065535"
DOCUMENT_SHA = "080eb8516054feae2daeb05b02f8bae3d87160b603c4c311be9ad7c6574d1def"
DOCUMENT_DIR = "data/st_notice_boundary_reviews/reviewed_20261130_nov27"
SOURCE_FILES = ["scripts/st_notice_boundary_20261130_nov27.py",
                f"{DOCUMENT_DIR}/{IDENTITY}.pdf", f"{DOCUMENT_DIR}/{IDENTITY}.receipt.json"]


def verify_document():
    root = Path(__file__).resolve().parents[1] / DOCUMENT_DIR
    raw = (root / f"{IDENTITY}.pdf").read_bytes()
    receipt = json.loads((root / f"{IDENTITY}.receipt.json").read_bytes())
    url = f"https://pdf.dfcfw.com/pdf/H2_{IDENTITY}_1.pdf"
    start = datetime.fromisoformat(receipt["observed_start"])
    end = datetime.fromisoformat(receipt["observed_end"])
    if (sha256(raw).hexdigest() != DOCUMENT_SHA or not raw.startswith(b"%PDF-")
            or b"%%EOF" not in raw[-1024:] or receipt["url"] != url
            or receipt["actual_url"] != url or receipt["http_status"] != 200
            or receipt["tls_verification"] is not True or receipt["raw_sha256"] != DOCUMENT_SHA
            or receipt["bytes"] != len(raw) or start.tzinfo is None or end.tzinfo is None
            or not datetime.fromisoformat("2026-11-30T15:00:00+08:00") <= start <= end <= datetime.now(timezone.utc)):
        raise StNoticeEvidenceError("Exact Shanghai Ailu source document differs")


def reviewed_boundary(previous, current, precision):
    if (sha256(canonical(stable(previous))).hexdigest() != PREVIOUS
            or sha256(canonical(stable(current))).hexdigest() != OBSERVED):
        return None
    from microcap_top100_mom16_biweekly_live_v2_0 import freq_mod
    old, new = previous[IDENTITY], current[IDENTITY]
    if (len(previous) != 1501 or previous.keys() != current.keys()
            or old["notice_date"] != "2026-11-27 00:00:00"
            or old["title"] != "上海艾录:关于变更经营范围、注册地址及修订章程、董事会议事规则的公告"
            or _selectors(old) or _selectors(new)
            or freq_mod.classify_st_notice_risk_actions(old["title"])
            or freq_mod.classify_st_notice_risk_actions(new["title"])):
        raise StNoticeEvidenceError("Reviewed November 27 catalog difference changes an ST action")
    # Check every other field, event and display-time change under the original
    # strict precision rule. The original observed rows remain untouched.
    preserved = deepcopy(current)
    preserved[IDENTITY]["columns"] = deepcopy(old["columns"])
    result = precision(previous, preserved)
    verify_document()
    changed = sorted(identity for identity in previous if previous[identity] != current[identity])
    return dict(result, policy="exact_nov27_catalog_classification_20261130_v1",
                risk_projection_unchanged=True, boundary_native_content_unchanged=False,
                historical_state_rewrite_authorized=False,
                precision_changed_event_count=result["changed_event_count"],
                changed_event_count=len(changed),
                changed_event_ids_sha256=sha256(canonical(changed)).hexdigest(),
                reviewed_catalog_classification=[IDENTITY], current_stable_native_sha256=OBSERVED)
