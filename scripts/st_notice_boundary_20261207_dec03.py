"""Review the exact December 3 notice catalog re-observed on December 7."""

from hashlib import sha256
from pathlib import Path

from scripts.st_notice_boundary_20261111 import _projection
from scripts.st_notice_boundary_20261117 import canonical, stable
from scripts.st_notice_evidence import StNoticeEvidenceError, is_equity_issuer

NOTICE_ID = "AN202612021832300828"
PREVIOUS_STABLE = "ba84b0f572741293d616f1cfb06c935637e8b7dc5b9b6d8bdff7f6975bb73319"
CURRENT_STABLE = "a2a3c5f2b3afa75b0859108331f9301d5d7c35ead3511ad34f28efc53f1d6ae4"
DOCUMENT_SHA256 = "410d31a5903da92ee4889363c038d66146d16e5f6d2180e846de60d76e92b552"
DOCUMENT_DIR = "data/st_notice_boundary_reviews/reviewed_20261207_dec03"
SOURCE_FILES = [
    "scripts/st_notice_boundary_20261207_dec03.py",
    f"{DOCUMENT_DIR}/{NOTICE_ID}.pdf",
    f"{DOCUMENT_DIR}/{NOTICE_ID}.receipt.json",
    f"{DOCUMENT_DIR}/CNINFO_1225702688.receipt.json",
]


def digest(raw):
    return sha256(raw).hexdigest()


def reviewed_boundary(previous, current, precision):
    if (digest(canonical(stable(previous))) != PREVIOUS_STABLE
            or digest(canonical(stable(current))) != CURRENT_STABLE):
        return None

    document = (Path(__file__).resolve().parents[1] / DOCUMENT_DIR / f"{NOTICE_ID}.pdf").read_bytes()
    before, after = previous[NOTICE_ID], current[NOTICE_ID]
    if (digest(document) != DOCUMENT_SHA256
            or before["notice_date"] != "2026-12-03 00:00:00"
            or not is_equity_issuer(before, "688150")
            or not is_equity_issuer(after, "688150")
            or is_equity_issuer(after, "118077")
            or after["codes"][1:] != before["codes"]
            or after["codes"][0]["stock_code"] != "118077"
            or after["codes"][0]["ann_type"] != "KZZ,Bond"
            or after["columns"] != [*before["columns"], {
                "column_code": "003009001002", "column_name": "跟踪评级公告"
            }]
            or _projection({NOTICE_ID: before})
            or _projection({NOTICE_ID: after})):
        raise StNoticeEvidenceError("Reviewed December 3 bond catalog observation differs")

    # Normalize only the added bond metadata in the comparison. The archive and
    # the source page retain their respective original rows.
    comparison = dict(current)
    comparison[NOTICE_ID] = dict(after, codes=before["codes"], columns=before["columns"])
    result = precision(previous, comparison)
    changed = sorted(identity for identity in previous if previous[identity] != current[identity])
    return dict(
        result,
        policy="exact_dec03_bond_catalog_reobservation_20261207_v1",
        changed_event_count=len(changed),
        changed_event_ids_sha256=digest(canonical(changed)),
        reviewed_metadata_changed_ids=[NOTICE_ID],
        bond_document_sha256=DOCUMENT_SHA256,
        original_archive_boundary_preserved=True,
        historical_state_rewrite_authorized=False,
    )
