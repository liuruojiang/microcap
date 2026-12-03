"""Review the exact December 1 catalog re-observation on December 3."""

from copy import deepcopy
from hashlib import sha256
from pathlib import Path

from scripts.st_notice_boundary_20261111 import _selectors
from scripts.st_notice_boundary_20261117 import canonical, stable
from scripts.st_notice_evidence import StNoticeEvidenceError

PREVIOUS = "53ab06f93809f9f4f901fafb38953b9e60b3432c7d7e877b38a5f5bed6cc5b92"
OBSERVED = "1b16006fa5365fa5037058f272de5b111bce74bae7eab30d39df81d53613841b"
APPLICATION = "AN202611301832215402"
BOARD = "AN202611301832215403"
CONFIRMED_WITHDRAWAL = "AN202612011832263023"
DOCUMENTS = {
    APPLICATION: "6fc14946371af5853b4b3174e391404828a0860a3070b86793aecd20fe8297d7",
    BOARD: "7e02127ce770c0643534e299d8e6227e6b84fc8954a3f272e10ac5dd6109160b",
    CONFIRMED_WITHDRAWAL: "40b9b243be8df45e6318f3d8adba355fdc3b4ecd1d89814c7d20885bd655f706",
}
DOCUMENT_DIR = "data/st_notice_boundary_reviews/reviewed_20261203_dec01"
SOURCE_FILES = ["scripts/st_notice_boundary_20261203_dec01.py"] + [
    f"{DOCUMENT_DIR}/{identity}.pdf" for identity in DOCUMENTS
]


def digest(raw):
    return sha256(raw).hexdigest()


def reviewed_boundary(previous, current, precision, review_non_equity_catalog):
    if (digest(canonical(stable(previous))) != PREVIOUS
            or digest(canonical(stable(current))) != OBSERVED):
        return None

    from microcap_top100_mom16_biweekly_live_v2_0 import freq_mod

    documents = Path(__file__).resolve().parents[1] / DOCUMENT_DIR
    for identity, expected in DOCUMENTS.items():
        raw = (documents / f"{identity}.pdf").read_bytes()
        if (digest(raw) != expected or not raw.startswith(b"%PDF-")
                or b"%%EOF" not in raw[-1024:]):
            raise StNoticeEvidenceError("December 1 boundary issuer document changed")

    comparison = deepcopy(current)
    for identity, selected_symbols in ((APPLICATION, {"000698"}), (BOARD, set())):
        old, new = previous[identity], current[identity]
        before, after = _selectors(old), _selectors(new)
        if (old["notice_date"] != "2026-12-01 00:00:00"
                or old["codes"][0]["stock_code"] != "000698"
                or old["codes"][0]["short_name"] != "ST沈化"
                or new["codes"][0]["short_name"] != "沈阳化工"
                or set(before) != selected_symbols or before != after
                or freq_mod.classify_st_notice_risk_actions(old["title"])
                or freq_mod.classify_st_notice_risk_actions(new["title"])):
            raise StNoticeEvidenceError("December 1 boundary would alter the original ST notice")
        comparison[identity]["codes"][0]["short_name"] = old["codes"][0]["short_name"]

    result = review_non_equity_catalog(previous, comparison, precision)
    if result is None:
        raise StNoticeEvidenceError("December 1 reviewed BSE catalog transition differs")
    changed = sorted(identity for identity in previous if previous[identity] != current[identity])
    return dict(
        result,
        policy="exact_dec01_catalog_reobservation_20261203_v1",
        changed_event_count=len(changed),
        changed_event_ids_sha256=digest(canonical(changed)),
        reviewed_issuer_short_name_ids=[APPLICATION, BOARD],
        issuer_document_sha256=dict(DOCUMENTS),
        current_stable_native_sha256=OBSERVED,
        original_archive_boundary_preserved=True,
        historical_state_rewrite_authorized=False,
    )
