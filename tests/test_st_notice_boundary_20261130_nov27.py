from copy import deepcopy
from hashlib import sha256

import pytest

from scripts import st_notice_boundary_20261130_nov27 as review
from scripts.st_notice_refresh import _precision_drift_only
from scripts.st_notice_evidence import StNoticeEvidenceError


def fixture_rows(monkeypatch):
    old = {str(i): {"title": "其他公告", "display_time": "2026-11-26 16:00:01:100"}
           for i in range(1500)}
    old[review.IDENTITY] = {
        "title": "上海艾录:关于变更经营范围、注册地址及修订章程、董事会议事规则的公告",
        "notice_date": "2026-11-27 00:00:00",
        "display_time": "2026-11-26 16:00:05:526",
        "codes": [{"stock_code": "301062", "ann_type": "A,CYB"}],
        "columns": [{"column_code": "003013002", "column_name": "法人/董事长/总经理变更"}],
    }
    new = deepcopy(old)
    new[review.IDENTITY]["columns"] = [{"column_code": "003014", "column_name": "其它"}]
    new[review.IDENTITY]["display_time"] = "2026-11-26 16:00:05:426"
    monkeypatch.setattr(review, "PREVIOUS", sha256(review.canonical(review.stable(old))).hexdigest())
    monkeypatch.setattr(review, "OBSERVED", sha256(review.canonical(review.stable(new))).hexdigest())
    return old, new


def test_exact_scope_keeps_original_document_and_history(monkeypatch):
    old, new = fixture_rows(monkeypatch)
    before = deepcopy((old, new))
    result = review.reviewed_boundary(old, new, _precision_drift_only)
    assert result["risk_projection_unchanged"] is True
    assert result["historical_state_rewrite_authorized"] is False
    assert result["reviewed_catalog_classification"] == [review.IDENTITY]
    assert result["changed_event_count"] == 1
    assert (old, new) == before


def test_review_rejects_other_content_and_ineligible_precision(monkeypatch):
    old, new = fixture_rows(monkeypatch)
    altered = deepcopy(new)
    altered[review.IDENTITY]["title"] = "上海艾录:实施退市风险警示"
    assert review.reviewed_boundary(old, altered, _precision_drift_only) is None
    new[review.IDENTITY]["display_time"] = "2026-11-26 16:00:06:526"
    with pytest.raises(StNoticeEvidenceError):
        review.reviewed_boundary(old, new, _precision_drift_only)
