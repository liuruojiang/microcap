"""Check the 26-Nov seed's exact source-only transition."""
import copy
import json
from pathlib import Path

import pytest

from scripts import realtime_state_bundle as state
from scripts.stock_input_contract import source_fingerprint


ROOT = Path(__file__).resolve().parents[1]
SHARE_READER = "scripts/share_change_source.py"


@pytest.fixture
def identities():
    fixture = ROOT / "tests/fixtures/nov26_whole_archive_stock_fingerprint.json"
    old = json.loads(fixture.read_bytes())
    return old, dict(old, code=source_fingerprint(ROOT))


def test_original_seed_keeps_its_full_data_identity(identities):
    old, current = identities
    original = copy.deepcopy((old, current))
    assert {name for name, digest in old["code"].items() if current["code"][name] != digest} == {SHARE_READER}
    assert state.stock_input_evidence_matches_validated_source(old, current)
    assert (old, current) == original
    assert not state.stock_input_evidence_matches_validated_source(current, old)


@pytest.mark.parametrize("fault", ["changed_data", "other_seed", "unknown_reader", "other_code"])
def test_unreviewed_changes_still_fail(identities, fault):
    old, current = identities
    if fault == "changed_data":
        current["sha256"] = "a" * 64
    elif fault == "other_seed":
        old["sha256"] = current["sha256"] = "a" * 64
    elif fault == "unknown_reader":
        current["code"][SHARE_READER] = "a" * 64
    else:
        current["code"]["scripts/stock_return_pipeline.py"] = "a" * 64
    assert not state.stock_input_evidence_matches_validated_source(old, current)
