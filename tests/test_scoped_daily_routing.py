"""Daily scoped handoff routing. All artifacts here are isolated software fixtures."""
import json

import pytest

from scripts import scoped_native_consumer as native
from scripts import scoped_source_consumer as sources
from scripts import top100_delivery as delivery


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(sources.encode(value))


@pytest.fixture
def receiver(tmp_path, monkeypatch):
    monkeypatch.setattr(delivery, "independent_target", lambda _: "2026-12-02")
    marker = tmp_path / native.ACTIVE
    ref = ["previous.json", "9" * 64]
    write(tmp_path / native.POINTER_PATH, {"manifest_path": ref[0], "manifest_sha256": ref[1]})
    write(marker, {"target": "2026-12-01", "schema": "native_scoped_metadata_adoption_v1",
                   "status": "complete", "authority": ref})
    write(tmp_path / "outputs" / delivery.BASE_FILES["proxy_meta"], {
        "end_date": "2026-12-01",
        "scoped_metadata_adoption": {"path": native.ACTIVE, "sha256": sources.sha(marker.read_bytes())}
    })
    return tmp_path


def stage(root, target, digest, **receipt_changes):
    parent = root / ".microcap_index_cache/local_input_imports" / digest
    receipt = dict(target=target, source_bundle_sha256=digest, status="native_sources_staged",
                   production_pointers_changed=False, native_late_adoption_required=True, final_strategy_delivery=False)
    write(parent / "receipt.json", dict(receipt, **receipt_changes))
    config = dict(schema="microcap_native_scoped_consumer_v1", bundle_sha256=digest)
    write(parent / "consumer-config.json", config)
    return config


def test_bare_refresh_passes_exact_current_registration_to_native_consumer(receiver, monkeypatch):
    stage(receiver, "2026-12-01", "a" * 64)
    expected = stage(receiver, "2026-12-02", "b" * 64)
    monkeypatch.setattr(delivery, "verify_release", lambda _: "c" * 40)
    def observe(root, **kwargs):
        assert root == receiver
        assert kwargs["scoped_sources"] == expected
        raise RuntimeError("entered native refresh")
    monkeypatch.setattr(delivery.state, "refresh_state", observe)
    with pytest.raises(RuntimeError, match="entered native refresh"):
        delivery.refresh_all(receiver)


@pytest.mark.parametrize("fault", ["unregistered", "stale", "unverified", "changed-sha", "ambiguous",
                                    "marker-changed", "marker-lost", "proxy-unbound", "advanced-pointer", "final-flag"])
def test_bad_scoped_handoff_fails_before_notice_mutation(receiver, monkeypatch, fault):
    digest = "a" * 64
    stage(receiver, "2026-12-01" if fault == "stale" else "2026-12-02", digest,
          native_late_adoption_required=fault != "unverified", final_strategy_delivery=fault == "final-flag")
    config = receiver / ".microcap_index_cache/local_input_imports" / digest / "consumer-config.json"
    if fault == "unregistered":
        config.unlink()
    elif fault == "changed-sha":
        write(config, dict(json.loads(config.read_bytes()), bundle_sha256="b" * 64))
    elif fault == "ambiguous":
        stage(receiver, "2026-12-02", "b" * 64)
    elif fault == "marker-changed":
        write(receiver / native.ACTIVE, {})
    elif fault == "marker-lost":
        (receiver / native.ACTIVE).unlink()
    elif fault == "proxy-unbound":
        write(receiver / "outputs" / delivery.BASE_FILES["proxy_meta"], {})
    pointer = receiver / ".microcap_index_cache/st_notice_archive_pointer.json"
    if fault == "advanced-pointer":
        write(pointer, {"manifest_path": "new.json", "manifest_sha256": "0" * 64})
    before = pointer.read_bytes()
    monkeypatch.setattr(delivery, "verify_release", lambda _: "c" * 40)
    monkeypatch.setattr(delivery.state, "refresh_state", lambda *a, **kw: pytest.fail("entered full-universe refresh"))
    with pytest.raises(ValueError, match="Scoped refresh|scoped (adoption|inputs|input)"):
        delivery.refresh_all(receiver)
    assert pointer.read_bytes() == before
    assert json.loads((receiver / delivery.MANIFEST).read_bytes())["status"] == "blocked"


def test_unscoped_workspace_with_no_registered_inputs_keeps_native_route(tmp_path):
    assert delivery.registered_scoped_sources(tmp_path) is None


def test_fresh_receiver_with_only_prior_registration_requires_current_sources(tmp_path, monkeypatch):
    monkeypatch.setattr(delivery, "independent_target", lambda _: "2026-12-02")
    stage(tmp_path, "2026-12-01", "a" * 64)
    with pytest.raises(ValueError, match="verified 2026-12-02 preparation"):
        delivery.registered_scoped_sources(tmp_path)


def test_legacy_receiver_with_only_unregistered_import_keeps_original_route(tmp_path, monkeypatch):
    monkeypatch.setattr(delivery, "independent_target", lambda _: "2026-12-02")
    digest = "a" * 64
    stage(tmp_path, "2026-12-01", digest)
    (tmp_path / ".microcap_index_cache/local_input_imports" / digest / "consumer-config.json").unlink()
    assert delivery.registered_scoped_sources(tmp_path) is None


@pytest.mark.parametrize("last", ["000000", "999999"])
def test_duplicate_or_outside_effective_member_is_rejected(last):
    roster = [f"{n:06d}" for n in range(300)]
    native._check_effective_members(roster[:100], roster)
    with pytest.raises(ValueError, match="100 unique"):
        native._check_effective_members([*roster[:99], last], roster)
