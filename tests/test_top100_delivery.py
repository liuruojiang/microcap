import csv
import json
import subprocess
from datetime import date, datetime
from pathlib import Path

import pytest

from scripts import top100_delivery as delivery


def write(root, name, content):
    path = root / name
    # The complete 100-member fixture writes many files into the same directories.
    if not path.parent.is_dir():
        path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def change_csv_cell(path, field, value):
    with path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        fieldnames = reader.fieldnames
        rows = list(reader)
    assert fieldnames and rows and field in fieldnames
    rows[-1][field] = value
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    from scripts import exchange_calendar

    source_root = Path(__file__).resolve().parents[1]
    # Delivery tests exercise closure/identity, not all historical adjudications.
    # Preserve real CNInfo and Eastmoney records and every referenced original;
    # full-registry source tests independently cover the production registry.
    registry_path = "data/st_notice_evidence/registry.json"
    registry = json.loads((source_root / registry_path).read_bytes())
    chosen = {"1225251716", "AN201203010004601977"}
    registry["events"] = [event for event in registry["events"] if event["announcement_id"] in chosen]
    assert {event["announcement_id"] for event in registry["events"]} == chosen
    from scripts.st_notice_boundary_review import SOURCE_FILES as review_files
    source_files = {"scripts/st_notice_evidence.py", "scripts/st_notice_archive.py", *review_files}
    for event in registry["events"]:
        source_files.add("data/st_notice_evidence/" + (event.get("relative_html_path") or event["relative_pdf_path"]))
        for key in ("conflict_evidence", "unavailable_evidence", "native_evidence", "exchange_evidence"):
            source_files.update("data/st_notice_evidence/" + artifact["relative_path"] for artifact in event.get(key, {}).values())
    for name in sorted(source_files | set(delivery.RETURN_BASIS_FILES)):
        target = tmp_path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((source_root / name).read_bytes())
    write(tmp_path, registry_path, json.dumps(registry, ensure_ascii=False, indent=2))
    # Real validator verifies hashes, native issuer binding, and complete closure.
    assert set(delivery.evidence_source_files(tmp_path)) == source_files | {registry_path}
    from scripts import top100_cloud_delivery as cloud
    # SOURCE_FILES is assembled for the production root at module import. Bind
    # this fixture's actual registry closure while retaining every code contract.
    fixture_sources = [name for name in cloud.SOURCE_FILES
                       if not name.startswith("data/st_notice_evidence/")]
    fixture_sources += delivery.evidence_source_files(tmp_path)
    monkeypatch.setattr(cloud, "SOURCE_FILES", list(dict.fromkeys(fixture_sources)))

    monkeypatch.setattr(exchange_calendar, "sessions_for_day",
                        lambda _day: (date(2026, 8, 20), date(2026, 9, 2),
                                      date(2026, 9, 3), date(2026, 9, 4)))
    calendar_target = tmp_path / "scripts/exchange_calendar.py"
    calendar_target.parent.mkdir(parents=True, exist_ok=True)
    calendar_target.write_bytes((source_root / "scripts/exchange_calendar.py").read_bytes())
    contract_source = Path(__file__).resolve().parents[1] / "scripts/top100_data_contracts.py"
    contract_target = tmp_path / "scripts/top100_data_contracts.py"
    contract_target.parent.mkdir(parents=True, exist_ok=True)
    contract_target.write_bytes(contract_source.read_bytes())
    daily = "date,return_net,nav_net\n2026-09-02,0.01,1.01\n2026-09-03,0.02,1.0302\n"
    for name in (*delivery.BASE_FILES.values(), delivery.BASE_PANEL):
        write(tmp_path, f"outputs/{name}", "{}" if name == delivery.BASE_FILES["proxy_meta"] else daily)
    member_lines = ["rebalance_date,rank,symbol,name,market_cap"]
    for day in ("2026-08-20", "2026-09-03"):
        member_lines.extend(
            f"{day},{rank},{rank:06d},member-{rank},{float(rank)}" for rank in range(1, 101)
        )
    write(
        tmp_path,
        f"outputs/{delivery.BASE_FILES['proxy_members']}",
        "\n".join(member_lines) + "\n",
    )
    write(tmp_path, f"outputs/{delivery.BASE_FILES['proxy_turnover']}",
          "rebalance_date\n2026-09-03\n")
    effective_lines = ["as_of_date,rank,symbol"] + [
        f"2026-09-03,{rank},{rank:06d}" for rank in range(1, 101)]
    write(tmp_path, delivery.state.PROXY_EFFECTIVE_MEMBERS_REL, "\n".join(effective_lines) + "\n")
    for rank in range(1, 101):
        write(tmp_path, f"{delivery.state.PRICE_CACHE_DIR}/{rank:06d}.csv",
              "date,close_raw\n2026-09-03,10.0\n")
        write(tmp_path, f"{delivery.state.SHARE_CACHE_DIR}/{rank:06d}.csv",
              "change_date,total_shares_10k\n2026-09-01,10000.0\n")
    write(tmp_path, delivery.AUTHORITY, "{}")
    write(tmp_path, delivery.state.REQUIRED_FILES[1], json.dumps({
        "latest_trade_date": "2026-09-03", "latest_rebalance_date": "2026-09-03",
        "summary_version_key": "hedge_0.8", "target_members": {"count": 100},
        "latest_signal": {"current_holding": "cash", "next_holding": "cash",
                          "microcap_mom": 0., "hedge_mom": 0., "momentum_gap": 0.},
    }))
    for version, costed in delivery.COSTED.items():
        active_holding = "long_microcap_top100" if version == "5" else "long_microcap_short_zz1000"
        prefix = f"microcap_top100_mom16_biweekly_live_v2_{version}"
        write(tmp_path, f"{prefix}.py", "# source\n")
        summary = {"version": f"2.{version}", "historical_rewrite_audit": {"status": "clean"},
                   "latest_nav_date": "2026-09-03", "latest_trade_date": "2026-09-03",
                   "data_freshness_proof": {"expected_latest_date": "2026-09-03",
                                            "expected_latest_rebalance_date": "2026-09-03"}}
        if version == "0":
            summary.update(strategy_revision=delivery.V20_STRATEGY_REVISION, core_params={
                "lookback": 16, "fixed_hedge_ratio": .8,
                "momentum_gap_exit_buffer": 0., "target_volatility_scaling": {"enabled": False},
                "overheat_defense": {"enabled": False}})
        if version == "3":
            summary.update(strategy_revision=delivery.V23_STRATEGY_REVISION, core_params={
                "signal_model": {"lookback": 25, "halflife": 2.5, "r2_entry_gate": 0.},
                "execution_hedge_ratio": .8,
                "overheat_defense": {"enabled": False, "feature_window": 10,
                                     "trigger_threshold": .26, "recovery_threshold": .20}})
        if version == "5":
            summary.update(strategy_revision=delivery.V25_STRATEGY_REVISION, core_params={
                "signal_model": {"lookback": 20, "halflife": 3.0},
                "entry_threshold": 0.0, "exit_threshold": 0.0,
                "overheat_overlay": {"enabled": False},
                "target_volatility_scaling": {"enabled": False}})
        write(tmp_path, f"outputs/{prefix}_summary.json", json.dumps(summary))
        identity_header = ",strategy_revision,target_vol_enabled,overheat_enabled,lookback,fixed_hedge_ratio,current_execution_scale,next_session_actionable_scale"
        identity = f",{delivery.V20_STRATEGY_REVISION},False,False,16,0.8,1.0,1.0"
        if version == "3":
            identity_header = (",strategy_revision,target_vol_enabled,r2_gate_enabled,overheat_enabled,lookback,halflife,r2_entry_gate,overheat_feature_window,overheat_trigger_threshold,overheat_recovery_threshold"
                               ",signal_spread_hedge_ratio,execution_hedge_ratio,momentum_gap_entry_threshold,momentum_gap_exit_buffer,cash_day_yield_enabled,financing_enabled")
            identity = f",{delivery.V23_STRATEGY_REVISION},False,False,False,25,2.5,0.0,10,0.26,0.20,1.0,0.8,0.0,0.08,False,False"
        if version == "5":
            identity_header = (",strategy_revision,target_vol_enabled,overheat_enabled,cash_day_yield_enabled,financing_enabled,lookback,halflife"
                               ",entry_threshold,exit_threshold,signal_spread_hedge_ratio,execution_hedge_ratio")
            identity = f",{delivery.V25_STRATEGY_REVISION},False,False,False,False,20,3.0,0.0,0.0,0.0,0.0"
        for name in (costed, f"{prefix}_nav.csv", f"{prefix}_performance_nav.csv"):
            content = daily
            if version in ("0", "3", "5") and not name.endswith("performance_nav.csv"):
                content = f"date,return_net,nav_net{identity_header}\n2026-09-02,0.01,1.01{identity}\n2026-09-03,0.02,1.0302{identity}\n"
            if not name.endswith("performance_nav.csv"):
                lines = content.splitlines()
                lines[0] += ",version,holding,next_holding"
                lines[1:] = [line + f",2.{version},{active_holding},{active_holding}" for line in lines[1:]]
                if "current_execution_scale" not in lines[0]:
                    lines[0] += ",current_execution_scale,next_session_actionable_scale"
                    lines[1:] = [line + ",1.0,1.0" for line in lines[1:]]
                content = "\n".join(lines) + "\n"
            write(tmp_path, f"outputs/{name}", content)
        write(tmp_path, f"outputs/{prefix}_latest_signal.csv",
              f"date,version,member_rebalance_actionable,member_rebalance_required,member_rebalance_official,member_rebalance_signal_date,member_rebalance_execution_date,member_enter_count,member_exit_count,member_rebalance_label{identity_header if version in ('0', '3', '5') else ''},current_holding,next_holding"
              f"{',current_execution_scale,next_session_actionable_scale' if version != '0' else ''},signal_label,trade_state,signal_timing,official_close_confirmed_signal,strategy_version,member_rebalance_state\n"
              f"2026-09-03,2.{version},False,False,False,2026-09-03,,0,0,名单不变{identity if version in ('0', '3', '5') else ''},{active_holding},{active_holding}"
              f"{',1.0,1.0' if version != '0' else ''},{active_holding},hold,close_confirmed,True,v2.{version},none\n")
        for suffix in ("performance_summary.json", "performance_summary.csv", "performance_yearly.csv"):
            write(tmp_path, f"outputs/{prefix}_{suffix}", "{}")
    return tmp_path


def certify(root):
    report = delivery.inspect_outputs(root, "2026-09-03")
    assert report["ok"], report["errors"]
    delivery.write_manifest(root, {**report, "status": "complete"})
    return report


def test_whole_delivery_requires_completed_manifest(workspace):
    assert not delivery.validate_manifest(workspace, delivery.inspect_outputs(workspace, "2026-09-03"))["ok"]
    certify(workspace)
    assert delivery.validate_manifest(workspace, delivery.inspect_outputs(workspace, "2026-09-03"))["ok"]


def test_old_v20_cannot_be_recertified_under_same_version_number(workspace):
    certify(workspace)
    path = workspace / "outputs/microcap_top100_mom16_biweekly_live_v2_0_latest_signal.csv"
    path.write_text(path.read_text().replace(delivery.V20_STRATEGY_REVISION, "old_target_vol"))
    report = delivery.inspect_outputs(workspace, "2026-09-03")
    assert not report["ok"]
    assert any("plain revision" in error for error in report["errors"])


def test_old_v25_cannot_be_recertified_under_same_version_number(workspace):
    certify(workspace)
    path = workspace / "outputs/microcap_top100_mom16_biweekly_live_v2_5_latest_signal.csv"
    path.write_text(path.read_text().replace(delivery.V25_STRATEGY_REVISION, "lb17_entry46_exit25"))
    report = delivery.inspect_outputs(workspace, "2026-09-03")
    assert not report["ok"]
    assert any("v2.5 plain revision" in error for error in report["errors"])


def test_stale_member_count_cannot_pass_whole_delivery(workspace):
    certify(workspace)
    path = workspace / "outputs/microcap_top100_mom16_biweekly_live_v2_5_latest_signal.csv"
    # Mutate real fields with an explicit UTF-8 CSV roundtrip. A locale-default
    # text read can make the Chinese replacement a no-op on Windows.
    before = path.read_bytes()
    change_csv_cell(path, "member_enter_count", "19")
    change_csv_cell(path, "member_exit_count", "19")
    change_csv_cell(path, "member_rebalance_label", "名单调仓（调入 19，调出 19）")
    assert path.read_bytes() != before
    report = delivery.inspect_outputs(workspace, "2026-09-03")
    assert not report["ok"]
    assert any("formal proxy-member lineage" in error for error in report["errors"])


def test_invalid_proxy_member_symbol_fails_closed(workspace):
    path = workspace / "outputs" / delivery.BASE_FILES["proxy_members"]
    path.write_text(path.read_text().replace(",000001,", ",not-a-code,", 1))
    report = delivery.inspect_outputs(workspace, "2026-09-03")
    assert not report["ok"]
    assert any("invalid rebalance date or symbol" in error for error in report["errors"])


@pytest.mark.parametrize("version", list(delivery.COSTED))
@pytest.mark.parametrize("suffix", ["costed", "nav.csv", "performance_nav.csv", "latest_signal.csv", "summary.json"])
def test_any_stale_final_blocks_the_group(workspace, version, suffix):
    certify(workspace)
    name = delivery.COSTED[version] if suffix == "costed" else f"microcap_top100_mom16_biweekly_live_v2_{version}_{suffix}"
    path = workspace / "outputs" / name
    path.write_text(path.read_text().replace("2026-09-03", "2026-09-01"))
    assert not delivery.validate_manifest(workspace, delivery.inspect_outputs(workspace, "2026-09-03"))["ok"]


@pytest.mark.parametrize("kind", ["source", "base", "authority", "performance", "signal"])
def test_same_date_content_changes_invalidate_manifest(workspace, kind):
    certify(workspace)
    names = {"source": "microcap_top100_mom16_biweekly_live_v2_0.py",
             "base": "outputs/" + delivery.BASE_PANEL, "authority": delivery.AUTHORITY,
             "performance": "outputs/microcap_top100_mom16_biweekly_live_v2_3_performance_summary.json",
             "signal": "outputs/microcap_top100_mom16_biweekly_live_v2_5_latest_signal.csv"}
    path = workspace / names[kind]
    path.write_text(path.read_text() + "\n")
    assert not delivery.validate_manifest(workspace, delivery.inspect_outputs(workspace, "2026-09-03"))["ok"]


@pytest.mark.parametrize("version", list(delivery.COSTED))
def test_wrong_identity_or_unclean_audit_rejected(workspace, version):
    path = workspace / "outputs" / f"microcap_top100_mom16_biweekly_live_v2_{version}_summary.json"
    value = json.loads(path.read_text())
    value["version"] = "1.0"
    value["historical_rewrite_audit"]["status"] = "audited_exact_hash_lineage_migration"
    path.write_text(json.dumps(value))
    assert not delivery.inspect_outputs(workspace, "2026-09-03")["ok"]


def test_base_success_cannot_mask_failed_child(workspace, monkeypatch):
    certify(workspace)
    monkeypatch.setattr(delivery, "verify_release", lambda root: "release")

    def refresh(*args, **kwargs):
        assert kwargs.get("max_anchor_age_days") is None
        return {"ok": True}

    monkeypatch.setattr(delivery.state, "refresh_state", refresh)
    monkeypatch.setattr(delivery, "independent_target", lambda root: "2026-09-03")
    monkeypatch.setattr(delivery, "validate_base_state_for_session",
                        lambda *a, **kw: {"ok": True, "errors": []})
    def fail(*args, **kwargs):
        raise subprocess.CalledProcessError(1, "v2.3")
    monkeypatch.setattr(delivery.subprocess, "run", fail)
    with pytest.raises(subprocess.CalledProcessError):
        delivery.refresh_all(workspace)
    assert not delivery.validate_manifest(workspace, delivery.inspect_outputs(workspace, "2026-09-03"))["ok"]


def test_shared_input_change_during_group_rejected(workspace, monkeypatch):
    monkeypatch.setattr(delivery, "verify_release", lambda root: "release")

    def refresh(*args, **kwargs):
        assert kwargs.get("max_anchor_age_days") is None
        return {"ok": True}

    monkeypatch.setattr(delivery.state, "refresh_state", refresh)
    monkeypatch.setattr(delivery, "independent_target", lambda root: "2026-09-03")
    monkeypatch.setattr(delivery, "validate_base_state_for_session",
                        lambda *a, **kw: {"ok": True, "errors": []})
    def mutate(*args, **kwargs):
        path = workspace / "outputs" / delivery.BASE_PANEL
        path.write_text(path.read_text() + "\n")
    monkeypatch.setattr(delivery.subprocess, "run", mutate)
    with pytest.raises(RuntimeError, match="Shared inputs changed"):
        delivery.refresh_all(workspace)


def test_shared_versions_use_fixed_state_only_session(workspace, monkeypatch):
    calls = []
    def run(command, **kwargs):
        assert kwargs["env"]["TOP100_REALTIME_REQUIRE_STATE"] == "1"
        assert kwargs["env"]["TOP100_EVALUATION_SESSION"] == "2026-09-03"
        assert kwargs["cwd"] == workspace and kwargs["check"]
        calls.append(command[-1])
    monkeypatch.setattr(delivery.subprocess, "run", run)
    result = delivery.evaluate_shared_versions(workspace, "2026-09-03")
    assert result["ok"], result["errors"]
    assert calls == [f"microcap_top100_mom16_biweekly_live_v2_{v}.py" for v in delivery.COSTED]


def test_current_delivery_blocks_date_rollover_without_recalculating_children(workspace, monkeypatch):
    monkeypatch.setattr(delivery, "verify_release", lambda root: "release")
    monkeypatch.setattr(delivery.state, "refresh_state", lambda *a, **kw: {"ok": True})
    days = iter(("2026-09-03", "2026-09-04"))
    monkeypatch.setattr(delivery, "independent_target", lambda root: next(days))
    monkeypatch.setattr(delivery, "validate_base_state_for_session", lambda *a: {"ok": True, "errors": []})
    monkeypatch.setattr(delivery.subprocess, "run", lambda *a, **kw: None)
    with pytest.raises(RuntimeError, match="Completed session advanced"):
        delivery.refresh_all(workspace)
    assert json.loads((workspace / delivery.MANIFEST).read_bytes())["status"] == "blocked"


@pytest.mark.parametrize("prepare", [False, True])
def test_archive_uses_explicit_date_and_separate_receipt(workspace, monkeypatch, prepare):
    certify(workspace)
    previous = (workspace / delivery.MANIFEST).read_bytes()
    monkeypatch.setattr(delivery, "verify_candidate_release", lambda *a: "a" * 40)
    monkeypatch.setattr(delivery, "independent_target",
                        lambda *a: pytest.fail("Archive must not request a new current target"))
    monkeypatch.setattr(delivery.state, "validate_archive_session", lambda day: None)
    monkeypatch.setattr(delivery.state, "validate_reference_summary", lambda *a: [])
    monkeypatch.setattr(delivery.state, "validate_archive_state", lambda root, day: {"ok": True, "errors": []})
    calls = []
    def refresh(root, **kwargs):
        assert kwargs["archive_session"] == date(2026, 9, 3)
        assert kwargs["scoped_sources"] == {"example": True}
        calls.append("prepare")
        return {"ok": True, "errors": []}
    monkeypatch.setattr(delivery.state, "refresh_state", refresh)
    monkeypatch.setattr(delivery.subprocess, "run", lambda *a, **kw: calls.append(kw["env"]["TOP100_EVALUATION_SESSION"]))
    result = delivery.evaluate_archive(workspace, "2026-09-03", "a" * 40,
                                       {"example": True} if prepare else None)
    assert calls == (["prepare"] if prepare else []) + ["2026-09-03"] * 3
    assert result["ok"] and result["current_signal_ready"] is False
    assert (workspace / delivery.MANIFEST).read_bytes() == previous
    assert json.loads((workspace / delivery.ARCHIVE_EVALUATION).read_bytes())["archive_session"] == "2026-09-03"


def test_dated_archive_manifest_allowed_for_restore_but_not_current(workspace):
    report = certify(workspace)
    delivery.write_manifest(workspace, {**report, "status": "complete", "current_signal_ready": False})
    assert delivery.validate_manifest(workspace, delivery.inspect_outputs(workspace, "2026-09-03"))["ok"]
    assert not delivery.validate_manifest(workspace, delivery.inspect_outputs(workspace, "2026-09-03"),
                                          require_current_signal=True)["ok"]


@pytest.mark.parametrize("content", ["", "date\nnot-a-date\n", "date\n2026-09-03\n2026-09-03\n", "date\n2026-09-03\n2026-09-02\n"])
def test_bad_date_streams_fail_closed(tmp_path, content):
    path = tmp_path / "stream.csv"
    path.write_text(content)
    with pytest.raises(ValueError):
        delivery.csv_info(path)


def test_newline_transport_does_not_invalidate_content(workspace):
    # Transport normalization invariant: preserve all bytes except CRLF versus LF.
    certify(workspace)
    for name in delivery.input_hashes(workspace):
        if name.startswith("data/st_notice_evidence/"):
            continue  # Archived source evidence is byte-exact, never text-normalized.
        path = workspace / name
        path.write_bytes(path.read_bytes().replace(b"\r\n", b"\n").replace(b"\n", b"\r\n"))
    assert delivery.validate_manifest(workspace, delivery.inspect_outputs(workspace, "2026-09-03"))["ok"]


def test_new_completed_session_invalidates_old_delivery(workspace):
    certify(workspace)
    assert not delivery.validate_manifest(workspace, delivery.inspect_outputs(workspace, "2026-09-04"))["ok"]


def test_parallel_group_refresh_cannot_overwrite_success(workspace):
    certify(workspace)
    write(workspace, delivery.LOCK, "other-process")
    with pytest.raises(RuntimeError, match="Another group refresh"):
        delivery.refresh_all(workspace)
    assert (workspace / delivery.LOCK).read_text() == "other-process"
    assert not delivery.validate_manifest(workspace, delivery.inspect_outputs(workspace, "2026-09-03"))["ok"]


@pytest.mark.parametrize("clock,expected", [
    ("2026-09-04T14:30:00+08:00", "2026-09-03"),
    ("2026-09-04T14:59:59+08:00", "2026-09-03"),
    ("2026-09-04T15:00:00+08:00", "2026-09-04"),
    ("2026-10-08T14:30:00+08:00", "2026-09-30"),
    ("2026-10-08T15:00:00+08:00", "2026-10-08"),
])
def test_independent_target_uses_exchange_sessions_not_market_prices(tmp_path, monkeypatch, clock, expected):
    from datetime import date, datetime
    from scripts import exchange_calendar
    import microcap_top100_mom16_biweekly_live_v2_0 as v2
    current = datetime.fromisoformat(clock)
    class FrozenClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return current.astimezone(tz) if tz is not None else current.replace(tzinfo=None)
    monkeypatch.setattr(exchange_calendar, "datetime", FrozenClock)
    # The provider itself remains real; only its network-backed calendar data is isolated.
    monkeypatch.setattr(exchange_calendar, "sessions_for_day", lambda day: tuple(map(date.fromisoformat,
        ["2026-09-03", "2026-09-04", "2026-09-07", "2026-09-30", "2026-10-08", "2026-10-09"])))
    monkeypatch.setattr(v2.base_mod, "fetch_eastmoney_index_history",
        lambda *a, **kw: pytest.fail("date-only check must not fetch a price history"))
    assert delivery.independent_target(tmp_path) == expected


def test_independent_target_calendar_unknown_fails_closed(tmp_path, monkeypatch):
    from scripts import exchange_calendar
    import microcap_top100_mom16_biweekly_live_v2_0 as v2
    def unknown(day):
        raise RuntimeError("Independent exchange calendar unavailable: year not covered")
    monkeypatch.setattr(exchange_calendar, "sessions_for_day", unknown)
    monkeypatch.setattr(v2.base_mod, "fetch_eastmoney_index_history",
        lambda *a, **kw: pytest.fail("unavailable calendar must not fall back to NAV/price history"))
    with pytest.raises(RuntimeError, match="calendar unavailable"):
        delivery.independent_target(tmp_path)


def test_calendar_target_does_not_authorize_stale_real_streams(workspace, monkeypatch):
    from datetime import date
    from scripts import exchange_calendar
    monkeypatch.setattr(exchange_calendar, "latest_completed_session", lambda: date(2026, 9, 4))
    certify(workspace)  # All real fixture streams end on September 3.
    expected = delivery.independent_target(workspace)
    report = delivery.validate_manifest(workspace, delivery.inspect_outputs(workspace, expected))
    assert not report["ok"]
    assert any("date mismatch" in error for error in report["errors"])


def test_base_state_uses_completed_session_across_long_calendar_gap(workspace, monkeypatch):
    from datetime import date

    calls = []

    def validate(root, **kwargs):
        calls.append(kwargs)
        return {"ok": True, "errors": [], "anchor_dates": {
            "proxy_index": "2026-09-30", "costed_nav": "2026-09-30",
            "panel_shadow": "2026-09-30"}}

    monkeypatch.setattr(delivery.state, "validate_state", validate)
    today = date.fromisoformat("2026-10-08")
    completed = date.fromisoformat("2026-09-30")
    assert (today - completed).days == 8
    # This fixture represents a completed 09/30 state, including actual member
    # prices. A 09/03 raw cache cannot certify a 09/30 whole delivery.
    for rank in range(1, 101):
        write(workspace, f"{delivery.state.PRICE_CACHE_DIR}/{rank:06d}.csv",
              "date,close_raw\n2026-09-30,10.0\n")

    report = delivery.validate_base_state_for_session(workspace, completed.isoformat())

    assert report["ok"]
    assert calls == [{"max_anchor_age_days": None, "close_confirmed_session": completed}]


def test_base_state_rejects_calendar_age_independent_anchor_mismatch(workspace, monkeypatch):
    monkeypatch.setattr(delivery.state, "validate_state", lambda *a, **kw: {
        "ok": True, "errors": [], "anchor_dates": {
            "proxy_index": "2026-09-30", "costed_nav": "2026-09-24",
            "panel_shadow": "2026-09-30"}})

    report = delivery.validate_base_state_for_session(workspace, "2026-09-30")

    assert not report["ok"]
    assert any("costed_nav is not aligned" in error for error in report["errors"])


def today_proof(root):
    write(root, "microcap_top100_mom16_biweekly_live_v2_0.py", 'CN_CLOSE_CONFIRM_TIME = "15:30"\n')
    report = certify(root)
    delivery.write_manifest(root, {**report, "status": "complete", "verified_at": "2026-09-03T15:35:00+08:00"})
    write(root, delivery.state.REFRESH_PROOF_REL, json.dumps({
        "version": delivery.state.REFRESH_PROOF_VERSION, "source": delivery.state.REFRESH_PROOF_SOURCE,
        "target_end_date": "2026-09-03", "verified_on": "2026-09-03",
        "verified_at_utc": "2026-09-03T07:34:00+00:00"}))


@pytest.mark.parametrize("timestamp,allowed", [
    ("2026-09-03T15:36:00+08:00", True),
    ("2026-09-03T15:29:00+08:00", False),
    ("2026-09-03T15:34:30+08:00", False),
    ("2026-09-03T15:51:00+08:00", False),
    ("2026-09-04T15:36:00+08:00", False),
])
def test_only_recent_independent_today_close_can_be_reused(workspace, timestamp, allowed):
    today_proof(workspace)
    assert (delivery.reusable_confirmed_today(workspace, datetime.fromisoformat(timestamp)) is not None) == allowed


def test_same_day_proof_cannot_hide_changed_input(workspace):
    today_proof(workspace)
    path = workspace / "outputs" / delivery.BASE_PANEL
    path.write_text(path.read_text() + "\n")
    assert delivery.reusable_confirmed_today(workspace, datetime.fromisoformat("2026-09-03T15:36:00+08:00")) is None


@pytest.mark.parametrize("version,suffix,field,bad", [
    ("0", "latest_signal", "lookback", "17"),
    ("3", "nav", "execution_hedge_ratio", "0.7"),
    ("3", "latest_signal", "overheat_enabled", ""),
    ("5", "latest_signal", "overheat_enabled", "True"),
])
def test_final_stream_rejects_parameter_identity_drift(workspace, version, suffix, field, bad):
    certify(workspace)
    path = workspace / "outputs" / f"microcap_top100_mom16_biweekly_live_v2_{version}_{suffix}.csv"
    change_csv_cell(path, field, bad)
    assert not delivery.inspect_outputs(workspace, "2026-09-03")["ok"]


@pytest.mark.parametrize("version,group,field,bad", [
    ("0", "core_params", "fixed_hedge_ratio", 0.7),
    ("3", "signal_model", "halflife", 3.0),
    ("5", "overheat_overlay", "enabled", True),
])
def test_summary_rejects_parameter_identity_drift(workspace, version, group, field, bad):
    certify(workspace)
    path = workspace / "outputs" / f"microcap_top100_mom16_biweekly_live_v2_{version}_summary.json"
    summary = json.loads(path.read_text(encoding="utf-8"))
    target = summary["core_params"] if group == "core_params" else summary["core_params"][group]
    target[field] = bad
    path.write_text(json.dumps(summary), encoding="utf-8")
    assert not delivery.inspect_outputs(workspace, "2026-09-03")["ok"]


@pytest.mark.parametrize("actionable,execution", [
    ("False", "2026-09-04"),
    ("True", "2099-01-01"),
])
def test_member_action_contract_rejects_missed_or_far_future_execution(
    workspace, monkeypatch, actionable, execution,
):
    from scripts import exchange_calendar

    monkeypatch.setattr(exchange_calendar, "sessions_for_day",
                        lambda _day: (date(2026, 9, 3), date(2026, 9, 4)))
    members = workspace / "outputs" / delivery.BASE_FILES["proxy_members"]
    members.write_text(members.read_text(encoding="utf-8").replace(
        "2026-09-03,100,000100,member-100",
        "2026-09-03,100,000101,member-100",
    ), encoding="utf-8")
    for version in delivery.COSTED:
        path = workspace / "outputs" / f"microcap_top100_mom16_biweekly_live_v2_{version}_latest_signal.csv"
        with path.open(encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            fields, rows = reader.fieldnames, list(reader)
        assert fields and len(rows) == 1
        rows[0].update(member_rebalance_actionable=actionable,
                       member_rebalance_required="True", member_rebalance_official="True",
                       member_rebalance_state="rebalance",
                       member_rebalance_execution_date=execution, member_enter_count="1",
                       member_exit_count="1", member_rebalance_label="名单调仓（调入 1，调出 1）")
        with path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
    report = delivery.inspect_outputs(workspace, "2026-09-03")
    assert not report["ok"]
    assert any("member actionability" in error or "member execution date" in error
               for error in report["errors"])


def test_historical_holiday_in_base_panel_blocks_whole_delivery(workspace):
    proxy = workspace / "outputs" / delivery.BASE_FILES["proxy_index"]
    proxy.write_text(proxy.read_text(encoding="utf-8").replace(
        "2026-09-02,0.01,1.01", "2018-06-15,0.0,1.0\n2026-09-02,0.01,1.01"
    ), encoding="utf-8")
    path = workspace / "outputs" / delivery.BASE_PANEL
    path.write_text(path.read_text(encoding="utf-8").replace(
        "2026-09-02,0.01,1.01", "2018-06-18,0.01,1.01\n2026-09-02,0.01,1.01"
    ), encoding="utf-8")
    report = delivery.inspect_outputs(workspace, "2026-09-03")
    assert not report["ok"]
    assert any("non-exchange-session date" in error and "2018-06-18" in error
               for error in report["errors"])


def _mock_release_batch(monkeypatch, files):
    """Original offline release tests authenticate bytes without spawning Git."""
    import hashlib
    remote = "a" * 40
    def check_output(args, **kwargs):
        if args[1] == "ls-remote":
            return remote + "\trefs/heads/main\n"
        assert args == ["git", "cat-file", "-e", remote + "^{commit}"]
        return b""
    def run(args, **kwargs):
        assert args == ["git", "cat-file", "--batch"]
        assert kwargs["input"] == "".join(f"{remote}:{name}\n" for name in delivery.RELEASE_FILES).encode()
        for name in delivery.RELEASE_FILES:
            raw = files[name]
            identity = hashlib.sha1(b"blob " + str(len(raw)).encode() + b"\0" + raw).hexdigest()
            kwargs["stdout"].write(f"{identity} blob {len(raw)}\n".encode() + raw + b"\n")
        return subprocess.CompletedProcess(args, 0)
    monkeypatch.setattr(subprocess, "check_output", check_output)
    monkeypatch.setattr(subprocess, "run", run)
    def unexpected_process(*args, **kwargs):
        pytest.fail("offline core release checks must not spawn an external process")
    monkeypatch.setattr(subprocess, "Popen", unexpected_process)
    return remote


def test_release_identity_rejects_modified_delivery_guard(tmp_path, monkeypatch):
    files = {name: b"approved\n" for name in delivery.RELEASE_FILES}
    for name, raw in files.items():
        path = tmp_path/name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
    (tmp_path / "scripts/top100_delivery.py").write_bytes(b"modified\n")
    _mock_release_batch(monkeypatch, files)
    with pytest.raises(ValueError, match="scripts/top100_delivery.py"):
        delivery.verify_release(tmp_path)


@pytest.mark.parametrize('suffix', ['pdf', 'json', 'html'])
def test_release_evidence_requires_exact_bytes_across_line_endings(tmp_path, monkeypatch, suffix):
    name = f'data/st_notice_evidence/example.{suffix}'
    path = tmp_path/name
    path.parent.mkdir(parents=True)
    path.write_bytes(b'archived\r\nbytes\r\n')
    monkeypatch.setattr(delivery, 'RELEASE_FILES', [name])
    remote = _mock_release_batch(monkeypatch, {name: b'archived\nbytes\n'})
    with pytest.raises(ValueError, match='Local core/authority differs'):
        delivery.verify_release(tmp_path)
    path.write_bytes(b'archived\nbytes\n')
    assert delivery.verify_release(tmp_path) == remote


# Stable single collection point in the existing core30 entrypoint.
from source_review_ancestry_cases_20261105 import (
    isolated_source_certificate,
    test_source_ancestry_real_old_manifest_needs_no_current_source_files,
    test_source_ancestry_rehashed_old_manifest_mutation_is_rejected,
    test_source_ancestry_original_bytes_structure_and_date_stay_strict,
    test_source_ancestry_future_code_fix_does_not_break_sealed_certificate,
    test_source_ancestry_cannot_authorize_new_recertification,
    test_source_ancestry_metadata_is_a_deep_copy_without_execution_authority,
    test_source_ancestry_history_never_calls_current_source_permission,
)

# One collection point in the unchanged core30 file list.
from exact_semantic_tail_source_cases_20261105 import (
    exact_successor_identities,
    test_exact_successor_real_d4_identity_and_actual_source,
    test_exact_successor_rejects_all_other_identity_changes,
    test_exact_successor_requires_all_four_exact_targets,
    test_exact_successor_cannot_chain_reverse_or_authorize_future_code,
    test_exact_successor_never_changes_historical_review_authority,
)
