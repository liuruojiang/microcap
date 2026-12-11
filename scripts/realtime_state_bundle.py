from __future__ import annotations

import argparse
import csv
import copy
import hashlib
import json
import math
import os
import re
import shutil
import sys
import tempfile
import time
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path, PurePosixPath
from typing import Iterable

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

MANIFEST_NAME = "top100_realtime_state_manifest.json"

REQUIRED_FILES = (
    "outputs/wind_microcap_top_100_biweekly_thursday_16y_cached.csv",
    "outputs/microcap_top100_mom16_biweekly_live_v2_0_base_summary.json",
    "outputs/microcap_top100_mom16_biweekly_live_v2_0_base_panel_refreshed.csv",
    "outputs/microcap_top100_mom16_biweekly_live_v2_0_base_proxy_meta.json",
    "outputs/microcap_top100_mom16_biweekly_live_v2_0_base_proxy_members.csv",
    "outputs/microcap_top100_mom16_biweekly_live_v2_0_base_proxy_turnover.csv",
    "outputs/microcap_top100_mom16_hedge_zz1000_0p8x_biweekly_thursday_16y_v2_0_base_costed_nav.csv",
    ".microcap_index_cache/active_universe.csv",
    ".microcap_index_cache/current_st.csv",
)

OPTIONAL_GLOBS = (
    ".microcap_index_cache/security_master.csv",
    ".microcap_index_cache/return_basis/prices_adj/*.csv",
    ".microcap_index_cache/return_basis/manifests/*.json",
    ".microcap_index_cache/return_basis/sources/*/*.js",
    ".microcap_index_cache/return_basis/sources/*/*.json",
    ".microcap_index_cache/trade_status/*.json",
    ".microcap_index_cache/trade_status/**/*",
    ".microcap_index_cache/share_sources/??????.json",
    ".microcap_index_cache/security_meta/*.json",
    ".microcap_index_cache/realtime/*.json",
    ".microcap_index_cache/realtime/*.csv",
    ".microcap_index_cache/*_static_*.json",
    ".microcap_index_cache/*_static_*.csv",
)

PRICE_CACHE_DIR = ".microcap_index_cache/prices_raw"
SHARE_CACHE_DIR = ".microcap_index_cache/share_change"
ADJUSTED_PRICE_CACHE_DIR = ".microcap_index_cache/prices_qfq"
PROXY_EFFECTIVE_MEMBERS_REL = "outputs/microcap_top100_mom16_biweekly_live_v2_0_base_proxy_effective_members.csv"
STATIC_EFFECTIVE_MEMBER_GLOBS = (
    ".microcap_index_cache/realtime/*static_effective_members.csv",
    ".microcap_index_cache/*_static_effective_members.csv",
)
V2_STATIC_CONTEXT_PREFIX = (
    ".microcap_index_cache/realtime/"
    "microcap_top100_mom16_biweekly_live_v2_0_base_static"
)
TOP_N = 100
REFRESH_PROOF_REL = ".microcap_index_cache/realtime/top100_realtime_refresh_proof.json"
REFRESH_PROOF_VERSION = 1
REFRESH_PROOF_SOURCE = "independent_close_history_refresh"


def _repo_path(path: str) -> PurePosixPath:
    posix = path.replace("\\", "/").lstrip("/")
    pure = PurePosixPath(posix)
    if ".." in pure.parts:
        raise ValueError(f"unsafe path outside repository: {path}")
    return pure


def _extended(path: Path) -> Path:
    path = Path(path).resolve()
    value = str(path)
    if os.name == "nt" and not value.startswith("\\\\?\\"):
        value = "\\\\?\\UNC\\" + value[2:] if value.startswith("\\\\") else "\\\\?\\" + value
    return Path(value)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with _extended(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _verify_share_source_json_protocol(root: Path, symbol: str, proof: dict) -> None:
    """Check native CNInfo JSON types in the already-verified share source chain.

    This adds transport validation after the original parser/merge/chain checks;
    it does not change share history, provider routing, or the economic sources.
    """
    directory = (_extended(root) / ".microcap_index_cache/share_sources").resolve()
    source_files = dict(proof["source_files"])
    cache = (_extended(root) / SHARE_CACHE_DIR / f"{symbol}.csv").resolve()
    candidate = cache.read_bytes()
    if hashlib.sha256(candidate).hexdigest() != proof["candidate_sha256"]:
        raise ValueError("share source JSON protocol: active candidate changed after native verification")
    readbacks: dict[Path, bytes] = {cache: candidate}

    def bound(relative: str, expected: str | None = None) -> bytes:
        path = (directory / _repo_path(relative)).resolve()
        if not path.is_relative_to(directory):
            raise ValueError("share source JSON protocol: source path escapes root")
        digest = source_files.get(path.relative_to(directory).as_posix())
        raw = path.read_bytes()
        if (digest is None or (expected is not None and digest != expected)
                or hashlib.sha256(raw).hexdigest() != digest
                or (path in readbacks and readbacks[path] != raw)):
            raise ValueError("share source JSON protocol: original verified closure changed")
        readbacks[path] = raw
        return raw

    relative, expected = f"{symbol}.json", None
    seen: set[str] = set()
    for _ in range(10001):
        raw = bound(relative, expected)
        identity = hashlib.sha256(raw).hexdigest()
        if identity in seen:
            raise ValueError("share source JSON protocol: source chain cycle")
        seen.add(identity)
        state = json.loads(raw)
        if state.get("schema_version") == 1 and state.get("kind") != "approved_baseline":
            payload = json.loads(bound(state["response_path"], state["response_sha256"]))
            if not isinstance(payload, dict):
                raise ValueError("share source JSON protocol: native response is not an object")
            rows = payload.get("records")
            if (any(type(payload.get(key)) is not int for key in ("resultcode", "total", "count"))
                    or payload["resultcode"] != 200 or not isinstance(rows, list)
                    or payload["total"] != len(rows) or payload["count"] != len(rows)):
                raise ValueError("share source JSON protocol: result/count fields must be exact JSON integers")
            if any(not isinstance(row, dict) or type(row.get("F003N")) is bool for row in rows):
                raise ValueError("share source JSON protocol: total shares cannot be a JSON boolean")
        previous = state.get("previous_state")
        if not previous:
            break
        relative, expected = previous["path"], previous["sha256"]
    else:
        raise ValueError("share source JSON protocol: source chain depth exceeded")
    # The original proof also authenticates snapshots and baseline evidence.
    # Recheck every declared byte, without interpreting unrelated JSON schemas.
    for relative, digest in source_files.items():
        bound(relative, digest)
    if any(path.read_bytes() != raw for path, raw in readbacks.items()):
        raise ValueError("share source JSON protocol: source changed during validation")


def _iter_bundle_files(root: Path) -> list[str]:
    root = _extended(root)
    found: set[str] = set()
    for rel in REQUIRED_FILES:
        if (root / rel).is_file():
            found.add(rel)
    for pattern in OPTIONAL_GLOBS:
        for path in root.glob(pattern):
            if path.is_file():
                found.add(path.relative_to(root).as_posix())
    # Carry only the active immutable raw snapshot, not every prior bundle.
    for path in (root / ".microcap_index_cache/return_basis/manifests").glob("*.json"):
        manifest = json.loads(path.read_text(encoding="utf-8"))
        identity = hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()
        snapshot = root / ".microcap_index_cache/return_basis/bundles" / path.stem / identity / "raw.csv"
        if not snapshot.is_file():
            raise ValueError(f"Missing immutable return-basis raw snapshot for {path.stem}")
        found.add(snapshot.relative_to(root).as_posix())
    share_root = root / ".microcap_index_cache/share_sources"
    for path in share_root.glob("??????.json"):
        if not path.stem.isascii() or not path.stem.isdigit():
            continue
        manifest = json.loads(path.read_bytes())
        from scripts.share_change_source import verify_share_cache
        proof = verify_share_cache(root=root, symbol=path.stem, as_of=manifest["query_end"])
        _verify_share_source_json_protocol(root, path.stem, proof)
        for relative, digest in proof["source_files"].items():
            response = (share_root / relative).resolve()
            if not response.is_relative_to(share_root.resolve()) or _sha256(response) != digest:
                raise ValueError(f"Invalid share source closure for {path.stem}")
            found.add(response.relative_to(root.resolve()).as_posix())
    found.update(_st_source_transport_files(root))
    found.update(_current_notice_audit_transport_files(root))
    if (root / PROXY_EFFECTIVE_MEMBERS_REL).is_file():
        found.add(PROXY_EFFECTIVE_MEMBERS_REL)
    for rel in _iter_current_member_cache_files(root):
        if (root / rel).is_file():
            found.add(rel)
    return sorted(found)


def _st_source_transport_files(root: Path) -> list[str]:
    """A metadata hash is not portable without its authenticated notice sources."""
    root = _extended(root)
    archive_hashes = set()
    unbound = []
    for path in (root / ".microcap_index_cache/security_meta").glob("*.json"):
        payload = json.loads(path.read_bytes())
        value = payload.get("st_notice_archive_sha256")
        if value:
            archive_hashes.add(value)
        else:
            unbound.append(path.stem)
    pointer = root / ".microcap_index_cache/st_notice_archive_pointer.json"
    configured = bool(pointer.exists() or os.environ.get("MICROCAP_ST_NOTICE_ARCHIVE")
                      or os.environ.get("MICROCAP_ST_NOTICE_ARCHIVE_SHA256"))
    if not archive_hashes and not configured:
        return []  # Existing live-source metadata does not claim an archive.
    if unbound:
        raise ValueError("ST metadata archive identity is missing or mixed across universe")
    from scripts.st_history_scope import source_closure
    if len(archive_hashes) != 1:
        from scripts.scoped_native_consumer import ACTIVE, scoped_transport_files
        if not (root / ACTIVE).is_file():
            raise ValueError("ST metadata archive identity is missing or mixed across universe")
        closure = scoped_transport_files(root)
    else:
        closure = source_closure(root)
    if not closure or not archive_hashes.issubset(set(closure.values())):
        raise ValueError("ST metadata archive has no matching portable source closure")
    files = set(closure)
    from scripts.st_notice_refresh import FRESHNESS, freshness_source_files
    freshness_files = freshness_source_files(root)
    files.update(freshness_files)
    # Keep the original complete native validator, then enforce the exact
    # integer pagination protocol only on explicitly declared daily pages.
    from scripts.st_history_scope import read_bound, resolve_archive_reference
    reference = resolve_archive_reference(root)
    archive = json.loads(read_bound(root, dict(path=reference[0], sha256=reference[1])))
    if archive.get("schema_version") == 3:
        from scripts.realtime_member_notice_audit import strict_native_pagination
        declared = {(item["manifest"]["path"], item["manifest"]["sha256"], item["date"])
                    for item in archive.get("daily_increments", [])}
        freshness_path = root/FRESHNESS
        if freshness_path.is_file():
            raw = freshness_path.read_bytes()
            if hashlib.sha256(raw).hexdigest() != freshness_files.get(FRESHNESS):
                raise ValueError("ST freshness changed before strict native protocol check")
            freshness = json.loads(raw)
            declared.update((item["manifest_path"], freshness["source_files"][item["manifest_path"]], item["date"])
                            for item in freshness["queried_days"])
        for path, digest, day in sorted(declared):
            strict_native_pagination(root, dict(path=path, sha256=digest), day)
    if pointer.is_file():
        files.add(pointer.relative_to(root).as_posix())
    else:
        raise ValueError("ST archive requires a portable pointer for cloud restoration")
    return sorted(files)


def _read_csv_header_and_rows(path: Path) -> tuple[list[str], int, dict[str, str] | None]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        header = list(reader.fieldnames or [])
        count = 0
        last = None
        for count, last in enumerate(reader, 1):
            pass
    return header, count, last


def _parse_date(value: str) -> date | None:
    if not value:
        return None
    text = str(value).strip()
    for sep in ("T", " "):
        if sep in text:
            text = text.split(sep, 1)[0]
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def _build_refresh_proof(target_end_date: date) -> dict[str, object]:
    return {
        "version": REFRESH_PROOF_VERSION,
        "source": REFRESH_PROOF_SOURCE,
        "target_end_date": target_end_date.isoformat(),
        "verified_on": _cn_today().isoformat(),
        "verified_at_utc": datetime.now(timezone.utc).isoformat(),
    }


def _write_refresh_proof(root: Path, target_end_date: date, evidence: dict[str, object] | None = None,
                         *, before_commit=None) -> dict[str, object]:
    proof = _build_refresh_proof(target_end_date)
    if evidence is not None:
        proof["preflight_evidence"] = evidence
    path = root.resolve() / REFRESH_PROOF_REL
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            json.dump(proof, handle, ensure_ascii=False, indent=2)
            temp_path = Path(handle.name)
        if before_commit is not None:
            before_commit()
        temp_path.replace(path)
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
    return proof


def _load_refresh_proof(root: Path) -> dict[str, object] | None:
    path = root.resolve() / REFRESH_PROOF_REL
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None
    return payload if isinstance(payload, dict) else None


def _cn_today() -> date:
    return (datetime.now(timezone.utc) + timedelta(hours=8)).date()


def _csv_last_date(path: Path, candidates: Iterable[str]) -> date | None:
    if not path.is_file():
        return None
    header, rows, last_row = _read_csv_header_and_rows(path)
    if rows <= 0 or last_row is None:
        return None
    for name in candidates:
        if name in header:
            return _parse_date(last_row.get(name, ""))
    return None


def _csv_symbols(path: Path) -> list[str]:
    if not path.is_file():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if "symbol" not in (reader.fieldnames or []):
            return []
        symbols: list[str] = []
        for row in reader:
            value = str(row.get("symbol") or "").strip()
            if value:
                symbols.append(value.zfill(6))
        return symbols


def _csv_has_valid_named_symbols(path: Path, expected_count: int = TOP_N) -> bool:
    if not path.is_file():
        return False
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        fields = set(reader.fieldnames or [])
        if not {"symbol", "name"}.issubset(fields):
            return False
        rows = list(reader)
    symbols = [str(row.get("symbol") or "").strip().zfill(6) for row in rows]
    names = [str(row.get("name") or "").strip() for row in rows]
    return bool(
        len(rows) == int(expected_count)
        and len(set(symbols)) == int(expected_count)
        and all(symbols)
        and all(names)
    )


def _latest_proxy_member_symbols(root: Path) -> list[str]:
    path = root / "outputs/microcap_top100_mom16_biweekly_live_v2_0_base_proxy_members.csv"
    if not path.is_file():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if "symbol" not in (reader.fieldnames or []) or "rebalance_date" not in (reader.fieldnames or []):
            return []
        rows = list(reader)
    if "name" not in (reader.fieldnames or []):
        return []
    dated_rows = [(row, _parse_date(str(row.get("rebalance_date") or ""))) for row in rows]
    dates = [value for _row, value in dated_rows if value is not None]
    if not dates:
        return []
    latest = max(dates)
    return [
        str(row.get("symbol") or "").strip().zfill(6)
        for row, value in dated_rows
        if value == latest
        and str(row.get("symbol") or "").strip()
        and str(row.get("name") or "").strip()
    ]


def _current_member_symbols(root: Path) -> list[str]:
    # A valid v2.0 static context is the sole authority for the current live
    # member set. Older version-family snapshots are retained for audit only;
    # unioning them can silently reintroduce obsolete or ST securities.
    if _has_current_v2_static_member_context(root):
        _target_path, effective_path = _current_v2_static_member_paths(root)
        return sorted(set(_csv_symbols(effective_path)))

    symbols: set[str] = set()
    for pattern in STATIC_EFFECTIVE_MEMBER_GLOBS:
        for path in root.glob(pattern):
            symbols.update(_csv_symbols(path))
    if not symbols:
        symbols.update(_latest_proxy_member_symbols(root))
    return sorted(symbols)


def current_notice_member_symbols(root: Path) -> list[str]:
    """Reuse the native actual-position and current-target transport union."""
    return _transport_member_symbols(root, require_effective=True)


def verify_intraday_notice_refresh_proof(root: Path, proof: dict, *, signal_day=None,
                                         previous_session=None, before_request=None) -> dict:
    from scripts.realtime_member_notice_audit import verify_current_member_notice_audit
    reference = proof.get("preflight_evidence", {}).get("current_member_notice_audit")
    if not isinstance(reference, dict):
        raise RuntimeError("Realtime current-member notice audit is missing from preflight proof")
    signal_day = signal_day or _preflight_now().date()
    previous_session = previous_session or _parse_date(str(proof.get("target_end_date", "")))
    guard = before_request or _preflight_request_guard("intraday")
    guard()
    try:
        verified = verify_current_member_notice_audit(
            root, reference, current_notice_member_symbols(root), signal_day, previous_session,
            before_request=guard)
    except Exception as error:
        raise RuntimeError("Realtime current-member notice audit verification failed: " + str(error)) from error
    guard()
    return {
        "notice_audit_required": True,
        "notice_audit_id": verified["audit_id"],
        "notice_audit_policy_revision": verified["policy_revision"],
        "notice_observation_start": verified["observation_start"],
        "notice_observation_end": verified["observation_end"],
        "notice_audit_manifest_path": verified["manifest_path"],
        "notice_audit_manifest_sha256": verified["manifest_sha256"],
    }


def _current_notice_audit_transport_files(root: Path) -> list[str]:
    proof = _load_refresh_proof(root)
    reference = (proof or {}).get("preflight_evidence", {}).get("current_member_notice_audit")
    if reference is None:
        return []
    from scripts.realtime_member_notice_audit import current_member_notice_audit_files
    return sorted(current_member_notice_audit_files(root, reference))


def _current_v2_static_member_paths(root: Path) -> tuple[Path, Path]:
    prefix = root / V2_STATIC_CONTEXT_PREFIX
    return Path(f"{prefix}_target_members.csv"), Path(f"{prefix}_effective_members.csv")


def _has_current_v2_static_member_context(root: Path) -> bool:
    proxy_members = root / REQUIRED_FILES[4]
    latest_proxy_rebalance = _csv_last_date(proxy_members, ("rebalance_date",))
    prefix = root / V2_STATIC_CONTEXT_PREFIX
    meta_path = Path(f"{prefix}_meta.json")
    target_path, effective_path = _current_v2_static_member_paths(root)
    changes_path = Path(f"{prefix}_rebalance_changes.csv")
    if latest_proxy_rebalance is None or not all(
        path.is_file() and path.stat().st_size > 0
        for path in (meta_path, target_path, effective_path, changes_path)
    ):
        return False
    try:
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
    except Exception:
        return False
    if _parse_date(str(meta.get("latest_rebalance") or "")) != latest_proxy_rebalance:
        return False
    for path in (target_path, effective_path):
        if not _csv_has_valid_named_symbols(path):
            return False
    return True


def _current_st_symbols(root: Path) -> set[str]:
    path = root / ".microcap_index_cache/current_st.csv"
    if not path.is_file():
        return set()
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        code_field = "code" if "code" in (reader.fieldnames or []) else "symbol"
        if code_field not in (reader.fieldnames or []):
            return set()
        return {
            str(row.get(code_field) or "").strip().zfill(6)
            for row in reader
            if str(row.get(code_field) or "").strip()
        }


def _current_v2_effective_member_st_names(root: Path) -> list[str]:
    if not _has_current_v2_static_member_context(root):
        return []
    _target_path, effective_path = _current_v2_static_member_paths(root)
    if not effective_path.is_file():
        return []
    with effective_path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if "name" not in (reader.fieldnames or []):
            return []
        return sorted(
            {
                name
                for row in reader
                if (name := str(row.get("name") or "").strip())
                and name.upper().startswith(("ST", "*ST", "PT"))
            }
        )


def _proxy_effective_member_symbols(root: Path, *, required: bool = False) -> list[str]:
    path = root / PROXY_EFFECTIVE_MEMBERS_REL
    if not path.is_file():
        if required:
            raise ValueError("missing actual proxy effective-member state required for new packing")
        return []
    header, rows, _ = _read_csv_header_and_rows(path)
    symbols = _csv_symbols(path)
    if (not {"as_of_date", "symbol"}.issubset(header) or rows != TOP_N
            or len(symbols) != TOP_N or len(set(symbols)) != TOP_N
            or any(len(symbol) != 6 or not symbol.isascii() or not symbol.isdigit() for symbol in symbols)):
        raise ValueError("actual proxy effective-member state must contain 100 unique symbols")
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        dates = {_parse_date(str(row.get("as_of_date") or "")) for row in csv.DictReader(handle)}
    if len(dates) != 1 or None in dates:
        raise ValueError("actual proxy effective-member state has missing or inconsistent dates")
    return sorted(symbols)


def _transport_member_symbols(root: Path, *, require_effective: bool = False) -> list[str]:
    # Transport needs both executed positions and target lists. This union does
    # not alter which 100 symbols are published as the current live target.
    symbols = set(_proxy_effective_member_symbols(root, required=require_effective))
    symbols.update(_current_member_symbols(root))
    symbols.update(_latest_proxy_member_symbols(root))
    if _has_current_v2_static_member_context(root):
        for path in _current_v2_static_member_paths(root):
            symbols.update(_csv_symbols(path))
    return sorted(symbols)


def _transport_universe_symbols(root: Path) -> list[str]:
    """Keep the audited ranking universe, not just today's positions, recoverable."""
    return sorted(path.stem for path in (root / ".microcap_index_cache/security_meta").glob("*.json")
                  if len(path.stem) == 6 and path.stem.isascii() and path.stem.isdigit())


def validate_universe_cache_transport(root: Path) -> list[str]:
    errors = []
    for symbol in _transport_universe_symbols(root):
        for directory, date_column, value_columns in (
            (PRICE_CACHE_DIR, "date", {"close_raw"}),
            (SHARE_CACHE_DIR, "change_date", {"total_shares_10k"}),
        ):
            path = root / directory / f"{symbol}.csv"
            try:
                with path.open("r", encoding="utf-8-sig", newline="") as stream:
                    reader = csv.DictReader(stream)
                    if not ({date_column} | value_columns).issubset(reader.fieldnames or []):
                        raise ValueError("required columns missing")
                    if next(reader, None) is None:
                        raise ValueError("empty cache")
            except (OSError, ValueError) as exc:
                errors.append(f"ranking universe cache unavailable: {symbol}/{directory}: {exc}")
    return errors


def _iter_current_member_cache_files(root: Path) -> list[str]:
    files: list[str] = []
    for symbol in sorted(set(_transport_member_symbols(root)) | set(_transport_universe_symbols(root))):
        for cache_dir in (PRICE_CACHE_DIR, SHARE_CACHE_DIR, ADJUSTED_PRICE_CACHE_DIR):
            rel = f"{cache_dir}/{symbol}.csv"
            if (root / rel).is_file():
                files.append(rel)
    return sorted(set(files))


def materialize_member_cache_inputs(root: Path, freq_mod) -> list[dict[str, object]]:
    """Freeze official shared-cache selections locally without replacing local data."""
    root = root.resolve()
    plans = []
    for symbol in sorted(set(_transport_member_symbols(root, require_effective=True)) | set(freq_mod.list_backtest_universe_symbols())):
        for relative, local_dir, shared_dir, optional in (
            (PRICE_CACHE_DIR, freq_mod.PRICE_DIR, freq_mod.SHARED_PRICE_DIR, False),
            (SHARE_CACHE_DIR, freq_mod.SHARE_DIR, freq_mod.SHARED_SHARE_DIR, False),
            (ADJUSTED_PRICE_CACHE_DIR, freq_mod.ADJ_PRICE_DIR, freq_mod.SHARED_ADJ_PRICE_DIR, True),
        ):
            target = root / relative / f"{symbol}.csv"
            if Path(local_dir).resolve() != target.parent.resolve():
                raise ValueError(f"official cache root differs from transport root: {relative}")
            selected = freq_mod.resolve_cache_path(local_dir, shared_dir, symbol)
            if target.exists():
                # Even a damaged local cache is never silently replaced by a
                # shared copy; the regular transport validator diagnoses it.
                if selected is None or Path(selected).resolve() != target.resolve():
                    raise ValueError(f"official resolver did not prefer existing canonical cache: {target}")
                continue
            if selected is None:
                if optional:
                    continue
                raise FileNotFoundError(f"official loader has no required member cache: {relative}/{symbol}.csv")
            source = Path(selected).resolve()
            if not source.is_file() or source.stat().st_size <= 0:
                raise ValueError(f"official loader selected empty or invalid cache: {source}")
            plans.append((source, target, _sha256(source)))
    records = []
    for source, target, expected in plans:
        target.parent.mkdir(parents=True, exist_ok=True)
        # Exclusive creation also prevents a concurrent refresh from being
        # overwritten between resolver selection and materialization.
        with target.open("xb") as destination:
            try:
                with source.open("rb") as origin:
                    shutil.copyfileobj(origin, destination)
            except BaseException:
                destination.close()
                target.unlink()
                raise
        if _sha256(target) != expected or _sha256(source) != expected:
            target.unlink()
            raise RuntimeError(f"cache changed during materialization: {source}")
        records.append({"source": str(source), "local": target.relative_to(root).as_posix(),
                        "source_sha256": expected, "local_sha256": expected,
                        "bytes": target.stat().st_size})
    return records


def validate_member_cache_transport(root: Path, anchor: date | None) -> list[str]:
    """New bundles require complete actual-position legs; legacy restore stays readable."""
    try:
        symbols = _transport_member_symbols(root, require_effective=True)
    except (OSError, ValueError) as exc:
        return [str(exc)]
    errors = []
    for symbol in symbols:
        for directory, date_column, value_columns in (
            (PRICE_CACHE_DIR, "date", {"close_raw"}),
            (SHARE_CACHE_DIR, "change_date", {"total_shares_10k"}),
            (ADJUSTED_PRICE_CACHE_DIR, "date", {"close_qfq", "close_adj", "close_raw"}),
        ):
            path = root / directory / f"{symbol}.csv"
            if directory == ADJUSTED_PRICE_CACHE_DIR and not path.exists():
                continue
            try:
                header, rows, _ = _read_csv_header_and_rows(path)
                last = _csv_last_date(path, (date_column,))
                if rows <= 0 or date_column not in header or not value_columns.intersection(header) or last is None:
                    raise ValueError("empty or invalid cache schema/dates")
                if directory == PRICE_CACHE_DIR and anchor is not None and last < anchor:
                    raise ValueError(f"raw-price cache ends at {last}, before anchor {anchor}")
            except (OSError, ValueError) as exc:
                errors.append(f"incomplete member cache for transport: {path.relative_to(root).as_posix()}: {exc}")
    return errors


# Process-local successes only. Every lookup rehashes the complete dependency
# trees; no disk certificate or mtime-based shortcut is used.
_RETURN_BASIS_SUCCESS_MEMO: dict[str, tuple] = {}
_RETURN_BASIS_SCAN_METRICS: dict[str, dict] = {}


def return_basis_scan_metrics(root: Path) -> dict:
    """Bounded diagnostics only; never an input, certificate or reuse authority."""
    return copy.deepcopy(_RETURN_BASIS_SCAN_METRICS.get(str(Path(root).resolve()), {}))

# This reviewed transition consumes the exact already-certified D4 inputs with
# stricter/faster validators. It is not a wildcard for future code or data.
VALIDATION_SOURCE_REVIEW = {
    "revision": "validation_only_exact_d4_20261105_v1",
    "expected_date": "2026-11-04",
    "manifest_sha256": "fcfd965474103edecb4f87ae976c4caaa6e09c978fb21135196300dc035dd1ed",
    "stock_fingerprint_sha256": "50d597f4e63502a69e05f583de94f9698f7f66f974a61f75a6e9ae6ec4c3fd49",
    "changes": {
        "scripts/st_history_scope.py": (
            "1365b7c0aa289efc30537ef2ede5a1bd7126952bd29c6a026a69d9d25659e47b",
            "e4ee3b06d91ba562c68354217def93d1d72482924138963ff34a706b9c15a063"),
        "scripts/st_notice_incremental.py": (
            "d1b0f043137e0627f0510b95be42722e1018f0d40bcf59d8655687f63ceafae8",
            "0592bd87c515af2c7e819681e9c87714737d21c8d833050e4db0403625d2cdc3"),
        "scripts/st_notice_refresh.py": (
            "629ef0a87a65673f68d960d3bdb62faedca84e2a8010b766289d98b4749133dc",
            "42b94db9a41c197bbd9124f83aec955eaa5619938d84cebd951875236d550893"),
        "microcap_top100_mom16_biweekly_live_v2_0.py": (
            "a0d57396c61497f139d154cfbfdee6bd3bb8ce73761c6a4bf50cec0c74a31208",
            "0cdbcc9c2338e1522815dd927b1750b32bbd4ea5891e6f5c7bf59d1ee20f8aef"),
    },
}


# Independently reviewed successor of the same certified D4 data identity.
# This does not alter the sealed historical validation certificate above.
SEMANTIC_TAIL_SOURCE_REVIEW = {
    "revision": "semantic_metadata_tail_exact_d4_20261105_v1",
    "expected_date": "2026-11-04",
    "stock_fingerprint_sha256": "50d597f4e63502a69e05f583de94f9698f7f66f974a61f75a6e9ae6ec4c3fd49",
    "file_count": 16315,
    "data_sha256": "188aab4e5aea57f2cc230c22fee462fa96533e53edb02458c32997f1411afe3a",
    "changes": {
        "scripts/st_history_scope.py": (
            "1365b7c0aa289efc30537ef2ede5a1bd7126952bd29c6a026a69d9d25659e47b",
            "e4ee3b06d91ba562c68354217def93d1d72482924138963ff34a706b9c15a063"),
        "scripts/st_notice_incremental.py": (
            "d1b0f043137e0627f0510b95be42722e1018f0d40bcf59d8655687f63ceafae8",
            "0592bd87c515af2c7e819681e9c87714737d21c8d833050e4db0403625d2cdc3"),
        "scripts/st_notice_refresh.py": (
            "629ef0a87a65673f68d960d3bdb62faedca84e2a8010b766289d98b4749133dc",
            "42b94db9a41c197bbd9124f83aec955eaa5619938d84cebd951875236d550893"),
        "scripts/st_metadata_refresh.py": (
            "26537556d2cc58d899052ca0027f575b9f6d64fe03ca75651bf9f5f9a17dd0e8",
            "5ecf65d6124310a777f62f3c8ac76c72000acce6482b99ce2359f52ffc34a992"),
    },
}


# Exact approved 301288 zero-total-change notice; all existing data bytes remain
# bound to the certified D4 fingerprint. The original reviews stay immutable.
APPROVED_301288_SOURCE_REVIEW = copy.deepcopy(SEMANTIC_TAIL_SOURCE_REVIEW)
APPROVED_301288_SOURCE_REVIEW["revision"] = "approved_301288_zero_total_20261106_v1"
APPROVED_301288_SOURCE_REVIEW["changes"].update({'scripts/share_unchanged_tail.py': ['cf66976ca3cea83c5fe9fa67cfe816948141479cda00320e70e6406444c1a6fd', 'd06f70d2961d662bdcdfd414402e47eb32b311cb22edd1ea9796e92f42788d0a'], 'data/share_source_future_plan_reviews.json': ['db9799bfc30a2108a523f3b7654db7de4cad326b232d7e72828f8b11be437f7a', 'c23994a80008f413d7211caf48d24dde66335e2e149d7c9120c3a7187fb940f7']})


APPROVED_603028_SOURCE_REVIEW = copy.deepcopy(APPROVED_301288_SOURCE_REVIEW)
APPROVED_603028_SOURCE_REVIEW["revision"] = "approved_603028_dated_observation_20261106_v1"
APPROVED_603028_SOURCE_REVIEW["changes"].update({'scripts/share_change_source.py': ['2231debbff5ed1d85ecb31ac25ba5db4bfd7050d6d7f55920e0dde5299a68517', '98f8fd4ab69a62bc8b340875fbb9d1f71ff5f974d5310c392419561450225df3'], 'scripts/share_unchanged_tail.py': ['cf66976ca3cea83c5fe9fa67cfe816948141479cda00320e70e6406444c1a6fd', 'f4bf84f795b83817f8113c83ff649545566da51d2fbff9fcf17f194da53bf0f7'], 'data/share_source_future_plan_reviews.json': ['db9799bfc30a2108a523f3b7654db7de4cad326b232d7e72828f8b11be437f7a', '972825f752eb59d274c14e6a009f1b92cbed2e4a3f45ad5adce027f3b174e2e1']})


# Source-only continuation of the freshly rehashed, complete Nov5 input set.
# No old data, proxy metadata or sealed historical review is rewritten.
HISTORICAL_CLOSE_D5_SOURCE_REVIEW = {
    "revision": "dated_historical_share_close_exact_d5_20261109_v1",
    "expected_date": "2026-11-05",
    "stock_fingerprint_sha256": "992f1e8a37d3184e61042c01976b9a11ea0ad33ce8daed65bc534747d246d13d",
    "file_count": 16315,
    "data_sha256": "cea0c00810a10b3e45877536c38dbb3b98e6ba13dfc3dfe30f9d586d58204b2e",
    "changes": {"scripts/share_change_source.py": (
        "98f8fd4ab69a62bc8b340875fbb9d1f71ff5f974d5310c392419561450225df3",
        "80d9f25995ea992a87fd619f50721c014c794cb539790e448a25aba46a7b4fb8"),
        "scripts/share_unchanged_tail.py": (
        "f4bf84f795b83817f8113c83ff649545566da51d2fbff9fcf17f194da53bf0f7",
        "f97d5ef6ed1814f36551579580b4075316dbdd188d70b38c4c9a842e18f3aa27")},
}


APPROVED_EVENT_REOBSERVATION_D5_SOURCE_REVIEW = copy.deepcopy(HISTORICAL_CLOSE_D5_SOURCE_REVIEW)
APPROVED_EVENT_REOBSERVATION_D5_SOURCE_REVIEW["revision"] = "dated_historical_share_close_exact_d5_20261109_v2"
APPROVED_EVENT_REOBSERVATION_D5_SOURCE_REVIEW["changes"]["scripts/share_unchanged_tail.py"] = (
    "f4bf84f795b83817f8113c83ff649545566da51d2fbff9fcf17f194da53bf0f7",
    "1266562cb77158266cbba7b1c99b732b6ac8b57002b39b6bab204ed6c3b8f202")

# Forward-window support leaves all pre-existing source protocols unchanged.
# This is limited to the same freshly rehashed approved D5 data; it cannot
# authorize another dataset, reverse transition, history rewrite or future code.
DATED_WINDOW_D5_SOURCE_REVIEW = copy.deepcopy(APPROVED_EVENT_REOBSERVATION_D5_SOURCE_REVIEW)
DATED_WINDOW_D5_SOURCE_REVIEW['revision'] = 'complete_dated_share_window_exact_d5_20261109_v3'
DATED_WINDOW_D5_SOURCE_REVIEW['changes']['scripts/share_change_source.py'] = (
    '98f8fd4ab69a62bc8b340875fbb9d1f71ff5f974d5310c392419561450225df3',
    'fea12d2e9467054251babe6f19f2c0ddf5b50317c5d0a8c9a269df827e8f3ad4')

# Same provider, arguments, validation, timeout and session contents. Retain
# verified day keys for a multi-session readback instead of evicting its prefix.
LOCAL_WINDOW_CALENDAR_D5_SOURCE_REVIEW = copy.deepcopy(DATED_WINDOW_D5_SOURCE_REVIEW)
LOCAL_WINDOW_CALENDAR_D5_SOURCE_REVIEW['revision'] = 'complete_dated_window_calendar_cache_exact_d5_20261109_v4'
LOCAL_WINDOW_CALENDAR_D5_SOURCE_REVIEW['changes']['scripts/exchange_calendar.py'] = (
    '9eb3ef9dee3298ab0ec5d7792dd607d3a1a07c55c93a1442af1779c44ca9067b',
    '8c5f82f72fee80b8ffb5ca381bb894bdf82eeb267678800ba972bf9bad64abcb')

EXACT_STRUCTURE_D5_SOURCE_REVIEW = copy.deepcopy(LOCAL_WINDOW_CALENDAR_D5_SOURCE_REVIEW)
EXACT_STRUCTURE_D5_SOURCE_REVIEW['revision'] = 'complete_window_exact_300743_structure_d5_20261109_v5'
EXACT_STRUCTURE_D5_SOURCE_REVIEW['changes']['scripts/share_change_source.py'] = (
    '98f8fd4ab69a62bc8b340875fbb9d1f71ff5f974d5310c392419561450225df3',
    '0210a25b93f459c96990cf0b16334f264b0d9f9f04f3f5cfee19fa40048bc40c')

EXACT_LATER_FUTURE_D5_SOURCE_REVIEW = copy.deepcopy(EXACT_STRUCTURE_D5_SOURCE_REVIEW)
EXACT_LATER_FUTURE_D5_SOURCE_REVIEW['revision'] = 'complete_window_exact_unconsumed_688092_plan_d5_20261109_v6'
EXACT_LATER_FUTURE_D5_SOURCE_REVIEW['changes']['scripts/share_change_source.py'] = (
    '98f8fd4ab69a62bc8b340875fbb9d1f71ff5f974d5310c392419561450225df3',
    '2850b7ebe49bbdd2bbbb577786017e8b54163d2f61d9784c4c75dfef792e72e7')

# Opt-in scoped metadata ancestry keeps the default full-market renewal strict.
# Include the already published transport-only successor from main exactly.
SCOPED_METADATA_D5_SOURCE_REVIEW = copy.deepcopy(EXACT_LATER_FUTURE_D5_SOURCE_REVIEW)
SCOPED_METADATA_D5_SOURCE_REVIEW['revision'] = 'scoped_ancestor_metadata_and_published_transport_exact_d5_20261109_v7'
SCOPED_METADATA_D5_SOURCE_REVIEW['changes']['scripts/st_metadata_refresh.py'] = (
    '5ecf65d6124310a777f62f3c8ac76c72000acce6482b99ce2359f52ffc34a992',
    '14f7162e90accc385499155aed55ab540b293ec23a0ad6d357abcd212e64ca6a')
SCOPED_METADATA_D5_SOURCE_REVIEW['changes']['scripts/stock_daily_alternative.py'] = (
    '261e03ecc279011e21de8a7b1ee27114740c73da61d5b26b078f5be9e032efc6',
    '95dad1ffa24d13903fe845990afb2e370308ed44284f4428fd900c634a04be7d')

# Recovery does not change the original source data or historical authority.
# Both recovery routes preserve genuine observations and remain bounded.
RECOVERABLE_PREPARATION_D5_SOURCE_REVIEW = copy.deepcopy(SCOPED_METADATA_D5_SOURCE_REVIEW)
RECOVERABLE_PREPARATION_D5_SOURCE_REVIEW['revision'] = 'recoverable_scoped_sources_exact_d5_20261109_v8'
RECOVERABLE_PREPARATION_D5_SOURCE_REVIEW['changes']['scripts/share_change_source.py'] = (
    '98f8fd4ab69a62bc8b340875fbb9d1f71ff5f974d5310c392419561450225df3',
    '9272a521cc7306135f0df2488b85834f9a60374848d7efe3dc5d2bb446d4cdd3')
RECOVERABLE_PREPARATION_D5_SOURCE_REVIEW['changes']['scripts/st_notice_refresh.py'] = (
    '42b94db9a41c197bbd9124f83aec955eaa5619938d84cebd951875236d550893',
    'a9ee19c96df52517d45b0d7e56f82a4b7c924cdaaa72f2818c0a32f7d772a83e')

EXACT_FUTURE_STRUCTURE_D5_SOURCE_REVIEW = copy.deepcopy(RECOVERABLE_PREPARATION_D5_SOURCE_REVIEW)
EXACT_FUTURE_STRUCTURE_D5_SOURCE_REVIEW['revision'] = 'unconsumed_exact_301429_future_structure_d5_20261109_v9'
EXACT_FUTURE_STRUCTURE_D5_SOURCE_REVIEW['changes']['scripts/share_change_source.py'] = (
    '98f8fd4ab69a62bc8b340875fbb9d1f71ff5f974d5310c392419561450225df3',
    '996e3eb846894acc03cd0ac62e87bc5bf8fafe16dae686e83f65db71585b1112')
EXACT_FUTURE_STRUCTURE_D5_SOURCE_REVIEW['changes']['scripts/share_unchanged_tail.py'] = (
    'f4bf84f795b83817f8113c83ff649545566da51d2fbff9fcf17f194da53bf0f7',
    '85bb77979ecdb179c2f3a71ce17261dd9c4bd0cd60b9a8c90c83d183a79146b2')

# The public current-authority validator is unchanged; the new reader verifies
# archived original receipts under their real paths and clocks. Exact D5 only.
ARCHIVED_REFRESH_RECEIPT_D5_SOURCE_REVIEW = copy.deepcopy(EXACT_FUTURE_STRUCTURE_D5_SOURCE_REVIEW)
ARCHIVED_REFRESH_RECEIPT_D5_SOURCE_REVIEW['revision'] = 'original_archived_refresh_receipt_reader_exact_d5_20261109_v10'
ARCHIVED_REFRESH_RECEIPT_D5_SOURCE_REVIEW['changes']['scripts/st_notice_refresh.py'] = (
    '42b94db9a41c197bbd9124f83aec955eaa5619938d84cebd951875236d550893',
    '0091610545f494d3c3e347596049bee39494fc9c4a4b557fa0dbdcb838443351')

SEALED_BASIS_CACHE_D5_SOURCE_REVIEW = copy.deepcopy(ARCHIVED_REFRESH_RECEIPT_D5_SOURCE_REVIEW)
SEALED_BASIS_CACHE_D5_SOURCE_REVIEW['revision'] = 'sealed_unchanged_d5_factor_sources_exact_d5_20261109_v11'
SEALED_BASIS_CACHE_D5_SOURCE_REVIEW['changes']['scripts/stock_return_pipeline.py'] = (
    '19eb18eecf7a335ce791c3194060caa53f2170a54598f16dd9172fc2dc4a031d',
    '24f668a1fea1570b92c31dcace7f01a0f1e2f8f0f59725166f3a413ce0e706f3')

# Exact already-computed scoped 9-Nov input identity. The native 7556d588
# candidate fully reconstructed every issuer; only unchanged D5 source bytes
# can use the sealed equivalence reader, under the same math/runtime/calendar.
SEALED_BASIS_CACHE_N9_SOURCE_REVIEW = {
    'revision':'sealed_d5_equivalence_reader_exact_scoped_n9_20261109',
    'stock_fingerprint_sha256':'5139db3b0a3958d2f079535fc1f8ac5e39d21f80d992ab2ef2829a640004a36c',
    'file_count':16315,
    'data_sha256':'c1e89a5ed0b2cac394528c1fef726a88b765d300708b7769dbc7637d89c8a410',
    'changes':{'scripts/stock_return_pipeline.py':(
        '19eb18eecf7a335ce791c3194060caa53f2170a54598f16dd9172fc2dc4a031d',
        '24f668a1fea1570b92c31dcace7f01a0f1e2f8f0f59725166f3a413ce0e706f3')},
}

# Normal v1 inputs retain the exact old verification path. Only the explicit
# v2 continuation parser adds archived authorities and per-issuer horizons.
FORWARD_CONSUMPTION_D5_SOURCE_REVIEW=copy.deepcopy(SEALED_BASIS_CACHE_D5_SOURCE_REVIEW)
FORWARD_CONSUMPTION_D5_SOURCE_REVIEW['revision']='native_forward_consumption_exact_d5_20261110_v12'
FORWARD_CONSUMPTION_D5_SOURCE_REVIEW['changes']['scripts/stock_return_pipeline.py']=(
    '19eb18eecf7a335ce791c3194060caa53f2170a54598f16dd9172fc2dc4a031d',
    '3c248e53500ea3952057f953bfe8e87e03f47eeb076d7b1a4a224ddf9b599ecb')
FORWARD_CONSUMPTION_N9_SOURCE_REVIEW=copy.deepcopy(SEALED_BASIS_CACHE_N9_SOURCE_REVIEW)
FORWARD_CONSUMPTION_N9_SOURCE_REVIEW['revision']='native_forward_consumption_exact_n9_20261110'
FORWARD_CONSUMPTION_N9_SOURCE_REVIEW['changes']['scripts/stock_return_pipeline.py']=(
    '19eb18eecf7a335ce791c3194060caa53f2170a54598f16dd9172fc2dc4a031d',
    '3c248e53500ea3952057f953bfe8e87e03f47eeb076d7b1a4a224ddf9b599ecb')

# Exact source-only acceptance of the unchanged 118,220,000-share provider
# reobservation. It writes no historical share CSV row and asserts no legal
# effective date. Original D4 and previous source reviews remain immutable.
TOTAL_NEUTRAL_SHARE_D5_SOURCE_REVIEW=copy.deepcopy(FORWARD_CONSUMPTION_D5_SOURCE_REVIEW)
TOTAL_NEUTRAL_SHARE_D5_SOURCE_REVIEW['revision']='exact_total_neutral_301429_source_d5_20261110'
TOTAL_NEUTRAL_SHARE_D5_SOURCE_REVIEW['changes']['scripts/share_change_source.py']=(
    '98f8fd4ab69a62bc8b340875fbb9d1f71ff5f974d5310c392419561450225df3',
    '3dfb3ad0facbda0b8994af3767272fd35e22b16554993a60f6942d3e8bd74b7b')
TOTAL_NEUTRAL_SHARE_LEGACY_N9_SOURCE_REVIEW=copy.deepcopy(FORWARD_CONSUMPTION_N9_SOURCE_REVIEW)
TOTAL_NEUTRAL_SHARE_LEGACY_N9_SOURCE_REVIEW['revision']='exact_total_neutral_301429_source_legacy_n9_20261110'
TOTAL_NEUTRAL_SHARE_LEGACY_N9_SOURCE_REVIEW['changes']['scripts/share_change_source.py']=(
    '996e3eb846894acc03cd0ac62e87bc5bf8fafe16dae686e83f65db71585b1112',
    '3dfb3ad0facbda0b8994af3767272fd35e22b16554993a60f6942d3e8bd74b7b')
TOTAL_NEUTRAL_SHARE_NATIVE_N9_SOURCE_REVIEW={
    'revision':'exact_total_neutral_301429_source_native_n9_20261110',
    'stock_fingerprint_sha256':'7d69dc19fd4dad6149bdb32f131f3dcc7bd5dc4da9777684b7d7267f27e07cfb',
    'file_count':16315,
    'data_sha256':'c1e89a5ed0b2cac394528c1fef726a88b765d300708b7769dbc7637d89c8a410',
    'changes':{'scripts/share_change_source.py':(
        '996e3eb846894acc03cd0ac62e87bc5bf8fafe16dae686e83f65db71585b1112',
        '3dfb3ad0facbda0b8994af3767272fd35e22b16554993a60f6942d3e8bd74b7b')},
}


# The exact November 12 whole archive from run 43261210223, artifact 13969276381.
# Later total-neutral issuer observations only extend the reader. The original
# code and input bytes remain part of the archived lineage.
NOV12_ARCHIVE_SHARE_SOURCE_REVIEW = {
    "revision": "exact_20261112_whole_archive_share_reader_20261117",
    "stock_fingerprint_sha256": "fe2c0358fd780a5948f4ea2c129c59865457fd6a1b3f8d598c1925ba04fca9ef",
    "file_count": 16315,
    "data_sha256": "74a4b5c311b9e03a06c8123e501b61b2aedc3c252367c2bf44f5df02e2859e35",
    "changes": {
        "scripts/share_change_source.py": (
            "fdbc6292597ced431cf76bfdd9ad564c70042f8d603ee867f79d5da2bed2339e",
            "cc51abb0834eae664f198440f0de95d7c1ba2a3d017860976f34737d7f0e675b",
        ),
    },
}


# User-approved 688511 November 12 archive. All 300 admitted source chains
# and the newly admitted issuer were read through the released share reader.
NOV12_688511_SHARE_SOURCE_REVIEW = {
    "revision": "exact_20261112_688511_approved_archive_share_reader",
    "stock_fingerprint_sha256": "adb383ac6f041cff080c1e58a96d230685702cdcf6b3a9917b8bb52cf4a5a01b",
    "file_count": 16325,
    "data_sha256": "77b675ac770bc9a6fd72593f4aa98de549a5052935f1ee048b64b7a4ee4582e7",
    "changes": {
        "scripts/share_change_source.py": (
            "fdbc6292597ced431cf76bfdd9ad564c70042f8d603ee867f79d5da2bed2339e",
            "eca35fb9465e8a5aaad9b5fc7b64cfffa9a5467aa7dbe8bbf29f7eb6326b2a38",
        ),
    },
}

# Preserve the complete 26-Nov seed while accepting the two reviewed
# zero-total December disclosures in the successor reader.
NOV26_DEC01_SHARE_SOURCE_REVIEW = {
    "revision": "exact_20261126_archive_december_share_reader",
    "stock_fingerprint_sha256": "422dc34d99c48fbeb6a875a90805d0d508a5f5edfaba84c915187190a43e22be",
    "file_count": 16325,
    "data_sha256": "b3c1b5c1da99e34614b75f8c2a95b698a11300c62599f2f3910364e25af1e2d6",
    "changes": {
        "scripts/share_change_source.py": (
            "eca35fb9465e8a5aaad9b5fc7b64cfffa9a5467aa7dbe8bbf29f7eb6326b2a38",
            "073135a4f44ff4476c012ec2adf410495a9fa51988f61ccca7069d3db529a3ce",
        ),
    },
}


# The accepted December 2 seed has identical price, share evidence and ST state
# under the reviewed 002671 forward-event reader. Other archives are excluded.
DEC02_DEC04_SHARE_SOURCE_REVIEW = {
    "revision": "exact_20261202_archive_dec04_share_reader",
    "stock_fingerprint_sha256": "7643bea4fd9f75869106f2b3780bd86d3a97a14cca702796cc0c9d3957f5fcec",
    "file_count": 16325,
    "data_sha256": "22f073a926274343a32a7cd66c5621bc38cdf721926abf5dff3f502139171d07",
    "changes": {
        "scripts/share_change_source.py": (
            "073135a4f44ff4476c012ec2adf410495a9fa51988f61ccca7069d3db529a3ce",
            "dca2b942a0344e595fdf8d56598a4618ab6bc411d0fec790c5e58e8e6e92b390",
        ),
    },
}


# The approved December 7 archive has identical evidence bytes with the
# December 8 source reader. Admit only this archive and exact reader change.
DEC07_DEC08_SHARE_SOURCE_REVIEW = {
    "revision": "exact_20261207_archive_dec08_share_reader",
    "stock_fingerprint_sha256": "92ad8859d956d12380a366bd92b68181cda3190905e3877595e5d482ce911771",
    "file_count": 16325,
    "data_sha256": "cfaf18f4aaa797b2b6f84658f7936544f4bf501c526ba46fea377048eff2c1a8",
    "changes": {
        "scripts/share_change_source.py": (
            "dca2b942a0344e595fdf8d56598a4618ab6bc411d0fec790c5e58e8e6e92b390",
            "55e9617c6042977c1a47836efec508fb4bcaed0f0df4116afa6b9231ad5fb8c3",
        ),
    },
}


# The archived December 8 stock inputs remain byte-identical under the
# December 9 receiver's two total-neutral 301429 source reobservations.
DEC08_DEC09_SHARE_SOURCE_REVIEW = {
    "revision": "exact_20261208_archive_dec09_share_reader",
    "stock_fingerprint_sha256": "1e0f66e03e413a4806502bd5f96ad9e3c9c57c5df016b789b619f23dd844cc06",
    "file_count": 16325,
    "data_sha256": "d1e0e4b70f703957fe516fb6600b5176701953a296a55ecc008e1976b1088fae",
    "changes": {
        "scripts/share_change_source.py": (
            "55e9617c6042977c1a47836efec508fb4bcaed0f0df4116afa6b9231ad5fb8c3",
            "64c00b1a3f680d759d4224e4e0164f899f8998a799bb7aab83e5eed7e8a4def1",
        ),
    },
}


# Exact old archive and unchanged data bytes only; no source downgrade.
DEC08_DEC10_SHARE_SOURCE_REVIEW = {
    **DEC08_DEC09_SHARE_SOURCE_REVIEW,
    "revision": "exact_20261208_archive_dec10_share_reader",
    "changes": {"scripts/share_change_source.py": (
        "55e9617c6042977c1a47836efec508fb4bcaed0f0df4116afa6b9231ad5fb8c3",
        "7aef97ddc175ba6b08ded0f40469071c9ebc15550b235398abefb2f8e6956012",
    )},
}

DEC08_DEC10_605177_SOURCE_REVIEW = {
    **DEC08_DEC10_SHARE_SOURCE_REVIEW,
    "revision": "exact_20261208_archive_605177_publication_reader",
    "changes": {"scripts/share_change_source.py": (
        "55e9617c6042977c1a47836efec508fb4bcaed0f0df4116afa6b9231ad5fb8c3",
        "2f3d74f1dc8a331876e963b299844e4c2a99f926866c40241d091440eea4c7e0",
    )},
}

# The Dec 11 reader adds one date-specific check without changing the frozen Dec 8 inputs.
DEC08_DEC11_300995_SOURCE_REVIEW = {
    **DEC08_DEC10_605177_SOURCE_REVIEW,
    "revision": "exact_20261208_archive_dec11_300995_reader",
    "changes": {"scripts/share_change_source.py": (
        "55e9617c6042977c1a47836efec508fb4bcaed0f0df4116afa6b9231ad5fb8c3",
        "6e3de54d314bd1752d7190db24e6a227be9134ce99ef9f2efffb6e78965a205c",
    )},
}


def stock_input_evidence_matches_validated_source(recorded, current, *, root=None) -> bool:
    """Compare freshly computed inputs; allow only the exact reviewed old code.

    Callers still compute the entire current data/code fingerprint from disk and
    validate security metadata separately. Historical proxy metadata is never
    edited to pretend that its original producer was this release.
    """
    from scripts.stock_input_contract import SOURCE_FILES
    keys = {"file_count", "sha256", "code"}
    if not isinstance(recorded, dict) or not isinstance(current, dict):
        return False
    if set(recorded) != keys or set(current) != keys:
        return False
    if any(recorded[key] != current[key] for key in ("file_count", "sha256")):
        return False
    old, new = recorded["code"], current["code"]
    if not isinstance(old, dict) or not isinstance(new, dict) or set(old) != set(SOURCE_FILES) or set(new) != set(SOURCE_FILES):
        return False
    for value in (recorded, current):
        if (type(value["file_count"]) is not int or value["file_count"] < 1
                or not isinstance(value["sha256"], str)
                or re.fullmatch(r"[0-9a-f]{64}", value["sha256"]) is None
                or any(not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None
                       for digest in value["code"].values())):
            return False
    if recorded == current:
        return True
    identity = hashlib.sha256(json.dumps(recorded, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    changed = {name for name in old if old[name] != new[name]}
    for review in (VALIDATION_SOURCE_REVIEW, SEMANTIC_TAIL_SOURCE_REVIEW, APPROVED_301288_SOURCE_REVIEW,
                   APPROVED_603028_SOURCE_REVIEW, HISTORICAL_CLOSE_D5_SOURCE_REVIEW,
                   APPROVED_EVENT_REOBSERVATION_D5_SOURCE_REVIEW, DATED_WINDOW_D5_SOURCE_REVIEW,
                   LOCAL_WINDOW_CALENDAR_D5_SOURCE_REVIEW, EXACT_STRUCTURE_D5_SOURCE_REVIEW,
                   EXACT_LATER_FUTURE_D5_SOURCE_REVIEW, SCOPED_METADATA_D5_SOURCE_REVIEW,
                   RECOVERABLE_PREPARATION_D5_SOURCE_REVIEW, EXACT_FUTURE_STRUCTURE_D5_SOURCE_REVIEW,
                   ARCHIVED_REFRESH_RECEIPT_D5_SOURCE_REVIEW,SEALED_BASIS_CACHE_D5_SOURCE_REVIEW,
                   SEALED_BASIS_CACHE_N9_SOURCE_REVIEW,FORWARD_CONSUMPTION_D5_SOURCE_REVIEW,
                   FORWARD_CONSUMPTION_N9_SOURCE_REVIEW,TOTAL_NEUTRAL_SHARE_D5_SOURCE_REVIEW,
                   TOTAL_NEUTRAL_SHARE_LEGACY_N9_SOURCE_REVIEW,TOTAL_NEUTRAL_SHARE_NATIVE_N9_SOURCE_REVIEW,
                   NOV12_ARCHIVE_SHARE_SOURCE_REVIEW, NOV12_688511_SHARE_SOURCE_REVIEW,
                   NOV26_DEC01_SHARE_SOURCE_REVIEW, DEC02_DEC04_SHARE_SOURCE_REVIEW,
                   DEC07_DEC08_SHARE_SOURCE_REVIEW, DEC08_DEC09_SHARE_SOURCE_REVIEW,
                   DEC08_DEC10_SHARE_SOURCE_REVIEW, DEC08_DEC10_605177_SOURCE_REVIEW,
                   DEC08_DEC11_300995_SOURCE_REVIEW):
        if identity != review["stock_fingerprint_sha256"]:
            continue
        if review is not VALIDATION_SOURCE_REVIEW and (
                recorded["file_count"] != review["file_count"]
                or recorded["sha256"] != review["data_sha256"]):
            continue
        allowed = set(review["changes"]) & set(SOURCE_FILES)
        if changed == allowed and all(
                (old[name], new[name]) == tuple(review["changes"][name])
                for name in changed):
            return True
        # Keep the approved 688511 archive readable after the same source-only
        # reader update. Its exact archived data fingerprint still applies.
        share = "scripts/share_change_source.py"
        if review is NOV12_688511_SHARE_SOURCE_REVIEW and changed == allowed == {share}:
            original, previous = review["changes"][share]
            november_reader, december_reader = NOV26_DEC01_SHARE_SOURCE_REVIEW["changes"][share]
            if previous == november_reader and (old[share], new[share]) == (original, december_reader):
                return True
    from scripts.scoped_archive_source_revalidation import stock_compatible
    return stock_compatible(recorded, current, root)


def validation_source_review_metadata() -> dict:
    """Sealed historical review metadata; grants no current-source permission."""
    return copy.deepcopy(VALIDATION_SOURCE_REVIEW)


def validation_source_review(root: Path) -> dict:
    """Read back every exact changed source for native one-time certification."""
    review = validation_source_review_metadata()
    for name, (_before, after) in review["changes"].items():
        actual = hashlib.sha256((Path(root) / name).read_bytes().replace(b"\r\n", b"\n")).hexdigest()
        if actual != after:
            raise ValueError("Unreviewed validation source: " + name)
    return review


def _return_basis_input_fingerprint(root: Path, target: str, symbols: tuple[str, ...],
                                    *, _handoff=None, _metrics=None):
    import stat
    from collections import deque
    from concurrent.futures import ThreadPoolExecutor
    from scripts import stock_return_pipeline as pipeline
    from scripts import stock_return_basis, stock_return_basis_store, tradeability_evidence, exchange_calendar, verified_d5_basis_cache
    root = _extended(root)
    calendar = tuple(day.isoformat() for day in pipeline.sessions_for_day(date.fromisoformat(target)))
    fixed = [".microcap_index_cache/security_master.csv",
             "outputs/wind_microcap_top_100_biweekly_thursday_16y_cached.csv"]
    has_equivalence_reference = (root / verified_d5_basis_cache.REFERENCE).is_file()
    if has_equivalence_reference:
        fixed.append(verified_d5_basis_cache.REFERENCE)
    prefix = "outputs/microcap_top100_mom16_biweekly_live_v2_0_base_proxy_"
    fixed += [prefix + suffix for suffix in ("meta.json", "effective_members.csv", "members.csv", "turnover.csv")]
    forward_reader=None
    meta_path=root/(prefix+'meta.json')
    if meta_path.is_file():
        proof=json.loads(meta_path.read_bytes()).get('return_basis_consumption',{})
        if proof.get('revision')=='stock_return_consumption_v2':
            from scripts import scoped_forward_consumption as forward_reader
            fixed += forward_reader.dependency_names(root,proof)
            fixed += ['scripts/scoped_cap_boundary.py','scripts/scoped_forward_consumption.py']
    fixed=list(dict.fromkeys(fixed))
    trees = [".microcap_index_cache/" + name for name in ("prices_raw", "return_basis", "trade_status")]

    def linked(path):
        return path.is_symlink() or getattr(path, "is_junction", lambda: False)()

    def inventory():
        tick = time.monotonic()
        if _metrics is not None:
            _metrics["inventory_scans"] += 1
        try:
            return collect_inventory()
        finally:
            if _metrics is not None:
                _metrics["inventory_seconds"] += time.monotonic() - tick

    def collect_inventory():
        entries = []
        for relative in fixed:
            path = root / relative
            # Linked ancestors can redirect an otherwise identical relative tree.
            if any(linked(parent) for parent in (path, *path.parents) if parent != root):
                return None
            entries.append((relative, "file" if path.is_file() else "missing"))
        for relative in trees:
            base = root / relative
            if linked(base):
                return None
            if not base.exists():
                entries.append((relative, "missing")); continue
            if not base.is_dir():
                return None
            pending = [(str(base), relative)]
            while pending:
                folder, prefix = pending.pop()
                info = os.stat(folder, follow_symlinks=False)
                if (not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode)
                        or getattr(info, "st_file_attributes", 0) & 0x400):
                    return None
                entries.append((prefix, "directory"))
                with os.scandir(folder) as children:
                    for entry in children:
                        info = entry.stat(follow_symlinks=False)
                        # Windows find-data already carries lstat/reparse flags.
                        # Reject every reparse/special object, including unknown
                        # kinds, rather than following a redirected subtree.
                        if (stat.S_ISLNK(info.st_mode)
                                or getattr(info, "st_file_attributes", 0) & 0x400):
                            return None
                        name = prefix + "/" + entry.name
                        if stat.S_ISDIR(info.st_mode):
                            pending.append((entry.path, name))
                        elif stat.S_ISREG(info.st_mode):
                            entries.append((name, "file"))
                        else:
                            return None
        return sorted(entries)

    # The handoff is private to two adjacent scans in one memo-hit attempt. It
    # carries only an already checked directory inventory, never file hashes.
    # Both rounds still read every byte, and the second round ends with a full
    # independent directory/link inventory. No handoff survives this request.
    binding = (str(root), target, symbols, calendar)
    saved = _handoff.pop("inventory", None) if _handoff is not None else None
    if saved is not None and saved[0] == binding:
        before = saved[1]
        if _metrics is not None:
            _metrics["adjacent_inventory_reuses"] += 1
    else:
        before = inventory()
    if before is None:
        return None, False
    digest = hashlib.sha256()
    digest.update(json.dumps([target, symbols, calendar], separators=(",", ":")).encode())
    unlocked = True
    def file_sha(relative):
        if not any(relative.startswith(tree + "/") for tree in trees):
            path = root / relative
            return _sha256(path), path.stat().st_size
        # Canonical root + complete before/after link inventories; every byte
        # remains mandatory. Fixed paths keep the original resolving helper.
        content = hashlib.sha256()
        byte_count = 0
        with (root / relative).open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                content.update(chunk)
                byte_count += len(chunk)
        return content.hexdigest(), byte_count
    file_names = iter(relative for relative, kind in before if kind == "file")
    pending = deque()
    # At most four readers and eight outstanding tasks, independent of tree
    # size. Consume strictly in the old sorted inventory order, never completion
    # order. Executor exit joins every owned reader, including on exceptions.
    hash_started = time.monotonic()
    with ThreadPoolExecutor(max_workers=4) as readers:
        for _ in range(8):
            name = next(file_names, None)
            if name is not None:
                pending.append((name, readers.submit(file_sha, name)))
        for relative, kind in before:
            digest.update((relative + "\0" + kind + "\0").encode())
            if kind == "file":
                name, future = pending.popleft()
                if name != relative:
                    raise RuntimeError("Return-basis file hashing order changed")
                file_digest, byte_count = future.result()
                digest.update(file_digest.encode())
                if _metrics is not None:
                    _metrics["hashed_files"] += 1
                    _metrics["hashed_bytes"] += byte_count
                if relative.startswith(".microcap_index_cache/return_basis/locks/"):
                    unlocked = False
                name = next(file_names, None)
                if name is not None:
                    pending.append((name, readers.submit(file_sha, name)))
    if _metrics is not None:
        _metrics["content_seconds"] += time.monotonic() - hash_started
    modules = (pipeline, stock_return_basis, stock_return_basis_store, tradeability_evidence, exchange_calendar)
    if has_equivalence_reference:
        modules += (verified_d5_basis_cache,)
    if forward_reader is not None:
        from scripts import scoped_cap_boundary
        modules += (forward_reader,scoped_cap_boundary)
    for module in modules:
        digest.update(module.__name__.encode() + _sha256(Path(module.__file__)).encode())
        # Also invalidate test/runtime replacements of the functions actually used.
        for name, value in sorted(vars(module).items()):
            if hasattr(value, "__code__"):
                digest.update((name + ":" + str(id(value))).encode())
            elif module is verified_d5_basis_cache and isinstance(value,type):
                for member,method in sorted(vars(value).items()):
                    if hasattr(method,'__code__'):
                        digest.update((name+'.'+member+':'+str(id(method))).encode())
    after = inventory()
    if after != before:
        raise RuntimeError("Return-basis inputs changed during fingerprint scan")
    if _handoff is not None:
        _handoff["inventory"] = (binding, after)
    return digest.hexdigest(), unlocked


_NATIVE_RETURN_BASIS_FINGERPRINT = _return_basis_input_fingerprint


def _verify_return_basis_transport_memoized(root: Path, anchor, symbols):
    from scripts.stock_return_pipeline import verify_return_basis_transport
    from scripts import stock_return_pipeline as pipeline
    target = pipeline.pd.Timestamp(anchor).strftime("%Y-%m-%d")
    requested = tuple(str(symbol).zfill(6) for symbol in symbols)
    key = str(Path(root).resolve())
    started = time.monotonic()
    metrics = {"schema": 1, "target": target, "memo_outcome": "failed",
               "fingerprint_passes": [], "full_verifier_seconds": 0.0}
    handoff = {}

    def scan(label, *, adjacent=False):
        record = {"phase": label, "inventory_scans": 0, "inventory_seconds": 0.0,
                  "content_seconds": 0.0, "hashed_files": 0, "hashed_bytes": 0,
                  "adjacent_inventory_reuses": 0, "status": "failed"}
        metrics["fingerprint_passes"].append(record)
        tick = time.monotonic()
        if not adjacent:
            handoff.clear()
        try:
            # Test/runtime replacements retain the old three-argument API and
            # never gain reuse of an inventory collected by another function.
            function = _return_basis_input_fingerprint
            if function is _NATIVE_RETURN_BASIS_FINGERPRINT:
                result = function(root, target, requested, _handoff=handoff, _metrics=record)
            else:
                handoff.clear()
                result = function(root, target, requested)
            record["status"] = "passed"
            return result
        finally:
            record["elapsed_seconds"] = time.monotonic() - tick

    try:
        before, unlocked = scan("initial")
        now = datetime.now(timezone.utc)
        cached = _RETURN_BASIS_SUCCESS_MEMO.get(key)
        metrics["memo_outcome"] = "miss_empty" if cached is None else "miss_changed_or_locked"
        if before is not None and unlocked and cached is not None and cached[0] == before and now >= cached[1]:
            _RETURN_BASIS_SUCCESS_MEMO.pop(key, None)
            after, still_unlocked = scan("memo_confirmation", adjacent=True)
            if after == before and still_unlocked:
                _RETURN_BASIS_SUCCESS_MEMO[key] = cached
                metrics["memo_outcome"] = "hit_verified_bytes"
                return copy.deepcopy(cached[2])
            # A concurrent content change invalidates reuse; verify it fully.
            before, unlocked = after, still_unlocked
            metrics["memo_outcome"] = "miss_changed_between_scans"
        _RETURN_BASIS_SUCCESS_MEMO.pop(key, None)
        tick = time.monotonic()
        try:
            result = verify_return_basis_transport(root, anchor, requested)
        finally:
            metrics["full_verifier_seconds"] = time.monotonic() - tick
        if before is not None and unlocked:
            # The full verifier intervened; no adjacent directory reuse here.
            after, still_unlocked = scan("post_full_verifier")
            if after != before or not still_unlocked:
                raise RuntimeError("Return-basis inputs changed during full verification")
            if result.get("read_only") is True and result.get("verified_count") == len(requested):
                if len(_RETURN_BASIS_SUCCESS_MEMO) >= 8:
                    _RETURN_BASIS_SUCCESS_MEMO.pop(next(iter(_RETURN_BASIS_SUCCESS_MEMO)))
                _RETURN_BASIS_SUCCESS_MEMO[key] = (before, datetime.now(timezone.utc), copy.deepcopy(result))
        return result
    except Exception:
        _RETURN_BASIS_SUCCESS_MEMO.pop(key, None)
        metrics["memo_outcome"] = "failed"
        raise
    finally:
        handoff.clear()
        metrics["elapsed_seconds"] = time.monotonic() - started
        if key not in _RETURN_BASIS_SCAN_METRICS and len(_RETURN_BASIS_SCAN_METRICS) >= 8:
            _RETURN_BASIS_SCAN_METRICS.pop(next(iter(_RETURN_BASIS_SCAN_METRICS)))
        _RETURN_BASIS_SCAN_METRICS[key] = metrics


def _close_confirmed_proof_day(proof: dict, session: date, today: date) -> str:
    """Reuse dated close evidence only while its exchange session remains latest."""
    from scripts.exchange_calendar import latest_completed_session
    if latest_completed_session() != session:
        raise ValueError("Close-confirmed proof misses latest completed exchange session")
    verified = _parse_date(proof.get("verified_on"))
    stamp = datetime.fromisoformat(str(proof.get("verified_at_utc", "")))
    if (proof.get("target_end_date") != session.isoformat() or verified is None
            or not session <= verified <= today or stamp.tzinfo is None
            or stamp > datetime.now(timezone.utc)
            or (stamp.astimezone(timezone.utc) + timedelta(hours=8)).date() != verified
            or (verified == session and
                (stamp.astimezone(timezone.utc) + timedelta(hours=8)).hour < 15)):
        raise ValueError("Invalid dated close-confirmed refresh proof")
    return verified.isoformat()


def validate_state(
    root: Path,
    max_anchor_age_days: int | None = None,
    today: date | None = None,
    *,
    require_current_refresh_proof: bool = True,
    close_confirmed_session: date | None = None,
) -> dict[str, object]:
    root = root.resolve()
    errors: list[str] = []
    warnings: list[str] = []
    files: list[dict[str, object]] = []
    try:
        metadata_files = validate_security_metadata(root)
        files.extend(metadata_files)
    except (OSError, ValueError, KeyError) as exc:
        errors.append(f"security metadata lineage: {exc}")

    for rel in REQUIRED_FILES:
        path = root / rel
        if not path.exists():
            errors.append(f"missing required file: {rel}")
            continue
        if not path.is_file():
            errors.append(f"required path is not a file: {rel}")
            continue
        if path.stat().st_size <= 0:
            errors.append(f"required file is empty: {rel}")
            continue
        files.append({"path": rel, "bytes": path.stat().st_size, "sha256": _sha256(path)})

    for rel in REQUIRED_FILES:
        path = root / rel
        if not path.is_file() or path.stat().st_size <= 0:
            continue
        if rel.endswith(".json"):
            try:
                json.loads(path.read_text(encoding="utf-8"))
            except Exception as exc:
                errors.append(f"invalid json in {rel}: {exc}")
        elif rel.endswith(".csv"):
            try:
                header, rows, _last = _read_csv_header_and_rows(path)
            except Exception as exc:
                errors.append(f"invalid csv in {rel}: {exc}")
                continue
            if not header:
                errors.append(f"csv has no header: {rel}")
            if rows <= 0:
                errors.append(f"csv has no data rows: {rel}")

    anchor_dates = {
        "proxy_index": _csv_last_date(
            root / "outputs/wind_microcap_top_100_biweekly_thursday_16y_cached.csv",
            ("date",),
        ),
        "costed_nav": _csv_last_date(
            root / "outputs/microcap_top100_mom16_hedge_zz1000_0p8x_biweekly_thursday_16y_v2_0_base_costed_nav.csv",
            ("date",),
        ),
        "panel_shadow": _csv_last_date(
            root / "outputs/microcap_top100_mom16_biweekly_live_v2_0_base_panel_refreshed.csv",
            ("date",),
        ),
        "proxy_turnover": _csv_last_date(
            root / "outputs/microcap_top100_mom16_biweekly_live_v2_0_base_proxy_turnover.csv",
            ("rebalance_date", "date"),
        ),
    }
    for name, value in anchor_dates.items():
        if value is None:
            errors.append(f"cannot read last date for {name}")

    today_value = today or _cn_today()
    refresh_proof = _load_refresh_proof(root)
    evidence = (refresh_proof or {}).get("preflight_evidence", {})
    target_text = (refresh_proof or {}).get("target_end_date")
    independently_current = (
        require_current_refresh_proof and isinstance(evidence, dict) and
        (refresh_proof or {}).get("version") == REFRESH_PROOF_VERSION and
        (refresh_proof or {}).get("source") == REFRESH_PROOF_SOURCE and
        (refresh_proof or {}).get("verified_on") == today_value.isoformat() and
        evidence.get("expected_calendar_day") == target_text and
        evidence.get("independent_completed_day") == target_text and
        evidence.get("member_name_quote_day") == today_value.isoformat() and
        evidence.get("member_name_count") == TOP_N and
        evidence.get("current_st_name_intersection") == 0 and
        all(value == _parse_date(str(target_text or "")) for name, value in anchor_dates.items()
            if name != "proxy_turnover")
    )
    stale_age_errors: list[str] = []
    if not errors:
        for name in ("proxy_index", "costed_nav", "panel_shadow"):
            value = anchor_dates.get(name)
            if value is None:
                continue
            age_days = (today_value - value).days
            if max_anchor_age_days is not None and age_days > max_anchor_age_days and not independently_current:
                message = (f"{name} is stale: last_date={value.isoformat()} age_days={age_days} "
                           f"max_anchor_age_days={max_anchor_age_days}")
                stale_age_errors.append(message)
                errors.append(message)
            elif age_days < 0:
                errors.append(f"{name} has a future date: last_date={value.isoformat()}")

    if require_current_refresh_proof and refresh_proof is None:
        errors.append(f"missing or invalid independent realtime refresh proof: {REFRESH_PROOF_REL}")
    elif require_current_refresh_proof and refresh_proof is not None:
        proof_day = today_value.isoformat()
        if close_confirmed_session is not None:
            try:
                proof_day = _close_confirmed_proof_day(refresh_proof, close_confirmed_session, today_value)
            except (ValueError, TypeError) as exc:
                errors.append(str(exc))
        expected_fields = {
            "version": REFRESH_PROOF_VERSION,
            "source": REFRESH_PROOF_SOURCE,
            "verified_on": proof_day,
        }
        for field, expected in expected_fields.items():
            if refresh_proof.get(field) != expected:
                errors.append(
                    "independent realtime refresh proof is stale or inconsistent: "
                    f"field={field} actual={refresh_proof.get(field)!r} expected={expected!r}"
                )
        proof_target = _parse_date(str(refresh_proof.get("target_end_date") or ""))
        if proof_target is None:
            errors.append("independent realtime refresh proof has no valid target_end_date")
        else:
            for name in ("proxy_index", "costed_nav", "panel_shadow"):
                if anchor_dates.get(name) != proof_target:
                    errors.append(
                        "state anchor does not match independent realtime refresh proof: "
                        f"name={name} last_date={anchor_dates.get(name)} "
                        f"target_end_date={proof_target.isoformat()}"
                    )

    current_symbols = _current_member_symbols(root)
    price_cache_files: list[dict[str, object]] = []
    price_anchor = anchor_dates.get("proxy_index")
    try:
        proxy_meta_path = root / "outputs/microcap_top100_mom16_biweekly_live_v2_0_base_proxy_meta.json"
        proxy_meta = json.loads(proxy_meta_path.read_text(encoding="utf-8"))
        if proxy_meta.get("core_params", {}).get("stock_return_basis_revision") is not None:
            from scripts.stock_return_basis import RETURN_BASIS_REVISION
            if proxy_meta["core_params"]["stock_return_basis_revision"] != RETURN_BASIS_REVISION:
                raise ValueError("Unsupported proxy return-basis revision")
            if price_anchor is None:
                raise ValueError("Ratio basis has no proxy anchor")
            _verify_return_basis_transport_memoized(root, price_anchor, _transport_universe_symbols(root))
            from scripts.share_change_source import verify_share_cache
            for symbol in _transport_member_symbols(root, require_effective=True):
                proof = verify_share_cache(root=root, symbol=symbol, as_of=price_anchor)
                _verify_share_source_json_protocol(root, symbol, proof)
    except (OSError, ValueError, KeyError, RuntimeError) as exc:
        errors.append(f"stock return basis transport: {exc}")
    if not current_symbols:
        errors.append("cannot identify current effective member symbols for realtime price-cache validation")
    elif len(current_symbols) != TOP_N:
        errors.append(
            "current effective member symbols are not exactly the required unique count: "
            f"actual={len(current_symbols)} required={TOP_N}"
        )
    current_st_overlap = sorted(set(current_symbols) & _current_st_symbols(root))
    if current_st_overlap:
        errors.append(
            "current v2.0 effective members intersect current ST universe: "
            + ",".join(current_st_overlap)
        )
    current_st_names = _current_v2_effective_member_st_names(root)
    if current_st_names:
        errors.append(
            "current v2.0 effective members contain ST/PT names: "
            + ",".join(current_st_names)
        )
    for symbol in current_symbols:
        rel = f"{PRICE_CACHE_DIR}/{symbol}.csv"
        path = root / rel
        if not path.is_file():
            warnings.append(f"missing current member price cache: {rel}")
            continue
        if path.stat().st_size <= 0:
            warnings.append(f"current member price cache is empty: {rel}")
            continue
        last_date = _csv_last_date(path, ("date",))
        if last_date is None:
            warnings.append(f"cannot read last date for current member price cache: {rel}")
            continue
        if price_anchor is not None and last_date < price_anchor:
            warnings.append(
                f"current member price cache is stale: {rel} last_date={last_date.isoformat()} "
                f"anchor_date={price_anchor.isoformat()}"
            )
        price_cache_files.append(
            {
                "path": rel,
                "bytes": path.stat().st_size,
                "sha256": _sha256(path),
                "last_date": last_date.isoformat(),
            }
        )
    if not _has_current_v2_static_member_context(root):
        errors.append(
            "current v2.0 static member context is missing, incomplete, or older than "
            "the latest proxy-members rebalance"
        )

    close_evidence = isinstance(evidence, dict) and (
        evidence.get("member_name_audit_mode") == "close_state_latest_completed_session"
        or evidence.get("preflight_publication_mode") == "close-confirmed-check"
        or "member_name_close_quotes" in evidence or "close_state_input_identity" in evidence)
    if require_current_refresh_proof and close_evidence:
        try:
            _validate_close_refresh_proof(refresh_proof, anchor_dates, current_symbols, files, price_cache_files, today_value,
                                          allow_dated_archive=close_confirmed_session is not None)
            if refresh_proof.get("verified_on") == today_value.isoformat():
                errors = [message for message in errors if message not in stale_age_errors]
        except (ValueError, TypeError, KeyError, RuntimeError) as exc:
            errors.append(f"invalid explicit close-state refresh proof: {exc}")

    return {
        "ok": not errors,
        "scope": "base_state_only",
        "final_outputs_validated": False,
        "errors": errors,
        "warnings": warnings,
        "files": files,
        "anchor_dates": {key: value.isoformat() if value else None for key, value in anchor_dates.items()},
        "current_member_symbols": current_symbols,
        "price_cache_files": price_cache_files,
        "refresh_proof": refresh_proof,
    }


def enforce_anchor_target(report: dict[str, object], target_end_date: date) -> dict[str, object]:
    anchor_dates = report.get("anchor_dates", {})
    if isinstance(anchor_dates, dict):
        for name in ("proxy_index", "costed_nav", "panel_shadow"):
            anchor_date = _parse_date(str(anchor_dates.get(name) or ""))
            if anchor_date is None or anchor_date < target_end_date:
                report.setdefault("errors", []).append(
                    f"{name} is older than refresh target: "
                    f"last_date={anchor_dates.get(name)} target_end_date={target_end_date.isoformat()}"
                )
    report["ok"] = not report.get("errors")
    return report


def _preflight_now():
    from zoneinfo import ZoneInfo
    return datetime.now(ZoneInfo("Asia/Shanghai"))


def _preflight_request_guard(publication_mode, expected_date=None):
    if publication_mode not in {"intraday", "close-confirmed-check"}:
        raise ValueError("Unknown preflight publication mode")
    if publication_mode == "close-confirmed-check" and type(expected_date) is not date:
        raise ValueError("close-confirmed-check requires an explicit expected_date")
    started = _preflight_now()
    deadline = started.replace(hour=15, minute=0, second=0, microsecond=0)
    def before_request():
        current = _preflight_now()
        if publication_mode == "intraday" and current >= deadline:
            raise RuntimeError("Preflight intraday request cutoff: no new network request at/after 15:00 Beijing")
        if publication_mode == "close-confirmed-check":
            from scripts.exchange_calendar import latest_completed_session
            for _ in range(2):
                if current.tzinfo is None:
                    raise RuntimeError("close-confirmed-check clock lacks timezone")
                completed = latest_completed_session(now=current)
                checked = _preflight_now()
                if checked.tzinfo is None:
                    raise RuntimeError("close-confirmed-check clock lacks timezone")
                local_before = current.astimezone(timezone(timedelta(hours=8)))
                local_after = checked.astimezone(timezone(timedelta(hours=8)))
                if (local_before.date(), local_before.hour < 15) == (local_after.date(), local_after.hour < 15):
                    if expected_date != completed:
                        raise RuntimeError(f"close-confirmed-check expected {expected_date} differs from latest completed session {completed}")
                    return
                current = checked
            raise RuntimeError("close-confirmed-check clock crossed a session boundary during calendar validation")
    # The existing calendar runs in a child. Carry the same absolute deadline
    # so dependency imports cannot move its actual HTTP call past the cutoff.
    before_request.intraday_deadline = deadline if publication_mode == "intraday" else None
    before_request.close_confirmed_session = expected_date if publication_mode == "close-confirmed-check" else None
    return before_request


def preflight_state(root: Path, max_anchor_age_days: int | None = None,
                    expected_date: date | None = None, *,
                    publication_mode: str = "intraday") -> dict[str, object]:
    """Independently recheck existing state without refreshing/rebuilding its NAV."""
    before_request = _preflight_request_guard(publication_mode, expected_date=expected_date)
    before_request()
    from scripts.exchange_calendar import preflight_request_window
    with preflight_request_window(before_request):
        return _preflight_state_with_request_guard(
            root, max_anchor_age_days, expected_date, publication_mode, before_request)


def _preflight_state_with_request_guard(root, max_anchor_age_days, expected_date,
                                       publication_mode, before_request):
    root = root.resolve()
    before = validate_state(root, max_anchor_age_days=None if expected_date else max_anchor_age_days,
                            require_current_refresh_proof=False)
    before_request()
    anchor = _parse_date(str(before.get("anchor_dates", {}).get("proxy_index", "")))
    if anchor is not None:
        before.setdefault("errors", []).extend(validate_reference_summary(root, anchor))
        before["ok"] = not before["errors"]
    if not before["ok"]:
        return before
    sys.path.insert(0, str(root))
    import microcap_top100_mom16_biweekly_live_v2_0 as v2_0
    v2_0._sync_embedded_base_config()
    base = v2_0.base_mod
    anchor = _parse_date(str(before["anchor_dates"]["proxy_index"]))
    from scripts.index_history_preflight import fetch_preflight_history
    before_request()
    history = fetch_preflight_history(anchor - timedelta(days=20), expected_date, before_request=before_request)
    target = base.latest_closed_history_date(history).date()
    if expected_date is not None and target != expected_date:
        raise RuntimeError(f"Independent history {target} differs from expected calendar day {expected_date}")
    before_request()
    if publication_mode == "close-confirmed-check":
        evidence = verify_close_member_names(base, before["current_member_symbols"], target, before_request=before_request)
    else:
        evidence = verify_live_member_names(base, before["current_member_symbols"], before_request=before_request)
    evidence["independent_completed_day"] = target.isoformat()
    evidence["independent_history_rows"] = len(history)
    evidence.update(history.attrs)
    if expected_date is not None:
        evidence["expected_calendar_day"] = expected_date.isoformat()
    if publication_mode == "close-confirmed-check":
        evidence["preflight_publication_mode"] = publication_mode
        evidence["close_state_input_identity"] = _close_state_input_identity(before["files"], before["price_cache_files"])
    if publication_mode == "intraday":
        from scripts.realtime_member_notice_audit import audit_current_member_notices
        before_request()
        evidence["current_member_notice_audit"] = audit_current_member_notices(
            root, current_notice_member_symbols(root), _preflight_now().date(), target,
            before_request)
        before_request()
    def before_proof_commit():
        before_request()
        if publication_mode == "intraday":
            verify_intraday_notice_refresh_proof(
                root, {"target_end_date": target.isoformat(), "preflight_evidence": evidence},
                signal_day=_preflight_now().date(), previous_session=target,
                before_request=before_request)
    before_proof_commit()
    return certify_existing_state(root, before, target, max_anchor_age_days, evidence,
                                  before_commit=before_proof_commit)


def verify_live_member_names(base, symbols: list[str], *, before_request=None) -> dict[str, object]:
    options = {"before_request": before_request} if before_request is not None else {}
    quotes = base.fetch_member_realtime_quotes(symbols, **options)
    if before_request is not None:
        before_request()
    today = _cn_today().isoformat()
    valid = quotes.loc[quotes["trade_date"].astype(str).eq(today)].copy()
    if len(valid) != TOP_N or set(valid["code"]) != set(symbols):
        raise RuntimeError(f"current member-name audit requires {TOP_N}/{TOP_N} same-day quotes")
    base.assert_no_st_members(valid, "independent preflight current member names")
    return {"member_name_quote_day": today, "member_name_count": len(valid),
            "member_name_source": quotes.attrs.get("quote_source", "unknown"),
            "current_st_name_intersection": 0}


def verify_close_member_names(base, symbols: list[str], target: date, *, before_request) -> dict[str, object]:
    """Audit real completed-session quotes without intraday-age substitution."""
    import pandas as pd
    from concurrent.futures import ThreadPoolExecutor
    expected = set(symbols)
    if len(symbols) != TOP_N or len(expected) != TOP_N:
        raise RuntimeError("close member audit requires 100 unique original members")
    accepted = {}
    def consume(frame):
        before_request()
        if frame is None or frame.empty:
            return
        if frame["code"].astype(str).duplicated().any():
            raise RuntimeError("duplicate close member quote codes")
        now = _preflight_now()
        close = datetime.fromisoformat(target.isoformat() + "T15:00:00+08:00")
        for row in frame.to_dict("records"):
            code = str(row.get("code", ""))
            if code not in expected or code in accepted:
                continue
            quoted = base.parse_realtime_source_timestamp(row.get("quoted_at"))
            fetched = base.parse_realtime_source_timestamp(row.get("fetched_at"))
            try:
                if type(row.get("rt_price")) not in (int, float):
                    continue
                price = float(row.get("rt_price"))
            except (ValueError, TypeError):
                continue
            if (not math.isfinite(price) or price <= 0 or row.get("price_origin") != "provider_latest"
                    or not str(row.get("name", "")).strip() or not str(row.get("quote_source", "")).strip()
                    or str(row.get("trade_date", "")) != target.isoformat()
                    or quoted is None or fetched is None or quoted.date() != target
                    or not close <= quoted <= fetched <= now):
                continue
            accepted[code] = {"code": code, "name": str(row["name"]), "rt_price": price,
                              "trade_date": target.isoformat(), "price_origin": "provider_latest",
                              "quote_source": str(row["quote_source"]),
                              "quoted_at": quoted.isoformat(), "fetched_at": fetched.isoformat()}
    before_request()
    consume(base.fetch_eastmoney_batch_realtime_quotes(symbols, before_request=before_request))
    missing = sorted(expected - set(accepted))
    if missing:
        before_request()
        consume(base.fetch_tencent_realtime_quotes(missing, before_request=before_request))
    missing = sorted(expected - set(accepted))
    if missing:
        def fetch_one(code):
            before_request()
            row = base.fetch_eastmoney_stock_spot(code, before_request=before_request)
            before_request()
            return row
        with ThreadPoolExecutor(max_workers=min(8, len(missing))) as pool:
            for row in pool.map(fetch_one, missing):
                if row is not None:
                    consume(pd.DataFrame([row]))
    before_request()
    if set(accepted) != expected:
        raise RuntimeError(f"close member-name audit requires {TOP_N}/{TOP_N} genuine {target} closing quotes; got {len(accepted)}")
    valid = pd.DataFrame([accepted[code] for code in symbols])
    base.assert_no_st_members(valid, "independent completed-session member names")
    return {"member_name_quote_day": target.isoformat(), "member_name_count": len(valid),
            "member_name_source": "+".join(sorted(set(valid["quote_source"].astype(str)))),
            "current_st_name_intersection": 0, "member_name_audit_mode": "close_state_latest_completed_session",
            "member_name_quoted_at_min": min(valid["quoted_at"]), "member_name_quoted_at_max": max(valid["quoted_at"]),
            "member_name_fetched_at_min": min(valid["fetched_at"]), "member_name_fetched_at_max": max(valid["fetched_at"]),
            "member_name_close_quotes": valid.to_dict("records")}


def _close_state_input_identity(files, price_cache_files):
    """Bind the original native state/hash inventory without another format."""
    import re
    identity = {}
    for item in [*files, *price_cache_files]:
        path, digest = item.get("path"), item.get("sha256")
        if not isinstance(path, str) or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError("close-state proof lacks complete native file/hash fields")
        _repo_path(path)
        if path in identity and identity[path] != digest:
            raise ValueError("conflicting close-state native file hashes")
        identity[path] = digest
    if not identity:
        raise ValueError("close-state native input identity is empty")
    payload = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return {"file_count": len(identity), "sha256": hashlib.sha256(payload).hexdigest()}


def _validate_close_refresh_proof(proof, anchors, symbols, files, price_cache_files, today, *, allow_dated_archive=False):
    """Allow natural holiday age only for today's fully rechecked close proof."""
    import pandas as pd
    import microcap_top100_mom16_biweekly_live_v2_0 as v2_0
    from scripts.exchange_calendar import latest_completed_session
    evidence = proof["preflight_evidence"]
    target = date.fromisoformat(proof["target_end_date"])
    now = _preflight_now()
    generated = datetime.fromisoformat(proof["verified_at_utc"])
    verified_day = date.fromisoformat(proof["verified_on"])
    if (generated.tzinfo is None or now.tzinfo is None or generated > now
            or generated.astimezone(timezone(timedelta(hours=8))).date() != verified_day
            or not target <= verified_day <= today or (not allow_dated_archive and verified_day != today)
            or now.astimezone(timezone(timedelta(hours=8))).date() != today
            or proof.get("version") != REFRESH_PROOF_VERSION or proof.get("source") != REFRESH_PROOF_SOURCE
            or evidence.get("preflight_publication_mode") != "close-confirmed-check"
            or evidence.get("member_name_audit_mode") != "close_state_latest_completed_session"
            or evidence.get("expected_calendar_day") != target.isoformat()
            or evidence.get("independent_completed_day") != target.isoformat()
            or evidence.get("member_name_quote_day") != target.isoformat()
            or type(evidence.get("member_name_count")) is not int or evidence.get("member_name_count") != TOP_N
            or type(evidence.get("current_st_name_intersection")) is not int or evidence.get("current_st_name_intersection") != 0
            or latest_completed_session(now=now) != target
            or any(anchors.get(name) != target for name in ("proxy_index", "costed_nav", "panel_shadow"))
            or evidence.get("close_state_input_identity") != _close_state_input_identity(files, price_cache_files)):
        raise ValueError("close-state proof identity/session/generation clock differs")
    rows = evidence.get("member_name_close_quotes")
    keys = {"code", "name", "rt_price", "trade_date", "price_origin", "quote_source", "quoted_at", "fetched_at"}
    if (not isinstance(rows, list) or len(rows) != TOP_N or len(symbols) != TOP_N
            or len(set(symbols)) != TOP_N or any(not isinstance(row, dict) or set(row) != keys for row in rows)
            or len({row["code"] for row in rows}) != TOP_N or {row["code"] for row in rows} != set(symbols)):
        raise ValueError("close-state proof needs 100 unique exact member quote rows")
    close = datetime.fromisoformat(target.isoformat() + "T15:00:00+08:00")
    quoted_values, fetched_values = [], []
    for row in rows:
        quoted = v2_0.base_mod.parse_realtime_source_timestamp(row["quoted_at"])
        fetched = v2_0.base_mod.parse_realtime_source_timestamp(row["fetched_at"])
        price = float(row["rt_price"])
        if (type(row["rt_price"]) not in (int, float) or not math.isfinite(price) or price <= 0
                or row["price_origin"] != "provider_latest" or not isinstance(row["name"], str) or not row["name"].strip()
                or not isinstance(row["quote_source"], str) or not row["quote_source"].strip()
                or row["trade_date"] != target.isoformat() or quoted is None or fetched is None or quoted.date() != target
                or not close <= quoted <= fetched <= generated <= now):
            raise ValueError("invalid close-state member quote price/origin/date/clock")
        quoted_values.append(quoted.isoformat()); fetched_values.append(fetched.isoformat())
    v2_0.base_mod.assert_no_st_members(pd.DataFrame(rows), "persisted completed-session member names")
    expected = {"member_name_quoted_at_min": min(quoted_values), "member_name_quoted_at_max": max(quoted_values),
                "member_name_fetched_at_min": min(fetched_values), "member_name_fetched_at_max": max(fetched_values),
                "member_name_source": "+".join(sorted({row["quote_source"] for row in rows}))}
    if any(evidence.get(key) != value for key, value in expected.items()):
        raise ValueError("close-state member quote aggregate conflicts with original rows")
    _preflight_request_guard("close-confirmed-check", expected_date=target)()
    final_now = _preflight_now()
    if final_now.tzinfo is None or generated > final_now:
        raise ValueError("close-state proof generation exceeds final real validation clock")


def certify_existing_state(root: Path, before: dict[str, object], target: date,
                           max_anchor_age_days: int | None = None,
                           evidence: dict[str, object] | None = None, *,
                           before_commit=None) -> dict[str, object]:
    """Commit proof only after independent history and unchanged state agree."""
    calendar_match = evidence is not None and evidence.get("expected_calendar_day") == target.isoformat()
    after = validate_state(root, max_anchor_age_days=None if calendar_match else max_anchor_age_days,
                           require_current_refresh_proof=False)
    for name in ("proxy_index", "costed_nav", "panel_shadow"):
        if after.get("anchor_dates", {}).get(name) != target.isoformat():
            after.setdefault("errors", []).append(
                f"preflight anchor mismatch: {name}={after.get('anchor_dates', {}).get(name)} "
                f"independent_completed_day={target.isoformat()}; explicit state repair required"
            )
    if before.get("files") != after.get("files") or before.get("price_cache_files") != after.get("price_cache_files"):
        after.setdefault("errors", []).append("state changed during independent preflight")
    if after.get("errors"):
        after["ok"] = False
        return after
    if before_commit is not None:
        before_commit()
        _write_refresh_proof(root, target, evidence, before_commit=before_commit)
    elif evidence is None:
        _write_refresh_proof(root, target)
    else:
        _write_refresh_proof(root, target, evidence)
    report = validate_state(root, max_anchor_age_days=max_anchor_age_days)
    report["preflight_source"] = "validated_independent_index_history; no panel/NAV rebuild"
    return report


def validate_security_metadata(root: Path) -> list[dict[str, object]]:
    """Check the exact metadata bytes consumed by the persisted proxy.

    Include them in transport so a valid cloud proxy cannot silently inherit
    different local ST intervals. Legacy fixtures without core params retain
    their existing structural validation; formal proxy metadata has this field.
    """
    meta_path = root / "outputs/microcap_top100_mom16_biweekly_live_v2_0_base_proxy_meta.json"
    if not meta_path.is_file():
        return []  # Required-files validation reports this separately.
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    expected = meta.get("core_params", {}).get("security_meta_cache_fingerprint")
    if expected is None:
        if "core_params" in meta:
            raise ValueError("proxy lacks security_meta_cache_fingerprint")
        return []
    digest = hashlib.sha256()
    records = []
    paths = sorted((root / ".microcap_index_cache/security_meta").glob("*.json"))
    for path in paths:
        if len(path.stem) != 6 or not path.stem.isascii() or not path.stem.isdigit():
            raise ValueError(f"invalid security metadata symbol: {path.name}")
        payload = path.read_bytes()
        digest.update(path.stem.encode("ascii") + b"\0" + payload + b"\0")
        records.append({"path": path.relative_to(root).as_posix(), "bytes": len(payload),
                        "sha256": hashlib.sha256(payload).hexdigest()})
    actual = {"present_count": len(paths), "missing_count": 0, "sha256": digest.hexdigest()}
    if actual != expected:
        raise ValueError(f"proxy metadata fingerprint mismatch: expected={expected}, actual={actual}")
    _st_source_transport_files(root)
    if meta.get("core_params", {}).get("stock_return_basis_revision") is not None:
        stock_paths = [root / ".microcap_index_cache/security_master.csv"]
        for folder in ("return_basis/manifests", "trade_status", "share_sources"):
            stock_paths.extend(sorted((root / ".microcap_index_cache" / folder).glob("*.json")))
        stock_paths = [path for path in stock_paths if path != root / ".microcap_index_cache/share_sources/RATE_LIMIT_STOP.json"]
        stock_digest = hashlib.sha256()
        for path in sorted(stock_paths):
            stock_digest.update(path.relative_to(root).as_posix().encode() + b"\0" + path.read_bytes() + b"\0")
        from scripts.stock_input_contract import source_fingerprint
        stock_actual = {"file_count": len(stock_paths), "sha256": stock_digest.hexdigest(), "code": source_fingerprint(root)}
        if not stock_input_evidence_matches_validated_source(
                meta["core_params"].get("stock_input_evidence_fingerprint"), stock_actual, root=root):
            raise ValueError("Proxy stock return/trading-state evidence fingerprint mismatch")
    return records


def validate_archive_session(archive_session: date) -> None:
    """Reject invalid archival targets before expensive state validation."""
    from scripts.exchange_calendar import latest_completed_session, sessions_for_day
    if type(archive_session) is not date:
        raise ValueError("Archive packing requires an explicit exchange session")
    latest = latest_completed_session()
    if archive_session > latest or archive_session not in set(sessions_for_day(archive_session)):
        raise ValueError("Archive session is future, uncompleted or not an exchange session")


def validate_archive_state(root: Path, archive_session: date) -> dict:
    """Restore-grade integrity for a dated archive, never current signal readiness."""
    validate_archive_session(archive_session)
    report = validate_state(root, max_anchor_age_days=None, require_current_refresh_proof=False)
    errors = list(report.get("errors") or [])
    anchors = report.get("anchor_dates")
    if not isinstance(anchors, dict):
        errors.append("Archive base state has no anchor dates")
    else:
        for name in ("proxy_index", "costed_nav", "panel_shadow"):
            if anchors.get(name) != archive_session.isoformat():
                errors.append("Archive daily anchor differs from explicit session: " + name)
    # Turnover remains an event stream; its original validation is retained.
    report.update(errors=errors, ok=report.get("ok") is True and not errors,
                  archive_session=archive_session.isoformat(), current_signal_ready=False, signal_ready=False,
                  freshness="verified_archive_only_requires_current_refresh")
    return report


def pack_state(root: Path, bundle: Path, max_anchor_age_days: int | None,
               extra_files: Iterable[str] = (), *,
               close_confirmed_session: date | None = None,
               archive_session: date | None = None,
               delivery_manifest: bytes | None = None) -> dict[str, object]:
    if archive_session is not None and close_confirmed_session is not None:
        raise ValueError("Archive and close-confirmed packing are mutually exclusive")
    if archive_session is not None:
        validate_archive_session(archive_session)
    validation_root = root.resolve()
    root, bundle = _extended(root), _extended(bundle)
    virtual_name = "outputs/top100_delivery_manifest.json"

    def inventory():
        names = sorted(set(_iter_bundle_files(root)) |
                       {_repo_path(name).as_posix() for name in extra_files})
        if delivery_manifest is not None:
            names = sorted(set(names) | {virtual_name})
        entries = [
            {"path": rel,
             "bytes": len(delivery_manifest) if rel == virtual_name and delivery_manifest is not None else (root / rel).stat().st_size,
             "sha256": hashlib.sha256(delivery_manifest).hexdigest() if rel == virtual_name and delivery_manifest is not None else _sha256(root / rel)}
            for rel in names
        ]
        return names, entries

    # Shared delivery reads live files rather than an isolated staged copy.
    # Bind the archive to its pre-validation bytes, including price/factor caches
    # outside the delivery CSV input map. Reuse the existing ZIP manifest hashes;
    # do not add another historical reconstruction or payload hash pass.
    captured = inventory() if delivery_manifest is not None else None
    if delivery_manifest is not None:
        from scripts import scoped_archive_source_revalidation as archive_source
        delivery_document = json.loads(delivery_manifest)
        if archive_source.ACTIVE in delivery_document:
            archive_source.checked_document(delivery_document)
            archive_source.inventory_matches(captured[1])
    validation_options = ({"close_confirmed_session": close_confirmed_session}
                          if close_confirmed_session is not None else {})
    if archive_session is not None:
        report = validate_archive_state(validation_root, archive_session)
    elif close_confirmed_session is not None:
        from scripts.top100_delivery import validate_base_state_for_session
        report = validate_base_state_for_session(validation_root, close_confirmed_session.isoformat())
    else:
        report = validate_state(root, max_anchor_age_days=max_anchor_age_days, **validation_options)
    anchor = _parse_date(str(report.get("anchor_dates", {}).get("proxy_index", "")))
    if anchor is not None:
        report.setdefault("errors", []).extend(validate_reference_summary(root, anchor))
        report["ok"] = not report["errors"]
    report.setdefault("errors", []).extend(validate_member_cache_transport(root, anchor))
    report["errors"].extend(validate_universe_cache_transport(root))
    report["ok"] = not report["errors"]
    if not report["ok"]:
        return report
    root = root.resolve()
    bundle.parent.mkdir(parents=True, exist_ok=True)
    file_names, entries = captured if captured is not None else inventory()
    manifest = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "required_files": list(REQUIRED_FILES),
        "files": entries,
        "validation": report,
    }
    with zipfile.ZipFile(bundle, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for rel in file_names:
            if rel == virtual_name and delivery_manifest is not None:
                archive.writestr(rel, delivery_manifest)
            else:
                archive.write(root / rel, rel)
        archive.writestr(MANIFEST_NAME, json.dumps(manifest, ensure_ascii=False, indent=2))
    return {**report, "bundle": str(bundle), "bundle_files": file_names}


def _verify_bundle_manifest(archive: zipfile.ZipFile) -> dict[str, object]:
    names = archive.namelist()
    names_set = set(names)
    if MANIFEST_NAME not in names_set:
        raise ValueError(f"state bundle is missing integrity manifest: {MANIFEST_NAME}")
    if len(names) != len(set(names)):
        raise ValueError("state bundle contains duplicate archive members")
    try:
        manifest = json.loads(archive.read(MANIFEST_NAME).decode("utf-8"))
    except Exception as exc:
        raise ValueError(f"state bundle has invalid integrity manifest: {exc}") from exc
    entries = manifest.get("files")
    if not isinstance(entries, list) or not entries:
        raise ValueError("state bundle integrity manifest has no file entries")

    declared: set[str] = set()
    portable_paths: set[str] = set()
    for entry in entries:
        if not isinstance(entry, dict):
            raise ValueError("state bundle integrity manifest contains an invalid file entry")
        rel = _repo_path(str(entry.get("path") or "")).as_posix()
        if not rel or rel == "." or rel == MANIFEST_NAME:
            raise ValueError(f"state bundle integrity manifest contains an invalid path: {rel!r}")
        if rel in declared:
            raise ValueError(f"state bundle integrity manifest contains a duplicate path: {rel}")
        portable = "/".join(part.rstrip(". ").casefold() for part in PurePosixPath(rel).parts)
        if portable in portable_paths:
            raise ValueError(f"state bundle contains a Windows path alias collision: {rel}")
        if any(":" in part or part.endswith((".", " ")) for part in PurePosixPath(rel).parts):
            raise ValueError(f"state bundle contains a nonportable path alias: {rel}")
        portable_paths.add(portable)
        declared.add(rel)
        if rel not in names_set:
            raise ValueError(f"state bundle is missing declared file: {rel}")
        info = archive.getinfo(rel)
        expected_bytes = entry.get("bytes")
        expected_sha = str(entry.get("sha256") or "").lower()
        if not isinstance(expected_bytes, int) or expected_bytes < 0:
            raise ValueError(f"state bundle has invalid byte count for: {rel}")
        if info.file_size != expected_bytes:
            raise ValueError(
                f"state bundle byte count mismatch for {rel}: "
                f"actual={info.file_size} expected={expected_bytes}"
            )
        digest = hashlib.sha256()
        with archive.open(info, "r") as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(chunk)
        if len(expected_sha) != 64 or digest.hexdigest() != expected_sha:
            raise ValueError(f"state bundle sha256 mismatch for: {rel}")

    payload_names = {name for name in names if name != MANIFEST_NAME and not name.endswith("/")}
    undeclared = sorted(payload_names - declared)
    if undeclared:
        raise ValueError("state bundle contains undeclared files: " + ",".join(undeclared))
    if "outputs/top100_delivery_manifest.json" in payload_names:
        from scripts import scoped_archive_source_revalidation as archive_source
        delivery_document = json.loads(archive.read("outputs/top100_delivery_manifest.json"))
        if archive_source.ACTIVE in delivery_document:
            archive_source.checked_document(delivery_document)
            archive_source.inventory_matches(manifest['files'])
        elif archive_source.PREVIOUS in delivery_document:
            archive_source.checked_receipt(delivery_document[archive_source.PREVIOUS])
    return manifest


def validate_reference_summary(root: Path, target: date) -> list[str]:
    """Publication readiness, separate from legacy recovery-package integrity."""
    try:
        summary = json.loads((root / REQUIRED_FILES[1]).read_text(encoding="utf-8"))
        rebalance = _csv_last_date(root / REQUIRED_FILES[5], ("rebalance_date",))
        errors = []
        for key, expected in (("latest_trade_date", target.isoformat()),
                              ("latest_rebalance_date", rebalance.isoformat() if rebalance else None),
                              ("summary_version_key", "hedge_0.8")):
            if expected is None or summary.get(key) != expected:
                errors.append(f"reference summary {key}: actual={summary.get(key)!r} expected={expected!r}")
        signal = summary.get("latest_signal", {})
        for key in ("current_holding", "next_holding"):
            if not isinstance(signal.get(key), str) or not signal[key]:
                errors.append(f"reference summary missing {key}")
        for key in ("microcap_mom", "hedge_mom", "momentum_gap"):
            if not math.isfinite(float(signal.get(key, float("nan")))):
                errors.append(f"reference summary invalid {key}")
        if summary.get("target_members", {}).get("count") != TOP_N:
            errors.append("reference summary target members must contain 100 symbols")
        return errors
    except (OSError, ValueError, TypeError, AttributeError) as exc:
        return [f"reference summary invalid: {exc}"]


def persist_reference_summary(v2_0, args, base_paths, member_context, target: date) -> None:
    """Build the consumer's summary from refreshed data; never relabel an old one."""
    base = v2_0.base_mod
    context = member_context
    if context["result"].index[-1].date() != target:
        raise ValueError("reference summary context is not at the refresh target")
    members = context["target_members"]
    base.assert_no_st_members(members, "refreshed reference summary members")
    if len(members) != TOP_N or members["symbol"].nunique() != TOP_N:
        raise ValueError("reference summary requires 100 unique target members")
    summary = base.build_summary(
        result=context["result"], latest_signal=context["latest_signal"],
        latest_rebalance=context["latest_rebalance"], prev_rebalance=context["prev_rebalance"],
        next_rebalance=context["next_rebalance"], members_df=members,
        changes_df=context["changes_df"], capital=args.capital,
        anchor_freshness=base.assess_history_anchor_freshness(
            latest_trade_date=context["result"].index[-1],
            max_stale_days=args.max_stale_anchor_days, trading_dates=context["close_df"].index),
    )
    # Only the missing derived artifact is replaced; costed NAV/proxy bytes stay intact.
    base._atomic_write_json(base_paths["summary"], summary, encoding="utf-8")


def validate_refreshed_state(root: Path, target: date, max_age: int | None) -> dict[str, object]:
    """A holiday gap needs independent session and current member proof, not rebuilding."""
    if max_age is not None and (_cn_today() - target).days > max_age:
        from scripts.exchange_calendar import latest_completed_session
        expected = latest_completed_session()
        if target != expected:
            raise RuntimeError(f"Refreshed anchor {target} misses completed exchange session {expected}")
        report = preflight_state(root, max_age, expected_date=expected)
    else:
        report = validate_state(root, max_anchor_age_days=max_age)
    report.setdefault("errors", []).extend(validate_reference_summary(root, target))
    report["ok"] = not report["errors"]
    return report


def _log_refresh_phase(phase: str) -> None:
    print(f"[realtime-state] phase={phase}", file=sys.stderr, flush=True)


def _reuse_same_day_notice_proof(root: Path, target: date, now=None):
    """Resume today's authenticated observation of the latest closed session.

    This is not a new observation: retain the original observation timestamps.
    Yesterday's observations, pre-close snapshots and future receipts cannot qualify. Once a
    snapshot qualifies, any altered bound evidence must fail rather than refetch.
    """
    from scripts.st_notice_refresh import FRESHNESS, freshness_source_files
    path = root / FRESHNESS
    if not path.is_file():
        return None
    current = now or _preflight_now()
    close = datetime.fromisoformat(target.isoformat() + "T15:00:00+08:00")
    if current.tzinfo is None or current < close:
        return None
    from scripts.exchange_calendar import latest_completed_session
    if latest_completed_session(now=current) != target:
        return None
    proof = json.loads(path.read_bytes())
    if proof.get("target") != target.isoformat():
        return None
    started = datetime.fromisoformat(proof["required_asof"])
    completed = datetime.fromisoformat(proof["completed_at"])
    if started.tzinfo is None or completed.tzinfo is None or not close <= started <= completed <= current:
        return None
    observation_day = current.astimezone(close.tzinfo).date()
    if (started.astimezone(close.tzinfo).date() != observation_day
            or completed.astimezone(close.tzinfo).date() != observation_day):
        return None
    files = freshness_source_files(root)
    checked = now or _preflight_now()
    if (checked.tzinfo is None or checked.astimezone(close.tzinfo).date() != observation_day
            or latest_completed_session(now=checked) != target):
        raise RuntimeError("ST observation reuse crossed its real day/completed session during validation")
    if now is None:
        _preflight_request_guard("close-confirmed-check", expected_date=target)()
    final_now = now or _preflight_now()
    if final_now.tzinfo is None:
        raise RuntimeError("ST observation reuse final clock lacks timezone")
    final_local = final_now.astimezone(close.tzinfo)
    checked_local = checked.astimezone(close.tzinfo)
    if (final_local.date() != observation_day or completed > final_now
            or (final_local.date(), final_local.hour < 15) != (checked_local.date(), checked_local.hour < 15)):
        raise RuntimeError("ST observation reuse real final clock no longer matches its observation day/session")
    manifest_path, digest = proof["authority"]
    return dict(authority_changed=False, target=target.isoformat(),
                manifest_path=manifest_path, manifest_sha256=digest,
                freshness_files=files, reused_same_day_close_proof=True,
                reused_observation_day=observation_day.isoformat())


def refresh_state(
    root: Path,
    max_workers: int = 8,
    force_refresh_static_inputs: bool = False,
    allow_full_rebuild: bool = False,
    max_anchor_age_days: int | None = None,
    scoped_sources: dict | None = None,
    archive_session: date | None = None,
) -> dict[str, object]:
    if archive_session is not None:
        validate_archive_session(archive_session)
        if scoped_sources is None or allow_full_rebuild:
            raise ValueError("Dated base preparation requires verified scoped sources and incremental mode")
    sys.path.insert(0, str(root.resolve()))
    from run_top100_v1_6_v1_8_realtime_signals import ensure_static_realtime_inputs
    import microcap_top100_mom16_biweekly_live_v2_0 as v2_0

    _log_refresh_phase("refresh_static_inputs")
    ensure_static_realtime_inputs(force_refresh=force_refresh_static_inputs)

    _log_refresh_phase("prepare_runtime")
    v2_0._sync_embedded_base_config()
    args = v2_0._build_base_args(max_workers=max_workers)
    # The formal daily route is incremental-only.  A historical rebuild is a
    # separately authorized recovery operation, never an implicit response to
    # a missing runner output or a stale cache restore.
    args.allow_full_rebuild = bool(allow_full_rebuild)
    base_paths = v2_0.base_mod.build_output_paths(v2_0.base_mod.DEFAULT_OUTPUT_PREFIX)
    target_end_date: date | None = None
    notice_refresh_required = bool((root / ".microcap_index_cache/st_notice_archive_pointer.json").exists()
                                   or os.environ.get("MICROCAP_ST_NOTICE_ARCHIVE")
                                   or os.environ.get("MICROCAP_ST_NOTICE_ARCHIVE_SHA256"))
    notice_refresh_completed = False
    try:
        _log_refresh_phase("refresh_market_panel")
        panel_options = {"archive_session": archive_session} if archive_session is not None else {}
        panel_path, target_end_ts = v2_0.base_mod.build_refreshed_panel_shadow(args, base_paths, **panel_options)
        target_end_date = _parse_date(str(target_end_ts))
        if target_end_date is None:
            raise ValueError(f"cannot parse refresh target date: {target_end_ts}")
        if archive_session is not None and target_end_date != archive_session:
            raise ValueError("Dated base preparation returned a different exchange session")
        if scoped_sources is not None:
            from scripts.scoped_native_consumer import consume_sources
            _log_refresh_phase("adopt_verified_scoped_native_sources")
            consume_sources(root=root, base=v2_0.base_mod, args=args,
                paths=base_paths, panel_path=panel_path, target=target_end_ts, config=scoped_sources)
            notice_refresh_completed = True
        elif notice_refresh_required:
            from scripts.st_notice_refresh import refresh_notice_archive
            _log_refresh_phase("refresh_notice_archive")
            from scripts.st_metadata_refresh import MARKER as ST_METADATA_MARKER
            metadata_marker = root / ST_METADATA_MARKER
            if metadata_marker.exists():
                pending_metadata = json.loads(metadata_marker.read_bytes())
                if pending_metadata["status"] != "complete":
                    from scripts.st_history_scope import resolve_archive_reference
                    if (pending_metadata["target"] != target_end_date.isoformat()
                            or pending_metadata["authority"] != list(resolve_archive_reference(root))):
                        raise RuntimeError("Unfinished ST metadata refresh must resume its exact target and authority before notice mutation")
            notice_result = _reuse_same_day_notice_proof(root, target_end_date)
            if notice_result is None:
                notice_result = refresh_notice_archive(root=root, target=target_end_date.isoformat())
            else:
                _log_refresh_phase("reuse_verified_same_day_notice_snapshot")
            from scripts.st_metadata_refresh import refresh_metadata_after_notice
            metadata_result = refresh_metadata_after_notice(
                root=root, freq_mod=v2_0.base_mod.freq_mod,
                target=target_end_date.isoformat(), notice_result=notice_result,
                consumed_through=_parse_date(v2_0.base_mod.read_csv_last_date(args.index_csv)),
            )
            if metadata_result["requires_full_rebuild"]:
                from scripts.st_metadata_refresh import try_cached_history_rebuild
                try_cached_history_rebuild(root=root, base=v2_0.base_mod, args=args,
                                           paths=base_paths, panel_path=panel_path,
                                           target=target_end_ts)
            notice_refresh_completed = True
        _log_refresh_phase("rebuild_or_extend_proxy_state")
        v2_0.base_mod.ensure_strategy_files(args, base_paths, panel_path, target_end_ts)
        _log_refresh_phase("build_realtime_context")
        base_context = v2_0.base_mod.ensure_realtime_query_base_context(
            args,
            base_paths,
            panel_path,
            target_end_ts,
        )
        _log_refresh_phase("validate_static_members")
        member_context = v2_0.base_mod.ensure_static_members_fresh(
            args,
            base_paths,
            panel_path,
            target_end_ts,
            base_context,
        )
        _log_refresh_phase("persist_reference_summary")
        persist_reference_summary(v2_0, args, base_paths, member_context, target_end_date)
        _log_refresh_phase("materialize_member_cache_inputs")
        materialized_caches = materialize_member_cache_inputs(root, v2_0.base_mod.freq_mod)
        _log_refresh_phase("validate_refreshed_state")
        _write_refresh_proof(root, target_end_date)
        if archive_session is None:
            report = validate_refreshed_state(root, target_end_date, max_anchor_age_days)
        else:
            report = validate_archive_state(root, archive_session)
            report["errors"].extend(validate_reference_summary(root, archive_session))
            report["ok"] = report["ok"] and not report["errors"]
        context_anchor_date = base_context["close_df"].index[-1].date()
        report["context_anchor_date"] = context_anchor_date.isoformat()
        report["target_end_date"] = target_end_date.isoformat()
        report["panel_path"] = str(panel_path)
        report["materialized_member_caches"] = materialized_caches
        report["refresh_source"] = "fresh"
        enforce_anchor_target(report, target_end_date)
        if context_anchor_date < target_end_date:
            report.setdefault("errors", []).append(
                f"aligned close_df anchor is older than refresh target: "
                f"last_date={context_anchor_date.isoformat()} target_end_date={target_end_date.isoformat()}"
            )
            report["ok"] = False
        if not report["ok"]:
            raise RuntimeError(
                "state refresh completed but produced stale anchors: "
                + "; ".join(str(error) for error in report.get("errors", []))
            )
        _log_refresh_phase("completed")
        return report
    except Exception as exc:
        if archive_session is not None:
            # An archival preparation cannot inherit the current fallback proof.
            raise RuntimeError(f"Fixed-session archive preparation failed: {exc}") from exc
        if target_end_date is not None and notice_refresh_required and not notice_refresh_completed:
            raise RuntimeError(f"state refresh failed closed: current ST notice refresh did not complete: {type(exc).__name__}: {exc}") from exc
        if target_end_date is None:
            report = validate_state(root, max_anchor_age_days=max_anchor_age_days)
            report.setdefault("errors", []).append(
                "state refresh failed before an independent latest-completed-session target "
                "could be established"
            )
            report["ok"] = False
            raise RuntimeError(
                "state refresh failed closed because no independent refresh target is available: "
                + "; ".join(str(error) for error in report.get("errors", []))
            ) from exc
        print(f"[realtime-state] refresh failure: {type(exc).__name__}: {exc}", flush=True)
        _write_refresh_proof(root, target_end_date)
        report = validate_refreshed_state(root, target_end_date, max_anchor_age_days)
        report["target_end_date"] = target_end_date.isoformat()
        enforce_anchor_target(report, target_end_date)
        report["refresh_source"] = "existing_validated_state"
        report["refresh_warning"] = f"state refresh failed; reused existing validated state: {exc}"
        if not report["ok"]:
            raise RuntimeError(
                "state refresh failed and no reusable validated state is available: "
                + f"upstream={type(exc).__name__}: {exc}; "
                + "; ".join(str(error) for error in report.get("errors", []))
            ) from exc
        return report


def restore_state(root: Path, bundle: Path, max_anchor_age_days: int | None) -> dict[str, object]:
    root, bundle = _extended(root), _extended(bundle)
    if not bundle.is_file():
        return {"ok": False, "errors": [f"missing bundle: {bundle}"], "warnings": []}
    root = root.resolve()
    with zipfile.ZipFile(bundle, "r") as archive:
        manifest = _verify_bundle_manifest(archive)
        bundle_validation: dict[str, object] | None = None
        validation = manifest.get("validation")
        if isinstance(validation, dict):
            bundle_validation = validation

        current_report = validate_state(
            root,
            max_anchor_age_days=max_anchor_age_days,
            require_current_refresh_proof=False,
        )
        if current_report.get("ok") and bundle_validation and bundle_validation.get("ok"):
            current_anchors = current_report.get("anchor_dates", {})
            bundle_anchors = bundle_validation.get("anchor_dates", {})
            if isinstance(current_anchors, dict) and isinstance(bundle_anchors, dict):
                current_dates = {
                    name: _parse_date(str(current_anchors.get(name) or ""))
                    for name in ("proxy_index", "costed_nav")
                }
                bundle_dates = {
                    name: _parse_date(str(bundle_anchors.get(name) or ""))
                    for name in ("proxy_index", "costed_nav")
                }
                comparable = all(current_dates[name] is not None and bundle_dates[name] is not None for name in current_dates)
                if comparable and all(current_dates[name] >= bundle_dates[name] for name in current_dates) and any(
                    current_dates[name] > bundle_dates[name] for name in current_dates
                ):
                    current_report["restore_source"] = "existing_checkout_state"
                    current_report["restore_warning"] = (
                        "skipped older state bundle: "
                        f"bundle_proxy_index={bundle_anchors.get('proxy_index')} "
                        f"bundle_costed_nav={bundle_anchors.get('costed_nav')}"
                    )
                    return current_report

        for member in archive.infolist():
            if member.is_dir() or member.filename == MANIFEST_NAME:
                continue
            rel = _repo_path(member.filename)
            target = (root / rel.as_posix()).resolve()
            if root not in target.parents and target != root:
                raise ValueError(f"unsafe bundle member outside repository: {member.filename}")
            target.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(member, "r") as source, target.open("wb") as dest:
                dest.write(source.read())
    # A restored bundle may be a prior-session bootstrap seed. The realtime
    # refresh step must establish a current proof before any signal is emitted.
    report = validate_state(
        root,
        max_anchor_age_days=max_anchor_age_days,
        require_current_refresh_proof=False,
    )
    report["restore_source"] = "bundle"
    return report


def _print_report(report: dict[str, object]) -> None:
    print(json.dumps(report, ensure_ascii=False, indent=2))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate, pack, and restore Top100 realtime production state.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    def add_common(subparser: argparse.ArgumentParser) -> None:
        subparser.add_argument("--root", type=Path, default=Path("."), help="repository root")
        subparser.add_argument("--max-anchor-age-days", type=int, default=None)

    validate_parser = subparsers.add_parser("validate")
    add_common(validate_parser)

    preflight_parser = subparsers.add_parser("preflight")
    add_common(preflight_parser)
    preflight_parser.add_argument("--expected-date", type=date.fromisoformat,
                                  help="latest completed date from the formal exchange calendar")

    preflight_parser.add_argument("--publication-mode", choices=("intraday", "close-confirmed-check"),
                                  default="intraday", help="intraday forbids each new request at/after 15:00 Beijing")

    pack_parser = subparsers.add_parser("pack")
    add_common(pack_parser)
    pack_parser.add_argument("--bundle", type=Path, required=True)

    refresh_parser = subparsers.add_parser("refresh")
    refresh_parser.add_argument("--root", type=Path, default=Path("."), help="repository root")
    refresh_parser.add_argument("--max-workers", type=int, default=8)
    refresh_parser.add_argument("--force-refresh-static-inputs", action="store_true")
    refresh_parser.add_argument(
        "--allow-full-rebuild",
        action="store_true",
        help="explicitly authorize a cold-start or integrity-recovery historical rebuild",
    )
    refresh_parser.add_argument("--max-anchor-age-days", type=int, default=None)

    restore_parser = subparsers.add_parser("restore")
    add_common(restore_parser)
    restore_parser.add_argument("--bundle", type=Path, required=True)

    args = parser.parse_args(argv)
    if args.command == "validate":
        report = validate_state(args.root, max_anchor_age_days=args.max_anchor_age_days)
    elif args.command == "preflight":
        report = preflight_state(args.root, max_anchor_age_days=args.max_anchor_age_days,
                                 expected_date=args.expected_date, publication_mode=args.publication_mode)
    elif args.command == "pack":
        report = pack_state(args.root, args.bundle, max_anchor_age_days=args.max_anchor_age_days)
    elif args.command == "refresh":
        report = refresh_state(
            args.root,
            max_workers=args.max_workers,
            force_refresh_static_inputs=args.force_refresh_static_inputs,
            allow_full_rebuild=args.allow_full_rebuild,
            max_anchor_age_days=args.max_anchor_age_days,
        )
    else:
        report = restore_state(args.root, args.bundle, max_anchor_age_days=args.max_anchor_age_days)
    _print_report(report)
    return 0 if report.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
