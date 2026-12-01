"""Reject large/new generated Git artifacts before committing; no market data access."""
from __future__ import annotations

import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LIMIT = 5 * 1024 * 1024
TOTAL_LIMIT = 25 * 1024 * 1024


def git(*args: str, input_data: bytes | None = None) -> bytes:
    return subprocess.check_output(["git", "-C", str(ROOT), *args], input=input_data)


def generated(path: str) -> bool:
    parts = path.split("/")
    roots = {"outputs", "quant_param_scan_runs", ".codex_backups", "backups",
             ".microcap_index_cache", ".microcap_ohlc_cache", ".runtime_state"}
    if parts[0] in roots:
        return True
    return parts[0] == "research_reports" and (
        any(p in roots or p in {"daily_outputs", "disposable", "__pycache__"}
            or p.startswith("pytest_") for p in parts[1:-1])
        or path.lower().endswith((".zip", ".tar", ".tar.gz", ".7z", ".whl", ".log"))
    )


def main() -> int:
    changed = {p for p in git("diff", "--cached", "--name-only", "--diff-filter=ACMR", "-z").split(b"\0") if p}
    if not changed:
        return 0
    staged = {}
    for raw in git("ls-files", "--stage", "-z").split(b"\0"):
        if not raw:
            continue
        meta, path = raw.split(b"\t", 1)
        mode, oid, stage = meta.split()
        if path in changed and stage == b"0":
            staged[path] = (mode, oid)
    if set(staged) != changed:
        raise SystemExit("Storage check: could not resolve all changed index entries")
    oids = list(dict.fromkeys(oid for mode, oid in staged.values() if mode != b"160000"))
    sizes = {}
    if oids:
        result = git("cat-file", "--batch-check=%(objectname) %(objecttype) %(objectsize)",
                     input_data=b"\n".join(oids) + b"\n")
        for line in result.splitlines():
            oid, kind, size = line.split()
            if kind != b"blob":
                raise SystemExit("Storage check: unexpected Git object type")
            sizes[oid] = int(size)
    errors = []
    total = 0
    for path, (mode, oid) in staged.items():
        if mode == b"160000":
            continue
        name = path.decode("utf-8", errors="surrogateescape")
        size = sizes[oid]
        total += size
        if generated(name):
            errors.append(f"generated artifact: {name}")
        if size > LIMIT:
            errors.append(f"large blob ({size / 1048576:.1f} MiB): {name}")
    if total > TOTAL_LIMIT:
        errors.append(f"staged changed blobs total {total / 1048576:.1f} MiB (limit 25 MiB)")
    if errors:
        print("Storage gate blocked commit. Keep generated data outside Git; separately review any necessary large fixture.")
        for error in errors:
            print(error)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
