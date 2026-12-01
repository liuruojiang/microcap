import hashlib
import json
import os
import shutil
import subprocess
import time
import zipfile
from pathlib import Path

import pytest


@pytest.mark.skipif(os.name != "nt" or not shutil.which("pwsh"), reason="Windows storage runner")
def test_verified_archive_cleanup_and_fail_closed(tmp_path):
    script_dir = tmp_path / "scripts"
    script_dir.mkdir()
    original = Path(__file__).resolve().parents[1] / "scripts/storage_lifecycle.ps1"
    script = script_dir / original.name
    shutil.copyfile(original, script)
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    (tmp_path / ".gitignore").write_text("outputs/\n", encoding="utf8")
    target = tmp_path / "outputs/history/copy.zip"
    target.parent.mkdir(parents=True)
    target.write_bytes(b"exact historical bytes")
    old = time.time() - 10 * 86400
    os.utime(target, (old, old))
    archive = target.with_name("retained.zip")
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("inner.zip", target.read_bytes())

    def sha(path):
        return hashlib.sha256(path.read_bytes()).hexdigest()

    entry = {
        "kind": "archive-copy", "path": "outputs/history/copy.zip",
        "sha256": sha(target), "not_before": "2000-01-01T00:00:00Z",
        "reason": "isolated lifecycle fixture",
        "proofs": [{"path": "outputs/history/retained.zip", "sha256": sha(archive),
                    "archive_entry": "inner.zip"}],
    }
    plan = tmp_path / "plan.json"

    def run(mode):
        plan.write_text(json.dumps({"schema": 1, "entries": [entry]}), encoding="utf8")
        return subprocess.run(["pwsh", "-NoProfile", "-File", str(script), "-Mode", mode,
                               "-PlanFile", str(plan)], cwd=tmp_path, capture_output=True, text=True)

    preview = run("Plan")
    assert preview.returncode == 0, preview.stderr
    assert json.loads(preview.stdout)["files"] == 1 and target.exists()
    entry["proofs"][0]["sha256"] = "0" * 64
    blocked = run("Apply")
    assert blocked.returncode != 0 and target.exists()
    entry["proofs"][0]["sha256"] = sha(archive)
    entry["path"] = "outputs/formal.csv"
    formal = tmp_path / entry["path"]
    formal.write_bytes(target.read_bytes())
    assert run("Apply").returncode != 0 and formal.exists()
    entry["path"] = "outputs/history/copy.zip"
    applied = run("Apply")
    assert applied.returncode == 0, applied.stderr
    assert not target.exists() and archive.exists()
