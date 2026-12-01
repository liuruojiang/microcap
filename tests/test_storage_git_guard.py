from pathlib import Path
import subprocess

from scripts import storage_git_guard as guard


def test_staged_storage_guard(tmp_path, monkeypatch):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    monkeypatch.setattr(guard, "ROOT", tmp_path)
    monkeypatch.setattr(guard, "LIMIT", 32)
    monkeypatch.setattr(guard, "TOTAL_LIMIT", 100)

    def stage(name: str, data: bytes):
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        subprocess.run(["git", "-C", str(tmp_path), "add", "--", name], check=True)

    stage("docs/summary.md", b"small decision")
    assert guard.main() == 0
    stage("research_reports/run/outputs/a.csv", b"small")
    assert guard.main() == 1
    subprocess.run(["git", "-C", str(tmp_path), "rm", "--cached", "research_reports/run/outputs/a.csv"], check=True)
    stage("data/raw.csv", b"x" * 33)
    assert guard.main() == 1


def test_generated_path_classification():
    assert guard.generated("research_reports/run/pytest_case/a.txt")
    assert guard.generated("research_reports/run/state.zip")
    assert not guard.generated("research_reports/run/record.md")
    assert not guard.generated("tests/fixtures/raw.csv")
