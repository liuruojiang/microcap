"""Isolated input-routing regressions; synthetic data are never release evidence."""
import csv
import hashlib
import json
import os
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

from scripts import scoped_native_consumer, top100_daily_launcher as launcher, top100_delivery
from scripts.st_history_scope import POINTER_PATH


DAY = "2026-12-02"


def put(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data), encoding="utf-8")


def h(data):
    return hashlib.sha256(data).hexdigest()


def members(root, rows):
    file = root/launcher.EFFECTIVE
    file.parent.mkdir(parents=True, exist_ok=True)
    with file.open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["symbol"])
        writer.writerows([s] for s in rows)


@pytest.fixture
def prepared(tmp_path, monkeypatch):
    monkeypatch.setattr(top100_delivery, "independent_target", lambda root: DAY)
    symbols = [f"{n:06d}" for n in range(300)]
    path = ".microcap_index_cache/source/archive.json"
    put(tmp_path/path, {"original": 1})
    ref = [path, h((tmp_path/path).read_bytes())]
    put(tmp_path/POINTER_PATH, dict(manifest_path=ref[0],manifest_sha256=ref[1]))
    marker = dict(schema="native_scoped_metadata_adoption_v1", status="complete", target="2026-12-01",
                  authority=ref, symbols=symbols, source_bundle_sha256="a"*64)
    def install(value):
        active = tmp_path/scoped_native_consumer.ACTIVE
        put(active, value)
        put(tmp_path/"outputs"/top100_delivery.BASE_FILES["proxy_meta"],
            {"end_date": value["target"], "scoped_metadata_adoption": {
                "path": scoped_native_consumer.ACTIVE, "sha256": h(active.read_bytes())
            }})
    install(marker)
    members(tmp_path, symbols[:100])
    def stage(day=DAY, salt=0):
        bundle = tmp_path/f"source-{day}-{salt}.zip"
        manifest = {"target": day, "symbols": symbols, "files": {"data.bin":"a"*64}, "salt":salt}
        with zipfile.ZipFile(bundle, "w") as z:
            z.writestr("manifest.json",json.dumps(manifest))
        digest = h(bundle.read_bytes())
        directory = tmp_path/launcher.IMPORTS/digest
        put(directory/"manifest.json", manifest)
        put(directory/"receipt.json", dict(files=manifest["files"],target=day,status="native_sources_staged",
             source_bundle_sha256=digest, production_pointers_changed=False,native_late_adoption_required=True,
             final_strategy_delivery=False))
        config = directory/"consumer-config.json"
        put(config,dict(schema="microcap_native_scoped_consumer_v1",bundle_sha256=digest,bundle=str(bundle)))
        return directory, config, digest
    return tmp_path, symbols, marker, stage, install


@pytest.mark.parametrize("explicit", [False, True])
def test_refresh_passes_verified_file_to_native_and_checks_installed_state(prepared, monkeypatch, explicit):
    root, _, marker, stage, install = prepared
    monkeypatch.setenv("TEMP", str(root))
    monkeypatch.setenv("TMP", str(root))
    directory, config, digest = stage()
    if explicit:
        stage(salt=1)
    calls = []
    def native(actual, *args):
        calls.append(args[0])
        assert actual == root
        if args[0] == "refresh-all":
            assert list(args[:2]) == ["refresh-all","--scoped-config"]
            assert Path(args[2]).read_bytes() == config.read_bytes()
            assert Path(args[2]) != config
            assert Path(args[2]).parent.parent == root
            install(dict(marker,target=DAY,source_bundle_sha256=digest))
    monkeypatch.setattr(launcher, "native", native)
    launcher.run(root, config if explicit else None)
    assert calls == ["refresh-all","check"]


@pytest.mark.parametrize("fault,expected", [
    ("stale","No registered"), ("ambiguous","Multiple"),("config-sha","bundle identity"),
    ("scope-299","manifest"),("receipt-role","role"),("receipt-date","dates disagree"),
    ("membership","100 unique"),("duplicate","100 unique"),
    ("pointer-bytes","archive/anchor"),("partial-marker","archive/anchor"),
    ("orphaned-active","binding"),("after-refresh","did not install"),
    ("altered-zip","SHA-256"),("receipt-files","disagree"),("no-pointer","archive/anchor"),
])
def test_invalid_sources_never_fall_through_to_the_unscoped_gate(prepared, monkeypatch, fault, expected):
    root, symbols, marker, stage, install = prepared
    folder, config, digest = stage("2026-12-01" if fault=="stale" else DAY)
    if fault == "ambiguous":
        stage(salt=1)
    elif fault == "config-sha":
        put(config, dict(launcher.read_json(config), bundle_sha256="f"*64))
    elif fault == "scope-299":
        path = folder/"manifest.json"
        put(path, dict(launcher.read_json(path), symbols=symbols[:-1]))
    elif fault in ("receipt-date","receipt-role","receipt-files"):
        field, value = {"receipt-date":("target","2026-12-01"),"receipt-role":("final_strategy_delivery",True),
                        "receipt-files":("files",{})}[fault]
        path = folder/"receipt.json"
        put(path, dict(launcher.read_json(path), **{field:value}))
    elif fault == "membership":
        members(root, symbols[:99] + ["999999"])
    elif fault == "duplicate":
        members(root, symbols[:99] + [symbols[0]])
    elif fault == "pointer-bytes":
        put(root/marker["authority"][0], {"original":2})
    elif fault == "partial-marker":
        install(dict(marker,status="pending"))
    elif fault == "orphaned-active":
        put(root/"outputs"/top100_delivery.BASE_FILES["proxy_meta"], {})
    elif fault == "altered-zip":
        Path(launcher.read_json(config)["bundle"]).write_bytes(b"changed")
    elif fault == "no-pointer":
        (root/POINTER_PATH).unlink()
    calls = []
    monkeypatch.setattr(launcher, "native", lambda root,*args:calls.append(args))
    with pytest.raises(ValueError,match=expected):
        launcher.run(root)
    assert [a[0] for a in calls] == (["refresh-all"] if fault=="after-refresh" else [])
    if calls:
        assert calls[0][1] == "--scoped-config"


def test_check_only_uses_current_installed_identity(prepared, monkeypatch):
    root, _, marker, _, install = prepared
    calls=[]
    monkeypatch.setattr(launcher, "native", lambda root,*args:calls.append(args))
    with pytest.raises(ValueError, match="current completed"):
        launcher.run(root, check_only=True)
    install(dict(marker,target=DAY))
    launcher.run(root, check_only=True)
    assert calls == [("check",)]


@pytest.mark.skipif(os.name!="nt", reason="Windows production launcher")
def test_powershell_launches_separate_gate_processes_from_selected_receiver(tmp_path):
    scripts = tmp_path/"sample receiver"/"scripts"
    scripts.mkdir(parents=True)
    (scripts/"__init__.py").touch()
    # Old residual staging without a registration must not invoke a new date query.
    (scripts.parent/launcher.IMPORTS/("a"*64)).mkdir(parents=True)
    (scripts/"top100_delivery.py").write_text(
        "import json,os,sys\nfrom pathlib import Path\nBASE_FILES={'proxy_meta':'missing.json'}\n"
        "def independent_target(r): raise AssertionError()\nif __name__=='__main__':\n"
        " with Path('observed').open('a') as f: f.write(json.dumps([sys.argv[1:],os.getpid(),os.getcwd()])+'\\n')\n")
    entry = Path(__file__).resolve().parents[1]/"scripts/run_top100_daily_synced.ps1"
    powershell = shutil.which("powershell") or shutil.which("pwsh")
    result = subprocess.run([powershell,"-NoProfile","-ExecutionPolicy","RemoteSigned","-File",str(entry),
                             "-StrategyRoot",str(scripts.parent),"-Python",sys.executable],
                            capture_output=True,text=True)
    assert result.returncode == 0, result.stderr
    rows = [json.loads(line) for line in (scripts.parent/"observed").read_text().splitlines()]
    assert [r[0] for r in rows] == [["refresh-all"],["check"]]
    assert rows[0][1] != rows[1][1]
    assert all(Path(r[2]) == scripts.parent for r in rows)


@pytest.mark.parametrize("case", ["unregistered", "ambiguous", "config-disappeared", "receipt-only",
                                 "manifest-only", "interrupted-tree", "busy-import", "linked-stage"])
def test_first_adoption_never_downgrades_incomplete_or_changing_preparations(prepared, monkeypatch, case):
    root, _, _, stage, _ = prepared
    (root/scoped_native_consumer.ACTIVE).unlink()
    (root/"outputs"/top100_delivery.BASE_FILES["proxy_meta"]).unlink()
    folder, config, _ = stage()
    calls=[]
    monkeypatch.setattr(launcher, "native", lambda root,*args:calls.append(args))
    if case == "ambiguous":
        _, second, _ = stage(salt=1)
        second.unlink()
    elif case == "busy-import":
        with launcher.registration_snapshot(root), pytest.raises(OSError):
            launcher.run(root)
        assert not calls
        return
    elif case == "config-disappeared":
        original=launcher.local_kind
        def disappear(path):
            if path == config:
                config.unlink()
            return original(path)
        monkeypatch.setattr(launcher, "local_kind", disappear)
    elif case == "linked-stage":
        linked = folder.with_name("b"*64)
        if os.name == "nt":
            subprocess.run(["cmd", "/d", "/c", "mklink", "/j", str(linked), str(folder)], check=True, capture_output=True)
        else:
            linked.symlink_to(folder, target_is_directory=True)
        try:
            with pytest.raises(ValueError, match="Linked"):
                launcher.run(root)
        finally:
            if os.name=="nt":
                linked.rmdir()
            else:
                linked.unlink()
        assert not calls
        return
    else:
        config.unlink()
        if case in ("manifest-only", "interrupted-tree"):
            (folder/"receipt.json").unlink()
        if case in ("receipt-only", "interrupted-tree"):
            (folder/"manifest.json").unlink()
        if case=="interrupted-tree":
            (folder/"root").mkdir()
    with pytest.raises(ValueError,match="Multiple|No registered|Incomplete staged|disappeared"):
        launcher.run(root)
    assert not calls
