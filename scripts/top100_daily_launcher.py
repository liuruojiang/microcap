"""Select verified local inputs for the receiver's unchanged formal gates."""
import argparse
from contextlib import contextmanager
import csv
import hashlib
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path


IMPORTS = ".microcap_index_cache/local_input_imports"
EFFECTIVE = "outputs/microcap_top100_mom16_biweekly_live_v2_0_base_proxy_effective_members.csv"


def read_json(path):
    return json.loads(path.read_bytes())


def roster_and_members(root, manifest):
    from scripts.scoped_source_consumer import bound

    symbols = manifest["symbols"]
    if (not isinstance(symbols, list) or len(symbols) != 300 or len(set(symbols)) != 300
            or not all(isinstance(s, str) and re.fullmatch(r"[0-9]{6}", s) for s in symbols)):
        raise ValueError("Scoped source requires 300 distinct issuers")
    with bound(root, EFFECTIVE).open(encoding="utf-8-sig", newline="") as stream:
        effective = [row["symbol"] for row in csv.DictReader(stream)]
    if len(effective) != 100 or len(set(effective)) != 100 or not set(effective) <= set(symbols):
        raise ValueError("Scoped source does not cover 100 unique effective members")


def prior_adoption(root):
    from scripts.top100_delivery import BASE_FILES

    # Older unscoped installations need only their existing delivery module.
    proxy_path = root/"outputs"/BASE_FILES["proxy_meta"]
    active = root/".microcap_index_cache/scoped_native_consumer.json"
    if local_kind(root/".microcap_index_cache") not in (None, "directory"):
        raise ValueError("Invalid scoped cache")
    if local_kind(root/"outputs") not in (None, "directory"):
        raise ValueError("Invalid delivery outputs")
    proxy_kind = local_kind(proxy_path)
    if proxy_kind not in (None, "file"):
        raise ValueError("Invalid scoped proxy metadata")
    proxy = read_json(proxy_path) if proxy_kind else {}
    binding = proxy.get("scoped_metadata_adoption")
    active_kind = local_kind(active)
    if binding is None and active_kind is None:
        return None

    from scripts.scoped_native_consumer import ACTIVE
    from scripts.scoped_source_consumer import bound, sha
    from scripts.st_history_scope import resolve_archive_reference

    raw = active.read_bytes() if active_kind == "file" else None
    if raw is None or binding != {"path": ACTIVE, "sha256": sha(raw)}:
        raise ValueError("Scoped adoption and original proxy binding differ")
    marker = json.loads(raw)
    reference = list(resolve_archive_reference(root))
    if (marker.get("schema") != "native_scoped_metadata_adoption_v1" or marker.get("status") != "complete"
            or not proxy.get("end_date") or marker.get("target") != proxy["end_date"]
            or not all(reference) or marker.get("authority") != reference
            or sha(bound(root, reference[0]).read_bytes()) != reference[1]):
        raise ValueError("Scoped archive/anchor differs; restore the verified predecessor in an isolated receiver")
    roster_and_members(root, marker)
    return marker


def local_kind(path):
    """Use lstat so a dangling link is distinguishable from a missing entry."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
        raise ValueError(f"Linked source preparation path: {path}")
    if stat.S_ISREG(info.st_mode):
        return "file"
    if stat.S_ISDIR(info.st_mode):
        return "directory"
    raise ValueError(f"Unexpected source preparation object: {path}")


@contextmanager
def registration_snapshot(root):
    # The controller uses this same byte-range lock for stage and register.
    # Hold it only for discovery, never while the delivery gates run.
    cache = root/".microcap_index_cache"
    if local_kind(cache) is None:
        yield
        return
    if local_kind(cache) != "directory":
        raise ValueError("Invalid source cache directory")
    lock = cache/"local_input_import.lock"
    if local_kind(lock) not in (None, "file"):
        raise ValueError("Invalid source registration lock")
    with lock.open("a+b") as stream:
        stream.seek(0, 2)
        if not stream.tell():
            stream.write(b"0")
            stream.flush()
        stream.seek(0)
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield  # Closing the file releases the operating-system lock.


def registered_config(root, adoption):
    from scripts import top100_delivery

    directory = root/IMPORTS
    kind = local_kind(directory)
    if kind not in (None, "directory"):
        raise ValueError("Invalid source imports directory")
    groups = sorted(directory.iterdir()) if kind else []
    target = None
    matches = []
    for entry in groups:
        if not re.fullmatch(r"[0-9a-f]{64}", entry.name):
            continue
        if local_kind(entry) != "directory":
            raise ValueError("A source staging directory disappeared or is invalid")
        children = {item.name for item in entry.iterdir()}
        if not children:
            continue
        # A digest directory with even a partial source tree is an in-progress
        # or interrupted import. Only a completely empty directory is legacy.
        if not {"receipt.json", "manifest.json"} <= children:
            raise ValueError("Incomplete staged source identity; reconcile the original import")
        paths = [entry/name for name in ("receipt.json", "manifest.json")]
        if any(local_kind(path) != "file" for path in paths):
            raise ValueError("Staged source identity disappeared or changed type")
        receipt, manifest = (read_json(path) for path in paths)
        if not isinstance(receipt.get("target"), str) or receipt["target"] != manifest.get("target"):
            raise ValueError("Staging receipt and manifest dates disagree")
        if target is None:
            target = top100_delivery.independent_target(root)
        config_path = entry/"consumer-config.json"
        raw = None
        if "consumer-config.json" in children:
            if local_kind(config_path) != "file":
                raise ValueError("Registered configuration disappeared or changed type")
            raw = config_path.read_bytes()
            if json.loads(raw).get("bundle_sha256") != entry.name:
                raise ValueError("Registered configuration changed bundle identity")
        if receipt["target"] == target:
            matches.append(raw)
    if target is None and adoption is None:
        return None, None
    if target is None:
        target = top100_delivery.independent_target(root)
    if len(matches) > 1:
        raise ValueError(f"Multiple scoped preparations for {target}; reconcile and select --scoped-config")
    if not matches or matches[0] is None:
        raise ValueError(f"No registered verified scoped preparation for {target}")
    return target, matches[0]


def verify_config(root, target, config_raw):
    from scripts.scoped_source_consumer import bound
    from scripts.st_history_scope import POINTER_PATH, resolve_archive_reference

    # Native fail-closed handling requires an actual live ST authority. Older
    # receivers may otherwise consider previous same-day state on a source error.
    reference = resolve_archive_reference(root)
    if (not bound(root, POINTER_PATH).is_file() or not all(reference)
            or hashlib.sha256(bound(root, reference[0]).read_bytes()).hexdigest() != reference[1]):
        raise ValueError("Scoped refresh requires a verified native ST pointer")
    config = json.loads(config_raw)
    digest = config.get("bundle_sha256")
    if (config.get("schema") != "microcap_native_scoped_consumer_v1"
            or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)):
        raise ValueError("Invalid scoped configuration identity")
    prefix = f"{IMPORTS}/{digest}/"
    receipt = read_json(bound(root, prefix + "receipt.json"))
    if (receipt.get("status") != "native_sources_staged" or receipt.get("target") != target
            or receipt.get("source_bundle_sha256") != digest or receipt.get("final_strategy_delivery") is not False
            or receipt.get("native_late_adoption_required") is not True or receipt.get("production_pointers_changed") is not False):
        raise ValueError("Staged source receipt differs from the required date, identity or role")
    bundle = Path(config["bundle"])
    with bundle.open("rb") as file:
        if hashlib.file_digest(file, "sha256").hexdigest() != digest:
            raise ValueError("Scoped bundle SHA-256 differs")
        file.seek(0)
        with zipfile.ZipFile(file) as archive:
            manifest = json.loads(archive.read("manifest.json"))
    if (manifest.get("target") != target or read_json(bound(root, prefix + "manifest.json")) != manifest
            or not isinstance(manifest.get("files"), dict) or receipt.get("files") != manifest["files"]):
        raise ValueError("Immutable bundle, staged manifest and receipt disagree")
    roster_and_members(root, manifest)
    return digest


def native(root, *arguments):
    subprocess.run([sys.executable, "-B", "-X", "utf8", str(root/"scripts/top100_delivery.py"), *arguments],
                   cwd=root, check=True)


def run(root, explicit=None, check_only=False):
    from scripts import top100_delivery

    os.environ.setdefault("MICROCAP_DAILY_STOCK_PROVIDER", "tencent")
    adoption = prior_adoption(root)
    if check_only:
        if explicit is not None:
            raise ValueError("Check-only reads the installed state and cannot select another preparation")
        if adoption is not None and adoption["target"] != top100_delivery.independent_target(root):
            raise ValueError("Check-only requires the scoped adoption for the current completed session")
    else:
        with registration_snapshot(root):
            if explicit is None:
                target, raw = registered_config(root, adoption)
            else:
                target = top100_delivery.independent_target(root)
                raw = explicit.read_bytes()
        if raw is None:
            native(root, "refresh-all")
        else:
            digest = verify_config(root, target, raw)
            # The native CLI re-opens the configuration. Pin the verified bytes
            # through that invocation even if the original registration changes.
            with tempfile.TemporaryDirectory(prefix="microcap-scoped-config-", dir=os.environ.get("TEMP")) as directory:
                snapshot = Path(directory)/"consumer-config.json"
                snapshot.write_bytes(raw)
                native(root, "refresh-all", "--scoped-config", str(snapshot))
            installed = prior_adoption(root)
            if installed is None or installed["target"] != target or installed["source_bundle_sha256"] != digest:
                raise ValueError("Formal refresh did not install the verified scoped preparation")
    native(root, "check")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--scoped-config", type=Path)
    parser.add_argument("--check-only", action="store_true")
    args = parser.parse_args()
    root = args.root.resolve(strict=True)
    explicit = args.scoped_config.resolve(strict=True) if args.scoped_config else None
    os.chdir(root)
    sys.path.insert(0, str(root))
    run(root, explicit, args.check_only)


if __name__ == "__main__":
    main()
