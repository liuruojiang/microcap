"""Select verified local inputs for the receiver's unchanged formal gates."""
import argparse
import csv
import hashlib
import json
import os
import re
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
    proxy = read_json(proxy_path) if proxy_path.is_file() else {}
    if (proxy.get("scoped_metadata_adoption") is None
            and not (root/".microcap_index_cache/scoped_native_consumer.json").exists()):
        return None

    from scripts.scoped_native_consumer import ACTIVE
    from scripts.scoped_source_consumer import bound, sha
    from scripts.st_history_scope import resolve_archive_reference

    proxy_path = bound(root, "outputs/" + BASE_FILES["proxy_meta"])
    proxy = read_json(proxy_path) if proxy_path.is_file() else {}
    active = bound(root, ACTIVE)
    binding = proxy.get("scoped_metadata_adoption")
    if binding is None and not active.exists():
        return None
    raw = active.read_bytes() if active.is_file() else None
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


def registered_config(root, target, adoption):
    from scripts.scoped_source_consumer import bound

    directory = bound(root, IMPORTS)
    matches = []
    registered = False
    if directory.is_dir():
        for entry in sorted(directory.iterdir()):
            if not re.fullmatch(r"[0-9a-f]{64}", entry.name):
                continue
            prefix = f"{IMPORTS}/{entry.name}/"
            config = bound(root, prefix + "consumer-config.json")
            if config.is_file():
                registered = True
            elif adoption is None:
                continue
            if read_json(bound(root, prefix + "receipt.json"))["target"] == target:
                matches.append((entry.name, config))
    if not matches and adoption is None and not registered:
        return None
    if len(matches) > 1:
        raise ValueError(f"Multiple scoped preparations for {target}; reconcile and select --scoped-config")
    if not matches or not matches[0][1].is_file():
        raise ValueError(f"No registered verified scoped preparation for {target}")
    digest, path = matches[0]
    raw = path.read_bytes()
    if json.loads(raw).get("bundle_sha256") != digest:
        raise ValueError("Registered configuration changed bundle identity")
    return raw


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
        raw = explicit.read_bytes() if explicit is not None else None
        directory = root/IMPORTS
        registered = (directory.is_dir() and any(
            entry.is_dir() and re.fullmatch(r"[0-9a-f]{64}", entry.name)
            and (entry/"consumer-config.json").is_file()
            for entry in directory.iterdir()))
        if raw is None and (adoption is not None or registered):
            target = top100_delivery.independent_target(root)
            raw = registered_config(root, target, adoption)
        elif raw is not None:
            target = top100_delivery.independent_target(root)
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
