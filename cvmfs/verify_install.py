#!/usr/bin/env python3
"""Stage, verify and record SIF evidence for a Stratum 0 installation."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cvmfs import mirror_signature_sidecars as mirror  # noqa: E402
from cvmfs.check_publication import PublicationUnavailable, inventory_ids  # noqa: E402
from cvmfs.verify_signature import (  # noqa: E402
    sha256_file,
    validate_release_name,
    verify_release,
    verify_sif,
)

RECEIPT = "sif-verification.json"


def legacy_policy(path: Path | None) -> dict[str, str | None]:
    """A bare ID preserves an existing install only. A download needs a digest."""
    policy = {}
    if path is not None:
        for line in path.read_text().splitlines():
            fields = line.partition("#")[0].split()
            if not fields:
                continue
            name = validate_release_name(fields[0])
            if name in policy or len(fields) > 2:
                raise ValueError(f"Invalid legacy entry: {line}")
            digest = fields[1] if len(fields) == 2 else None
            if digest is not None and not re.fullmatch("[0-9a-f]{64}", digest):
                raise ValueError(f"Invalid legacy SIF digest for {name}")
            policy[name] = digest
    return policy


def sidecar_hashes(directory: Path, name: str) -> dict[str, str]:
    if directory.is_symlink():
        raise ValueError(f"Symlinked sidecar directory: {directory}")
    hashes = {}
    for suffix in mirror.SUFFIXES:
        path = directory / f"{name}.simg{suffix}"
        if (
            path.is_symlink()
            or not path.is_file()
            or path.stat().st_size > mirror.MAX_SIDECAR_BYTES
        ):
            raise ValueError(f"Missing or unsafe sidecar: {path}")
        hashes[path.name] = sha256_file(path)
    return hashes


def accepted_install(directory: Path, policy: dict[str, str | None]) -> bool:
    """Recognize committed verification records, never mirror-only evidence."""
    name = directory.name
    receipt = directory / RECEIPT
    sandbox = directory / f"{name}.simg"
    if (
        directory.is_symlink()
        or receipt.is_symlink()
        or sandbox.is_symlink()
        or not sandbox.is_dir()
    ):
        return False
    if not receipt.exists():
        return (
            name in policy
            and policy[name] is None
            and not (directory / "signatures").exists()
        )
    try:
        record = json.loads(receipt.read_text())
        if not isinstance(record, dict) or record.get("name") != name:
            return False
        if not re.fullmatch("[0-9a-f]{64}", str(record.get("sif_sha256", ""))):
            return False
        if record.get("status") == "legacy-pinned":
            return bool(policy.get(name)) and policy[name] == record.get("sif_sha256")
        return (
            record.get("status") == "verified"
            and record.get("sif") == sandbox.name
            and re.fullmatch("[0-9a-f]{40}", str(record.get("merge_sha", "")))
            is not None
            and record.get("sidecars") == sidecar_hashes(directory / "signatures", name)
        )
    except (OSError, ValueError):
        return False


def stage(name: str, directory: Path, policy: dict[str, str | None]) -> None:
    directory.mkdir(mode=0o700)
    if name in policy:
        if not policy[name]:
            raise ValueError(f"Existing-only legacy entry cannot be downloaded: {name}")
        (directory / "legacy.sha256").write_text(str(policy[name]))
        return

    files = mirror.download_set(
        name,
        os.getenv("CVMFS_SIGNATURE_SOURCE"),
        os.getenv("CVMFS_SIGNATURE_BUCKET", "neurocontainers"),
    )
    for filename, content in files.items():
        if content is None:
            raise ValueError(f"Missing required signature sidecar: {filename}")
        (directory / filename).write_bytes(content)
    report = verify_release(name, sidecar_dir=directory)
    statement = json.loads((directory / f"{name}.simg.promotion.json").read_bytes())
    candidate = statement["predicate"]["candidate"]
    if (
        candidate["sif"] != f"{name}.simg"
        or candidate["sif_sha256"] != report["sif_sha256"]
        or f"{candidate['image_name']}_{candidate['build_date']}" != name
    ):
        raise ValueError(f"Signed candidate does not match release: {name}")


def verify_install(
    name: str, sif: Path, directory: Path, policy: dict[str, str | None]
) -> dict:
    if (
        sif != Path.cwd() / f"{name}.simg"
        or sif.parent.name != name
        or sif.is_symlink()
        or not sif.is_file()
    ):
        raise ValueError(f"Unexpected SIF path for {name}: {sif}")

    if name in policy:
        digest = sha256_file(sif)
        if (
            digest != policy[name]
            or digest != (directory / "legacy.sha256").read_text()
        ):
            raise ValueError(f"Legacy SIF digest mismatch: {name}")
        report = {"name": name, "status": "legacy-pinned", "sif_sha256": digest}
    else:
        report = verify_sif(sif, sidecar_dir=directory)
        target = sif.parent / "signatures"
        target.mkdir()
        target.chmod(0o755)
        report["sidecars"] = sidecar_hashes(directory, name)
        for filename in report["sidecars"]:
            path = target / filename
            path.write_bytes((directory / filename).read_bytes())
            path.chmod(0o644)

    receipt = sif.parent / RECEIPT
    with receipt.open("x") as stream:
        json.dump(report, stream, sort_keys=True)
        stream.write("\n")
    receipt.chmod(0o644)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--plan", type=Path, help="Inventory to check for unverified installs"
    )
    parser.add_argument("--containers", type=Path)
    parser.add_argument("--stage", action="store_true")
    parser.add_argument("name", nargs="?")
    parser.add_argument("sif", type=Path, nargs="?")
    args = parser.parse_args()
    try:
        legacy = os.getenv("CVMFS_SIGNATURE_LEGACY")
        policy = legacy_policy(Path(legacy) if legacy else None)
        if args.plan:
            for name in sorted(inventory_ids(args.plan.read_text())):
                directory = args.containers / validate_release_name(name)
                if (directory / "commands.txt").is_file() and not accepted_install(
                    directory, policy
                ):
                    print(name)
        else:
            name = validate_release_name(args.name)
            directory = Path(os.environ["CVMFS_SIGNATURE_STAGE"]) / name
            if args.stage:
                stage(name, directory, policy)
            else:
                if name != os.environ["CVMFS_EXPECTED_RELEASE"]:
                    raise ValueError(f"Unexpected installer release: {name}")
                print(
                    json.dumps(
                        verify_install(name, args.sif, directory, policy),
                        sort_keys=True,
                    )
                )
        return 0
    except (
        OSError,
        ValueError,
        TypeError,
        KeyError,
        PublicationUnavailable,
        subprocess.SubprocessError,
    ) as error:
        print(f"[ERROR] SIF verification failed: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
