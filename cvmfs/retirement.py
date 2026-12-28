"""Shared notices for retired module versions and exact container builds."""

from __future__ import annotations

import argparse
from functools import lru_cache
from pathlib import Path
import re
import shlex
import stat
import sys

WRAPPER_HEADER = b"#!/usr/bin/env bash\n# neurodesk-retired-v1\n"
# These exact tags are missing on Docker Hub. Keep the advertised original
# SIF in object storage when neither registry carries the build.
GHCR_BUILDS = frozenset(
    {
        "afni_26.3.12:20261119",
        "brainvisa_6.0.36:20260613",
        "qsmxt_9.16.0:20260907",
        "spinalcordtoolbox_gpu_7.3.3:20260904",
    }
)
RETIRED_S3_FILES = frozenset({"aslprep_0.7.2_20240917.simg"})

REASONS = {
    "superseded": "A newer release superseded this build.",
    "broken-wrappers": "This build generated incorrect command wrappers.",
    "no-commands": "This build provided no command wrappers.",
}


@lru_cache(maxsize=1)
def reasons() -> dict[str, str]:
    result = {}
    for line in (
        Path(__file__).with_name("retirement_reasons.txt").read_text().splitlines()
    ):
        if not line.strip() or line.startswith("#"):
            continue
        ref, reason = line.split()
        if ref in result or reason not in REASONS:
            raise ValueError(f"Invalid retirement record: {line}")
        result[ref] = REASONS[reason]
    return result


def notice(image: str) -> str:
    if not re.fullmatch(
        r"[a-zA-Z0-9][a-zA-Z0-9_.-]*_[a-zA-Z0-9][a-zA-Z0-9_.-]*", image
    ):
        raise ValueError(f"Invalid container name: {image}")
    name, tag = image.rsplit("_", 1)
    ref = f"{name}:{tag}"
    reason = reasons().get(ref)
    message = f"Neurodesk retired {ref} from CVMFS."
    if reason:
        message += f" {reason}"
    message += " Use a supported version if possible.\n"
    if f"{image}.simg" in RETIRED_S3_FILES:
        return (
            message
            + "For reproducibility, download the original Apptainer image from\n"
            f"https://neurocontainers.s3.us-east-2.amazonaws.com/{image}.simg"
        )
    if ref in GHCR_BUILDS:
        return (
            message
            + "For reproducibility, download this build from GitHub Container Registry with\n"
            f"apptainer pull docker://ghcr.io/neurodesk/{ref}"
        )
    return (
        message
        + "For reproducibility, try downloading this build from Docker Hub with\n"
        f"apptainer pull docker://vnmd/{ref}"
    )


def wrapper(image: str) -> bytes:
    quoted = shlex.quote(notice(image))
    return WRAPPER_HEADER + f"printf '%s\\n' {quoted} >&2\nexit 1\n".encode()


def update_wrappers(directory: Path, *, check: bool) -> int:
    """Check all commands in one process, including previously disabled wrappers."""
    if directory.is_symlink():
        raise ValueError(f"Unexpected container symlink: {directory}")
    expected = wrapper(directory.name)
    count = 0
    for name in (directory / "commands.txt").read_text().split("\n"):
        if not name or name in {".", ".."} or "/" in name or name.startswith("-"):
            continue
        path = directory / name
        try:
            mode = path.lstat().st_mode
        except FileNotFoundError:
            continue
        if not stat.S_ISREG(mode) or not mode & 0o111:
            continue
        with path.open("rb") as stream:
            if stream.read(len(expected) + 1) == expected:
                continue
        if not check:
            # The publisher owns the transaction. Preserve executable permissions.
            path.write_bytes(expected)
        count += 1
    return count


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Refresh retired CVMFS command wrappers."
    )
    parser.add_argument("--check", action="store_true")
    parser.add_argument("directories", type=Path, nargs="+")
    args = parser.parse_args()
    try:
        count = sum(
            update_wrappers(path, check=args.check) for path in args.directories
        )
    except (OSError, ValueError) as error:
        print(f"[ERROR] Cannot update retired wrappers: {error}", file=sys.stderr)
        return 2
    print(
        f"[INFO] Retired command wrappers {'to update' if args.check else 'updated'}: {count}"
    )
    return int(args.check and count > 0)


if __name__ == "__main__":
    sys.exit(main())
