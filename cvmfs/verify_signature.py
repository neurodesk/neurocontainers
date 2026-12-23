#!/usr/bin/env python3
"""Verify Cosign OIDC signatures and promotion attestations for NeuroContainers SIFs.

Verifies the signature sidecar triad produced by ``tools/sign_promotion.py``:
- ``<name>.simg.sigstore.json`` (Sigstore bundle over the SIF blob)
- ``<name>.simg.promotion.json`` (in-toto Statement v1 binding SIF SHA-256 and merge SHA)
- ``<name>.simg.promotion.sigstore.json`` (Sigstore bundle over the promotion statement)
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cvmfs import mirror_signature_sidecars as mirror  # noqa: E402
from cvmfs.check_publication import PublicationUnavailable  # noqa: E402

PROMOTION_WORKFLOW = (
    "neurodesk/neurocontainers/"
    ".github/workflows/promote-container-candidate.yml@refs/heads/main"
)
PROMOTION_IDENTITY = "https://github.com/" + PROMOTION_WORKFLOW
PROMOTION_ISSUER = "https://token.actions.githubusercontent.com"
STATEMENT_TYPE = "https://in-toto.io/Statement/v1"
PREDICATE_TYPE = "https://neurodesk.org/attestations/promotion/v1"

_RELEASE_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.+-]{0,254}$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_COMMIT_SHA_RE = re.compile(r"^[0-9a-f]{40}$")


class SignatureVerificationError(ValueError):
    """Raised when a release or SIF fails cryptographic or structural verification."""


def validate_release_name(name: str) -> str:
    if (
        not isinstance(name, str)
        or not _RELEASE_NAME_RE.fullmatch(name)
        or ".." in name
    ):
        raise SignatureVerificationError(f"Invalid container release name: {name!r}")
    return name


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _load_local_sidecars(name: str, sidecar_dir: Path) -> dict[str, bytes | None]:
    if sidecar_dir.is_symlink() or not sidecar_dir.is_dir():
        raise SignatureVerificationError(f"Invalid sidecar directory: {sidecar_dir}")
    files: dict[str, bytes | None] = {}
    for suffix in mirror.SUFFIXES:
        filename = f"{name}.simg{suffix}"
        path = sidecar_dir / filename
        if path.is_symlink():
            raise SignatureVerificationError(f"Sidecar is a symbolic link: {path}")
        if not path.exists():
            files[filename] = None
            continue
        if not path.is_file():
            raise SignatureVerificationError(f"Sidecar is not a regular file: {path}")
        with path.open("rb") as stream:
            content = stream.read(mirror.MAX_SIDECAR_BYTES + 1)
        files[filename] = mirror.validate(content, str(path))
    return files


def _load_sidecars(
    name: str,
    *,
    source: str | None = None,
    bucket: str | None = None,
    sidecar_dir: Path | None = None,
) -> dict[str, bytes | None]:
    if sidecar_dir is not None:
        return _load_local_sidecars(name, sidecar_dir)
    if source is not None:
        return mirror.download_set(name, source, bucket or "neurocontainers")
    return mirror.download_set(name, None, bucket or "neurocontainers")


def validate_promotion_statement(
    content: bytes,
    expected_filename: str,
    *,
    expected_sha256: str | None = None,
    expected_identity: str = PROMOTION_IDENTITY,
) -> tuple[dict[str, Any], str]:
    mirror.validate(content, expected_filename + ".promotion.json")
    statement = json.loads(content)
    if statement.get("_type") != STATEMENT_TYPE:
        raise SignatureVerificationError(
            f"Unexpected statement _type: {statement.get('_type')!r}"
        )
    if statement.get("predicateType") != PREDICATE_TYPE:
        raise SignatureVerificationError(
            f"Unexpected statement predicateType: {statement.get('predicateType')!r}"
        )

    subjects = statement.get("subject")
    if not isinstance(subjects, list) or not subjects:
        raise SignatureVerificationError("Promotion statement has no subjects")

    matched_digests: list[str] = []
    for entry in subjects:
        if not isinstance(entry, dict):
            continue
        if entry.get("name") != expected_filename:
            continue
        digest_map = entry.get("digest")
        if not isinstance(digest_map, dict):
            raise SignatureVerificationError(
                f"Subject {expected_filename!r} is missing digest mapping"
            )
        digest_value = digest_map.get("sha256")
        if not isinstance(digest_value, str) or not _SHA256_RE.fullmatch(digest_value):
            raise SignatureVerificationError(
                f"Subject {expected_filename!r} has invalid sha256 digest: {digest_value!r}"
            )
        matched_digests.append(digest_value)

    if not matched_digests:
        raise SignatureVerificationError(
            f"Promotion statement does not list subject {expected_filename!r}"
        )
    if len(set(matched_digests)) != 1:
        raise SignatureVerificationError(
            f"Promotion statement has conflicting digests for {expected_filename!r}"
        )
    subject_sha256 = matched_digests[0]

    if expected_sha256 is not None:
        if not hmac.compare_digest(subject_sha256, expected_sha256):
            raise SignatureVerificationError(
                f"SIF SHA-256 mismatch for {expected_filename}: "
                f"computed {expected_sha256}, attested {subject_sha256}"
            )

    predicate = statement.get("predicate")
    if not isinstance(predicate, dict):
        raise SignatureVerificationError(
            "Promotion statement predicate is not an object"
        )
    if predicate.get("workflow_identity") != expected_identity:
        raise SignatureVerificationError(
            f"Untrusted promotion workflow_identity: {predicate.get('workflow_identity')!r}"
        )
    merge_sha = predicate.get("merge_sha")
    if not isinstance(merge_sha, str) or not _COMMIT_SHA_RE.fullmatch(merge_sha):
        raise SignatureVerificationError(f"Invalid promotion merge_sha: {merge_sha!r}")

    return statement, subject_sha256


def run_cosign_verify_blob(
    blob: str,
    bundle: Path,
    *,
    identity: str = PROMOTION_IDENTITY,
    issuer: str = PROMOTION_ISSUER,
    cosign_bin: str = "cosign",
) -> None:
    """Verify a bundle against an absolute file path or ``sha256:<hex>`` digest.

    Cosign first tries to open a digest as a file in its working directory, so
    ``bundle`` must be in a private directory.
    """
    cosign = shutil.which(cosign_bin)
    if cosign is None:
        raise SignatureVerificationError(
            f"Required verifier binary not found: {cosign_bin}"
        )
    try:
        result = subprocess.run(
            [
                os.path.abspath(cosign),
                "verify-blob",
                "--certificate-identity",
                identity,
                "--certificate-oidc-issuer",
                issuer,
                "--bundle",
                str(bundle.resolve()),
                blob,
            ],
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
            cwd=bundle.parent,
        )
    except subprocess.TimeoutExpired as error:
        raise SignatureVerificationError(
            f"cosign verify-blob timed out for {bundle.name}"
        ) from error

    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        raise SignatureVerificationError(
            f"cosign verify-blob failed for {bundle.name}: {detail or f'exit {result.returncode}'}"
        )


def _check_sidecar_presence(
    name: str, files: dict[str, bytes | None], *, allow_unsigned: bool
) -> bool:
    """Return True if all sidecars are present, False if cleanly unsigned and allowed."""
    present = sum(value is not None for value in files.values())
    if present == 0:
        if allow_unsigned:
            return False
        raise SignatureVerificationError(f"Release is unsigned: {name}")
    if present != len(mirror.SUFFIXES):
        raise SignatureVerificationError(f"Incomplete signature sidecar set: {name}")
    return True


def verify_release(
    name: str,
    *,
    source: str | None = None,
    bucket: str | None = None,
    sidecar_dir: Path | None = None,
    allow_unsigned: bool = False,
    cosign_bin: str = "cosign",
) -> dict[str, Any]:
    """Verify a release's signed promotion attestation before downloading/unpacking."""
    validate_release_name(name)
    files = _load_sidecars(name, source=source, bucket=bucket, sidecar_dir=sidecar_dir)
    if not _check_sidecar_presence(name, files, allow_unsigned=allow_unsigned):
        return {"name": name, "status": "unsigned"}

    sif_name = f"{name}.simg"
    statement_name = f"{sif_name}.promotion.json"
    statement_bundle_name = f"{sif_name}.promotion.sigstore.json"
    sif_bundle_name = f"{sif_name}.sigstore.json"

    statement_bytes = files[statement_name]
    statement_bundle_bytes = files[statement_bundle_name]
    sif_bundle_bytes = files[sif_bundle_name]
    assert statement_bytes is not None
    assert statement_bundle_bytes is not None
    assert sif_bundle_bytes is not None

    mirror.validate(sif_bundle_bytes, sif_bundle_name)
    mirror.validate(statement_bundle_bytes, statement_bundle_name)
    statement, subject_sha256 = validate_promotion_statement(statement_bytes, sif_name)

    with tempfile.TemporaryDirectory(prefix="cvmfs-verify-") as tmp:
        tmp_dir = Path(tmp)
        statement_path = tmp_dir / statement_name
        statement_bundle_path = tmp_dir / statement_bundle_name
        statement_path.write_bytes(statement_bytes)
        statement_bundle_path.write_bytes(statement_bundle_bytes)
        run_cosign_verify_blob(
            str(statement_path), statement_bundle_path, cosign_bin=cosign_bin
        )

    return {
        "name": name,
        "status": "verified",
        "sif_sha256": subject_sha256,
        "merge_sha": statement["predicate"]["merge_sha"],
    }


def verify_sif(
    sif_path: Path,
    *,
    source: str | None = None,
    bucket: str | None = None,
    sidecar_dir: Path | None = None,
    allow_unsigned: bool = False,
    cosign_bin: str = "cosign",
) -> dict[str, Any]:
    """Cryptographically verify a local .simg file against both Sigstore bundles."""
    if sif_path.is_symlink():
        raise SignatureVerificationError(f"SIF path is a symbolic link: {sif_path}")
    if not sif_path.is_file():
        raise SignatureVerificationError(f"SIF file not found: {sif_path}")
    if not sif_path.name.endswith(".simg"):
        raise SignatureVerificationError(f"Expected a .simg file: {sif_path.name}")

    name = validate_release_name(sif_path.name.removesuffix(".simg"))
    effective_sidecar_dir = (
        sidecar_dir
        if sidecar_dir is not None
        else (sif_path.parent if source is None and bucket is None else None)
    )
    files = _load_sidecars(
        name, source=source, bucket=bucket, sidecar_dir=effective_sidecar_dir
    )
    if not _check_sidecar_presence(name, files, allow_unsigned=allow_unsigned):
        return {"name": name, "sif": sif_path.name, "status": "unsigned"}

    sif_name = sif_path.name
    sif_bundle_name = f"{sif_name}.sigstore.json"
    statement_name = f"{sif_name}.promotion.json"
    statement_bundle_name = f"{sif_name}.promotion.sigstore.json"

    sif_bundle_bytes = files[sif_bundle_name]
    statement_bytes = files[statement_name]
    statement_bundle_bytes = files[statement_bundle_name]
    assert sif_bundle_bytes is not None
    assert statement_bytes is not None
    assert statement_bundle_bytes is not None

    actual_sha256 = sha256_file(sif_path)
    mirror.validate(sif_bundle_bytes, sif_bundle_name)
    mirror.validate(statement_bundle_bytes, statement_bundle_name)
    statement, _ = validate_promotion_statement(
        statement_bytes, sif_name, expected_sha256=actual_sha256
    )

    with tempfile.TemporaryDirectory(prefix="cvmfs-verify-") as tmp:
        tmp_dir = Path(tmp)
        sif_bundle_path = tmp_dir / sif_bundle_name
        statement_path = tmp_dir / statement_name
        statement_bundle_path = tmp_dir / statement_bundle_name
        sif_bundle_path.write_bytes(sif_bundle_bytes)
        statement_path.write_bytes(statement_bytes)
        statement_bundle_path.write_bytes(statement_bundle_bytes)

        # Cosign loads a blob file fully into memory, which fails for SIFs of
        # several gigabytes. The signature covers this digest.
        run_cosign_verify_blob(
            f"sha256:{actual_sha256}", sif_bundle_path, cosign_bin=cosign_bin
        )
        run_cosign_verify_blob(
            str(statement_path), statement_bundle_path, cosign_bin=cosign_bin
        )

    return {
        "name": name,
        "sif": sif_name,
        "status": "verified",
        "sif_sha256": actual_sha256,
        "merge_sha": statement["predicate"]["merge_sha"],
    }


def _add_common_args(subparser: argparse.ArgumentParser) -> None:
    subparser.add_argument(
        "--sidecar-dir",
        type=Path,
        help="Local directory containing .sigstore.json / .promotion.json sidecars",
    )
    subparser.add_argument(
        "--source",
        help="HTTPS base URL hosting sidecars (returns 404 for absent keys)",
    )
    subparser.add_argument(
        "--bucket",
        help="S3 bucket hosting sidecars (uses aws s3api)",
    )
    subparser.add_argument(
        "--allow-unsigned",
        action="store_true",
        help="Allow legacy releases that have zero signature sidecars (partial sets still fail)",
    )
    subparser.add_argument(
        "--cosign-bin",
        default="cosign",
        help="Path to cosign executable (default: cosign)",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="mode", required=True)

    release_parser = subparsers.add_parser(
        "verify-release",
        help="Verify a release's signed promotion attestation before unpacking",
    )
    release_parser.add_argument(
        "--name",
        required=True,
        help="Container release identifier (e.g. fsl_6.0.7_20260101)",
    )
    _add_common_args(release_parser)

    sif_parser = subparsers.add_parser(
        "verify-sif",
        help="Cryptographically verify a local .simg file and its promotion attestation",
    )
    sif_parser.add_argument(
        "--sif",
        type=Path,
        required=True,
        help="Path to local .simg container file",
    )
    _add_common_args(sif_parser)

    args = parser.parse_args(argv)
    try:
        if args.mode == "verify-release":
            report = verify_release(
                args.name,
                source=args.source,
                bucket=args.bucket,
                sidecar_dir=args.sidecar_dir,
                allow_unsigned=args.allow_unsigned,
                cosign_bin=args.cosign_bin,
            )
        else:
            report = verify_sif(
                args.sif,
                source=args.source,
                bucket=args.bucket,
                sidecar_dir=args.sidecar_dir,
                allow_unsigned=args.allow_unsigned,
                cosign_bin=args.cosign_bin,
            )
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        subprocess.SubprocessError,
        PublicationUnavailable,
    ) as error:
        print(f"[ERROR] Signature verification failed: {error}", file=sys.stderr)
        return 2

    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
