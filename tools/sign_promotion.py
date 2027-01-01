"""Sign accepted candidate bytes without claiming trusted-build provenance."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from builder.image_fingerprint import (
    PROMOTION_RETRY_ATTEMPTS,
    retry_transient,
)
from tools.v2_registry import resolve_sif_with_retry


WORKFLOW = "neurodesk/neurocontainers/.github/workflows/promote-container-candidate.yml@refs/heads/main"
IDENTITY = "https://github.com/" + WORKFLOW
ISSUER = "https://token.actions.githubusercontent.com"

IMMUTABLE_GHCR_REFERENCE = re.compile(r"ghcr\.io/[^@]+@sha256:[0-9a-f]{64}")

_REGISTRY_COSIGN_COMMANDS = frozenset({"sign", "attach", "verify"})
_TRANSIENT_COSIGN_PATTERNS = (
    "manifest_blob_unknown",
    "blob_unknown",
    "manifest_unknown",
    "unexpected status code 404",
    "404 not found",
    "status code 408",
    "status code 429",
    "status code 500",
    "status code 502",
    "status code 503",
    "status code 504",
    "429 too many requests",
    "too_many_requests",
    "toomanyrequests",
    "500 internal server error",
    "502 bad gateway",
    "503 service unavailable",
    "504 gateway timeout",
    "i/o timeout",
    "client.timeout",
    "context deadline exceeded",
    "timed out",
    "tls handshake timeout",
    "connection reset",
    "connection refused",
    "broken pipe",
    "unexpected eof",
    "temporary failure in name resolution",
    "server misbehaving",
)
_TRANSIENT_VERIFY_PATTERNS = (
    "no signatures found",
    "no valid bundles exist in registry",
)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def verification_arguments() -> list[str]:
    return ["--certificate-identity", IDENTITY, "--certificate-oidc-issuer", ISSUER]


def _is_transient_cosign_failure(command: str, stderr: str) -> bool:
    lowered = stderr.lower()
    if not lowered.strip():
        return False
    if any(pattern in lowered for pattern in _TRANSIENT_COSIGN_PATTERNS):
        return True
    if command == "verify" and any(
        pattern in lowered for pattern in _TRANSIENT_VERIFY_PATTERNS
    ):
        return True
    return False


def _invoke_cosign(*arguments: str, cwd: Path | None = None) -> None:
    cmd = ["cosign", *arguments]
    result = subprocess.run(
        cmd,
        check=False,
        cwd=cwd,
        stdout=sys.stderr,
        stderr=subprocess.PIPE,
        text=True,
    )
    stderr = result.stderr or ""
    if stderr:
        sys.stderr.write(stderr)
        sys.stderr.flush()
    if result.returncode != 0:
        raise subprocess.CalledProcessError(result.returncode, cmd, stderr=stderr)


def _has_valid_bundle(bundle: Path) -> bool:
    if not bundle.is_file():
        return False
    try:
        parsed = json.loads(bundle.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        bundle.unlink(missing_ok=True)
        return False
    if (
        not isinstance(parsed, dict)
        or not isinstance(parsed.get("mediaType"), str)
        or "verificationMaterial" not in parsed
        or not ("dsseEnvelope" in parsed or "messageSignature" in parsed)
    ):
        bundle.unlink(missing_ok=True)
        return False
    return True


def run(*arguments: str, cwd: Path | None = None) -> None:
    """Run Cosign, retrying registry-backed commands on transient GHCR lag.

    Newly pushed GHCR manifests and signature referrers can transiently fail
    with MANIFEST_BLOB_UNKNOWN, 404 Not Found, "no signatures found", or
    "no valid bundles exist in registry" before registry storage and referrers
    indexes converge. Permanent identity, certificate, permission,
    configuration, and local verify-blob failures fail immediately without
    retries.
    """
    command = arguments[0] if arguments else ""
    cmd = ["cosign", *arguments]
    if command not in _REGISTRY_COSIGN_COMMANDS:
        subprocess.run(cmd, check=True, cwd=cwd)
        return

    target = arguments[-1] if arguments else ""
    description = f"Cosign {command} for {target}".strip()
    retry_transient(
        lambda: _invoke_cosign(*arguments, cwd=cwd),
        retryable=(subprocess.CalledProcessError,),
        attempts=PROMOTION_RETRY_ATTEMPTS,
        description=description,
        should_retry=lambda error: _is_transient_cosign_failure(
            command, error.stderr or ""
        ),
    )


def sign_reference(reference: str) -> None:
    """Sign an immutable GHCR digest once, retrying publication of the same bundle.

    Attempt 1 runs ``cosign sign --yes --bundle <path>``, which writes the
    Sigstore bundle before uploading. If upload fails transiently (e.g. GHCR
    MANIFEST_BLOB_UNKNOWN), subsequent attempts reuse that exact bundle via
    ``cosign attach signature --payload <path>`` (Cosign v3 detects the v0.3
    Sigstore bundle and uses the same referrer writer as ``cosign sign``) so
    retries do not mint duplicate Fulcio certificates or Rekor entries. If
    signing fails before writing a valid bundle (e.g. transient HEAD 404),
    signing itself is retried.
    """
    if not IMMUTABLE_GHCR_REFERENCE.fullmatch(reference):
        raise ValueError("Signing requires an immutable GHCR image digest")
    with tempfile.TemporaryDirectory(prefix="cosign-bundle-") as tmp:
        bundle = Path(tmp) / "bundle.sigstore.json"

        def _attempt() -> None:
            if _has_valid_bundle(bundle):
                _invoke_cosign(
                    "attach", "signature", "--payload", str(bundle), reference
                )
            else:
                _invoke_cosign("sign", "--yes", "--bundle", str(bundle), reference)

        retry_transient(
            _attempt,
            retryable=(subprocess.CalledProcessError,),
            attempts=PROMOTION_RETRY_ATTEMPTS,
            description=f"Cosign sign for {reference}",
            should_retry=lambda error: _is_transient_cosign_failure(
                "sign", error.stderr or ""
            ),
        )


def verify_reference(reference: str) -> None:
    """Verify an immutable GHCR digest against the official promotion workflow."""
    if not IMMUTABLE_GHCR_REFERENCE.fullmatch(reference):
        raise ValueError("Verification requires an immutable GHCR digest")
    run("verify", *verification_arguments(), reference)


def sign_blob(artifact: Path, bundle: Path) -> None:
    """Sign a blob with streaming sigstore-python instead of cosign sign-blob.

    Cosign sign-blob reads the entire payload into memory (sigstore/cosign#5226),
    which OOM-kills runners on multi-gigabyte SIF images.
    """
    if not os.environ.get("SIGSTORE_IDENTITY_TOKEN") and not (
        os.environ.get("ACTIONS_ID_TOKEN_REQUEST_URL")
        and os.environ.get("ACTIONS_ID_TOKEN_REQUEST_TOKEN")
    ):
        raise RuntimeError(
            "Ambient GitHub Actions OIDC credentials are required for blob signing"
        )
    subprocess.run(
        [
            sys.executable,
            "-m",
            "sigstore",
            "sign",
            "--overwrite",
            "--bundle",
            str(bundle.resolve()),
            str(artifact.resolve()),
        ],
        check=True,
        stdin=subprocess.DEVNULL,
        stdout=sys.stderr,
    )


def verify_blob(blob: str, bundle: Path) -> None:
    """Verify a Sigstore bundle against an absolute path or ``sha256:<hex>`` digest.

    Cosign first tries to open a digest argument as a file in its working
    directory, so run from an empty private directory.
    """
    with tempfile.TemporaryDirectory(prefix="cosign-verify-") as tmp:
        run(
            "verify-blob",
            *verification_arguments(),
            "--bundle",
            str(bundle.resolve()),
            blob,
            cwd=Path(tmp),
        )


def sign(candidate: Path, manifest: dict, merge_sha: str, image: str) -> list[Path]:
    if (
        os.environ.get("GITHUB_WORKFLOW_REF") != WORKFLOW
        or os.environ.get("GITHUB_REF") != "refs/heads/main"
    ):
        raise ValueError("Signing requires the official main-branch promotion workflow")
    if not re.fullmatch(r"[0-9a-f]{40}", merge_sha):
        raise ValueError("Merge commit must be a full SHA")
    if not IMMUTABLE_GHCR_REFERENCE.fullmatch(image):
        raise ValueError("Signing requires an immutable GHCR image digest")
    filename = manifest["sif"]
    if not isinstance(filename, str) or Path(filename).name != filename:
        raise ValueError("SIF must be a basename inside the verified candidate")
    sif = candidate / filename
    sif_sha256 = sha256(sif)
    if sif_sha256 != manifest["sif_sha256"]:
        raise ValueError("SIF differs from the verified candidate")
    resolved = resolve_sif_with_retry(image)
    if resolved.layer_digest != "sha256:" + manifest["sif_sha256"]:
        raise ValueError("Published SIF differs from the verified candidate")
    results = candidate / "test-results.json"
    if not results.is_file():
        raise ValueError("Candidate test results are required for the signed statement")
    sif_reference = resolved.pull_uri.removeprefix("oras://")
    for reference in (image, sif_reference):
        sign_reference(reference)
        verify_reference(reference)
    statement = candidate / (filename + ".promotion.json")
    statement.write_text(
        json.dumps(
            {
                "_type": "https://in-toto.io/Statement/v1",
                "subject": [
                    {
                        "name": image.split("@")[0],
                        "digest": {
                            "sha256": resolved.subject_digest.removeprefix("sha256:")
                        },
                    },
                    {"name": filename, "digest": {"sha256": manifest["sif_sha256"]}},
                ],
                "predicateType": "https://neurodesk.org/attestations/promotion/v1",
                "predicate": {
                    "acceptance": "Merged recipe PR and successful candidate workflow accepted for publication",
                    "build_provenance": "Candidate supplied by the PR workflow; not a trusted-build attestation",
                    "merge_sha": merge_sha,
                    "candidate": manifest,
                    "test_results_sha256": sha256(results),
                    "workflow_identity": IDENTITY,
                },
            },
            sort_keys=True,
            indent=2,
        )
        + "\n"
    )
    sif_bundle = candidate / (filename + ".sigstore.json")
    statement_bundle = candidate / (filename + ".promotion.sigstore.json")
    sign_blob(sif, sif_bundle)
    # Cosign verify-blob loads a blob file fully into memory, which fails for
    # multi-gigabyte SIFs. Verify the digest already hashed from the SIF file.
    verify_blob(f"sha256:{sif_sha256}", sif_bundle)
    sign_blob(statement, statement_bundle)
    verify_blob(str(statement.resolve()), statement_bundle)
    return [sif_bundle, statement, statement_bundle]


def main(argv: list[str] | None = None) -> None:
    args_list = sys.argv[1:] if argv is None else argv
    if args_list and args_list[0] == "verify":
        parser = argparse.ArgumentParser(
            prog="sign_promotion verify",
            description="Verify immutable GHCR promotion signatures with Cosign.",
        )
        parser.add_argument("references", nargs="+")
        args = parser.parse_args(args_list[1:])
        for reference in args.references:
            verify_reference(reference)
        return

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--manifests", type=Path, required=True)
    parser.add_argument("--merge-sha", required=True)
    parser.add_argument("--image", required=True)
    args = parser.parse_args(args_list)
    manifests = json.loads(args.manifests.read_text())
    if not isinstance(manifests, list) or len(manifests) != 1:
        raise ValueError("Signing expects exactly one verified candidate")
    paths = sign(args.candidate, manifests[0], args.merge_sha, args.image)
    print(json.dumps([str(path) for path in paths]))


if __name__ == "__main__":
    main()
