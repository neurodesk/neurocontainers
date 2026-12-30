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

from tools.v2_registry import resolve_sif


WORKFLOW = "neurodesk/neurocontainers/.github/workflows/promote-container-candidate.yml@refs/heads/main"
IDENTITY = "https://github.com/" + WORKFLOW
ISSUER = "https://token.actions.githubusercontent.com"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def verification_arguments() -> list[str]:
    return ["--certificate-identity", IDENTITY, "--certificate-oidc-issuer", ISSUER]


def run(*arguments: str, cwd: Path | None = None) -> None:
    subprocess.run(["cosign", *arguments], check=True, cwd=cwd)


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
    if not re.fullmatch(r"ghcr\.io/[^@]+@sha256:[0-9a-f]{64}", image):
        raise ValueError("Signing requires an immutable GHCR image digest")
    filename = manifest["sif"]
    if not isinstance(filename, str) or Path(filename).name != filename:
        raise ValueError("SIF must be a basename inside the verified candidate")
    sif = candidate / filename
    sif_sha256 = sha256(sif)
    if sif_sha256 != manifest["sif_sha256"]:
        raise ValueError("SIF differs from the verified candidate")
    resolved = resolve_sif(image)
    if resolved.layer_digest != "sha256:" + manifest["sif_sha256"]:
        raise ValueError("Published SIF differs from the verified candidate")
    results = candidate / "test-results.json"
    if not results.is_file():
        raise ValueError("Candidate test results are required for the signed statement")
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
    sif_reference = resolved.pull_uri.removeprefix("oras://")
    for reference in (image, sif_reference):
        run("sign", "--yes", reference)
        run("verify", *verification_arguments(), reference)
    sif_bundle = candidate / (filename + ".sigstore.json")
    statement_bundle = candidate / (filename + ".promotion.sigstore.json")
    sign_blob(sif, sif_bundle)
    # Cosign verify-blob loads a blob file fully into memory, which fails for
    # multi-gigabyte SIFs. Verify the digest already hashed from the SIF file.
    verify_blob(f"sha256:{sif_sha256}", sif_bundle)
    sign_blob(statement, statement_bundle)
    verify_blob(str(statement.resolve()), statement_bundle)
    return [sif_bundle, statement, statement_bundle]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--manifests", type=Path, required=True)
    parser.add_argument("--merge-sha", required=True)
    parser.add_argument("--image", required=True)
    args = parser.parse_args()
    manifests = json.loads(args.manifests.read_text())
    if not isinstance(manifests, list) or len(manifests) != 1:
        raise ValueError("Signing expects exactly one verified candidate")
    paths = sign(args.candidate, manifests[0], args.merge_sha, args.image)
    print(json.dumps([str(path) for path in paths]))


if __name__ == "__main__":
    main()
