import hashlib
import json
from pathlib import Path
import subprocess
import sys

import pytest

from tools import sign_promotion as signing
from tools.v2_registry import SifReference


@pytest.fixture
def candidate(tmp_path, monkeypatch):
    data = b"tested candidate bytes"
    (tmp_path / "demo.simg").write_bytes(data)
    (tmp_path / "test-results.json").write_text('{"passed": 2, "failed": 0}')
    digest = hashlib.sha256(data).hexdigest()
    image = "ghcr.io/neurodesk/demo@sha256:" + "a" * 64
    reference = SifReference(
        image, "sha256:" + "a" * 64, "sha256:" + "b" * 64, "sha256:" + digest
    )
    monkeypatch.setattr(signing, "resolve_sif", lambda image: reference)
    monkeypatch.setenv("GITHUB_WORKFLOW_REF", signing.WORKFLOW)
    monkeypatch.setenv("GITHUB_REF", "refs/heads/main")
    calls = []
    blob_signs = []
    cwds = []

    def fake_run(*args, cwd=None):
        calls.append(args)
        cwds.append(cwd)

    def fake_sign_blob(artifact: Path, bundle: Path):
        blob_signs.append((artifact, bundle))

    monkeypatch.setattr(signing, "run", fake_run)
    monkeypatch.setattr(signing, "sign_blob", fake_sign_blob)
    return (
        tmp_path,
        {"sif": "demo.simg", "sif_sha256": digest, "head_sha": "c" * 40},
        image,
        calls,
        blob_signs,
        cwds,
    )


def test_signs_exact_bytes_and_binds_acceptance_without_claiming_build_provenance(
    candidate,
):
    path, manifest, image, calls, blob_signs, cwds = candidate
    artifacts = signing.sign(path, manifest, "d" * 40, image)
    assert len(artifacts) == 3
    statement = json.loads((path / "demo.simg.promotion.json").read_text())
    assert statement["predicate"]["candidate"]["head_sha"] == "c" * 40
    assert statement["predicate"]["merge_sha"] == "d" * 40
    assert statement["predicate"]["test_results_sha256"] == signing.sha256(
        path / "test-results.json"
    )
    assert statement["subject"][1]["digest"]["sha256"] == manifest["sif_sha256"]
    assert "not a trusted-build" in statement["predicate"]["build_provenance"]
    assert calls[0] == ("sign", "--yes", image)
    # Blob signing must stream via sign_blob instead of cosign sign-blob (OOM on large SIFs).
    assert not any(call[0] == "sign-blob" for call in calls)
    assert blob_signs == [
        (path / "demo.simg", path / "demo.simg.sigstore.json"),
        (
            path / "demo.simg.promotion.json",
            path / "demo.simg.promotion.sigstore.json",
        ),
    ]
    verify_blob_calls = [
        (call, cwd) for call, cwd in zip(calls, cwds) if call[0] == "verify-blob"
    ]
    assert len(verify_blob_calls) == 2
    # SIF verification must pass sha256:<digest> from a private empty directory,
    # never the multi-GB SIF file path.
    sif_verify_call, sif_verify_cwd = verify_blob_calls[0]
    assert sif_verify_call[-1] == f"sha256:{manifest['sif_sha256']}"
    assert sif_verify_cwd is not None
    assert sif_verify_cwd != path
    stmt_verify_call, _ = verify_blob_calls[1]
    assert Path(stmt_verify_call[-1]) == (path / "demo.simg.promotion.json").resolve()
    for call in calls:
        if call[0].startswith("verify"):
            assert signing.IDENTITY in call and signing.ISSUER in call
            assert not any("regexp" in argument for argument in call)


def test_verify_blob_uses_empty_private_working_directory(tmp_path, monkeypatch):
    bundle = tmp_path / "demo.simg.sigstore.json"
    bundle.write_text("{}")
    digest = "sha256:" + "f" * 64
    # Plant a decoy file in the caller's cwd to confirm verify_blob isolates cwd.
    (tmp_path / digest).write_bytes(b"planted")
    monkeypatch.chdir(tmp_path)
    seen = []

    def fake_run(*args, cwd=None):
        seen.append((args, cwd, list(cwd.iterdir()) if cwd is not None else None))

    monkeypatch.setattr(signing, "run", fake_run)
    signing.verify_blob(digest, bundle)
    assert len(seen) == 1
    args, cwd, entries = seen[0]
    assert args[-1] == digest
    assert cwd is not None and cwd != tmp_path
    assert entries == []


def test_sign_blob_requires_ambient_oidc_and_streams_via_sigstore(
    tmp_path, monkeypatch
):
    artifact = tmp_path / "demo.simg"
    artifact.write_bytes(b"sif")
    bundle = tmp_path / "demo.simg.sigstore.json"
    monkeypatch.delenv("SIGSTORE_IDENTITY_TOKEN", raising=False)
    monkeypatch.delenv("ACTIONS_ID_TOKEN_REQUEST_URL", raising=False)
    monkeypatch.delenv("ACTIONS_ID_TOKEN_REQUEST_TOKEN", raising=False)

    with pytest.raises(RuntimeError, match="Ambient GitHub Actions OIDC"):
        signing.sign_blob(artifact, bundle)

    monkeypatch.setenv("ACTIONS_ID_TOKEN_REQUEST_URL", "https://oidc.example/token")
    monkeypatch.setenv("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "bearer-token")
    recorded = []

    def fake_subprocess_run(cmd, **kwargs):
        recorded.append((cmd, kwargs))

    monkeypatch.setattr(signing.subprocess, "run", fake_subprocess_run)
    signing.sign_blob(artifact, bundle)
    assert len(recorded) == 1
    cmd, kwargs = recorded[0]
    assert cmd == [
        sys.executable,
        "-m",
        "sigstore",
        "sign",
        "--overwrite",
        "--bundle",
        str(bundle.resolve()),
        str(artifact.resolve()),
    ]
    assert kwargs["check"] is True
    assert kwargs["stdin"] == subprocess.DEVNULL
    assert kwargs["stdout"] is sys.stderr


@pytest.mark.parametrize(
    "fault",
    [
        "fork",
        "branch",
        "changed-bytes",
        "published-bytes",
        "missing-results",
        "mutable-tag",
    ],
)
def test_refuses_to_sign_invalid_or_untrusted_candidate(candidate, monkeypatch, fault):
    path, manifest, image, calls, blob_signs, _ = candidate
    if fault == "fork":
        monkeypatch.setenv(
            "GITHUB_WORKFLOW_REF", signing.WORKFLOW.replace("neurodesk/", "fork/")
        )
    elif fault == "branch":
        monkeypatch.setenv("GITHUB_REF", "refs/pull/123/merge")
    elif fault == "changed-bytes":
        (path / "demo.simg").write_bytes(b"changed")
    elif fault == "published-bytes":
        monkeypatch.setattr(
            signing,
            "resolve_sif",
            lambda image: SifReference(
                image, "subject", "artifact", "sha256:" + "e" * 64
            ),
        )
    elif fault == "missing-results":
        (path / "test-results.json").unlink()
    else:
        image = "ghcr.io/neurodesk/demo:latest"
    with pytest.raises(ValueError):
        signing.sign(path, manifest, "d" * 40, image)
    assert not calls
    assert not blob_signs


def test_failed_signature_verification_stops_before_sidecars(candidate, monkeypatch):
    path, manifest, image, _, blob_signs, _ = candidate
    calls = []

    def run(*args, cwd=None):
        calls.append(args)
        if args[0] == "verify":
            raise subprocess.CalledProcessError(1, args)

    monkeypatch.setattr(signing, "run", run)
    with pytest.raises(subprocess.CalledProcessError):
        signing.sign(path, manifest, "d" * 40, image)
    assert [call[0] for call in calls] == ["sign", "verify"]
    assert not blob_signs
    assert not (path / "demo.simg.sigstore.json").exists()
