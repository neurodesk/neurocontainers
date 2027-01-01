import hashlib
import json
from pathlib import Path
import subprocess
import sys

import pytest

from builder.image_fingerprint import RegistryError, TransientRegistryError
from tools import sign_promotion as signing
from tools import v2_registry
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
    monkeypatch.setattr(v2_registry, "resolve_sif", lambda image: reference)
    monkeypatch.setenv("GITHUB_WORKFLOW_REF", signing.WORKFLOW)
    monkeypatch.setenv("GITHUB_REF", "refs/heads/main")
    calls = []
    blob_signs = []
    cwds = []

    def fake_sign_reference(ref: str):
        calls.append(("sign", "--yes", ref))
        cwds.append(None)

    def fake_run(*args, cwd=None):
        calls.append(args)
        cwds.append(cwd)

    def fake_sign_blob(artifact: Path, bundle: Path):
        blob_signs.append((artifact, bundle))

    monkeypatch.setattr(signing, "sign_reference", fake_sign_reference)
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
            v2_registry,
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
    path, manifest, image, calls, blob_signs, _ = candidate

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


@pytest.mark.parametrize(
    "subcommand,stderr,returncode",
    [
        (
            "sign",
            "Error: signing [ref]: failed to upload manifest: MANIFEST_BLOB_UNKNOWN: blob unknown to registry\n",
            1,
        ),
        (
            "sign",
            "Error: signing [ref]: HEAD https://ghcr.io/v2/org/repo/manifests/sha256:abc: unexpected status code 404 Not Found\n",
            1,
        ),
        (
            "verify",
            "Error: no signatures found\n",
            10,
        ),
        (
            "verify",
            "Error: no valid bundles exist in registry\n",
            10,
        ),
    ],
)
@pytest.mark.parametrize("failures,expect_success", [(3, True), (8, False)])
def test_run_retries_transient_registry_cosign_failures_with_capped_backoff(
    monkeypatch, capsys, subcommand, stderr, returncode, failures, expect_success
):
    reference = "ghcr.io/neurodesk/relion-rocm@sha256:" + "a" * 64
    calls = []
    sleeps = []

    def fake_subprocess_run(cmd, **kwargs):
        calls.append((cmd, kwargs))
        if len(calls) <= failures:
            return subprocess.CompletedProcess(
                cmd, returncode, stdout="", stderr=stderr
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(signing.subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr(
        "builder.image_fingerprint.time.sleep",
        sleeps.append,
    )

    args = (
        (subcommand, "--yes", reference)
        if subcommand == "sign"
        else (subcommand, *signing.verification_arguments(), reference)
    )
    if expect_success:
        signing.run(*args)
        assert len(calls) == failures + 1
        assert sleeps == [15, 30, 45]
        captured = capsys.readouterr()
        assert captured.out == ""
        assert stderr.strip() in captured.err
        assert (
            f"::warning::Cosign {subcommand} for {reference} attempt 1/8 failed"
            in captured.err
        )
        assert "::error::" not in captured.err
    else:
        with pytest.raises(subprocess.CalledProcessError) as exc_info:
            signing.run(*args)
        assert exc_info.value.returncode == returncode
        assert len(calls) == 8
        assert sleeps == [15, 30, 45, 60, 60, 60, 60]
        captured = capsys.readouterr()
        assert captured.out == ""
        assert stderr.strip() in captured.err
        assert (
            f"::error::Cosign {subcommand} for {reference} failed after 8 attempts"
            in captured.err
        )


@pytest.mark.parametrize(
    "subcommand,stderr,returncode",
    [
        (
            "verify",
            "Error: no matching signatures: none of the expected identities matched what was in the certificate\n",
            10,
        ),
        (
            "sign",
            "Error: UNAUTHORIZED: authentication required\n",
            1,
        ),
        (
            "sign",
            "Error: no signatures found\n",
            1,
        ),
        (
            "verify",
            "Error: no matching attestations\n",
            10,
        ),
        (
            "sign",
            "Error: no valid bundles exist in registry\n",
            1,
        ),
        (
            "verify",
            "",
            17,
        ),
    ],
)
def test_run_fails_immediately_on_permanent_cosign_errors(
    monkeypatch, capsys, subcommand, stderr, returncode
):
    reference = "ghcr.io/neurodesk/relion-rocm@sha256:" + "a" * 64
    calls = []
    sleeps = []

    def fake_subprocess_run(cmd, **kwargs):
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, returncode, stdout="", stderr=stderr)

    monkeypatch.setattr(signing.subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr("builder.image_fingerprint.time.sleep", sleeps.append)

    args = (
        (subcommand, "--yes", reference)
        if subcommand == "sign"
        else (subcommand, *signing.verification_arguments(), reference)
    )
    with pytest.raises(subprocess.CalledProcessError) as exc_info:
        signing.run(*args)
    assert exc_info.value.returncode == returncode
    assert len(calls) == 1
    assert sleeps == []
    captured = capsys.readouterr()
    assert "::warning::" not in captured.err
    assert "::error::" not in captured.err


def test_run_does_not_retry_local_verify_blob(monkeypatch, tmp_path):
    calls = []
    sleeps = []

    def fake_subprocess_run(cmd, **kwargs):
        calls.append(cmd)
        raise subprocess.CalledProcessError(1, cmd)

    monkeypatch.setattr(signing.subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr("builder.image_fingerprint.time.sleep", sleeps.append)

    with pytest.raises(subprocess.CalledProcessError):
        signing.run(
            "verify-blob",
            *signing.verification_arguments(),
            "--bundle",
            str(tmp_path / "demo.simg.sigstore.json"),
            "sha256:" + "a" * 64,
            cwd=tmp_path,
        )
    assert len(calls) == 1
    assert sleeps == []


def test_sign_blob_does_not_retry_failures(tmp_path, monkeypatch):
    artifact = tmp_path / "demo.simg"
    artifact.write_bytes(b"sif")
    bundle = tmp_path / "demo.simg.sigstore.json"
    monkeypatch.setenv("ACTIONS_ID_TOKEN_REQUEST_URL", "https://oidc.example/token")
    monkeypatch.setenv("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "bearer-token")
    calls = []
    sleeps = []

    def fake_subprocess_run(cmd, **kwargs):
        calls.append(cmd)
        raise subprocess.CalledProcessError(1, cmd)

    monkeypatch.setattr(signing.subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr("builder.image_fingerprint.time.sleep", sleeps.append)

    with pytest.raises(subprocess.CalledProcessError):
        signing.sign_blob(artifact, bundle)
    assert len(calls) == 1
    assert sleeps == []


def test_sign_retries_transient_sif_resolution_errors(candidate, monkeypatch):
    path, manifest, image, calls, blob_signs, _ = candidate
    reference = SifReference(
        image,
        "sha256:" + "a" * 64,
        "sha256:" + "b" * 64,
        "sha256:" + manifest["sif_sha256"],
    )
    attempts = 0
    sleeps = []

    def flaky_resolve_sif(target_image):
        nonlocal attempts
        attempts += 1
        if attempts <= 2:
            raise TransientRegistryError(f"Manifest {target_image}: HTTP 404")
        return reference

    monkeypatch.setattr(v2_registry, "resolve_sif", flaky_resolve_sif)
    monkeypatch.setattr("builder.image_fingerprint.time.sleep", sleeps.append)

    artifacts = signing.sign(path, manifest, "d" * 40, image)
    assert len(artifacts) == 3
    assert attempts == 3
    assert sleeps == [15, 30]
    assert calls[0] == ("sign", "--yes", image)
    assert len(blob_signs) == 2


@pytest.mark.parametrize(
    "integrity_error",
    [
        "Ambiguous SIF contents for image",
        "Registry manifest digest does not match its bytes",
        "Invalid SIF referrer subject or layer",
    ],
)
def test_sign_does_not_retry_integrity_errors_even_if_later_response_is_valid(
    candidate, monkeypatch, integrity_error
):
    path, manifest, image, calls, blob_signs, _ = candidate
    reference = SifReference(
        image,
        "sha256:" + "a" * 64,
        "sha256:" + "b" * 64,
        "sha256:" + manifest["sif_sha256"],
    )
    attempts = 0
    sleeps = []

    def integrity_then_valid(target_image):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RegistryError(integrity_error)
        return reference

    monkeypatch.setattr(v2_registry, "resolve_sif", integrity_then_valid)
    monkeypatch.setattr("builder.image_fingerprint.time.sleep", sleeps.append)

    with pytest.raises(RegistryError, match=integrity_error):
        signing.sign(path, manifest, "d" * 40, image)
    assert attempts == 1
    assert sleeps == []
    assert calls == []
    assert blob_signs == []


def test_exhausted_verification_retries_through_sign_produce_no_sidecars(
    tmp_path, monkeypatch
):
    data = b"tested candidate bytes"
    (tmp_path / "demo.simg").write_bytes(data)
    (tmp_path / "test-results.json").write_text('{"passed": 2, "failed": 0}')
    digest = hashlib.sha256(data).hexdigest()
    image = "ghcr.io/neurodesk/demo@sha256:" + "a" * 64
    reference = SifReference(
        image, "sha256:" + "a" * 64, "sha256:" + "b" * 64, "sha256:" + digest
    )
    monkeypatch.setattr(v2_registry, "resolve_sif", lambda img: reference)
    monkeypatch.setenv("GITHUB_WORKFLOW_REF", signing.WORKFLOW)
    monkeypatch.setenv("GITHUB_REF", "refs/heads/main")
    calls = []
    blob_signs = []
    sleeps = []

    def fake_subprocess_run(cmd, **kwargs):
        calls.append(cmd)
        if cmd[1] == "verify":
            return subprocess.CompletedProcess(
                cmd, 10, stdout="", stderr="Error: no signatures found\n"
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(signing.subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr(
        signing,
        "sign_blob",
        lambda artifact, bundle: blob_signs.append((artifact, bundle)),
    )
    monkeypatch.setattr("builder.image_fingerprint.time.sleep", sleeps.append)

    with pytest.raises(subprocess.CalledProcessError) as exc_info:
        signing.sign(
            tmp_path,
            {"sif": "demo.simg", "sif_sha256": digest, "head_sha": "c" * 40},
            "d" * 40,
            image,
        )
    assert exc_info.value.returncode == 10
    assert [cmd[1] for cmd in calls] == ["sign"] + ["verify"] * 8
    assert sleeps == [15, 30, 45, 60, 60, 60, 60]
    assert blob_signs == []
    assert not (tmp_path / "demo.simg.sigstore.json").exists()
    assert not (tmp_path / "demo.simg.promotion.json").exists()
    assert not (tmp_path / "demo.simg.promotion.sigstore.json").exists()


def test_sign_reference_reuses_written_bundle_via_attach_on_transient_upload_failure(
    monkeypatch,
):
    reference = "ghcr.io/neurodesk/relion-rocm@sha256:" + "a" * 64
    calls = []
    attached_payloads = []
    sleeps = []
    bundle_content = json.dumps(
        {
            "mediaType": "application/vnd.dev.sigstore.bundle.v0.3+json",
            "verificationMaterial": {"tlogEntries": [{"logIndex": "42"}]},
            "dsseEnvelope": {"payloadType": "application/vnd.in-toto+json"},
        }
    )

    def fake_subprocess_run(cmd, **kwargs):
        calls.append(cmd)
        if cmd[1] == "sign":
            bundle_path = Path(cmd[cmd.index("--bundle") + 1])
            bundle_path.write_text(bundle_content)
            return subprocess.CompletedProcess(
                cmd,
                1,
                stdout="",
                stderr="Error: MANIFEST_BLOB_UNKNOWN: blob unknown to registry\n",
            )
        assert cmd[1:3] == ["attach", "signature"]
        payload_path = Path(cmd[cmd.index("--payload") + 1])
        attached_payloads.append(payload_path.read_text())
        if len(calls) <= 3:
            return subprocess.CompletedProcess(
                cmd,
                1,
                stdout="",
                stderr="Error: MANIFEST_BLOB_UNKNOWN: blob unknown to registry\n",
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(signing.subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr("builder.image_fingerprint.time.sleep", sleeps.append)

    signing.sign_reference(reference)
    assert [cmd[1] for cmd in calls] == ["sign", "attach", "attach", "attach"]
    assert attached_payloads == [bundle_content] * 3
    assert sleeps == [15, 30, 45]


def test_sign_reference_retries_sign_when_no_valid_bundle_was_written(monkeypatch):
    reference = "ghcr.io/neurodesk/membrain-seg_arm64@sha256:" + "a" * 64
    calls = []
    sleeps = []

    def fake_subprocess_run(cmd, **kwargs):
        calls.append(cmd)
        bundle_path = Path(cmd[cmd.index("--bundle") + 1])
        if len(calls) == 1:
            return subprocess.CompletedProcess(
                cmd,
                1,
                stdout="",
                stderr="Error: HEAD https://ghcr.io/v2/org/repo/manifests/sha256:abc: unexpected status code 404 Not Found\n",
            )
        if len(calls) == 2:
            # Corrupt/non-UTF-8 bundle must be discarded rather than attached.
            bundle_path.write_bytes(b"\xff\xfe{truncated")
            return subprocess.CompletedProcess(
                cmd,
                1,
                stdout="",
                stderr="Error: unexpected EOF\n",
            )
        if len(calls) == 3:
            # JSON missing Sigstore bundle fields must also trigger re-signing.
            bundle_path.write_text('{"unrelated": true}')
            return subprocess.CompletedProcess(
                cmd,
                1,
                stdout="",
                stderr="Error: unexpected EOF\n",
            )
        bundle_path.write_text(
            json.dumps(
                {
                    "mediaType": "application/vnd.dev.sigstore.bundle.v0.3+json",
                    "verificationMaterial": {},
                    "dsseEnvelope": {},
                }
            )
        )
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(signing.subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr("builder.image_fingerprint.time.sleep", sleeps.append)

    signing.sign_reference(reference)
    assert [cmd[1] for cmd in calls] == ["sign", "sign", "sign", "sign"]
    assert sleeps == [15, 30, 45]


def test_sign_reference_fails_immediately_on_permanent_error_even_if_bundle_written(
    monkeypatch,
):
    reference = "ghcr.io/neurodesk/relion-rocm@sha256:" + "a" * 64
    calls = []
    sleeps = []

    def fake_subprocess_run(cmd, **kwargs):
        calls.append(cmd)
        Path(cmd[cmd.index("--bundle") + 1]).write_text('{"ok": true}')
        return subprocess.CompletedProcess(
            cmd, 1, stdout="", stderr="Error: UNAUTHORIZED: authentication required\n"
        )

    monkeypatch.setattr(signing.subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr("builder.image_fingerprint.time.sleep", sleeps.append)

    with pytest.raises(subprocess.CalledProcessError):
        signing.sign_reference(reference)
    assert [cmd[1] for cmd in calls] == ["sign"]
    assert sleeps == []


def test_exhausted_attach_retries_through_sign_prevent_verification_and_sidecars(
    tmp_path, monkeypatch
):
    data = b"tested candidate bytes"
    (tmp_path / "demo.simg").write_bytes(data)
    (tmp_path / "test-results.json").write_text('{"passed": 2, "failed": 0}')
    digest = hashlib.sha256(data).hexdigest()
    image = "ghcr.io/neurodesk/demo@sha256:" + "a" * 64
    reference = SifReference(
        image, "sha256:" + "a" * 64, "sha256:" + "b" * 64, "sha256:" + digest
    )
    monkeypatch.setattr(v2_registry, "resolve_sif", lambda img: reference)
    monkeypatch.setenv("GITHUB_WORKFLOW_REF", signing.WORKFLOW)
    monkeypatch.setenv("GITHUB_REF", "refs/heads/main")
    calls = []
    blob_signs = []
    sleeps = []

    def fake_subprocess_run(cmd, **kwargs):
        calls.append(cmd)
        if cmd[1] == "sign":
            Path(cmd[cmd.index("--bundle") + 1]).write_text(
                json.dumps(
                    {
                        "mediaType": "application/vnd.dev.sigstore.bundle.v0.3+json",
                        "verificationMaterial": {},
                        "dsseEnvelope": {},
                    }
                )
            )
        return subprocess.CompletedProcess(
            cmd,
            1,
            stdout="",
            stderr="Error: MANIFEST_BLOB_UNKNOWN: blob unknown to registry\n",
        )

    monkeypatch.setattr(signing.subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr(
        signing,
        "sign_blob",
        lambda artifact, bundle: blob_signs.append((artifact, bundle)),
    )
    monkeypatch.setattr("builder.image_fingerprint.time.sleep", sleeps.append)

    with pytest.raises(subprocess.CalledProcessError):
        signing.sign(
            tmp_path,
            {"sif": "demo.simg", "sif_sha256": digest, "head_sha": "c" * 40},
            "d" * 40,
            image,
        )
    assert [cmd[1] for cmd in calls] == ["sign"] + ["attach"] * 7
    assert sleeps == [15, 30, 45, 60, 60, 60, 60]
    assert blob_signs == []
    assert not (tmp_path / "demo.simg.sigstore.json").exists()
    assert not (tmp_path / "demo.simg.promotion.json").exists()
    assert not (tmp_path / "demo.simg.promotion.sigstore.json").exists()


def test_verify_cli_verifies_immutable_references_and_rejects_mutable_tags(monkeypatch):
    seen = []
    monkeypatch.setattr(signing, "run", lambda *args, cwd=None: seen.append(args))
    ref1 = "ghcr.io/neurodesk/demo@sha256:" + "a" * 64
    ref2 = "ghcr.io/neurodesk/demo@sha256:" + "b" * 64
    signing.main(["verify", ref1, ref2])
    assert seen == [
        ("verify", *signing.verification_arguments(), ref1),
        ("verify", *signing.verification_arguments(), ref2),
    ]
    with pytest.raises(ValueError, match="immutable GHCR digest"):
        signing.main(["verify", "ghcr.io/neurodesk/demo:latest"])
