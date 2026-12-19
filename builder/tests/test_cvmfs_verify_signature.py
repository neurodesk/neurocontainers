"""Tests for fail-closed CVMFS Cosign signature and promotion attestation verification."""

from __future__ import annotations

from contextlib import contextmanager
from functools import partial
import hashlib
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sys
import threading

import pytest

from cvmfs import verify_signature as verifier
from tools import sign_promotion


RELEASE = "demo_1.0.0_20261201"
SIF_FILENAME = f"{RELEASE}.simg"
MERGE_SHA = "a" * 40


def _make_statement(
    sif_bytes: bytes,
    *,
    filename: str = SIF_FILENAME,
    statement_type: str = verifier.STATEMENT_TYPE,
    predicate_type: str = verifier.PREDICATE_TYPE,
    workflow_identity: str = verifier.PROMOTION_IDENTITY,
    merge_sha: str = MERGE_SHA,
    sha_override: str | None = None,
) -> bytes:
    digest = sha_override or hashlib.sha256(sif_bytes).hexdigest()
    payload = {
        "_type": statement_type,
        "subject": [
            {
                "name": "ghcr.io/neurodesk/demo",
                "digest": {"sha256": "b" * 64},
            },
            {
                "name": filename,
                "digest": {"sha256": digest},
            },
        ],
        "predicateType": predicate_type,
        "predicate": {
            "merge_sha": merge_sha,
            "workflow_identity": workflow_identity,
        },
    }
    return (json.dumps(payload, sort_keys=True) + "\n").encode("utf-8")


def _write_cosign_stub(tmp_path: Path, *, fail_on: str = "") -> tuple[Path, Path]:
    log_path = tmp_path / "cosign-calls.jsonl"
    stub = tmp_path / "cosign"
    stub.write_text(
        f"#!{sys.executable}\n"
        + """import json, os, pathlib, sys
args = sys.argv[1:]
with open(os.environ["COSIGN_CALL_LOG"], "a", encoding="utf-8") as stream:
    stream.write(json.dumps(args) + "\\n")
fail_on = os.environ.get("COSIGN_FAIL_ON", "")
if fail_on and fail_on in args[-1]:
    sys.stderr.write("signature verification rejected by stub\\n")
    raise SystemExit(1)
bundle = pathlib.Path(args[args.index("--bundle") + 1])
artifact = pathlib.Path(args[-1])
assert bundle.is_file(), f"missing bundle: {bundle}"
assert artifact.is_file(), f"missing artifact: {artifact}"
""",
        encoding="utf-8",
    )
    stub.chmod(0o755)
    os.environ["COSIGN_CALL_LOG"] = str(log_path)
    os.environ["COSIGN_FAIL_ON"] = fail_on
    return stub, log_path


@contextmanager
def _serve(directory: Path):
    class QuietHandler(SimpleHTTPRequestHandler):
        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(
        ("127.0.0.1", 0), partial(QuietHandler, directory=directory)
    )
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


def _populate_signed_release(
    directory: Path, sif_bytes: bytes = b"signed sif payload"
) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    sif_path = directory / SIF_FILENAME
    sif_path.write_bytes(sif_bytes)
    (directory / f"{SIF_FILENAME}.sigstore.json").write_text(
        '{"mediaType":"application/vnd.dev.sigstore.bundle+json;version=0.1"}\n',
        encoding="utf-8",
    )
    (directory / f"{SIF_FILENAME}.promotion.json").write_bytes(
        _make_statement(sif_bytes)
    )
    (directory / f"{SIF_FILENAME}.promotion.sigstore.json").write_text(
        '{"mediaType":"application/vnd.dev.sigstore.bundle+json;version=0.1"}\n',
        encoding="utf-8",
    )
    return sif_path


def test_verifier_identity_and_issuer_match_sign_promotion():
    assert verifier.PROMOTION_WORKFLOW == sign_promotion.WORKFLOW
    assert verifier.PROMOTION_IDENTITY == sign_promotion.IDENTITY
    assert verifier.PROMOTION_ISSUER == sign_promotion.ISSUER


def test_verify_sif_verifies_both_bundles_with_exact_oidc_constraints(
    tmp_path: Path, monkeypatch
):
    sif_bytes = b"authentic SIF bytes"
    sif_path = _populate_signed_release(tmp_path / "artifacts", sif_bytes)
    stub, log_path = _write_cosign_stub(tmp_path)
    monkeypatch.setenv("COSIGN_CALL_LOG", str(log_path))
    monkeypatch.setenv("COSIGN_FAIL_ON", "")

    report = verifier.verify_sif(sif_path, cosign_bin=str(stub))
    assert report == {
        "name": RELEASE,
        "sif": SIF_FILENAME,
        "status": "verified",
        "sif_sha256": hashlib.sha256(sif_bytes).hexdigest(),
        "merge_sha": MERGE_SHA,
    }

    calls = [json.loads(line) for line in log_path.read_text().splitlines()]
    assert len(calls) == 2
    for call in calls:
        assert call[0] == "verify-blob"
        assert (
            call[call.index("--certificate-identity") + 1]
            == verifier.PROMOTION_IDENTITY
        )
        assert (
            call[call.index("--certificate-oidc-issuer") + 1]
            == verifier.PROMOTION_ISSUER
        )
    assert Path(calls[0][-1]) == sif_path.resolve()
    assert Path(calls[1][-1]).name == f"{SIF_FILENAME}.promotion.json"


def test_verify_sif_rejects_tampered_sif_bytes_before_cosign(
    tmp_path: Path, monkeypatch
):
    sif_path = _populate_signed_release(tmp_path / "artifacts", b"original bytes")
    sif_path.write_bytes(b"tampered bytes")
    stub, log_path = _write_cosign_stub(tmp_path)
    monkeypatch.setenv("COSIGN_CALL_LOG", str(log_path))

    with pytest.raises(verifier.SignatureVerificationError, match="SHA-256 mismatch"):
        verifier.verify_sif(sif_path, cosign_bin=str(stub))
    assert not log_path.exists()


@pytest.mark.parametrize("fail_target", [SIF_FILENAME, ".promotion.json"])
def test_verify_sif_fails_closed_when_either_cosign_check_fails(
    tmp_path: Path, monkeypatch, fail_target: str
):
    sif_path = _populate_signed_release(tmp_path / "artifacts")
    stub, log_path = _write_cosign_stub(tmp_path, fail_on=fail_target)
    monkeypatch.setenv("COSIGN_CALL_LOG", str(log_path))
    monkeypatch.setenv("COSIGN_FAIL_ON", fail_target)

    with pytest.raises(
        verifier.SignatureVerificationError, match="cosign verify-blob failed"
    ):
        verifier.verify_sif(sif_path, cosign_bin=str(stub))


def test_verify_sif_rejects_missing_partial_and_symlinked_inputs(
    tmp_path: Path, monkeypatch
):
    artifacts = tmp_path / "artifacts"
    sif_path = _populate_signed_release(artifacts)
    stub, log_path = _write_cosign_stub(tmp_path)
    monkeypatch.setenv("COSIGN_CALL_LOG", str(log_path))

    # Partial sidecar set always fails even with allow_unsigned=True
    (artifacts / f"{SIF_FILENAME}.promotion.sigstore.json").unlink()
    with pytest.raises(verifier.SignatureVerificationError, match="Incomplete"):
        verifier.verify_sif(sif_path, allow_unsigned=True, cosign_bin=str(stub))

    # All sidecars absent: fail closed by default, allowed only when opted in
    (artifacts / f"{SIF_FILENAME}.sigstore.json").unlink()
    (artifacts / f"{SIF_FILENAME}.promotion.json").unlink()
    with pytest.raises(verifier.SignatureVerificationError, match="unsigned"):
        verifier.verify_sif(sif_path, allow_unsigned=False, cosign_bin=str(stub))
    assert (
        verifier.verify_sif(sif_path, allow_unsigned=True, cosign_bin=str(stub))[
            "status"
        ]
        == "unsigned"
    )

    # Symlinked SIF is rejected
    linked = tmp_path / "linked.simg"
    linked.symlink_to(sif_path)
    with pytest.raises(verifier.SignatureVerificationError, match="symbolic link"):
        verifier.verify_sif(linked, cosign_bin=str(stub))


@pytest.mark.parametrize(
    "kwargs, match",
    [
        (
            {"statement_type": "https://example.invalid/v1"},
            "Unexpected statement _type",
        ),
        ({"predicate_type": "https://example.invalid/pred"}, "predicateType"),
        (
            {
                "workflow_identity": "https://github.com/evil/repo/.github/workflows/x.yml@refs/heads/main"
            },
            "workflow_identity",
        ),
        ({"merge_sha": "not-a-sha"}, "merge_sha"),
        ({"filename": "other_1.0.0_20261201.simg"}, "does not list subject"),
    ],
)
def test_validate_promotion_statement_rejects_forged_metadata(kwargs, match):
    raw = _make_statement(b"payload", **kwargs)
    with pytest.raises(verifier.SignatureVerificationError, match=match):
        verifier.validate_promotion_statement(raw, SIF_FILENAME)


def test_verify_release_remote_http_and_cli_exit_codes(tmp_path: Path, monkeypatch):
    storage = tmp_path / "storage"
    _populate_signed_release(storage, b"remote payload")
    stub, log_path = _write_cosign_stub(tmp_path)
    monkeypatch.setenv("COSIGN_CALL_LOG", str(log_path))
    monkeypatch.setenv("COSIGN_FAIL_ON", "")

    with _serve(storage) as source:
        rc = verifier.main(
            [
                "verify-release",
                "--name",
                RELEASE,
                "--source",
                source,
                "--cosign-bin",
                str(stub),
            ]
        )
        assert rc == 0

        # Invalid release name fails closed with exit code 2
        assert (
            verifier.main(
                [
                    "verify-release",
                    "--name",
                    "../escape",
                    "--source",
                    source,
                    "--cosign-bin",
                    str(stub),
                ]
            )
            == 2
        )

    # Non-HTTPS remote URL is rejected
    assert (
        verifier.main(
            [
                "verify-release",
                "--name",
                RELEASE,
                "--source",
                "http://example.com/sidecars",
                "--cosign-bin",
                str(stub),
            ]
        )
        == 2
    )
