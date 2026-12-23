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
        + """import json, os, pathlib, re, sys
args = sys.argv[1:]
with open(os.environ["COSIGN_CALL_LOG"], "a", encoding="utf-8") as stream:
    stream.write(json.dumps(args) + "\\n")
fail_on = os.environ.get("COSIGN_FAIL_ON", "")
bundle = pathlib.Path(args[args.index("--bundle") + 1])
if fail_on and bundle.name.endswith(fail_on):
    sys.stderr.write("signature verification rejected by stub\\n")
    raise SystemExit(1)
assert bundle.is_file(), f"missing bundle: {bundle}"
is_digest = re.fullmatch("sha256:[0-9a-f]{64}", args[-1]) is not None
# Like cosign, prefer a file of that name over reading the argument as a digest.
assert pathlib.Path(args[-1]).is_file() != is_digest, f"wrong artifact: {args[-1]}"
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
    # Cosign loads a blob file into memory, so it must get the SIF's digest.
    assert calls[0][-1] == f"sha256:{hashlib.sha256(sif_bytes).hexdigest()}"
    assert Path(calls[1][-1]).name == f"{SIF_FILENAME}.promotion.json"


def test_verify_sif_ignores_file_named_like_the_digest(tmp_path: Path, monkeypatch):
    sif_bytes = b"authentic SIF bytes"
    sif_path = _populate_signed_release(tmp_path / "artifacts", sif_bytes)
    stub, log_path = _write_cosign_stub(tmp_path)
    monkeypatch.setenv("COSIGN_CALL_LOG", str(log_path))
    monkeypatch.setenv("COSIGN_FAIL_ON", "")
    monkeypatch.chdir(sif_path.parent)
    Path(f"sha256:{hashlib.sha256(sif_bytes).hexdigest()}").write_bytes(b"planted")

    report = verifier.verify_sif(sif_path, cosign_bin=os.path.relpath(stub))
    assert report["status"] == "verified"


def test_verify_sif_runs_the_cosign_that_a_linked_path_names(
    tmp_path: Path, monkeypatch
):
    sif_path = _populate_signed_release(tmp_path / "artifacts")
    stub, log_path = _write_cosign_stub(tmp_path)
    monkeypatch.setenv("COSIGN_CALL_LOG", str(log_path))
    monkeypatch.setenv("COSIGN_FAIL_ON", "")
    work = tmp_path / "work"
    work.mkdir()
    (work / "link").symlink_to(sif_path.parent)
    decoy = work / stub.name
    decoy.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    decoy.chmod(0o755)
    monkeypatch.chdir(work)

    verifier.verify_sif(sif_path, cosign_bin=f"link/../{stub.name}")
    assert len(log_path.read_text().splitlines()) == 2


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


@pytest.mark.parametrize(
    "fail_target", [f"{SIF_FILENAME}.sigstore.json", ".promotion.sigstore.json"]
)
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


def test_verified_install_publishes_checked_bytes_and_detects_drift(
    tmp_path, monkeypatch
):
    from cvmfs import verify_install as install

    data = b"original bytes"
    source = tmp_path / "source"
    original = _populate_signed_release(source, data)
    statement = source / f"{SIF_FILENAME}.promotion.json"
    payload = json.loads(statement.read_bytes())
    payload["predicate"]["candidate"] = {
        "sif": SIF_FILENAME,
        "image_name": "demo_1.0.0",
        "build_date": "20261201",
        "sif_sha256": hashlib.sha256(data).hexdigest(),
    }
    statement.write_text(json.dumps(payload))
    stub, calls = _write_cosign_stub(tmp_path)
    monkeypatch.setenv("PATH", f"{stub.parent}:{os.environ['PATH']}")
    monkeypatch.setenv("COSIGN_FAIL_ON", "")
    directory = tmp_path / RELEASE
    directory.mkdir()
    monkeypatch.chdir(directory)
    sif = directory / SIF_FILENAME
    staged = tmp_path / "stage"
    with _serve(source) as url:
        monkeypatch.setenv("CVMFS_SIGNATURE_SOURCE", url)
        install.stage(RELEASE, staged, {})
        payload["predicate"]["candidate"]["sif"] = "other.simg"
        statement.write_text(json.dumps(payload))
        with pytest.raises(ValueError, match="Signed candidate"):
            install.stage(RELEASE, tmp_path / "wrong", {})

    sif.write_bytes(b"altered")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        install.verify_install(RELEASE, sif, staged, {})
    assert not (directory / install.RECEIPT).exists()
    assert not (directory / "signatures").exists()
    with pytest.raises(ValueError, match="Unexpected SIF path"):
        install.verify_install(RELEASE, original, staged, {})

    sif.write_bytes(data)
    report = install.verify_install(RELEASE, sif, staged, {})
    assert report["status"] == "verified"
    assert len(calls.read_text().splitlines()) == 4
    sif.unlink()
    sif.mkdir()
    assert install.accepted_install(directory, {})
    for path in staged.iterdir():
        assert (directory / "signatures" / path.name).read_bytes() == path.read_bytes()
    receipt = directory / install.RECEIPT
    receipt.unlink()
    assert not install.accepted_install(directory, {})
    receipt.write_text(json.dumps(report))
    (directory / "signatures" / statement.name).write_bytes(b"{}")
    assert not install.accepted_install(directory, {})


def test_legacy_exceptions_are_exact_and_existing_only_or_content_pinned(
    tmp_path, monkeypatch
):
    from cvmfs import verify_install as install

    directory = tmp_path / RELEASE
    directory.mkdir()
    monkeypatch.chdir(directory)
    monkeypatch.setenv("CVMFS_ALLOW_UNSIGNED_LEGACY", "true")
    digest = hashlib.sha256(b"old SIF").hexdigest()
    legacy = tmp_path / "legacy"
    (directory / SIF_FILENAME).mkdir()
    legacy.write_text(f"# snapshot\n{RELEASE}\n")
    policy = install.legacy_policy(legacy)
    assert install.accepted_install(directory, policy)
    with pytest.raises(ValueError, match="Existing-only"):
        install.stage(RELEASE, tmp_path / "existing", policy)
    with _serve(directory) as url:
        monkeypatch.setenv("CVMFS_SIGNATURE_SOURCE", url)
        with pytest.raises(ValueError, match="Missing required"):
            install.stage("demo_1.0.0_20261202", tmp_path / "new", policy)

    legacy.write_text(f"{RELEASE} {digest}\n")
    policy = install.legacy_policy(legacy)
    assert not install.accepted_install(directory, policy)
    staged = tmp_path / "pinned"
    install.stage(RELEASE, staged, policy)
    sif = directory / SIF_FILENAME
    sif.rmdir()
    sif.write_bytes(b"replaced")
    with pytest.raises(ValueError, match="Legacy SIF digest mismatch"):
        install.verify_install(RELEASE, sif, staged, policy)
    sif.write_bytes(b"old SIF")
    report = install.verify_install(RELEASE, sif, staged, policy)
    assert report["status"] == "legacy-pinned"
    sif.unlink()
    sif.mkdir()
    assert install.accepted_install(directory, policy)
    assert not install.accepted_install(directory, {})
    assert not (directory / "signatures").exists()


@pytest.mark.parametrize(
    "entry", ["*", "../x", "demo abc", "demo\ndemo", "demo sha extra"]
)
def test_bad_legacy_policy_is_fatal(tmp_path, entry):
    from cvmfs import verify_install as install

    path = tmp_path / "policy"
    path.write_text(entry)
    with pytest.raises(ValueError):
        install.legacy_policy(path)
