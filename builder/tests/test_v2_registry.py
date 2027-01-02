import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys

import pytest
import yaml

from builder.image_fingerprint import (
    HttpResponse,
    RegistryClient,
    RegistryError,
    TransientRegistryError,
)
from tools import v2_registry


def response(payload, status=200, headers=None):
    return HttpResponse(status, headers or {}, json.dumps(payload).encode())


def registry(image="example.test/tools/demo:1.0_20261003", layer="a" * 64):
    subject = response({"schemaVersion": 2, "layers": []})
    subject_digest = "sha256:" + hashlib.sha256(subject.body).hexdigest()
    artifact = response(
        {
            "artifactType": v2_registry.SIF_MEDIA_TYPE,
            "subject": {"digest": subject_digest},
            "layers": [
                {"mediaType": v2_registry.SIF_MEDIA_TYPE, "digest": "sha256:" + layer}
            ],
        }
    )
    artifact_digest = "sha256:" + hashlib.sha256(artifact.body).hexdigest()
    paths = {
        "/v2/tools/demo/manifests/1.0_20261003": subject,
        f"/v2/tools/demo/manifests/{artifact_digest}": artifact,
        f"/v2/tools/demo/referrers/{subject_digest}": response(
            {
                "manifests": [
                    {
                        "artifactType": v2_registry.SIF_MEDIA_TYPE,
                        "digest": artifact_digest,
                    },
                ]
            }
        ),
    }
    client = RegistryClient(
        "example.test",
        transport=lambda method, url, *args: paths[
            url.removeprefix("https://example.test")
        ],
    )
    return image, client, paths, subject_digest, artifact_digest


def test_floating_tags_follow_dates_instead_of_version_order():
    tags = [
        "2.0_20261001",
        "1.0_20261003",
        "1.0_20260901",
        "latest",
        "candidate-abc",
        "1.0_20260230",
    ]
    assert v2_registry.floating_tags(tags, "1.0") == {
        "1.0": "1.0_20261003",
        "latest": "1.0_20261003",
    }
    assert v2_registry.floating_tags(tags, "2.0") == {
        "2.0": "2.0_20261001",
        "latest": "1.0_20261003",
    }
    with pytest.raises(ValueError, match="No dated"):
        v2_registry.floating_tags(tags, "3.0")


def test_resolves_exact_sif_and_checks_its_subject_and_bytes():
    image, client, _, subject, artifact = registry()
    resolved = v2_registry.resolve_sif(image, client)
    assert resolved.subject_digest == subject
    assert resolved.layer_digest == "sha256:" + "a" * 64
    assert resolved.pull_uri == f"oras://example.test/tools/demo@{artifact}"


def test_supports_referrer_tag_fallback():
    image, client, paths, subject, _ = registry()
    path = f"/v2/tools/demo/referrers/{subject}"
    paths[f"/v2/tools/demo/manifests/{subject.replace(':', '-')}"] = paths[path]
    paths[path] = response({}, 404)
    assert v2_registry.resolve_sif(image, client).layer_digest == "sha256:" + "a" * 64


@pytest.mark.parametrize(
    "registry_host, expected",
    [
        ("ghcr.io", ("actor", "token")),
        ("quay.io", None),
    ],
)
def test_only_ghcr_publication_is_verified_with_credentials(
    monkeypatch, registry_host, expected
):
    monkeypatch.setattr(
        v2_registry, "resolve_credentials", lambda registry: ("actor", "token")
    )
    assert v2_registry.reader_client(registry_host).credentials == expected


@pytest.mark.parametrize(
    "fault", ["missing", "wrong-subject", "wrong-layer", "ambiguous", "digest"]
)
def test_refuses_incomplete_or_inconsistent_publication(fault):
    image, client, paths, subject, artifact = registry()
    index_path = f"/v2/tools/demo/referrers/{subject}"
    manifest_path = f"/v2/tools/demo/manifests/{artifact}"
    if fault == "missing":
        paths[index_path] = response({"manifests": []})
    elif fault == "digest":
        paths[manifest_path].body += b" "
    else:
        manifest = paths[manifest_path].json()
        if fault == "wrong-subject":
            manifest["subject"]["digest"] = "sha256:" + "b" * 64
        else:
            manifest["layers"][0]["digest"] = "sha256:" + "b" * 64
            if fault == "wrong-layer":
                manifest["layers"][0]["mediaType"] = "application/tar"
        modified = response(manifest)
        digest = "sha256:" + hashlib.sha256(modified.body).hexdigest()
        paths[f"/v2/tools/demo/manifests/{digest}"] = modified
        descriptors = (
            paths[index_path].json()["manifests"] if fault == "ambiguous" else []
        )
        descriptors.append(
            {"artifactType": v2_registry.SIF_MEDIA_TYPE, "digest": digest}
        )
        paths[index_path] = response({"manifests": descriptors})
    with pytest.raises(RegistryError):
        v2_registry.resolve_sif(image, client)


def test_pagination_keeps_later_tags_and_rejects_foreign_hosts():
    calls = []

    def transport(method, url, *args):
        calls.append(url)
        if url.endswith("?n=1"):
            return response(
                {"tags": ["1.0_20260101"]},
                headers={"Link": '</v2/tools/demo/tags/list?n=1&last=old>; rel="next"'},
            )
        return response({"tags": ["1.0_20261003"]})

    client = RegistryClient("example.test", transport=transport)
    pages = v2_registry.registry_pages(client, "/v2/tools/demo/tags/list?n=1")
    assert [tag for page in pages for tag in page["tags"]] == [
        "1.0_20260101",
        "1.0_20261003",
    ]
    assert len(calls) == 2
    foreign = RegistryClient(
        "example.test",
        transport=lambda *args: response(
            {}, headers={"Link": '<https://other.test/v2/list>; rel="next"'}
        ),
    )
    with pytest.raises(RegistryError, match="changed host"):
        v2_registry.registry_pages(foreign, "/v2/list")


def test_old_recovery_selects_newer_release_and_dry_run_never_writes(monkeypatch):
    monkeypatch.setattr(
        v2_registry,
        "registry_pages",
        lambda *args: [{"tags": ["1.0_20260101", "1.0_20261003", "2.0_20261002"]}],
    )
    monkeypatch.setattr(v2_registry, "resolve_credentials", lambda *args: None)
    calls = []
    aliases = {}

    def resolve(image):
        tag = image.rpartition(":")[2]
        digest = aliases.get(
            tag, "sha256:" + ("b" if tag.endswith("1003") else "a") * 64
        )
        return v2_registry.SifReference(
            image, digest, "sha256:" + "c" * 64, "sha256:" + "d" * 64
        )

    def run(command, check):
        calls.append(command)
        aliases[command[-1]] = command[2].partition("@")[2]

    monkeypatch.setattr(v2_registry, "resolve_sif", resolve)
    monkeypatch.setattr(v2_registry.subprocess, "run", run)
    assert v2_registry.finalize(
        "example.test/tools/demo", "1.0", "20260101", apply=False
    ) == {
        "1.0": "1.0_20261003",
        "latest": "1.0_20261003",
    }
    assert calls == []
    v2_registry.finalize("example.test/tools/demo", "1.0", "20260101", apply=True)
    assert calls == [
        ["oras", "tag", "example.test/tools/demo@sha256:" + "b" * 64, "1.0"],
        ["oras", "tag", "example.test/tools/demo@sha256:" + "b" * 64, "latest"],
    ]


def test_audit_reports_unavailable_releases_and_mirror_disagreement(
    tmp_path, monkeypatch
):
    (tmp_path / "demo").mkdir()
    (tmp_path / "demo/1.0.json").write_text(
        json.dumps({"apps": {"demo 1.0": {"version": "20261003"}}})
    )

    def resolve(image):
        if image.startswith("missing"):
            raise RegistryError("HTTP 401")
        return v2_registry.SifReference(
            image, "subject", "artifact", image.split("/")[0]
        )

    monkeypatch.setattr(v2_registry, "resolve_sif", resolve)
    rows, failed = v2_registry.audit_releases(
        tmp_path, ["one.test/org", "two.test/org", "missing.test/org"]
    )
    assert failed
    assert rows[0]["error"] == "Mirrors publish different SIF bytes"
    assert rows[0]["registries"]["missing.test/org"]["error"] == "HTTP 401"
    with pytest.raises(ValueError, match="No release"):
        v2_registry.audit_releases(tmp_path / "absent", [])


def test_floating_tag_writes_retry_transient_oras_failures(monkeypatch):
    calls = []

    def run(command, check):
        calls.append(command)
        if len(calls) == 1:
            raise v2_registry.subprocess.CalledProcessError(1, command)

    monkeypatch.setattr(v2_registry.subprocess, "run", run)
    monkeypatch.setattr(v2_registry.time, "sleep", lambda seconds: None)

    v2_registry.oras_tag("example.test/demo@sha256:" + "a" * 64, "latest")

    assert len(calls) == 2


def test_floating_tag_writes_give_up_after_bounded_attempts(monkeypatch):
    def run(command, check):
        raise v2_registry.subprocess.CalledProcessError(1, command)

    monkeypatch.setattr(v2_registry.subprocess, "run", run)
    monkeypatch.setattr(v2_registry.time, "sleep", lambda seconds: None)

    with pytest.raises(v2_registry.subprocess.CalledProcessError):
        v2_registry.oras_tag("example.test/demo@sha256:" + "a" * 64, "latest")


def test_resolve_sif_with_retry_recovers_from_transient_visibility_errors(monkeypatch):
    image, client, paths, subject, artifact = registry()
    index_path = f"/v2/tools/demo/referrers/{subject}"
    real_index = paths[index_path]
    calls = 0
    sleeps = []

    def transport(method, url, *args):
        nonlocal calls
        path = url.removeprefix("https://example.test")
        if path == index_path:
            calls += 1
            if calls == 1:
                return response({"manifests": []})
        return paths[path]

    flaky_client = RegistryClient("example.test", transport=transport)
    monkeypatch.setattr("builder.image_fingerprint.time.sleep", sleeps.append)

    resolved = v2_registry.resolve_sif_with_retry(image, flaky_client)
    assert resolved.artifact_digest == artifact
    assert calls == 2
    assert sleeps == [15]
    assert paths[index_path] is real_index


@pytest.mark.parametrize("fault", ["wrong-subject", "ambiguous", "digest"])
def test_resolve_sif_with_retry_never_retries_integrity_errors(monkeypatch, fault):
    image, _, paths, subject, artifact = registry()
    index_path = f"/v2/tools/demo/referrers/{subject}"
    manifest_path = f"/v2/tools/demo/manifests/{artifact}"
    bad_paths = dict(paths)
    if fault == "digest":
        bad_paths[manifest_path] = HttpResponse(
            200, {}, paths[manifest_path].body + b" "
        )
    else:
        manifest = paths[manifest_path].json()
        if fault == "wrong-subject":
            manifest["subject"]["digest"] = "sha256:" + "b" * 64
        else:
            manifest["layers"][0]["digest"] = "sha256:" + "b" * 64
        modified = response(manifest)
        digest = "sha256:" + hashlib.sha256(modified.body).hexdigest()
        bad_paths[f"/v2/tools/demo/manifests/{digest}"] = modified
        descriptors = (
            paths[index_path].json()["manifests"] if fault == "ambiguous" else []
        )
        descriptors.append(
            {"artifactType": v2_registry.SIF_MEDIA_TYPE, "digest": digest}
        )
        bad_paths[index_path] = response({"manifests": descriptors})

    attempts = 0
    sleeps = []

    def transport(method, url, *args):
        nonlocal attempts
        path = url.removeprefix("https://example.test")
        if path == "/v2/tools/demo/manifests/1.0_20261003":
            attempts += 1
        active = bad_paths if attempts == 1 else paths
        return active[path]

    flaky_client = RegistryClient("example.test", transport=transport)
    monkeypatch.setattr("builder.image_fingerprint.time.sleep", sleeps.append)

    with pytest.raises(RegistryError) as exc_info:
        v2_registry.resolve_sif_with_retry(image, flaky_client)
    assert not isinstance(exc_info.value, TransientRegistryError)
    assert attempts == 1
    assert sleeps == []


def test_resolve_sif_with_retry_fails_fast_when_ambiguity_precedes_transient_404(
    monkeypatch,
):
    image, _, paths, subject, artifact = registry()
    index_path = f"/v2/tools/demo/referrers/{subject}"
    manifest_path = f"/v2/tools/demo/manifests/{artifact}"

    conflicting_manifest = paths[manifest_path].json()
    conflicting_manifest["layers"][0]["digest"] = "sha256:" + "b" * 64
    conflicting_response = response(conflicting_manifest)
    conflicting_digest = (
        "sha256:" + hashlib.sha256(conflicting_response.body).hexdigest()
    )
    missing_digest = "sha256:" + "f" * 64

    bad_paths = dict(paths)
    bad_paths[f"/v2/tools/demo/manifests/{conflicting_digest}"] = conflicting_response
    bad_paths[f"/v2/tools/demo/manifests/{missing_digest}"] = response({}, 404)
    bad_paths[index_path] = response(
        {
            "manifests": [
                {"artifactType": v2_registry.SIF_MEDIA_TYPE, "digest": artifact},
                {
                    "artifactType": v2_registry.SIF_MEDIA_TYPE,
                    "digest": conflicting_digest,
                },
                {"artifactType": v2_registry.SIF_MEDIA_TYPE, "digest": missing_digest},
            ]
        }
    )

    attempts = 0
    sleeps = []

    def transport(method, url, *args):
        nonlocal attempts
        path = url.removeprefix("https://example.test")
        if path == "/v2/tools/demo/manifests/1.0_20261003":
            attempts += 1
        active = bad_paths if attempts == 1 else paths
        return active[path]

    flaky_client = RegistryClient("example.test", transport=transport)
    monkeypatch.setattr("builder.image_fingerprint.time.sleep", sleeps.append)

    with pytest.raises(RegistryError, match="Ambiguous SIF contents") as exc_info:
        v2_registry.resolve_sif_with_retry(image, flaky_client)
    assert not isinstance(exc_info.value, TransientRegistryError)
    assert attempts == 1
    assert sleeps == []


def test_finalize_retries_new_dated_tag_and_stale_alias_readback_without_retagging(
    monkeypatch,
):
    tag_list_calls = 0
    oras_calls = []
    alias_reads = {}
    sleeps = []

    def fake_pages(*args):
        nonlocal tag_list_calls
        tag_list_calls += 1
        if tag_list_calls == 1:
            return [{"tags": ["1.0_20260101"]}]
        return [{"tags": ["1.0_20260101", "1.0_20261003"]}]

    def fake_resolve(image):
        tag = image.rpartition(":")[2]
        if tag in ("1.0", "latest"):
            alias_reads[tag] = alias_reads.get(tag, 0) + 1
            digest = (
                "sha256:" + "a" * 64 if alias_reads[tag] == 1 else "sha256:" + "b" * 64
            )
            return v2_registry.SifReference(
                image, digest, "sha256:" + "c" * 64, "sha256:" + "d" * 64
            )
        digest = "sha256:" + ("b" if tag.endswith("1003") else "a") * 64
        return v2_registry.SifReference(
            image, digest, "sha256:" + "c" * 64, "sha256:" + "d" * 64
        )

    monkeypatch.setattr(v2_registry, "registry_pages", fake_pages)
    monkeypatch.setattr(v2_registry, "resolve_credentials", lambda *args: None)
    monkeypatch.setattr(v2_registry, "resolve_sif", fake_resolve)
    monkeypatch.setattr(
        v2_registry,
        "oras_tag",
        lambda source, alias: oras_calls.append((source, alias)),
    )
    monkeypatch.setattr("builder.image_fingerprint.time.sleep", sleeps.append)

    plan = v2_registry.finalize(
        "example.test/tools/demo", "1.0", "20261003", apply=True
    )
    assert plan == {"1.0": "1.0_20261003", "latest": "1.0_20261003"}
    assert tag_list_calls == 2
    assert alias_reads == {"1.0": 2, "latest": 2}
    # Each floating tag was written only once even though readback was momentarily stale.
    assert oras_calls == [
        ("example.test/tools/demo@sha256:" + "b" * 64, "1.0"),
        ("example.test/tools/demo@sha256:" + "b" * 64, "latest"),
    ]
    assert sleeps == [15, 15, 15]


def test_audit_releases_concurrent_workers_preserve_deterministic_order(
    tmp_path, monkeypatch
):
    for tool, version, date in (
        ("alpha", "1.0.0", "20261001"),
        ("beta", "2.0.0", "20261002"),
        ("gamma", "3.0.0", "20261003"),
    ):
        (tmp_path / tool).mkdir()
        (tmp_path / tool / f"{version}.json").write_text(
            json.dumps({"apps": {f"{tool} {version}": {"version": date}}})
        )

    def resolve(image):
        return v2_registry.SifReference(
            image, "sha256:" + "1" * 64, "sha256:" + "2" * 64, "sha256:" + "3" * 64
        )

    monkeypatch.setattr(v2_registry, "resolve_sif", resolve)
    registries = ["quay.io/neurodesk", "ghcr.io/neurodesk"]
    serial_rows, serial_failed = v2_registry.audit_releases(
        tmp_path, registries, workers=1
    )
    parallel_rows, parallel_failed = v2_registry.audit_releases(
        tmp_path, registries, workers=4
    )
    assert not serial_failed
    assert not parallel_failed
    assert parallel_rows == serial_rows
    with pytest.raises(ValueError, match="workers"):
        v2_registry.audit_releases(tmp_path, registries, workers=0)


def test_summarize_and_render_audit_markdown_report():
    registries = ["quay.io/neurodesk", "ghcr.io/neurodesk"]
    rows = [
        {
            "release": "releases/oktool/1.0.0.json",
            "tag": "1.0.0_20261003",
            "registries": {
                "quay.io/neurodesk": {"layer_digest": "sha256:" + "a" * 64},
                "ghcr.io/neurodesk": {"layer_digest": "sha256:" + "a" * 64},
            },
        },
        {
            "release": "releases/legacytool/1.0.0.json",
            "tag": "1.0.0_20240101",
            "registries": {
                "quay.io/neurodesk": {"error": "Manifest ...: HTTP 401"},
                "ghcr.io/neurodesk": {"error": "No SIF referrer for ..."},
            },
        },
        {
            "release": "releases/drifttool/2.0.0.json",
            "tag": "2.0.0_20261004",
            "error": "Mirrors publish different SIF bytes",
            "registries": {
                "quay.io/neurodesk": {"layer_digest": "sha256:" + "a" * 64},
                "ghcr.io/neurodesk": {"layer_digest": "sha256:" + "b" * 64},
            },
        },
        {
            "release": "releases/emptytool/1.0.0.json",
            "error": "No published applications",
        },
    ]

    summary = v2_registry.summarize_audit(rows, registries)
    assert summary["total_entries"] == 4
    assert summary["release_directories"] == 4
    assert summary["fully_covered"] == 1
    assert summary["with_gaps"] == 3
    assert len(summary["mirror_mismatches"]) == 1
    assert summary["empty_releases"] == ["releases/emptytool/1.0.0.json"]
    assert summary["registries"]["quay.io/neurodesk"]["ok"] == 2
    assert summary["registries"]["quay.io/neurodesk"]["gaps"] == 1
    assert summary["registries"]["quay.io/neurodesk"]["error_counts"] == {"HTTP 401": 1}
    assert summary["registries"]["ghcr.io/neurodesk"]["error_counts"] == {
        "No SIF referrer": 1
    }

    markdown = v2_registry.render_audit_markdown(rows, registries, max_gap_repos=2)
    assert "# v2 Registry Coverage Audit" in markdown
    assert "## Mirror SIF mismatches" in markdown
    assert "`releases/drifttool/2.0.0.json`" in markdown
    assert "## Repositories with gaps (3)" in markdown
    assert "Showing first 2 of 3 repositories with gaps" in markdown


def test_audit_cli_writes_json_and_markdown_outputs(tmp_path, monkeypatch, capsys):
    releases = tmp_path / "releases"
    (releases / "demo").mkdir(parents=True)
    (releases / "demo/1.0.0.json").write_text(
        json.dumps({"apps": {"demo 1.0.0": {"version": "20261003"}}})
    )

    def resolve(image):
        if image.partition("/")[0] == "ghcr.io":
            raise RegistryError("Manifest demo:1.0.0_20261003: HTTP 401")
        return v2_registry.SifReference(
            image, "sha256:" + "1" * 64, "sha256:" + "2" * 64, "sha256:" + "3" * 64
        )

    monkeypatch.setattr(v2_registry, "resolve_sif", resolve)
    json_out = tmp_path / "out/v2-coverage.json"
    md_out = tmp_path / "out/v2-coverage.md"
    exit_code = v2_registry.main(
        [
            "audit",
            "--releases",
            str(releases),
            "--workers",
            "2",
            "--json-output",
            str(json_out),
            "--markdown-output",
            str(md_out),
        ]
    )
    assert exit_code == 1
    assert capsys.readouterr().out == ""
    data = json.loads(json_out.read_text(encoding="utf-8"))
    assert len(data) == 1
    assert data[0]["tag"] == "1.0.0_20261003"
    assert "# v2 Registry Coverage Audit" in md_out.read_text(encoding="utf-8")


def test_v2_registry_audit_workflow_contract_and_non_noisy_gap_handling(tmp_path):
    workflow_path = Path(".github/workflows/v2-registry-audit.yml")
    definition = yaml.safe_load(workflow_path.read_text(encoding="utf-8"))
    triggers = definition.get("on", definition.get(True))
    assert "schedule" in triggers
    assert "workflow_dispatch" in triggers
    assert definition["permissions"] == {"contents": "read"}
    assert definition["concurrency"] == {
        "group": "v2-registry-audit",
        "cancel-in-progress": False,
    }

    job = definition["jobs"]["audit"]
    assert job["runs-on"] == "ubuntu-latest"
    assert 1 <= job["timeout-minutes"] <= 120
    checkout = next(
        step
        for step in job["steps"]
        if str(step.get("uses", "")).startswith("actions/checkout@")
    )
    assert checkout["with"]["persist-credentials"] is False
    upload = next(
        step
        for step in job["steps"]
        if str(step.get("uses", "")).startswith("actions/upload-artifact@")
    )
    assert upload["if"] == "always()"
    assert upload["with"]["retention-days"] == 14

    audit_step = next(
        step for step in job["steps"] if step.get("name") == "Audit v2 release coverage"
    )
    if not shutil.which("/bin/bash"):
        pytest.skip("Bash is required to exercise workflow shell steps")

    def run_audit_step(stub: str, workdir: Path) -> subprocess.CompletedProcess[str]:
        workdir.mkdir(parents=True, exist_ok=True)
        tools = workdir / "bin"
        tools.mkdir()
        for name in ("cat", "mkdir"):
            if executable := shutil.which(name):
                (tools / name).symlink_to(executable)
        (tools / "python").symlink_to(sys.executable)
        return subprocess.run(
            ["/bin/bash", "-eo", "pipefail", "-c", stub + "\n" + audit_step["run"]],
            cwd=workdir,
            env={
                "HOME": str(workdir),
                "PATH": str(tools),
                "GITHUB_STEP_SUMMARY": str(workdir / "summary.md"),
            },
            text=True,
            capture_output=True,
            timeout=15,
        )

    # Expected gaps: non-zero exit with valid reports -> warning + exit 0
    gaps_dir = tmp_path / "gaps"
    gaps = run_audit_step(
        r"""
python() {
    mkdir -p v2-audit-report
    echo '[{"release":"releases/demo/1.0.json"}]' > v2-audit-report/v2-coverage.json
    echo '# v2 Registry Coverage Audit' > v2-audit-report/v2-coverage.md
    return 1
}
""",
        gaps_dir,
    )
    assert gaps.returncode == 0, gaps.stderr
    assert "::warning::" in gaps.stdout
    assert "# v2 Registry Coverage Audit" in (gaps_dir / "summary.md").read_text(
        encoding="utf-8"
    )

    # Crash before producing reports -> fails CI
    crash_dir = tmp_path / "crash"
    crash = run_audit_step("python() { return 2; }", crash_dir)
    assert crash.returncode == 1
    assert "::error::" in crash.stdout
