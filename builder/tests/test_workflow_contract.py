"""Exercise release workflow scripts offline and check their job boundaries."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
from fnmatch import fnmatchcase
from functools import lru_cache
from pathlib import Path

import pytest
import yaml

from builder.release_plan import plan_recipe_changes
from builder.shared_inputs import SharedInputs


@lru_cache
def workflow(name):
    return yaml.safe_load(Path(".github/workflows", f"{name}.yml").read_text())


def step(job, key):
    return next(
        item for item in job["steps"] if key in (item.get("id"), item.get("name"))
    )


@pytest.fixture
def build():
    return workflow("build-app")["jobs"]


@pytest.fixture
def promotion():
    return workflow("promote-container-candidate")["jobs"]


@pytest.fixture
def shell(tmp_path):
    """Run the actual Bash step with only local utilities and explicit service doubles."""
    tools = tmp_path / "bin"
    tools.mkdir()
    for name in (
        "cat",
        "cp",
        "mv",
        "grep",
        "head",
        "jq",
        "mkdir",
        "sed",
        "tr",
        "base64",
        "id",
        "chmod",
        "sha256sum",
    ):
        if executable := shutil.which(name):
            (tools / name).symlink_to(executable)
    (tools / "python").symlink_to(sys.executable)
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    def run(item, stubs="", **variables):
        if "jq " in item["run"] and not (tools / "jq").exists():
            pytest.skip("This workflow step requires jq")
        return subprocess.run(
            ["/bin/bash", "-eo", "pipefail", "-c", stubs + "\n" + item["run"]],
            cwd=tmp_path,
            env={
                "HOME": str(tmp_path),
                "PATH": str(tools),
                "RUNNER_TEMP": str(scratch),
                "GITHUB_WORKSPACE": str(tmp_path),
                "GITHUB_ENV": str(tmp_path / "env"),
                "GITHUB_OUTPUT": str(tmp_path / "outputs"),
                "GITHUB_STEP_SUMMARY": str(tmp_path / "summary"),
                **variables,
            },
            text=True,
            capture_output=True,
            timeout=15,
        )

    return run


def read_outputs(path):
    return dict(line.split("=", 1) for line in path.read_text().splitlines())


@pytest.mark.parametrize(
    ("variant", "container", "image", "release"),
    [
        ("", "demo", "demo_1.2.3_arm64", "1.2.3-arm64"),
        ("gpu", "demo_gpu", "demo_gpu_1.2.3", "1.2.3"),
    ],
)
def test_manual_build_carries_variant_and_architecture_through_release(
    tmp_path, build, shell, variant, container, image, release
):
    caller = workflow("manual-build")["jobs"]["build-app"]
    assert caller["with"]["variant"] == "${{ matrix.variant }}"
    assert caller["with"]["architecture"] == "${{ matrix.architecture }}"
    recipe = tmp_path / "recipes/demo"
    recipe.mkdir(parents=True)
    (recipe / "build.yaml").write_text('version: "1.2.3" # package release\n')
    configure = step(build["config"], "envars")
    assert configure["env"]["INPUT_ARCHITECTURE"] == "${{ inputs.architecture }}"
    result = shell(
        configure,
        "git() { echo abc123; }; python3() { echo 20261201; }",
        INPUT_APPLICATION="demo",
        INPUT_ARCHITECTURE="aarch64",
        INPUT_VARIANT=variant,
    )
    assert result.returncode == 0, result.stderr
    env = read_outputs(tmp_path / "env")
    outputs = read_outputs(tmp_path / "outputs")
    assert outputs["IMAGENAME"] == image
    assert outputs["RELEASE_VERSION"] == release
    assert env["CONTAINER_NAME"] == container
    for job, operation in (
        ("config", "stage"),
        ("build-image", "stage"),
        ("create-pr", "release"),
    ):
        result = shell(
            step(build[job], "generate"),
            'python3() { printf "%s\\n" "$@" > args; }',
            **env,
        )
        assert result.returncode == 0, result.stderr
        args = (tmp_path / "args").read_text().splitlines()
        assert args[:4] == ["-m", "builder", operation, "demo"]
        assert args[args.index("--architecture") + 1] == "aarch64"
        assert ("--download" in args) == (job == "build-image")
        assert ("--write" in args) == (job == "create-pr")
        if variant:
            assert args[args.index("--variant") + 1] == variant
        else:
            assert "--variant" not in args


def test_build_uses_staged_context_and_shares_cache_between_versions(
    tmp_path, shell, build
):
    context = tmp_path / "build/demo_gpu"
    context.mkdir(parents=True)
    for version in ("1.2.3", "1.3.0"):
        result = shell(
            step(build["build-image"], "Build new image"),
            r"""
git() { echo abc123; }
python3() { :; }
docker() {
    if [[ $2 == imagetools ]]; then return 0; fi
    printf '%s\n' "$@" > args
}
""",
            CONTAINER_NAME="demo_gpu",
            GH_REGISTRY="example",
            IMAGENAME=f"demo_gpu_{version}",
            BUILDDATE="20261201",
        )
        assert result.returncode == 0, result.stderr
        args = (context / "args").read_text().splitlines()
        assert (
            args[args.index("--tag") + 1]
            == f"ghcr.io/example/demo_gpu_{version}:20261201"
        )
        assert args[args.index("--build-context") + 1] == "neurocontainer-cache=./cache"
        assert (context / "cache").is_dir()
        assert (
            args[args.index("--cache-from") + 1]
            == "type=registry,ref=ghcr.io/example/demo_gpu:buildcache"
        )


@pytest.mark.parametrize(
    ("baseline", "publish"), [("new", False), ("old", True), ("", True)]
)
def test_only_changed_or_unavailable_baselines_trigger_publication(
    tmp_path, shell, build, baseline, publish
):
    job = build["build-image"]
    env = {
        "GH_REGISTRY": "example",
        "IMAGENAME": "demo_1.2.3",
        "BUILDDATE": "20261201",
        "ARCHITECTURE": "aarch64",
    }
    stubs = r"""
docker() { [[ $1 == inspect && $2 == ghcr.io/example/demo_1.2.3:20261201 ]]; }
python3() {
    case "$*" in
        *--remote*--architecture\ aarch64*demo_1.2.3:latest) echo "$BASELINE" ;;
        *--remote*) return 2 ;;
        *demo_1.2.3:20261201) echo new ;;
        *) return 2 ;;
    esac
}
"""
    remote = shell(step(job, "getfingerprint"), stubs, BASELINE=baseline, **env)
    assert remote.returncode == 0, remote.stderr
    env.update(read_outputs(tmp_path / "env"))
    assert env["IMAGE_FINGERPRINT_CACHE"] == baseline
    (tmp_path / "outputs").touch()
    local = shell(step(job, "imgcompare"), stubs, **env)
    assert local.returncode == 0, local.stderr
    assert read_outputs(tmp_path / "env")["IMAGE_FINGERPRINT_NEW"] == "new"
    assert (read_outputs(tmp_path / "outputs").get("IMGDIFFERS") == "true") == publish


@pytest.mark.parametrize("candidate", [True, False], ids=["pull-request", "post-merge"])
def test_mixed_changes_skip_release_but_planner_errors_fail(
    tmp_path, shell, promotion, candidate
):
    if candidate:
        planner = step(workflow("pr-container-candidate")["jobs"]["detect"], "detect")
        expected = {
            key: "[]"
            for key in (
                "recipes",
                "changed_recipes",
                "source_only_recipes",
                "runtime_recipes",
                "targets",
            )
        }
        path = "../trusted/tools/one_pr_release.py"
    else:
        planner = step(promotion["resolve"], "plan")
        expected = {"skip_reason": "mixed-pr", "recipes": "[]", "release_plan": "{}"}
        path = "tools/one_pr_release.py"
    stubs = r"""
git() { echo base; }
python() {
    [[ "$*" == "$PLANNER --repo-root . detect --base base --head head" ]] || return 99
    echo "$REASON" >&2
    return 23
}
"""
    env = {"BASE_SHA": "base", "HEAD_SHA": "head", "MERGE_SHA": "head", "PLANNER": path}
    result = shell(
        planner, stubs, REASON="Automated releases require a recipe-only PR.", **env
    )
    assert result.returncode == 0, result.stderr
    assert read_outputs(tmp_path / "outputs") == expected
    result = shell(planner, stubs, REASON="invalid recipe", **env)
    assert result.returncode == 23
    assert "invalid recipe" in result.stderr


def test_candidate_artifacts_identify_the_matrix_container_and_pr_head():
    candidate = workflow("pr-container-candidate")
    job = candidate["jobs"]["candidate"]
    assert (
        job["strategy"]["matrix"]["include"]
        == "${{ fromJSON(needs.detect.outputs.targets) }}"
    )
    env = step(job, "Stage and build candidate")["env"]
    for field in ("recipe", "variant", "architecture", "container"):
        assert env[field.upper()] == "${{ matrix." + field + " }}"
    for name, prefix in (
        ("Upload candidate bundle", "candidate-"),
        ("Upload compact approval report", "candidate-report-"),
    ):
        upload = step(job, name)["with"]
        assert (
            upload["name"]
            == prefix
            + "${{ matrix.container }}-${{ github.event.pull_request.head.sha }}"
        )
        assert upload["path"].startswith("source/candidate/${{ matrix.container }}/")
    assert (
        step(job, "approval_report")["env"]["DIVE_OUTCOME"]
        == "${{ steps.dive.outcome }}"
    )
    for source in (candidate, workflow("validate-recipes")):
        assert source["permissions"] == {"contents": "read"}
        assert all(
            job.get("permissions", {}).get("pull-requests") != "write"
            for job in source["jobs"].values()
        )
    assert (
        workflow("report-container-candidate")["permissions"]["pull-requests"]
        == "write"
    )


@pytest.mark.parametrize(
    "changed_path",
    [
        "recipes/tool/helper.sh",
        "macros/fixture.yaml",
        "macros/nested/helper.py",
        "builder/templates/fixture.yaml",
        "builder/templates/helper.sh",
    ],
)
def test_promotion_push_trigger_covers_planned_recipe_inputs(changed_path: str) -> None:
    workflow = yaml.safe_load(
        Path(".github/workflows/promote-container-candidate.yml").read_text()
    )
    triggers = workflow.get("on", workflow.get(True))
    fragments = {
        "builder/templates/fixture.yaml": (
            "binaries:\n  directives:\n  - include: fixture.yaml\n"
            "  - file: {name: template-helper, filename: helper.sh}\n"
        ),
        "macros/fixture.yaml": (
            "directives:\n- file: {name: macro-helper, filename: nested/helper.py}\n"
        ),
    }
    recipe = {"build": {"directives": [{"group": [{"template": {"name": "fixture"}}]}]}}
    dependencies = SharedInputs.from_recipe(recipe, fragments.get)
    plan = plan_recipe_changes(
        [changed_path],
        {"tool": recipe},
        {"tool": recipe},
        shared_dependencies={"tool": dependencies},
    )
    assert plan.candidate_recipes == ["tool"]
    assert triggers["push"]["branches"] == ["main"]
    assert any(
        fnmatchcase(changed_path, pattern) for pattern in triggers["push"]["paths"]
    )
    for unrelated in (
        "builder/recipe.py",
        "tools/one_pr_release.py",
        "releases/tool/1.0.0.json",
    ):
        assert not any(
            fnmatchcase(unrelated, pattern) for pattern in triggers["push"]["paths"]
        )


def test_promotion_waits_for_candidates_and_serializes_only_finalization(promotion):
    definition = workflow("promote-container-candidate")
    triggers = definition.get("on", definition.get(True))
    assert set(triggers) == {"push", "workflow_dispatch"}
    assert definition["permissions"] == {}
    assert "concurrency" not in definition
    wait, publish, finalize = (
        promotion[key] for key in ("await_candidate", "publish", "finalize")
    )
    assert wait["runs-on"] == "ubuntu-latest"
    assert wait["permissions"] == {"actions": "read"}
    assert "needs.resolve.outputs.should_promote == 'true'" in wait["if"]
    assert "needs.resolve.outputs.recipes != '[]'" in wait["if"]
    assert set(publish["needs"]) == {"resolve", "await_candidate"}
    assert (
        publish["strategy"]["matrix"]["artifact"]
        == "${{ fromJSON(needs.await_candidate.outputs.artifacts) }}"
    )
    assert publish["strategy"]["fail-fast"] is False
    assert "concurrency" not in publish
    assert "publish" in finalize["needs"]
    assert finalize["concurrency"]["group"] == "promote-container-and-metadata"
    assert finalize["concurrency"]["queue"] == "max"
    assert finalize["concurrency"]["cancel-in-progress"] is False

    selection = step(finalize, "Retain verified promotion selection")["with"]
    assert selection["overwrite"] is True
    sync = promotion["sync_openrecon"]
    assert "concurrency" not in sync
    assert "needs.finalize.outputs.has_openrecon == 'true'" in sync["if"]
    report = promotion["report_promotion"]
    assert "always()" in report["if"]
    assert report["permissions"] == {"pull-requests": "write"}
    assert set(report["needs"]) >= {
        "resolve",
        "await_candidate",
        "publish",
        "finalize",
        "sync_openrecon",
    }
    for job in (sync, report):
        assert "finalize" in job["needs"]
        download = step(job, "Download verified promotion selection")
        assert download["with"]["name"] == selection["name"]
        assert "run-id" not in download["with"]


@pytest.fixture
def staged(tmp_path):
    helper = Path(".github/workflows/scripts/promotion_registry.sh")
    (tmp_path / helper.parent).mkdir(parents=True)
    shutil.copyfile(helper, tmp_path / helper)
    manifest = {
        "recipe": "demo",
        "variant": "gpu",
        "container": "demo_gpu",
        "architecture": "x86_64",
        "version": "1.2.3",
        "build_date": "20261201",
        "docker_archive": "image.tar",
        "candidate_tag": "local:tested",
        "sif": "demo.sif",
        "sif_sha256": "a" * 64,
    }
    (tmp_path / "verified-manifests.json").write_text(json.dumps([manifest]))
    (tmp_path / "promotion-metadata").mkdir()
    bundle = tmp_path / "promotion-bundle/demo_gpu"
    bundle.mkdir(parents=True)
    (bundle / "demo.sif").write_bytes(b"tested image")
    return {"GH_REGISTRY": "example", "DOCKERHUB_ORG": "mirror", "HEAD_SHA": "abc123"}


@pytest.mark.parametrize("permanent", [False, True])
def test_staging_retries_required_pushes_and_tolerates_optional_mirror_failure(
    shell, tmp_path, promotion, staged, permanent
):
    publish = step(
        promotion["publish"],
        "Publish exact tested Docker archive to unique staging tags",
    )
    result = shell(
        publish,
        r"""
sleep() { :; }
rm() { :; }
docker() {
    echo "$*" >> calls
    [[ $1 == push ]] || return 0
    case "$2" in
        ghcr.io/example/demo_gpu:*)
            [[ $PERMANENT == yes ]] && return 1
            [[ -e retry ]] || { echo retry > retry; return 1; } ;;
        docker.io/*|registry.rc.nectar.org.au/*) return 1 ;;
    esac
}
""",
        PERMANENT="yes" if permanent else "no",
        **staged,
    )
    calls = (tmp_path / "calls").read_text().splitlines()
    assert "load --input promotion-bundle/demo_gpu/image.tar" in calls
    legacy = "ghcr.io/example/demo_gpu_1.2.3:candidate-abc123"
    target = "ghcr.io/example/demo_gpu:candidate-abc123"
    for image in (legacy, target):
        assert f"tag local:tested {image}" in calls
        assert f"push {image}" in calls
    assert calls.count(f"push {target}") >= 2
    if permanent:
        assert result.returncode != 0
        registries = {
            argument.partition("/")[0]
            for line in calls
            for argument in line.split()[1:]
            if "/" in argument
        }
        assert "quay.io" not in registries
    else:
        assert result.returncode == 0, result.stderr
        assert "push docker.io/mirror/demo_gpu_1.2.3:candidate-abc123" in calls
        assert "push quay.io/neurodesk/demo_gpu:candidate-abc123" in calls


def test_verified_staging_digests_are_used_for_sif_signing_and_final_tags(
    tmp_path, shell, promotion, staged
):
    digests = {
        "GHCR_DIGEST": "sha256:" + "1" * 64,
        "LEGACY_DIGEST": "sha256:" + "2" * 64,
        "QUAY_DIGEST": "sha256:" + "3" * 64,
    }
    # Simulate a transient empty resolve and one failed attach and tag.
    stubs = r"""
curl() { :; }
sha256sum() { cat >/dev/null; }
sudo() { :; }
rm() { :; }
sleep() { :; }
aws() { :; }
python() {
    echo "$*" >> "$GITHUB_WORKSPACE/calls"
    if [[ $2 == builder.oci_labels ]]; then printf '%s\0' --annotation 'key=two words'; fi
}
oras() {
    echo "$*" >> "$GITHUB_WORKSPACE/calls"
    if [[ ! -e "$GITHUB_WORKSPACE/$1" ]]; then
        echo retry > "$GITHUB_WORKSPACE/$1"
        [[ $1 == resolve ]]
        return
    fi
    if [[ $1 == resolve ]]; then
        case "$2" in
            ghcr.io/example/demo_gpu:*) echo "$GHCR_DIGEST" ;;
            ghcr.io/example/demo_gpu_1.2.3:*) echo "$LEGACY_DIGEST" ;;
            quay.io/*) echo "$QUAY_DIGEST" ;;
        esac
    elif [[ $1 == attach ]]; then
        [[ $4 == --annotation && $5 == 'key=two words' && -s demo.sif ]]
    fi
}
"""
    for job, name in (
        ("publish", "Attach tested SIF to staged OCI images"),
        ("publish", "Sign and verify accepted artifacts"),
        ("finalize", "Finalize public Docker tags from staged manifests"),
    ):
        result = shell(
            step(promotion[job], name), stubs, **staged, **digests, MERGE_SHA="merged"
        )
        assert result.returncode == 0, result.stdout + result.stderr
    calls = (tmp_path / "calls").read_text().splitlines()
    for registry, digest in (
        ("ghcr.io/example", digests["GHCR_DIGEST"]),
        ("quay.io/neurodesk", digests["QUAY_DIGEST"]),
    ):
        repository = f"{registry}/demo_gpu"
        subject = f"{repository}@{digest}"
        assert any(line.startswith("attach ") and subject in line for line in calls)
        assert any(
            f"resolve {repository}:candidate-abc123" in line
            and "--expected-sha256 " + "a" * 64 in line
            for line in calls
        )
        assert f"tag {subject} 1.2.3_20261201" in calls
        assert (
            f"-m tools.v2_registry finalize {repository} 1.2.3 20261201 --apply"
            in calls
        )
    assert any(
        "tools.sign_promotion" in line
        and "--merge-sha merged" in line
        and f"--image ghcr.io/example/demo_gpu@{digests['GHCR_DIGEST']}" in line
        for line in calls
    )
    assert (
        f"tag ghcr.io/example/demo_gpu_1.2.3@{digests['LEGACY_DIGEST']} latest" in calls
    )


def test_finalization_rechecks_merge_before_the_verified_commit(
    tmp_path, shell, promotion
):
    job = promotion["finalize"]
    assert step(job, "Checkout trusted main")["with"]["persist-credentials"] is False
    token = step(job, "metadata-token")
    assert token["with"]["client-id"] == "${{ secrets.NEUROCONTAINERS_RELEASE_APP_ID }}"
    assert "app-id" not in token["with"]
    commit = step(job, "Commit generated release metadata directly to main")
    assert (
        job["steps"].index(
            step(job, "Finalize public SIF object names with server-side copies")
        )
        < job["steps"].index(token)
        < job["steps"].index(commit)
    )
    assert commit["env"]["RELEASE_TOKEN"] == "${{ steps.metadata-token.outputs.token }}"
    metadata = tmp_path / "promotion-metadata/verified-manifest-demo.json"
    metadata.parent.mkdir()
    metadata.write_text('[{"container":"demo"}]')
    for item in (step(job, "select"), commit):
        assert item["env"]["MERGE_SHA"] == "${{ needs.resolve.outputs.merge_sha }}"
        result = shell(
            item,
            r"""
python() { echo "$*" >> calls; }
git() {
    if [[ $1 == fetch || $1 == merge ]]; then echo "$1" >> calls; fi
}
""",
            ARTIFACTS="[{}]",
            MERGE_SHA="merged",
            HEAD_SHA="candidate",
            PR_NUMBER="123",
            RELEASE_TOKEN="fixture",
        )
        assert result.returncode == 0, result.stderr
    calls = (tmp_path / "calls").read_text().splitlines()
    assert "select-current-metadata" in calls[0] and "--merge-sha merged" in calls[0]
    fetch, merge, verify, materialize, publish = calls[-5:]
    assert (fetch, merge) == ("fetch", "merge")
    assert "verify-metadata" in verify and "--merge-sha merged" in verify
    assert "materialize" in materialize
    assert publish.startswith("tools/github_verified_commit.py --branch main ")


def test_promotion_writes_main_only_through_verified_commits(promotion):
    scripts = [
        item.get("run", "")
        for job in promotion.values()
        for item in job.get("steps", [])
    ]
    assert not [run for run in scripts if re.search(r"\bgit\b.*\b(commit|push)\b", run)]
    assert sum("tools/github_verified_commit.py" in run for run in scripts) == 1


def test_manual_and_promoted_openrecon_sync_use_the_same_concrete_release(
    tmp_path, shell, promotion, build
):
    selection = tmp_path / "promotion-selection"
    selection.mkdir()
    release = {
        "recipe": "demo",
        "variant": "gpu",
        "version": "1.2.3",
        "architecture": "x86_64",
        "openrecon": True,
    }
    (selection / "promotion-selection.json").write_text(
        json.dumps(
            [
                release,
                {**release, "architecture": "aarch64"},
                {**release, "openrecon": False},
            ]
        )
    )
    for item in (
        step(build["create-pr"], "Create OpenRecon Pull Request"),
        step(promotion["sync_openrecon"], "Sync OpenRecon metadata"),
    ):
        result = shell(
            item,
            'gh() { :; }; python() { echo "$*"; }',
            APPLICATION="demo",
            VARIANT="gpu",
            CONTAINER_VERSION="1.2.3",
        )
        assert result.returncode == 0, result.stderr
        assert result.stdout.splitlines() == [
            "tools/sync_openrecon.py --recipe demo --variant gpu --version 1.2.3 --dispatch-unchanged"
        ]


def test_secret_bearing_release_jobs_export_only_scalar_outputs() -> None:
    allowed = {
        ("promote-container-candidate.yml", "finalize"): {
            "finalized_count": "${{ steps.select.outputs.finalized_count }}",
            "has_openrecon": "${{ steps.select.outputs.has_openrecon }}",
        },
        ("build-app.yml", "build-image"): {
            "IMGDIFFERS": "${{ steps.imgcompare.outputs.IMGDIFFERS }}",
        },
    }
    observed: dict[tuple[str, str], dict[str, object]] = {}
    for workflow_name in (
        "build-app.yml",
        "promote-container-candidate.yml",
        "pr-container-candidate.yml",
        "report-container-candidate.yml",
    ):
        data = yaml.safe_load(Path(".github/workflows", workflow_name).read_text())
        for job_name, job in data.get("jobs", {}).items():
            serialized = yaml.safe_dump(job)
            outputs = job.get("outputs")
            if outputs and (
                "secrets." in serialized or job.get("secrets") == "inherit"
            ):
                observed[(workflow_name, job_name)] = dict(outputs)
    assert observed == allowed


def test_recipe_ci_runs_the_fresh_variant_and_propagates_test_failure(tmp_path, shell):
    definition = workflow("recipes-ci")
    assert definition["permissions"] == {"contents": "read"}
    job = definition["jobs"]["verify"]
    convert = step(job, "Convert the freshly built image for runtime tests")
    run = step(job, "Run deploy checks and the recipe runtime suite")
    assert convert["if"] == run["if"] == "inputs.run-tests"
    assert not run.get("continue-on-error")
    env = {
        "RECIPE": "demo",
        "CONTAINER": "demo_gpu",
        "VERSION": "1.2.3",
        "NEURO_CI_IMAGE": "local:tested",
    }
    result = shell(
        convert,
        r"""
go() {
    while [[ $1 != -o && $# -gt 0 ]]; do shift; done
    cat > "$2" <<'SH'
#!/bin/bash
cat > "$2"
SH
    chmod +x "$2"
}
docker() { [[ $1 == save && $2 == local:tested ]] && echo fresh-image; }
""",
        **env,
    )
    assert result.returncode == 0, result.stderr
    result = shell(run, 'python() { printf "%s\\n" "$@" > args; return 23; }', **env)
    assert result.returncode == 23, result.stderr
    args = (tmp_path / "args").read_text().splitlines()
    assert args[:2] == ["-m", "workflows.release_test_runner"]
    assert args[args.index("--test-config") + 1] == "recipes/demo/fulltest.yaml"
    candidate = tmp_path / args[args.index("--candidate-container") + 1]
    assert candidate.name == "demo_gpu_1.2.3.simg"
    assert candidate.read_text().strip() == "fresh-image"


def test_release_pr_labels_the_created_url_and_skips_unchanged_metadata(
    tmp_path, shell, build
):
    create = step(build["create-pr"], "Create Release File Pull Request")
    for changed in (True, False):
        calls_file = tmp_path / "calls"
        if calls_file.exists():
            calls_file.unlink()
        result = shell(
            create,
            r"""
date() { echo 20261201-120000; }
git() {
    case "$1" in
        ls-files) return 1 ;;
        status) [[ $CHANGED == 1 ]] && echo "?? releases/demo_gpu/1.2.3.json" || true ;;
        commit|push) echo "unexpected git $1" >&2; return 9 ;;
    esac
}
python3() { echo "python3 $*" >> calls; }
gh() {
    if [[ $1 == pr && $2 == create ]]; then
        [[ "$*" != *--label* ]] || return 2
        echo created >> calls
        echo https://example.test/pull/123
    fi
}
bash() { echo "$*" >> calls; }
""",
            CHANGED=str(int(changed)),
            CONTAINER_NAME="demo_gpu",
            CONTAINER_VERSION="1.2.3",
            RELEASE_CONTENT='{"apps": {}}',
        )
        assert result.returncode == 0, result.stderr
        assert json.loads((tmp_path / "releases/demo_gpu/1.2.3.json").read_text()) == {
            "apps": {}
        }
        if changed:
            calls = calls_file.read_text().splitlines()
            assert calls[0].startswith(
                "python3 tools/github_verified_commit.py --branch release/demo_gpu-1.2.3-20261201-120000 --create-branch --token-env GH_TOKEN --path releases/demo_gpu/1.2.3.json "
            )
            assert calls[-2:] == [
                "created",
                "workflows/add_pr_labels_with_retry.sh https://example.test/pull/123 automated release",
            ]
        else:
            assert not calls_file.exists()


def test_process_issues_uses_verified_commit_with_co_author(tmp_path, shell):
    job = workflow("process-issues")["jobs"]["process-contribution"]
    commit_step = step(job, "Commit recipe change to new branch")
    result = shell(
        commit_step,
        r"""
python() { printf '%s\n' "$@" > args; }
""",
        BRANCH_NAME="contribution-42-demo",
        RECIPE_ACTION="add",
        RECIPE_NAME="demo",
        FILE_PATH="recipes/demo/build.yaml",
        ISSUE_NUMBER="42",
        ISSUE_LOGIN="alice",
        ISSUE_USER_ID="12345",
        GITHUB_TOKEN="tok",
    )
    assert result.returncode == 0, result.stderr
    assert (tmp_path / "args").read_text().splitlines() == [
        "tools/github_verified_commit.py",
        "--branch",
        "contribution-42-demo",
        "--create-branch",
        "--token-env",
        "GITHUB_TOKEN",
        "--path",
        "recipes/demo/build.yaml",
        "--message",
        "Add recipe for demo from issue #42",
        "--body",
        "Co-authored-by: alice <12345+alice@users.noreply.github.com>",
    ]


def test_neurocontainers_workflows_never_git_commit_or_push():
    """Every workflow writing commits to neurocontainers must use verified commits.

    update-apps-json.yml is the only allowed git commit/push workflow because it
    targets the external neurodesk/neurocommand repository queue branch.
    """
    offenders = []
    for path in sorted(Path(".github/workflows").glob("*.yml")):
        if path.name == "update-apps-json.yml":
            continue
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
        for job_name, job in (data.get("jobs") or {}).items():
            for item in job.get("steps") or []:
                run_script = item.get("run", "")
                if re.search(r"\bgit\b[^\n]*\b(commit|push)\b", run_script):
                    offenders.append(f"{path.name}:{job_name}:{item.get('name', '')}")
    assert offenders == []


def test_optional_mirrors_and_skip_simg_apply_to_their_downstream_jobs(build):
    for mirror in ("push-nectar-registry", "upload-nectar"):
        assert build[mirror]["continue-on-error"] is True
    assert not build["upload-s3"].get("continue-on-error")
    assert build["build-simg"]["runs-on"] == "${{ fromJSON(inputs.runner) }}"
    for job in ("build-simg", "upload-s3", "upload-nectar"):
        assert "inputs.skip_simg_build != 'true'" in build[job]["if"]


def test_simg_build_provisions_the_cache_and_tmp_paths_it_exports(
    tmp_path, shell, build
):
    result = shell(
        step(build["build-simg"], "base-path"), 'sudo() { echo "$*" >> calls; }'
    )
    assert result.returncode == 0, result.stderr
    env = read_outputs(tmp_path / "env")
    base = read_outputs(tmp_path / "outputs")["base_path"]
    paths = (tmp_path / "calls").read_text().splitlines()[0].split()
    for suffix, path in (("CACHEDIR", "cache"), ("TMPDIR", "tmp")):
        expected = f"{base}/apptainer/{path}"
        assert env[f"APPTAINER_{suffix}"] == env[f"SINGULARITY_{suffix}"] == expected
        assert expected in paths


def test_release_dive_records_a_failed_analysis_without_blocking_release_tests(
    tmp_path, shell
):
    job = workflow("test-release-pr")["jobs"]["test-containers"]
    release = tmp_path / "release.json"
    release.write_text(
        json.dumps({"apps": {"tool": {"version": "20261201", "image": "Tool_arm64"}}})
    )
    result = shell(
        step(job, "dive"),
        r"""
docker() {
    if [[ $1 == pull ]]; then return 0; fi
    echo "$*" > docker-args
    echo 'Result:FAIL'
    return 1
}
""",
        RECIPE="demo",
        VERSION="1.2.3",
        RELEASE_FILE=str(release),
        DIVE_IMAGE="dive",
        DOCKER_HOST="unix:///tmp/fixture.sock",
    )
    assert result.returncode == 0, result.stderr
    image = "ghcr.io/neurodesk/tool_arm64:20261201"
    args = (tmp_path / "docker-args").read_text().split()
    assert image in args and "/tmp/fixture.sock:/var/run/docker.sock" in args
    assert read_outputs(tmp_path / "outputs") == {
        "status": "failed",
        "image": image,
        "exit_code": "1",
    }
    assert (tmp_path / "builder/dive-status-demo.txt").read_text().strip() == "failed"


@pytest.mark.parametrize("changed", [True, False])
def test_apps_sync_queues_one_consolidated_branch_or_dispatches_webapps(
    tmp_path, shell, changed
):
    definition = workflow("update-apps-json")
    push = definition.get("on", definition.get(True))["push"]
    assert push["branches"] == ["main"]
    for changed_path in ("releases/demo/1.2.3.json", "recipes/demo/build.yaml"):
        assert any(fnmatchcase(changed_path, pattern) for pattern in push["paths"])
    target = tmp_path / "neurocommand/neurodesk"
    target.mkdir(parents=True)
    (tmp_path / "apps.json").write_text('{"demo":{}}')
    result = shell(
        step(definition["jobs"]["update-apps-json"], "Push consolidated update branch"),
        r"""
gh() { echo "gh $*" >> "$HOME/calls"; }
git() {
    echo "git $*" >> "$HOME/calls"
    if [[ $1 == diff ]]; then return "$CHANGED"; fi
}
python() { echo "python $*" >> "$HOME/calls"; }
""",
        CHANGED=str(int(changed)),
    )
    assert result.returncode == 0, result.stderr
    assert json.loads((target / "apps.json").read_text()) == {"demo": {}}
    calls = (tmp_path / "calls").read_text().splitlines()
    assert any(
        "--apps-json neurodesk/apps.json --icons-dir neurodesk/icons" in line
        for line in calls
    )
    assert not any(line.startswith("gh pr create") for line in calls)
    if changed:
        assert "git add neurodesk/apps.json neurodesk/icons" in calls
        assert calls[-1] == "git push --force origin update-apps-json"
    else:
        assert not any(line.startswith("git push") for line in calls)
        assert "event_type=webapps-update" in calls[-1]


def test_candidate_converts_the_saved_archive_and_detects_post_test_changes(
    tmp_path, shell
):
    job = workflow("pr-container-candidate")["jobs"]["candidate"]
    result = shell(
        step(job, "Create immutable candidate files"),
        r"""
df() { :; }
docker() {
    case "$1" in
        save) printf archive > "$4" ;;
        rmi) test -s candidate/demo/image.tar && echo removed > released ;;
        builder) test -f released && echo pruned >> released ;;
    esac
}
apptainer() {
    grep -q pruned released && cat "${3#docker-archive://}" > "$2"
}
""",
        CONTAINER="demo",
        CANDIDATE_TAG="local:tested",
        DOCKER_ARCHIVE="image.tar",
        SIF="demo.sif",
        APPTAINER_TMPDIR=str(tmp_path),
    )
    assert result.returncode == 0, result.stderr
    verify = step(job, "Verify candidate artifacts unchanged by tests")
    assert shell(verify).returncode == 0
    for name in ("image.tar", "demo.sif"):
        artifact = tmp_path / "candidate/demo" / name
        assert not artifact.stat().st_mode & 0o222
        artifact.chmod(0o644)
        original = artifact.read_bytes()
        artifact.write_bytes(b"changed")
        assert shell(verify).returncode != 0
        artifact.write_bytes(original)


def test_release_tests_select_native_runners_and_keep_artifacts_separate() -> None:

    workflow = yaml.safe_load(Path(".github/workflows/test-release-pr.yml").read_text())
    job = workflow["jobs"]["test-containers"]
    assert " ".join(job["runs-on"].split()) == (
        "${{ matrix.release.architecture == 'aarch64' && "
        "(github.event.pull_request.head.repo.full_name == github.repository && "
        "'ibm-arm-runners' || 'ubuntu-24.04-arm') || 'neurodesk-arcrunner-release-test' }}"
    )
    assert job["strategy"]["matrix"]["release"] == (
        "${{ fromJson(needs.detect-changes.outputs.modified-releases) }}"
    )
    steps = {step["name"]: step for step in job["steps"]}
    dependencies = steps["Install dependencies"]["run"]
    assert steps["Checkout trusted base"]["with"]["ref"] == (
        "${{ github.event.pull_request.base.sha }}"
    )
    assert steps["Checkout trusted base"]["with"]["path"] == "trusted"
    assert "pip install -r ../trusted/requirements.txt" in dependencies
    assert "sudo apt-get install -y git-annex" in dependencies
    assert "datalad-installer" not in dependencies
    assert (
        steps["Install Apptainer"]["uses"]
        == "./trusted/.github/actions/setup-apptainer"
    )
    dive_step = steps["Analyze image layer waste with Dive"]
    assert dive_step["env"]["PYTHONPATH"] == "${{ github.workspace }}/trusted"
    assert dive_step["env"]["PYTHONSAFEPATH"] == "1"
    assert (
        "${GITHUB_WORKSPACE}/trusted/.github/.dive-ci.yml:/tmp/.dive-ci.yml:ro"
        in dive_step["run"]
    )
    test_step = steps["Run container tests"]
    assert test_step["env"]["PYTHONPATH"] == "${{ github.workspace }}/trusted"
    assert test_step["env"]["PYTHONSAFEPATH"] == "1"
    assert steps["Upload test results"]["with"]["name"] == (
        "test-results-${{ matrix.release.name }}-${{ matrix.release.version }}"
    )
    summary_steps = workflow["jobs"]["summarize-results"]["steps"]
    assert summary_steps[0]["with"]["merge-multiple"] is False


def test_release_summary_counts_single_and_multiple_artifact_layouts(tmp_path) -> None:

    workflow = yaml.safe_load(Path(".github/workflows/test-release-pr.yml").read_text())
    steps = workflow["jobs"]["summarize-results"]["steps"]
    script = next(step["run"] for step in steps if step.get("id") == "summary")
    # download-artifact extracts a single match directly into path, while
    # multiple matches use per-artifact directories with merge-multiple=false.
    for layout in ("single", "multiple", "missing"):
        workspace = tmp_path / layout
        workspace.mkdir()
        folder = workspace / "test-results"
        folder.mkdir()
        expected_total = 0 if layout == "missing" else (1 if layout == "single" else 2)
        for index in range(expected_total):
            destination = (
                folder if layout == "single" else folder / f"test-results-tool{index}"
            )
            destination.mkdir(exist_ok=True)
            (destination / f"test-results-tool{index}.json").write_text(
                json.dumps({"failed": index})
            )
            (destination / f"dive-status-tool{index}.txt").write_text(
                "passed" if index == 0 else "failed"
            )
        output = workspace / "outputs"
        subprocess.run(
            ["bash", "-e", "-c", script],
            cwd=workspace,
            env={**os.environ, "GITHUB_OUTPUT": str(output)},
            check=True,
            capture_output=True,
            text=True,
        )
        values = dict(line.split("=", 1) for line in output.read_text().splitlines())
        assert int(values["total"]) == expected_total
        assert int(values["passed"]) == (0 if layout == "missing" else 1)
        assert int(values["failed"]) == (0 if layout == "single" else 1)
        assert int(values["wasted_space"]) == (1 if layout == "multiple" else 0)


def select_runner(job: dict, **context: object) -> str:
    """Evaluate a runs-on expression for the given GitHub context values."""
    expression = " ".join(job["runs-on"].split())
    assert expression.startswith("${{") and expression.endswith("}}")
    expression = expression[3:-2].replace("&&", " and ").replace("||", " or ")
    expression = re.sub(r"!(?!=)", " not ", expression)
    expression = re.sub(
        r"\b(?:github|matrix|inputs)\.[\w.*-]+",
        lambda name: f"context[{name[0]!r}]",
        expression,
    )
    values = {
        "github.repository": "neurodesk/neurocontainers",
        "github.event_name": "pull_request",
        "github.event.pull_request.head.repo.full_name": "neurodesk/neurocontainers",
        "github.event.pull_request.head.ref": "update-demo",
        "github.event.pull_request.labels.*.name": [],
        "matrix.architecture": "aarch64",
        "inputs.x86-runner": "selected-x86-pool",
        **context,
    }
    return eval(  # noqa: S307 - the expression comes from this repository.
        expression,
        {"__builtins__": {}},
        {
            "context": values,
            "contains": lambda items, item: item in items,
            "startsWith": lambda text, prefix: text.startswith(prefix),
        },
    )


@pytest.mark.parametrize(
    ("workflow_name", "job_name"),
    [("recipes-ci", "verify"), ("pr-container-candidate", "candidate")],
)
def test_externally_authored_arm64_pull_requests_avoid_the_internal_pool(
    workflow_name: str, job_name: str
) -> None:
    job = workflow(workflow_name)["jobs"][job_name]
    head = "github.event.pull_request.head"
    assert select_runner(job) == "ibm-arm-runners"
    assert select_runner(job, **{f"{head}.ref": "fix-contribution-1"}) == (
        "ibm-arm-runners"
    )
    for external in (
        {f"{head}.repo.full_name": "someone/neurocontainers"},
        {f"{head}.ref": "contribution-42-demo"},
    ):
        assert select_runner(job, **external) == "ubuntu-24.04-arm"


def test_recipe_ci_dispatch_uses_the_internal_arm64_pool_only_upstream() -> None:
    job = workflow("recipes-ci")["jobs"]["verify"]
    dispatch = {
        "github.event_name": "workflow_dispatch",
        "github.event.pull_request.head.repo.full_name": "",
        "github.event.pull_request.head.ref": "",
    }
    assert select_runner(job, **dispatch) == "ibm-arm-runners"
    fork = {**dispatch, "github.repository": "someone/neurocontainers"}
    assert select_runner(job, **fork) == "ubuntu-24.04-arm"
    x86 = {**dispatch, "matrix.architecture": "x86_64"}
    assert select_runner(job, **x86) == "selected-x86-pool"


def test_recipe_ci_runs_repository_code_only_from_the_trusted_checkout() -> None:
    for job in workflow("recipes-ci")["jobs"].values():
        checkouts = {
            item["with"]["path"]: item["with"]
            for item in job["steps"]
            if item.get("uses", "").startswith("actions/checkout@")
        }
        assert set(checkouts) == {"trusted", "source"}
        assert "pull_request.base.sha" in checkouts["trusted"]["ref"]
        assert "repository" not in checkouts["trusted"]
        assert "pull_request.head.sha" in checkouts["source"]["ref"]
        for item in checkouts.values():
            assert item["persist-credentials"] is False
        for item in job["steps"]:
            if item.get("uses", "").startswith("./"):
                assert item["uses"].startswith("./trusted/")
            run = item.get("run", "")
            # pip runs from the workspace root, which holds only the checkouts.
            if "python" in run and "pip install" not in run:
                assert item["env"]["PYTHONPATH"] == "${{ github.workspace }}/trusted"
                assert item["env"]["PYTHONSAFEPATH"] == "1"


def test_build_app_jobs_declare_their_own_token_permissions() -> None:
    definition = workflow("build-app")
    assert definition["permissions"] == {}
    for name, job in definition["jobs"].items():
        assert job.get("permissions"), f"{name} must declare permissions"
    assert definition["jobs"]["config"]["permissions"] == {"contents": "read"}
    assert definition["jobs"]["build-image"]["permissions"] == {
        "contents": "read",
        "packages": "write",
    }


@pytest.mark.parametrize(
    ("differs", "force", "advances_latest"),
    [("true", "", True), ("", "true", True), ("", "false", False)],
)
def test_ghcr_latest_moves_only_for_changed_or_forced_images(
    tmp_path, shell, build, differs, force, advances_latest
):
    result = shell(
        step(build["build-image"], "Push to GHCR"),
        'docker() { echo "$*" >> calls; }',
        GH_REGISTRY="neurodesk",
        IMAGENAME="demo_1.0.0",
        BUILDDATE="20270101",
        IMGDIFFERS=differs,
        FORCE_PUSH_GHCR=force,
    )
    assert result.returncode == 0, result.stderr
    calls = (tmp_path / "calls").read_text().splitlines()
    assert calls[0] == "push ghcr.io/neurodesk/demo_1.0.0:20270101"
    assert ("push ghcr.io/neurodesk/demo_1.0.0:latest" in calls) is advances_latest


@pytest.mark.parametrize(
    ("workflow", "job_name"),
    [
        ("recipes-ci", "verify"),
        ("cold-build-validation", "verify"),
        ("test-setup-apptainer", "native-smoke"),
    ],
)
def test_fusion_arm64_routing_and_fork_fallback(workflow: str, job_name: str) -> None:
    path = Path(f".github/workflows/{workflow}.yml")
    job = yaml.safe_load(path.read_text())["jobs"][job_name]
    routing = " ".join(job["runs-on"].split())
    assert "github.repository == 'neurodesk/neurocontainers'" in routing
    if workflow == "cold-build-validation":
        assert "matrix.architecture == 'aarch64' && 'ibm-arm-runners'" in routing
        assert "matrix.architecture == 'aarch64' && 'ubuntu-24.04-arm'" in routing
    elif workflow == "test-setup-apptainer":
        assert routing.startswith(
            "${{ matrix.architecture == 'aarch64' && "
            "(github.repository == 'neurodesk/neurocontainers' && "
            "(github.event_name != 'pull_request' || "
            "github.event.pull_request.head.repo.full_name == github.repository) && "
            "'ibm-arm-runners' || 'ubuntu-24.04-arm') || "
        )
    for step in job["steps"]:
        if step.get("uses", "").startswith("useblacksmith/"):
            assert "matrix.architecture != 'aarch64'" in step["if"]


def test_candidate_arm64_uses_fusion_regardless_of_labels() -> None:
    path = Path(".github/workflows/pr-container-candidate.yml")
    job = yaml.safe_load(path.read_text())["jobs"]["candidate"]
    labels = {"github.event.pull_request.labels.*.name": ["ci-blacksmith-x86"]}
    assert select_runner(job, **labels) == "ibm-arm-runners"
    assert "ci-github-arm" not in job["runs-on"]
    assert "ci-blacksmith-x86" in job["runs-on"]


@pytest.mark.parametrize(
    ("choice", "expected_x86"),
    [
        ("ibm-arm-runners", "blacksmith-8vcpu-ubuntu-2404"),
        (
            "neurodesk-syd-arcrunner-neurocontainers",
            "neurodesk-syd-arcrunner-neurocontainers",
        ),
    ],
)
def test_manual_build_routes_arm64_to_fusion(
    tmp_path: Path, choice: str, expected_x86: str
) -> None:

    workflow = yaml.safe_load(Path(".github/workflows/manual-build.yml").read_text())
    steps = workflow["jobs"]["list-apps"]["steps"]
    select = next(step for step in steps if step.get("id") == "select_runner")
    output = tmp_path / "output"
    subprocess.run(
        ["bash", "-euc", select["run"]],
        env={
            "GITHUB_REPOSITORY": "neurodesk/neurocontainers",
            "CHOICE": choice,
            "GITHUB_OUTPUT": str(output),
        },
        check=True,
    )
    values = dict(line.split("=", 1) for line in output.read_text().splitlines())
    assert json.loads(values["default_runner"]) == expected_x86
    assert json.loads(values["arm64_runner"]) == "ibm-arm-runners"


def test_recipes_ci_expands_only_the_fusion_arm64_matrix_limit() -> None:
    path = Path(".github/workflows/recipes-ci.yml")
    strategy = yaml.safe_load(path.read_text())["jobs"]["verify"]["strategy"]
    assert strategy["max-parallel"] == (
        "${{ github.repository == 'neurodesk/neurocontainers' && "
        "inputs.architecture == 'arm64' && 30 || 8 }}"
    )
