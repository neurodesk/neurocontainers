"""Exercise staged promotion without downloading or publishing images."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from types import SimpleNamespace

import pytest
import yaml

from fake_github_graphql import fake_github
from tools import github_verified_commit
from tools import one_pr_release as release


WORKFLOW = yaml.safe_load(
    Path(".github/workflows/promote-container-candidate.yml").read_text()
)


def workflow_step(name, job="finalize"):
    return next(
        step for step in WORKFLOW["jobs"][job]["steps"] if step.get("name") == name
    )


def test_finalize_checks_out_current_main_for_supersession_detection():
    checkout = workflow_step("Checkout trusted main", job="finalize")
    assert checkout["with"]["ref"] == "main"
    assert checkout["with"]["fetch-depth"] == 0
    assert checkout["with"]["persist-credentials"] is False


@pytest.fixture
def staged(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    root.mkdir()
    monkeypatch.setattr(release, "REPO_ROOT", root)
    monkeypatch.delenv("GITHUB_OUTPUT", raising=False)
    git = release.run_git
    git("init", "-b", "main")
    git("config", "user.name", "test")
    git("config", "user.email", "test@example.com")
    shared = root / "macros" / "common"
    shared.mkdir(parents=True)
    (shared / "neurodocker.yaml").write_text("[]\n")
    names = ("qsmxt", "vesselboost", "synthseg")
    for name in names:
        directory = root / "recipes" / name
        directory.mkdir(parents=True)
        (directory / "build.yaml").write_text(
            yaml.safe_dump(
                {
                    "name": name,
                    "version": "1.2.3",
                    "architectures": ["x86_64"],
                    "categories": ["programming"],
                    "build": {
                        "kind": "neurodocker",
                        "base-image": "ubuntu:24.04",
                        "pkg-manager": "apt",
                        "directives": [{"include": "common/neurodocker.yaml"}],
                    },
                }
            )
        )
        (directory / "adapter.py").write_text("originals_before_failure = True\n")
        (directory / "OpenReconLabel.json").write_text(
            json.dumps({"name": name, "reconstruction": {"injector": "ismrmrd"}})
        )
    git("add", ".")
    git("commit", "-m", "Merge tested recipes")
    merge = git("rev-parse", "HEAD")
    bundle = tmp_path / "previews"
    manifests = []
    for name in names:
        directory = bundle / name
        directory.mkdir(parents=True)
        info = release.inspect_recipe(name, merge)
        for field in ("docker_archive", "sif"):
            (directory / info[field]).write_bytes(b"small candidate fixture")
        release.command_manifest(
            SimpleNamespace(
                recipe=name,
                variant="",
                head_sha=merge,
                pr_number=42,
                candidate_dir=str(directory),
            )
        )
        manifests.append(release.verify_candidate(directory, merge, 42, merge))
        for field in ("docker_archive", "sif"):
            (directory / info[field]).unlink()
    path = tmp_path / "published.json"
    path.write_text(json.dumps(manifests))
    return SimpleNamespace(
        root=root,
        bundle=bundle,
        path=path,
        manifests=manifests,
        head=merge,
        merge=merge,
        git=git,
    )


def supersede(staged, *names):
    for name in names:
        (staged.root / "recipes" / name / "adapter.py").write_text("new_image = True\n")
    staged.git("commit", "-am", "Merge later image changes")


def test_current_recipes_survive_a_sibling_supersession(staged):
    supersede(staged, "synthseg")
    manifests = release.verify_published_metadata(
        staged.bundle,
        staged.path,
        staged.head,
        42,
        staged.merge,
        exclude_superseded=True,
    )
    assert [manifest["container"] for manifest in manifests] == ["qsmxt", "vesselboost"]


def select(staged):
    output = staged.path.with_name("selected.json")
    release.command_select_current_metadata(
        SimpleNamespace(
            bundle=str(staged.bundle),
            manifests=str(staged.path),
            head_sha=staged.head,
            pr_number=42,
            merge_sha=staged.merge,
            output=str(output),
        )
    )
    return output


@pytest.mark.parametrize(
    "stale", [(), ("synthseg",), ("qsmxt", "vesselboost", "synthseg")]
)
def test_selection_materializes_only_current_releases(staged, stale):
    if stale:
        supersede(staged, *stale)
    output = select(staged)
    release.command_materialize(
        SimpleNamespace(bundle=str(staged.bundle), manifests=str(output))
    )
    assert sorted(
        path.parent.name for path in (staged.root / "releases").glob("*/*.json")
    ) == sorted({"qsmxt", "vesselboost", "synthseg"} - set(stale))


@pytest.mark.parametrize(
    "field,value",
    [
        ("head_sha", "b" * 40),
        ("pr_number", 99),
        ("container", "unrelated"),
        ("recipe_fingerprint", "f" * 64),
        ("variant", "invented"),
        ("architecture", "aarch64"),
        ("version", "9.9.9"),
        ("docker_sha256", "bad"),
        ("sif_sha256", None),
        ("release_json", "../1.2.3.json"),
    ],
)
def test_supersession_never_excuses_invalid_manifest(staged, field, value):
    supersede(staged, "synthseg")
    staged.manifests[-1][field] = value
    staged.path.write_text(json.dumps(staged.manifests))
    with pytest.raises(RuntimeError):
        select(staged)
    assert not staged.path.with_name("selected.json").exists()


@pytest.mark.parametrize("invalid", ["{}", "[]", "[null]", "[{}]", "not json"])
def test_selection_rejects_malformed_or_empty_input(staged, invalid):
    staged.path.write_text(invalid)
    with pytest.raises(RuntimeError):
        select(staged)


@pytest.mark.parametrize("fault", ["missing", "malformed", "wrong", "duplicate"])
def test_bad_superseded_preview_or_duplicate_aborts_entire_selection(staged, fault):
    supersede(staged, "synthseg")
    preview = staged.bundle / "synthseg" / "1.2.3.json"
    if fault == "missing":
        preview.unlink()
    elif fault == "malformed":
        preview.write_text("not json")
    elif fault == "wrong":
        preview.write_text("{}")
    else:
        staged.path.write_text(json.dumps(staged.manifests + staged.manifests[-1:]))
    with pytest.raises(RuntimeError):
        select(staged)


def test_source_only_changes_require_authentic_merge_fingerprint(staged):
    recipe = staged.root / "recipes" / "synthseg" / "build.yaml"
    data = yaml.safe_load(recipe.read_text())
    data["readme"] = "Updated documentation"
    recipe.write_text(yaml.safe_dump(data))
    staged.git("commit", "-am", "Update documentation")
    assert json.loads(select(staged).read_text()) == staged.manifests
    staged.manifests[-1]["recipe_fingerprint"] = "f" * 64
    staged.path.write_text(json.dumps(staged.manifests))
    with pytest.raises(RuntimeError, match="Trusted recipe differs"):
        select(staged)


def test_original_head_merge_mismatch_is_not_later_supersession(staged):
    (staged.root / "recipes" / "synthseg" / "fulltest.yaml").write_text(
        "tests: [{name: installed behavior, command: check-installed}]\n"
    )
    staged.git("add", "recipes")
    staged.git("commit", "-m", "Land candidate with additional main inputs")
    staged.merge = staged.git("rev-parse", "HEAD")
    supersede(staged, "synthseg")
    with pytest.raises(RuntimeError, match="Trusted recipe differs"):
        select(staged)
    assert not staged.path.with_name("selected.json").exists()


def test_later_version_is_excluded_using_the_original_identity(staged):
    recipe = staged.root / "recipes" / "synthseg" / "build.yaml"
    data = yaml.safe_load(recipe.read_text())
    data["version"] = "2.0.0"
    recipe.write_text(yaml.safe_dump(data))
    staged.git("commit", "-am", "Merge next version")
    assert [m["container"] for m in json.loads(select(staged).read_text())] == [
        "qsmxt",
        "vesselboost",
    ]


def test_intervening_merge_still_aborts_strict_revalidation(staged):
    selected = select(staged)
    supersede(staged, "synthseg")
    with pytest.raises(RuntimeError, match="Merged recipe differs"):
        release.verify_published_metadata(
            staged.bundle, selected, staged.head, 42, staged.merge
        )


def test_an_unrelated_release_commit_does_not_invalidate_selection(staged):
    selected = select(staged)
    (staged.root / "unrelated.json").write_text("{}")
    staged.git("add", ".")
    staged.git("commit", "-m", "Another finalizer completed")
    assert (
        release.verify_published_metadata(
            staged.bundle, selected, staged.head, 42, staged.merge
        )
        == staged.manifests
    )


def test_merge_must_be_an_ancestor_of_trusted_checkout(staged):
    staged.git("checkout", "--orphan", "unrelated")
    staged.git("commit", "-m", "Unrelated history")
    with pytest.raises(RuntimeError, match="merge-base"):
        select(staged)


def test_older_candidate_cannot_overwrite_a_newer_release(staged):
    destination = staged.root / "releases" / "synthseg" / "1.2.3.json"
    destination.parent.mkdir(parents=True)
    newer = {"apps": {"synthseg 1.2.3": {"version": "20990101"}}}
    destination.write_text(json.dumps(newer))
    staged.git("add", "releases")
    staged.git("commit", "-m", "Publish a newer build")
    selected = select(staged)
    assert [m["container"] for m in json.loads(selected.read_text())] == [
        "qsmxt",
        "vesselboost",
    ]
    release.command_materialize(
        SimpleNamespace(bundle=str(staged.bundle), manifests=str(selected))
    )
    assert json.loads(destination.read_text()) == newer
    with pytest.raises(RuntimeError, match="Newer release already exists"):
        release.verify_published_metadata(
            staged.bundle, staged.path, staged.head, 42, staged.merge
        )


def test_historical_fingerprint_preserves_binary_shared_inputs_and_overlap(staged):
    shared = staged.root / "macros" / "common"
    (shared / "data.bin").write_bytes(b"\xff\x00\r\n\n")
    path = staged.root / "recipes" / "qsmxt" / "build.yaml"
    recipe = yaml.safe_load(path.read_text())
    recipe["auto_update"] = {"local": ["macros/common", "macros/common/data.bin"]}
    path.write_text(yaml.safe_dump(recipe))
    staged.git("add", ".")
    staged.git("commit", "-m", "Share binary build inputs")
    assert release.recipe_fingerprint("qsmxt", "HEAD") == release.recipe_fingerprint(
        "qsmxt"
    )


def test_shared_input_change_supersedes_every_consumer(staged):
    (staged.root / "macros" / "common" / "neurodocker.yaml").write_text(
        "- run: changed\n"
    )
    staged.git("commit", "-am", "Change a shared image input")
    assert json.loads(select(staged).read_text()) == []


@pytest.fixture
def workflow_env(staged, tmp_path):
    commands = tmp_path / "bin"
    commands.mkdir()
    python = commands / "python"
    python.write_text(
        f"#!{sys.executable}\n"
        "import os, subprocess, sys\n"
        "if sys.argv[1] == 'tools/one_pr_release.py':\n"
        f"    command = [sys.executable, {str(Path(release.__file__).resolve())!r}, "
        f"'--repo-root', {str(staged.root)!r}, *sys.argv[2:]]\n"
        "    raise SystemExit(subprocess.call(command))\n"
        "if sys.argv[1] == 'tools/github_verified_commit.py':\n"
        f"    script = {str(Path(github_verified_commit.__file__).resolve())!r}\n"
        "    raise SystemExit(subprocess.call([sys.executable, script, *sys.argv[2:]]))\n"
        "if (sys.argv[1:4] != ['-m', 'tools.v2_registry', 'finalize'] and\n"
        "    sys.argv[1:3] != ['-m', 'tools.copy_swift_object'] and\n"
        "    sys.argv[1] != 'tools/sync_openrecon.py'):\n"
        "    raise RuntimeError('Unexpected Python command')\n"
        "with open(os.environ['EFFECTS'], 'a') as log:\n"
        "    log.write(' '.join(sys.argv[1:]) + '\\n')\n"
    )
    python.chmod(0o755)
    for tool in ("oras", "aws", "swift", "gh"):
        command = commands / tool
        command.write_text('#!/bin/bash\nprintf "%s\\n" "$0 $*" >> "$EFFECTS"\n')
        command.chmod(0o755)
    sleep = commands / "sleep"
    sleep.write_text("#!/bin/bash\nexit 0\n")
    sleep.chmod(0o755)
    effects = tmp_path / "effects.log"
    env = {
        **os.environ,
        "PATH": f"{commands}:{os.environ['PATH']}",
        "EFFECTS": str(effects),
        "HEAD_SHA": staged.head,
        "MERGE_SHA": staged.merge,
        "PR_NUMBER": "42",
        "GH_REGISTRY": "example",
        "DOCKERHUB_ORG": "example",
        "SIGN_ARTIFACTS": "false",
        "RELEASE_TOKEN": "local-fixture",
        "GITHUB_OUTPUT": str(tmp_path / "outputs"),
    }
    shutil.copytree(
        staged.bundle, staged.root / "promotion-metadata" / "release-previews"
    )
    for manifest in staged.manifests:
        (
            staged.root
            / "promotion-metadata"
            / f"verified-manifest-{manifest['container']}.json"
        ).write_text(json.dumps([manifest]))
    env["ARTIFACTS"] = json.dumps(
        [
            {"name": f"candidate-{m['container']}-{staged.head}"}
            for m in staged.manifests
        ]
    )
    return env


def run_step(staged, env, name, job="finalize"):
    return subprocess.run(
        ["bash", "-e", "-o", "pipefail", "-c", workflow_step(name, job)["run"]],
        cwd=staged.root,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )


@pytest.mark.parametrize(
    "stale", [(), ("synthseg",), ("qsmxt", "vesselboost", "synthseg")]
)
def test_workflow_public_tags_and_metadata_use_only_selected_records(
    staged, workflow_env, stale
):
    if stale:
        supersede(staged, *stale)
    selected = run_step(
        staged, workflow_env, "Revalidate and combine published manifests"
    )
    assert selected.returncode == 0, selected.stderr
    tagged = run_step(
        staged, workflow_env, "Finalize public Docker tags from staged manifests"
    )
    assert tagged.returncode == 0, tagged.stderr
    copied = run_step(
        staged, workflow_env, "Finalize public SIF object names with server-side copies"
    )
    assert copied.returncode == 0, copied.stderr
    effects = Path(workflow_env["EFFECTS"])
    text = effects.read_text() if effects.exists() else ""
    for name in ("qsmxt", "vesselboost", "synthseg"):
        assert (name in text) == (name not in stale)
    release.command_materialize(
        SimpleNamespace(
            bundle=str(staged.bundle),
            manifests=str(staged.root / "verified-manifests.json"),
        )
    )
    assert sorted(
        path.parent.name for path in (staged.root / "releases").glob("*/*.json")
    ) == sorted({"qsmxt", "vesselboost", "synthseg"} - set(stale))
    outputs = dict(
        line.split("=", 1)
        for line in Path(workflow_env["GITHUB_OUTPUT"]).read_text().splitlines()
        if "=" in line
    )
    assert "containers" not in outputs
    assert outputs["finalized_count"] == str(3 - len(stale))
    assert outputs["has_openrecon"] == ("false" if len(stale) == 3 else "true")
    selection_dir = staged.root / "promotion-selection"
    selection_dir.mkdir(exist_ok=True)
    shutil.copy2(
        staged.root / "promotion-selection.json",
        selection_dir / "promotion-selection.json",
    )
    synced = run_step(staged, workflow_env, "Sync OpenRecon metadata", "sync_openrecon")
    assert synced.returncode == 0, synced.stderr
    for name in ("qsmxt", "vesselboost", "synthseg"):
        assert (f"--recipe {name}" in effects.read_text()) == (name not in stale)


def test_promotion_selection_gates_openrecon_and_never_exports_names(
    tmp_path, monkeypatch
):
    root = tmp_path / "repo"
    root.mkdir()
    monkeypatch.setattr(release, "REPO_ROOT", root)
    git = release.run_git
    git("init", "-b", "main")
    git("config", "user.name", "test")
    git("config", "user.email", "test@example.com")

    recipes = {
        "neurodesktop-lite": {
            "name": "neurodesktop-lite",
            "version": "1.0.0",
            "architectures": ["x86_64", "aarch64"],
            "categories": ["programming"],
            "build": {
                "kind": "neurodocker",
                "base-image": "ubuntu:24.04",
                "pkg-manager": "apt",
                "directives": [],
            },
        },
        "varianttool": {
            "name": "varianttool",
            "version": "2.0.0",
            "architectures": ["x86_64"],
            "categories": ["programming"],
            "variants": {
                "lite": {
                    "architectures": ["x86_64"],
                }
            },
            "build": {
                "kind": "neurodocker",
                "base-image": "ubuntu:24.04",
                "pkg-manager": "apt",
                "directives": [],
            },
        },
        "rawtool": {
            "name": "rawtool",
            "version": "3.0.0",
            "architectures": ["x86_64"],
            "categories": ["programming"],
            "build": {
                "kind": "neurodocker",
                "base-image": "ubuntu:24.04",
                "pkg-manager": "apt",
                "directives": [],
            },
        },
    }
    for name, spec in recipes.items():
        directory = root / "recipes" / name
        directory.mkdir(parents=True)
        (directory / "build.yaml").write_text(yaml.safe_dump(spec))
    (root / "recipes" / "varianttool" / "OpenReconLabel.lite.json").write_text(
        json.dumps(
            {"name": "varianttool_lite", "reconstruction": {"injector": "ismrmrd"}}
        )
    )
    (root / "recipes" / "rawtool" / "OpenReconLabel.json").write_text(
        json.dumps({"name": "rawtool", "reconstruction": {"injector": "raw"}})
    )
    git("add", ".")
    git("commit", "-m", "Add mixed recipes")
    merge = git("rev-parse", "HEAD")

    bundle = tmp_path / "previews"
    manifests = []
    targets = [
        ("neurodesktop-lite", ""),
        ("neurodesktop-lite", "arm64"),
        ("varianttool", ""),
        ("varianttool", "lite"),
        ("rawtool", ""),
    ]
    for recipe_name, variant in targets:
        info = release.inspect_recipe(recipe_name, merge, variant=variant)
        directory = bundle / info["container"]
        directory.mkdir(parents=True)
        for field in ("docker_archive", "sif"):
            (directory / info[field]).write_bytes(b"candidate fixture")
        release.command_manifest(
            SimpleNamespace(
                recipe=recipe_name,
                variant=variant,
                head_sha=merge,
                pr_number=77,
                candidate_dir=str(directory),
            )
        )
        verified = release.verify_candidate(directory, merge, 77, merge)
        # Candidate-supplied openrecon flags must be ignored in favor of trusted checkout state.
        verified["openrecon"] = True
        manifests.append(verified)
        for field in ("docker_archive", "sif"):
            (directory / info[field]).unlink()

    published = tmp_path / "published.json"
    published.write_text(json.dumps(manifests))
    output_file = tmp_path / "github_output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output_file))
    selection_path = tmp_path / "promotion-selection.json"

    release.command_select_current_metadata(
        SimpleNamespace(
            bundle=str(bundle),
            manifests=str(published),
            head_sha=merge,
            pr_number=77,
            merge_sha=merge,
            output=str(tmp_path / "verified.json"),
            selection_output=str(selection_path),
        )
    )

    outputs = dict(
        line.split("=", 1)
        for line in output_file.read_text().splitlines()
        if "=" in line
    )
    assert outputs == {"finalized_count": "5", "has_openrecon": "true"}
    assert "neurodesktop-lite" not in output_file.read_text()

    selection = json.loads(selection_path.read_text())
    eligibility = {item["container"]: item["openrecon"] for item in selection}
    assert eligibility == {
        "neurodesktop-lite": False,
        "neurodesktop-lite_arm64": False,
        "varianttool": False,
        "varianttool_lite": True,
        "rawtool": False,
    }

    # With only non-OpenRecon (and raw-return) targets selected, has_openrecon must be false.
    non_openrecon = [m for m in manifests if m["container"] != "varianttool_lite"]
    published.write_text(json.dumps(non_openrecon))
    output_file.write_text("")
    release.command_select_current_metadata(
        SimpleNamespace(
            bundle=str(bundle),
            manifests=str(published),
            head_sha=merge,
            pr_number=77,
            merge_sha=merge,
            output=str(tmp_path / "verified-no-or.json"),
            selection_output=str(selection_path),
        )
    )
    outputs = dict(
        line.split("=", 1)
        for line in output_file.read_text().splitlines()
        if "=" in line
    )
    assert outputs == {"finalized_count": "4", "has_openrecon": "false"}
    assert "neurodesktop-lite" not in output_file.read_text()


COMMIT_STEP = "Commit generated release metadata directly to main"
RELEASE_FILES = [
    f"releases/{name}/1.2.3.json" for name in ("qsmxt", "synthseg", "vesselboost")
]


@pytest.fixture
def publication(staged, workflow_env, tmp_path):
    """A selected promotion with a remote main and GitHub's commit mutation."""
    remote = tmp_path / "remote.git"
    subprocess.run(
        ["git", "init", "--bare", "-b", "main", str(remote)],
        check=True,
        capture_output=True,
    )
    staged.git("remote", "add", "origin", str(remote))
    staged.git("push", "origin", "main")
    selected = run_step(
        staged, workflow_env, "Revalidate and combine published manifests"
    )
    assert selected.returncode == 0, selected.stderr
    writer = tmp_path / "writer"
    subprocess.run(
        ["git", "clone", str(remote), str(writer)], check=True, capture_output=True
    )

    def merge(relative, content="concurrent update\n"):
        def git(*args):
            subprocess.run(["git", *args], cwd=writer, check=True, capture_output=True)

        git("pull", "--ff-only")
        path = writer / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        git("add", ".")
        git(
            "-c",
            "user.name=other",
            "-c",
            "user.email=o@example.com",
            "commit",
            "-m",
            "Concurrent merge",
        )
        git("push", "origin", "main")

    with fake_github(remote) as github:
        workflow_env.update(
            GITHUB_GRAPHQL_URL=github.url,
            GITHUB_REPOSITORY="example/neurocontainers",
            no_proxy="127.0.0.1",
        )

        def releases():
            listing = github.git("ls-tree", "-r", "--name-only", "main", "releases")
            return sorted(listing.splitlines())

        yield SimpleNamespace(
            github=github,
            merge=merge,
            releases=releases,
            run=lambda: run_step(staged, workflow_env, COMMIT_STEP),
        )


def test_metadata_commit_builds_on_a_concurrent_merge(publication):
    publication.merge("unrelated.txt")
    concurrent = publication.github.head()

    result = publication.run()

    assert result.returncode == 0, result.stderr
    assert publication.releases() == RELEASE_FILES
    assert publication.github.git("rev-parse", "main^").strip() == concurrent
    published = publication.github.head()
    repeated = publication.run()
    assert repeated.returncode == 0, repeated.stderr
    assert publication.github.head() == published
    assert len(publication.github.requests) == 1


def test_metadata_commit_rechecks_a_concurrent_recipe_change(publication):
    publication.merge("recipes/synthseg/adapter.py")

    result = publication.run()

    assert result.returncode != 0
    assert "Merged recipe differs from published candidate: synthseg" in result.stderr
    assert publication.releases() == []
    assert publication.github.requests == []


def test_main_moving_during_the_commit_is_retried(publication):
    publication.github.before.append(lambda: publication.merge("unrelated.txt"))

    result = publication.run()

    assert result.returncode == 0, result.stderr
    assert publication.releases() == RELEASE_FILES
    first, second = publication.github.requests
    assert first["expectedHeadOid"] != second["expectedHeadOid"]
    assert (
        publication.github.git("rev-parse", "main^").strip()
        == (second["expectedHeadOid"])
    )


def test_lost_response_does_not_commit_twice(publication):
    publication.github.replies.append((502, None))

    result = publication.run()

    assert result.returncode == 0, result.stderr
    assert publication.releases() == RELEASE_FILES
    assert len(publication.github.requests) == 1


def test_metadata_commit_gives_up_after_three_attempts(publication):
    publication.github.replies.extend([(502, "bad gateway")] * 3)

    result = publication.run()

    assert result.returncode == 1
    assert "failed after three attempts" in result.stdout
    assert publication.releases() == []
    assert len(publication.github.requests) == 3


def test_metadata_commit_does_not_replace_a_concurrent_release_edit(publication):
    publication.merge(RELEASE_FILES[0], '{"apps": {}, "note": "edited"}\n')
    edited = publication.github.head()

    result = publication.run()

    assert result.returncode != 0
    assert publication.github.head() == edited
    assert publication.github.requests == []


@pytest.mark.parametrize("failures,expect_success", [(3, True), (8, False)])
def test_publish_mandatory_image_retries_with_capped_backoff(
    tmp_path, failures, expect_success
):
    step = workflow_step(
        "Publish exact tested Docker archive to unique staging tags", job="publish"
    )
    head_sha = "4" * 40
    work = tmp_path / "work"
    helper_dest = work / ".github/workflows/scripts/promotion_registry.sh"
    helper_dest.parent.mkdir(parents=True, exist_ok=True)
    helper_dest.write_text(
        Path(".github/workflows/scripts/promotion_registry.sh").read_text()
    )
    bundle = work / "promotion-bundle" / "qsmxt_arm64"
    bundle.mkdir(parents=True)
    archive = bundle / "qsmxt_arm64_14.0.0.tar"
    archive.write_bytes(b"tar")
    (work / "verified-manifests.json").write_text(
        json.dumps(
            [
                {
                    "container": "qsmxt_arm64",
                    "version": "14.0.0",
                    "docker_archive": archive.name,
                    "candidate_tag": "nd-candidate-qsmxt_arm64:444444444444",
                }
            ]
        )
    )
    commands = tmp_path / "bin"
    commands.mkdir()
    counter = tmp_path / "legacy-push-count"
    sleeps = tmp_path / "sleeps.log"
    pushes = tmp_path / "pushes.log"
    legacy_image = f"ghcr.io/example/qsmxt_arm64_14.0.0:candidate-{head_sha}"

    docker = commands / "docker"
    docker.write_text(
        "#!/bin/bash\n"
        "set -euo pipefail\n"
        'if [ "$1" = "push" ]; then\n'
        '  printf "%s\\n" "$2" >> "$PUSHES_LOG"\n'
        '  if [ "$2" = "$FAIL_IMAGE" ]; then\n'
        "    count=0\n"
        '    [ -f "$COUNT_FILE" ] && count="$(cat "$COUNT_FILE")"\n'
        "    count=$((count + 1))\n"
        '    printf "%s" "$count" > "$COUNT_FILE"\n'
        '    if [ "$count" -le "$FAIL_LIMIT" ]; then\n'
        "      exit 1\n"
        "    fi\n"
        "  fi\n"
        "fi\n"
    )
    docker.chmod(0o755)
    sleep_cmd = commands / "sleep"
    sleep_cmd.write_text('#!/bin/bash\nprintf "%s\\n" "$1" >> "$SLEEPS_LOG"\n')
    sleep_cmd.chmod(0o755)

    env = {
        **os.environ,
        "PATH": f"{commands}:{os.environ['PATH']}",
        "GITHUB_WORKSPACE": str(work),
        "GH_REGISTRY": "example",
        "DOCKERHUB_ORG": "example",
        "HEAD_SHA": head_sha,
        "FAIL_IMAGE": legacy_image,
        "FAIL_LIMIT": str(failures),
        "COUNT_FILE": str(counter),
        "SLEEPS_LOG": str(sleeps),
        "PUSHES_LOG": str(pushes),
    }
    result = subprocess.run(
        ["bash", "-euo", "pipefail", "-c", step["run"]],
        cwd=work,
        env=env,
        capture_output=True,
        text=True,
    )
    recorded_sleeps = sleeps.read_text().splitlines()
    if expect_success:
        assert result.returncode == 0, result.stderr
        assert recorded_sleeps == ["15", "30", "45"]
        assert not archive.exists()
        assert f"ghcr.io/example/qsmxt_arm64:candidate-{head_sha}" in pushes.read_text()
        assert (
            f"quay.io/neurodesk/qsmxt_arm64:candidate-{head_sha}" in pushes.read_text()
        )
    else:
        assert result.returncode != 0
        assert recorded_sleeps == ["15", "30", "45", "60", "60", "60", "60"]
        assert (
            f"::error::Mandatory image publish for {legacy_image} failed after 8 attempts"
            in result.stderr
        )
        assert archive.exists()


@pytest.mark.parametrize("failures,expect_success", [(3, True), (8, False)])
def test_attach_mandatory_sif_retries_with_capped_backoff(
    tmp_path, failures, expect_success
):
    step = workflow_step("Attach tested SIF to staged OCI images", job="publish")
    head_sha = "5" * 40
    sif_sha256 = "a" * 64
    digest = f"sha256:{'b' * 64}"
    work = tmp_path / "work"
    helper_dest = work / ".github/workflows/scripts/promotion_registry.sh"
    helper_dest.parent.mkdir(parents=True, exist_ok=True)
    helper_dest.write_text(
        Path(".github/workflows/scripts/promotion_registry.sh").read_text()
    )
    runner_temp = tmp_path / "runner-temp"
    runner_temp.mkdir()
    bundle = work / "promotion-bundle" / "drishti"
    bundle.mkdir(parents=True)
    (work / "promotion-metadata").mkdir()
    sif_file = bundle / "drishti_3.2.0_20261230.simg"
    sif_file.write_bytes(b"sif")
    (work / "verified-manifests.json").write_text(
        json.dumps(
            [
                {
                    "container": "drishti",
                    "version": "3.2.0",
                    "sif": sif_file.name,
                    "sif_sha256": sif_sha256,
                    "architecture": "x86_64",
                }
            ]
        )
    )
    commands = tmp_path / "bin"
    commands.mkdir()
    counter = tmp_path / "ghcr-attach-count"
    sleeps = tmp_path / "sleeps.log"
    attaches = tmp_path / "attaches.log"
    resolves = tmp_path / "resolves.log"
    ghcr_subject = f"ghcr.io/example/drishti@{digest}"
    quay_subject = f"quay.io/neurodesk/drishti@{digest}"

    curl_cmd = commands / "curl"
    curl_cmd.write_text(
        "#!/bin/bash\n"
        "set -euo pipefail\n"
        'out=""\n'
        'while [ "$#" -gt 0 ]; do\n'
        '  if [ "$1" = "-o" ]; then\n'
        '    out="$2"\n'
        "    shift 2\n"
        "  else\n"
        "    shift\n"
        "  fi\n"
        "done\n"
        'touch "$out"\n'
    )
    curl_cmd.chmod(0o755)

    sha256sum_cmd = commands / "sha256sum"
    sha256sum_cmd.write_text("#!/bin/bash\nexit 0\n")
    sha256sum_cmd.chmod(0o755)

    sudo_cmd = commands / "sudo"
    sudo_cmd.write_text("#!/bin/bash\nexit 0\n")
    sudo_cmd.chmod(0o755)

    python_cmd = commands / "python"
    python_cmd.write_text(
        "#!/bin/bash\n"
        "set -euo pipefail\n"
        'if [ "${1:-}" = "-m" ] && [ "${2:-}" = "builder.oci_labels" ]; then\n'
        '  printf -- "--annotation\\0org.opencontainers.image.title=drishti\\0"\n'
        'elif [ "${1:-}" = "-m" ] && [ "${2:-}" = "tools.v2_registry" ]; then\n'
        '  printf "%s\\n" "$*" >> "$RESOLVES_LOG"\n'
        "else\n"
        '  echo "unexpected python invocation: $*" >&2\n'
        "  exit 1\n"
        "fi\n"
    )
    python_cmd.chmod(0o755)

    oras_cmd = commands / "oras"
    oras_cmd.write_text(
        "#!/bin/bash\n"
        "set -euo pipefail\n"
        'if [ "$1" = "resolve" ]; then\n'
        '  printf "%s\\n" "$STUB_DIGEST"\n'
        'elif [ "$1" = "attach" ]; then\n'
        '  printf "%s\\n" "$*" >> "$ATTACHES_LOG"\n'
        '  for arg in "$@"; do\n'
        '    if [ "$arg" = "$FAIL_SUBJECT" ]; then\n'
        "      count=0\n"
        '      [ -f "$COUNT_FILE" ] && count="$(cat "$COUNT_FILE")"\n'
        "      count=$((count + 1))\n"
        '      printf "%s" "$count" > "$COUNT_FILE"\n'
        '      if [ "$count" -le "$FAIL_LIMIT" ]; then\n'
        '        echo "Error response from registry: denied: requested access to the resource is denied" >&2\n'
        "        exit 1\n"
        "      fi\n"
        "    fi\n"
        "  done\n"
        "else\n"
        '  echo "unexpected oras subcommand: $1" >&2\n'
        "  exit 1\n"
        "fi\n"
    )
    oras_cmd.chmod(0o755)

    sleep_cmd = commands / "sleep"
    sleep_cmd.write_text('#!/bin/bash\nprintf "%s\\n" "$1" >> "$SLEEPS_LOG"\n')
    sleep_cmd.chmod(0o755)

    env = {
        **os.environ,
        "PATH": f"{commands}:{os.environ['PATH']}",
        "GITHUB_WORKSPACE": str(work),
        "GH_REGISTRY": "example",
        "HEAD_SHA": head_sha,
        "RUNNER_TEMP": str(runner_temp),
        "STUB_DIGEST": digest,
        "FAIL_SUBJECT": ghcr_subject,
        "FAIL_LIMIT": str(failures),
        "COUNT_FILE": str(counter),
        "SLEEPS_LOG": str(sleeps),
        "ATTACHES_LOG": str(attaches),
        "RESOLVES_LOG": str(resolves),
    }
    result = subprocess.run(
        ["bash", "-euo", "pipefail", "-c", step["run"]],
        cwd=work,
        env=env,
        capture_output=True,
        text=True,
    )
    recorded_sleeps = sleeps.read_text().splitlines()
    recorded_attaches = attaches.read_text().splitlines()
    if expect_success:
        assert result.returncode == 0, result.stderr
        assert recorded_sleeps == ["15", "30", "45"]
        assert len(recorded_attaches) == 5
        assert all(
            "--annotation org.opencontainers.image.title=drishti" in line
            for line in recorded_attaches
        )
        assert quay_subject in recorded_attaches[-1]
        assert not (runner_temp / sif_file.name).exists()
        assert f"ghcr.io/example/drishti:candidate-{head_sha}" in resolves.read_text()
        assert f"quay.io/neurodesk/drishti:candidate-{head_sha}" in resolves.read_text()
    else:
        assert result.returncode != 0
        assert recorded_sleeps == ["15", "30", "45", "60", "60", "60", "60"]
        assert len(recorded_attaches) == 8
        assert (
            f"::error::Mandatory SIF attachment for {ghcr_subject} failed after 8 attempts"
            in result.stderr
        )
        assert not resolves.exists()


def test_resolve_mandatory_digest_retries_failed_and_empty_outputs(tmp_path):
    helper = Path(".github/workflows/scripts/promotion_registry.sh").resolve()
    digest = f"sha256:{'c' * 64}"
    commands = tmp_path / "bin"
    commands.mkdir()
    counter = tmp_path / "count"
    sleeps = tmp_path / "sleeps.log"

    oras_cmd = commands / "oras"
    oras_cmd.write_text(
        "#!/bin/bash\n"
        "set -euo pipefail\n"
        "count=0\n"
        '[ -f "$COUNT_FILE" ] && count="$(cat "$COUNT_FILE")"\n'
        "count=$((count + 1))\n"
        'printf "%s" "$count" > "$COUNT_FILE"\n'
        'if [ "$count" -eq 1 ]; then\n'
        '  echo "404 Not Found" >&2\n'
        "  exit 1\n"
        'elif [ "$count" -eq 2 ]; then\n'
        "  exit 0\n"
        'elif [ "$count" -eq 3 ]; then\n'
        '  printf "not-a-digest\\n"\n'
        "  exit 0\n"
        "fi\n"
        'printf "%s\\n" "$STUB_DIGEST"\n'
    )
    oras_cmd.chmod(0o755)
    sleep_cmd = commands / "sleep"
    sleep_cmd.write_text('#!/bin/bash\nprintf "%s\\n" "$1" >> "$SLEEPS_LOG"\n')
    sleep_cmd.chmod(0o755)

    result = subprocess.run(
        [
            "bash",
            "-euo",
            "pipefail",
            "-c",
            f'source "{helper}"; resolve_mandatory_digest "ghcr.io/example/demo:candidate-1"',
        ],
        cwd=tmp_path,
        env={
            **os.environ,
            "PATH": f"{commands}:{os.environ['PATH']}",
            "COUNT_FILE": str(counter),
            "SLEEPS_LOG": str(sleeps),
            "STUB_DIGEST": digest,
        },
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == digest
    assert sleeps.read_text().splitlines() == ["15", "30", "45"]
    assert "::warning::Mandatory digest resolve attempt 1/8 failed" in result.stderr
