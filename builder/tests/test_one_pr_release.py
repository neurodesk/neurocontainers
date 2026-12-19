from __future__ import annotations

import hashlib
import json
import os
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from builder.release import release_data
from tools import one_pr_release


def write_recipe(root: Path, name: str = "demo", version: str = "1.2.3") -> Path:
    """Create a minimal recipe fixture."""
    recipe_dir = root / "recipes" / name
    recipe_dir.mkdir(parents=True)
    recipe = {
        "name": name,
        "version": version,
        "architectures": ["x86_64"],
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:24.04",
            "pkg-manager": "apt",
            "directives": [],
        },
        "categories": ["programming"],
    }
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe), encoding="utf-8")
    (recipe_dir / "fulltest.yaml").write_text("tests: []\n", encoding="utf-8")
    return recipe_dir


def test_shared_fingerprint_preserves_overlapping_input_bytes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    recipe_dir = write_recipe(tmp_path)
    recipe_file = recipe_dir / "build.yaml"
    recipe = yaml.safe_load(recipe_file.read_text())
    recipe["auto_update"] = {"local": ["macros/shared", "macros/shared/a.txt"]}
    recipe_file.write_text(yaml.safe_dump(recipe))
    shared = tmp_path / "macros" / "shared"
    shared.mkdir(parents=True)
    (shared / "a.txt").write_bytes(b"first")
    (shared / "b.txt").write_bytes(b"second")
    expected = hashlib.sha256(
        b"build.yaml\0"
        + recipe_file.read_bytes()
        + b"\0"
        + b"fulltest.yaml\0tests: []\n\0"
        + b"macros/shared/a.txt\0first\0"
        + b"macros/shared/b.txt\0second\0"
        + b"macros/shared/a.txt\0first\0"
    ).hexdigest()

    assert one_pr_release.recipe_fingerprint("demo") == expected
    (shared / "b.txt").write_bytes(b"changed")
    changed = one_pr_release.recipe_fingerprint("demo")
    assert changed != expected
    (shared / "c.txt").write_bytes(b"added")
    added = one_pr_release.recipe_fingerprint("demo")
    assert added != changed
    (shared / "c.txt").unlink()
    assert one_pr_release.recipe_fingerprint("demo") == changed


def test_fingerprint_requires_declared_shared_files(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    recipe_file = write_recipe(tmp_path) / "build.yaml"
    recipe = yaml.safe_load(recipe_file.read_text())
    recipe["build"]["directives"] = [{"include": "shared/missing.yaml"}]
    recipe_file.write_text(yaml.safe_dump(recipe))

    with pytest.raises(FileNotFoundError):
        one_pr_release.recipe_fingerprint("demo")


def test_run_git_reports_command_and_stderr(monkeypatch) -> None:
    """Git failures include the attempted command and captured diagnostic."""

    def fail(*args, **kwargs) -> None:
        """Simulate Git returning a captured fatal diagnostic."""
        raise subprocess.CalledProcessError(
            128, ["git", "show", "missing"], stderr="fatal: bad revision"
        )

    monkeypatch.setattr(one_pr_release.subprocess, "run", fail)

    try:
        one_pr_release.run_git("show", "missing")
    except RuntimeError as error:
        assert "git show missing" in str(error)
        assert "fatal: bad revision" in str(error)
        assert isinstance(error.__cause__, subprocess.CalledProcessError)
    else:
        raise AssertionError("Git failure was not wrapped")


def test_load_recipe_wraps_read_and_yaml_errors(tmp_path: Path, monkeypatch) -> None:
    """Recipe read and parse errors retain their path and original cause."""
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    path = tmp_path / "recipes" / "demo" / "build.yaml"

    try:
        one_pr_release.load_recipe("demo")
    except RuntimeError as error:
        assert str(path) in str(error)
        assert isinstance(error.__cause__, OSError)
    else:
        raise AssertionError("missing recipe was not wrapped")

    path.parent.mkdir(parents=True)
    path.write_bytes(b"\xff")
    try:
        one_pr_release.load_recipe("demo")
    except RuntimeError as error:
        assert str(path) in str(error)
        assert isinstance(error.__cause__, UnicodeError)
    else:
        raise AssertionError("decode error was not wrapped")

    path.write_text("version: [unterminated", encoding="utf-8")
    try:
        one_pr_release.load_recipe("demo")
    except RuntimeError as error:
        assert str(path) in str(error)
        assert isinstance(error.__cause__, yaml.YAMLError)
    else:
        raise AssertionError("YAML error was not wrapped")


def test_detect_recipes_accepts_recipe_only_change(tmp_path: Path, monkeypatch) -> None:
    """Recipe-only changes are eligible for candidate builds."""
    recipe_dir = write_recipe(tmp_path)
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(
        one_pr_release,
        "changed_files",
        lambda base, head: ["recipes/demo/build.yaml", "recipes/demo/fulltest.yaml"],
    )
    head_recipe = yaml.safe_load(
        (recipe_dir / "build.yaml").read_text(encoding="utf-8")
    )
    base_recipe = {**head_recipe, "version": "1.2.2"}
    monkeypatch.setattr(
        one_pr_release,
        "load_recipe_at",
        lambda revision, recipe: base_recipe if revision == "base" else head_recipe,
    )

    assert one_pr_release.release_plan("base", "head").candidate_recipes == ["demo"]


def test_detect_recipes_allows_pr_without_recipes(tmp_path: Path, monkeypatch) -> None:
    """The release gate is required on every PR, so a non-recipe PR must pass."""
    write_recipe(tmp_path)
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(
        one_pr_release,
        "changed_files",
        lambda base, head: ["builder/cli.py", "README.md"],
    )

    assert one_pr_release.release_plan("base", "head").candidate_recipes == []


def test_detect_from_git_preserves_metadata_only_release(
    tmp_path: Path, monkeypatch
) -> None:
    """PR detection and post-merge promotion use the same non-image verdict."""
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    git = one_pr_release.run_git
    git("init", "-b", "main")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "test")
    recipe_dir = write_recipe(tmp_path)
    helper = recipe_dir / "config.txt"
    helper.write_text("original")
    git("add", ".")
    git("commit", "-m", "Initial recipe")
    base = git("rev-parse", "HEAD")

    path = recipe_dir / "build.yaml"
    recipe = yaml.safe_load(path.read_text())
    recipe.update(
        readme="Updated help",
        categories=["workflows"],
        auto_update={},
        copyright=[{"license": "MIT", "url": "https://example.com/license"}],
        icon="data:image/png;base64,aGVsbG8=",
        draft=True,
    )
    path.write_text(yaml.safe_dump(recipe) + "# Clarified documentation\n")
    git("commit", "-am", "Update documentation and catalog")
    assert one_pr_release.release_plan(base, "HEAD").candidate_recipes == []

    helper.write_text("new runtime configuration")
    git("commit", "-am", "Update staged input")
    assert one_pr_release.release_plan(base, "HEAD").candidate_recipes == ["demo"]


def test_detect_recipes_rejects_mixed_pr(tmp_path: Path, monkeypatch) -> None:
    """Mixed automation and recipe changes cannot cross the trust boundary."""
    recipe_dir = write_recipe(tmp_path)
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(
        one_pr_release,
        "changed_files",
        lambda base, head: ["recipes/demo/build.yaml", ".github/workflows/unsafe.yml"],
    )
    head_recipe = yaml.safe_load(
        (recipe_dir / "build.yaml").read_text(encoding="utf-8")
    )
    base_recipe = {**head_recipe, "version": "1.2.2"}
    monkeypatch.setattr(
        one_pr_release,
        "load_recipe_at",
        lambda revision, recipe: base_recipe if revision == "base" else head_recipe,
    )

    try:
        one_pr_release.release_plan("base", "head").candidate_recipes
    except RuntimeError as error:
        assert "recipe-only PR" in str(error)
    else:
        raise AssertionError("mixed PR was accepted")


def test_detect_recipes_requires_fulltest(tmp_path: Path, monkeypatch) -> None:
    """Every candidate recipe must provide a runtime test suite."""
    recipe_dir = write_recipe(tmp_path)
    (recipe_dir / "fulltest.yaml").unlink()
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(
        one_pr_release,
        "changed_files",
        lambda base, head: ["recipes/demo/build.yaml"],
    )
    head_recipe = yaml.safe_load(
        (recipe_dir / "build.yaml").read_text(encoding="utf-8")
    )
    base_recipe = {**head_recipe, "version": "1.2.2"}
    monkeypatch.setattr(
        one_pr_release,
        "load_recipe_at",
        lambda revision, recipe: base_recipe if revision == "base" else head_recipe,
    )

    try:
        one_pr_release.release_plan("base", "head").candidate_recipes
    except RuntimeError as error:
        assert "fulltest.yaml is required" in str(error)
    else:
        raise AssertionError("recipe without fulltest was accepted")


def test_detect_recipes_catches_recipe_helper_without_build_yaml(
    tmp_path: Path, monkeypatch
) -> None:
    """A changed build input cannot silently bypass the candidate gate."""
    recipe_dir = write_recipe(tmp_path)
    (recipe_dir / "install.sh").write_text("#!/bin/sh\n", encoding="utf-8")
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(
        one_pr_release,
        "changed_files",
        lambda base, head: ["recipes/demo/install.sh"],
    )
    data = yaml.safe_load((recipe_dir / "build.yaml").read_text(encoding="utf-8"))
    monkeypatch.setattr(one_pr_release, "load_recipe_at", lambda revision, recipe: data)

    assert one_pr_release.release_plan("base", "head").candidate_recipes == ["demo"]


def test_inspect_recipe_rejects_missing_or_unsafe_version(
    tmp_path: Path, monkeypatch
) -> None:
    """Missing and path-unsafe versions are rejected before naming files."""
    recipe_dir = write_recipe(tmp_path)
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)

    recipe = yaml.safe_load((recipe_dir / "build.yaml").read_text(encoding="utf-8"))
    recipe.pop("version")
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe), encoding="utf-8")
    try:
        one_pr_release.inspect_recipe("demo", "abc123")
    except RuntimeError as error:
        assert "missing a version field" in str(error)
    else:
        raise AssertionError("missing version was accepted")

    recipe["version"] = "../../unsafe"
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe), encoding="utf-8")
    try:
        one_pr_release.inspect_recipe("demo", "abc123")
    except RuntimeError as error:
        assert "invalid version" in str(error)
    else:
        raise AssertionError("unsafe version was accepted")


def test_verify_candidate_binds_artifacts_to_pr_and_recipe(
    tmp_path: Path, monkeypatch
) -> None:
    """Candidate promotion is bound to safe paths, recipe state, PR, and head."""
    recipe_dir = write_recipe(tmp_path)
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)

    def unexpected_build_date(*args: object, **kwargs: object) -> str:
        """Promotion must not require a squash-merged PR head in local Git."""
        raise AssertionError("promotion tried to inspect the missing PR commit")

    monkeypatch.setattr(one_pr_release, "build_date", unexpected_build_date)
    candidate_dir = tmp_path / "bundle" / "demo"
    candidate_dir.mkdir(parents=True)
    docker_archive = candidate_dir / "demo_1.2.3_20260721.docker.tar"
    sif = candidate_dir / "demo_1.2.3_20260721.simg"
    docker_archive.write_bytes(b"docker-image")
    sif.write_bytes(b"sif-image")

    recipe = yaml.safe_load((recipe_dir / "build.yaml").read_text(encoding="utf-8"))
    release = release_data("demo", "1.2.3", recipe, "20260721", "x86_64")
    (candidate_dir / "1.2.3.json").write_text(json.dumps(release), encoding="utf-8")
    manifest = {
        "recipe": "demo",
        "container": "demo",
        "variant": "",
        "architecture": "x86_64",
        "version": "1.2.3",
        "build_date": "20260721",
        "image_name": "demo_1.2.3",
        "pr_number": 42,
        "head_sha": "abc123",
        "candidate_tag": "nd-candidate-demo:abc123",
        "recipe_fingerprint": one_pr_release.recipe_fingerprint("demo"),
        "docker_archive": docker_archive.name,
        "docker_sha256": hashlib.sha256(b"docker-image").hexdigest(),
        "sif": sif.name,
        "sif_sha256": hashlib.sha256(b"sif-image").hexdigest(),
        "release_json": "1.2.3.json",
    }
    (candidate_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    verified = one_pr_release.verify_candidate(candidate_dir, "abc123", 42)
    assert verified["recipe"] == "demo"

    manifest["recipe_fingerprint"] = "0" * 64
    (candidate_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    monkeypatch.setattr(
        one_pr_release,
        "recipe_changes_since_merge_are_source_only",
        lambda recipe, merge_sha: recipe == "demo" and merge_sha == "merge123",
    )
    verified = one_pr_release.verify_candidate(candidate_dir, "abc123", 42, "merge123")
    assert verified["recipe"] == "demo"
    manifest["recipe_fingerprint"] = one_pr_release.recipe_fingerprint("demo")
    (candidate_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    manifest["image_name"] = "forged_image"
    (candidate_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    try:
        one_pr_release.verify_candidate(candidate_dir, "abc123", 42)
    except RuntimeError as error:
        assert "image_name mismatch" in str(error)
    else:
        raise AssertionError("tampered image name was accepted")
    manifest["image_name"] = "demo_1.2.3"

    manifest["candidate_tag"] = "attacker-controlled:latest"
    (candidate_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    try:
        one_pr_release.verify_candidate(candidate_dir, "abc123", 42)
    except RuntimeError as error:
        assert "candidate_tag mismatch" in str(error)
    else:
        raise AssertionError("tampered candidate tag was accepted")
    manifest["candidate_tag"] = "nd-candidate-demo:abc123"

    manifest["build_date"] = "2026-07-21"
    (candidate_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    try:
        one_pr_release.verify_candidate(candidate_dir, "abc123", 42)
    except RuntimeError as error:
        assert "Invalid build date" in str(error)
    else:
        raise AssertionError("unsafe candidate build date was accepted")
    manifest["build_date"] = "20260721"

    manifest["docker_archive"] = "../outside.docker.tar"
    (candidate_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    try:
        one_pr_release.verify_candidate(candidate_dir, "abc123", 42)
    except RuntimeError as error:
        assert "Invalid candidate docker archive" in str(error)
    else:
        raise AssertionError("traversing candidate path was accepted")
    manifest["docker_archive"] = docker_archive.name

    manifest["recipe"] = "../demo"
    (candidate_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    try:
        one_pr_release.verify_candidate(candidate_dir, "abc123", 42)
    except RuntimeError as error:
        assert "Invalid candidate recipe identifier" in str(error)
    else:
        raise AssertionError("unsafe recipe identifier was accepted")
    manifest["recipe"] = "demo"
    (candidate_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    try:
        one_pr_release.verify_candidate(candidate_dir, "abc123", 41)
    except RuntimeError as error:
        assert "PR number mismatch" in str(error)
    else:
        raise AssertionError("candidate from another PR was accepted")

    (recipe_dir / "extra.sh").write_text("changed\n", encoding="utf-8")
    try:
        one_pr_release.verify_candidate(candidate_dir, "abc123", 42)
    except RuntimeError as error:
        assert "differs from tested candidate" in str(error)
    else:
        raise AssertionError("changed recipe matched stale candidate")


def test_verify_candidate_rejects_a_variant_the_recipe_does_not_declare(
    tmp_path: Path, monkeypatch
) -> None:
    """A candidate cannot invent a container identity to promote itself into."""
    write_recipe(tmp_path)
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    candidate_dir = tmp_path / "bundle" / "demo_gpu"
    candidate_dir.mkdir(parents=True)
    manifest = {
        "recipe": "demo",
        "container": "demo_gpu",
        "variant": "gpu",
        "architecture": "x86_64",
        "version": "1.2.3",
        "build_date": "20260721",
        "image_name": "demo_gpu_1.2.3",
        "candidate_tag": "nd-candidate-demo_gpu:abc123",
        "docker_archive": "demo_gpu_1.2.3_20260721.docker.tar",
        "docker_sha256": "0" * 64,
        "sif": "demo_gpu_1.2.3_20260721.simg",
        "sif_sha256": "0" * 64,
        "release_json": "1.2.3.json",
        "pr_number": 42,
        "head_sha": "abc123",
        "recipe_fingerprint": one_pr_release.recipe_fingerprint("demo"),
    }
    (candidate_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    try:
        one_pr_release.verify_candidate(candidate_dir, "abc123", 42)
    except RuntimeError as error:
        assert "does not declare variant" in str(error)
    else:
        raise AssertionError("undeclared variant identity was accepted")


def test_verify_published_metadata_rechecks_identity_without_large_artifacts(
    tmp_path: Path, monkeypatch
) -> None:
    """The locked finalizer needs only the verified manifest and release preview."""
    recipe_dir = write_recipe(tmp_path)
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    bundle = tmp_path / "release-previews"
    candidate_dir = bundle / "demo"
    candidate_dir.mkdir(parents=True)

    recipe = yaml.safe_load((recipe_dir / "build.yaml").read_text(encoding="utf-8"))
    release = release_data("demo", "1.2.3", recipe, "20260721", "x86_64")
    (candidate_dir / "1.2.3.json").write_text(json.dumps(release), encoding="utf-8")
    manifest = {
        "recipe": "demo",
        "container": "demo",
        "variant": "",
        "architecture": "x86_64",
        "version": "1.2.3",
        "build_date": "20260721",
        "image_name": "demo_1.2.3",
        "pr_number": 42,
        "head_sha": "abc123",
        "candidate_tag": "nd-candidate-demo:abc123",
        "recipe_fingerprint": one_pr_release.recipe_fingerprint("demo"),
        "docker_archive": "demo_1.2.3_20260721.docker.tar",
        "docker_sha256": "1" * 64,
        "sif": "demo_1.2.3_20260721.simg",
        "sif_sha256": "2" * 64,
        "release_json": "1.2.3.json",
    }
    manifests_path = tmp_path / "verified-manifests.json"
    manifests_path.write_text(json.dumps([manifest]), encoding="utf-8")

    verified = one_pr_release.verify_published_metadata(
        bundle, manifests_path, "abc123", 42
    )
    assert verified == [manifest]
    assert not (candidate_dir / manifest["docker_archive"]).exists()
    assert not (candidate_dir / manifest["sif"]).exists()

    manifest["head_sha"] = "different"
    manifests_path.write_text(json.dumps([manifest]), encoding="utf-8")
    with pytest.raises(RuntimeError, match="Published head SHA mismatch"):
        one_pr_release.verify_published_metadata(bundle, manifests_path, "abc123", 42)


def test_verify_published_metadata_allows_only_source_changes_since_merge(
    tmp_path: Path, monkeypatch
) -> None:
    """Concurrent source metadata must not invalidate a published candidate."""
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    git = one_pr_release.run_git
    git("init", "-b", "main")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "test")
    recipe_dir = write_recipe(tmp_path)
    git("add", ".")
    git("commit", "-m", "Merge candidate")
    merge_sha = git("rev-parse", "HEAD")

    recipe = yaml.safe_load((recipe_dir / "build.yaml").read_text(encoding="utf-8"))
    bundle = tmp_path / "release-previews"
    candidate_dir = bundle / "demo"
    candidate_dir.mkdir(parents=True)
    release = release_data("demo", "1.2.3", recipe, "20260721", "x86_64")
    (candidate_dir / "1.2.3.json").write_text(json.dumps(release), encoding="utf-8")
    manifest = {
        "recipe": "demo",
        "container": "demo",
        "variant": "",
        "architecture": "x86_64",
        "version": "1.2.3",
        "build_date": "20260721",
        "image_name": "demo_1.2.3",
        "pr_number": 42,
        "head_sha": "abc123",
        "candidate_tag": "nd-candidate-demo:abc123",
        "recipe_fingerprint": one_pr_release.recipe_fingerprint("demo"),
        "docker_archive": "demo_1.2.3_20260721.docker.tar",
        "docker_sha256": "1" * 64,
        "sif": "demo_1.2.3_20260721.simg",
        "sif_sha256": "2" * 64,
        "release_json": "1.2.3.json",
    }
    manifests_path = tmp_path / "verified-manifests.json"
    manifests_path.write_text(json.dumps([manifest]), encoding="utf-8")

    recipe["auto_update"] = {"method": "dockerhub", "repo": "example/demo"}
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe), encoding="utf-8")
    git("commit", "-am", "Add update metadata")
    assert one_pr_release.verify_published_metadata(
        bundle, manifests_path, "abc123", 42, merge_sha
    ) == [manifest]

    recipe["build"]["base-image"] = "ubuntu:24.10"
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe), encoding="utf-8")
    git("commit", "-am", "Change image")
    with pytest.raises(RuntimeError, match="differs from published candidate"):
        one_pr_release.verify_published_metadata(
            bundle, manifests_path, "abc123", 42, merge_sha
        )


def test_detect_targets_expands_declared_architectures(
    tmp_path: Path, monkeypatch
) -> None:
    """Every architecture a recipe declares becomes its own build target."""
    recipe_dir = write_recipe(tmp_path)
    recipe = yaml.safe_load((recipe_dir / "build.yaml").read_text(encoding="utf-8"))
    recipe["architectures"] = ["x86_64", "aarch64"]
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe), encoding="utf-8")
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)

    assert one_pr_release.detect_targets(["demo"]) == [
        {
            "recipe": "demo",
            "variant": "",
            "architecture": "x86_64",
            "version": "1.2.3",
            "container": "demo",
        },
        {
            "recipe": "demo",
            "variant": "arm64",
            "architecture": "aarch64",
            "version": "1.2.3",
            "container": "demo_arm64",
        },
    ]


@pytest.mark.parametrize("image_changed", [False, True])
@pytest.mark.parametrize("tests_changed", [False, True])
def test_detect_requires_changed_runtime_tests_without_promoting_source_only(
    tmp_path: Path, monkeypatch, image_changed: bool, tests_changed: bool
) -> None:
    """Test-only edits require runtime proof but cannot enter release promotion."""
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    git = one_pr_release.run_git
    git("init", "-b", "main")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "test")
    directory = write_recipe(tmp_path)
    git("add", "recipes/demo/build.yaml", "recipes/demo/fulltest.yaml")
    git("commit", "-m", "Baseline recipe")
    base = git("rev-parse", "HEAD")
    recipe = yaml.safe_load((directory / "build.yaml").read_text())
    recipe["readme"] = "Updated documentation"
    if image_changed:
        recipe["build"]["base-image"] = "ubuntu:22.04"
    (directory / "build.yaml").write_text(yaml.safe_dump(recipe))
    if tests_changed:
        (directory / "fulltest.yaml").write_text(
            "tests:\n  - name: operation\n    command: test -d /opt\n"
        )
    git("commit", "-am", "Update recipe")
    outputs = {}
    monkeypatch.setattr(one_pr_release, "write_output", outputs.update)

    one_pr_release.command_detect(SimpleNamespace(base=base, head="HEAD"))

    assert json.loads(outputs["recipes"]) == (["demo"] if image_changed else [])
    assert json.loads(outputs["runtime_recipes"]) == (
        ["demo"] if tests_changed and not image_changed else []
    )
    assert json.loads(outputs["source_only_recipes"]) == (
        [] if image_changed else ["demo"]
    )


def test_detect_keeps_test_only_recipe_out_of_another_recipes_release(
    tmp_path: Path, monkeypatch
) -> None:
    """A mixed recipe PR must not promote its independent test-only build."""
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    git = one_pr_release.run_git
    git("init", "-b", "main")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "test")
    image_directory = write_recipe(tmp_path, "image")
    test_directory = write_recipe(tmp_path, "suite")
    git("add", "recipes/image", "recipes/suite")
    git("commit", "-m", "Baseline recipes")
    base = git("rev-parse", "HEAD")
    recipe = yaml.safe_load((image_directory / "build.yaml").read_text())
    recipe["version"] = "1.2.4"
    (image_directory / "build.yaml").write_text(yaml.safe_dump(recipe))
    (test_directory / "fulltest.yaml").write_text(
        "tests:\n  - name: operation\n    command: test -d /opt\n"
    )
    git("commit", "-am", "Update image and independent suite")
    outputs = {}
    monkeypatch.setattr(one_pr_release, "write_output", outputs.update)

    one_pr_release.command_detect(SimpleNamespace(base=base, head="HEAD"))

    assert json.loads(outputs["recipes"]) == ["image"]
    assert json.loads(outputs["runtime_recipes"]) == ["suite"]
    assert {target["recipe"] for target in json.loads(outputs["targets"])} == {"image"}


@pytest.mark.parametrize(
    "runtime_result", ["success", "failure", "cancelled", "skipped"]
)
def test_release_gate_requires_runtime_success_for_test_only_pr(
    runtime_result: str,
) -> None:
    """An empty release plan cannot bypass a failing test-only runtime suite."""
    workflow = yaml.safe_load(
        (
            Path(__file__).resolve().parents[2]
            / ".github/workflows/pr-container-candidate.yml"
        ).read_text()
    )
    script = workflow["jobs"]["gate"]["steps"][0]["run"]
    result = subprocess.run(
        ["bash", "-e", "-c", script],
        capture_output=True,
        text=True,
        env={
            **os.environ,
            "DETECT_RESULT": "success",
            "CANDIDATE_RESULT": "skipped",
            "RECIPES": "[]",
            "RUNTIME_RECIPES": '["demo"]',
            "RUNTIME_RESULT": runtime_result,
        },
    )
    assert (result.returncode == 0) == (runtime_result == "success")


def test_candidate_report_compacts_identity_and_test_results(
    tmp_path: Path, monkeypatch
) -> None:
    """The PR reporter receives compact provenance, tests, and Dive findings."""
    candidate_dir = tmp_path / "demo"
    candidate_dir.mkdir()
    manifest = {
        "recipe": "demo",
        "container": "demo",
        "variant": "",
        "architecture": "x86_64",
        "version": "1.2.3",
        "build_date": "20260721",
        "image_name": "demo_1.2.3",
        "candidate_tag": "nd-candidate-demo:abc123",
        "docker_archive": "demo_1.2.3_20260721.docker.tar",
        "docker_sha256": "0" * 64,
        "sif": "demo_1.2.3_20260721.simg",
        "sif_sha256": "0" * 64,
        "release_json": "1.2.3.json",
        "pr_number": 42,
        "head_sha": "a" * 40,
        "recipe_fingerprint": "1" * 64,
    }
    (candidate_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    (candidate_dir / "test-results.json").write_text(
        json.dumps(
            {
                "total_tests": 4,
                "passed": 3,
                "failed": 1,
                "skipped": 0,
                "test_results": [
                    {"name": "launcher", "status": "passed", "stdout": "large"},
                    {"name": "real command", "status": "failed", "stderr": "large"},
                ],
                "fulltest_summary": {
                    "total_tests": 2,
                    "tests_passed": 1,
                    "tests_failed": 1,
                    "total_suites": 1,
                    "suites_passed": 0,
                },
            }
        ),
        encoding="utf-8",
    )
    (candidate_dir / "dive-report.txt").write_text(
        """\
  efficiency: 73.3106 %
  wastedBytes: 1097161927 bytes (1.1 GB)
  userWastedPercent: 38.7750 %
Inefficient Files:
Count  Wasted Space  File Path
    2        1.1 GB  /opt/julia-1.12.6/lib/julia/sys.so
    2         11 MB  /usr/lib/x86_64-linux-gnu/libcrypto.so.3
Results:
  FAIL: highestUserWastedPercent: too many bytes wasted, relative to the user bytes added (%-user-wasted-bytes=0.3877500666571043 > threshold=0.3)
  PASS: highestWastedBytes
  FAIL: lowestEfficiency: image efficiency is too low (efficiency=0.7331063546963662 < threshold=0.8)
""",
        encoding="utf-8",
    )
    monkeypatch.setattr(
        one_pr_release,
        "load_recipe",
        lambda recipe: {"deploy": {"bins": ["demo-launcher"]}},
    )

    report = one_pr_release.build_candidate_report(candidate_dir, dive_status="failure")

    assert report["schema_version"] == 3
    assert report["recipe"] == "demo"
    assert report["container"] == "demo"
    assert report["candidate_tag"] == "nd-candidate-demo:abc123"
    assert report["launcher"] == "demo-launcher"
    assert report["pr_number"] == 42
    assert report["head_sha"] == "a" * 40
    assert report["tests"] == {
        "total": 4,
        "passed": 3,
        "failed": 1,
        "skipped": 0,
        "fulltest_total": 2,
        "fulltest_passed": 1,
        "fulltest_failed": 1,
        "suites_total": 1,
        "suites_passed": 0,
        "passed_tests": ["launcher"],
        "failed_tests": ["real command"],
    }
    assert report["dive"] == {
        "status": "failure",
        "efficiency_percent": 73.3106,
        "wasted_bytes": 1097161927,
        "wasted_bytes_display": "1.1 GB",
        "user_wasted_percent": 38.775,
        "failed_checks": [
            {
                "name": "highestUserWastedPercent",
                "actual_percent": 38.775006665710436,
                "threshold_percent": 30.0,
            },
            {
                "name": "lowestEfficiency",
                "actual_percent": 73.31063546963662,
                "threshold_percent": 80.0,
            },
        ],
        "inefficient_files": [
            {
                "count": 2,
                "wasted_space": "1.1 GB",
                "path": "/opt/julia-1.12.6/lib/julia/sys.so",
            },
            {
                "count": 2,
                "wasted_space": "11 MB",
                "path": "/usr/lib/x86_64-linux-gnu/libcrypto.so.3",
            },
        ],
    }
    assert "stdout" not in json.dumps(report)
    assert "stderr" not in json.dumps(report)


def test_candidate_report_rejects_invalid_dive_status(tmp_path: Path) -> None:
    """Only GitHub step outcomes can enter the trusted compact report."""
    candidate_dir = tmp_path / "demo"
    candidate_dir.mkdir()

    with pytest.raises(RuntimeError, match="Invalid Dive status"):
        one_pr_release.build_candidate_report(
            candidate_dir, dive_status="failure<script>"
        )


def test_materialize_rejects_unverified_release_path(
    tmp_path: Path, monkeypatch
) -> None:
    """Materialization rejects traversal and escaping release symlinks."""
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path / "repo")
    bundle = tmp_path / "bundle"
    manifests = tmp_path / "verified.json"
    manifests.write_text(
        json.dumps(
            [
                {
                    "recipe": "demo",
                    "container": "demo",
                    "version": "1.2.3",
                    "release_json": "../outside.json",
                }
            ]
        ),
        encoding="utf-8",
    )

    try:
        one_pr_release.command_materialize(
            SimpleNamespace(bundle=str(bundle), manifests=str(manifests))
        )
    except RuntimeError as error:
        assert "Invalid verified release JSON" in str(error)
    else:
        raise AssertionError("unverified materialize path was accepted")

    candidate_dir = bundle / "demo"
    candidate_dir.mkdir(parents=True)
    outside = tmp_path / "outside.json"
    outside.write_text("{}", encoding="utf-8")
    (candidate_dir / "1.2.3.json").symlink_to(outside)
    manifests.write_text(
        json.dumps(
            [
                {
                    "recipe": "demo",
                    "container": "demo",
                    "version": "1.2.3",
                    "release_json": "1.2.3.json",
                }
            ]
        ),
        encoding="utf-8",
    )
    try:
        one_pr_release.command_materialize(
            SimpleNamespace(bundle=str(bundle), manifests=str(manifests))
        )
    except RuntimeError as error:
        assert "escapes" in str(error)
    else:
        raise AssertionError("escaping release symlink was accepted")


def test_candidate_manifest_requires_object_and_complete_schema(tmp_path: Path) -> None:
    """Malformed or incomplete manifests fail with actionable errors."""
    candidate_dir = tmp_path / "demo"
    candidate_dir.mkdir()
    manifest_path = candidate_dir / "manifest.json"
    manifest_path.write_text("[]", encoding="utf-8")

    try:
        one_pr_release.load_candidate_manifest(candidate_dir)
    except RuntimeError as error:
        assert "must be a JSON object" in str(error)
    else:
        raise AssertionError("non-object candidate manifest was accepted")

    manifest_path.write_text(json.dumps({"recipe": "demo"}), encoding="utf-8")
    try:
        one_pr_release.load_candidate_manifest(candidate_dir)
    except RuntimeError as error:
        assert "missing fields" in str(error)
        assert "docker_sha256" in str(error)
        assert "sif_sha256" in str(error)
    else:
        raise AssertionError("incomplete candidate manifest was accepted")


def test_one_pr_workflows_preserve_fork_reporting_contract() -> None:
    """Fork runs resolve PRs by SHA and reports render as Markdown."""
    repo_root = Path(__file__).resolve().parents[2]
    promotion = (
        repo_root / ".github/workflows/promote-container-candidate.yml"
    ).read_text(encoding="utf-8")
    reporter = (
        repo_root / ".github/workflows/report-container-candidate.yml"
    ).read_text(encoding="utf-8")

    assert "item.head_sha === headSha" in promotion
    assert "item.pull_requests" not in promotion
    assert "refs/pull/" not in promotion
    assert "FETCH_HEAD" not in promotion
    assert "listPullRequestsAssociatedWithCommit" in reporter
    assert "if (prs.length === 0) return" not in reporter
    assert "].join('\\n');" in reporter


def dive_report(tmp_path: Path, wasted_bytes: int, display: str, *failed: str) -> Path:
    """Write a Dive CI report with the given failing rules."""
    lines = [
        "  efficiency: 82.4040 %",
        f"  wastedBytes: {wasted_bytes} bytes ({display})",
        "  userWastedPercent: 85.3592 %",
        "Results:",
    ]
    lines += [
        f"  FAIL: {rule}: policy text (%-x=0.85 > threshold=0.3)" for rule in failed
    ]
    (tmp_path / "dive-report.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return tmp_path / "dive-report.txt"


def test_small_absolute_waste_waives_only_the_ratio_rule(tmp_path: Path) -> None:
    # vina adds one 8.7 MB layer and inherits the preamble's duplication, so the
    # ratio describes the base image rather than anything the recipe controls.
    report = dive_report(tmp_path, 56730634, "57 MB", "highestUserWastedPercent")

    outcome, reason = one_pr_release.dive_gate_outcome(report, "failure")

    assert outcome == "success"
    assert "below the 200 MB floor" in reason


def test_large_absolute_waste_still_fails_the_ratio_rule(tmp_path: Path) -> None:
    report = dive_report(tmp_path, 943718400, "944 MB", "highestUserWastedPercent")

    outcome, reason = one_pr_release.dive_gate_outcome(report, "failure")

    assert outcome == "failure"
    assert "944 MB" in reason


def test_a_second_failing_rule_is_never_waived(tmp_path: Path) -> None:
    report = dive_report(
        tmp_path, 10485760, "10 MB", "highestUserWastedPercent", "lowestEfficiency"
    )

    outcome, reason = one_pr_release.dive_gate_outcome(report, "failure")

    assert outcome == "failure"
    assert "lowestEfficiency" in reason


def test_a_dive_run_that_never_completed_is_not_waived(tmp_path: Path) -> None:
    dive_report(tmp_path, 1024, "1 kB", "highestUserWastedPercent")

    outcome, _ = one_pr_release.dive_gate_outcome(
        tmp_path / "dive-report.txt", "cancelled"
    )

    assert outcome == "failure"


def test_a_missing_report_cannot_waive_a_dive_failure(tmp_path: Path) -> None:
    outcome, _ = one_pr_release.dive_gate_outcome(tmp_path / "absent.txt", "failure")

    assert outcome == "failure"


def test_retirement_manifest_gates_recipe_removal(tmp_path: Path, monkeypatch) -> None:
    """A recipe may only leave recipes/ together with a manifest entry."""
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    git = one_pr_release.run_git
    git("init", "-b", "main")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "test")
    write_recipe(tmp_path, "demo")
    write_recipe(tmp_path, "successor")
    git("add", ".")
    git("commit", "-m", "Initial recipes")
    base = git("rev-parse", "HEAD")

    manifest = tmp_path / one_pr_release.RETIREMENT_MANIFEST
    manifest.parent.mkdir(parents=True, exist_ok=True)
    git("rm", "-r", "-q", "recipes/demo")
    git("commit", "-m", "Remove demo without a manifest")
    with pytest.raises(ValueError, match=one_pr_release.RETIREMENT_MANIFEST):
        one_pr_release.release_plan(base, "HEAD").candidate_recipes

    entry = [{"recipe": "demo", "superseded_by": "successor", "reason": "renamed"}]
    manifest.write_text(yaml.safe_dump({"retired": entry}), encoding="utf-8")
    git("add", ".")
    git("commit", "-m", "Retire demo in favour of successor")
    plan = one_pr_release.release_plan(base, "HEAD")
    assert plan.retired_recipes == ["demo"]
    assert plan.changed_recipes == []
    assert one_pr_release.release_plan(base, "HEAD").candidate_recipes == []

    # The manifest is a statement about the tree, not a free-form note.
    manifest.write_text(
        yaml.safe_dump({"retired": [{"recipe": "successor", "reason": "typo"}]}),
        encoding="utf-8",
    )
    git("commit", "-am", "Claim a recipe that is still present")
    with pytest.raises(RuntimeError, match="still present"):
        one_pr_release.release_plan(base, "HEAD").candidate_recipes

    manifest.write_text(
        yaml.safe_dump(
            {"retired": [{"recipe": "demo", "superseded_by": "absent", "reason": "x"}]}
        ),
        encoding="utf-8",
    )
    git("commit", "-am", "Point at a successor that does not exist")
    with pytest.raises(RuntimeError, match="does not exist"):
        one_pr_release.release_plan(base, "HEAD").candidate_recipes


def test_template_revision_dependencies_control_candidates_fingerprints_and_dates(
    tmp_path: Path, monkeypatch
) -> None:
    from builder.release import build_date_for_recipe

    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    git = one_pr_release.run_git
    git("init", "-b", "main")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "test")
    recipe_dir = write_recipe(tmp_path)
    recipe_file = recipe_dir / "build.yaml"
    recipe = yaml.safe_load(recipe_file.read_text())
    recipe["build"]["directives"] = [{"group": [{"template": {"name": "example"}}]}]
    recipe_file.write_text(yaml.safe_dump(recipe))
    templates = tmp_path / "builder/templates"
    templates.mkdir(parents=True)
    template = templates / "example.yaml"
    template.write_text("binaries:\n  directives:\n  - include: nested.yaml\n")
    macros = tmp_path / "macros"
    macros.mkdir()
    (macros / "nested.yaml").write_text(
        "directives:\n- file: {name: payload, filename: payload.txt}\n"
    )
    asset = macros / "payload.txt"
    asset.write_text("initial")
    monkeypatch.setenv("GIT_AUTHOR_DATE", "2025-01-01T12:00:00Z")
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2025-01-01T12:00:00Z")
    git("add", ".")
    git("commit", "-m", "Initial fragments")
    base = git("rev-parse", "HEAD")
    initial = one_pr_release.recipe_fingerprint("demo", base)
    assert initial == one_pr_release.recipe_fingerprint("demo")
    assert one_pr_release.build_date("demo", base) == "20250101"

    monkeypatch.setenv("GIT_AUTHOR_DATE", "2025-01-02T12:00:00Z")
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2025-01-02T12:00:00Z")
    template.write_text(template.read_text() + "# Changed method\n")
    git("commit", "-am", "Update template")
    assert one_pr_release.release_plan(base, "HEAD").candidate_recipes == ["demo"]
    assert one_pr_release.recipe_fingerprint("demo", "HEAD") != initial
    assert one_pr_release.recipe_fingerprint("demo", base) == initial
    assert one_pr_release.build_date("demo") == "20250102"
    assert build_date_for_recipe(tmp_path, recipe_dir) == "20250102"

    combined = git("rev-parse", "HEAD")
    template.write_text(template.read_text() + "# Combined change\n")
    recipe["readme"] = "Combined documentation"
    recipe_file.write_text(yaml.safe_dump(recipe))
    git("commit", "-am", "Template and recipe metadata")
    assert one_pr_release.release_plan(combined, "HEAD").candidate_recipes == ["demo"]

    merged = git("rev-parse", "HEAD")
    recipe["readme"] = "New documentation"
    recipe_file.write_text(yaml.safe_dump(recipe))
    asset.write_text("changed runtime input")
    git("commit", "-am", "Concurrent documentation and runtime asset")
    assert not one_pr_release.recipe_changes_since_merge_are_source_only("demo", merged)
    assert one_pr_release.release_plan(merged, "HEAD").candidate_recipes == ["demo"]

    # Rename/deletion of a previous dependency still selects the original consumer.
    previous = git("rev-parse", "HEAD")
    template.unlink()
    git("commit", "-am", "Delete template")
    assert one_pr_release.release_plan(previous, "HEAD").candidate_recipes == ["demo"]


def test_freshness_flags_recipes_a_merge_would_publish_untested(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    git = one_pr_release.run_git
    git("init", "-b", "main")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "test")
    macros = tmp_path / "macros"
    macros.mkdir()
    for macro in ("common", "adopted", "dropped", "pr"):
        (macros / f"{macro}.yaml").write_text("directives: []\n")

    def build(name: str) -> Path:
        return tmp_path / f"recipes/{name}/build.yaml"

    def depend(name: str, *macro_names: str) -> None:
        recipe = yaml.safe_load(build(name).read_text())
        recipe.pop("auto_update", None)
        if macro_names:
            recipe["auto_update"] = {
                "local": [f"macros/{macro}.yaml" for macro in macro_names]
            }
        build(name).write_text(yaml.safe_dump(recipe))

    def bump(name: str) -> None:
        build(name).write_text(build(name).read_text().replace("1.2.3", "1.2.4"))

    bumped = ("edited", "shared", "reverted", "untouched", "adopts", "drops", "same")
    for name in (*bumped, "macro_user"):
        write_recipe(tmp_path, name)
    depend("shared", "common")
    depend("drops", "dropped")
    depend("macro_user", "pr")
    git("add", ".")
    git("commit", "-m", "Initial recipes")
    base = git("rev-parse", "HEAD")

    git("checkout", "-b", "pr")
    for name in bumped:
        bump(name)
    depend("adopts", "adopted")
    depend("drops")
    write_recipe(tmp_path, "added")
    (macros / "pr.yaml").write_text("directives: [{run: [pr]}]\n")
    git("add", ".")
    git("commit", "-m", "Bump recipes and change a macro")
    tested = one_pr_release.release_plan(base, "pr").candidate_recipes
    assert "new_consumer" not in tested

    git("checkout", "main")
    build("edited").write_text(
        "domains:\n- neuroimaging\n" + build("edited").read_text()
    )
    for macro in ("common", "adopted", "dropped"):
        (macros / f"{macro}.yaml").write_text("directives: [{run: [main]}]\n")
    reverted = tmp_path / "recipes/reverted/fulltest.yaml"
    reverted.write_text("tests: [changed]\n")
    bump("same")
    write_recipe(tmp_path, "new_consumer")
    depend("new_consumer", "pr")
    git("add", ".")
    git("commit", "-m", "Concurrent main edits")
    reverted.write_text("tests: []\n")
    (tmp_path / "releases/untouched").mkdir(parents=True)
    (tmp_path / "releases/untouched/1.2.3.json").write_text("{}\n")
    git("add", ".")
    git("commit", "-m", "Revert and publish metadata")

    git("checkout", "-b", "gate")
    git("merge", "--no-ff", "--no-edit", "pr")
    assert one_pr_release.stale_candidate_recipes(tested, "pr", "HEAD") == [
        "adopts",
        "edited",
        "new_consumer",
        "shared",
    ]

    git("checkout", "pr")
    git("merge", "--no-edit", "main")
    tested = one_pr_release.release_plan("main", "pr").candidate_recipes
    git("checkout", "-B", "gate", "main")
    git("merge", "--no-ff", "--no-edit", "pr")
    assert one_pr_release.stale_candidate_recipes(tested, "pr", "HEAD") == []


def test_freshness_checks_prs_without_candidates_and_skips_mixed_prs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    git = one_pr_release.run_git
    git("init", "-b", "main")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "test")
    (tmp_path / "macros").mkdir()
    (tmp_path / "macros/unused.yaml").write_text("directives: []\n")
    (tmp_path / "README.md").write_text("docs\n")
    git("add", ".")
    git("commit", "-m", "Initial")

    git("checkout", "-b", "pr")
    (tmp_path / "macros/unused.yaml").write_text("directives: [{run: [pr]}]\n")
    git("commit", "-am", "Change an unused macro")
    assert one_pr_release.release_plan("main", "pr").candidate_recipes == []

    git("checkout", "main")
    recipe_dir = write_recipe(tmp_path, "consumer")
    recipe = yaml.safe_load((recipe_dir / "build.yaml").read_text())
    recipe["auto_update"] = {"local": ["macros/unused.yaml"]}
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe))
    git("add", ".")
    git("commit", "-m", "First consumer of the macro")

    def freshness() -> None:
        git("checkout", "-B", "gate", "main")
        git("merge", "--no-ff", "--no-edit", "pr")
        one_pr_release.command_freshness(
            SimpleNamespace(recipes="[]", head="pr", merged="HEAD")
        )

    with pytest.raises(RuntimeError, match="would publish consumer"):
        freshness()

    git("checkout", "pr")
    (tmp_path / "README.md").write_text("changed docs\n")
    git("commit", "-am", "Also change repository code")
    freshness()
    assert "Promotion skips this PR" in capsys.readouterr().out


def _init_restore_repo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[str, str]:
    """Create main history: published 2.0.0 -> pinned 1.0.0 (+ published 1.0.0)."""
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    git = one_pr_release.run_git
    git("init", "-b", "main")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "test")

    recipe_dir = write_recipe(tmp_path, "demo")
    recipe = yaml.safe_load((recipe_dir / "build.yaml").read_text())
    recipe["version"] = "2.0.0"
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe))
    (recipe_dir / "fulltest.yaml").write_text(
        "name: demo\nversion: 2.0.0\ntests:\n  - name: ok\n    command: 'true'\n"
    )
    git("add", ".")
    git("commit", "-m", "Add demo 2.0.0")
    published_200 = git("rev-parse", "HEAD")

    (tmp_path / "releases" / "demo").mkdir(parents=True)
    (tmp_path / "releases" / "demo" / "2.0.0.json").write_text(
        json.dumps({"apps": {"demo 2.0.0": {"version": "20261215"}}}) + "\n"
    )
    git("add", ".")
    git("commit", "-m", "Publish demo 2.0.0 release metadata")

    recipe["version"] = "1.0.0"
    recipe["build"]["base-image"] = "ubuntu:20.04"
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe))
    (recipe_dir / "fulltest.yaml").write_text(
        "name: demo\nversion: 1.0.0\ntests:\n  - name: ok\n    command: 'true'\n"
    )
    (recipe_dir / "pin_helper.sh").write_text("#!/bin/sh\necho 1.0.0\n")
    git("add", ".")
    git("commit", "-m", "Temporarily pin demo to 1.0.0")

    (tmp_path / "releases" / "demo" / "1.0.0.json").write_text(
        json.dumps({"apps": {"demo 1.0.0": {"version": "20261218"}}}) + "\n"
    )
    git("add", ".")
    git("commit", "-m", "Publish demo 1.0.0 release metadata")
    pinned_base = git("rev-parse", "HEAD")
    return published_200, pinned_base


def test_detect_skips_rebuild_when_restoring_published_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    published_200, base = _init_restore_repo(tmp_path, monkeypatch)
    git = one_pr_release.run_git
    git("checkout", "-b", "restore-200")
    git("rm", "recipes/demo/pin_helper.sh")
    git(
        "checkout",
        published_200,
        "--",
        "recipes/demo/build.yaml",
        "recipes/demo/fulltest.yaml",
    )
    git("commit", "-m", "Restore demo 2.0.0")

    outputs = {}
    monkeypatch.setattr(one_pr_release, "write_output", outputs.update)
    one_pr_release.command_detect(SimpleNamespace(base=base, head="HEAD"))

    assert json.loads(outputs["recipes"]) == []
    assert json.loads(outputs["runtime_recipes"]) == []
    assert json.loads(outputs["changed_recipes"]) == ["demo"]
    assert json.loads(outputs["source_only_recipes"]) == ["demo"]
    plan_data = json.loads(outputs["release_plan"])
    assert plan_data["decisions"] == [
        {
            "recipe": "demo",
            "action": "source_only",
            "reasons": ["restored-published-release"],
        }
    ]


def test_detect_runs_runtime_tests_when_restored_version_edits_fulltest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    published_200, base = _init_restore_repo(tmp_path, monkeypatch)
    git = one_pr_release.run_git
    git("checkout", "-b", "restore-200-test-edit")
    git("rm", "recipes/demo/pin_helper.sh")
    git("checkout", published_200, "--", "recipes/demo/build.yaml")
    (tmp_path / "recipes/demo/fulltest.yaml").write_text(
        "name: demo\nversion: 2.0.0\ntests:\n  - name: updated\n    command: 'true'\n"
    )
    git("commit", "-am", "Restore demo 2.0.0 with updated fulltest")

    outputs = {}
    monkeypatch.setattr(one_pr_release, "write_output", outputs.update)
    one_pr_release.command_detect(SimpleNamespace(base=base, head="HEAD"))

    assert json.loads(outputs["recipes"]) == []
    assert json.loads(outputs["runtime_recipes"]) == ["demo"]
    assert json.loads(outputs["source_only_recipes"]) == ["demo"]


def test_restore_requires_candidate_when_build_differs_from_latest_published_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    published_200, base = _init_restore_repo(tmp_path, monkeypatch)
    git = one_pr_release.run_git
    git("checkout", "-b", "restore-200-modified")
    git("rm", "recipes/demo/pin_helper.sh")
    git(
        "checkout",
        published_200,
        "--",
        "recipes/demo/build.yaml",
        "recipes/demo/fulltest.yaml",
    )
    recipe = yaml.safe_load((tmp_path / "recipes/demo/build.yaml").read_text())
    recipe["build"]["base-image"] = "ubuntu:22.04"
    (tmp_path / "recipes/demo/build.yaml").write_text(yaml.safe_dump(recipe))
    git("commit", "-am", "Restore demo 2.0.0 with base image change")

    assert one_pr_release.release_plan(base, "HEAD").candidate_recipes == ["demo"]


def test_restore_rejects_older_superseded_commit_of_same_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    git = one_pr_release.run_git
    git("init", "-b", "main")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "test")

    recipe_dir = write_recipe(tmp_path, "demo")
    recipe = yaml.safe_load((recipe_dir / "build.yaml").read_text())
    recipe["version"] = "2.0.0"
    recipe["build"]["base-image"] = "ubuntu:22.04"
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe))
    git("add", ".")
    git("commit", "-m", "Old demo 2.0.0")
    old_200 = git("rev-parse", "HEAD")

    recipe["build"]["base-image"] = "ubuntu:24.04"
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe))
    git("commit", "-am", "Updated demo 2.0.0")
    (tmp_path / "releases/demo").mkdir(parents=True)
    (tmp_path / "releases/demo/2.0.0.json").write_text("{}\n")
    git("add", ".")
    git("commit", "-m", "Publish updated demo 2.0.0")

    recipe["version"] = "1.0.0"
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe))
    git("commit", "-am", "Pin demo 1.0.0")
    base = git("rev-parse", "HEAD")

    git("checkout", "-b", "restore-old-200")
    git("checkout", old_200, "--", "recipes/demo/build.yaml")
    git("commit", "-m", "Try to restore superseded 2.0.0")

    assert one_pr_release.release_plan(base, "HEAD").candidate_recipes == ["demo"]


def test_restore_rejects_unpublished_prior_commit_and_changed_shared_input(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(one_pr_release, "REPO_ROOT", tmp_path)
    git = one_pr_release.run_git
    git("init", "-b", "main")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "test")

    (tmp_path / "macros").mkdir()
    (tmp_path / "macros/shared.yaml").write_text("directives: []\n")
    recipe_dir = write_recipe(tmp_path, "demo")
    recipe = yaml.safe_load((recipe_dir / "build.yaml").read_text())
    recipe["version"] = "2.0.0"
    recipe["build"]["directives"] = [{"include": "macros/shared.yaml"}]
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe))
    git("add", ".")
    git("commit", "-m", "Add demo 2.0.0 with macro")
    published_200 = git("rev-parse", "HEAD")
    (tmp_path / "releases/demo").mkdir(parents=True)
    (tmp_path / "releases/demo/2.0.0.json").write_text("{}\n")
    git("add", ".")
    git("commit", "-m", "Publish demo 2.0.0")

    # Source-only edit after release still allows restore.
    recipe["domains"] = ["neuroimaging"]
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe))
    git("commit", "-am", "Tag domain on demo 2.0.0")
    domain_200 = git("rev-parse", "HEAD")

    # Pin to 1.0.0.
    recipe["version"] = "1.0.0"
    recipe["build"]["directives"] = []
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe))
    git("commit", "-am", "Pin demo 1.0.0")
    pinned_base = git("rev-parse", "HEAD")

    # Restoring domain_200 (after source-only edit) skips rebuild.
    git("checkout", "-b", "restore-after-domain")
    git("checkout", domain_200, "--", "recipes/demo/build.yaml")
    git("commit", "-m", "Restore demo 2.0.0 with domain")
    assert one_pr_release.release_plan(pinned_base, "HEAD").candidate_recipes == []

    # Mutating the shared macro on main invalidates restore-without-rebuild.
    git("checkout", "main")
    (tmp_path / "macros/shared.yaml").write_text("directives: [{run: [changed]}]\n")
    git("commit", "-am", "Change shared macro")
    base_after_macro = git("rev-parse", "HEAD")
    git("checkout", "-b", "restore-after-macro")
    git("checkout", published_200, "--", "recipes/demo/build.yaml")
    git("commit", "-m", "Restore demo 2.0.0 after macro changed")
    assert one_pr_release.release_plan(base_after_macro, "HEAD").candidate_recipes == [
        "demo"
    ]

    # An unpublished image edit to 2.0.0 after the release metadata commit fails closed.
    git("checkout", "main")
    (tmp_path / "macros/shared.yaml").write_text("directives: []\n")
    git("commit", "-am", "Restore shared macro")
    recipe["version"] = "2.0.0"
    recipe["build"]["base-image"] = "ubuntu:22.04"
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe))
    git("commit", "-am", "Unpublished 2.0.0 image edit")
    unpublished_200 = git("rev-parse", "HEAD")
    recipe["version"] = "1.0.0"
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe))
    git("commit", "-am", "Pin 1.0.0 again")
    base_after_unpub = git("rev-parse", "HEAD")
    git("checkout", "-b", "restore-unpublished")
    git("checkout", unpublished_200, "--", "recipes/demo/build.yaml")
    git("commit", "-m", "Restore unpublished 2.0.0")
    assert one_pr_release.release_plan(base_after_unpub, "HEAD").candidate_recipes == [
        "demo"
    ]
