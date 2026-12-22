#!/usr/bin/env python3
"""Bind unprivileged PR container candidates to trusted promotion."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import yaml

SCRIPT_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(SCRIPT_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(SCRIPT_REPO_ROOT))

from builder.release import release_data
from builder.release_plan import (
    RETIREMENT_MANIFEST,
    RecipeDecision,
    ReleasePlan,
    parse_retirements,
    plan_recipe_changes,
    recipe_names_from_paths,
)
from builder.shared_inputs import SharedInputs, is_shared_path, working_tree_inputs
from builder.variants import concrete_variant_specs
from tools.sync_openrecon import is_openrecon_sync_eligible

REPO_ROOT = SCRIPT_REPO_ROOT
VERSION_PATTERN = re.compile(r"^[A-Za-z0-9._-]+$")
BUILD_DATE_PATTERN = re.compile(r"^[0-9]{8}$")
RECIPE_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
CANDIDATE_MANIFEST_FIELDS = (
    "recipe",
    "container",
    "variant",
    "architecture",
    "version",
    "build_date",
    "image_name",
    "candidate_tag",
    "docker_archive",
    "docker_sha256",
    "sif",
    "sif_sha256",
    "release_json",
    "pr_number",
    "head_sha",
    "recipe_fingerprint",
)
CANDIDATE_REPORT_SCHEMA_VERSION = 3
DIVE_STATUSES = {"success", "failure", "cancelled", "skipped", "unknown"}
LAUNCHER_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/+:-]*$")
ANSI_ESCAPE_PATTERN = re.compile(r"\x1b(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")
DIVE_EFFICIENCY_PATTERN = re.compile(r"\befficiency:\s*([0-9]+(?:\.[0-9]+)?)\s*%")
DIVE_WASTED_BYTES_PATTERN = re.compile(
    r"\bwastedBytes:\s*([0-9]+)\s+bytes\s+\(([^)]+)\)"
)
DIVE_USER_WASTED_PATTERN = re.compile(
    r"\buserWastedPercent:\s*([0-9]+(?:\.[0-9]+)?)\s*%"
)
DIVE_PERCENT_FAILURE_PATTERN = re.compile(
    r"FAIL:\s*(highestUserWastedPercent|lowestEfficiency):.*?"
    r"\([^=]+=([0-9]+(?:\.[0-9]+)?)\s*[<>]\s*"
    r"threshold=([0-9]+(?:\.[0-9]+)?)\)"
)
# The wasted-percentage rule divides waste by the bytes a recipe's own layers
# add, so for a container whose payload is smaller than the shared neurodocker
# preamble it measures that preamble rather than the recipe. vina adds one
# 8.7 MB apt layer and inherits ~57 MB of duplicated glibc, locales and dpkg
# metadata, which no recipe change can reach. Below this floor the ratio says
# nothing actionable; above it, waste is worth a maintainer's attention.
DIVE_RATIO_FLOOR_BYTES = 200 * 1024 * 1024
DIVE_RATIO_RULE = "highestUserWastedPercent"
DIVE_FAILED_RULE_PATTERN = re.compile(
    r"^\s*FAIL:\s*([A-Za-z][A-Za-z0-9_]*)", re.MULTILINE
)
DIVE_INEFFICIENT_FILE_PATTERN = re.compile(
    r"^\s*(\d+)\s+([0-9]+(?:\.[0-9]+)?\s+[kKMGT]?B)\s+(/\S.*)$"
)


def run_git(*args: str) -> str:
    """Run Git in the selected repository and return stripped stdout."""
    command = ["git", *args]
    try:
        result = subprocess.run(
            command,
            cwd=REPO_ROOT,
            check=True,
            capture_output=True,
            text=True,
        )
    except subprocess.CalledProcessError as error:
        stderr = (error.stderr or "").strip() or "no stderr output"
        raise RuntimeError(
            f"Git command failed: {shlex.join(command)}: {stderr}"
        ) from error
    return result.stdout.strip()


def sha256_file(path: Path) -> str:
    """Return the SHA-256 digest of a file without loading it into memory."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def recipe_fingerprint(recipe: str, revision: str | None = None) -> str:
    """Hash every file and relative path in a recipe directory."""
    if revision is not None:
        data = load_recipe(recipe, revision)
        prefix = f"recipes/{recipe}/"
        paths = run_git(
            "ls-tree", "-r", "--name-only", revision, "--", prefix
        ).splitlines()
        inputs = [(path, path.removeprefix(prefix)) for path in sorted(paths)]
        for root in shared_inputs_at(data, revision).roots:
            paths = run_git(
                "ls-tree", "-r", "--name-only", revision, "--", root
            ).splitlines()
            if not paths:
                raise RuntimeError(f"Missing shared build input at {revision}: {root}")
            inputs.extend((path, path) for path in sorted(paths))
        digest = hashlib.sha256()
        for path, relative in inputs:
            contents = subprocess.run(
                ["git", "show", f"{revision}:{path}"],
                cwd=REPO_ROOT,
                check=True,
                capture_output=True,
            ).stdout
            digest.update(relative.encode() + b"\0" + contents + b"\0")
        return digest.hexdigest()

    recipe_dir = REPO_ROOT / "recipes" / recipe
    if not (recipe_dir / "build.yaml").is_file():
        raise RuntimeError(f"Missing recipe: {recipe_dir / 'build.yaml'}")

    digest = hashlib.sha256()
    for path in sorted(item for item in recipe_dir.rglob("*") if item.is_file()):
        relative = path.relative_to(recipe_dir).as_posix()
        digest.update(relative.encode())
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    data = yaml.safe_load((recipe_dir / "build.yaml").read_text())
    for path in working_tree_inputs(data, REPO_ROOT).files(REPO_ROOT):
        digest.update(path.relative_to(REPO_ROOT).as_posix().encode())
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


def changed_files(base: str, head: str) -> list[str]:
    """List paths changed between a base commit and PR head."""
    output = run_git("diff", "--name-only", f"{base}...{head}")
    return [line for line in output.splitlines() if line]


def load_recipe_at(revision: str, recipe: str) -> dict[str, Any] | None:
    """Load build.yaml from a Git tree without rendering PR-authored templates."""
    relative = f"recipes/{recipe}/build.yaml"
    present = run_git("ls-tree", "--name-only", revision, "--", relative)
    if present != relative:
        return None
    try:
        data = yaml.safe_load(run_git("show", f"{revision}:{relative}"))
    except yaml.YAMLError as error:
        raise RuntimeError(
            f"Unable to parse {relative} at {revision}: {error}"
        ) from error
    if not isinstance(data, dict):
        raise RuntimeError(f"Recipe {relative} at {revision} must be a YAML mapping")
    return data


def load_retirements_at(revision: str) -> dict[str, str]:
    """Read the retirement manifest from a Git tree, tolerating its absence."""
    present = run_git("ls-tree", "--name-only", revision, "--", RETIREMENT_MANIFEST)
    if present != RETIREMENT_MANIFEST:
        return {}
    try:
        document = yaml.safe_load(run_git("show", f"{revision}:{RETIREMENT_MANIFEST}"))
    except yaml.YAMLError as error:
        raise RuntimeError(
            f"Unable to parse {RETIREMENT_MANIFEST} at {revision}: {error}"
        ) from error
    retired = parse_retirements(document)
    for recipe, successor in retired.items():
        if run_git(
            "ls-tree", "--name-only", revision, "--", f"recipes/{recipe}/build.yaml"
        ):
            raise RuntimeError(
                f"{RETIREMENT_MANIFEST} retires {recipe}, but "
                f"recipes/{recipe}/build.yaml is still present"
            )
        if successor and not run_git(
            "ls-tree", "--name-only", revision, "--", f"recipes/{successor}/build.yaml"
        ):
            raise RuntimeError(
                f"{recipe} is retired in favour of {successor}, which does not exist"
            )
    return retired


def shared_inputs_at(data: dict | None, revision: str) -> SharedInputs:
    def read(path: str) -> str | None:
        if not run_git("ls-tree", "--name-only", revision, "--", path):
            return None
        return run_git("show", f"{revision}:{path}")

    return SharedInputs.from_recipe(data, read)


class MixedPullRequest(RuntimeError):
    """A PR that changes recipes alongside other code, which promotion skips."""


def _is_ancestor(ancestor: str, descendant: str) -> bool:
    result = subprocess.run(
        ["git", "merge-base", "--is-ancestor", ancestor, descendant],
        cwd=REPO_ROOT,
        capture_output=True,
        check=False,
    )
    return result.returncode == 0


def _tree_blob_oid(revision: str, path: str) -> str | None:
    try:
        output = run_git("ls-tree", revision, "--", path)
    except RuntimeError:
        return None
    if not output:
        return None
    fields = output.splitlines()[0].split()
    return fields[2] if len(fields) >= 3 else None


def _recipe_changes_between_are_source_only(
    recipe: str, earlier: str, later: str
) -> bool:
    """Return whether *recipe* has no image-affecting changes from *earlier* to *later*."""
    earlier_recipe = load_recipe_at(earlier, recipe)
    later_recipe = load_recipe_at(later, recipe)
    if earlier_recipe is None or later_recipe is None:
        return False
    shared = SharedInputs(
        tuple(
            sorted(
                set(shared_inputs_at(earlier_recipe, earlier).roots)
                | set(shared_inputs_at(later_recipe, later).roots)
            )
        )
    )
    recipe_prefix = f"recipes/{recipe}/"
    diff_paths = [
        line
        for line in run_git("diff", "--name-only", earlier, later).splitlines()
        if line
    ]
    relevant = [
        path
        for path in diff_paths
        if path.startswith(recipe_prefix) or shared.contains(path)
    ]
    if not relevant:
        return True
    plan = plan_recipe_changes(
        relevant,
        {recipe: earlier_recipe},
        {recipe: later_recipe},
        shared_dependencies={recipe: shared},
    )
    return not plan.candidate_recipes


def _restored_published_commit(
    recipe: str,
    base: str,
    head: str,
    base_recipe: dict[str, Any] | None,
    head_recipe: dict[str, Any] | None,
) -> str | None:
    """Return the trusted prior base commit when *head* restores a published release.

    This handles restoring a recipe to its previously published version after a
    temporary historical-version pin without rebuilding an identical container.
    It fails closed unless every declared variant already has release metadata on
    *base*, the most recent first-parent *base* commit for that version matches
    the published release, and *head* introduces no image-affecting recipe or
    shared-input changes relative to that commit.
    """
    if base_recipe is None or head_recipe is None:
        return None
    base_version = str(base_recipe.get("version", ""))
    head_version = str(head_recipe.get("version", ""))
    if (
        not head_version
        or head_version == base_version
        or not VERSION_PATTERN.fullmatch(head_version)
    ):
        return None
    try:
        specs = concrete_variant_specs(head_recipe)
        containers = [validate_recipe_identifier(str(spec["name"])) for spec in specs]
    except (KeyError, TypeError, ValueError, RuntimeError):
        return None

    release_commits: dict[str, str] = {}
    for container in containers:
        release_path = f"releases/{container}/{head_version}.json"
        if _tree_blob_oid(base, release_path) is None:
            return None
        try:
            release_log = run_git(
                "log",
                "--first-parent",
                "--format=%H",
                "-n",
                "1",
                base,
                "--",
                release_path,
            )
        except RuntimeError:
            return None
        if not release_log:
            return None
        release_commits[container] = release_log.splitlines()[0]

    try:
        history = run_git(
            "log",
            "--first-parent",
            "--format=%H",
            base,
            "--",
            f"recipes/{recipe}/build.yaml",
        ).splitlines()
    except RuntimeError:
        return None

    prior: str | None = None
    for commit in history:
        try:
            candidate = load_recipe_at(commit, recipe)
        except RuntimeError:
            return None
        if candidate is not None and str(candidate.get("version", "")) == head_version:
            prior = commit
            break
    if prior is None:
        return None

    for release_commit in set(release_commits.values()):
        if _is_ancestor(prior, release_commit):
            continue
        if _is_ancestor(release_commit, prior):
            try:
                release_recipe = load_recipe_at(release_commit, recipe)
            except RuntimeError:
                return None
            if (
                release_recipe is None
                or str(release_recipe.get("version", "")) != head_version
                or not _recipe_changes_between_are_source_only(
                    recipe, release_commit, prior
                )
            ):
                return None
            continue
        return None

    try:
        if not _recipe_changes_between_are_source_only(recipe, prior, head):
            return None
    except RuntimeError:
        return None
    return prior


def _plan_with_restores(base: str, head: str) -> tuple[ReleasePlan, dict[str, str]]:
    """Plan recipe work from Git trees using trusted, non-rendering policy."""
    paths = changed_files(base, head)
    names = recipe_names_from_paths(paths)
    if any(is_shared_path(path) for path in paths):
        tree = run_git("ls-tree", "-r", "--name-only", head, "--", "recipes")
        names = sorted(
            set(names)
            | {
                path.split("/")[1]
                for path in tree.splitlines()
                if re.fullmatch(r"recipes/[^/]+/build.yaml", path)
            }
        )
    base_recipes = {recipe: load_recipe_at(base, recipe) for recipe in names}
    head_recipes = {recipe: load_recipe_at(head, recipe) for recipe in names}
    # Reading the manifest costs a Git call, so only consult it when a recipe
    # actually vanished or the manifest itself is part of the change.
    consult_manifest = (
        any(data is None for data in head_recipes.values())
        or RETIREMENT_MANIFEST in paths
    )
    dependencies = {
        name: SharedInputs(
            tuple(
                sorted(
                    set(shared_inputs_at(base_recipes[name], base).roots)
                    | set(shared_inputs_at(head_recipes[name], head).roots)
                )
            )
        )
        for name in names
    }
    plan = plan_recipe_changes(
        paths,
        base_recipes,
        head_recipes,
        load_retirements_at(head) if consult_manifest else {},
        shared_dependencies=dependencies,
    )
    restored: dict[str, str] = {}
    if plan.candidate_recipes:
        updated_decisions: list[RecipeDecision] = []
        for decision in plan.decisions:
            if decision.action == "candidate":
                prior = _restored_published_commit(
                    decision.recipe,
                    base,
                    head,
                    base_recipes.get(decision.recipe),
                    head_recipes.get(decision.recipe),
                )
                if prior is not None:
                    restored[decision.recipe] = prior
                    updated_decisions.append(
                        RecipeDecision(
                            decision.recipe,
                            "source_only",
                            ("restored-published-release",),
                        )
                    )
                    continue
            updated_decisions.append(decision)
        if restored:
            plan = ReleasePlan(tuple(updated_decisions))
    if not plan.candidate_recipes:
        return plan, restored

    allowed = tuple(
        f"recipes/{recipe}/" for recipe in plan.changed_recipes + plan.retired_recipes
    )
    shared_inputs = [dependencies[name] for name in plan.candidate_recipes]
    unrelated = [
        path
        for path in paths
        if not path.startswith(allowed)
        and path != RETIREMENT_MANIFEST
        and not any(inputs.contains(path) for inputs in shared_inputs)
    ]
    if unrelated:
        raise MixedPullRequest(
            "Automated releases require a recipe-only PR. Unrelated paths: "
            + ", ".join(unrelated)
        )
    for recipe in plan.candidate_recipes:
        if not (REPO_ROOT / "recipes" / recipe / "fulltest.yaml").is_file():
            raise RuntimeError(f"recipes/{recipe}/fulltest.yaml is required")
    return plan, restored


def release_plan(base: str, head: str) -> ReleasePlan:
    """Plan recipe work from Git trees using trusted, non-rendering policy."""
    plan, _ = _plan_with_restores(base, head)
    return plan


def recipe_changes_since_merge_are_source_only(recipe: str, merge_sha: str) -> bool:
    """Allow finalization past concurrent changes that preserve the image."""
    base_recipe = load_recipe_at(merge_sha, recipe)
    head_recipe = load_recipe_at("HEAD", recipe)
    recipe_prefix = f"recipes/{recipe}/"
    relevant_paths = [
        path
        for path in changed_files(merge_sha, "HEAD")
        if path.startswith(recipe_prefix)
        or shared_inputs_at(base_recipe, merge_sha).contains(path)
        or shared_inputs_at(head_recipe, "HEAD").contains(path)
    ]
    if not relevant_paths:
        return False

    plan = plan_recipe_changes(
        relevant_paths,
        {recipe: base_recipe},
        {recipe: head_recipe},
        shared_dependencies={
            recipe: SharedInputs(
                tuple(
                    sorted(
                        set(shared_inputs_at(base_recipe, merge_sha).roots)
                        | set(shared_inputs_at(head_recipe, "HEAD").roots)
                    )
                )
            )
        },
    )
    return plan.source_only_recipes == [recipe]


def stale_candidate_recipes(tested: list[str], head: str, merged: str) -> list[str]:
    """List recipes merging head would publish without a matching candidate.

    merged is the checked-out merge of head into main. Promotion plans that
    merge against main and requires each planned recipe to carry the
    fingerprint its candidate was built from, so a recipe main has edited, or
    one that newly depends on a shared input the PR changes, would fail there.
    """
    return [
        recipe
        for recipe in release_plan(f"{merged}^1", merged).candidate_recipes
        if recipe not in tested
        or recipe_fingerprint(recipe, merged) != recipe_fingerprint(recipe, head)
    ]


def build_date(recipe: str, revision: str = "HEAD") -> str:
    """Return the last recipe or shared-input commit date in release-tag format."""
    data = load_recipe_at(revision, recipe)
    value = run_git(
        "log",
        "-1",
        "--format=%ad",
        "--date=format:%Y%m%d",
        revision,
        "--",
        f"recipes/{recipe}",
        *shared_inputs_at(data, revision).roots,
    )
    if not value:
        raise RuntimeError(f"Could not determine build date for {recipe}")
    return value


def load_recipe(recipe: str, revision: str | None = None) -> dict[str, Any]:
    """Load a recipe build file and require a mapping at its root."""
    if revision is not None:
        data = load_recipe_at(revision, recipe)
        if data is None:
            raise RuntimeError(f"Missing recipe at {revision}: {recipe}")
        return data
    path = REPO_ROOT / "recipes" / recipe / "build.yaml"
    try:
        contents = path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as error:
        raise RuntimeError(f"Unable to read recipe YAML {path}: {error}") from error
    try:
        data = yaml.safe_load(contents)
    except yaml.YAMLError as error:
        raise RuntimeError(f"Unable to parse recipe YAML {path}: {error}") from error
    if not isinstance(data, dict):
        raise RuntimeError(f"Invalid recipe YAML: {path}")
    return data


def resolve_variant(
    recipe: str, variant: str, revision: str | None = None
) -> dict[str, Any]:
    """Return the declared concrete identity for a recipe variant selector.

    The selector reaches promotion inside an untrusted candidate manifest, so it
    is always resolved against the merged recipe rather than trusted as a name.
    """
    data = load_recipe(recipe, revision)
    for spec in concrete_variant_specs(data):
        if str(spec["variant"]) == variant:
            return spec
    declared = ", ".join(
        str(spec["variant"]) or "default" for spec in concrete_variant_specs(data)
    )
    raise RuntimeError(
        f"Recipe {recipe} does not declare variant {variant or 'default'!r}; declared: {declared}"
    )


def inspect_recipe(
    recipe: str,
    head_sha: str,
    variant: str = "",
    candidate_build_date: str | None = None,
    revision: str | None = None,
) -> dict[str, str]:
    """Derive safe candidate names and release identifiers for a recipe variant."""
    data = load_recipe(recipe, revision)
    if "version" not in data:
        raise RuntimeError(f"Recipe {recipe} build.yaml is missing a version field")
    version = str(data["version"])
    if not VERSION_PATTERN.fullmatch(version):
        raise RuntimeError(
            f"Recipe {recipe} has an invalid version {version!r}; "
            "use only letters, numbers, dots, underscores, and hyphens"
        )
    spec = resolve_variant(recipe, variant, revision)
    container = validate_recipe_identifier(str(spec["name"]))
    date = (
        candidate_build_date
        if candidate_build_date is not None
        else build_date(recipe, head_sha)
    )
    if not isinstance(date, str) or not BUILD_DATE_PATTERN.fullmatch(date):
        raise RuntimeError(f"Invalid build date for {container}: {date!r}")
    image_name = f"{container}_{version}"
    return {
        "recipe": recipe,
        "container": container,
        "variant": variant,
        "architecture": str(spec["architecture"]),
        "version": version,
        "build_date": date,
        "image_name": image_name,
        "candidate_tag": f"nd-candidate-{container}:{head_sha[:12]}",
        "docker_archive": f"{image_name}_{date}.docker.tar",
        "sif": f"{image_name}_{date}.simg",
    }


def write_output(values: dict[str, str]) -> None:
    """Write values as GitHub step outputs or print them for local use."""
    for key, value in values.items():
        if any(ch in str(key) for ch in ("\r", "\n", "\x00", "=")):
            raise ValueError(f"unsafe GITHUB_OUTPUT key: {key!r}")
        if any(ch in str(value) for ch in ("\r", "\n", "\x00")):
            raise ValueError(f"unsafe GITHUB_OUTPUT value for {key}: {value!r}")
    output = os.environ.get("GITHUB_OUTPUT")
    if not output:
        for key, value in values.items():
            print(f"{key}={value}")
        return
    with Path(output).open("a", encoding="utf-8") as handle:
        for key, value in values.items():
            handle.write(f"{key}={value}\n")


def detect_targets(recipes: list[str]) -> list[dict[str, str]]:
    """Expand changed recipes into the concrete containers they now declare."""
    targets = []
    for recipe in recipes:
        data = load_recipe(recipe)
        version = str(data.get("version", ""))
        if not VERSION_PATTERN.fullmatch(version):
            raise RuntimeError(f"Recipe {recipe} has an invalid version {version!r}")
        for spec in concrete_variant_specs(data):
            targets.append(
                {
                    "recipe": recipe,
                    "variant": str(spec["variant"]),
                    "architecture": str(spec["architecture"]),
                    "version": version,
                    # The identity becomes an artifact name and a build path, so
                    # it is checked here rather than only at promotion time.
                    "container": validate_recipe_identifier(str(spec["name"])),
                }
            )
    return targets


def command_detect(args: argparse.Namespace) -> None:
    """Implement the detect CLI command."""
    plan, restored = _plan_with_restores(args.base, args.head)
    recipes = plan.candidate_recipes
    paths = set(changed_files(args.base, args.head))
    runtime_recipes = []
    for recipe in plan.changed_recipes:
        if recipe in recipes:
            continue
        fulltest_path = f"recipes/{recipe}/fulltest.yaml"
        if fulltest_path not in paths:
            continue
        if recipe in restored and _tree_blob_oid(
            restored[recipe], fulltest_path
        ) == _tree_blob_oid(args.head, fulltest_path):
            continue
        runtime_recipes.append(recipe)
    write_output(
        {
            "recipes": json.dumps(recipes),
            "targets": json.dumps(detect_targets(recipes)),
            "changed_recipes": json.dumps(plan.changed_recipes),
            "source_only_recipes": json.dumps(plan.source_only_recipes),
            "runtime_recipes": json.dumps(runtime_recipes),
            "retired_recipes": json.dumps(plan.retired_recipes),
            "release_plan": json.dumps(plan.as_dict(), separators=(",", ":")),
        }
    )


def command_freshness(args: argparse.Namespace) -> None:
    """Fail when merging now would publish recipes the candidates never built."""
    try:
        stale = stale_candidate_recipes(
            json.loads(args.recipes), args.head, args.merged
        )
    except MixedPullRequest as error:
        print(f"{error}\nPromotion skips this PR, so there is nothing to compare.")
        return
    if stale:
        raise RuntimeError(
            "Merging into main now would publish "
            + ", ".join(stale)
            + " as no candidate from this branch built it, because main changed "
            "its build inputs after the branch was cut. Update the branch to "
            "rebuild the candidates."
        )
    print("Tested candidates match what a merge would publish.")


def command_inspect(args: argparse.Namespace) -> None:
    """Implement the inspect CLI command."""
    write_output(inspect_recipe(args.recipe, args.head_sha, args.variant))


def command_manifest(args: argparse.Namespace) -> None:
    """Create the release preview and provenance manifest for a candidate."""
    info = inspect_recipe(args.recipe, args.head_sha, args.variant)
    candidate_dir = Path(args.candidate_dir)
    docker_archive = candidate_dir / info["docker_archive"]
    sif = candidate_dir / info["sif"]
    if not docker_archive.is_file() or not sif.is_file():
        raise RuntimeError("Candidate Docker archive or SIF is missing")

    recipe = load_recipe(args.recipe)
    metadata = release_data(
        info["container"],
        info["version"],
        recipe,
        info["build_date"],
        info["architecture"],
        info["variant"],
        source_recipe=args.recipe,
    )
    release_path = candidate_dir / f"{info['version']}.json"
    release_path.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
    manifest = {
        **info,
        "pr_number": args.pr_number,
        "head_sha": args.head_sha,
        "recipe_fingerprint": recipe_fingerprint(args.recipe),
        "docker_sha256": sha256_file(docker_archive),
        "sif_sha256": sha256_file(sif),
        "release_json": release_path.name,
    }
    (candidate_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
    )


def _result_count(data: dict[str, Any], field: str) -> int:
    """Read a non-negative integer count from test result JSON."""
    value = data.get(field, 0)
    if isinstance(value, bool):
        raise RuntimeError(f"Invalid candidate test result {field}: {value!r}")
    try:
        result = int(value)
    except (TypeError, ValueError) as error:
        raise RuntimeError(
            f"Invalid candidate test result {field}: {value!r}"
        ) from error
    if result < 0:
        raise RuntimeError(f"Invalid candidate test result {field}: {value!r}")
    return result


def dive_gate_outcome(report_path: Path, status: str) -> tuple[str, str]:
    """Decide the Dive gate, waiving the ratio rule on small absolute waste."""
    if status not in DIVE_STATUSES:
        raise RuntimeError(f"Invalid Dive status: {status!r}")
    if status == "success":
        return "success", "Dive reported no policy failures"
    if status != "failure" or not report_path.is_file():
        return "failure", f"Dive did not complete: {status}"

    try:
        text = ANSI_ESCAPE_PATTERN.sub("", report_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError) as error:
        raise RuntimeError(
            f"Unable to read Dive report {report_path}: {error}"
        ) from error

    failed = set(DIVE_FAILED_RULE_PATTERN.findall(text))
    if failed != {DIVE_RATIO_RULE}:
        return "failure", f"Dive failed: {', '.join(sorted(failed)) or 'unknown rule'}"

    match = DIVE_WASTED_BYTES_PATTERN.search(text)
    if match is None:
        return "failure", f"Dive failed {DIVE_RATIO_RULE} and reported no wasted bytes"

    wasted = int(match.group(1))
    if wasted >= DIVE_RATIO_FLOOR_BYTES:
        return "failure", (
            f"Dive failed {DIVE_RATIO_RULE} on {match.group(2).strip()} of waste, "
            f"at or above the {DIVE_RATIO_FLOOR_BYTES // (1024 * 1024)} MB floor"
        )
    return "success", (
        f"{DIVE_RATIO_RULE} waived: {match.group(2).strip()} of waste is below the "
        f"{DIVE_RATIO_FLOOR_BYTES // (1024 * 1024)} MB floor, so the ratio reflects "
        "base-image churn rather than this recipe"
    )


def build_dive_summary(report_path: Path, status: str) -> dict[str, Any]:
    """Extract bounded, data-only Dive findings for the trusted PR reporter."""
    if status not in DIVE_STATUSES:
        raise RuntimeError(f"Invalid Dive status: {status!r}")

    summary: dict[str, Any] = {
        "status": status,
        "failed_checks": [],
        "inefficient_files": [],
    }
    if not report_path.is_file():
        return summary

    try:
        text = report_path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as error:
        raise RuntimeError(
            f"Unable to read Dive report {report_path}: {error}"
        ) from error
    text = ANSI_ESCAPE_PATTERN.sub("", text)

    if match := DIVE_EFFICIENCY_PATTERN.search(text):
        summary["efficiency_percent"] = float(match.group(1))
    if match := DIVE_WASTED_BYTES_PATTERN.search(text):
        summary["wasted_bytes"] = int(match.group(1))
        summary["wasted_bytes_display"] = match.group(2).strip()
    if match := DIVE_USER_WASTED_PATTERN.search(text):
        summary["user_wasted_percent"] = float(match.group(1))

    for match in DIVE_PERCENT_FAILURE_PATTERN.finditer(text):
        summary["failed_checks"].append(
            {
                "name": match.group(1),
                "actual_percent": float(match.group(2)) * 100,
                "threshold_percent": float(match.group(3)) * 100,
            }
        )

    for line in text.splitlines():
        match = DIVE_INEFFICIENT_FILE_PATTERN.match(line)
        if not match:
            continue
        path = match.group(3).strip()
        if len(path) > 512 or any(ord(character) < 32 for character in path):
            continue
        summary["inefficient_files"].append(
            {
                "count": int(match.group(1)),
                "wasted_space": match.group(2),
                "path": path,
            }
        )
        if len(summary["inefficient_files"]) == 5:
            break

    return summary


def build_candidate_report(
    candidate_dir: Path, *, dive_status: str = "unknown"
) -> dict[str, Any]:
    """Build the compact, data-only report consumed by the trusted PR reporter."""
    if dive_status not in DIVE_STATUSES:
        raise RuntimeError(f"Invalid Dive status: {dive_status!r}")
    manifest = load_candidate_manifest(candidate_dir)
    results_path = candidate_dir / "test-results.json"
    try:
        results = json.loads(results_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise RuntimeError(
            f"Unable to read candidate test results {results_path}: {error}"
        ) from error
    if not isinstance(results, dict):
        raise RuntimeError(
            f"Candidate test results must be a JSON object: {results_path}"
        )

    total = _result_count(results, "total_tests")
    passed = _result_count(results, "passed")
    failed = _result_count(results, "failed")
    skipped = _result_count(results, "skipped")
    if passed + failed + skipped != total:
        raise RuntimeError(
            "Candidate test result counts do not add up: "
            f"passed {passed}, failed {failed}, skipped {skipped}, total {total}"
        )

    fulltest = results.get("fulltest_summary", {}) or {}
    if not isinstance(fulltest, dict):
        raise RuntimeError("Candidate fulltest_summary must be a JSON object")

    failed_tests = []
    passed_tests = []
    test_results = results.get("test_results", []) or []
    if not isinstance(test_results, list):
        raise RuntimeError("Candidate test_results must be a JSON array")
    for test in test_results:
        if not isinstance(test, dict):
            continue
        name = str(test.get("name", "unnamed"))[:200]
        if test.get("status") == "failed":
            failed_tests.append(name)
        elif test.get("status") == "passed":
            passed_tests.append(name)

    recipe = load_recipe(validate_recipe_identifier(manifest["recipe"]))
    deploy = recipe.get("deploy") or {}
    bins = deploy.get("bins") if isinstance(deploy, dict) else None
    launcher = None
    if isinstance(bins, list):
        launcher = next(
            (
                item
                for item in bins
                if isinstance(item, str) and LAUNCHER_PATTERN.fullmatch(item)
            ),
            None,
        )

    return {
        "schema_version": CANDIDATE_REPORT_SCHEMA_VERSION,
        "recipe": manifest["recipe"],
        "container": manifest["container"],
        "variant": manifest["variant"],
        "architecture": manifest["architecture"],
        "version": manifest["version"],
        "build_date": manifest["build_date"],
        "docker_archive": manifest["docker_archive"],
        "sif": manifest["sif"],
        "candidate_tag": manifest["candidate_tag"],
        "launcher": launcher,
        "pr_number": manifest["pr_number"],
        "head_sha": manifest["head_sha"],
        "tests": {
            "total": total,
            "passed": passed,
            "failed": failed,
            "skipped": skipped,
            "fulltest_total": _result_count(fulltest, "total_tests"),
            "fulltest_passed": _result_count(fulltest, "tests_passed"),
            "fulltest_failed": _result_count(fulltest, "tests_failed"),
            "suites_total": _result_count(fulltest, "total_suites"),
            "suites_passed": _result_count(fulltest, "suites_passed"),
            "passed_tests": passed_tests[:20],
            "failed_tests": failed_tests,
        },
        "dive": build_dive_summary(candidate_dir / "dive-report.txt", dive_status),
    }


def command_report(args: argparse.Namespace) -> None:
    """Write a compact candidate report without copying test logs into a PR comment."""
    candidate_dir = Path(args.candidate_dir)
    report = build_candidate_report(candidate_dir, dive_status=args.dive_status)
    (candidate_dir / "candidate-report.json").write_text(
        json.dumps(report, indent=2) + "\n", encoding="utf-8"
    )


def validate_recipe_identifier(recipe: Any) -> str:
    """Return a safe recipe identifier or reject manifest path injection."""
    if not isinstance(recipe, str) or not RECIPE_PATTERN.fullmatch(recipe):
        raise RuntimeError(f"Invalid candidate recipe identifier: {recipe!r}")
    return recipe


def candidate_file(candidate_dir: Path, value: Any, field: str) -> Path:
    """Resolve a manifest filename while confining it to the candidate directory."""
    if not isinstance(value, str) or not value or "\\" in value:
        raise RuntimeError(f"Invalid candidate {field}: {value!r}")
    relative = Path(value)
    if relative.is_absolute() or relative.name != value:
        raise RuntimeError(f"Invalid candidate {field}: {value!r}")
    root = candidate_dir.resolve()
    path = (root / relative).resolve()
    if path.parent != root:
        raise RuntimeError(f"Candidate {field} escapes {candidate_dir}: {value!r}")
    return path


def load_candidate_manifest(candidate_dir: Path) -> dict[str, Any]:
    """Load a candidate manifest and require its complete object schema."""
    path = candidate_dir / "manifest.json"
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise RuntimeError(
            f"Unable to read candidate manifest {path}: {error}"
        ) from error
    if not isinstance(manifest, dict):
        raise RuntimeError(f"Candidate manifest must be a JSON object: {path}")
    missing = [field for field in CANDIDATE_MANIFEST_FIELDS if field not in manifest]
    if missing:
        raise RuntimeError(
            f"Candidate manifest {path} is missing fields: {', '.join(missing)}"
        )
    return manifest


def verify_candidate(
    candidate_dir: Path,
    expected_head_sha: str,
    expected_pr_number: int | None = None,
    expected_merge_sha: str | None = None,
) -> dict[str, Any]:
    """Verify a candidate against its PR identity and the merged recipe."""
    manifest = load_candidate_manifest(candidate_dir)
    recipe = validate_recipe_identifier(manifest.get("recipe"))
    variant = manifest.get("variant")
    if not isinstance(variant, str):
        raise RuntimeError(f"Invalid candidate variant for {recipe}: {variant!r}")
    # Resolving the selector against the merged recipe is what stops a candidate
    # from inventing a container identity and promoting itself into an
    # unrelated releases/ directory.
    # A squash merge deliberately leaves the PR head outside main's history.
    # The candidate job derived this date from that exact head before packaging;
    # promotion binds the manifest back to the event head, PR, merged recipe
    # fingerprint, artifact names, release JSON, and artifact checksums below.
    # Reusing the validated candidate date avoids fetching PR-authored Git
    # objects into this privileged pull_request_target job.
    expected_info = inspect_recipe(
        recipe,
        expected_head_sha,
        variant,
        manifest.get("build_date"),
    )
    container = expected_info["container"]
    if candidate_dir.name != container:
        raise RuntimeError(f"Candidate directory does not match container {container}")
    if manifest.get("container") != container:
        raise RuntimeError(f"Candidate container mismatch for {recipe}")
    if manifest["head_sha"] != expected_head_sha:
        raise RuntimeError(f"Candidate head SHA mismatch for {container}")
    if expected_pr_number is not None and manifest["pr_number"] != expected_pr_number:
        raise RuntimeError(f"Candidate PR number mismatch for {container}")
    fingerprint_changed = manifest["recipe_fingerprint"] != recipe_fingerprint(recipe)
    source_only_change = (
        expected_merge_sha is not None
        and recipe_changes_since_merge_are_source_only(recipe, expected_merge_sha)
    )
    if fingerprint_changed and not source_only_change:
        raise RuntimeError(f"Merged recipe differs from tested candidate: {container}")

    expected_release_json = f"{expected_info['version']}.json"
    paths = {
        "docker_archive": candidate_file(
            candidate_dir, manifest.get("docker_archive"), "docker archive"
        ),
        "sif": candidate_file(candidate_dir, manifest.get("sif"), "SIF"),
        "release_json": candidate_file(
            candidate_dir, manifest.get("release_json"), "release JSON"
        ),
    }
    expected_values = {
        "container": container,
        "variant": variant,
        "architecture": expected_info["architecture"],
        "version": expected_info["version"],
        "build_date": expected_info["build_date"],
        "image_name": expected_info["image_name"],
        "candidate_tag": expected_info["candidate_tag"],
        "docker_archive": expected_info["docker_archive"],
        "sif": expected_info["sif"],
        "release_json": expected_release_json,
    }
    for field, expected in expected_values.items():
        if manifest.get(field) != expected:
            raise RuntimeError(
                f"Candidate {field} mismatch for {container}: "
                f"expected {expected!r}, got {manifest.get(field)!r}"
            )
    for filename_key, digest_key in (
        ("docker_archive", "docker_sha256"),
        ("sif", "sif_sha256"),
    ):
        path = paths[filename_key]
        if not path.is_file() or sha256_file(path) != manifest[digest_key]:
            raise RuntimeError(f"Checksum mismatch: {path}")

    expected_release = release_data(
        container,
        expected_info["version"],
        load_recipe(recipe),
        expected_info["build_date"],
        expected_info["architecture"],
        variant,
        source_recipe=recipe,
    )
    actual_release = json.loads(paths["release_json"].read_text(encoding="utf-8"))
    if actual_release != expected_release:
        raise RuntimeError(f"Release JSON mismatch for {container}")
    return {**manifest, **expected_values, "recipe": recipe}


def command_verify(args: argparse.Namespace) -> None:
    """Verify all candidate directories and write their trusted manifests."""
    manifests = [
        verify_candidate(path.parent, args.head_sha, args.pr_number, args.merge_sha)
        for path in sorted(Path(args.bundle).glob("*/manifest.json"))
    ]
    if not manifests:
        raise RuntimeError(f"No candidate manifests found under {args.bundle}")
    Path(args.output).write_text(
        json.dumps(manifests, indent=2) + "\n", encoding="utf-8"
    )


def verify_published_metadata(
    bundle: Path,
    manifests_path: Path,
    expected_head_sha: str,
    expected_pr_number: int,
    expected_merge_sha: str | None = None,
    *,
    exclude_superseded: bool = False,
) -> list[dict[str, Any]]:
    """Revalidate small promotion metadata after large artifacts are published."""
    if exclude_superseded and expected_merge_sha is None:
        raise RuntimeError("Selecting current metadata requires the trusted merge SHA")
    if expected_merge_sha is not None:
        run_git("merge-base", "--is-ancestor", expected_merge_sha, "HEAD")
    try:
        manifests = json.loads(manifests_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise RuntimeError(
            f"Unable to read published manifests {manifests_path}: {error}"
        ) from error
    if not isinstance(manifests, list) or not manifests:
        raise RuntimeError("Published manifests must be a non-empty JSON array")

    containers: set[str] = set()
    current = []
    superseded = []
    for manifest in manifests:
        if not isinstance(manifest, dict):
            raise RuntimeError("Each published manifest must be a JSON object")
        missing = [
            field for field in CANDIDATE_MANIFEST_FIELDS if field not in manifest
        ]
        if missing:
            raise RuntimeError(
                "Published manifest is missing fields: " + ", ".join(missing)
            )

        recipe = validate_recipe_identifier(manifest.get("recipe"))
        container = validate_recipe_identifier(manifest.get("container"))
        if container in containers:
            raise RuntimeError(f"Duplicate published container manifest: {container}")
        containers.add(container)

        variant = manifest.get("variant")
        if not isinstance(variant, str):
            raise RuntimeError(f"Invalid candidate variant for {recipe}: {variant!r}")
        expected_info = inspect_recipe(
            recipe,
            expected_head_sha,
            variant,
            manifest.get("build_date"),
            revision=expected_merge_sha,
        )
        if manifest.get("head_sha") != expected_head_sha:
            raise RuntimeError(f"Published head SHA mismatch for {container}")
        if manifest.get("pr_number") != expected_pr_number:
            raise RuntimeError(f"Published PR number mismatch for {container}")
        for field in ("recipe_fingerprint", "docker_sha256", "sif_sha256"):
            value = manifest.get(field)
            if (
                not isinstance(value, str)
                or re.fullmatch(r"[0-9a-f]{64}", value) is None
            ):
                raise RuntimeError(f"Invalid published {field} for {container}")
        if manifest["recipe_fingerprint"] != recipe_fingerprint(
            recipe, expected_merge_sha
        ):
            raise RuntimeError(
                f"Trusted recipe differs from published candidate: {container}"
            )

        expected_release_json = f"{expected_info['version']}.json"
        expected_values = {
            "recipe": recipe,
            "container": expected_info["container"],
            "variant": variant,
            "architecture": expected_info["architecture"],
            "version": expected_info["version"],
            "build_date": expected_info["build_date"],
            "image_name": expected_info["image_name"],
            "candidate_tag": expected_info["candidate_tag"],
            "docker_archive": expected_info["docker_archive"],
            "sif": expected_info["sif"],
            "release_json": expected_release_json,
        }
        for field, expected in expected_values.items():
            if manifest.get(field) != expected:
                raise RuntimeError(
                    f"Published {field} mismatch for {container}: "
                    f"expected {expected!r}, got {manifest.get(field)!r}"
                )

        release_path = candidate_file(
            bundle / container,
            manifest.get("release_json"),
            "release JSON",
        )
        try:
            actual_release = json.loads(release_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as error:
            raise RuntimeError(
                f"Unable to read published release JSON {release_path}: {error}"
            ) from error
        expected_release = release_data(
            container,
            expected_info["version"],
            load_recipe(recipe, expected_merge_sha),
            expected_info["build_date"],
            expected_info["architecture"],
            variant,
            source_recipe=recipe,
        )
        if actual_release != expected_release:
            raise RuntimeError(f"Published release JSON mismatch for {container}")

        fingerprint_changed = manifest["recipe_fingerprint"] != recipe_fingerprint(
            recipe
        )
        source_only_change = (
            expected_merge_sha is not None
            and recipe_changes_since_merge_are_source_only(recipe, expected_merge_sha)
        )
        if fingerprint_changed and not source_only_change:
            if not exclude_superseded:
                raise RuntimeError(
                    f"Merged recipe differs from published candidate: {container}"
                )
            superseded.append(container)
            continue
        expected_current_release = release_data(
            container,
            expected_info["version"],
            load_recipe(recipe),
            expected_info["build_date"],
            expected_info["architecture"],
            variant,
            source_recipe=recipe,
        )
        if actual_release != expected_current_release:
            raise RuntimeError(f"Published release JSON mismatch for {container}")
        existing_path = REPO_ROOT / "releases" / container / expected_release_json
        if existing_path.exists():
            try:
                existing = json.loads(existing_path.read_text(encoding="utf-8"))
                dates = [app["version"] for app in existing["apps"].values()]
                if not dates or any(
                    not isinstance(date, str) or not BUILD_DATE_PATTERN.fullmatch(date)
                    for date in dates
                ):
                    raise ValueError("invalid release build dates")
            except (
                OSError,
                UnicodeError,
                ValueError,
                KeyError,
                TypeError,
                AttributeError,
            ) as error:
                raise RuntimeError(
                    f"Invalid existing release metadata: {existing_path}"
                ) from error
            if max(dates) > expected_info["build_date"]:
                if not exclude_superseded:
                    raise RuntimeError(f"Newer release already exists for {container}")
                superseded.append(container)
                continue
        current.append(manifest)
    for container in superseded:
        print(f"Excluded superseded candidate: {container}")
    return current


def command_dive_gate(args: argparse.Namespace) -> None:
    """Apply the size-aware Dive policy to one candidate's report."""
    outcome, reason = dive_gate_outcome(
        Path(args.candidate_dir) / "dive-report.txt", args.status
    )
    print(reason)
    if outcome != "success":
        raise SystemExit(1)


def command_verify_metadata(args: argparse.Namespace) -> None:
    """Verify staged metadata without downloading Docker or SIF artifacts."""
    verify_published_metadata(
        Path(args.bundle),
        Path(args.manifests),
        args.head_sha,
        args.pr_number,
        args.merge_sha,
    )


def command_select_current_metadata(args: argparse.Namespace) -> None:
    """Validate every staged record before selecting the still-current subset."""
    manifests = verify_published_metadata(
        Path(args.bundle),
        Path(args.manifests),
        args.head_sha,
        args.pr_number,
        args.merge_sha,
        exclude_superseded=True,
    )
    Path(args.output).write_text(
        json.dumps(manifests, indent=2) + "\n", encoding="utf-8"
    )
    selection = [
        {
            "container": item["container"],
            "recipe": item["recipe"],
            "variant": item["variant"],
            "architecture": item["architecture"],
            "version": item["version"],
            "openrecon": (
                item["architecture"] == "x86_64"
                and is_openrecon_sync_eligible(
                    REPO_ROOT, item["recipe"], item["variant"]
                )
            ),
        }
        for item in manifests
    ]
    if getattr(args, "selection_output", None):
        Path(args.selection_output).write_text(
            json.dumps(selection, indent=2) + "\n", encoding="utf-8"
        )
    write_output(
        {
            "finalized_count": str(len(selection)),
            "has_openrecon": (
                "true" if any(item["openrecon"] for item in selection) else "false"
            ),
        }
    )


def command_materialize(args: argparse.Namespace) -> None:
    """Copy verified release previews into the repository release tree."""
    bundle = Path(args.bundle)
    manifests = json.loads(Path(args.manifests).read_text(encoding="utf-8"))
    for manifest in manifests:
        validate_recipe_identifier(manifest.get("recipe"))
        container = validate_recipe_identifier(manifest.get("container"))
        version = manifest.get("version")
        if not isinstance(version, str) or not VERSION_PATTERN.fullmatch(version):
            raise RuntimeError(f"Invalid verified version for {container}: {version!r}")
        expected_release_json = f"{version}.json"
        if manifest.get("release_json") != expected_release_json:
            raise RuntimeError(f"Invalid verified release JSON for {container}")
        source = candidate_file(
            bundle / container, manifest["release_json"], "release JSON"
        )
        destination = REPO_ROOT / "releases" / container / expected_release_json
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)


def parser() -> argparse.ArgumentParser:
    """Build the command-line parser."""
    result = argparse.ArgumentParser()
    result.add_argument("--repo-root", default=str(REPO_ROOT))
    subparsers = result.add_subparsers(dest="command", required=True)

    detect = subparsers.add_parser("detect")
    detect.add_argument("--base", required=True)
    detect.add_argument("--head", required=True)
    detect.set_defaults(func=command_detect)

    freshness = subparsers.add_parser("freshness")
    freshness.add_argument("--recipes", required=True)
    freshness.add_argument("--head", required=True)
    freshness.add_argument("--merged", required=True)
    freshness.set_defaults(func=command_freshness)

    inspect = subparsers.add_parser("inspect")
    inspect.add_argument("--recipe", required=True)
    inspect.add_argument("--head-sha", required=True)
    inspect.add_argument("--variant", default="")
    inspect.set_defaults(func=command_inspect)

    manifest = subparsers.add_parser("manifest")
    manifest.add_argument("--recipe", required=True)
    manifest.add_argument("--head-sha", required=True)
    manifest.add_argument("--variant", default="")
    manifest.add_argument("--pr-number", required=True, type=int)
    manifest.add_argument("--candidate-dir", required=True)
    manifest.set_defaults(func=command_manifest)

    report = subparsers.add_parser("report")
    report.add_argument("--candidate-dir", required=True)
    report.add_argument(
        "--dive-status", choices=sorted(DIVE_STATUSES), default="unknown"
    )
    report.set_defaults(func=command_report)

    verify = subparsers.add_parser("verify")
    verify.add_argument("--bundle", required=True)
    verify.add_argument("--head-sha", required=True)
    verify.add_argument("--merge-sha", required=True)
    verify.add_argument("--pr-number", required=True, type=int)
    verify.add_argument("--output", required=True)
    verify.set_defaults(func=command_verify)

    dive_gate = subparsers.add_parser("dive-gate")
    dive_gate.add_argument("--candidate-dir", required=True)
    dive_gate.add_argument("--status", required=True, choices=sorted(DIVE_STATUSES))
    dive_gate.set_defaults(func=command_dive_gate)

    verify_metadata = subparsers.add_parser("verify-metadata")
    verify_metadata.add_argument("--bundle", required=True)
    verify_metadata.add_argument("--manifests", required=True)
    verify_metadata.add_argument("--head-sha", required=True)
    verify_metadata.add_argument("--merge-sha", required=True)
    verify_metadata.add_argument("--pr-number", required=True, type=int)
    verify_metadata.set_defaults(func=command_verify_metadata)

    select_metadata = subparsers.add_parser("select-current-metadata")
    select_metadata.add_argument("--bundle", required=True)
    select_metadata.add_argument("--manifests", required=True)
    select_metadata.add_argument("--head-sha", required=True)
    select_metadata.add_argument("--merge-sha", required=True)
    select_metadata.add_argument("--pr-number", required=True, type=int)
    select_metadata.add_argument("--output", required=True)
    select_metadata.add_argument("--selection-output")
    select_metadata.set_defaults(func=command_select_current_metadata)

    materialize = subparsers.add_parser("materialize")
    materialize.add_argument("--bundle", required=True)
    materialize.add_argument("--manifests", required=True)
    materialize.set_defaults(func=command_materialize)
    return result


def main() -> int:
    """Run the selected command against the requested repository root."""
    global REPO_ROOT
    args = parser().parse_args()
    REPO_ROOT = Path(args.repo_root).resolve()
    args.func(args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
