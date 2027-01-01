from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from builder.release_artifact import (
    find_latest_release_file,
    is_placeholder_reference,
    resolve_release_artifact,
    resolve_suite_container,
)

REPO_ROOT = Path(__file__).resolve().parents[2]


def write_release(
    releases_dir: Path, recipe: str, release_version: str, **app: object
) -> Path:
    release_file = releases_dir / recipe / f"{release_version}.json"
    release_file.parent.mkdir(parents=True, exist_ok=True)
    release_file.write_text(
        json.dumps(
            {
                "apps": {f"{recipe} {release_version}": app},
                "categories": ["programming"],
            }
        ),
        encoding="utf-8",
    )
    return release_file


def test_latest_release_uses_build_date_and_skips_placeholder_metadata(
    tmp_path: Path,
) -> None:
    write_release(tmp_path, "tool", "2.0.0", version="20260501")
    rebuilt = write_release(tmp_path, "tool", "1.2.3", version="20260601")
    write_release(tmp_path, "tool", "latest", version="latest")

    assert find_latest_release_file(tmp_path / "tool") == (
        rebuilt,
        "1.2.3",
        "20260601",
    )


def touch(containers_dir: Path, name: str) -> Path:
    containers_dir.mkdir(parents=True, exist_ok=True)
    path = containers_dir / name
    path.write_text("simg", encoding="utf-8")
    return path


def test_release_artifact_prefers_declared_image_basename(tmp_path: Path) -> None:
    releases = tmp_path / "releases"
    write_release(
        releases,
        "tool",
        "1.2.3-arm64",
        version="20250101",
        image="tool_1.2.3_arm64",
    )

    artifact = resolve_release_artifact("tool", "1.2.3-arm64", releases)

    assert artifact is not None
    assert artifact.filename == "tool_1.2.3_arm64_20250101.simg"


@pytest.mark.parametrize("declared", [None, "tool_${version}_REFERENCE.simg"])
def test_suite_resolves_from_release_metadata(
    tmp_path: Path, declared: str | None
) -> None:
    releases = tmp_path / "releases"
    write_release(releases, "tool", "1.2.3", version="20250101", exec="")
    containers = tmp_path / "containers"
    expected = touch(containers, "tool_1.2.3_20250101.simg")

    resolution = resolve_suite_container(
        recipe="tool",
        version="1.2.3",
        declared=declared,
        pinned=False,
        containers_dir=containers,
        releases_dir=releases,
    )

    assert resolution.error is None
    assert resolution.path == expected
    assert resolution.source == "release-metadata"


def test_stale_hardcoded_container_reports_the_conflict(tmp_path: Path) -> None:
    releases = tmp_path / "releases"
    write_release(releases, "tool", "1.2.3", version="20250101", exec="")
    containers = tmp_path / "containers"
    touch(containers, "tool_1.2.3_20250101.simg")

    resolution = resolve_suite_container(
        recipe="tool",
        version="1.2.3",
        declared="tool_1.2.3_20240101.simg",
        pinned=False,
        containers_dir=containers,
        releases_dir=releases,
    )

    assert resolution.path is None
    assert "tool_1.2.3_20240101.simg" in resolution.error
    assert "tool_1.2.3_20250101.simg" in resolution.error


def test_pinned_container_is_honoured_and_never_falls_back(tmp_path: Path) -> None:
    releases = tmp_path / "releases"
    write_release(releases, "tool", "1.2.3", version="20250101", exec="")
    containers = tmp_path / "containers"
    historical = touch(containers, "tool_1.2.3_20240101.simg")
    touch(containers, "tool_1.2.3_20250101.simg")

    resolution = resolve_suite_container(
        recipe="tool",
        version="1.2.3",
        declared="tool_1.2.3_20240101.simg",
        pinned=True,
        containers_dir=containers,
        releases_dir=releases,
    )

    assert resolution.error is None
    assert resolution.path == historical
    assert resolution.source == "pin"


def test_missing_pinned_container_does_not_substitute_another_build(
    tmp_path: Path,
) -> None:
    containers = tmp_path / "containers"
    touch(containers, "tool_1.2.3_20250101.simg")

    resolution = resolve_suite_container(
        recipe="tool",
        version="1.2.3",
        declared="tool_1.2.3_20240101.simg",
        pinned=True,
        containers_dir=containers,
        releases_dir=None,
    )

    assert resolution.path is None
    assert "tool_1.2.3_20240101.simg" in resolution.error


def test_relative_candidate_override_wins_over_published_release(
    tmp_path: Path, monkeypatch
) -> None:
    releases = tmp_path / "releases"
    write_release(releases, "tool", "1.2.3", version="20250101", exec="")
    containers = tmp_path / "containers"
    touch(containers, "tool_1.2.3_20250101.simg")
    candidate = touch(tmp_path / "candidates", "tool-candidate.simg")
    monkeypatch.chdir(tmp_path)

    resolution = resolve_suite_container(
        recipe="tool",
        version="1.2.3",
        declared=None,
        pinned=False,
        containers_dir=containers,
        releases_dir=releases,
        override="candidates/tool-candidate.simg",
    )

    # The runtime starts in a different working directory.
    assert resolution.path == candidate.resolve()
    assert resolution.source == "override"


def test_locally_built_sif_satisfies_the_release_artifact(tmp_path: Path) -> None:
    """`sf-make` writes sifs/<name>_<version>.sif, which carries no build date."""
    releases = tmp_path / "releases"
    write_release(releases, "tool", "1.2.3", version="20250101", exec="")
    sifs = tmp_path / "sifs"
    local = touch(sifs, "tool_1.2.3.sif")

    resolution = resolve_suite_container(
        recipe="tool",
        version="1.2.3",
        declared=None,
        pinned=False,
        containers_dir=sifs,
        releases_dir=releases,
    )

    assert resolution.error is None
    assert resolution.path == local
    assert resolution.notes


def test_release_lookup_refuses_a_different_version(tmp_path: Path) -> None:
    releases = tmp_path / "releases"
    write_release(releases, "tool", "2.0.0", version="20250101", exec="")
    containers = tmp_path / "containers"
    touch(containers, "tool_1.2.3_20240101.simg")

    resolution = resolve_suite_container(
        recipe="tool",
        version="2.0.0",
        declared=None,
        pinned=False,
        containers_dir=containers,
        releases_dir=releases,
    )

    assert resolution.path is None
    assert "tool_2.0.0_20250101.simg" in resolution.error


def test_local_search_stays_within_the_requested_version(tmp_path: Path) -> None:
    """The old lookup truncated at the first underscore and sorted lexically."""
    containers = tmp_path / "containers"
    touch(containers, "tool_1.10.0_20250101.simg")
    expected = touch(containers, "tool_1.9.0_20240101.simg")

    resolution = resolve_suite_container(
        recipe="tool",
        version="1.9.0",
        declared=None,
        pinned=False,
        containers_dir=containers,
        releases_dir=None,
    )

    assert resolution.error is None
    assert resolution.path == expected


def test_ambiguous_undated_matches_are_reported_not_guessed(tmp_path: Path) -> None:
    containers = tmp_path / "containers"
    touch(containers, "tool_1.9.0.simg")
    touch(containers, "tool_2.0.0.simg")

    resolution = resolve_suite_container(
        recipe="tool",
        version="",
        declared=None,
        pinned=False,
        containers_dir=containers,
        releases_dir=None,
    )

    assert resolution.path is None
    assert "Ambiguous container lookup" in resolution.error
    assert "tool_1.9.0.simg" in resolution.error
    assert "tool_2.0.0.simg" in resolution.error


def test_unexpanded_version_template_is_rejected(tmp_path: Path) -> None:
    """A `${var}` that no top-level key defines must not resolve to some release."""
    releases = tmp_path / "releases"
    write_release(releases, "tool", "1.2.3", version="20250101", exec="")
    containers = tmp_path / "containers"
    touch(containers, "tool_1.2.3_20250101.simg")

    resolution = resolve_suite_container(
        recipe="tool",
        version="${tool_version}",
        declared=None,
        pinned=False,
        containers_dir=containers,
        releases_dir=releases,
    )

    assert resolution.path is None
    assert "unexpanded template" in resolution.error


def test_an_older_release_never_stands_in_for_the_current_version(
    tmp_path: Path,
) -> None:
    """A fulltest tests the container the recipe builds now, not its predecessor."""
    releases = tmp_path / "releases"
    write_release(releases, "tool", "1.2.3", version="20250101", exec="")
    containers = tmp_path / "containers"
    touch(containers, "tool_1.2.3_20250101.simg")

    resolution = resolve_suite_container(
        recipe="tool",
        version="9.9.9",
        declared=None,
        pinned=False,
        containers_dir=containers,
        releases_dir=releases,
    )

    assert resolution.path is None
    assert "tool_9.9.9" in resolution.error


def test_unreleased_version_uses_the_locally_built_container(tmp_path: Path) -> None:
    """Between a version bump and its first build, sf-make's SIF is the target."""
    releases = tmp_path / "releases"
    write_release(releases, "tool", "1.2.3", version="20250101", exec="")
    sifs = tmp_path / "sifs"
    local = touch(sifs, "tool_9.9.9.sif")

    resolution = resolve_suite_container(
        recipe="tool",
        version="9.9.9",
        declared=None,
        pinned=False,
        containers_dir=sifs,
        releases_dir=releases,
    )

    assert resolution.error is None
    assert resolution.path == local
    assert any("no release yet" in note for note in resolution.notes)


def test_malformed_release_metadata_is_reported(tmp_path: Path) -> None:
    releases = tmp_path / "releases"
    write_release(releases, "tool", "1.2.3", version="not-a-build-date", exec="")
    containers = tmp_path / "containers"
    touch(containers, "tool_1.2.3_20250101.simg")

    resolution = resolve_suite_container(
        recipe="tool",
        version="1.2.3",
        declared=None,
        pinned=False,
        containers_dir=containers,
        releases_dir=releases,
    )

    assert resolution.path is None
    assert (
        "Build date missing" in resolution.error
        or "not-a-build-date" in resolution.error
    )


def test_repository_release_suites_have_resolvable_inputs_and_failure_checks():
    """Check the contracts the runner relies on when executing the checked-in suites."""
    from builder.runtime_execution import TestSpec, evaluate_process_assertions

    problems = []
    loader = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
    for path in sorted((REPO_ROOT / "recipes").glob("*/fulltest.yaml")):
        config = yaml.load(path.read_bytes(), Loader=loader)
        label = path.relative_to(REPO_ROOT)
        declared = str(config.get("container", "") or "")
        if (
            declared
            and not config.get("pin_container")
            and not is_placeholder_reference(declared)
        ):
            problems.append(
                f"{label} hardcodes {declared} instead of using release metadata"
            )

        # Dependencies are resolved by name against the results of earlier tests.
        seen = set()
        for test in config["tests"]:
            spec = TestSpec.from_mapping(test)
            case = f"{label} / {spec.name}"
            if spec.name in seen:
                problems.append(f"{case} has a duplicate name")
            dependencies = test.get("depends_on", [])
            if isinstance(dependencies, str):
                dependencies = [dependencies]
            for dependency in dependencies:
                if dependency not in seen:
                    problems.append(
                        f"{case} depends on unknown or later test {dependency!r}"
                    )
            seen.add(spec.name)

            # A failed launch producing no output must not count as a pass.
            if (
                not spec.validations
                and evaluate_process_assertions(spec, 127, "", "", {}) is None
            ):
                problems.append(
                    f"{case} accepts a failed command without checking its output"
                )

    assert not problems, "\n".join(problems)


def test_rebuild_selects_new_date_without_changing_software_version(tmp_path):
    from builder.release import release_data, write_release_file

    containers = tmp_path / "containers"
    old = touch(containers, "tool_7.1.0_20260920.simg")
    new = touch(containers, "tool_7.1.0_20260921.simg")
    for date, expected in [("20260920", old), ("20260921", new)]:
        data = release_data("tool", "7.1.0", {"categories": ["workflows"]}, date)
        write_release_file(tmp_path, "tool", "7.1.0", data)
        artifact = resolve_release_artifact("tool", "7.1.0", tmp_path / "releases")
        assert artifact.filename == expected.name
        result = resolve_suite_container(
            recipe="tool",
            version="7.1.0",
            declared=None,
            pinned=False,
            containers_dir=containers,
            releases_dir=tmp_path / "releases",
        )
        assert result.path == expected
    assert old.exists()
