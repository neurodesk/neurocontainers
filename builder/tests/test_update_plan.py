import shutil

import pytest
import yaml

from builder.update_observations import SourceObservation
from builder.update_plan import (
    plan_sources,
    validate_sources_config,
    validate_target_bindings,
)


def make_recipe(tmp_path):
    root = tmp_path / "demo"
    root.mkdir()
    recipe = {
        "name": "demo",
        "version": "7.3.0",
        "variables": {"tool_version": "7.3", "source_commit": "a" * 40},
        "auto_update": {
            "method": "sources",
            "container_version": "tool",
            "sources": [
                {
                    "id": "tool",
                    "method": "pypi",
                    "package": "example-tool",
                    "target": {
                        "variable": "tool_version",
                        "fulltest_variable": "tool_version",
                    },
                },
                {
                    "id": "helper",
                    "method": "github_commit",
                    "repo": "example/helper",
                    "ref": "main",
                    "target": {"variable": "source_commit"},
                },
            ],
        },
        "build": {
            "base-image": "ubuntu:24.04",
            "directives": [
                {"run": ["pip install example-tool=={{ context.tool_version }}"]}
            ],
        },
        "files": [
            {
                "name": "helper",
                "url": "https://github.com/example/helper/archive/{{ context.source_commit }}.tar.gz",
            }
        ],
    }
    path = root / "build.yaml"
    path.write_text(yaml.safe_dump(recipe, sort_keys=False))
    (root / "fulltest.yaml").write_text(
        yaml.safe_dump(
            {
                "name": "demo",
                "version": "7.3.0",
                "tool_version": "7.3",
                "tests": [
                    {
                        "name": "version",
                        "command": "example-tool --version",
                        "expected_output_contains": "${tool_version}",
                    }
                ],
            },
            sort_keys=False,
        )
    )
    return path


def observations(tool="7.3", helper="a" * 40):
    return {
        "tool": SourceObservation(
            tool, "https://pypi.org/project/example-tool", version=tool
        ),
        "helper": SourceObservation(helper, "https://github.com/example/helper"),
    }


def test_independent_versions_change_real_inputs_together_and_replay(tmp_path):
    path = make_recipe(tmp_path)
    assert plan_sources(path, observations=observations()) is None
    found = observations("7.4", "b" * 40)
    plan = plan_sources(path, observations=found)
    assert plan == plan_sources(path, observations=found)
    assert yaml.safe_load(path.read_text())["version"] == "7.3.0"
    assert plan.next_version == "7.4.0"
    assert len(plan.changes) == 2
    plan.apply()
    plan.apply()
    changed = yaml.safe_load(path.read_text())
    assert changed["variables"] == {"tool_version": "7.4", "source_commit": "b" * 40}
    suite = yaml.safe_load(path.with_name("fulltest.yaml").read_text())
    assert suite["version"] == plan.next_version
    assert suite["tool_version"] == "7.4"
    assert plan_sources(path, observations=found) is None


def test_conflicting_file_prevents_all_writes(tmp_path):
    path = make_recipe(tmp_path)
    plan = plan_sources(path, observations=observations("7.4"))
    before = path.read_text()
    path.with_name("fulltest.yaml").write_text("changed independently\n")
    with pytest.raises(ValueError, match="conflicts"):
        plan.apply()
    assert path.read_text() == before


def test_nominated_upstream_post_release_preserves_upstream_version(tmp_path):
    path = make_recipe(tmp_path)
    recipe = yaml.safe_load(path.read_text())
    recipe["auto_update"]["container_version"] = "tool"
    path.write_text(yaml.safe_dump(recipe, sort_keys=False))
    plan = plan_sources(path, observations=observations("7.4.post1"))
    assert plan.next_version == "7.4.0.post1"
    plan.apply()
    changed = yaml.safe_load(path.read_text())
    assert changed["variables"]["tool_version"] == "7.4.post1"
    assert changed["version"] == "7.4.0.post1"


def test_failure_of_one_component_leaves_every_file_unchanged(tmp_path):
    path = make_recipe(tmp_path)
    before = path.read_text()
    with pytest.raises(KeyError):
        plan_sources(path, observations={"tool": observations("7.4")["tool"]})
    assert path.read_text() == before


def test_versioned_inputs_do_not_downgrade(tmp_path):
    path = make_recipe(tmp_path)
    assert plan_sources(path, observations=observations("7.2")) is None


def test_duplicate_target_is_rejected(tmp_path):
    path = make_recipe(tmp_path)
    recipe = yaml.safe_load(path.read_text())
    config = recipe["auto_update"]
    config["sources"][1]["target"] = config["sources"][0]["target"]
    with pytest.raises(ValueError, match="multiple sources"):
        validate_sources_config(config)


def test_runtime_documentation_alone_is_not_a_source_binding(tmp_path):
    path = make_recipe(tmp_path)
    recipe = yaml.safe_load(path.read_text())
    recipe["build"]["directives"] = []
    recipe["readme"] = "{{ context.tool_version }}"
    with pytest.raises(ValueError, match="acquisition"):
        validate_target_bindings(recipe)


def test_query_parameters_are_not_yaml_anchors():
    from builder.update_plan import rewrite_scalar

    text = "files:\n  - name: source\n    url: https://example.org/find?a=1&b=2\n"
    changed = rewrite_scalar(
        text, ("files", 0, "url"), "https://example.org/find?a=2&b=3"
    )
    assert yaml.safe_load(changed)["files"][0]["url"].endswith("a=2&b=3")


def test_source_anchor_cannot_change_another_input_through_alias():
    from builder.update_plan import rewrite_scalar

    text = "variables:\n  first: &source 1.2.3\n  second: *source\n"
    for variable in ("first", "second"):
        with pytest.raises(ValueError, match="anchors"):
            rewrite_scalar(text, ("variables", variable), "2.0.0")


def make_apt_recipe(tmp_path):
    """A recipe whose label is the software version and whose pin is not."""
    root = tmp_path / "apt-demo"
    root.mkdir()
    recipe = {
        "name": "apt-demo",
        "version": "2.10.36",
        "variables": {
            "package_version": "2.10.36-3ubuntu0.24.04.1",
            "helper_commit": "a" * 40,
        },
        "auto_update": {
            "method": "sources",
            "container_version": "tool",
            "sources": [
                {
                    "id": "tool",
                    "method": "apt",
                    "package": "tool",
                    "urls": [
                        "https://archive.ubuntu.com/ubuntu/dists/noble/universe/binary-amd64/Packages.gz"
                    ],
                    "target": {
                        "variable": "package_version",
                        "fulltest_variable": "package_version",
                    },
                },
                {
                    "id": "helper",
                    "method": "github_commit",
                    "repo": "example/helper",
                    "ref": "main",
                    "target": {"variable": "helper_commit"},
                },
            ],
        },
        "build": {
            "base-image": "ubuntu:24.04",
            "directives": [{"install": ["tool={{ context.package_version }}"]}],
        },
        "files": [
            {
                "name": "helper",
                "url": "https://github.com/example/helper/archive/{{ context.helper_commit }}.tar.gz",
            }
        ],
    }
    path = root / "build.yaml"
    path.write_text(yaml.safe_dump(recipe, sort_keys=False))
    (root / "fulltest.yaml").write_text(
        yaml.safe_dump(
            {
                "name": "apt-demo",
                "version": "2.10.36",
                "package_version": "2.10.36-3ubuntu0.24.04.1",
                "tests": [
                    {
                        "name": "version",
                        "command": "tool --version",
                        "expected_output_contains": "${version}",
                    }
                ],
            },
            sort_keys=False,
        )
    )
    return path


@pytest.fixture
def debian_ordering(monkeypatch):
    """Order apt versions without dpkg, which is absent on non-Debian hosts."""
    from builder import update_observations

    monkeypatch.setattr(
        update_observations,
        "_debian_newer",
        lambda candidate, current: candidate > current,
    )


def apt_observation(package_version):
    from builder.update_observations import debian_upstream_version

    return SourceObservation(
        package_version,
        "https://archive.ubuntu.com/ubuntu",
        version=debian_upstream_version(package_version),
    )


def test_nominated_source_moves_the_container_label_to_the_software_version(
    tmp_path, debian_ordering
):
    # The apt pin carries a packaging revision that must not reach the label.
    path = make_apt_recipe(tmp_path)
    found = {
        "tool": apt_observation("2.10.42-1ubuntu2"),
        "helper": SourceObservation("a" * 40, "https://github.com/example/helper"),
    }

    plan = plan_sources(path, observations=found)

    assert plan.next_version == "2.10.42"
    plan.apply()
    changed = yaml.safe_load(path.read_text())
    assert changed["version"] == "2.10.42"
    assert changed["variables"]["package_version"] == "2.10.42-1ubuntu2"
    suite = yaml.safe_load(path.with_name("fulltest.yaml").read_text())
    assert suite["version"] == "2.10.42"


def test_a_dependency_moving_alone_still_rebuilds_the_same_software(tmp_path):
    path = make_apt_recipe(tmp_path)
    found = {
        "tool": apt_observation("2.10.36-3ubuntu0.24.04.1"),
        "helper": SourceObservation("b" * 40, "https://github.com/example/helper"),
    }

    plan = plan_sources(path, observations=found)

    assert plan.next_version == "2.10.36"


def test_repackaging_the_same_software_preserves_container_version(
    tmp_path, debian_ordering
):
    path = make_apt_recipe(tmp_path)
    found = {
        "tool": apt_observation("2.10.36-4ubuntu1"),
        "helper": SourceObservation("a" * 40, "https://github.com/example/helper"),
    }

    plan = plan_sources(path, observations=found)

    assert plan.next_version == "2.10.36"
    plan.apply()
    assert (
        yaml.safe_load(path.read_text())["variables"]["package_version"]
        == "2.10.36-4ubuntu1"
    )


def test_container_version_must_name_a_source_that_observes_a_version():
    policy = {
        "method": "sources",
        "container_version": "helper",
        "sources": [
            {
                "id": "helper",
                "method": "github_commit",
                "repo": "example/helper",
                "ref": "main",
                "target": {"variable": "helper_commit"},
            }
        ],
    }

    with pytest.raises(ValueError, match="pins bytes"):
        validate_sources_config(policy)

    policy["container_version"] = "absent"
    with pytest.raises(ValueError, match="must name one of"):
        validate_sources_config(policy)


def make_artifact_recipe(tmp_path):
    """A file-target source whose fulltest records the software version unquoted."""
    root = tmp_path / "artifact"
    root.mkdir()
    path = root / "build.yaml"
    path.write_text(
        """name: artifact
version: 2.0.0
variables:
  upstream_version: 2.0.0
auto_update:
  method: sources
  container_version: standalone
  sources:
  - id: standalone
    method: artifact_listing
    url: https://example.org/frs/
    download_base: https://example.org/frs/
    version_regex: 'artifact_(?P<version>\\d+(?:\\.\\d+)+)\\.zip$'
    target:
      file: archive
      variables:
        upstream_version: version
build:
  base-image: ubuntu:24.04
  directives:
  - run:
    - unzip {{ get_file("archive") }} -d /opt/artifact-{{ context.upstream_version }}
files:
- name: archive
  url: https://example.org/frs/artifact_2.0.0.zip
  sha256: """
        + "d" * 64
        + "\n"
    )
    (root / "fulltest.yaml").write_text(
        "name: artifact\nversion: 2.0.0\ntests: []\nupstream_version: 2.0.0\n"
    )
    return path


def artifact_observations(version="2.0.0", digest="d" * 64):
    url = f"https://example.org/frs/artifact_{version}.zip"
    return {
        "standalone": SourceObservation(
            url,
            "https://example.org/frs/",
            version=version,
            metadata={"sha256": digest},
        )
    }


def test_repeated_artifact_observation_plans_no_update(tmp_path):
    path = make_artifact_recipe(tmp_path)
    assert plan_sources(path, observations=artifact_observations()) is None
    assert (
        path.with_name("fulltest.yaml")
        .read_text()
        .endswith("upstream_version: 2.0.0\n")
    )


def test_new_artifact_version_still_updates_the_fulltest(tmp_path):
    path = make_artifact_recipe(tmp_path)
    plan = plan_sources(path, observations=artifact_observations("2.1.0", "e" * 64))
    assert plan.next_version == "2.1.0"
    plan.apply()
    suite = yaml.safe_load(path.with_name("fulltest.yaml").read_text())
    assert suite["upstream_version"] == "2.1.0"
    assert suite["version"] == "2.1.0"
    assert (
        plan_sources(path, observations=artifact_observations("2.1.0", "e" * 64))
        is None
    )


def test_republished_artifact_of_the_same_version_is_held(tmp_path):
    path = make_artifact_recipe(tmp_path)
    plan = plan_sources(path, observations=artifact_observations("2.0.0", "e" * 64))
    assert plan.held
    assert plan.next_version == "2.0.0"
    assert plan.changes == (
        "`files.0.sha256`: `" + "d" * 64 + "` → `" + "e" * 64 + "`",
    )


def test_archive_version_can_drive_the_container_label(tmp_path):
    path = make_artifact_recipe(tmp_path)
    recipe = yaml.safe_load(path.read_text())
    source = recipe["auto_update"]["sources"][0]
    source.update(
        method="http_digest",
        url="https://example.org/tool.jar",
        version_member="Main.class",
        version_regex=r"(?P<version>\d+\.\d+\.\d+)",
    )
    del source["download_base"]
    recipe["files"][0]["url"] = source["url"]
    path.write_text(yaml.safe_dump(recipe, sort_keys=False))
    found = {"standalone": SourceObservation("e" * 64, source["url"], version="2.1.0")}

    plan = plan_sources(path, observations=found)

    assert not plan.held
    assert plan.next_version == "2.1.0"
    plan.apply()
    changed = yaml.safe_load(path.read_text())
    assert changed["variables"]["upstream_version"] == "2.1.0"
    assert changed["files"][0]["sha256"] == "e" * 64
    assert plan_sources(path, observations=found) is None


def dependency_recipe(tmp_path):
    """The shared helper pin rides along instead of rebuilding the container alone."""
    path = make_recipe(tmp_path)
    recipe = yaml.safe_load(path.read_text())
    recipe["auto_update"]["sources"][1]["dependency"] = True
    path.write_text(yaml.safe_dump(recipe, sort_keys=False))
    return path


def test_dependency_alone_is_held_instead_of_opening_an_update(tmp_path):
    path = dependency_recipe(tmp_path)
    plan = plan_sources(path, observations=observations(helper="b" * 40))
    assert plan.held
    assert plan.changes == (
        "`variables.source_commit`: `" + "a" * 40 + "` → `" + "b" * 40 + "`",
    )
    assert yaml.safe_load(path.read_text())["variables"]["source_commit"] == "a" * 40


def test_dependency_rides_along_with_a_software_update(tmp_path):
    path = dependency_recipe(tmp_path)
    plan = plan_sources(path, observations=observations("7.4", "b" * 40))
    assert plan.next_version == "7.4.0"
    plan.apply()
    changed = yaml.safe_load(path.read_text())
    assert changed["variables"] == {"tool_version": "7.4", "source_commit": "b" * 40}
    assert plan_sources(path, observations=observations("7.4", "b" * 40)) is None


def test_dependency_flag_must_be_true(tmp_path):
    config = yaml.safe_load(make_recipe(tmp_path).read_text())["auto_update"]
    config["sources"][1]["dependency"] = False
    with pytest.raises(ValueError, match="dependency must be true"):
        validate_sources_config(config)


def test_every_source_cannot_be_a_dependency(tmp_path):
    config = yaml.safe_load(make_recipe(tmp_path).read_text())["auto_update"]
    for source in config["sources"]:
        source["dependency"] = True
    with pytest.raises(ValueError, match="every source is a dependency"):
        validate_sources_config(config)


def test_container_version_driver_cannot_be_a_dependency(tmp_path):
    config = yaml.safe_load(make_recipe(tmp_path).read_text())["auto_update"]
    config["sources"][0]["dependency"] = True
    with pytest.raises(ValueError, match="must trigger its own updates"):
        validate_sources_config(config)

    config["sources"][0].pop("dependency")
    config["sources"][1]["dependency"] = True
    config["container_version"] = {"variable": "source_commit"}
    with pytest.raises(ValueError, match="must trigger its own updates"):
        validate_sources_config(config)


def _make_debian_suffix_apt_recipe(tmp_path, *, version: str, package_version: str):
    root = tmp_path / "aptdemo"
    root.mkdir(parents=True, exist_ok=True)
    recipe = {
        "name": "aptdemo",
        "version": version,
        "variables": {"package_version": package_version},
        "auto_update": {
            "method": "sources",
            "container_version": "pkg",
            "sources": [
                {
                    "id": "pkg",
                    "method": "apt",
                    "package": "aptdemo",
                    "urls": [
                        "https://archive.ubuntu.com/ubuntu/dists/resolute/universe/binary-amd64/Packages.gz"
                    ],
                    "target": {
                        "variable": "package_version",
                        "fulltest_variable": "package_version",
                    },
                }
            ],
        },
        "build": {
            "base-image": "ubuntu:26.04",
            "directives": [{"install": ["aptdemo={{ context.package_version }}"]}],
        },
    }
    path = root / "build.yaml"
    path.write_text(yaml.safe_dump(recipe, sort_keys=False))
    (root / "fulltest.yaml").write_text(
        yaml.safe_dump(
            {
                "name": "aptdemo",
                "version": version,
                "package_version": package_version,
                "tests": [
                    {
                        "name": "version",
                        "command": "dpkg-query -W -f='${Version}\\n' aptdemo",
                        "expected_output_contains": "${package_version}",
                    }
                ],
            },
            sort_keys=False,
        )
    )
    return path


@pytest.mark.skipif(shutil.which("dpkg") is None, reason="requires dpkg")
def test_apt_planner_strips_stacked_suffixes_and_labels_git_snapshots(tmp_path):
    from builder.update_observations import debian_upstream_version

    path = _make_debian_suffix_apt_recipe(
        tmp_path,
        version="2.13.2-git20240821",
        package_version="2.13.2+ds+git20240821-4",
    )
    # Packaging-only rebuild on stacked suffixes keeps the clean OCI label.
    rebuild = "2.13.2+ds+git20240821-5"
    plan = plan_sources(
        path,
        observations={
            "pkg": SourceObservation(
                rebuild,
                "https://archive.ubuntu.com/ubuntu/dists/resolute/universe/binary-amd64/Packages.gz",
                version=debian_upstream_version(rebuild),
            )
        },
    )
    assert plan is not None
    assert plan.next_version == "2.13.2-git20240821"
    plan.apply()

    # Pre-release ~git snapshot is newer than 2.13.2+... and gets an OCI-valid label.
    snapshot = "2.13.3~git20240822+ds-4"
    plan = plan_sources(
        path,
        observations={
            "pkg": SourceObservation(
                snapshot,
                "https://archive.ubuntu.com/ubuntu/dists/resolute/universe/binary-amd64/Packages.gz",
                version=debian_upstream_version(snapshot),
            )
        },
    )
    assert plan is not None
    assert plan.next_version == "2.13.3-git20240822"
    plan.apply()

    # Full dpkg ordering still ranks final 2.13.3-1 newer than 2.13.3~git20240822+ds-4.
    final = "2.13.3-1"
    plan = plan_sources(
        path,
        observations={
            "pkg": SourceObservation(
                final,
                "https://archive.ubuntu.com/ubuntu/dists/resolute/universe/binary-amd64/Packages.gz",
                version=debian_upstream_version(final),
            )
        },
    )
    assert plan is not None
    assert plan.next_version == "2.13.3"
    plan.apply()

    # And an older ~git snapshot cannot downgrade final 2.13.3-1.
    downgrade = plan_sources(
        path,
        observations={
            "pkg": SourceObservation(
                snapshot,
                "https://archive.ubuntu.com/ubuntu/dists/resolute/universe/binary-amd64/Packages.gz",
                version=debian_upstream_version(snapshot),
            )
        },
    )
    assert downgrade is None

    # A repack suffix before a ~git prerelease (e.g. 1.0+ds~git20251231-1) also
    # yields an OCI-valid label with no '+' or '~', and orders below 1.0+ds-1.
    path2 = _make_debian_suffix_apt_recipe(
        tmp_path / "repack_tilde",
        version="0.9.0",
        package_version="0.9-1",
    )
    repack_pre = "1.0+ds~git20251231-1"
    plan = plan_sources(
        path2,
        observations={
            "pkg": SourceObservation(
                repack_pre,
                "https://archive.ubuntu.com/ubuntu/dists/resolute/universe/binary-amd64/Packages.gz",
                version=debian_upstream_version(repack_pre),
            )
        },
    )
    assert plan is not None
    assert plan.next_version == "1.0.0-git20251231"
    plan.apply()

    repack_final = "1.0+ds-1"
    plan = plan_sources(
        path2,
        observations={
            "pkg": SourceObservation(
                repack_final,
                "https://archive.ubuntu.com/ubuntu/dists/resolute/universe/binary-amd64/Packages.gz",
                version=debian_upstream_version(repack_final),
            )
        },
    )
    assert plan is not None
    assert plan.next_version == "1.0.0"


@pytest.mark.skipif(shutil.which("dpkg") is None, reason="requires dpkg")
def test_multiarch_apt_planner_requires_matching_upstream_versions(tmp_path):
    from builder.update_observations import debian_upstream_version
    from builder.versioning import validate_container_version

    root = tmp_path / "multiapt"
    root.mkdir()
    amd64_url = "https://archive.ubuntu.com/ubuntu/dists/resolute/universe/binary-amd64/Packages.gz"
    arm64_url = "https://ports.ubuntu.com/ubuntu-ports/dists/resolute/universe/binary-arm64/Packages.gz"
    pin = "2.13.2+git20240821+ds-4"
    recipe = {
        "name": "multiapt",
        "version": "2.13.2-git20240821",
        "variables": {
            "pkg_amd64_version": pin,
            "pkg_arm64_version": pin,
            "package_version": {
                "try": [
                    {
                        "value": "{{ context.pkg_amd64_version }}",
                        "condition": 'arch=="x86_64"',
                    },
                    {
                        "value": "{{ context.pkg_arm64_version }}",
                        "condition": 'arch=="aarch64"',
                    },
                ]
            },
        },
        "auto_update": {
            "method": "sources",
            "container_version": "pkg-amd64",
            "sources": [
                {
                    "id": "pkg-amd64",
                    "method": "apt",
                    "package": "multiapt",
                    "urls": [amd64_url],
                    "target": {
                        "variable": "pkg_amd64_version",
                        "fulltest_variable": "pkg_amd64_version",
                    },
                },
                {
                    "id": "pkg-arm64",
                    "method": "apt",
                    "package": "multiapt",
                    "urls": [arm64_url],
                    "target": {
                        "variable": "pkg_arm64_version",
                        "fulltest_variable": "pkg_arm64_version",
                    },
                },
            ],
        },
        "build": {
            "base-image": "ubuntu:26.04",
            "directives": [{"install": ["multiapt={{ context.package_version }}"]}],
        },
    }
    path = root / "build.yaml"
    path.write_text(yaml.safe_dump(recipe, sort_keys=False))
    (root / "fulltest.yaml").write_text(
        yaml.safe_dump(
            {
                "name": "multiapt",
                "version": "2.13.2-git20240821",
                "pkg_amd64_version": pin,
                "pkg_arm64_version": pin,
                "tests": [{"name": "ok", "command": "true"}],
            },
            sort_keys=False,
        )
    )

    def obs(amd64_ver: str, arm64_ver: str):
        return {
            "pkg-amd64": SourceObservation(
                amd64_ver, amd64_url, version=debian_upstream_version(amd64_ver)
            ),
            "pkg-arm64": SourceObservation(
                arm64_ver, arm64_url, version=debian_upstream_version(arm64_ver)
            ),
        }

    # Independent amd64-only or arm64-only upstream bump is held back.
    assert plan_sources(path, observations=obs("2.13.3-1", pin)) is None
    assert plan_sources(path, observations=obs(pin, "2.13.3-1")) is None

    # Different upstream VCS snapshots after the same release are also held back.
    assert plan_sources(path, observations=obs("2.13.2+git20240822+ds-4", pin)) is None
    assert plan_sources(path, observations=obs(pin, "2.13.2+git20240822+ds-4")) is None

    # Architecture-specific packaging-only revision is still allowed.
    pkg_only = plan_sources(path, observations=obs("2.13.2+git20240821+ds-5", pin))
    assert pkg_only is not None
    assert pkg_only.next_version == "2.13.2-git20240821"
    pkg_only.apply()

    # Once both architectures reach 2.13.3 (even with differing packaging revisions),
    # the shared label advances cleanly.
    both = plan_sources(path, observations=obs("2.13.3-1", "2.13.3-1build1"))
    assert both is not None
    assert both.next_version == "2.13.3"
    both.apply()

    # Direct validation rejects mismatched release versions AND mismatched VCS snapshots.
    bad = yaml.safe_load(path.read_text())
    bad["variables"]["pkg_arm64_version"] = pin
    with pytest.raises(ValueError, match="multi-architecture APT sources"):
        validate_container_version(bad)

    bad_snap = yaml.safe_load(path.read_text())
    bad_snap["version"] = "2.13.2-git20240821"
    bad_snap["variables"]["pkg_amd64_version"] = "2.13.2+git20240822+ds-4"
    bad_snap["variables"]["pkg_arm64_version"] = pin
    with pytest.raises(ValueError, match="multi-architecture APT sources"):
        validate_container_version(bad_snap)

    # Equivalent implicit 0: epoch and native binNMU (+b1) peer versions are accepted.
    equiv_zero_epoch = plan_sources(path, observations=obs("0:2.14.0-1", "2.14.0-1"))
    assert equiv_zero_epoch is not None
    assert equiv_zero_epoch.next_version == "2.14.0"
    equiv_zero_epoch.apply()

    equiv_binnmu = plan_sources(path, observations=obs("2.15.0+b1", "2.15.0"))
    assert equiv_binnmu is not None
    assert equiv_binnmu.next_version == "2.15.0"
    equiv_binnmu.apply()

    # Variable-backed container_version also enforces peer agreement and normalizes raw pins.
    var_recipe = yaml.safe_load(path.read_text())
    var_recipe["auto_update"]["container_version"] = {"variable": "pkg_amd64_version"}
    var_recipe["variables"]["pkg_amd64_version"] = "2.15.0"
    var_recipe["variables"]["pkg_arm64_version"] = "2.15.0"
    path.write_text(yaml.safe_dump(var_recipe, sort_keys=False))
    var_suite = yaml.safe_load((root / "fulltest.yaml").read_text())
    var_suite["pkg_amd64_version"] = "2.15.0"
    var_suite["pkg_arm64_version"] = "2.15.0"
    (root / "fulltest.yaml").write_text(yaml.safe_dump(var_suite, sort_keys=False))
    assert plan_sources(path, observations=obs("2.16.0-1", "2.15.0")) is None

    # Packaging-only revision under variable-backed container_version preserves clean label.
    var_pkg_only = plan_sources(path, observations=obs("2.15.0-1", "2.15.0"))
    assert var_pkg_only is not None
    assert var_pkg_only.next_version == "2.15.0"
    var_pkg_only.apply()

    # Converged pins with 0: epoch normalize to a clean OCI label (never 0.0.0:2.16.0-1).
    var_converged = plan_sources(path, observations=obs("0:2.16.0-1", "2.16.0-2"))
    assert var_converged is not None
    assert var_converged.next_version == "2.16.0"
    var_converged.apply()

    # Leading-zero Debian-equivalent peer versions (2.017.0-1 vs 2.17.0-1) agree cleanly.
    var_leading_zero = plan_sources(path, observations=obs("2.017.0-1", "2.17.0-1"))
    assert var_leading_zero is not None
    assert var_leading_zero.next_version == "2.017.0"

    # Upstream hyphen mismatch (1.0-0-1 vs 1.0-1 -> upstream 1.0-0 vs 1.0) is rejected.
    bad_hyphen = yaml.safe_load(path.read_text())
    bad_hyphen["version"] = "1.0.0-0"
    bad_hyphen["variables"]["pkg_amd64_version"] = "1.0-0-1"
    bad_hyphen["variables"]["pkg_arm64_version"] = "1.0-1"
    with pytest.raises(ValueError, match="multi-architecture APT sources"):
        validate_container_version(bad_hyphen)
    assert plan_sources(path, observations=obs("2.18.0-0-1", "2.18.0-1")) is None

    # Lossy normalized primary APT targets (value: version) are rejected by config validation.
    with pytest.raises(ValueError, match="raw package pin"):
        validate_sources_config(
            {
                "method": "sources",
                "container_version": "pkg",
                "sources": [
                    {
                        "id": "pkg",
                        "method": "apt",
                        "package": "prenorm",
                        "urls": [amd64_url],
                        "target": {"variable": "pkg_version", "value": "version"},
                    }
                ],
            }
        )

    # Raw APT pin + auxiliary version label advances cleanly from ~rc1 to final release,
    # and rejects colliding ~rc1 vs +rc1 across architectures.
    aux_root = tmp_path / "auxapt"
    aux_root.mkdir()
    aux_recipe = {
        "name": "auxapt",
        "version": "2.0.0",
        "variables": {
            "amd64_pin": "2.0-1",
            "arm64_pin": "2.0-1",
            "amd64_label": "2.0",
            "arm64_label": "2.0",
        },
        "auto_update": {
            "method": "sources",
            "container_version": {"variable": "amd64_label"},
            "sources": [
                {
                    "id": "pkg-amd64",
                    "method": "apt",
                    "package": "auxapt",
                    "urls": [amd64_url],
                    "target": {
                        "variable": "amd64_pin",
                        "variables": {"amd64_label": "version"},
                    },
                },
                {
                    "id": "pkg-arm64",
                    "method": "apt",
                    "package": "auxapt",
                    "urls": [arm64_url],
                    "target": {
                        "variable": "arm64_pin",
                        "variables": {"arm64_label": "version"},
                    },
                },
            ],
        },
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:24.04",
            "pkg-manager": "apt",
            "directives": [
                {"install": ["auxapt={{ context.amd64_pin }}"]},
                {"install": ["auxapt={{ context.arm64_pin }}"]},
            ],
        },
    }
    aux_path = aux_root / "build.yaml"
    aux_path.write_text(yaml.safe_dump(aux_recipe, sort_keys=False))
    (aux_root / "fulltest.yaml").write_text(
        yaml.safe_dump(
            {
                "name": "auxapt",
                "version": "2.0.0",
                "tests": [{"name": "ok", "command": "true"}],
            },
            sort_keys=False,
        )
    )
    # Colliding 2.1~rc1-1 vs 2.1+rc1-1 (same label 2.1-rc1) is held back.
    assert plan_sources(aux_path, observations=obs("2.1~rc1-1", "2.1+rc1-1")) is None
    # Matching 2.1~rc1-1 advances to 2.1.0-rc1, then final 2.1-1 advances to 2.1.0.
    rc_plan = plan_sources(aux_path, observations=obs("2.1~rc1-1", "2.1~rc1-1"))
    assert rc_plan is not None
    assert rc_plan.next_version == "2.1.0-rc1"
    rc_plan.apply()
    final_plan = plan_sources(aux_path, observations=obs("2.1-1", "2.1-1"))
    assert final_plan is not None
    assert final_plan.next_version == "2.1.0"
