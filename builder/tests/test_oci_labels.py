import json
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest
import yaml

from builder import oci_labels
from builder.image_fingerprint import (
    ImageNotFound,
    RegistryError,
    fingerprint_inspect_data,
)
from builder.ir import Definition, From
from builder.recipe import compile_recipe


def test_recipe_cli_resolves_repository_macros_from_another_directory(
    tmp_path, monkeypatch, capsys
):
    root = Path(__file__).resolve().parents[2]
    recipe = yaml.safe_load((root / "recipes/niimath/build.yaml").read_text())
    recipe["build"]["directives"] = [{"include": "macros/openrecon/neurodocker.yaml"}]
    repository = tmp_path / "repository"
    recipe_dir = repository / "recipes/demo"
    recipe_dir.mkdir(parents=True)
    (repository / "pyproject.toml").write_text("")
    macro = repository / "macros/openrecon/neurodocker.yaml"
    macro.parent.mkdir(parents=True)
    macro.write_text("builder: neurodocker\ndirectives:\n  - workdir: /opt/tool\n")
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "oci-labels",
            "recipe",
            str(recipe_dir),
            "--architecture",
            "x86_64",
            "--build-date",
            "20261004",
            "--revision",
            "a" * 40,
        ],
    )
    oci_labels.main()
    labels = json.loads(capsys.readouterr().out)
    assert labels[oci_labels.PREFIX + "version"] == f"{recipe['version']}_20261004"


def compiled():
    return SimpleNamespace(
        name="demo_arm64",
        base_name="demo",
        version="1.2.3",
        readme="fallback",
        metadata={
            "structured_readme": {"description": 'A tool with "quotes"\nand newlines'},
            "copyright": [{"license": "MIT"}, {"license": "BSD-3-Clause"}],
        },
        definition=Definition(directives=[From("ubuntu:24.04")]),
    )


def test_labels_identify_recipe_and_do_not_inherit_base_version():
    labels = oci_labels.recipe_labels(compiled(), "20261003", "a" * 40)
    assert labels[oci_labels.PREFIX + "version"] == "1.2.3_20261003"
    assert labels[oci_labels.PREFIX + "base.name"] == "ubuntu:24.04"
    assert labels[oci_labels.PREFIX + "title"] == "demo_arm64"
    assert labels[oci_labels.PREFIX + "licenses"] == "MIT AND BSD-3-Clause"
    assert (
        labels[oci_labels.PREFIX + "description"] == 'A tool with "quotes" and newlines'
    )
    assert labels[oci_labels.PREFIX + "created"] == "2026-10-03T00:00:00Z"


def test_missing_license_is_not_misattributed_to_base_image():
    recipe = compiled()
    recipe.metadata = {}
    assert (
        oci_labels.recipe_labels(recipe, "20261003", "a" * 40)[
            oci_labels.PREFIX + "licenses"
        ]
        == "NOASSERTION"
    )


def test_zenodo_license_categories_are_not_emitted_as_spdx():
    recipe = compiled()
    recipe.metadata = {
        "copyright": [{"license": "other-closed"}, {"license": "MIT"}],
    }
    labels = oci_labels.recipe_labels(recipe, "20261003", "a" * 40)
    assert labels[oci_labels.PREFIX + "licenses"] == "MIT"
    recipe.metadata = {"copyright": [{"license": "other-open"}]}
    labels = oci_labels.recipe_labels(recipe, "20261003", "a" * 40)
    assert labels[oci_labels.PREFIX + "licenses"] == "NOASSERTION"


@pytest.mark.parametrize("date,revision", [("20260230", "a" * 40), ("20261003", "abc")])
def test_invalid_identity_fails_before_build(date, revision):
    with pytest.raises(ValueError):
        oci_labels.recipe_labels(compiled(), date, revision)


def test_date_only_rebuild_matches_but_software_change_does_not():
    recipe = compiled()

    def fingerprint(date, revision):
        return fingerprint_inspect_data(
            {"Config": {"Labels": oci_labels.recipe_labels(recipe, date, revision)}}
        )

    previous = fingerprint("20261002", "a" * 40)
    assert previous == fingerprint("20261003", "b" * 40)
    recipe.version = "1.2.4"
    assert previous != fingerprint("20261003", "b" * 40)


def test_nul_arguments_preserve_spaces_quotes_and_shell_characters(capfdbinary):
    value = 'a "quote" $(command); spaces'
    oci_labels.emit({oci_labels.PREFIX + "description": value}, "annotations")
    assert capfdbinary.readouterr().out.split(b"\0") == [
        b"--annotation",
        (oci_labels.PREFIX + "description=" + value).encode(),
        b"",
    ]


def test_compiler_renders_metadata_from_recipe_variables(tmp_path):
    import yaml

    root = Path(__file__).resolve().parents[2]
    recipe = yaml.safe_load((root / "recipes/niimath/build.yaml").read_text())
    recipe["structured_readme"] = {
        "description": "Version {{ context.version }}",
        "example": "niimath",
    }
    recipe["copyright"] = [{"license": "{{ context.license_id }}"}]
    recipe.setdefault("variables", {})["license_id"] = "MIT"
    (tmp_path / "build.yaml").write_text(yaml.safe_dump(recipe))
    result = compile_recipe(tmp_path, architecture="x86_64")
    assert result.metadata["copyright"] == [{"license": "MIT"}]
    assert (
        result.metadata["structured_readme"]["description"]
        == f"Version {result.version}"
    )


def test_image_annotations_preserve_the_built_labels(monkeypatch):
    labels = oci_labels.recipe_labels(compiled(), "20261003", "a" * 40)

    class Client:
        def __init__(self, *args, **kwargs):
            pass

        def get_manifest(self, repository, reference):
            return {"config": {"digest": "sha256:config"}}

        def get_config_blob(self, repository, digest):
            return {"config": {"Labels": labels | {"GITHUB_SHA": "abc"}}}

    monkeypatch.setattr(oci_labels, "RegistryClient", Client)
    monkeypatch.setattr(oci_labels, "resolve_credentials", lambda *args: None)
    assert oci_labels.image_labels("example.test/demo:1.2.3", "amd64") == labels


@pytest.mark.parametrize(
    "architecture,platform", [("x86_64", "amd64"), ("aarch64", "arm64")]
)
def test_image_annotations_select_project_architecture_from_index(
    monkeypatch, architecture, platform
):
    labels = oci_labels.recipe_labels(compiled(), "20261003", "a" * 40)

    class Client:
        def __init__(self, *args, **kwargs):
            pass

        def get_manifest(self, repository, reference):
            if reference == "1.2.3":
                return {
                    "manifests": [
                        {
                            "digest": f"sha256:{arch}",
                            "platform": {"os": "linux", "architecture": arch},
                        }
                        for arch in ("amd64", "arm64")
                    ]
                }
            assert reference == f"sha256:{platform}"
            return {"config": {"digest": f"sha256:config-{platform}"}}

        def get_config_blob(self, repository, digest):
            assert digest == f"sha256:config-{platform}"
            return {"config": {"Labels": labels}}

    monkeypatch.setattr(oci_labels, "RegistryClient", Client)
    monkeypatch.setattr(oci_labels, "resolve_credentials", lambda *args: None)
    assert oci_labels.image_labels("example.test/demo:1.2.3", architecture) == labels


def test_image_labels_retries_transient_http_404_but_fails_fast_on_403_and_missing_labels(
    monkeypatch,
):
    labels = oci_labels.recipe_labels(compiled(), "20261003", "a" * 40)
    sleeps = []
    attempts = 0

    class FlakyClient:
        def __init__(self, *args, **kwargs):
            pass

        def get_manifest(self, repository, reference):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise ImageNotFound(
                    "example.test/demo:1.2.3 is not available (HTTP 404)"
                )
            return {"config": {"digest": "sha256:config"}}

        def get_config_blob(self, repository, digest):
            nonlocal attempts
            if attempts == 2:
                attempts += 1
                raise RegistryError("Failed to read config blob (HTTP 503)")
            return {"config": {"Labels": labels}}

    monkeypatch.setattr(oci_labels, "RegistryClient", FlakyClient)
    monkeypatch.setattr(oci_labels, "resolve_credentials", lambda *args: None)
    monkeypatch.setattr("builder.image_fingerprint.time.sleep", sleeps.append)

    assert (
        oci_labels.image_labels(
            "example.test/demo:1.2.3", "amd64", retry_transient_errors=True
        )
        == labels
    )
    assert attempts == 4
    assert sleeps == [15, 30]

    sleeps.clear()
    forbidden_attempts = 0

    class ForbiddenClient:
        def __init__(self, *args, **kwargs):
            pass

        def get_manifest(self, repository, reference):
            nonlocal forbidden_attempts
            forbidden_attempts += 1
            raise ImageNotFound("example.test/demo:1.2.3 is not available (HTTP 403)")

    monkeypatch.setattr(oci_labels, "RegistryClient", ForbiddenClient)
    with pytest.raises(ImageNotFound):
        oci_labels.image_labels(
            "example.test/demo:1.2.3", "amd64", retry_transient_errors=True
        )
    assert forbidden_attempts == 1
    assert sleeps == []

    missing_label_attempts = 0

    class MissingLabelClient:
        def __init__(self, *args, **kwargs):
            pass

        def get_manifest(self, repository, reference):
            nonlocal missing_label_attempts
            missing_label_attempts += 1
            return {"config": {"digest": "sha256:config"}}

        def get_config_blob(self, repository, digest):
            return {"config": {"Labels": {}}}

    monkeypatch.setattr(oci_labels, "RegistryClient", MissingLabelClient)
    with pytest.raises(ValueError, match="missing recipe identity labels"):
        oci_labels.image_labels(
            "example.test/demo:1.2.3", "amd64", retry_transient_errors=True
        )
    assert missing_label_attempts == 1
    assert sleeps == []


@pytest.mark.parametrize("use_cwd_repository", [False, True])
def test_recipe_cli_supports_external_recipes(
    tmp_path, monkeypatch, capsys, use_cwd_repository
):
    root = Path(__file__).resolve().parents[2]
    recipe = yaml.safe_load((root / "recipes/niimath/build.yaml").read_text())
    recipe["build"]["directives"] = [{"workdir": "/opt/tool"}]
    recipe_dir = tmp_path / "external"
    recipe_dir.mkdir()
    working_dir = tmp_path
    if use_cwd_repository:
        working_dir = tmp_path / "repository"
        (working_dir / "recipes").mkdir(parents=True)
        (working_dir / "pyproject.toml").write_text("")
        macro = working_dir / "macros/openrecon/neurodocker.yaml"
        macro.parent.mkdir(parents=True)
        macro.write_text("builder: neurodocker\ndirectives:\n  - workdir: /opt/tool\n")
        recipe["build"]["directives"] = [
            {"include": "macros/openrecon/neurodocker.yaml"}
        ]
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(recipe))
    monkeypatch.chdir(working_dir)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "oci-labels",
            "recipe",
            str(recipe_dir),
            "--architecture",
            "x86_64",
            "--build-date",
            "20261004",
            "--revision",
            "a" * 40,
        ],
    )
    oci_labels.main()
    labels = json.loads(capsys.readouterr().out)
    assert labels[oci_labels.PREFIX + "version"] == f"{recipe['version']}_20261004"
