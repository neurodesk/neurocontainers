from __future__ import annotations

import json
import stat
from pathlib import Path

import pytest
import yaml

from builder.cli import write_build_files
from builder.dockerfile import render_dockerfile
from builder.recipe import compile_recipe
from builder.release_plan import plan_recipe_changes
from builder.validation import (
    PREFETCH_CONTEXT_FILENAME,
    PREFETCH_IMAGE_PATH,
    PREFETCH_SCHEMA_VERSION,
    PrefetchConfig,
    parse_prefetch_config,
    validate_recipe_dict,
)


def _base_recipe(**updates: object) -> dict[str, object]:
    recipe: dict[str, object] = {
        "name": "demo",
        "version": "1.2.3",
        "architectures": ["x86_64", "aarch64"],
        "domains": ["neuroimaging"],
        "categories": ["visualization"],
        "icon": "data:image/png;base64,aGVsbG8=",
        "readme": "Demo container\n",
        "deploy": {"bins": ["demo-gui", "demo-cli"]},
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:24.04",
            "pkg-manager": "apt",
            "directives": [],
        },
    }
    recipe.update(updates)
    return recipe


def test_validate_prefetch_gui_and_cli_profiles() -> None:
    recipe = validate_recipe_dict(
        _base_recipe(
            prefetch={
                "profiles": [
                    {
                        "command": "demo-gui",
                        "mode": "gui",
                        "window_title": "Demo GUI",
                        "triggers": ["command", "module"],
                        "timeout_seconds": 60,
                        "settle_seconds": 3,
                        "max_files": 300,
                        "max_bytes": 100 * 1024 * 1024,
                        "max_queue_bytes": 49152,
                    },
                    {
                        "command": "demo-cli",
                        "mode": "cli",
                        "args": ["--version"],
                    },
                ]
            }
        )
    )
    assert isinstance(recipe.prefetch, PrefetchConfig)
    assert recipe.prefetch.enabled is True
    assert recipe.prefetch.to_manifest_dict() == {
        "schema_version": PREFETCH_SCHEMA_VERSION,
        "enabled": True,
        "profiles": [
            {
                "command": "demo-gui",
                "mode": "gui",
                "window_title": "Demo GUI",
                "args": [],
                "triggers": ["command", "module"],
                "timeout_seconds": 60,
                "settle_seconds": 3.0,
                "max_files": 300,
                "max_bytes": 100 * 1024 * 1024,
                "max_queue_bytes": 49152,
            },
            {
                "command": "demo-cli",
                "mode": "cli",
                "args": ["--version"],
                "triggers": ["command"],
                "timeout_seconds": 45,
                "settle_seconds": 0.0,
            },
        ],
    }


def test_validate_prefetch_explicit_opt_out() -> None:
    recipe = validate_recipe_dict(_base_recipe(prefetch={"enabled": False}))
    assert recipe.prefetch is not None
    assert recipe.prefetch.to_manifest_dict() == {
        "schema_version": PREFETCH_SCHEMA_VERSION,
        "enabled": False,
        "profiles": [],
    }


@pytest.mark.parametrize(
    "prefetch,match",
    [
        ("invalid", "prefetch must be a mapping"),
        ({"enabled": "yes", "profiles": []}, "enabled"),
        ({"enabled": True, "profiles": []}, "at least one profile"),
        ({"profiles": ["not-a-dict"]}, "mapping"),
        (
            {"profiles": [{"command": "../bad", "mode": "cli"}]},
            "safe command name",
        ),
        (
            {"profiles": [{"command": "a/b", "mode": "cli"}]},
            "safe command name",
        ),
        (
            {"profiles": [{"command": "tool.cvmfsbundle", "mode": "cli"}]},
            "cvmfsbundle",
        ),
        (
            {"profiles": [{"command": "cli", "mode": "cli", "settle_seconds": 1}]},
            "nonzero settle_seconds",
        ),
        (
            {"unknown_field": True, "profiles": [{"command": "cli", "mode": "cli"}]},
            "Unknown keys in prefetch",
        ),
        (
            {"profiles": [{"command": "cli", "mode": "cli", "bogus": 1}]},
            "Unknown keys in prefetch profile",
        ),
        (
            {"profiles": [{"command": "gui", "mode": "gui"}]},
            "window_title",
        ),
        (
            {
                "profiles": [
                    {"command": "gui", "mode": "gui", "window_title": "line1\nline2"}
                ]
            },
            "window_title",
        ),
        (
            {"profiles": [{"command": "cli", "mode": "cli", "window_title": "Nope"}]},
            "must not set window_title",
        ),
        (
            {"profiles": [{"command": "cli", "mode": "unknown"}]},
            "mode must be one of",
        ),
        (
            {"profiles": [{"command": "cli", "mode": "cli", "triggers": []}]},
            "triggers",
        ),
        (
            {
                "profiles": [
                    {
                        "command": "cli",
                        "mode": "cli",
                        "triggers": ["command", "command"],
                    }
                ]
            },
            "duplicates",
        ),
        (
            {
                "profiles": [
                    {"command": "cli", "mode": "cli"},
                    {"command": "cli", "mode": "cli"},
                ]
            },
            "duplicate command",
        ),
        (
            {"profiles": [{"command": "cli", "mode": "cli", "timeout_seconds": True}]},
            "timeout_seconds",
        ),
        (
            {"profiles": [{"command": "cli", "mode": "cli", "timeout_seconds": 0}]},
            "timeout_seconds",
        ),
        (
            {"profiles": [{"command": "cli", "mode": "cli", "settle_seconds": -1}]},
            "settle_seconds",
        ),
        (
            {"profiles": [{"command": "cli", "mode": "cli", "max_queue_bytes": 100}]},
            "max_queue_bytes",
        ),
        (
            {"profiles": [{"command": "cli", "mode": "cli", "max_queue_bytes": 61441}]},
            "max_queue_bytes",
        ),
        (
            {"profiles": [{"command": "cli", "mode": "cli", "max_files": 0}]},
            "max_files",
        ),
        (
            {"profiles": [{"command": "cli", "mode": "cli", "max_bytes": 0}]},
            "max_bytes",
        ),
    ],
)
def test_validate_prefetch_rejects_invalid_configs(
    prefetch: object, match: str
) -> None:
    with pytest.raises(ValueError, match=match):
        validate_recipe_dict(_base_recipe(prefetch=prefetch))


def test_compile_and_write_build_files_emits_prefetch_manifest(
    tmp_path: Path,
) -> None:
    recipe_dir = tmp_path / "recipes" / "demo"
    recipe_dir.mkdir(parents=True)
    data = _base_recipe(
        prefetch={
            "profiles": [
                {
                    "command": "demo-gui",
                    "mode": "gui",
                    "window_title": "Demo {{ context.version }}",
                    "triggers": ["command", "module"],
                },
                {
                    "command": "demo-cli",
                    "mode": "cli",
                    "args": ["--arch={{ context.arch }}"],
                },
            ]
        }
    )
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(data), encoding="utf-8")

    compiled = compile_recipe(recipe_dir, architecture="aarch64")
    assert compiled.prefetch is not None
    assert compiled.prefetch["profiles"][0]["window_title"] == "Demo 1.2.3"
    assert compiled.prefetch["profiles"][1]["args"] == ["--arch=aarch64"]

    dockerfile = render_dockerfile(compiled.definition)
    assert (
        f'COPY ["{PREFETCH_CONTEXT_FILENAME}", \\\n      "{PREFETCH_IMAGE_PATH}"]'
        in dockerfile
    )

    build_dir, _ = write_build_files(tmp_path, compiled, tmp_path / "build")
    staged = build_dir / PREFETCH_CONTEXT_FILENAME
    assert staged.is_file()
    assert stat.S_IMODE(staged.stat().st_mode) == 0o644
    assert json.loads(staged.read_text(encoding="utf-8")) == compiled.prefetch


def test_compile_without_prefetch_leaves_dockerfile_and_build_dir_unchanged(
    tmp_path: Path,
) -> None:
    recipe_dir = tmp_path / "recipes" / "demo"
    recipe_dir.mkdir(parents=True)
    (recipe_dir / "build.yaml").write_text(
        yaml.safe_dump(_base_recipe()), encoding="utf-8"
    )

    compiled = compile_recipe(recipe_dir, architecture="x86_64")
    assert compiled.prefetch is None
    dockerfile = render_dockerfile(compiled.definition)
    assert PREFETCH_CONTEXT_FILENAME not in dockerfile
    assert PREFETCH_IMAGE_PATH not in dockerfile

    build_dir, _ = write_build_files(tmp_path, compiled, tmp_path / "build")
    assert not (build_dir / PREFETCH_CONTEXT_FILENAME).exists()


def test_prefetch_change_requires_candidate_build() -> None:
    base = _base_recipe()
    head = _base_recipe(
        prefetch={
            "profiles": [{"command": "demo-cli", "mode": "cli", "args": ["--version"]}]
        }
    )
    plan = plan_recipe_changes(
        ["recipes/demo/build.yaml"], {"demo": base}, {"demo": head}
    )
    assert plan.candidate_recipes == ["demo"]
    assert plan.source_only_recipes == []


def test_parse_prefetch_config_raises_value_error_for_unknown_keys() -> None:
    with pytest.raises(ValueError, match="Unknown keys in prefetch profile"):
        parse_prefetch_config(
            {"profiles": [{"command": "demo-cli", "mode": "cli", "extra": 1}]}
        )


def test_compile_rejects_prefetch_command_missing_from_static_deploy_bins(
    tmp_path: Path,
) -> None:
    recipe_dir = tmp_path / "recipes" / "demo"
    recipe_dir.mkdir(parents=True)
    data = _base_recipe(
        deploy={"bins": ["demo-cli"]},
        prefetch={"profiles": [{"command": "notdeployed", "mode": "cli"}]},
    )
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(data), encoding="utf-8")
    with pytest.raises(ValueError, match="exposed by deploy.bins"):
        compile_recipe(recipe_dir, architecture="x86_64")


def test_compile_allows_prefetch_command_when_deploy_path_is_set(
    tmp_path: Path,
) -> None:
    recipe_dir = tmp_path / "recipes" / "demo"
    recipe_dir.mkdir(parents=True)
    data = _base_recipe(
        deploy={"path": ["/opt/demo/bin"]},
        prefetch={"profiles": [{"command": "demo-cli", "mode": "cli"}]},
    )
    (recipe_dir / "build.yaml").write_text(yaml.safe_dump(data), encoding="utf-8")
    compiled = compile_recipe(recipe_dir, architecture="x86_64")
    assert compiled.prefetch is not None
    assert compiled.prefetch["profiles"][0]["command"] == "demo-cli"
