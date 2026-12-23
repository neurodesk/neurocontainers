#!/usr/bin/env python3
"""
Tests for the validation module.
"""

import os
import shutil
import tempfile

import pytest
import yaml

from builder.validation import (
    validate_recipe_dict,
    validate_recipe_file,
    get_validation_errors,
    ContainerRecipe,
    CustomCopyrightInfo,
    SPDXCopyrightInfo,
    GUIApp,
    FileInfo,
    parse_copyright_from_dict,
)

VALID_ICON = (
    "data:image/png;base64,"
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/p9sAAAAASUVORK5CYII="
)
VALID_SVG_ICON = (
    "data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciLz4="
)


@pytest.mark.parametrize(
    "entry",
    [
        {"license": "custom"},
        {"license": "Not-A-Real-License"},
        {"license": "MIT OR"},
        {"license": "MIT OR Apache-2.0"},
        {"license": "MIT WITH LLVM-exception"},
        {"license": 42},
        {"license": "other-open"},
        {"license": "other-open", "url": "https://example.com/LICENSE"},
        {"license": "other-closed", "url": ""},
        {"license": "LicenseRef-Example"},
        {"license": "LicenseRef-Example", "url": "https://example.com/LICENSE"},
        {
            "license": "LicenseRef-Example",
            "name": "Example",
            "url": "https://example.com/LICENSE",
        },
        {"license": "NOASSERTION"},
        {"license": "NONE"},
        {"name": "Custom license"},
    ],
)
def test_invalid_copyright_metadata_is_rejected(entry):
    with pytest.raises(ValueError):
        parse_copyright_from_dict(entry)


@pytest.mark.parametrize(
    "entry",
    [
        {"license": "MIT"},
        {"license": "{{ context.license_id }}"},
        {"license": "NOASSERTION", "url": "https://example.com"},
        {"license": "NONE", "url": "https://example.com"},
        # No-license forms apps.json publishes as a DOI without rights.
        {
            "license": "NOASSERTION",
            "name": "Tool source (no license declared)",
            "url": "https://example.com",
        },
        {"name": "Unknown", "url": "https://example.com"},
        {"name": "Custom license", "url": "https://example.com/LICENSE"},
        {
            "license": "other-closed",
            "name": "Custom research license",
            "url": "https://example.com/LICENSE",
        },
        {
            "license": "other-open",
            "name": "Custom open license",
            "url": "https://example.com/LICENSE",
        },
    ],
)
def test_valid_copyright_metadata_is_preserved(entry):
    result = parse_copyright_from_dict(entry)
    for field, value in entry.items():
        assert getattr(result, field) == value


def _recipe_with_copyright(url, variables=None):
    recipe = {
        "name": "test-app",
        "version": "1.1.0",
        "architectures": ["x86_64"],
        "categories": ["fetal imaging"],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [],
        },
        "copyright": [{"name": "Upstream terms", "url": url}],
    }
    if variables is not None:
        recipe["variables"] = variables
    return recipe


@pytest.mark.parametrize(
    "url, variables",
    [
        # prequal / mipview / stir shapes: rendered by apps.json for DOIs.
        ("https://example.com/blob/v{{ context.version }}/LICENSE.md", None),
        ("https://example.com/blob/v{{context.version}}/LICENSE", None),
        ("https://example.com/{{ context.name }}/LICENSE", None),
        (
            "https://example.com/blob/v{{ context.tool_version }}/LICENSE",
            {"tool_version": "{{ context.version }}"},
        ),
        (
            "https://example.com/blob/rel_{{ upstream_version }}/LICENSE",
            {"upstream_version": "6.4.0"},
        ),
    ],
)
def test_copyright_templates_apps_json_can_render_are_accepted(url, variables):
    validate_recipe_dict(_recipe_with_copyright(url, variables))


def test_templated_license_must_resolve_to_a_publishable_id():
    recipe = _recipe_with_copyright(
        "https://example.com/LICENSE", {"license_id": "MIT"}
    )
    recipe["copyright"] = [{"license": "{{ context.license_id }}"}]
    validate_recipe_dict(recipe)

    recipe["variables"]["license_id"] = "LicenseRef-Example"
    with pytest.raises(ValueError, match="LicenseRef identifiers cannot be published"):
        validate_recipe_dict(recipe)

    recipe["variables"]["license_id"] = "other-open"
    with pytest.raises(ValueError, match="name cannot be empty"):
        validate_recipe_dict(recipe)


@pytest.mark.parametrize(
    "url, variables",
    [
        ("https://example.com/{{ context.version | replace('.', '') }}/LICENSE", None),
        ("https://example.com/{{ context.missing }}/LICENSE", None),
        (
            "https://example.com/{{ context.arch_url }}/LICENSE",
            {"arch_url": {"x86_64": "a", "aarch64": "b"}},
        ),
        ("https://example.com/{% if true %}a{% endif %}/LICENSE", None),
    ],
)
def test_copyright_templates_apps_json_cannot_render_are_rejected(url, variables):
    with pytest.raises(ValueError, match="copyright templates may only be"):
        validate_recipe_dict(_recipe_with_copyright(url, variables))


def test_valid_minimal_recipe():
    """Test validation of a minimal valid recipe"""
    recipe = {
        "name": "test-app",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["fetal imaging"],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [{"install": ["curl"]}],
        },
    }

    result = validate_recipe_dict(recipe)
    assert isinstance(result, ContainerRecipe)
    assert result.name == "test-app"
    assert result.version == "1.0.0"
    assert result.architectures == ["x86_64"]
    assert result.categories == ["fetal imaging"]


def test_missing_or_duplicate_domains_fail_published_recipe_validation():
    recipe = {
        "name": "test-app",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["fetal imaging"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [],
        },
    }
    with pytest.raises(ValueError, match="domains is required"):
        validate_recipe_dict(recipe)
    recipe["domains"] = ["neuroimaging", "neuroimaging"]
    with pytest.raises(ValueError, match="unique lowercase domain IDs"):
        validate_recipe_dict(recipe)


def test_valid_complex_recipe():
    """Test validation of a complex recipe with many fields"""
    recipe = {
        "name": "complex-app",
        "version": "2.1.0",
        "architectures": ["x86_64", "aarch64"],
        "icon": VALID_SVG_ICON,
        "copyright": [
            {"license": "MIT", "url": "https://opensource.org/licenses/MIT"},
            {"name": "Custom License", "url": "https://example.com/license"},
        ],
        "categories": ["image registration", "machine learning"],
        "domains": ["neuroimaging"],
        "gui_apps": [{"name": "GUI App", "exec": "/usr/bin/gui-app"}],
        "deploy": {"path": ["/opt/app/bin"], "bins": ["app-binary"]},
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [
                {"environment": {"PATH": "/opt/app:$PATH"}},
                {"install": ["curl", "wget"]},
                {"run": ["echo 'setup complete'"]},
                {"user": "appuser"},
            ],
        },
    }

    result = validate_recipe_dict(recipe)
    assert isinstance(result, ContainerRecipe)
    assert result.name == "complex-app"
    assert len(result.copyright) == 2
    assert isinstance(result.copyright[0], SPDXCopyrightInfo)
    assert isinstance(result.copyright[1], CustomCopyrightInfo)
    assert len(result.gui_apps) == 1
    assert isinstance(result.gui_apps[0], GUIApp)


NESTED_TEST = {"test": {"name": "smoke", "script": "tool --version"}}


@pytest.mark.parametrize(
    "directives",
    [[NESTED_TEST], [{"group": [{"install": ["curl"]}, NESTED_TEST]}]],
    ids=["top-level", "inside-group"],
)
def test_nested_test_directive_is_rejected(directives):
    """The builder never ran nested tests, so a recipe must not declare one."""
    recipe = {
        "name": "test-app",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["fetal imaging"],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": directives,
        },
    }

    with pytest.raises(ValueError, match="fulltest.yaml"):
        validate_recipe_dict(recipe)


def test_top_level_tests_remain_valid_for_the_embedded_fallback():
    """container_tester still reads top-level tests from an image's /build.yaml."""
    recipe = {
        "name": "test-app",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["fetal imaging"],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [{"install": ["curl"]}],
        },
        "tests": [{"name": "smoke", "script": "tool --version"}],
    }

    assert validate_recipe_dict(recipe).tests[0].script == "tool --version"


def test_invalid_recipe_missing_required_fields():
    """Test validation fails for recipe missing required fields"""
    recipe = {
        "name": "incomplete-app",
        # Missing version, architectures, build
    }

    errors = get_validation_errors(recipe)
    print(f"Errors: {errors}")  # Debug output
    assert len(errors) > 0


def test_invalid_recipe_empty_name():
    """Test validation fails for empty name"""
    recipe = {
        "name": "",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["programming"],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [],
        },
    }

    errors = get_validation_errors(recipe)
    assert len(errors) > 0
    assert any("name" in error.lower() and "empty" in error.lower() for error in errors)


def test_invalid_recipe_name_with_underscore():
    """Test validation rejects recipe names containing underscores."""
    recipe = {
        "name": "test_app",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["programming"],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [],
        },
    }

    errors = get_validation_errors(recipe)
    assert any(
        "name" in error.lower() and "underscore" in error.lower() for error in errors
    )


def test_invalid_architecture():
    """Test validation fails for unsupported architecture"""
    recipe = {
        "name": "test-app",
        "version": "1.0.0",
        "architectures": ["invalid-arch"],
        "categories": ["programming"],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [],
        },
    }

    errors = get_validation_errors(recipe)
    assert len(errors) > 0
    assert any("architecture" in error.lower() for error in errors)


def test_invalid_recipe_missing_categories():
    """Test validation fails when categories are missing"""
    recipe = {
        "name": "test-app",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [],
        },
    }

    errors = get_validation_errors(recipe)
    assert len(errors) > 0
    assert any("categories" in error.lower() for error in errors)


def test_invalid_category():
    """Test validation fails for unsupported category"""
    recipe = {
        "name": "test-app",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "icon": VALID_ICON,
        "categories": ["invalid-category"],
        "domains": ["neuroimaging"],
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [],
        },
    }

    errors = get_validation_errors(recipe)
    assert len(errors) > 0
    assert any("category" in error.lower() for error in errors)


def test_legacy_category_rejected_in_strict_metadata():
    """Test strict validation rejects categories outside the current UI list"""
    recipe = {
        "name": "test-app",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "icon": VALID_ICON,
        "categories": ["statistical analysis"],
        "domains": ["neuroimaging"],
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [],
        },
    }

    errors = get_validation_errors(recipe)
    assert len(errors) > 0
    assert any("statistical analysis" in error for error in errors)


def test_legacy_metadata_mode_allows_existing_recipe_gaps():
    """Test internal recipe loading can still parse legacy recipe metadata"""
    recipe = {
        "name": "test-app",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["other"],
        "domains": ["neuroimaging"],
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [],
        },
    }

    result = validate_recipe_dict(recipe, strict_metadata=False)
    assert isinstance(result, ContainerRecipe)


def test_invalid_recipe_missing_icon():
    """Test validation fails when icon is missing"""
    recipe = {
        "name": "test-app",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["programming"],
        "domains": ["neuroimaging"],
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [],
        },
    }

    errors = get_validation_errors(recipe)
    assert len(errors) > 0
    assert any("icon" in error.lower() for error in errors)


def test_invalid_recipe_icon_url():
    """Test validation fails when icon is an external URL"""
    recipe = {
        "name": "test-app",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["programming"],
        "domains": ["neuroimaging"],
        "icon": "https://example.com/icon.png",
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [],
        },
    }

    errors = get_validation_errors(recipe)
    assert len(errors) > 0
    assert any("base64 image data uri" in error.lower() for error in errors)


def test_invalid_recipe_icon_base64():
    """Test validation fails when icon data cannot be decoded"""
    recipe = {
        "name": "test-app",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["programming"],
        "domains": ["neuroimaging"],
        "icon": "data:image/png;base64,not-valid-base64",
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [],
        },
    }

    errors = get_validation_errors(recipe)
    assert len(errors) > 0
    assert any("invalid base64" in error.lower() for error in errors)


def test_validate_recipe_file():
    """Test validation of a YAML file"""
    recipe = {
        "name": "file-test-app",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["programming"],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [{"install": ["curl"]}],
        },
    }

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        yaml.dump(recipe, f)
        temp_file = f.name

    try:
        result = validate_recipe_file(temp_file)
        assert isinstance(result, ContainerRecipe)
        assert result.name == "file-test-app"
    finally:
        os.unlink(temp_file)


def write_recipe_with_fulltest(tmp_path, fulltest: dict) -> str:
    recipe = {
        "name": "file-test-app",
        "version": "1.2.3",
        "architectures": ["x86_64"],
        "categories": ["programming"],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [],
        },
    }
    build_yaml = tmp_path / "build.yaml"
    build_yaml.write_text(yaml.safe_dump(recipe), encoding="utf-8")
    (tmp_path / "fulltest.yaml").write_text(yaml.safe_dump(fulltest), encoding="utf-8")
    return str(build_yaml)


def test_validate_recipe_file_accepts_matching_fulltest_version(tmp_path):
    build_yaml = write_recipe_with_fulltest(
        tmp_path,
        {
            "name": "file-test-app",
            "version": "1.2.3",
            "tests": [{"command": "tool --version"}],
        },
    )

    result = validate_recipe_file(build_yaml)

    assert result.version == "1.2.3"


def test_validate_recipe_file_resolves_fulltest_version_variable(tmp_path):
    build_yaml = write_recipe_with_fulltest(
        tmp_path,
        {
            "name": "file-test-app",
            "tool_version": "1.2.3",
            "version": "${tool_version}",
            "tests": [{"script": "tool --version"}],
        },
    )

    result = validate_recipe_file(build_yaml)

    assert result.version == "1.2.3"


def test_validate_recipe_file_rejects_stale_fulltest_version(tmp_path):
    build_yaml = write_recipe_with_fulltest(
        tmp_path,
        {"name": "file-test-app", "version": "1.2.2", "tests": []},
    )

    with pytest.raises(ValueError, match="update both files in the same change"):
        validate_recipe_file(build_yaml)


@pytest.mark.parametrize(
    "tests",
    [
        None,
        [],
        {},
        [None],
        [{}],
        [{"command": "  "}],
        [{"script": "\n"}],
        [{"command": ["tool"]}],
        [{"command": "  ", "script": "tool --version"}],
    ],
)
def test_validate_recipe_file_requires_executable_fulltest(tmp_path, tests):
    build_yaml = write_recipe_with_fulltest(
        tmp_path,
        {"name": "file-test-app", "version": "1.2.3", "tests": tests},
    )

    with pytest.raises(ValueError, match="fulltest.*(nonempty|command or script)"):
        validate_recipe_file(build_yaml)


def test_validate_nonexistent_file():
    """Test validation fails for non-existent file"""
    try:
        validate_recipe_file("/nonexistent/file.yaml")
        assert False, "Should have raised FileNotFoundError"
    except FileNotFoundError:
        pass


def test_directive_validation():
    """Test validation of various directive types"""
    recipe = {
        "name": "directive-test",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["programming"],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [
                {"environment": {"TEST_VAR": "value"}},
                {"install": ["package1", "package2"]},
                {"run": ["echo 'test'", "ls -la"]},
                {"workdir": "/app"},
                {"user": "testuser"},
                {"copy": ["src", "dest"]},
                {"template": {"name": "test-template", "param": "value"}},
                {"entrypoint": "/bin/bash"},
                {"variables": {"VAR1": "value1"}},
                {"file": {"name": "test.txt", "contents": "hello world"}},
            ],
        },
    }

    result = validate_recipe_dict(recipe)
    assert isinstance(result, ContainerRecipe)
    assert result.name == "directive-test"


def test_structured_readme_allows_missing_optional_fields():
    """Test structured_readme accepts omitted documentation and citation fields."""
    recipe = {
        "name": "structured-readme-test",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["programming"],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "structured_readme": {
            "description": "Example tool",
            "example": "example-tool --help",
        },
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [{"install": ["curl"]}],
        },
    }

    result = validate_recipe_dict(recipe)

    assert isinstance(result, ContainerRecipe)
    assert result.structured_readme is not None
    assert result.structured_readme.documentation == ""
    assert result.structured_readme.citation == ""


def test_structured_readme_accepts_citation_only():
    """A recipe can carry a catalogue citation without a structured README body."""
    recipe = {
        "name": "structured-readme-test",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["programming"],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "readme": "Existing readme.",
        "structured_readme": {"citation": "Example citation."},
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [{"install": ["curl"]}],
        },
    }

    result = validate_recipe_dict(recipe)

    assert result.structured_readme.citation == "Example citation."
    assert result.structured_readme.description == ""
    assert result.structured_readme.example == ""


def test_file_info_accepts_refresh_flag():
    """Test validation accepts URL-backed files that force refresh."""
    file_info = FileInfo(
        name="upstream.zip",
        url="https://example.com/upstream.zip",
        refresh=True,
    )

    assert file_info.refresh is True


def test_invalid_jinja_template_in_file_url():
    """Test validation fails early for malformed Jinja2 in rendered file URLs."""
    recipe = {
        "name": "broken-template-app",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["programming"],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [],
        },
        "files": [
            {
                "name": "downloaded_file",
                "url": "https://example.com/releases/download/{{",
            }
        ],
    }

    errors = get_validation_errors(recipe)

    assert len(errors) > 0
    assert any("files[0].url" in error for error in errors)
    assert any("template syntax error" in error.lower() for error in errors)


def test_non_string_file_name_fails_validation():
    """Test validation fails early for non-string file names used by the builder."""
    recipe = {
        "name": "typed-file-app",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["programming"],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [],
        },
        "files": [
            {
                "name": 491,
                "url": "https://example.com/download.tar.gz",
            }
        ],
    }

    errors = get_validation_errors(recipe)

    assert len(errors) > 0
    assert any("files[0].name must be a string" in error for error in errors)


def test_two_digit_version_yaml_parsing():
    """Test that two-digit versions like '1.1' are handled correctly"""
    # Create a recipe with a two-digit version that YAML would parse as float
    recipe = {
        "name": "version-test",
        "version": "1.1",  # This will be parsed as float by YAML
        "architectures": ["x86_64"],
        "categories": ["programming"],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:22.04",
            "pkg-manager": "apt",
            "directives": [{"install": ["curl"]}],
        },
    }

    # Create a temporary directory for the recipe
    temp_dir = tempfile.mkdtemp()
    try:
        # Write the build.yaml directly to the temp directory
        build_yaml = os.path.join(temp_dir, "build.yaml")
        with open(build_yaml, "w") as f:
            yaml.dump(recipe, f)

        # Load using the actual function
        with open(
            os.path.join(temp_dir, "build.yaml"), "r", encoding="utf-8"
        ) as handle:
            loaded = yaml.safe_load(handle)

        # Version should be converted to string
        assert isinstance(loaded["version"], str), (
            f"Version should be string, got {type(loaded['version'])}"
        )
        assert loaded["version"] == "1.1", (
            f"Version should be '1.1', got '{loaded['version']}'"
        )

        # Name should also be string
        assert isinstance(loaded["name"], str), (
            f"Name should be string, got {type(loaded['name'])}"
        )

        # Should be able to call string methods on version
        assert loaded["version"].replace(":", "_") == "1.1"

    finally:
        # Clean up
        shutil.rmtree(temp_dir, ignore_errors=True)


@pytest.mark.parametrize("value", [True, False, "true"])
def test_flatten_base_image_requires_boolean(value):
    recipe = {
        "name": "demo",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": ["workflows"],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:24.04",
            "pkg-manager": "apt",
            "directives": [],
            "flatten-base-image": value,
        },
    }
    if isinstance(value, bool):
        assert validate_recipe_dict(recipe).build.flatten_base_image is value
    else:
        with pytest.raises((TypeError, ValueError)):
            validate_recipe_dict(recipe)


@pytest.mark.parametrize("category", ["preclinical imaging", "molecular imaging"])
def test_pet_and_preclinical_categories_are_accepted(category):
    recipe = {
        "name": "demo-pet",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": [category],
        "domains": ["neuroimaging"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:24.04",
            "pkg-manager": "apt",
            "directives": [],
        },
    }
    validated = validate_recipe_dict(recipe)
    assert validated.categories == [category]


@pytest.mark.parametrize(
    "category", ["digital pathology", "optical imaging", "geospatial", "climate data"]
)
def test_dermatology_and_optical_categories_are_accepted(category):
    recipe = {
        "name": "demo-derm",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "categories": [category],
        "domains": ["microscopy"],
        "icon": VALID_ICON,
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:24.04",
            "pkg-manager": "apt",
            "directives": [],
        },
    }
    validated = validate_recipe_dict(recipe)
    assert validated.categories == [category]
