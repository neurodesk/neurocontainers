from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys

import pytest
import yaml

from workflows.quality_checks import gate_errors, integration_selection, select


def successful_checks() -> dict:
    return {
        "detect-changes": {
            "result": "success",
            "outputs": {
                "python": "true",
                "builder": "true",
                "go": "true",
                "buildkit": "true",
                "recipes": "true",
            },
        },
        "python-quality": {"result": "success"},
        "test-builder": {"result": "success"},
        "test-go": {"result": "success"},
        "buildkit": {"result": "success"},
        "recipes": {"result": "success"},
    }


def test_gate_enforces_each_selected_and_unselected_job():
    needs = successful_checks()
    needs["detect-changes"]["outputs"].update(
        integration_selection(["dashboard/main.go"])
    )
    for job in ("test-builder", "buildkit", "recipes"):
        needs[job]["result"] = "skipped"
    assert gate_errors(needs) == []

    for job, state in (
        ("detect-changes", "failure"),
        ("python-quality", "cancelled"),
        ("test-go", "skipped"),
        ("test-builder", "failure"),
        ("buildkit", "success"),
        ("recipes", None),
    ):
        broken = {**needs, job: {**needs[job], "result": state}}
        assert gate_errors(broken), (job, state)


@pytest.mark.parametrize("value", [None, "maybe", True])
def test_gate_rejects_missing_or_malformed_selection(value):
    needs = successful_checks()
    needs["detect-changes"]["outputs"]["go"] = value
    assert any("go" in error for error in gate_errors(needs))


@pytest.mark.parametrize(
    ("path", "expected_go"),
    [
        ("builder/recipe.py", "true"),
        ("workflows/check_recipes.py", "false"),
        ("tools/variant_matrix.py", "false"),
        ("macros/openrecon/neurodocker.yaml", "false"),
        ("requirements.txt", "false"),
        ("pyproject.toml", "false"),
        ("uv.lock", "false"),
        (".github/workflows/test-builder.yml", "true"),
        (".github/actionlint.yaml", "false"),
    ],
)
def test_shared_changes_select_both_integrations_and_all_recipes(path, expected_go):
    selection = integration_selection([path])
    assert selection["python"] == "true"
    assert selection["builder"] == "true"
    assert selection["buildkit"] == "true"
    assert selection["recipes"] == "true"
    assert selection["all-recipes"] == "true"
    assert selection["go"] == expected_go


def test_recipe_changes_select_generation_and_documentation_changes_skip_integrations():
    assert integration_selection(["recipes/tool/build.yaml"]) == {
        "python": "false",
        "builder": "false",
        "go": "false",
        "buildkit": "false",
        "recipes": "true",
        "all-recipes": "false",
    }
    # The builder job also runs the standalone EPI reconstruction suite.
    epi = integration_selection(["recipes/epirecon/epirecon.py"])
    assert {job for job, selected in epi.items() if selected == "true"} == {
        "builder",
        "recipes",
    }
    assert integration_selection(["dashboard/main.go"]) == {
        "python": "true",
        "builder": "false",
        "go": "true",
        "buildkit": "false",
        "recipes": "false",
        "all-recipes": "false",
    }
    assert integration_selection(["cvmfs/fetch_catalog.py"]) == {
        "python": "false",
        "builder": "true",
        "go": "false",
        "buildkit": "false",
        "recipes": "false",
        "all-recipes": "false",
    }
    assert integration_selection(["README.md"]) == {
        "python": "false",
        "builder": "false",
        "go": "false",
        "buildkit": "false",
        "recipes": "false",
        "all-recipes": "false",
    }


def test_git_selection_tracks_cross_directory_renames_out_of_builder(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    subprocess.run(["git", "init", "-q"], check=True)
    for setting, value in [("user.name", "Test"), ("user.email", "test@example.org")]:
        subprocess.run(["git", "config", setting, value], check=True)
    src = tmp_path / "builder" / "moved_helper.py"
    src.parent.mkdir(parents=True)
    src.write_text("VALUE = 1\n" * 20)
    subprocess.run(["git", "add", "."], check=True)
    subprocess.run(["git", "commit", "-qm", "base"], check=True)
    base = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    dst = tmp_path / "docs" / "moved_helper.py"
    dst.parent.mkdir(parents=True)
    src.rename(dst)
    subprocess.run(["git", "add", "-A"], check=True)
    subprocess.run(["git", "commit", "-qm", "rename"], check=True)
    output = tmp_path / "outputs"
    select(base, "HEAD", output)
    assert "builder=true\n" in output.read_text()
    assert "python=true\n" in output.read_text()


def test_fulltest_only_change_validates_its_recipe_with_the_filename_intact(
    tmp_path, monkeypatch
):
    definition = yaml.safe_load(
        Path(".github/workflows/validate-recipes.yml").read_text()
    )
    step = next(
        step
        for step in definition["jobs"]["validate-recipes"]["steps"]
        if step.get("name") == "Validate changed recipes"
    )
    recipe = tmp_path / "recipes" / "spaces\n$(touch unexpected)"
    recipe.mkdir(parents=True)
    (recipe / "build.yaml").write_text("name: demo\n")
    (tmp_path / "builder").mkdir()
    (tmp_path / "builder/validation.py").write_text(
        "import pathlib, sys\n"
        "pathlib.Path('validated').write_text(sys.argv[1])\n"
        "raise SystemExit(1)\n"
    )

    def git(*args):
        return subprocess.check_output(["git", *args], cwd=tmp_path, text=True).strip()

    git("init", "-q")
    git("config", "user.name", "Test")
    git("config", "user.email", "test@example.org")
    git("add", ".")
    git("commit", "-qm", "base")
    base = git("rev-parse", "HEAD")
    (recipe / "fulltest.yaml").write_text("tests: []\n")
    git("add", ".")
    git("commit", "-qm", "runtime tests only")
    output = tmp_path / "outputs"
    monkeypatch.chdir(tmp_path)
    select(base, "HEAD", output)
    assert "recipes=true\n" in output.read_text()
    assert "buildkit=false\n" in output.read_text()

    result = subprocess.run(
        ["bash", "-eo", "pipefail", "-c", step["run"]],
        cwd=tmp_path,
        env={
            **os.environ,
            "BASE_SHA": base,
            "HEAD_SHA": "HEAD",
            "RUNNER_TEMP": str(tmp_path),
            "PATH": f"{Path(sys.executable).parent}:{os.environ['PATH']}",
        },
        capture_output=True,
        text=True,
    )
    assert (tmp_path / "validated").read_text() == str(
        recipe.relative_to(tmp_path) / "build.yaml"
    )
    assert result.returncode == 1
    assert not (tmp_path / "unexpected").exists()


def test_invalid_comparison_fails_instead_of_skipping_checks(tmp_path):
    with pytest.raises(subprocess.CalledProcessError):
        select("invalid-reference", "HEAD", tmp_path / "outputs")
    assert not (tmp_path / "outputs").exists()


def test_required_gate_covers_every_workflow_job_and_runs_after_failures():
    definition = yaml.safe_load(Path(".github/workflows/test-builder.yml").read_text())
    jobs = definition["jobs"]
    gate = jobs["code-quality"]
    assert gate["name"] == "Code quality"
    assert gate["if"] == "always()"
    assert set(gate["needs"]) == set(jobs) - {"code-quality"}
    assert definition["permissions"] == {"contents": "read"}
    for job in jobs.values():
        assert job["runs-on"] == "ubuntu-22.04"
        assert not job.get("continue-on-error")
