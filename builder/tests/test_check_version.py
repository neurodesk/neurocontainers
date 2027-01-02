"""Tests for the pure rewrite helpers in builder/check_version.py.

These cover the two ways an automated bump can corrupt a recipe: writing a
version that reloads as a different value, and moving a pinned revision that
belongs to some other project.
"""

import importlib.util
import io
import re
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests
import yaml

from builder import update_sources

MODULE_PATH = Path(__file__).resolve().parents[1] / "check_version.py"
spec = importlib.util.spec_from_file_location("check_version", MODULE_PATH)
check_version = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check_version)


def test_rewrite_version_quotes_a_version_that_would_reload_as_a_float() -> None:
    """`version: 1.10` unquoted reloads as 1.1, silently mislabelling the image."""
    updated = check_version.rewrite_version("name: demo\nversion: 1.9\n", "1.10")

    assert str(yaml.safe_load(updated)["version"]) == "1.10"


def test_rewrite_version_preserves_existing_quoting() -> None:
    updated = check_version.rewrite_version('name: demo\nversion: "1.2.3"\n', "1.2.4")

    assert 'version: "1.2.4"' in updated
    assert yaml.safe_load(updated)["version"] == "1.2.4"


def test_rewrite_version_ignores_nested_version_keys() -> None:
    text = (
        "name: demo\n"
        "version: 1.2.3\n"
        "build:\n"
        "  directives:\n"
        "    - template:\n"
        "        name: ants\n"
        "        version: 2.4.3\n"
    )

    updated = check_version.rewrite_version(text, "1.2.4")
    reloaded = yaml.safe_load(updated)

    assert reloaded["version"] == "1.2.4"
    assert reloaded["build"]["directives"][0]["template"]["version"] == "2.4.3"


def test_rewrite_version_keeps_a_trailing_comment() -> None:
    updated = check_version.rewrite_version(
        "name: demo\nversion: 1.2.3  # keep in sync with the base image\n", "1.2.4"
    )

    assert "# keep in sync with the base image" in updated
    assert yaml.safe_load(updated)["version"] == "1.2.4"


def test_rewrite_fulltest_version_preserves_variable_indirection() -> None:
    text = (
        "name: demo\n"
        'tool_version: "1.2.3"\n'
        'version: "${tool_version}"\n'
        "tests:\n"
        "  - command: demo --version\n"
        '    expected_output_contains: "${version}"\n'
    )

    updated = check_version.rewrite_fulltest_version(text, "1.2.4")

    assert 'tool_version: "1.2.4"' in updated
    assert 'version: "${tool_version}"' in updated
    assert 'expected_output_contains: "${version}"' in updated


def test_prepare_fulltest_bump_updates_the_sibling_suite(tmp_path: Path) -> None:
    build_yaml = tmp_path / "build.yaml"
    fulltest_yaml = tmp_path / "fulltest.yaml"
    fulltest_yaml.write_text(
        "name: demo\nversion: 1.2.3\ntests: []\n",
        encoding="utf-8",
    )

    prepared = check_version.prepare_fulltest_bump(str(build_yaml), "1.2.4")

    path, updated, previous = prepared
    assert path == str(fulltest_yaml)
    assert previous == "1.2.3"
    assert yaml.safe_load(updated)["version"] == "1.2.4"


def test_submit_bump_commits_recipe_and_fulltest_together(
    tmp_path: Path, monkeypatch
) -> None:
    recipe_dir = tmp_path / "recipes" / "demo"
    recipe_dir.mkdir(parents=True)
    build_yaml = recipe_dir / "build.yaml"
    fulltest_yaml = recipe_dir / "fulltest.yaml"
    build_yaml.write_text(
        "name: demo\nversion: 1.2.3\nbuild: {}\n",
        encoding="utf-8",
    )
    fulltest_yaml.write_text(
        "name: demo\nversion: 1.2.3\ntests: []\n",
        encoding="utf-8",
    )
    git_calls = []
    monkeypatch.setattr(check_version.subprocess, "run", lambda *args, **kwargs: None)

    monkeypatch.setattr(check_version, "pull_request_state", lambda branch: None)
    monkeypatch.setattr(check_version, "remote_branch_exists", lambda branch: False)
    monkeypatch.setattr(check_version, "find_stale_update_issues", lambda path: [])
    monkeypatch.setattr(
        check_version,
        "open_pull_request",
        lambda *args, **kwargs: {"number": 1},
    )

    published = []

    def fake_git(*args, **kwargs):
        git_calls.append(args)
        return SimpleNamespace(returncode=0)

    def fake_publish(branch, title, changed_paths):
        published.append((branch, title, list(changed_paths)))
        return "https://example/commit"

    monkeypatch.setattr(check_version, "git", fake_git)
    monkeypatch.setattr(check_version, "publish_verified_branch_commit", fake_publish)

    result = check_version.submit_bump(
        str(build_yaml),
        "demo",
        "1.2.3",
        "1.2.4",
        "example/demo",
        "v1.2.4",
        "main",
        False,
    )

    assert result == "opened"
    assert yaml.safe_load(build_yaml.read_text())["version"] == "1.2.4"
    assert yaml.safe_load(fulltest_yaml.read_text())["version"] == "1.2.4"
    assert published == [
        (
            "auto-update/demo-1.2.4",
            "Bump demo from 1.2.3 to 1.2.4",
            [str(build_yaml), str(fulltest_yaml)],
        )
    ]
    assert not any(call and call[0] in {"commit", "push"} for call in git_calls)


def test_submit_bump_publishes_verified_commit_and_excludes_generated_files(
    tmp_path: Path, monkeypatch
) -> None:
    import subprocess
    from fake_github_graphql import fake_github

    repo = tmp_path / "repo"
    recipe_dir = repo / "recipes" / "demo"
    recipe_dir.mkdir(parents=True)
    subprocess.run(
        ["git", "init", "-b", "main", str(repo)], check=True, capture_output=True
    )
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "test"], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True
    )
    build_yaml = recipe_dir / "build.yaml"
    fulltest_yaml = recipe_dir / "fulltest.yaml"
    build_yaml.write_text("name: demo\nversion: 1.2.3\nbuild: {}\n", encoding="utf-8")
    fulltest_yaml.write_text(
        "name: demo\nversion: 1.2.3\ntests: []\n", encoding="utf-8"
    )
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", "Initial"],
        check=True,
        capture_output=True,
    )
    remote = tmp_path / "remote.git"
    subprocess.run(
        ["git", "clone", "--bare", str(repo), str(remote)],
        check=True,
        capture_output=True,
    )
    base_sha = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()

    real_run = subprocess.run

    def fake_subprocess_run(cmd, *args, **kwargs):
        if len(cmd) >= 4 and cmd[1:4] == ["-m", "builder", "generate"]:
            (recipe_dir / "Dockerfile").write_text("FROM scratch\n", encoding="utf-8")
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        if len(cmd) >= 2 and cmd[1] == "builder/validation.py":
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        return real_run(cmd, *args, **kwargs)

    opened = []
    monkeypatch.chdir(repo)
    monkeypatch.setattr(check_version, "REPO", "neurodesk/neurocontainers")
    monkeypatch.setattr(check_version, "TOKEN", "auto-update-token")
    monkeypatch.setattr(check_version.subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr(check_version, "pull_request_state", lambda branch: None)
    monkeypatch.setattr(check_version, "remote_branch_exists", lambda branch: False)
    monkeypatch.setattr(check_version, "find_stale_update_issues", lambda path: [])
    monkeypatch.setattr(
        check_version,
        "open_pull_request",
        lambda branch, base, title, body, labels=None: (
            opened.append((branch, base, title)) or {"number": 42}
        ),
    )
    monkeypatch.setenv("no_proxy", "127.0.0.1")

    with fake_github(remote) as github:
        monkeypatch.setenv("GITHUB_GRAPHQL_URL", github.url)
        monkeypatch.setenv("GITHUB_API_URL", github.rest_url)
        result = check_version.submit_bump(
            "recipes/demo/build.yaml",
            "demo",
            "1.2.3",
            "1.2.4",
            "example/demo",
            "v1.2.4",
            "main",
            False,
        )
        assert result == "opened"
        assert opened == [
            ("auto-update/demo-1.2.4", "main", "Bump demo from 1.2.3 to 1.2.4")
        ]
        assert github.branch_exists("auto-update/demo-1.2.4")
        assert github.git("rev-parse", "auto-update/demo-1.2.4^").strip() == base_sha
        (req,) = github.requests
        assert sorted(item["path"] for item in req["fileChanges"]["additions"]) == [
            "recipes/demo/build.yaml",
            "recipes/demo/fulltest.yaml",
        ]
        assert not (recipe_dir / "Dockerfile").exists()
        assert yaml.safe_load(build_yaml.read_text())["version"] == "1.2.3"
        assert (
            subprocess.run(
                ["git", "-C", str(repo), "rev-parse", "HEAD"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout.strip()
            == base_sha
        )


RECIPE_WITH_TWO_PINS = """name: demo
version: 1.0.0
build:
  directives:
    - group:
        - variables:
            github_url: https://github.com/someoneelse/helper.git
            revision: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
    - group:
        - variables:
            github_url: https://github.com/rordenlab/niimath.git
            revision: bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
"""


def test_revision_rewrite_leaves_another_projects_pin_alone() -> None:
    """Proximity is not ownership: only the sha beside the upstream URL moves."""
    updated, changed = check_version.rewrite_revision(
        RECIPE_WITH_TWO_PINS, "rordenlab/niimath", "c" * 40
    )

    assert changed == [("b" * 40, "c" * 40)]
    assert "a" * 40 in updated
    assert "b" * 40 not in updated


def test_revision_rewrite_skips_a_recipe_that_pins_only_foreign_shas() -> None:
    assert (
        check_version.revisions_owned_by(RECIPE_WITH_TWO_PINS, "unrelated/project")
        == set()
    )

    _, changed = check_version.rewrite_revision(
        RECIPE_WITH_TWO_PINS, "unrelated/project", "c" * 40
    )
    assert changed == []


@pytest.mark.parametrize("repo", ["rordenlab/niimath", "RordenLab/NiiMath"])
def test_revisions_owned_by_matches_case_insensitively(repo: str) -> None:
    assert check_version.revisions_owned_by(RECIPE_WITH_TWO_PINS, repo) == {"b" * 40}


def write_update_recipe(root: Path, name: str, config: dict | None) -> None:
    path = root / "recipes" / name
    path.mkdir(parents=True)
    data = {
        "name": name,
        "version": "1.0.0",
        "build": {"directives": [{"run": "pip install demo=={{ context.version }}"}]},
    }
    if config is not None:
        data["auto_update"] = config
    (path / "build.yaml").write_text(yaml.safe_dump(data))
    (path / "fulltest.yaml").write_text("name: demo\nversion: 1.0.0\ntests: []\n")


def test_main_reports_missing_tracking_and_still_checks_other_recipes(
    tmp_path, monkeypatch
):
    import json

    write_update_recipe(tmp_path, "absent", None)
    write_update_recipe(tmp_path, "tracked", {"method": "pypi", "package": "demo"})
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(check_version, "REPO", None)
    monkeypatch.setattr(
        check_version,
        "latest_version",
        lambda *args: SimpleNamespace(
            version="1.1.0", tag="1.1.0", url="https://pypi.org/project/demo/1.1.0/"
        ),
    )
    monkeypatch.setattr(
        check_version.sys,
        "argv",
        ["check_version", "--dry-run", "--json", "report.json"],
    )
    assert check_version.main() == 1
    rows = json.loads((tmp_path / "report.json").read_text())
    assert [row["status"] for row in rows] == ["error", "would-open"]
    assert "auto_update is required" in rows[0]["detail"]


def test_main_reports_lookup_failure_instead_of_false_success(tmp_path, monkeypatch):
    import json

    write_update_recipe(tmp_path, "broken", {"method": "pypi", "package": "demo"})
    monkeypatch.chdir(tmp_path)

    def unavailable(*args):
        raise check_version.requests.HTTPError("429 rate limited")

    monkeypatch.setattr(check_version, "latest_version", unavailable)
    monkeypatch.setattr(
        check_version.sys,
        "argv",
        ["check_version", "--dry-run", "--json", "report.json"],
    )
    assert check_version.main() == 1
    assert json.loads((tmp_path / "report.json").read_text())[0]["status"] == "error"


def test_pr_limit_does_not_hide_existing_or_closed_prs(tmp_path, monkeypatch):
    import json

    for name in ("a-new", "b-open", "c-closed", "d-new"):
        write_update_recipe(tmp_path, name, {"method": "pypi", "package": "demo"})
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(check_version, "REPO", "owner/containers")
    monkeypatch.setattr(
        check_version,
        "latest_version",
        lambda *args: SimpleNamespace(
            version="2.0.0", tag="2.0.0", url="https://pypi.org/project/demo/2.0.0/"
        ),
    )
    monkeypatch.setattr(
        check_version,
        "pull_request_state",
        lambda branch: (
            "open" if "b-open" in branch else "closed" if "c-closed" in branch else None
        ),
    )
    monkeypatch.setattr(
        check_version.sys,
        "argv",
        ["check_version", "--dry-run", "--max-prs", "1", "--json", "report.json"],
    )
    assert check_version.main() == 0
    rows = json.loads((tmp_path / "report.json").read_text())
    assert [row["status"] for row in rows] == [
        "would-open",
        "pr-open",
        "pr-closed",
        "deferred",
    ]


def test_version_comparison_does_not_promote_prerelease_to_stable():
    assert check_version.newer("1.0.0-rc1", "1.0.0") is True


def test_package_registry_bump_does_not_rewrite_helper_commits(tmp_path):
    path = tmp_path / "build.yaml"
    path.write_text(RECIPE_WITH_TWO_PINS)
    updated, changes = check_version.prepare_bump(
        str(path), "1.0.0", "1.1.0", "", "1.1.0"
    )
    assert updated is not None
    assert "revision: " + "a" * 40 in updated
    assert "revision: " + "b" * 40 in updated
    assert len(changes) == 1


def test_real_update_refuses_untracked_work_before_checkout(tmp_path, monkeypatch):
    import subprocess

    subprocess.run(["git", "init", str(tmp_path)], check=True, capture_output=True)
    draft = tmp_path / "draft.txt"
    draft.write_text("Uncommitted user work\n")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(check_version, "REPO", "org/recipes")
    monkeypatch.setattr(check_version, "TOKEN", "test-token")
    monkeypatch.delenv("AUTO_UPDATE_DRY_RUN", raising=False)
    monkeypatch.setattr(check_version.sys, "argv", ["check_version"])
    with pytest.raises(SystemExit) as error:
        check_version.main()
    assert error.value.code == 2
    assert draft.read_text() == "Uncommitted user work\n"


def test_empty_release_filter_is_an_error_for_monitored_packages(tmp_path, monkeypatch):
    import json

    write_update_recipe(
        tmp_path,
        "demo",
        {
            "method": "pypi",
            "package": "demo",
        },
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(check_version, "latest_version", lambda *args: None)
    monkeypatch.setattr(
        check_version.sys,
        "argv",
        ["check_version", "--dry-run", "--json", "report.json"],
    )
    assert check_version.main() == 1
    row = json.loads((tmp_path / "report.json").read_text())[0]
    assert row["status"] == "error"
    assert "no stable version found upstream" in row["detail"]


def test_recipe_bump_preserves_the_exact_upstream_tag_when_prefixes_change(tmp_path):
    path = tmp_path / "build.yaml"
    path.write_text(
        "name: demo\nversion: 1.9.3\n"
        "variables:\n  upstream_tag: '1.9.3'  # selected source\n  helper: 1.2.3\n"
        "auto_update:\n  method: github_release\n  repo: org/demo\n"
        "  tag_variable: upstream_tag\n"
    )
    updated, changes = check_version.prepare_bump(
        str(path), "1.9.3", "1.9.6", "org/demo", "v1.9.6"
    )
    recipe = yaml.safe_load(updated)
    assert recipe["version"] == "1.9.6"
    assert recipe["variables"] == {"upstream_tag": "v1.9.6", "helper": "1.2.3"}
    assert "# selected source" in updated
    assert len(changes) == 2


@pytest.mark.parametrize("tag", ["v2;exit", "$(exit)", "a b", "v2\nexit"])
def test_raw_upstream_tag_cannot_introduce_shell_syntax(tag):
    with pytest.raises(ValueError, match="safe for a source ref"):
        check_version.rewrite_upstream_tag(
            "variables:\n  upstream_tag: v1\n", "upstream_tag", tag
        )


def test_raw_tag_alias_cannot_rewrite_another_field():
    text = "version: &version 1.9.3\nvariables:\n  upstream_tag: *version\n"
    with pytest.raises(ValueError, match="without an alias"):
        check_version.rewrite_upstream_tag(text, "upstream_tag", "v1.9.6")


@pytest.mark.parametrize(
    "source",
    [
        "&shared 1.9.3\n  helper_tag: *shared",
        "!!str &shared 1.9.3\n  helper_tag: *shared",
        ">-\n    1.9.3",
        "|-\n    1.9.3",
    ],
)
def test_raw_tag_rewrite_rejects_anchors_and_block_scalars(source):
    text = f"variables:\n  upstream_tag: {source}\nauto_update: {{}}\n"
    with pytest.raises(ValueError, match="plain or quoted scalar"):
        check_version.rewrite_upstream_tag(text, "upstream_tag", "v1.9.6")


def raise_and_classify(exc):
    try:
        raise exc
    except Exception as caught:
        return check_version.unreachable_upstream(caught)


def test_unreachable_upstream_defers_the_outages_that_failed_scheduled_runs():
    # The exact failures that turned whole auto-update runs red while every recipe was fine.
    zenodo = requests.exceptions.ConnectionError(
        "HTTPSConnectionPool(host='zenodo.org', port=443): Max retries exceeded"
    )
    tgvqsm = requests.exceptions.ConnectTimeout(
        "HTTPSConnectionPool(host='www.neuroimaging.at', port=443): Max retries exceeded"
    )
    assert raise_and_classify(zenodo)
    assert raise_and_classify(tgvqsm)
    assert raise_and_classify(requests.exceptions.ReadTimeout("read timed out"))
    assert raise_and_classify(requests.exceptions.RetryError("too many retries"))
    assert raise_and_classify(requests.exceptions.ChunkedEncodingError("truncated"))


@pytest.mark.parametrize(
    "status,deferred",
    [(429, True), (503, True), (504, True), (404, False), (403, False)],
)
def test_unreachable_upstream_separates_server_outages_from_missing_resources(
    status, deferred
):
    response = requests.Response()
    response.status_code = status
    assert (
        check_version.unreachable_upstream(
            requests.exceptions.HTTPError(response=response)
        )
        is deferred
    )


def test_unreachable_upstream_still_fails_the_run_for_recipe_defects():
    # The Slicer metadata mismatch must stay an error; only the network gets a pass.
    assert not raise_and_classify(
        ValueError("Slicer package release or architecture metadata disagrees")
    )
    assert not raise_and_classify(KeyError("upstream_version"))
    assert not raise_and_classify(requests.exceptions.HTTPError("no response attached"))


def test_frozen_recipe_declines_an_available_upstream_bump(tmp_path, monkeypatch):
    import json

    reason = "Maintainer holds these pins until the app is revalidated upstream."
    write_update_recipe(
        tmp_path,
        "held",
        {"method": "pypi", "package": "demo", "frozen": True, "reason": reason},
    )
    write_update_recipe(tmp_path, "tracked", {"method": "pypi", "package": "demo"})
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(check_version, "REPO", None)
    monkeypatch.setattr(
        check_version,
        "latest_version",
        lambda *args: SimpleNamespace(
            version="2.0.0", tag="2.0.0", url="https://pypi.org/project/demo/2.0.0/"
        ),
    )
    monkeypatch.setattr(
        check_version.sys,
        "argv",
        ["check_version", "--dry-run", "--json", "report.json"],
    )
    assert check_version.main() == 0
    rows = json.loads((tmp_path / "report.json").read_text())
    assert [row["status"] for row in rows] == ["frozen", "would-open"]
    assert rows[0]["detail"] == reason
    assert rows[0]["upstream"] == ""


def write_sources_recipe(
    root: Path,
    name: str,
    lib_version: str = "7.1.0",
    lib_source: dict | None = None,
    lib_target: dict | None = None,
) -> None:
    """A bundle whose library pin rides along instead of triggering its own build."""
    path = root / "recipes" / name
    path.mkdir(parents=True)
    (path / "build.yaml").write_text(
        yaml.safe_dump(
            {
                "name": name,
                "version": "1.0.0",
                "variables": {"app_version": "1.0.0", "lib_version": lib_version},
                "auto_update": {
                    "method": "sources",
                    "container_version": "app",
                    "sources": [
                        {
                            "id": "app",
                            "method": "pypi",
                            "package": "demo",
                            "target": {
                                "variable": "app_version",
                                "fulltest_variable": "app_version",
                            },
                        },
                        {
                            "id": "lib",
                            **(lib_source or {"method": "pypi", "package": "demo-lib"}),
                            "dependency": True,
                            "target": {"variable": "lib_version", **(lib_target or {})},
                        },
                    ],
                },
                "build": {
                    "directives": [
                        {
                            "run": "pip install demo=={{ context.app_version }} "
                            "demo-lib=={{ context.lib_version }}"
                        }
                    ]
                },
            }
        )
    )
    (path / "fulltest.yaml").write_text(
        f"name: {name}\nversion: 1.0.0\napp_version: 1.0.0\ntests: []\n"
    )


def source_key(config: dict) -> str:
    return config.get("package") or config.get("repo") or config["url"]


def run_update_check(tmp_path, monkeypatch, observed: dict[str, str]) -> list[dict]:
    import json
    from builder import update_observations

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(check_version, "REPO", None)
    monkeypatch.setattr(
        update_observations,
        "observe_source",
        lambda config, session=None, *, current=None: (
            update_observations.SourceObservation(
                observed[source_key(config)],
                f"https://pypi.org/project/{config.get('package')}",
                version=observed[source_key(config)],
                tag=observed[source_key(config)],
            )
        ),
    )
    monkeypatch.setattr(
        check_version.sys,
        "argv",
        ["check_version", "--dry-run", "--json", "report.json"],
    )
    assert check_version.main() == 0
    return json.loads((tmp_path / "report.json").read_text())


def test_dependency_bump_is_reported_without_opening_an_update(tmp_path, monkeypatch):
    write_sources_recipe(tmp_path, "bundle")
    rows = run_update_check(
        tmp_path, monkeypatch, {"demo": "1.0.0", "demo-lib": "7.2.0"}
    )
    assert [row["status"] for row in rows] == ["dependency-held"]
    assert "`7.1.0` → `7.2.0`" in rows[0]["detail"]
    recipe = yaml.safe_load((tmp_path / "recipes/bundle/build.yaml").read_text())
    assert recipe["variables"]["lib_version"] == "7.1.0"


def test_software_update_carries_the_held_dependency_with_it(tmp_path, monkeypatch):
    write_sources_recipe(tmp_path, "bundle")
    rows = run_update_check(
        tmp_path, monkeypatch, {"demo": "1.1.0", "demo-lib": "7.2.0"}
    )
    assert [row["status"] for row in rows] == ["would-open"]
    assert "`7.1.0` → `7.2.0`" in rows[0]["detail"]
    assert rows[0]["upstream"] == "1.1.0"


SNAPSHOT_DATES = "https://packagemanager.posit.co/__api__/repos/cran/transaction-dates"


DATED_SOURCES = {
    "webpage value": (
        SNAPSHOT_DATES,
        {
            "method": "webpage",
            "url": SNAPSHOT_DATES,
            "version_regex": r'"alias":"(?P<version>[0-9-]+)"',
            "version_scheme": "date",
        },
        {},
    ),
    "tag": (
        "org/snapshots",
        {"method": "github_tags", "repo": "org/snapshots", "version_scheme": "date"},
        {"value": "tag"},
    ),
}


@pytest.mark.parametrize("dated_source", DATED_SOURCES)
@pytest.mark.parametrize(
    "observed_snapshot, carried",
    [("2026-10-31", True), ("2026-09-30", False), ("2026-10-04", False)],
)
def test_date_dependency_only_moves_forward_with_a_software_update(
    tmp_path, monkeypatch, observed_snapshot, carried, dated_source
):
    key, lib_source, lib_target = DATED_SOURCES[dated_source]
    write_sources_recipe(
        tmp_path,
        "bundle",
        lib_version="2026-10-04",
        lib_source=lib_source,
        lib_target=lib_target,
    )
    rows = run_update_check(
        tmp_path, monkeypatch, {"demo": "1.1.0", key: observed_snapshot}
    )
    assert [row["status"] for row in rows] == ["would-open"]
    assert (f"`2026-10-04` → `{observed_snapshot}`" in rows[0]["detail"]) is carried


def test_parallel_lookups_report_in_recipe_order(tmp_path, monkeypatch, capsys):
    """Later recipes answering first must not reorder rows, logs, or the PR limit."""
    import json

    names = [f"r{index}" for index in range(6)]
    for name in names:
        write_update_recipe(tmp_path, name, {"method": "pypi", "package": name})
        recipe = tmp_path / "recipes" / name / "build.yaml"
        recipe.write_text(recipe.read_text().replace("demo==", f"{name}=="))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(check_version, "REPO", None)
    answered = {name: threading.Event() for name in names}
    completed = []

    def reversed_completion(config, session):
        # Each lookup waits for the next recipe, so they finish last to first.
        position = names.index(config["package"])
        if position + 1 < len(names):
            assert answered[names[position + 1]].wait(10)
        completed.append(config["package"])
        answered[config["package"]].set()
        if config["package"] == "r2":
            raise ValueError("no such project")
        return SimpleNamespace(version="2.0.0", tag="2.0.0", url="https://example.test")

    monkeypatch.setattr(check_version, "latest_version", reversed_completion)
    monkeypatch.setattr(
        check_version.sys,
        "argv",
        ["check_version", "--dry-run", "--max-prs", "2", "--json", "report.json"],
    )
    assert check_version.main() == 1
    assert completed == names[::-1]
    rows = json.loads((tmp_path / "report.json").read_text())
    assert [(row["recipe"], row["status"]) for row in rows] == [
        ("r0", "would-open"),
        ("r1", "would-open"),
        ("r2", "error"),
        ("r3", "deferred"),
        ("r4", "deferred"),
        ("r5", "deferred"),
    ]
    log = capsys.readouterr().out.splitlines()
    assert [line.split(":")[0] for line in log if re.match(r"r\d: ", line)] == names


@pytest.mark.parametrize("fails", [False, True])
def test_concurrent_recipes_share_one_lookup_per_policy(monkeypatch, fails):
    calls = []
    release = threading.Event()

    def lookup(config, session):
        calls.append(config["package"])
        assert release.wait(10)
        if fails:
            raise ValueError("rate limited")
        return config["package"]

    monkeypatch.setattr(check_version, "latest_version", lookup)
    cache = check_version.VersionCache()
    shared = {"method": "pypi", "package": "shared"}
    reordered = dict(reversed(shared.items()))
    with ThreadPoolExecutor(max_workers=5) as pool:
        pending = [
            pool.submit(cache.latest, config) for config in (shared, reordered) * 2
        ]
        other = pool.submit(cache.latest, {"method": "pypi", "package": "other"})
        while len(calls) < 2:  # The second policy starts while the first waits.
            time.sleep(0.01)
        release.set()
        outcomes = [future.exception() or future.result() for future in pending]
        other.exception()
    assert sorted(calls) == ["other", "shared"]
    assert {str(outcome) for outcome in outcomes} == {
        "rate limited" if fails else "shared"
    }


def test_each_worker_thread_reuses_its_own_session(monkeypatch):
    barrier = threading.Barrier(3)

    def sessions():
        barrier.wait(10)
        return check_version.worker_session(), check_version.worker_session()

    with ThreadPoolExecutor(max_workers=3) as pool:
        pairs = [future.result() for future in [pool.submit(sessions) for _ in "abc"]]
    assert all(first is second for first, second in pairs)
    assert len({id(first) for first, _ in pairs} | {id(check_version.session)}) == 4


@pytest.mark.parametrize("host", ["api.github.com", "pypi.org"])
def test_requests_to_one_host_are_throttled_across_sessions(monkeypatch, host):
    """Every worker owns a session, so the limit has to hold between them."""
    limit = update_sources.HOST_CONCURRENCY.get(
        host, update_sources.DEFAULT_HOST_CONCURRENCY
    )
    lock = threading.Lock()
    active, peak = Counter(), Counter()
    elsewhere = threading.Event()

    def send(self, request, stream=False, **kwargs):
        name = request.url.split("/")[2]
        if name == "elsewhere.test":
            elsewhere.set()
        else:
            with lock:
                active[name] += 1
                peak[name] = max(peak[name], active[name])
            assert elsewhere.wait(10)
            time.sleep(0.02)
            with lock:
                active[name] -= 1
        response = check_version.requests.Response()
        response.status_code = 200
        response.raw = io.BytesIO(b"body")
        response.request, response.url = request, request.url
        return response

    monkeypatch.setattr(update_sources.HTTPAdapter, "send", send)

    def fetch(name):
        with check_version.requests.Session() as session:
            session.trust_env = False
            update_sources.configure_read_retries(session)
            return session.get(f"https://{name}/").text

    with ThreadPoolExecutor(max_workers=9) as pool:
        busy = [pool.submit(fetch, host) for _ in range(8)]
        while active[host] < limit:
            time.sleep(0.01)
        # A saturated host must not hold up requests to another one.
        assert pool.submit(fetch, "elsewhere.test").result(timeout=10) == "body"
        assert [future.result(timeout=10) for future in busy] == ["body"] * 8
    assert peak[host] == limit
