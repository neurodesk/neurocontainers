"""Tests for Stratum 0 CVMFS Lmod system spider cache reconciliation."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
SYNC_SCRIPT = ROOT / "cvmfs" / "sync_containers_to_cvmfs.sh"


def _extract_definitions() -> str:
    text = SYNC_SCRIPT.read_text(encoding="utf-8")
    return text[: text.index("LOCKFILE=~/ISRUNNING.lock")]


def _write_fake_lmod_cache_script(
    path: Path,
    *,
    check_rc: int = 0,
    write_rc: int = 0,
    invalidate_rc: int = 0,
    invocations_log: Path,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        f"""#!/usr/bin/env python3
import json
import sys
from pathlib import Path

args = sys.argv[1:]
if "--help" in args or "-h" in args:
    print("usage: lmod_cache.py --repo-root REPO [--check] [--invalidate] [--failure-state-dir DIR]")
    raise SystemExit(0)

with Path({str(invocations_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write(json.dumps(args) + "\\n")

if "--check" in args:
    raise SystemExit({check_rc})
if "--invalidate" in args:
    raise SystemExit({invalidate_rc})
raise SystemExit({write_rc})
""",
        encoding="utf-8",
    )
    path.chmod(0o755)


def _run_reconcile(
    tmp_path: Path,
    *,
    check_rc: int = 0,
    write_rc: int = 0,
    create_script: bool = True,
    disable: bool = False,
) -> tuple[subprocess.CompletedProcess[str], list[str], list[list[str]], int]:
    definitions = _extract_definitions()
    fake_home = tmp_path / "home"
    fake_home.mkdir(parents=True)
    nc_repo = fake_home / "neurocommand"
    nc_repo.mkdir()
    repo_root = tmp_path / "repo"
    (repo_root / "lmod-cache").mkdir(parents=True)
    invocations_log = tmp_path / "invocations.jsonl"
    events_log = tmp_path / "events.log"
    tx_state = tmp_path / "tx_open"
    failed_file = tmp_path / "lmod_failed"

    if create_script:
        _write_fake_lmod_cache_script(
            nc_repo / "cvmfs" / "lmod_cache.py",
            check_rc=check_rc,
            write_rc=write_rc,
            invocations_log=invocations_log,
        )

    harness = tmp_path / "harness.sh"
    harness.write_text(
        f"""#!/usr/bin/env bash
set -u
HOME={str(fake_home)!r}
NEUROCOMMAND_LOCAL_REPO={str(nc_repo)!r}
NEURODESK_LMOD_CACHE_DISABLE={"1" if disable else "0"}
{definitions}
open_cvmfs_transaction() {{
    : > {str(tx_state)!r}
    echo "open:$1" >> {str(events_log)!r}
}}
publish_cvmfs_transaction() {{
    rm -f {str(tx_state)!r}
    echo "publish:$1:$2" >> {str(events_log)!r}
}}
abort_cvmfs_transaction() {{
    rm -f {str(tx_state)!r}
    echo "abort:$1" >> {str(events_log)!r}
}}
ensure_lmod_cache_dir() {{
    mkdir -p "$1/lmod-cache"
}}
reconcile_lmod_cache "$NEUROCOMMAND_LOCAL_REPO" {str(repo_root)!r} {str(tmp_path / "failstate")!r}
echo "$LMOD_CACHE_FAILED" > {str(failed_file)!r}
""",
        encoding="utf-8",
    )
    res = subprocess.run(
        ["bash", str(harness)], capture_output=True, text=True, timeout=30
    )
    events = events_log.read_text().splitlines() if events_log.exists() else []
    invocations = (
        [json.loads(line) for line in invocations_log.read_text().splitlines()]
        if invocations_log.exists()
        else []
    )
    failed = int(failed_file.read_text().strip()) if failed_file.exists() else -1
    return res, events, invocations, failed


def test_reconcile_current_opens_no_transaction(tmp_path):
    res, events, invocations, failed = _run_reconcile(tmp_path, check_rc=0)
    assert res.returncode == 0
    assert events == []
    assert failed == 0
    assert len(invocations) == 1
    assert "--check" in invocations[0]


def test_reconcile_drift_builds_and_publishes(tmp_path):
    res, events, invocations, failed = _run_reconcile(tmp_path, check_rc=1, write_rc=0)
    assert res.returncode == 0
    assert events == [
        "open:neurodesk.ardc.edu.au",
        "publish:neurodesk.ardc.edu.au:published CVMFS Lmod system spider cache",
    ]
    assert failed == 0
    assert len(invocations) == 2


def test_reconcile_partial_publishes_healthy_families(tmp_path):
    res, events, _, failed = _run_reconcile(tmp_path, check_rc=1, write_rc=3)
    assert res.returncode == 0
    assert events == [
        "open:neurodesk.ardc.edu.au",
        "publish:neurodesk.ardc.edu.au:published partial CVMFS Lmod system spider cache",
    ]
    assert failed == 0


def test_reconcile_fatal_write_aborts_and_marks_failed(tmp_path):
    res, events, _, failed = _run_reconcile(tmp_path, check_rc=1, write_rc=2)
    assert res.returncode == 0
    assert events == ["open:neurodesk.ardc.edu.au", "abort:neurodesk.ardc.edu.au"]
    assert failed == 1


def test_reconcile_backoff_opens_no_transaction(tmp_path):
    res, events, _, failed = _run_reconcile(tmp_path, check_rc=4)
    assert res.returncode == 0
    assert events == []
    assert failed == 0


def test_reconcile_skips_when_script_missing_or_disabled(tmp_path):
    res1, events1, _, failed1 = _run_reconcile(
        tmp_path / "missing", create_script=False
    )
    assert res1.returncode == 0 and events1 == [] and failed1 == 0

    res2, events2, _, failed2 = _run_reconcile(
        tmp_path / "disabled", check_rc=1, disable=True
    )
    assert res2.returncode == 0 and events2 == [] and failed2 == 0


def test_refresh_in_transaction_invalidates_on_write_failure(tmp_path):
    definitions = _extract_definitions()
    fake_home = tmp_path / "home"
    fake_home.mkdir(parents=True)
    nc_repo = fake_home / "neurocommand"
    nc_repo.mkdir()
    invocations_log = tmp_path / "invocations.jsonl"
    _write_fake_lmod_cache_script(
        nc_repo / "cvmfs" / "lmod_cache.py",
        check_rc=1,
        write_rc=2,
        invalidate_rc=0,
        invocations_log=invocations_log,
    )
    harness = tmp_path / "refresh.sh"
    harness.write_text(
        f"""#!/usr/bin/env bash
set -u
HOME={str(fake_home)!r}
NEUROCOMMAND_LOCAL_REPO={str(nc_repo)!r}
{definitions}
ensure_lmod_cache_dir() {{ return 0; }}
refresh_lmod_cache_in_transaction neurodesk.ardc.edu.au
""",
        encoding="utf-8",
    )
    res = subprocess.run(
        ["bash", str(harness)], capture_output=True, text=True, timeout=30
    )
    assert res.returncode == 0
    calls = [json.loads(line) for line in invocations_log.read_text().splitlines()]
    assert len(calls) == 3
    assert "--check" in calls[0]
    assert "--check" not in calls[1] and "--invalidate" not in calls[1]
    assert "--invalidate" in calls[2]


def test_reconcile_module_files_breaks_triple_brackets(monkeypatch):
    import importlib.util
    import types

    stub = types.ModuleType("artifact_renderer")
    for attr in (
        "ContainerSpec",
        "read_container_inventory",
        "render_module",
        "managed_module_content",
        "write_artifact",
    ):
        setattr(stub, attr, object())
    monkeypatch.setitem(sys.modules, "artifact_renderer", stub)
    spec = importlib.util.spec_from_file_location(
        "nc_reconcile_module_files", ROOT / "cvmfs" / "reconcile_module_files.py"
    )
    assert spec is not None and spec.loader is not None
    rmf = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, "nc_reconcile_module_files", rmf)
    spec.loader.exec_module(rmf)

    assert "]]" not in rmf.sanitize_help_text("foo [[[bar]]]")
    assert rmf.sanitize_help_text("a]]]b") == "a] ] ]b"


def test_refresh_uses_shell_invalidation_when_disabled_or_script_broken(tmp_path):
    definitions = _extract_definitions()
    fake_home = tmp_path / "home"
    fake_home.mkdir()
    nc_repo = fake_home / "neurocommand"
    nc_repo.mkdir()
    shell_inv = tmp_path / "shell_invalidated"

    harness = tmp_path / "disabled_refresh.sh"
    harness.write_text(
        f"""#!/usr/bin/env bash
set -u
HOME={str(fake_home)!r}
NEUROCOMMAND_LOCAL_REPO={str(nc_repo)!r}
NEURODESK_LMOD_CACHE_DISABLE=1
{definitions}
invalidate_lmod_cache_shell() {{
    echo "shell_inv:$1" >> {str(shell_inv)!r}
}}
refresh_lmod_cache_in_transaction neurodesk.ardc.edu.au
""",
        encoding="utf-8",
    )
    res = subprocess.run(
        ["bash", str(harness)], capture_output=True, text=True, timeout=30
    )
    assert res.returncode == 0
    assert shell_inv.read_text().splitlines() == [
        "shell_inv:/cvmfs/neurodesk.ardc.edu.au"
    ]
