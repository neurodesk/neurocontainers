"""Tests for Stratum 0 CVMFS startup file-bundle reconciliation."""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
import types
from pathlib import Path

import pytest

from cvmfs import fetch_catalog

ROOT = Path(__file__).resolve().parents[2]
SYNC_SCRIPT = ROOT / "cvmfs" / "sync_containers_to_cvmfs.sh"
RECONCILE_MODULE_FILES = ROOT / "cvmfs" / "reconcile_module_files.py"


def _extract_sync_sections() -> tuple[str, str]:
    """Return (definitions_block, prefetch_through_exit_block) from sync_containers_to_cvmfs.sh."""
    text = SYNC_SCRIPT.read_text(encoding="utf-8")
    lock_marker = "LOCKFILE=~/ISRUNNING.lock"
    prefetch_marker = (
        "# Reconcile startup bundles even for images installed by an earlier sync."
    )

    lock_idx = text.index(lock_marker)
    prefetch_idx = text.index(prefetch_marker)
    return text[:lock_idx], text[prefetch_idx:]


def _write_fake_prefetch_script(
    path: Path,
    *,
    supports_failure_state_dir: bool,
    check_rc: int,
    publish_rc: int,
    invocations_log: Path,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    help_flag = (
        "  --failure-state-dir DIR  Host-local backoff state directory\n"
        if supports_failure_state_dir
        else ""
    )
    path.write_text(
        f"""#!/usr/bin/env python3
import json
import sys
from pathlib import Path

args = sys.argv[1:]
if "--help" in args or "-h" in args:
    print("usage: prefetch_filebundles.py --repo-root REPO --log LOG [--check]")
    print({help_flag!r})
    raise SystemExit(0)

log_path = Path({str(invocations_log)!r})
with log_path.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({{"script": str(Path(__file__).resolve()), "args": args}}) + "\\n")

if "--check" in args:
    raise SystemExit({check_rc})
raise SystemExit({publish_rc})
""",
        encoding="utf-8",
    )
    path.chmod(0o755)


def _run_prefetch_to_menu(
    tmp_path: Path,
    *,
    supports_failure_state_dir: bool = True,
    check_rc: int = 0,
    publish_rc: int = 0,
    create_neurocommand_script: bool = True,
    create_decoy_script_dir_copy: bool = False,
) -> tuple[subprocess.CompletedProcess[str], list[str], list[dict], Path, Path]:
    definitions, prefetch_to_menu = _extract_sync_sections()

    fake_home = tmp_path / "home"
    fake_home.mkdir()
    neurocommand_repo = fake_home / "neurocommand"
    neurocommand_repo.mkdir()
    fake_script_dir = tmp_path / "script_dir"
    fake_script_dir.mkdir()

    invocations_log = tmp_path / "invocations.jsonl"
    events_log = tmp_path / "events.log"
    tx_state = tmp_path / "tx_open"
    log_temp = tmp_path / "log.txt"
    log_temp.write_text(
        "fsl_6.0.7.23_20261028 categories:functional imaging,structural imaging,\n",
        encoding="utf-8",
    )

    if create_neurocommand_script:
        _write_fake_prefetch_script(
            neurocommand_repo / "cvmfs" / "prefetch_filebundles.py",
            supports_failure_state_dir=supports_failure_state_dir,
            check_rc=check_rc,
            publish_rc=publish_rc,
            invocations_log=invocations_log,
        )

    decoy_sentinel = tmp_path / "decoy_called"
    if create_decoy_script_dir_copy:
        decoy = fake_script_dir / "prefetch_filebundles.py"
        decoy.write_text(
            f"#!/usr/bin/env python3\n"
            f"from pathlib import Path\n"
            f"Path({str(decoy_sentinel)!r}).write_text('called', encoding='utf-8')\n"
            f"raise SystemExit(99)\n",
            encoding="utf-8",
        )
        decoy.chmod(0o755)

    harness = tmp_path / "harness.sh"
    harness.write_text(
        f"""#!/usr/bin/env bash
{definitions}

# Override CVMFS transaction and menu helpers to observe exact lifecycle.
open_cvmfs_transaction() {{
    local repo="$1"
    if [[ -f "$TX_STATE" ]]; then
        echo "DOUBLE_OPEN:$repo" >> "$EVENTS_LOG"
        exit 91
    fi
    : > "$TX_STATE"
    echo "open:$repo" >> "$EVENTS_LOG"
}}
publish_cvmfs_transaction() {{
    local repo="$1"
    local message="$2"
    if [[ ! -f "$TX_STATE" ]]; then
        echo "PUBLISH_WITHOUT_OPEN:$repo" >> "$EVENTS_LOG"
        exit 92
    fi
    rm -f "$TX_STATE"
    echo "publish:$repo:$message" >> "$EVENTS_LOG"
}}
abort_cvmfs_transaction() {{
    local repo="$1"
    if [[ ! -f "$TX_STATE" ]]; then
        echo "ABORT_WITHOUT_OPEN:$repo" >> "$EVENTS_LOG"
        exit 93
    fi
    rm -f "$TX_STATE"
    echo "abort:$repo" >> "$EVENTS_LOG"
}}
neurocommand_has_upstream_updates() {{
    echo "menu_step_reached:$1" >> "$EVENTS_LOG"
    return 1
}}
cleanup_lockfile() {{
    return 0
}}

SCRIPT_DIR={str(fake_script_dir)!r}
NEUROCOMMAND_LOCAL_REPO={str(neurocommand_repo)!r}
LOG_TEMP={str(log_temp)!r}
CVMFS_MIRROR_SIGNATURES=false
INSTALL_FAILED=0
INSTALL_DEFERRED=0
: > "$HOME/cronjob.log"

{prefetch_to_menu}
""",
        encoding="utf-8",
    )

    result = subprocess.run(
        ["bash", str(harness)],
        env={
            **os.environ,
            "HOME": str(fake_home),
            "EVENTS_LOG": str(events_log),
            "TX_STATE": str(tx_state),
        },
        capture_output=True,
        text=True,
    )

    events = (
        events_log.read_text(encoding="utf-8").splitlines()
        if events_log.exists()
        else []
    )
    invocations = (
        [
            json.loads(line)
            for line in invocations_log.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        if invocations_log.exists()
        else []
    )
    assert not tx_state.exists(), (
        f"CVMFS transaction was left open! events={events} stderr={result.stderr}"
    )
    assert not decoy_sentinel.exists(), (
        "sync_containers_to_cvmfs.sh invoked $SCRIPT_DIR/prefetch_filebundles.py "
        "instead of $NEUROCOMMAND_LOCAL_REPO/cvmfs/prefetch_filebundles.py"
    )
    return result, events, invocations, fake_home, log_temp


def test_stale_local_prefetch_publisher_is_removed() -> None:
    assert not (ROOT / "cvmfs" / "prefetch_filebundles.py").exists()


def test_sync_prefetch_uses_neurocommand_checkout_not_script_dir(
    tmp_path: Path,
) -> None:
    result, events, invocations, fake_home, log_temp = _run_prefetch_to_menu(
        tmp_path,
        supports_failure_state_dir=True,
        check_rc=1,
        publish_rc=0,
        create_decoy_script_dir_copy=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    expected_script = str(
        (fake_home / "neurocommand" / "cvmfs" / "prefetch_filebundles.py").resolve()
    )
    assert len(invocations) == 2
    assert [call["script"] for call in invocations] == [
        expected_script,
        expected_script,
    ]
    assert invocations[0]["args"][:4] == [
        "--repo-root",
        "/cvmfs/neurodesk.ardc.edu.au",
        "--log",
        str(log_temp),
    ]
    assert "--check" in invocations[0]["args"]
    assert "--check" not in invocations[1]["args"]
    assert events[-1] == "menu_step_reached:/cvmfs/neurodesk.ardc.edu.au/neurocommand"


@pytest.mark.parametrize("supports_failure_state_dir", [True, False])
def test_sync_prefetch_passes_failure_state_dir_only_when_supported(
    tmp_path: Path, supports_failure_state_dir: bool
) -> None:
    result, events, invocations, fake_home, _log_temp = _run_prefetch_to_menu(
        tmp_path,
        supports_failure_state_dir=supports_failure_state_dir,
        check_rc=1,
        publish_rc=0,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert len(invocations) == 2

    expected_state_dir = fake_home / ".cache" / "neurodesk-sync" / "failed-prefetch"
    if supports_failure_state_dir:
        assert expected_state_dir.is_dir()
        assert not str(expected_state_dir).startswith("/cvmfs")
        for call in invocations:
            idx = call["args"].index("--failure-state-dir")
            assert call["args"][idx + 1] == str(expected_state_dir)
    else:
        for call in invocations:
            assert "--failure-state-dir" not in call["args"]
    assert events == [
        "open:neurodesk.ardc.edu.au",
        "publish:neurodesk.ardc.edu.au:published CVMFS startup file bundles",
        "menu_step_reached:/cvmfs/neurodesk.ardc.edu.au/neurocommand",
    ]


@pytest.mark.parametrize(
    (
        "check_rc",
        "publish_rc",
        "expected_rc",
        "expected_events",
        "expected_invocations",
        "log_marker",
    ),
    [
        (
            0,
            0,
            0,
            ["menu_step_reached:/cvmfs/neurodesk.ardc.edu.au/neurocommand"],
            1,
            "[INFO]",
        ),
        (
            4,
            0,
            0,
            ["menu_step_reached:/cvmfs/neurodesk.ardc.edu.au/neurocommand"],
            1,
            "[WARNING]",
        ),
        (
            2,
            0,
            2,
            ["menu_step_reached:/cvmfs/neurodesk.ardc.edu.au/neurocommand"],
            1,
            "[ERROR]",
        ),
        (
            1,
            0,
            0,
            [
                "open:neurodesk.ardc.edu.au",
                "publish:neurodesk.ardc.edu.au:published CVMFS startup file bundles",
                "menu_step_reached:/cvmfs/neurodesk.ardc.edu.au/neurocommand",
            ],
            2,
            None,
        ),
        (
            1,
            3,
            0,
            [
                "open:neurodesk.ardc.edu.au",
                "publish:neurodesk.ardc.edu.au:published healthy CVMFS startup file bundles (some skipped)",
                "menu_step_reached:/cvmfs/neurodesk.ardc.edu.au/neurocommand",
            ],
            2,
            "[WARNING]",
        ),
        (
            1,
            4,
            0,
            [
                "open:neurodesk.ardc.edu.au",
                "abort:neurodesk.ardc.edu.au",
                "menu_step_reached:/cvmfs/neurodesk.ardc.edu.au/neurocommand",
            ],
            2,
            "[WARNING]",
        ),
        (
            1,
            2,
            2,
            [
                "open:neurodesk.ardc.edu.au",
                "abort:neurodesk.ardc.edu.au",
                "menu_step_reached:/cvmfs/neurodesk.ardc.edu.au/neurocommand",
            ],
            2,
            "[ERROR]",
        ),
    ],
)
def test_sync_prefetch_exit_codes_never_leak_transaction_or_block_menus(
    tmp_path: Path,
    check_rc: int,
    publish_rc: int,
    expected_rc: int,
    expected_events: list[str],
    expected_invocations: int,
    log_marker: str | None,
) -> None:
    result, events, invocations, fake_home, _log_temp = _run_prefetch_to_menu(
        tmp_path,
        supports_failure_state_dir=True,
        check_rc=check_rc,
        publish_rc=publish_rc,
    )
    assert result.returncode == expected_rc, result.stdout + result.stderr
    assert events == expected_events
    assert len(invocations) == expected_invocations
    if expected_rc == 2:
        assert (fake_home / "cronjob_failed_run.log").exists()
        assert not (fake_home / "cronjob_previous_run.log").exists()
    else:
        assert (fake_home / "cronjob_previous_run.log").exists()
        assert not (fake_home / "cronjob_failed_run.log").exists()
    if log_marker is not None:
        assert log_marker in result.stdout


def test_sync_prefetch_missing_neurocommand_script_continues_to_menu_and_fails(
    tmp_path: Path,
) -> None:
    result, events, invocations, fake_home, _log_temp = _run_prefetch_to_menu(
        tmp_path,
        create_neurocommand_script=False,
    )
    assert result.returncode == 2, result.stdout + result.stderr
    assert invocations == []
    assert events == ["menu_step_reached:/cvmfs/neurodesk.ardc.edu.au/neurocommand"]
    assert "[ERROR]" in result.stdout
    assert (fake_home / "cronjob_failed_run.log").exists()


def _load_reconcile_parse_log(monkeypatch: pytest.MonkeyPatch):
    """Import parse_log from reconcile_module_files without requiring a neurocommand checkout."""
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
        "_test_reconcile_module_files", RECONCILE_MODULE_FILES
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, module.__name__, module)
    spec.loader.exec_module(module)
    return module.parse_log


def test_fetch_catalog_log_temp_is_parsed_cleanly_by_parse_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payloads = {
        "https://catalog.example/domains.json": {
            "domains": {
                "neuroimaging": {},
                "microscopy": {},
            }
        },
        "https://catalog.example/neuroimaging/apps.json": {
            "fsl": {
                "apps": {
                    "fsl 6.0.7.23": {"version": "20261028"},
                    "fsleyes-fsl 6.0.7.23": {"version": "20261028"},
                },
                "categories": ["functional imaging", "structural imaging"],
            },
            "aidamri_arm64": {
                "apps": {"aidamri_arm64 3.1.0": {"version": "20261118"}},
                "categories": ["diffusion imaging"],
            },
            "itk-snap": {
                "apps": {"itk-snap 4.2.0": {"version": "20261101"}},
                "categories": ["visualization"],
            },
        },
        "https://catalog.example/microscopy/apps.json": {
            "nextpyp": {
                "apps": {"nextpyp 0.7.3": {"version": "20261118"}},
                "categories": ["cryo EM"],
            },
            "itk-snap": {
                "apps": {"itk-snap 4.2.0": {"version": "20261101"}},
                "categories": ["visualization"],
            },
        },
    }
    monkeypatch.setattr(
        fetch_catalog, "_fetch_json", lambda url, timeout=30: payloads[url]
    )

    catalog_out = tmp_path / "catalog.json"
    log_out = tmp_path / "log.txt"
    fetch_catalog.write_catalog_and_log("https://catalog.example", catalog_out, log_out)

    parse_log = _load_reconcile_parse_log(monkeypatch)
    entries = parse_log(log_out)
    parsed = {
        entry.image: (entry.tool, entry.version, entry.builddate, entry.categories)
        for entry in entries
    }
    assert parsed == {
        "fsl_6.0.7.23_20261028": (
            "fsl",
            "6.0.7.23",
            "20261028",
            ("functional_imaging", "structural_imaging"),
        ),
        "aidamri_arm64_3.1.0_20261118": (
            "aidamri_arm64",
            "3.1.0",
            "20261118",
            ("diffusion_imaging",),
        ),
        "itk-snap_4.2.0_20261101": (
            "itk-snap",
            "4.2.0",
            "20261101",
            ("visualization",),
        ),
        "nextpyp_0.7.3_20261118": (
            "nextpyp",
            "0.7.3",
            "20261118",
            ("cryo_EM",),
        ),
    }
