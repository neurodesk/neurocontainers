"""Tests for pruning retired CVMFS module files in reconcile_module_files.py."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import sys
import types

import pytest


ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = ROOT / "cvmfs" / "reconcile_module_files.py"


def _load_reconcile_module():
    """Load reconcile_module_files without requiring a local neurocommand checkout."""
    fake_renderer = types.ModuleType("artifact_renderer")
    fake_renderer.ContainerSpec = object
    fake_renderer.read_container_inventory = lambda *a, **kw: None
    fake_renderer.render_module = lambda *a, **kw: b""
    fake_renderer.managed_module_content = lambda *a, **kw: None
    fake_renderer.write_artifact = lambda path, data: path.write_bytes(data)

    prev = sys.modules.get("artifact_renderer")
    sys.modules["artifact_renderer"] = fake_renderer
    try:
        spec = importlib.util.spec_from_file_location(
            "reconcile_module_files_under_test", SCRIPT_PATH
        )
        module = importlib.util.module_from_spec(spec)
        assert spec.loader is not None
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        return module
    finally:
        if prev is None:
            sys.modules.pop("artifact_renderer", None)
        else:
            sys.modules["artifact_renderer"] = prev


rmf = _load_reconcile_module()


def _make_container(repo_root: Path, name: str, *, with_simg: bool = True) -> Path:
    cdir = repo_root / "containers" / name
    cdir.mkdir(parents=True, exist_ok=True)
    (cdir / "commands.txt").write_text("demo\n")
    if with_simg:
        (cdir / f"{name}.simg").mkdir(exist_ok=True)
    return cdir


def _lua_module(image: str) -> str:
    return (
        "-- -*- lua -*-\n"
        "-- neurodesk-artifact-v2\n"
        f"-- neurodesk-image {image}.simg\n"
        f'whatis("{image}.simg")\n'
        f'local container_dir = pathJoin(root, "{image}")\n'
    )


def _tcl_module(image: str) -> str:
    return (
        "#%Module####\n"
        f"module-whatis  {image}.simg\n"
        f"prepend-path PATH /cvmfs/neurodesk.ardc.edu.au/containers/{image}\n"
    )


def test_prunes_retired_modules_and_empty_tool_dirs_while_preserving_active(tmp_path):
    repo_root = tmp_path / "cvmfs"
    _make_container(repo_root, "afni_26.3.18_20261222", with_simg=True)
    _make_container(repo_root, "afni_22.1.14_20220713", with_simg=False)
    _make_container(repo_root, "uhcfire_1.0.0_20261103", with_simg=True)

    # Active module
    active_can = repo_root / "containers/modules/afni/26.3.18.lua"
    active_pub = repo_root / "neurodesk-modules/functional_imaging/afni/26.3.18.lua"
    # Broken retired module (no .simg)
    broken_can = repo_root / "containers/modules/afni/22.1.14"
    broken_pub = repo_root / "neurodesk-modules/functional_imaging/afni/22.1.14"
    # Stale retired module still pinning .simg (sole version of uhcfire)
    stale_can = repo_root / "containers/modules/uhcfire/1.0.0.lua"
    stale_pub = repo_root / "neurodesk-modules/image_reconstruction/uhcfire/1.0.0.lua"

    for path, content in (
        (active_can, _lua_module("afni_26.3.18_20261222")),
        (active_pub, _lua_module("afni_26.3.18_20261222")),
        (broken_can, _tcl_module("afni_22.1.14_20220713")),
        (broken_pub, _tcl_module("afni_22.1.14_20220713")),
        (stale_can, _lua_module("uhcfire_1.0.0_20261103")),
        (stale_pub, _lua_module("uhcfire_1.0.0_20261103")),
    ):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)

    keep_file = tmp_path / "keep.txt"
    keep_file.write_text("afni_26.3.18_20261222\n")

    # --check exits 1 without modifying files
    rc = rmf.main(
        [
            "--repo-root",
            str(repo_root),
            "--prune-retired",
            "--keep-images-file",
            str(keep_file),
            "--check",
        ]
    )
    assert rc == 1
    assert broken_can.exists() and stale_can.exists()

    # Apply prunes retired modules and empty uhcfire dirs, keeps afni 26.3.18
    rc = rmf.main(
        [
            "--repo-root",
            str(repo_root),
            "--prune-retired",
            "--keep-images-file",
            str(keep_file),
        ]
    )
    assert rc == 0
    assert active_can.exists() and active_pub.exists()
    assert not broken_can.exists() and not broken_pub.exists()
    assert not stale_can.exists() and not stale_pub.exists()
    assert not (repo_root / "containers/modules/uhcfire").exists()
    assert not (repo_root / "neurodesk-modules/image_reconstruction/uhcfire").exists()
    # Category root itself is never deleted
    assert (repo_root / "neurodesk-modules/image_reconstruction").is_dir()

    # Second --check is clean and referenced_containers no longer pins uhcfire/afni 22.1.14
    assert (
        rmf.main(
            [
                "--repo-root",
                str(repo_root),
                "--prune-retired",
                "--keep-images-file",
                str(keep_file),
                "--check",
            ]
        )
        == 0
    )
    refs = rmf.referenced_containers(repo_root)
    assert set(refs) == {"afni_26.3.18_20261222"}


def test_preserves_active_tool_version_bundles_failed_tools_and_custom_modules(
    tmp_path,
):
    repo_root = tmp_path / "cvmfs"
    _make_container(repo_root, "matlab_2022a_20231207")
    _make_container(repo_root, "matlab_2022a_20261218")
    _make_container(repo_root, "fsl_6.0.5_20220101")
    _make_container(repo_root, "bidscoin_4.6.2_20260101")

    # Legacy Tcl module for an active (tool, version) still pointing at older builddate
    legacy_active_tcl = repo_root / "containers/modules/matlab/2022a"
    # Bundle module referencing a retired container
    bundle_mod = repo_root / "neurodesk-modules/bids_apps/bidstools/2026.10.lua"
    # Module for a tool whose newer build failed
    failed_mod = repo_root / "containers/modules/fsl/6.0.5.lua"
    # Hand-written site module with no Neurodesk container references
    custom_mod = repo_root / "neurodesk-modules/site/custom/1.0.lua"

    for path, content in (
        (legacy_active_tcl, _tcl_module("matlab_2022a_20231207")),
        (
            bundle_mod,
            "-- neurodesk-bundle-v1\n" + _lua_module("bidscoin_4.6.2_20260101"),
        ),
        (failed_mod, _lua_module("fsl_6.0.5_20220101")),
        (custom_mod, '-- -*- lua -*-\nprepend_path("PATH", "/opt/site/bin")\n'),
    ):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)

    changes = rmf.plan_retired_module_cleanup(
        repo_root,
        keep_images={"matlab_2022a_20261218"},
        failed_tools={"fsl"},
    )
    assert changes == []


def test_refuses_empty_keep_images_set(tmp_path):
    repo_root = tmp_path / "cvmfs"
    keep_file = tmp_path / "empty.txt"
    keep_file.write_text("\n")

    with pytest.raises(ValueError, match="empty keep-images"):
        rmf.plan_retired_module_cleanup(repo_root, set())

    rc = rmf.main(
        [
            "--repo-root",
            str(repo_root),
            "--prune-retired",
            "--keep-images-file",
            str(keep_file),
        ]
    )
    assert rc == 2


def test_sync_script_prunes_retired_modules_before_scanning_references():
    script = (ROOT / "cvmfs" / "sync_containers_to_cvmfs.sh").read_text()
    prune_pos = script.index("--prune-retired")
    ref_pos = script.index("--referenced-containers")
    assert prune_pos < ref_pos
    assert "--keep-images-file" in script
    assert "--failed-tools-file" in script
