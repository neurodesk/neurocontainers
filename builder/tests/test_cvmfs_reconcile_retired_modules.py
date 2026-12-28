"""Tests for pruning retired CVMFS module files in reconcile_module_files.py."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import subprocess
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

    def write_artifact(path, data):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    fake_renderer.write_artifact = write_artifact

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


def test_replaces_retired_modules_with_hidden_notices_while_preserving_active(tmp_path):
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

    # Only explicit requests for retired versions should hit notices.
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
    for old in [broken_can, broken_pub, stale_can, stale_pub]:
        version = old.name.removesuffix(".lua")
        message = old.parent / f".retired-{version}"
        assert "apptainer pull docker://vnmd/" in message.read_text()
        assert (
            f"/.retired-{version} {version}" in (old.parent / ".modulerc").read_text()
        )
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


def test_backfill_without_commands_and_reactivation(tmp_path):
    image = "gouhfi_0.0.1_20260527"
    old = _make_container(tmp_path, image, with_simg=False)
    (old / "commands.txt").write_text("")
    active = "gouhfi_2.0.1_20261201"
    _make_container(tmp_path, active)
    rmf.apply_changes(rmf.plan_retired_module_cleanup(tmp_path, {active}))
    for base in ["containers/modules", "neurodesk-modules/other"]:
        directory = tmp_path / base / "gouhfi"
        text = (directory / ".retired-0.0.1").read_text()
        assert "no command wrappers" in text
        assert "apptainer pull docker://vnmd/gouhfi_0.0.1:20260527" in text
    assert rmf.referenced_containers(tmp_path) == {}
    rmf.apply_changes(rmf.plan_retired_module_cleanup(tmp_path, {active, image}))
    assert not list(tmp_path.rglob(".retired-*"))
    assert not list(tmp_path.rglob(".modulerc"))


def test_site_aliases_and_active_rebuild_are_preserved(tmp_path):
    _make_container(tmp_path, "demo_1.0_20230101", with_simg=False)
    _make_container(tmp_path, "demo_2.0_20230101", with_simg=False)
    rc = tmp_path / "containers/modules/demo/.modulerc"
    rc.parent.mkdir(parents=True)
    rc.write_text("#%Module1.0\nmodule-version demo/1.0 default\n")
    changes = rmf.plan_retired_module_cleanup(tmp_path, {"demo_1.0_20250101"})
    assert all(c.path.parent != rc.parent for c in changes)
    assert not any("demo_1.0" in c.content for c in changes)


def test_module_load_fails_with_download_and_default_still_works(tmp_path):
    init = Path("/usr/share/lmod/lmod/init/bash")
    if not init.exists():
        pytest.skip("Lmod is not installed")
    _make_container(tmp_path, "demo_9.0_20240101", with_simg=False)
    _make_container(tmp_path, "demo_9.0_20240202", with_simg=False)
    modules = tmp_path / "containers/modules"
    (modules / "demo").mkdir(parents=True)
    (modules / "demo/1.0.lua").write_text('setenv("DEMO", "active")\n')
    rmf.apply_changes(rmf.plan_retired_module_cleanup(tmp_path, {"demo_1.0_20250101"}))
    result = subprocess.run(
        [
            "bash",
            "-c",
            """
        source "$1"
        export MODULEPATH="$2"
        module -t avail 2>&1 || exit 1
        if module load demo/9.0; then exit 2; fi
        module load demo && test "$DEMO" = active
        """,
            "test",
            init,
            modules,
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert "demo/9.0" not in result.stdout
    assert "apptainer pull docker://vnmd/demo_9.0:20240202" in result.stderr


def test_retired_sif_download_is_not_a_local_reference(tmp_path):
    image = "aslprep_0.7.2_20240917"
    _make_container(tmp_path, image, with_simg=False)
    rmf.apply_changes(
        rmf.plan_retired_module_cleanup(tmp_path, {"aslprep_0.7.3_20250101"})
    )
    module = tmp_path / "containers/modules/aslprep/.retired-0.7.2"
    assert f"/{image}.simg" in module.read_text()
    assert rmf.referenced_containers(tmp_path) == {}

    # A customized file may reference a real local image even with the same
    # marker and filename. Only an exact generated notice can be ignored.
    module.write_text(module.read_text() + _tcl_module(image))
    assert rmf.referenced_containers(tmp_path) == {image: (module,)}
