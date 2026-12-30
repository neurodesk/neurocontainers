"""Patch upstream SCT source tree for native Linux aarch64 installation."""

import argparse
import re
from pathlib import Path

# Replaced by conda-forge packages on Linux aarch64:
# - PyQt5-Qt5==5.15.2 has no aarch64 wheel/sdist on PyPI -> pyqt=5.15.11
# - onnxruntime==1.21.1 aborts with DefaultLogger/cpuinfo crash when Linux ARM64
#   CPU sysfs lists are absent (fixed in upstream PR #28230) -> onnxruntime=1.29.0=*_cpu
CONDA_PROVIDED_PACKAGES = frozenset({"pyqt5", "pyqt5-qt5", "pyqt5-sip", "onnxruntime"})


def _normalize_pkg_name(line: str) -> str | None:
    stripped = line.split("#", 1)[0].strip()
    if not stripped or stripped.startswith("-"):
        return None
    name = re.split(r"[=<>!;~\[\s]", stripped, maxsplit=1)[0]
    return name.lower().replace("_", "-") if name else None


def _read_pinned_versions(path: Path, packages: frozenset[str]) -> dict[str, str]:
    pins: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.split("#", 1)[0].strip()
        if "==" not in stripped:
            continue
        raw_name, version = stripped.split("==", 1)
        pkg = raw_name.strip().lower().replace("_", "-")
        if pkg in packages:
            pins[pkg] = version.strip()
    missing = packages - pins.keys()
    if missing:
        raise RuntimeError(f"Expected exact pins {sorted(packages)} in {path}, missing {sorted(missing)}")
    return pins


def patch_install_sct(path: Path, conda_pins: dict[str, str]) -> None:
    text = path.read_text(encoding="utf-8")

    # Use the staged aarch64 Miniforge installer instead of downloading x86_64.
    miniforge_pattern = re.compile(
        r'download\s+"\$TMP_DIR/"miniforge\.sh\s+https://github\.com/conda-forge/miniforge/releases/download/[^\s]+/Miniforge3-Linux-x86_64\.sh'
    )
    updated, count = miniforge_pattern.subn(
        'cp "${MINIFORGE_INSTALLER:?MINIFORGE_INSTALLER must be set}" "$TMP_DIR/miniforge.sh"',
        text,
    )
    if count != 1:
        # Handle SCT >= 7.4 style MINIFORGE_ARTIFACT variable as well.
        artifact_pattern = re.compile(r'MINIFORGE_ARTIFACT="Miniforge3-Linux-x86_64\.sh"')
        updated, count = artifact_pattern.subn(
            'MINIFORGE_ARTIFACT="Miniforge3-Linux-aarch64.sh"',
            text,
        )
        if count != 1:
            raise RuntimeError(f"Expected 1 Linux Miniforge download entry in {path}, found {count}")
        download_pattern = re.compile(
            r'download "\$TMP_DIR/miniforge\.sh" "\$\{MINIFORGE_DEPOT_BASE_URL\}/\$\{MINIFORGE_ARTIFACT\}"'
        )
        updated, dl_count = download_pattern.subn(
            'cp "${MINIFORGE_INSTALLER:?MINIFORGE_INSTALLER must be set}" "$TMP_DIR/miniforge.sh"',
            updated,
        )
        if dl_count != 1:
            raise RuntimeError(f"Expected 1 Miniforge download call in {path}, found {dl_count}")

    # Install PyQt5 and CPU onnxruntime (>=1.29, with cpuinfo/DefaultLogger fix)
    # from conda-forge on Linux aarch64. Pin shared Python dependencies (notably
    # numpy) to match requirements-freeze.txt so conda does not install NumPy 2.x
    # and leave stale numpy/_core extensions behind when pip pins numpy==1.26.4.
    conda_specs = (
        f'pyqt=5.15.11 numpy={conda_pins["numpy"]} '
        f'protobuf={conda_pins["protobuf"]} '
        f'python-flatbuffers={conda_pins["flatbuffers"]} '
        '"onnxruntime=1.29.0=*_cpu"'
    )
    conda_create_pattern = re.compile(
        r'(python/bin/conda create -y -p "\$SCT_DIR/\$PYTHON_DIR/envs/venv_sct" -c conda-forge python=3\.\d+ libstdcxx-ng libffi xorg-libxinerama)(?!\s+pyqt=)'
    )
    updated, conda_count = conda_create_pattern.subn(
        rf"\1 {conda_specs}",
        updated,
    )
    if conda_count != 1:
        raise RuntimeError(f"Expected 1 Linux conda create command in {path}, found {conda_count}")

    # Upstream's `--ignore-installed certifi` passes pip's boolean `-I` flag
    # globally, causing pip to ignore the conda-forge onnxruntime 1.29.0 and
    # overwrite it with PyPI onnxruntime 1.23.2 (via ivadomed). certifi is
    # already pinned in requirements-freeze.txt and absent from the fresh env.
    pip_ignore_pattern = re.compile(
        r'(pip install -r "\$REQUIREMENTS_FILE") --ignore-installed certifi'
    )
    updated, pip_count = pip_ignore_pattern.subn(r"\1", updated)
    if pip_count != 1:
        raise RuntimeError(f"Expected 1 pip --ignore-installed call in {path}, found {pip_count}")

    path.write_text(updated, encoding="utf-8")


def patch_requirements_freeze(path: Path) -> None:
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    kept: list[str] = []
    removed: set[str] = set()
    for line in lines:
        pkg = _normalize_pkg_name(line)
        if pkg in CONDA_PROVIDED_PACKAGES:
            removed.add(pkg)
            continue
        kept.append(line)
    missing = CONDA_PROVIDED_PACKAGES - removed
    if missing:
        raise RuntimeError(
            f"Expected pins {sorted(CONDA_PROVIDED_PACKAGES)} in {path}, missing {sorted(missing)}"
        )
    path.write_text("".join(kept), encoding="utf-8")


def patch_check_dependencies(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    target = 'gpu_torch_installed = ("+cpu" not in __torch_version__) and not sys.platform.startswith(\'darwin\')'
    replacement = (
        'gpu_torch_installed = (torch.version.cuda is not None) '
        'and ("+cpu" not in __torch_version__) and not sys.platform.startswith(\'darwin\')'
    )
    if target not in text:
        raise RuntimeError(f"Expected gpu_torch_installed check in {path}")
    text = text.replace(target, replacement, 1)

    propseg_target = (
        "    if sys.platform.startswith('win32'):\n"
        '        print_line("Skipping PropSeg compatibility check ")'
    )
    propseg_replacement = (
        "    if sys.platform.startswith('win32') or platform.machine() in ('aarch64', 'arm64'):\n"
        '        print_line("Skipping PropSeg compatibility check ")'
    )
    if propseg_target not in text:
        raise RuntimeError(f"Expected PropSeg compatibility check in {path}")
    text = text.replace(propseg_target, propseg_replacement, 1)

    path.write_text(text, encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sct_dir", type=Path)
    args = parser.parse_args()
    requirements_freeze = args.sct_dir / "requirements-freeze.txt"
    conda_pins = _read_pinned_versions(
        requirements_freeze,
        frozenset({"numpy", "protobuf", "flatbuffers"}),
    )
    patch_install_sct(args.sct_dir / "install_sct", conda_pins)
    patch_requirements_freeze(requirements_freeze)
    patch_check_dependencies(args.sct_dir / "spinalcordtoolbox/scripts/sct_check_dependencies.py")
    print(f"Patched SCT source tree for aarch64 in {args.sct_dir}")


if __name__ == "__main__":
    main()
