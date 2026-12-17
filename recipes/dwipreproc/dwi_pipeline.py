"""Core DWI preprocessing pipeline for OpenRecon and standalone NIfTI execution.

Implements the MRtrix3 + FSL + ANTs preprocessing workflow:
- Dynamic magnitude-only or complex (magnitude + phase) MP-PCA denoising
- Gibbs ringing removal (mrdegibbs)
- Susceptibility-induced distortion correction (FSL topup)
- Eddy current & motion correction (FSL eddy_cpu) + eddy_quad QC + mask
- N4 bias-field correction (MRtrix3 dwibiascorrect ants)
- Brain mask refinement and median b=0 extraction
- Diffusion tensor fitting and metrics (FA, MD/ADC, FA-modulated DEC)
- Single-shell single-tissue CSD response and FOD estimation
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

import nibabel as nib
import numpy as np

LOGGER = logging.getLogger("dwipreproc.pipeline")

REFERENCE_AP_PE_ROW = "0 1 0 0.050"
REFERENCE_PA_PE_ROW = "0 -1 0 0.050"
DEFAULT_B0_CNF = Path(__file__).resolve().parent / "b02b0_1.cnf"
VALID_STOPS = (None, "denoise", "topup", "eddy", "bias", "mask", "dti")
B0_THRESHOLD = 50.0


@dataclass(frozen=True)
class PipelineConfig:
    """Configuration for a single DWI preprocessing run."""

    dmri_path: Path
    bval_path: Path
    bvec_path: Path
    out_dir: Path
    rgpm_path: Path | None = None
    rgpm_bval_path: Path | None = None
    rgpm_bvec_path: Path | None = None
    dmri_ph_path: Path | None = None
    rgpm_ph_path: Path | None = None
    b0_cnf_path: Path = DEFAULT_B0_CNF
    pe_profile: str = "reference"
    pe_mode: str = "auto"  # "auto", "dual", or "single"
    ap_pe_row: str | None = None
    pa_pe_row: str | None = None
    threads: int = 4
    eddy_seed: int | None = 1
    stop_after: str | None = None
    run_qc: bool = True
    run_csd: bool = True


@dataclass
class PipelineResult:
    """Outputs and provenance from a completed pipeline run."""

    denoising_mode: str
    pe_profile: str
    ap_pe_row: str
    pa_pe_row: str | None
    threads: int
    eddy_seed: int | None
    out_dir: Path
    pe_mode: str = "dual"  # "dual" or "single"
    topup_applied: bool = True
    artifacts: dict[str, Path] = field(default_factory=dict)
    stage_timings: dict[str, float] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)


def cpu_budget(max_threads: int | None = None) -> int:
    """Respect CPU affinity and cgroup v2 CPU quota."""
    available = os.cpu_count() or 1
    if hasattr(os, "sched_getaffinity"):
        try:
            available = min(available, len(os.sched_getaffinity(0)))
        except OSError:
            pass
    try:
        quota, period = Path("/sys/fs/cgroup/cpu.max").read_text().split()
        if quota != "max":
            available = min(available, max(1, int(quota) // int(period)))
    except (OSError, ValueError, ZeroDivisionError):
        pass
    limit = available if max_threads is None else min(available, max(1, int(max_threads)))
    return max(1, limit)


def subprocess_env(work_dir: Path, threads: int) -> dict[str, str]:
    """Build an isolated, non-/home runtime environment for MRtrix3/FSL/ANTs."""
    runtime_dir = work_dir / "_runtime"
    tmp_dir = runtime_dir / "tmp"
    home_dir = runtime_dir / "home"
    mpl_dir = runtime_dir / "mpl"
    mrtrix_tmp = runtime_dir / "mrtrix_tmp"
    for directory in (tmp_dir, home_dir, mpl_dir, mrtrix_tmp):
        directory.mkdir(parents=True, exist_ok=True)

    env = os.environ.copy()
    path_entries: list[str] = []
    for candidate in (
        "/opt/mrtrix3/bin",
        "/opt/ants/bin",
        "/opt/fsl/share/fsl/bin",
        "/opt/fsl/bin",
    ):
        if Path(candidate).is_dir():
            path_entries.append(candidate)
    existing_path = env.get("PATH", "")
    if existing_path:
        path_entries.append(existing_path)

    env.update(
        {
            "HOME": str(home_dir),
            "TMPDIR": str(tmp_dir),
            "MPLCONFIGDIR": str(mpl_dir),
            "MPLBACKEND": "Agg",
            "MRTRIX_TMPFILE_DIR": str(mrtrix_tmp),
            "MRTRIX_NTHREADS": str(threads),
            "OMP_NUM_THREADS": str(threads),
            "ITK_GLOBAL_DEFAULT_NUMBER_OF_THREADS": str(threads),
            "OPENBLAS_NUM_THREADS": "1",
            "MKL_NUM_THREADS": "1",
            "NUMEXPR_NUM_THREADS": "1",
            "FSLOUTPUTTYPE": "NIFTI_GZ",
            "FSLMULTIFILEQUIT": "TRUE",
            "PYTHONNOUSERSITE": "1",
            "PATH": ":".join(path_entries),
        }
    )
    if Path("/opt/fsl").is_dir() and not env.get("FSLDIR"):
        env["FSLDIR"] = "/opt/fsl"
    if Path("/opt/ants/bin").is_dir() and not env.get("ANTSPATH"):
        env["ANTSPATH"] = "/opt/ants/bin/"
    # Avoid leaking FSL Conda LD_LIBRARY_PATH to unrelated binaries.
    env.pop("LD_LIBRARY_PATH", None)
    return env


def _run_cmd(
    cmd: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    log_dir: Path,
    stage: str,
) -> None:
    """Execute a subprocess with checked exit status and per-stage logs."""
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / f"{stage}.log"
    LOGGER.info("[%s] Running: %s", stage, " ".join(cmd))
    proc = subprocess.run(
        cmd,
        cwd=str(cwd),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        check=False,
    )
    with log_path.open("a", encoding="utf-8") as handle:
        handle.write(f"$ {' '.join(cmd)}\n")
        handle.write(proc.stdout or "")
        handle.write(f"\n[exit={proc.returncode}]\n\n")
    if proc.returncode != 0:
        tail = "\n".join((proc.stdout or "").splitlines()[-30:])
        raise RuntimeError(
            f"Stage '{stage}' failed (exit {proc.returncode}): {' '.join(cmd)}\n{tail}"
        )


def _require_files(*paths: Path, stage: str) -> None:
    missing = [str(path) for path in paths if not path.is_file() or path.stat().st_size == 0]
    if missing:
        raise RuntimeError(f"Stage '{stage}' did not produce required outputs: {missing}")


def _load_bvals(path: Path) -> np.ndarray:
    vals = np.loadtxt(str(path), dtype=float)
    vals = np.atleast_1d(vals).reshape(-1)
    if not np.isfinite(vals).all():
        raise ValueError(f"Non-finite b-values in {path}")
    return vals


def _load_bvecs(path: Path) -> np.ndarray:
    vecs = np.loadtxt(str(path), dtype=float)
    if vecs.ndim == 1:
        if vecs.size != 3:
            raise ValueError(f"Invalid 1D bvec shape {vecs.shape} in {path}")
        vecs = vecs.reshape(3, 1)
    if vecs.shape[0] != 3 and vecs.shape[1] == 3:
        vecs = vecs.T
    if vecs.shape[0] != 3:
        raise ValueError(f"Expected 3xN bvecs in {path}, got {vecs.shape}")
    if not np.isfinite(vecs).all():
        raise ValueError(f"Non-finite b-vectors in {path}")
    return vecs


def _check_nifti_4d(path: Path, label: str) -> tuple[tuple[int, int, int, int], np.ndarray]:
    if not path.is_file():
        raise FileNotFoundError(f"Missing {label} NIfTI file: {path}")
    img = nib.load(str(path))
    shape = img.shape
    if len(shape) != 4:
        raise ValueError(f"{label} must be a 4D NIfTI volume, got shape {shape}")
    data = np.asarray(img.dataobj)
    if not np.isfinite(data).all():
        raise ValueError(f"{label} contains non-finite voxels")
    return (int(shape[0]), int(shape[1]), int(shape[2]), int(shape[3])), np.asarray(
        img.affine, dtype=float
    )


def _check_geometry_match(
    shape_a: tuple[int, ...],
    affine_a: np.ndarray,
    shape_b: tuple[int, ...],
    affine_b: np.ndarray,
    label_a: str,
    label_b: str,
    *,
    check_volumes: bool,
    atol_mm: float = 0.01,
) -> None:
    if shape_a[:3] != shape_b[:3]:
        raise ValueError(
            f"Spatial shape mismatch between {label_a} {shape_a[:3]} and {label_b} {shape_b[:3]}"
        )
    if check_volumes and shape_a[3] != shape_b[3]:
        raise ValueError(
            f"Volume count mismatch between {label_a} ({shape_a[3]}) and {label_b} ({shape_b[3]})"
        )
    if not np.allclose(affine_a, affine_b, atol=atol_mm, rtol=0):
        max_diff = float(np.max(np.abs(affine_a - affine_b)))
        raise ValueError(
            f"Affine mismatch between {label_a} and {label_b} (max abs diff {max_diff:.5f} mm)"
        )


def _check_dti_rank(bvals: np.ndarray, bvecs: np.ndarray) -> None:
    dw_mask = bvals > B0_THRESHOLD
    if int(np.count_nonzero(dw_mask)) < 6:
        raise ValueError("AP DWI requires at least 6 diffusion-weighted volumes for tensor fitting")
    g = bvecs[:, dw_mask].T
    norms = np.linalg.norm(g, axis=1, keepdims=True)
    if np.any(norms < 1e-3):
        raise ValueError("Diffusion-weighted AP volumes contain zero gradient directions")
    g = g / norms
    design = np.column_stack(
        [
            g[:, 0] ** 2,
            g[:, 1] ** 2,
            g[:, 2] ** 2,
            2.0 * g[:, 0] * g[:, 1],
            2.0 * g[:, 0] * g[:, 2],
            2.0 * g[:, 1] * g[:, 2],
        ]
    )
    rank = int(np.linalg.matrix_rank(design))
    if rank < 6:
        raise ValueError(f"AP gradient table is rank-deficient for DTI fitting (rank={rank} < 6)")


def _resolve_eddy_command(env: dict[str, str]) -> list[str]:
    path = env.get("PATH", "")
    eddy_cpu = shutil.which("eddy_cpu", path=path)
    if eddy_cpu:
        return [eddy_cpu, "diffusion"]
    eddy = shutil.which("eddy", path=path)
    if eddy:
        return [eddy, "diffusion"]
    raise RuntimeError("Neither eddy_cpu nor eddy was found on PATH")


def _resolve_pe_rows(config: PipelineConfig, use_pa: bool) -> tuple[str, str | None]:
    if config.pe_profile == "reference":
        ap_row = config.ap_pe_row or REFERENCE_AP_PE_ROW
        pa_row = (config.pa_pe_row or REFERENCE_PA_PE_ROW) if use_pa else None
        return ap_row, pa_row
    if config.pe_profile == "metadata":
        if not config.ap_pe_row:
            raise ValueError("pe_profile='metadata' requires explicit ap_pe_row")
        if use_pa and not config.pa_pe_row:
            raise ValueError("pe_profile='metadata' requires explicit pa_pe_row")
        return config.ap_pe_row, (config.pa_pe_row if use_pa else None)
    raise ValueError(f"Unsupported pe_profile: {config.pe_profile!r}")


def _validate_inputs(config: PipelineConfig) -> tuple[bool, bool, np.ndarray, np.ndarray | None]:
    if config.stop_after not in VALID_STOPS:
        raise ValueError(f"Unsupported stop_after={config.stop_after!r}; expected one of {VALID_STOPS}")

    pe_mode_req = (config.pe_mode or "auto").strip().lower()
    if pe_mode_req not in ("auto", "dual", "single"):
        raise ValueError(f"Unsupported pe_mode={config.pe_mode!r}; expected 'auto', 'dual', or 'single'")

    has_ap_ph = config.dmri_ph_path is not None
    has_pa_ph = config.rgpm_ph_path is not None
    use_pa = config.rgpm_path is not None and pe_mode_req != "single"

    if not use_pa:
        if pe_mode_req == "dual" and config.stop_after != "denoise":
            raise ValueError(
                "Reverse phase-encoding acquisition (-rgpm) is required when pe_mode='dual'. "
                "Use pe_mode='auto' or 'single' for single-PE fallback without TOPUP."
            )
        if config.rgpm_path is None and has_pa_ph:
            raise ValueError("Received reverse-PE phase (-rgpm_ph) without reverse-PE magnitude (-rgpm)")
        use_phase = has_ap_ph
    else:
        if has_ap_ph != has_pa_ph:
            raise ValueError(
                "Incomplete phase input: complex denoising requires phase data for both "
                "AP (-dmri_ph) and reverse-PE (-rgpm_ph) acquisitions."
            )
        use_phase = has_ap_ph and has_pa_ph

    ap_shape, ap_aff = _check_nifti_4d(config.dmri_path, "AP magnitude")
    ap_bvals = _load_bvals(config.bval_path)
    ap_bvecs = _load_bvecs(config.bvec_path)
    if ap_bvals.size != ap_shape[3] or ap_bvecs.shape[1] != ap_shape[3]:
        raise ValueError(
            f"AP gradient count mismatch: NIfTI has {ap_shape[3]} vols, "
            f"bvals={ap_bvals.size}, bvecs={ap_bvecs.shape[1]}"
        )
    if int(np.count_nonzero(ap_bvals <= B0_THRESHOLD)) == 0:
        raise ValueError("AP DWI must contain at least one b=0 volume")
    if config.stop_after in (None,):
        _check_dti_rank(ap_bvals, ap_bvecs)

    if has_ap_ph:
        assert config.dmri_ph_path is not None
        ap_ph_shape, ap_ph_aff = _check_nifti_4d(config.dmri_ph_path, "AP phase")
        _check_geometry_match(
            ap_shape, ap_aff, ap_ph_shape, ap_ph_aff, "AP magnitude", "AP phase", check_volumes=True
        )

    pa_bvals: np.ndarray | None = None
    if use_pa:
        assert config.rgpm_path is not None
        if config.rgpm_bval_path is None or config.rgpm_bvec_path is None:
            raise ValueError("Reverse-PE acquisition requires matching bval and bvec files")
        pa_shape, pa_aff = _check_nifti_4d(config.rgpm_path, "PA magnitude")
        _check_geometry_match(
            ap_shape, ap_aff, pa_shape, pa_aff, "AP magnitude", "PA magnitude", check_volumes=False
        )
        pa_bvals = _load_bvals(config.rgpm_bval_path)
        pa_bvecs = _load_bvecs(config.rgpm_bvec_path)
        if pa_bvals.size != pa_shape[3] or pa_bvecs.shape[1] != pa_shape[3]:
            raise ValueError(
                f"PA gradient count mismatch: NIfTI has {pa_shape[3]} vols, "
                f"bvals={pa_bvals.size}, bvecs={pa_bvecs.shape[1]}"
            )
        if int(np.count_nonzero(pa_bvals <= B0_THRESHOLD)) == 0:
            raise ValueError("PA reverse-PE acquisition must contain at least one b=0 volume")
        if has_pa_ph:
            assert config.rgpm_ph_path is not None
            pa_ph_shape, pa_ph_aff = _check_nifti_4d(config.rgpm_ph_path, "PA phase")
            _check_geometry_match(
                pa_shape, pa_aff, pa_ph_shape, pa_ph_aff, "PA magnitude", "PA phase", check_volumes=True
            )
        if not config.b0_cnf_path.is_file():
            raise FileNotFoundError(f"TOPUP config file not found: {config.b0_cnf_path}")

    return use_phase, use_pa, ap_bvals, pa_bvals


def _count_nifti_vols(path: Path) -> int:
    img = nib.load(str(path))
    return 1 if len(img.shape) < 4 else int(img.shape[3])


def run_pipeline(
    config: PipelineConfig,
    *,
    progress: Callable[[str], None] | None = None,
) -> PipelineResult:
    """Execute the DWI preprocessing pipeline in a fresh output directory."""
    def _notify(message: str) -> None:
        LOGGER.info(message)
        if progress is not None:
            progress(message)

    use_phase, use_pa, ap_bvals, _ = _validate_inputs(config)
    ap_pe_row, pa_pe_row = _resolve_pe_rows(config, use_pa)
    threads = cpu_budget(config.threads)
    denoising_mode = "complex" if use_phase else "magnitude"
    effective_pe_mode = "dual" if use_pa else "single"
    first_b0_idx = int(np.flatnonzero(ap_bvals <= B0_THRESHOLD)[0])

    out_dir = config.out_dir.resolve()
    preproc_dir = out_dir / "preproc"
    topup_dir = preproc_dir / "topup"
    eddy_dir = preproc_dir / "eddy"
    dti_dir = out_dir / "dti"
    csd_dir = out_dir / "ssstcsd"
    log_dir = out_dir / "logs"
    preproc_dir.mkdir(parents=True, exist_ok=True)

    env = subprocess_env(out_dir, threads)
    result = PipelineResult(
        denoising_mode=denoising_mode,
        pe_profile=config.pe_profile,
        ap_pe_row=ap_pe_row,
        pa_pe_row=pa_pe_row,
        threads=threads,
        eddy_seed=config.eddy_seed,
        out_dir=out_dir,
        pe_mode=effective_pe_mode,
        topup_applied=use_pa,
    )
    if not use_pa:
        if config.rgpm_path is not None and (config.pe_mode or "").strip().lower() == "single":
            result.warnings.append("rgpm_ignored_single_pe_mode")
        result.warnings.append("topup_skipped_single_pe")

    def _stage(name: str, fn: Callable[[], None]) -> None:
        t0 = time.monotonic()
        _notify(
            f"dwipreproc stage={name} start mode={denoising_mode} "
            f"pe_mode={effective_pe_mode} threads={threads}"
        )
        fn()
        elapsed = round(time.monotonic() - t0, 3)
        result.stage_timings[name] = elapsed
        _notify(
            f"dwipreproc stage={name} done elapsed_s={elapsed:.3f} "
            f"mode={denoising_mode} pe_mode={effective_pe_mode}"
        )

    # Stage 1 & 2: Denoising (dynamic magnitude-only vs complex)
    def _denoise() -> None:
        if use_phase:
            assert config.dmri_ph_path is not None
            _run_cmd(
                [
                    "mrcalc",
                    str(config.dmri_path.resolve()),
                    str(config.dmri_ph_path.resolve()),
                    "pi",
                    "4096",
                    "-div",
                    "-mult",
                    "-polar",
                    "dwi_cx.mif",
                    "-force",
                ],
                cwd=preproc_dir,
                env=env,
                log_dir=log_dir,
                stage="denoise_ap_complex",
            )
            _run_cmd(
                [
                    "dwidenoise",
                    "dwi_cx.mif",
                    "dwi_cx_den.mif",
                    "-noise",
                    "noise_map_cx.nii.gz",
                    "-force",
                ],
                cwd=preproc_dir,
                env=env,
                log_dir=log_dir,
                stage="denoise_ap_complex",
            )
            _run_cmd(
                ["mrcalc", "dwi_cx_den.mif", "-abs", "dwi_den.mif", "-force"],
                cwd=preproc_dir,
                env=env,
                log_dir=log_dir,
                stage="denoise_ap_complex",
            )
            _require_files(
                preproc_dir / "dwi_den.mif",
                preproc_dir / "noise_map_cx.nii.gz",
                stage="denoise_ap_complex",
            )
            result.artifacts["noise_map_cx"] = preproc_dir / "noise_map_cx.nii.gz"

            if use_pa:
                assert config.rgpm_path is not None and config.rgpm_ph_path is not None
                _run_cmd(
                    [
                        "mrcalc",
                        str(config.rgpm_path.resolve()),
                        str(config.rgpm_ph_path.resolve()),
                        "pi",
                        "4096",
                        "-div",
                        "-mult",
                        "-polar",
                        "dwi_rgpm_cx.mif",
                        "-force",
                    ],
                    cwd=preproc_dir,
                    env=env,
                    log_dir=log_dir,
                    stage="denoise_pa_complex",
                )
                _run_cmd(
                    [
                        "dwidenoise",
                        "dwi_rgpm_cx.mif",
                        "dwi_den_rgpm_cx.mif",
                        "-noise",
                        "noise_map_cx_rgpm.nii.gz",
                        "-force",
                    ],
                    cwd=preproc_dir,
                    env=env,
                    log_dir=log_dir,
                    stage="denoise_pa_complex",
                )
                _run_cmd(
                    ["mrcalc", "dwi_den_rgpm_cx.mif", "-abs", "dwi_den_rgpm.mif", "-force"],
                    cwd=preproc_dir,
                    env=env,
                    log_dir=log_dir,
                    stage="denoise_pa_complex",
                )
                _require_files(
                    preproc_dir / "dwi_den_rgpm.mif",
                    preproc_dir / "noise_map_cx_rgpm.nii.gz",
                    stage="denoise_pa_complex",
                )
                result.artifacts["noise_map_cx_rgpm"] = preproc_dir / "noise_map_cx_rgpm.nii.gz"
        else:
            _run_cmd(
                [
                    "mrconvert",
                    str(config.dmri_path.resolve()),
                    "dwi.mif",
                    "-fslgrad",
                    str(config.bvec_path.resolve()),
                    str(config.bval_path.resolve()),
                    "-force",
                ],
                cwd=preproc_dir,
                env=env,
                log_dir=log_dir,
                stage="denoise_ap_magnitude",
            )
            _run_cmd(
                ["dwidenoise", "dwi.mif", "dwi_den.mif", "-force"],
                cwd=preproc_dir,
                env=env,
                log_dir=log_dir,
                stage="denoise_ap_magnitude",
            )
            _require_files(preproc_dir / "dwi_den.mif", stage="denoise_ap_magnitude")

            if use_pa:
                assert (
                    config.rgpm_path is not None
                    and config.rgpm_bvec_path is not None
                    and config.rgpm_bval_path is not None
                )
                _run_cmd(
                    [
                        "mrconvert",
                        str(config.rgpm_path.resolve()),
                        "dwi_rgpm.mif",
                        "-fslgrad",
                        str(config.rgpm_bvec_path.resolve()),
                        str(config.rgpm_bval_path.resolve()),
                        "-force",
                    ],
                    cwd=preproc_dir,
                    env=env,
                    log_dir=log_dir,
                    stage="denoise_pa_magnitude",
                )
                _run_cmd(
                    ["dwidenoise", "dwi_rgpm.mif", "dwi_den_rgpm.mif", "-force"],
                    cwd=preproc_dir,
                    env=env,
                    log_dir=log_dir,
                    stage="denoise_pa_magnitude",
                )
                _require_files(preproc_dir / "dwi_den_rgpm.mif", stage="denoise_pa_magnitude")

        result.artifacts["dwi_den"] = preproc_dir / "dwi_den.mif"
        if use_pa:
            result.artifacts["dwi_den_rgpm"] = preproc_dir / "dwi_den_rgpm.mif"

    _stage("denoise", _denoise)

    # Stage 3: Gibbs ringing removal + NIfTI export
    def _degibbs() -> None:
        _run_cmd(
            ["mrdegibbs", "dwi_den.mif", "dwi_den_unr_raw.mif", "-force"],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="degibbs_ap",
        )
        _run_cmd(
            [
                "mrconvert",
                "dwi_den_unr_raw.mif",
                "-fslgrad",
                str(config.bvec_path.resolve()),
                str(config.bval_path.resolve()),
                "dwi_den_unr.mif",
                "-force",
            ],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="degibbs_ap",
        )
        (preproc_dir / "dwi_den_unr_raw.mif").unlink(missing_ok=True)
        _run_cmd(
            ["mrconvert", "dwi_den_unr.mif", "dwi_den_unr.nii.gz", "-force"],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="degibbs_ap",
        )
        _require_files(
            preproc_dir / "dwi_den_unr.mif",
            preproc_dir / "dwi_den_unr.nii.gz",
            stage="degibbs_ap",
        )
        result.artifacts["dwi_den_unr_mif"] = preproc_dir / "dwi_den_unr.mif"
        result.artifacts["dwi_den_unr"] = preproc_dir / "dwi_den_unr.nii.gz"

        if use_pa:
            assert (
                config.rgpm_path is not None
                and config.rgpm_bvec_path is not None
                and config.rgpm_bval_path is not None
            )
            _run_cmd(
                ["mrdegibbs", "dwi_den_rgpm.mif", "dwi_den_unr_rgpm_raw.mif", "-force"],
                cwd=preproc_dir,
                env=env,
                log_dir=log_dir,
                stage="degibbs_pa",
            )
            _run_cmd(
                [
                    "mrconvert",
                    "dwi_den_unr_rgpm_raw.mif",
                    "-fslgrad",
                    str(config.rgpm_bvec_path.resolve()),
                    str(config.rgpm_bval_path.resolve()),
                    "dwi_den_unr_rgpm.mif",
                    "-force",
                ],
                cwd=preproc_dir,
                env=env,
                log_dir=log_dir,
                stage="degibbs_pa",
            )
            (preproc_dir / "dwi_den_unr_rgpm_raw.mif").unlink(missing_ok=True)
            _run_cmd(
                ["mrconvert", "dwi_den_unr_rgpm.mif", "dwi_den_unr_rgpm.nii.gz", "-force"],
                cwd=preproc_dir,
                env=env,
                log_dir=log_dir,
                stage="degibbs_pa",
            )
            _require_files(
                preproc_dir / "dwi_den_unr_rgpm.mif",
                preproc_dir / "dwi_den_unr_rgpm.nii.gz",
                stage="degibbs_pa",
            )
            result.artifacts["dwi_den_unr_rgpm_mif"] = preproc_dir / "dwi_den_unr_rgpm.mif"
            result.artifacts["dwi_den_unr_rgpm"] = preproc_dir / "dwi_den_unr_rgpm.nii.gz"

    _stage("degibbs", _degibbs)
    if config.stop_after == "denoise":
        _write_manifest(result)
        return result

    # Stage 4 & 5: TOPUP (dual-PE only; skipped cleanly in single-PE fallback)
    if use_pa:
        def _topup() -> None:
            assert pa_pe_row is not None
            topup_dir.mkdir(parents=True, exist_ok=True)
            _run_cmd(
                ["dwiextract", "-bzero", str(preproc_dir / "dwi_den_unr.mif"), "b0s_AP.nii.gz", "-force"],
                cwd=topup_dir,
                env=env,
                log_dir=log_dir,
                stage="topup_prep",
            )
            _run_cmd(
                [
                    "dwiextract",
                    "-bzero",
                    str(preproc_dir / "dwi_den_unr_rgpm.mif"),
                    "b0s_PA.nii.gz",
                    "-force",
                ],
                cwd=topup_dir,
                env=env,
                log_dir=log_dir,
                stage="topup_prep",
            )
            _run_cmd(
                ["fslmerge", "-t", "b0s_APPA.nii.gz", "b0s_AP.nii.gz", "b0s_PA.nii.gz"],
                cwd=topup_dir,
                env=env,
                log_dir=log_dir,
                stage="topup_prep",
            )
            n_ap_b0 = _count_nifti_vols(topup_dir / "b0s_AP.nii.gz")
            n_pa_b0 = _count_nifti_vols(topup_dir / "b0s_PA.nii.gz")
            acqp_lines = [ap_pe_row] * n_ap_b0 + [pa_pe_row] * n_pa_b0
            (topup_dir / "acqparams.txt").write_text("\n".join(acqp_lines) + "\n", encoding="utf-8")

            _run_cmd(
                [
                    "topup",
                    f"--imain={topup_dir / 'b0s_APPA.nii.gz'}",
                    f"--datain={topup_dir / 'acqparams.txt'}",
                    f"--config={config.b0_cnf_path.resolve()}",
                    "--out=topup",
                    "--iout=b0s_out",
                    f"--nthr={threads}",
                ],
                cwd=topup_dir,
                env=env,
                log_dir=log_dir,
                stage="topup",
            )
            _require_files(
                topup_dir / "b0s_out.nii.gz",
                topup_dir / "topup_fieldcoef.nii.gz",
                topup_dir / "topup_movpar.txt",
                stage="topup",
            )
            result.artifacts["b0s_out"] = topup_dir / "b0s_out.nii.gz"
            result.artifacts["topup_fieldcoef"] = topup_dir / "topup_fieldcoef.nii.gz"
            result.artifacts["topup_movpar"] = topup_dir / "topup_movpar.txt"

        _stage("topup", _topup)
    else:
        _notify(
            f"dwipreproc stage=topup skipped (single-PE fallback: no reverse-PE input) "
            f"mode={denoising_mode}"
        )
        result.stage_timings["topup"] = 0.0

    if config.stop_after == "topup":
        _write_manifest(result)
        return result

    # Stage 6, 7 & 8: EDDY + QC + post-EDDY masking
    def _eddy() -> None:
        eddy_dir.mkdir(parents=True, exist_ok=True)
        (eddy_dir / "acqparams.txt").write_text(f"{ap_pe_row}\n", encoding="utf-8")
        n_vols = _count_nifti_vols(preproc_dir / "dwi_den_unr.nii.gz")
        (eddy_dir / "index.txt").write_text(" ".join(["1"] * n_vols) + "\n", encoding="utf-8")

        if use_pa:
            # Match original script guard: modern FSL topup writes b0s_out_mean.nii.gz itself;
            # only compute -Tmean when topup did not already emit it.
            b0s_out_mean = topup_dir / "b0s_out_mean.nii.gz"
            if not b0s_out_mean.is_file():
                _run_cmd(
                    ["fslmaths", "topup/b0s_out.nii.gz", "-Tmean", "topup/b0s_out_mean.nii.gz"],
                    cwd=preproc_dir,
                    env=env,
                    log_dir=log_dir,
                    stage="eddy_prep",
                )
            _run_cmd(
                ["bet", "topup/b0s_out_mean.nii.gz", "topup/my_brain", "-m", "-f", "0.25", "-n"],
                cwd=preproc_dir,
                env=env,
                log_dir=log_dir,
                stage="eddy_prep",
            )
            (topup_dir / "my_brain.nii.gz").unlink(missing_ok=True)
            mask_path = topup_dir / "my_brain_mask.nii.gz"
            _require_files(b0s_out_mean, mask_path, stage="eddy_prep")
            result.artifacts["b0s_out_mean"] = b0s_out_mean
            result.artifacts["my_brain_mask"] = mask_path
        else:
            # Single-PE fallback: derive the pre-eddy brain mask directly from mean AP b=0.
            _run_cmd(
                ["dwiextract", "-bzero", str(preproc_dir / "dwi_den_unr.mif"), "eddy/b0s_AP.nii.gz", "-force"],
                cwd=preproc_dir,
                env=env,
                log_dir=log_dir,
                stage="eddy_prep",
            )
            _run_cmd(
                ["fslmaths", "eddy/b0s_AP.nii.gz", "-Tmean", "eddy/b0s_mean.nii.gz"],
                cwd=preproc_dir,
                env=env,
                log_dir=log_dir,
                stage="eddy_prep",
            )
            _run_cmd(
                ["bet", "eddy/b0s_mean.nii.gz", "eddy/my_brain", "-m", "-f", "0.25", "-n"],
                cwd=preproc_dir,
                env=env,
                log_dir=log_dir,
                stage="eddy_prep",
            )
            (eddy_dir / "my_brain.nii.gz").unlink(missing_ok=True)
            mask_path = eddy_dir / "my_brain_mask.nii.gz"
            _require_files(eddy_dir / "b0s_mean.nii.gz", mask_path, stage="eddy_prep")
            result.artifacts["b0s_out_mean"] = eddy_dir / "b0s_mean.nii.gz"
            result.artifacts["my_brain_mask"] = mask_path

        eddy_cmd = _resolve_eddy_command(env) + [
            f"--imain={preproc_dir / 'dwi_den_unr.nii.gz'}",
            f"--mask={mask_path}",
            f"--index={eddy_dir / 'index.txt'}",
            f"--acqp={eddy_dir / 'acqparams.txt'}",
            f"--bvecs={config.bvec_path.resolve()}",
            f"--bvals={config.bval_path.resolve()}",
        ]
        if use_pa:
            eddy_cmd.append(f"--topup={topup_dir / 'topup'}")
        eddy_cmd.extend(
            [
                f"--out={eddy_dir / 'dwi_eddy'}",
                "--data_is_shelled",
                "--repol",
                f"--nthr={threads}",
            ]
        )
        if config.eddy_seed is not None:
            eddy_cmd.append(f"--initrand={int(config.eddy_seed)}")

        _run_cmd(eddy_cmd, cwd=preproc_dir, env=env, log_dir=log_dir, stage="eddy")
        _require_files(
            eddy_dir / "dwi_eddy.nii.gz",
            eddy_dir / "dwi_eddy.eddy_rotated_bvecs",
            stage="eddy",
        )

        # QC mask and eddy_quad + dilated masking of eddy output (matching offline script;
        # uses volume 0 when b0 is first, or the first b=0 volume otherwise).
        _run_cmd(
            ["fslroi", "eddy/dwi_eddy.nii.gz", "eddy/tmp_b0.nii.gz", str(first_b0_idx), "1"],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="eddy_qc",
        )
        _run_cmd(
            ["bet", "eddy/tmp_b0.nii.gz", "eddy/qc", "-m", "-f", "0.1", "-n"],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="eddy_qc",
        )
        (eddy_dir / "tmp_b0.nii.gz").unlink(missing_ok=True)
        _require_files(eddy_dir / "qc_mask.nii.gz", stage="eddy_qc")

        if config.run_qc:
            _run_cmd(
                [
                    "eddy_quad",
                    "eddy/dwi_eddy",
                    "-idx",
                    "eddy/index.txt",
                    "-par",
                    "eddy/acqparams.txt",
                    "-b",
                    str(config.bval_path.resolve()),
                    "-m",
                    "eddy/qc_mask.nii.gz",
                ],
                cwd=preproc_dir,
                env=env,
                log_dir=log_dir,
                stage="eddy_qc",
            )
            _require_files(eddy_dir / "dwi_eddy.qc" / "qc.json", stage="eddy_qc")
            result.artifacts["qc_json"] = eddy_dir / "dwi_eddy.qc" / "qc.json"

        _run_cmd(
            [
                "fslmaths",
                "eddy/qc_mask.nii.gz",
                "-kernel",
                "3D",
                "-dilM",
                "-dilM",
                "eddy/tmp_mask_dil.nii.gz",
            ],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="eddy_mask",
        )
        _run_cmd(
            [
                "fslmaths",
                "eddy/dwi_eddy.nii.gz",
                "-mas",
                "eddy/tmp_mask_dil.nii.gz",
                "eddy/dwi_eddy.nii.gz",
            ],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="eddy_mask",
        )
        (eddy_dir / "tmp_mask_dil.nii.gz").unlink(missing_ok=True)
        result.artifacts["dwi_eddy"] = eddy_dir / "dwi_eddy.nii.gz"
        result.artifacts["eddy_rotated_bvecs"] = eddy_dir / "dwi_eddy.eddy_rotated_bvecs"

    _stage("eddy", _eddy)
    if config.stop_after == "eddy":
        _write_manifest(result)
        return result

    # Stage 9: N4 bias-field correction (ANTs via MRtrix3)
    def _bias() -> None:
        _run_cmd(
            [
                "mrconvert",
                "eddy/dwi_eddy.nii.gz",
                "dwi_eddy.mif",
                "-fslgrad",
                "eddy/dwi_eddy.eddy_rotated_bvecs",
                str(config.bval_path.resolve()),
                "-force",
            ],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="bias",
        )
        _run_cmd(
            [
                "dwibiascorrect",
                "ants",
                "dwi_eddy.mif",
                "dwi_eddy_BA.mif",
                "-scratch",
                env["MRTRIX_TMPFILE_DIR"],
                "-force",
            ],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="bias",
        )
        _run_cmd(
            [
                "mrconvert",
                "dwi_eddy_BA.mif",
                "dwi_eddy_BA.nii.gz",
                "-export_grad_fsl",
                "dwi_eddy_BA.bvec",
                "dwi_eddy_BA.bval",
                "-force",
            ],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="bias",
        )
        _require_files(
            preproc_dir / "dwi_eddy_BA.mif",
            preproc_dir / "dwi_eddy_BA.nii.gz",
            preproc_dir / "dwi_eddy_BA.bvec",
            preproc_dir / "dwi_eddy_BA.bval",
            stage="bias",
        )
        result.artifacts["dwi_eddy_ba_mif"] = preproc_dir / "dwi_eddy_BA.mif"
        result.artifacts["dwi_eddy_ba_nii"] = preproc_dir / "dwi_eddy_BA.nii.gz"
        result.artifacts["dwi_eddy_ba_bvec"] = preproc_dir / "dwi_eddy_BA.bvec"
        result.artifacts["dwi_eddy_ba_bval"] = preproc_dir / "dwi_eddy_BA.bval"

    _stage("bias", _bias)
    if config.stop_after == "bias":
        _write_manifest(result)
        return result

    # Stage 10 & 11: Final mask & median b=0
    def _mask_and_b0() -> None:
        _run_cmd(
            ["dwi2mask", "dwi_eddy_BA.mif", "mask.nii.gz", "-force"],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="mask",
        )
        _run_cmd(
            [
                "fslmaths",
                "mask.nii.gz",
                "-kernel",
                "2D",
                "-dilM",
                "-dilM",
                "-fillh",
                "-ero",
                "-ero",
                "mask.nii.gz",
            ],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="mask",
        )
        _require_files(preproc_dir / "mask.nii.gz", stage="mask")

        _run_cmd(
            ["dwiextract", "dwi_eddy_BA.mif", "-bzero", "tmp_b0_ba.mif", "-force"],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="meanb0",
        )
        _run_cmd(
            ["mrmath", "tmp_b0_ba.mif", "-axis", "3", "median", "meanb0.nii.gz", "-force"],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="meanb0",
        )
        (preproc_dir / "tmp_b0_ba.mif").unlink(missing_ok=True)
        _require_files(preproc_dir / "meanb0.nii.gz", stage="meanb0")
        result.artifacts["mask"] = preproc_dir / "mask.nii.gz"
        result.artifacts["meanb0"] = preproc_dir / "meanb0.nii.gz"

    _stage("mask_and_b0", _mask_and_b0)
    if config.stop_after == "mask":
        _write_manifest(result)
        return result

    # Stage 12: DTI fitting & metrics
    def _dti() -> None:
        dti_dir.mkdir(parents=True, exist_ok=True)
        _run_cmd(
            [
                "dwi2tensor",
                str(preproc_dir / "dwi_eddy_BA.mif"),
                "-mask",
                str(preproc_dir / "mask.nii.gz"),
                str(dti_dir / "dti.mif"),
                "-force",
            ],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="dti",
        )
        _run_cmd(
            ["tensor2metric", str(dti_dir / "dti.mif"), "-fa", str(dti_dir / "fa.nii.gz"), "-force"],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="dti",
        )
        _run_cmd(
            ["tensor2metric", str(dti_dir / "dti.mif"), "-adc", str(dti_dir / "md.nii.gz"), "-force"],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="dti",
        )
        _run_cmd(
            [
                "tensor2metric",
                str(dti_dir / "dti.mif"),
                "-vector",
                str(dti_dir / "dec.nii.gz"),
                "-modulate",
                "FA",
                "-force",
            ],
            cwd=preproc_dir,
            env=env,
            log_dir=log_dir,
            stage="dti",
        )
        _require_files(
            dti_dir / "dti.mif",
            dti_dir / "fa.nii.gz",
            dti_dir / "md.nii.gz",
            dti_dir / "dec.nii.gz",
            stage="dti",
        )
        result.artifacts["dti_mif"] = dti_dir / "dti.mif"
        result.artifacts["fa"] = dti_dir / "fa.nii.gz"
        result.artifacts["md"] = dti_dir / "md.nii.gz"
        result.artifacts["dec"] = dti_dir / "dec.nii.gz"

    _stage("dti", _dti)
    if config.stop_after == "dti":
        _write_manifest(result)
        return result

    # Stage 13: SSST-CSD
    if config.run_csd:
        def _csd() -> None:
            csd_dir.mkdir(parents=True, exist_ok=True)
            _run_cmd(
                [
                    "dwi2response",
                    "tax",
                    str(preproc_dir / "dwi_eddy_BA.mif"),
                    str(csd_dir / "ssstcsd_response.txt"),
                    "-scratch",
                    env["MRTRIX_TMPFILE_DIR"],
                    "-force",
                    "-mask",
                    str(preproc_dir / "mask.nii.gz"),
                ],
                cwd=out_dir,
                env=env,
                log_dir=log_dir,
                stage="ssstcsd",
            )
            _run_cmd(
                [
                    "dwi2fod",
                    "csd",
                    str(preproc_dir / "dwi_eddy_BA.mif"),
                    str(csd_dir / "ssstcsd_response.txt"),
                    str(csd_dir / "ssstcsd.mif"),
                    "-mask",
                    str(preproc_dir / "mask.nii.gz"),
                    "-force",
                ],
                cwd=out_dir,
                env=env,
                log_dir=log_dir,
                stage="ssstcsd",
            )
            _require_files(
                csd_dir / "ssstcsd_response.txt",
                csd_dir / "ssstcsd.mif",
                stage="ssstcsd",
            )
            result.artifacts["ssstcsd_response"] = csd_dir / "ssstcsd_response.txt"
            result.artifacts["ssstcsd_mif"] = csd_dir / "ssstcsd.mif"

        _stage("ssstcsd", _csd)

    _write_manifest(result)
    return result


def _write_manifest(result: PipelineResult) -> None:
    manifest = {
        "denoising_mode": result.denoising_mode,
        "pe_mode": result.pe_mode,
        "topup_applied": result.topup_applied,
        "pe_profile": result.pe_profile,
        "ap_pe_row": result.ap_pe_row,
        "pa_pe_row": result.pa_pe_row,
        "threads": result.threads,
        "eddy_seed": result.eddy_seed,
        "stage_timings": result.stage_timings,
        "warnings": result.warnings,
        "artifacts": {key: str(path) for key, path in result.artifacts.items()},
    }
    (result.out_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
