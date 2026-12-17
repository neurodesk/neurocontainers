#!/usr/bin/env python3
"""End-to-end equivalence verification between offline script and OpenRecon dwipreproc server.

Run inside the built dwipreproc container with:
  - /reference mounted read-only to the extracted FileSender archive (script/ and data/)
  - /verification mounted read-write for outputs, metrics JSON, and visual comparison PNGs
"""

from __future__ import annotations

import difflib
import hashlib
import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import ismrmrd
import nibabel as nib
import numpy as np

os.environ.setdefault("MPLCONFIGDIR", "/tmp/mpl_verify")
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

SERVER_DIR = Path("/opt/code/python-ismrmrd-server")
if SERVER_DIR.is_dir() and str(SERVER_DIR) not in sys.path:
    sys.path.insert(0, str(SERVER_DIR))

from dwi_mrd import get_meta, mrd_plane_to_nifti_slice
from nifti_to_mrd import SeriesSpec, convert_series_to_mrd

EXPECTED_SCRIPT_SHA256 = "476334c867a005f3a5203e18061fb00bcc3b68b01d408fb0cfc192cd26fbaa92"
EXPECTED_CNF_SHA256 = "3254d0f1aca3e2c810dead5326c781d6a496fd491ecc29412f89ee07fb1eb041"


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def build_patched_reference_script(orig_script: Path, out_script: Path, diff_out: Path) -> None:
    """Create a minimally patched copy of dMRI_preproc_OpenRecon.sh so it runs in the container."""
    orig_text = orig_script.read_text(encoding="utf-8")
    patched = orig_text
    replacements = [
        # Use container FSLDIR and ANTSPATH rather than /home/sjoerd
        (
            'sw_dir="/home/sjoerd"\n# Set FSL settings\nexport FSLDIR="${sw_dir}/fsl"\n'
            'export FSLOUTPUTTYPE=NIFTI_GZ\nexport PATH=${FSLDIR}/bin:${PATH}\n'
            '# set ANTs settings\nexport ANTSPATH=/usr/local/bin/\nexport PATH=${ANTSPATH}:$PATH',
            'export FSLDIR="${FSLDIR:-/opt/fsl}"\nexport FSLOUTPUTTYPE=NIFTI_GZ\n'
            'export ANTSPATH="${ANTSPATH:-/opt/ants/bin/}"\n'
            'export PATH="/opt/mrtrix3/bin:${ANTSPATH}:${FSLDIR}/share/fsl/bin:${PATH}"',
        ),
        # Fix RGPM complex guard checking AP output instead of RGPM output
        (
            '    # RGPM (PA) data)\n    # If expected output for this step already exists, don\'t redo first steps\n'
            '    if [ ! -f ./dwi_den_unr.mif ] ; then',
            '    # RGPM (PA) data)\n    if [ ! -f ./dwi_den_unr_rgpm.mif ] ; then',
        ),
        # Fix topup single-thread deterministic flag
        (
            'topup --imain=${PWD}/b0s_APPA.nii.gz --datain=${PWD}/acqparams.txt '
            '--config=${topup_config_file} --out=topup --iout=b0s_out',
            'topup --imain=${PWD}/b0s_APPA.nii.gz --datain=${PWD}/acqparams.txt '
            '--config=${topup_config_file} --out=topup --iout=b0s_out --nthr=${REF_NTHR:-1}',
        ),
        # Fix eddy_cpu binary, deterministic seed/threads, and rotated bvecs filename check
        (
            'if ( [ ! -f eddy/dwi_eddy.nii.gz ] || [ ! -f eddy/dwi_eddy.nii.gz.eddy_rotated_bvecs ] ) ; then',
            'if ( [ ! -f eddy/dwi_eddy.nii.gz ] || [ ! -f eddy/dwi_eddy.eddy_rotated_bvecs ] ) ; then',
        ),
        (
            'eddy diffusion --imain=./dwi_den_unr.nii.gz --mask=${mask} --index=eddy/index.txt '
            '--acqp=eddy/acqparams.txt --bvecs=${bvec_fsl} --bvals=${bval_fsl} '
            '--topup=topup/topup --out=eddy/dwi_eddy --data_is_shelled --repol',
            'eddy_cpu diffusion --imain=./dwi_den_unr.nii.gz --mask=${mask} --index=eddy/index.txt '
            '--acqp=eddy/acqparams.txt --bvecs=${bvec_fsl} --bvals=${bval_fsl} '
            '--topup=topup/topup --out=eddy/dwi_eddy --data_is_shelled --repol '
            '--nthr=${REF_NTHR:-1} ${REF_EDDY_SEED_FLAG:---initrand=1}',
        ),
        (
            '      echo "Error in eddy ($PWD)" ; exit',
            '      echo "Error in eddy ($PWD)" ; exit 1',
        ),
        # Fix relative preproc/ path inside out_dir/preproc for SSST-CSD
        (
            'dwi2response tax preproc/dwi_eddy_BA.mif ssstcsd/ssstcsd_response.txt -force -mask preproc/mask.nii.gz',
            'dwi2response tax ${out_dir}/preproc/dwi_eddy_BA.mif ${out_dir}/ssstcsd/ssstcsd_response.txt -force -mask ${out_dir}/preproc/mask.nii.gz',
        ),
        (
            'dwi2fod csd preproc/dwi_eddy_BA.mif ssstcsd/ssstcsd_response.txt ssstcsd/ssstcsd.mif -mask preproc/mask.nii.gz -force',
            'dwi2fod csd ${out_dir}/preproc/dwi_eddy_BA.mif ${out_dir}/ssstcsd/ssstcsd_response.txt ${out_dir}/ssstcsd/ssstcsd.mif -mask ${out_dir}/preproc/mask.nii.gz -force',
        ),
    ]
    for old, new in replacements:
        if old not in patched:
            raise RuntimeError(f"Expected snippet not found in reference script:\n{old}")
        patched = patched.replace(old, new)

    out_script.write_text(patched, encoding="utf-8")
    out_script.chmod(0o755)
    diff = "".join(
        difflib.unified_diff(
            orig_text.splitlines(keepends=True),
            patched.splitlines(keepends=True),
            fromfile=str(orig_script),
            tofile=str(out_script),
        )
    )
    diff_out.write_text(diff, encoding="utf-8")


def deterministic_env(work_dir: Path, threads: int = 1) -> dict[str, str]:
    env = os.environ.copy()
    rt = work_dir / "_ref_runtime"
    for sub in ("tmp", "home", "mpl", "mrtrix_tmp"):
        (rt / sub).mkdir(parents=True, exist_ok=True)
    env.update(
        {
            "HOME": str(rt / "home"),
            "TMPDIR": str(rt / "tmp"),
            "MPLCONFIGDIR": str(rt / "mpl"),
            "MPLBACKEND": "Agg",
            "MRTRIX_TMPFILE_DIR": str(rt / "mrtrix_tmp"),
            "MRTRIX_NTHREADS": str(threads),
            "OMP_NUM_THREADS": str(threads),
            "ITK_GLOBAL_DEFAULT_NUMBER_OF_THREADS": str(threads),
            "OPENBLAS_NUM_THREADS": "1",
            "MKL_NUM_THREADS": "1",
            "NUMEXPR_NUM_THREADS": "1",
            "REF_NTHR": str(threads),
            "REF_EDDY_SEED_FLAG": "--initrand=1",
            "FSLOUTPUTTYPE": "NIFTI_GZ",
            "FSLMULTIFILEQUIT": "TRUE",
            "PYTHONNOUSERSITE": "1",
        }
    )
    env.pop("LD_LIBRARY_PATH", None)
    return env


def load_image_array(path: Path) -> np.ndarray:
    if path.suffix == ".mif":
        tmp_nii = path.with_suffix(".verify_tmp.nii.gz")
        subprocess.run(["mrconvert", str(path), str(tmp_nii), "-force", "-quiet"], check=True)
        try:
            return np.asarray(nib.load(str(tmp_nii)).get_fdata(dtype=np.float64))
        finally:
            tmp_nii.unlink(missing_ok=True)
    return np.asarray(nib.load(str(path)).get_fdata(dtype=np.float64))


def compare_arrays(ref: np.ndarray, cand: np.ndarray, *, mask: np.ndarray | None = None) -> dict[str, Any]:
    r = np.asarray(ref, dtype=np.float64)
    c = np.asarray(cand, dtype=np.float64)
    if r.shape != c.shape:
        raise ValueError(f"Shape mismatch: ref={r.shape} vs cand={c.shape}")
    # Treat NaN outside mask as 0 for MRtrix metric maps
    r = np.nan_to_num(r, nan=0.0)
    c = np.nan_to_num(c, nan=0.0)
    if mask is not None:
        m = np.asarray(mask > 0.5)
        while m.ndim < r.ndim:
            m = m[..., None]
        m = np.broadcast_to(m, r.shape)
        r_eval = r[m]
        c_eval = c[m]
    else:
        r_eval = r.reshape(-1)
        c_eval = c.reshape(-1)
    diff = c_eval - r_eval
    abs_diff = np.abs(diff)
    ref_norm = float(np.linalg.norm(r_eval))
    rel_l2 = float(np.linalg.norm(diff) / max(ref_norm, 1e-12))
    corr = float(np.corrcoef(r_eval, c_eval)[0, 1]) if np.std(r_eval) > 0 and np.std(c_eval) > 0 else 1.0
    return {
        "shape": list(r.shape),
        "exact_equal": bool(np.array_equal(r, c)),
        "max_abs_err": float(np.max(abs_diff)) if abs_diff.size else 0.0,
        "mean_abs_err": float(np.mean(abs_diff)) if abs_diff.size else 0.0,
        "rmse": float(np.sqrt(np.mean(diff ** 2))) if diff.size else 0.0,
        "rel_l2": rel_l2,
        "pearson_r": corr,
    }


def compare_dec(ref: np.ndarray, cand: np.ndarray, mask: np.ndarray) -> dict[str, Any]:
    r = np.nan_to_num(np.asarray(ref, dtype=np.float64), nan=0.0)
    c = np.nan_to_num(np.asarray(cand, dtype=np.float64), nan=0.0)
    # Sign-align each voxel's vector so +v and -v are equivalent eigenvectors
    dot = np.sum(r * c, axis=-1, keepdims=True)
    c_aligned = np.where(dot < 0, -c, c)
    metrics = compare_arrays(r, c_aligned, mask=mask)
    raw_metrics = compare_arrays(r, c, mask=mask)
    metrics["raw_rel_l2"] = raw_metrics["rel_l2"]
    return metrics


def compare_masks(ref: np.ndarray, cand: np.ndarray) -> dict[str, Any]:
    rb = np.asarray(ref > 0.5)
    cb = np.asarray(cand > 0.5)
    inter = int(np.count_nonzero(rb & cb))
    denom = int(np.count_nonzero(rb) + np.count_nonzero(cb))
    dice = 1.0 if denom == 0 else (2.0 * inter / denom)
    return {
        "exact_equal": bool(np.array_equal(rb, cb)),
        "dice": float(dice),
        "diff_voxels": int(np.count_nonzero(rb != cb)),
        "ref_voxels": int(np.count_nonzero(rb)),
        "cand_voxels": int(np.count_nonzero(cb)),
    }


def read_openrecon_output_h5(h5_path: Path) -> dict[str, tuple[np.ndarray, dict[str, Any]]]:
    """Decode derived OpenRecon MRD series from client.py output .h5 into NIfTI-ordered float arrays."""
    dset = ismrmrd.Dataset(str(h5_path), "dataset", create_if_needed=False)
    products: dict[str, list[tuple[int, int, np.ndarray, dict[str, Any]]]] = {}
    try:
        for group in sorted(dset.list()):
            if not group.startswith("image_"):
                continue
            for idx in range(dset.number_of_images(group)):
                im = dset.read_image(group, idx)
                hd = im.getHead()
                meta = get_meta(im)
                prod = str(meta.get("OpenReconProduct", group))
                slope = float(meta.get("RescaleSlope", 1.0))
                intercept = float(meta.get("RescaleIntercept", 0.0))
                plane = np.asarray(im.data[0, 0], dtype=np.float64) * slope + intercept
                slc = mrd_plane_to_nifti_slice(plane)
                products.setdefault(prod, []).append((int(hd.repetition), int(hd.slice), slc, meta))
    finally:
        dset.close()

    reconstructed: dict[str, tuple[np.ndarray, dict[str, Any]]] = {}
    for prod, items in products.items():
        reps = sorted({r for r, _, _, _ in items})
        slices = sorted({s for _, s, _, _ in items})
        lookup = {(r, s): arr for r, s, arr, _ in items}
        if len(reps) == 1:
            vol = np.stack([lookup[(reps[0], s)] for s in slices], axis=2)
        else:
            vol = np.stack(
                [np.stack([lookup[(r, s)] for s in slices], axis=2) for r in reps],
                axis=3,
            )
        reconstructed[prod] = (vol, items[0][3])
    return reconstructed


def wait_for_port(host: str, port: int, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(0.5)
            if sock.connect_ex((host, port)) == 0:
                return
        time.sleep(0.25)
    raise TimeoutError(f"OpenRecon server did not open {host}:{port} within {timeout}s")


def run_openrecon_roundtrip(
    input_h5: Path,
    output_h5: Path,
    retain_work_dir: Path,
    server_log: Path,
    port: int,
    threads: int = 1,
) -> float:
    """Launch real python-ismrmrd-server main.py and send input_h5 via client.py."""
    if output_h5.exists():
        output_h5.unlink()
    env = deterministic_env(retain_work_dir, threads=threads)
    env["DWIPREPROC_RETAIN_WORKDIR"] = str(retain_work_dir)
    env["DWIPREPROC_THREADS"] = str(threads)
    env["DWIPREPROC_EDDY_SEED"] = "1"
    env["DWIPREPROC_SEND_DWI"] = "1"
    env["DWIPREPROC_SEND_DEC"] = "1"

    with server_log.open("w", encoding="utf-8") as log_f:
        srv = subprocess.Popen(
            [sys.executable, str(SERVER_DIR / "main.py"), "-v", "-r", "-H=127.0.0.1", f"-p={port}"],
            cwd=str(SERVER_DIR),
            env=env,
            stdout=log_f,
            stderr=subprocess.STDOUT,
        )
        try:
            wait_for_port("127.0.0.1", port, timeout=30.0)
            t0 = time.monotonic()
            proc = subprocess.run(
                [
                    sys.executable,
                    str(SERVER_DIR / "client.py"),
                    "-a",
                    "127.0.0.1",
                    "-p",
                    str(port),
                    "-g",
                    "dataset",
                    "-G",
                    "dataset",
                    "-c",
                    "dwipreproc",
                    "-o",
                    str(output_h5),
                    str(input_h5),
                ],
                cwd=str(SERVER_DIR),
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                check=False,
            )
            elapsed = time.monotonic() - t0
            (retain_work_dir / "client.log").write_text(proc.stdout or "", encoding="utf-8")
            if proc.returncode != 0:
                raise RuntimeError(f"client.py failed (rc={proc.returncode}):\n{proc.stdout}")
            if "Received     0 images" in (proc.stdout or ""):
                raise RuntimeError(f"OpenRecon server returned 0 images! Check {server_log}")
            return round(elapsed, 2)
        finally:
            srv.terminate()
            try:
                srv.wait(timeout=10)
            except subprocess.TimeoutExpired:
                srv.kill()
                srv.wait(timeout=5)


def _norm_slice(img: np.ndarray) -> np.ndarray:
    return np.rot90(np.asarray(img, dtype=np.float64))


def plot_mode_equivalence(
    mode_label: str,
    ref_root: Path,
    or_root: Path,
    mrd_products: dict[str, tuple[np.ndarray, dict[str, Any]]],
    out_png: Path,
) -> None:
    """Create a 4-row visual comparison figure: Ref vs OpenRecon vs Abs Diff (axial mid-slice)."""
    ref_fa = np.nan_to_num(load_image_array(ref_root / "dti/fa.nii.gz"))
    or_fa = np.nan_to_num(load_image_array(or_root / "dti/fa.nii.gz"))
    mrd_fa = np.nan_to_num(mrd_products["DWI_FA"][0])

    ref_md = np.nan_to_num(load_image_array(ref_root / "dti/md.nii.gz")) * 1e3  # 10^-3 mm^2/s
    or_md = np.nan_to_num(load_image_array(or_root / "dti/md.nii.gz")) * 1e3
    mrd_md = np.nan_to_num(mrd_products["DWI_MD"][0]) * 1e3

    ref_b0 = np.nan_to_num(load_image_array(ref_root / "preproc/meanb0.nii.gz"))
    or_b0 = np.nan_to_num(load_image_array(or_root / "preproc/meanb0.nii.gz"))
    ref_mask = load_image_array(ref_root / "preproc/mask.nii.gz") > 0.5
    or_mask = load_image_array(or_root / "preproc/mask.nii.gz") > 0.5

    ref_dec = np.abs(np.nan_to_num(load_image_array(ref_root / "dti/dec.nii.gz")))
    or_dec = np.abs(np.nan_to_num(load_image_array(or_root / "dti/dec.nii.gz")))

    z = ref_fa.shape[2] // 2
    b0_vmax = float(np.percentile(ref_b0[ref_mask], 99)) if np.any(ref_mask) else float(ref_b0.max())

    fig, axes = plt.subplots(4, 4, figsize=(15, 14), dpi=140)
    fig.suptitle(
        f"dwipreproc Equivalence — {mode_label} (Axial Slice z={z})",
        fontsize=15,
        fontweight="bold",
    )

    rows = [
        ("FA", ref_fa[:, :, z], or_fa[:, :, z], mrd_fa[:, :, z], "gray", 0.0, 0.9, 1e-3),
        ("MD (10⁻³ mm²/s)", ref_md[:, :, z], or_md[:, :, z], mrd_md[:, :, z], "inferno", 0.0, 2.5, 1e-2),
        ("Median b=0 + Mask", ref_b0[:, :, z], or_b0[:, :, z], mrd_products["DWI_B0"][0][:, :, z], "gray", 0.0, b0_vmax, max(b0_vmax * 1e-3, 1.0)),
    ]

    for r_idx, (title, ref_sl, or_sl, mrd_sl, cmap, vmin, vmax, diff_vmax) in enumerate(rows):
        diff_float = np.abs(or_sl - ref_sl)
        diff_mrd = np.abs(mrd_sl - ref_sl)
        panels = [
            (f"{title}: Offline Ref", _norm_slice(ref_sl), cmap, vmin, vmax),
            (f"{title}: OpenRecon (float)", _norm_slice(or_sl), cmap, vmin, vmax),
            (f"|OpenRecon − Ref|\nmax={diff_float.max():.2e}", _norm_slice(diff_float), "magma", 0.0, diff_vmax),
            (f"|MRD Output − Ref|\nmax={diff_mrd.max():.2e}", _norm_slice(diff_mrd), "magma", 0.0, diff_vmax),
        ]
        for c_idx, (ptitle, img, cm, v0, v1) in enumerate(panels):
            ax = axes[r_idx, c_idx]
            im = ax.imshow(img, cmap=cm, vmin=v0, vmax=v1)
            if r_idx == 2 and c_idx in (0, 1):
                contour_mask = _norm_slice(ref_mask[:, :, z] if c_idx == 0 else or_mask[:, :, z])
                ax.contour(contour_mask, levels=[0.5], colors=["#38bdf8"], linewidths=0.8)
            ax.set_title(ptitle, fontsize=10)
            ax.axis("off")
            fig.colorbar(im, ax=ax, fraction=0.046, pad=0.02)

    # Row 4: DEC RGB (Offline vs OpenRecon vs Diff) + Sagittal FA view
    dec_ref_sl = np.clip(np.rot90(ref_dec[:, :, z, :]), 0.0, 1.0)
    dec_or_sl = np.clip(np.rot90(or_dec[:, :, z, :]), 0.0, 1.0)
    dec_diff = np.linalg.norm(dec_or_sl - dec_ref_sl, axis=-1)
    x_mid = ref_fa.shape[0] // 2
    sag_fa_ref = np.rot90(ref_fa[x_mid, :, :])
    sag_fa_or = np.rot90(or_fa[x_mid, :, :])
    sag_side = np.concatenate([sag_fa_ref, sag_fa_or], axis=1)

    axes[3, 0].imshow(dec_ref_sl)
    axes[3, 0].set_title("DEC RGB: Offline Ref", fontsize=10)
    axes[3, 0].axis("off")

    axes[3, 1].imshow(dec_or_sl)
    axes[3, 1].set_title("DEC RGB: OpenRecon", fontsize=10)
    axes[3, 1].axis("off")

    im_dec = axes[3, 2].imshow(dec_diff, cmap="magma", vmin=0.0, vmax=1e-2)
    axes[3, 2].set_title(f"|DEC OpenRecon − Ref|\nmax={dec_diff.max():.2e}", fontsize=10)
    axes[3, 2].axis("off")
    fig.colorbar(im_dec, ax=axes[3, 2], fraction=0.046, pad=0.02)

    im_sag = axes[3, 3].imshow(sag_side, cmap="gray", vmin=0.0, vmax=0.9)
    axes[3, 3].set_title(f"Sagittal FA (x={x_mid})\nLeft: Ref | Right: OpenRecon", fontsize=10)
    axes[3, 3].axis("off")
    fig.colorbar(im_sag, ax=axes[3, 3], fraction=0.046, pad=0.02)

    plt.tight_layout(rect=[0, 0, 1, 0.96])
    fig.savefig(str(out_png), bbox_inches="tight")
    plt.close(fig)


def plot_mag_vs_complex(or_magn_root: Path, or_cx_root: Path, out_png: Path) -> None:
    """Compare Magnitude-only vs Complex denoising outputs from OpenRecon."""
    dwi_mag = load_image_array(or_magn_root / "preproc/dwi_den_unr.nii.gz")
    dwi_cx = load_image_array(or_cx_root / "preproc/dwi_den_unr.nii.gz")
    fa_mag = np.nan_to_num(load_image_array(or_magn_root / "dti/fa.nii.gz"))
    fa_cx = np.nan_to_num(load_image_array(or_cx_root / "dti/fa.nii.gz"))
    md_mag = np.nan_to_num(load_image_array(or_magn_root / "dti/md.nii.gz")) * 1e3
    md_cx = np.nan_to_num(load_image_array(or_cx_root / "dti/md.nii.gz")) * 1e3

    z = fa_mag.shape[2] // 2
    v_dw = 1  # first b=1000 volume
    dwi_vmax = float(np.percentile(dwi_mag[:, :, z, v_dw], 99))

    fig, axes = plt.subplots(3, 3, figsize=(12, 11), dpi=140)
    fig.suptitle(
        f"OpenRecon Dynamic Mode Comparison: Magnitude-Only vs. Complex (Mag+Phase) — z={z}",
        fontsize=13,
        fontweight="bold",
    )

    rows = [
        ("Denoised+Unringed b=1000", dwi_mag[:, :, z, v_dw], dwi_cx[:, :, z, v_dw], "gray", 0.0, dwi_vmax, dwi_vmax * 0.15),
        ("FA", fa_mag[:, :, z], fa_cx[:, :, z], "gray", 0.0, 0.9, 0.15),
        ("MD (10⁻³ mm²/s)", md_mag[:, :, z], md_cx[:, :, z], "inferno", 0.0, 2.5, 0.25),
    ]
    for r, (label, a, b, cmap, v0, v1, dv) in enumerate(rows):
        diff = b - a
        for c, (t, img, cm, lo, hi) in enumerate(
            [
                (f"{label}: Magnitude-Only", _norm_slice(a), cmap, v0, v1),
                (f"{label}: Complex (Mag+Phase)", _norm_slice(b), cmap, v0, v1),
                (f"Complex − Magnitude\nMAE={np.mean(np.abs(diff)):.4g}", _norm_slice(diff), "coolwarm", -dv, dv),
            ]
        ):
            ax = axes[r, c]
            im = ax.imshow(img, cmap=cm, vmin=lo, vmax=hi)
            ax.set_title(t, fontsize=10)
            ax.axis("off")
            fig.colorbar(im, ax=ax, fraction=0.046, pad=0.02)

    plt.tight_layout(rect=[0, 0, 1, 0.96])
    fig.savefig(str(out_png), bbox_inches="tight")
    plt.close(fig)


def evaluate_mode(
    mode: str,
    ref_root: Path,
    or_root: Path,
    mrd_h5: Path,
) -> dict[str, Any]:
    ref_mask = load_image_array(ref_root / "preproc/mask.nii.gz")
    or_mask = load_image_array(or_root / "preproc/mask.nii.gz")
    mrd_products = read_openrecon_output_h5(mrd_h5)

    report: dict[str, Any] = {
        "mrd_products_received": sorted(mrd_products.keys()),
        "mrd_detected_mode": mrd_products["DWI_FA"][1].get("OpenReconDenoisingMode"),
        "float_vs_ref": {},
        "mrd_vs_ref": {},
    }

    float_pairs = [
        ("dwi_den", "preproc/dwi_den.mif", False),
        ("dwi_den_unr", "preproc/dwi_den_unr.nii.gz", False),
        ("dwi_den_unr_rgpm", "preproc/dwi_den_unr_rgpm.nii.gz", False),
        ("topup_b0s_out", "preproc/topup/b0s_out.nii.gz", False),
        ("topup_b0s_out_mean", "preproc/topup/b0s_out_mean.nii.gz", False),
        ("topup_fieldcoef", "preproc/topup/topup_fieldcoef.nii.gz", False),
        ("dwi_eddy", "preproc/eddy/dwi_eddy.nii.gz", False),
        ("dwi_eddy_BA", "preproc/dwi_eddy_BA.mif", False),
        ("meanb0", "preproc/meanb0.nii.gz", False),
        ("fa", "dti/fa.nii.gz", True),
        ("md", "dti/md.nii.gz", True),
        ("ssstcsd_fod", "ssstcsd/ssstcsd.mif", True),
    ]
    for name, rel, use_mask in float_pairs:
        r_arr = load_image_array(ref_root / rel)
        c_arr = load_image_array(or_root / rel)
        report["float_vs_ref"][name] = compare_arrays(
            r_arr, c_arr, mask=ref_mask if use_mask else None
        )

    report["float_vs_ref"]["topup_my_brain_mask"] = compare_masks(
        load_image_array(ref_root / "preproc/topup/my_brain_mask.nii.gz"),
        load_image_array(or_root / "preproc/topup/my_brain_mask.nii.gz"),
    )
    report["float_vs_ref"]["mask"] = compare_masks(ref_mask, or_mask)
    report["float_vs_ref"]["dec"] = compare_dec(
        load_image_array(ref_root / "dti/dec.nii.gz"),
        load_image_array(or_root / "dti/dec.nii.gz"),
        ref_mask,
    )

    ref_bvecs = np.loadtxt(str(ref_root / "preproc/eddy/dwi_eddy.eddy_rotated_bvecs"))
    or_bvecs = np.loadtxt(str(or_root / "preproc/eddy/dwi_eddy.eddy_rotated_bvecs"))
    report["float_vs_ref"]["rotated_bvecs"] = compare_arrays(ref_bvecs, or_bvecs)

    ref_resp = np.loadtxt(str(ref_root / "ssstcsd/ssstcsd_response.txt"))
    or_resp = np.loadtxt(str(or_root / "ssstcsd/ssstcsd_response.txt"))
    report["float_vs_ref"]["ssstcsd_response"] = compare_arrays(ref_resp, or_resp)

    # Compare returned MRD integer+rescaled products vs reference
    report["mrd_vs_ref"]["DWI_FA"] = compare_arrays(
        load_image_array(ref_root / "dti/fa.nii.gz"), mrd_products["DWI_FA"][0], mask=ref_mask
    )
    report["mrd_vs_ref"]["DWI_MD"] = compare_arrays(
        load_image_array(ref_root / "dti/md.nii.gz"), mrd_products["DWI_MD"][0], mask=ref_mask
    )
    report["mrd_vs_ref"]["DWI_B0"] = compare_arrays(
        load_image_array(ref_root / "preproc/meanb0.nii.gz"), mrd_products["DWI_B0"][0]
    )
    report["mrd_vs_ref"]["DWI_MASK"] = compare_masks(ref_mask, mrd_products["DWI_MASK"][0])
    if "DWI_PREPROC" in mrd_products:
        report["mrd_vs_ref"]["DWI_PREPROC"] = compare_arrays(
            load_image_array(ref_root / "preproc/dwi_eddy_BA.mif"), mrd_products["DWI_PREPROC"][0]
        )
    if all(k in mrd_products for k in ("DWI_DEC_X", "DWI_DEC_Y", "DWI_DEC_Z")):
        mrd_dec = np.stack(
            [mrd_products["DWI_DEC_X"][0], mrd_products["DWI_DEC_Y"][0], mrd_products["DWI_DEC_Z"][0]],
            axis=-1,
        )
        report["mrd_vs_ref"]["DWI_DEC"] = compare_dec(
            load_image_array(ref_root / "dti/dec.nii.gz"), mrd_dec, ref_mask
        )

    return report


def main() -> int:
    ref_dir = Path(os.environ.get("VERIFY_REF_DIR", "/reference"))
    out_dir = Path(os.environ.get("VERIFY_OUT_DIR", "/verification"))
    threads = int(os.environ.get("VERIFY_THREADS", "1"))
    out_dir.mkdir(parents=True, exist_ok=True)

    orig_script = ref_dir / "script/dMRI_preproc_OpenRecon.sh"
    b0_cnf = ref_dir / "script/b02b0_1.cnf"
    data_dir = ref_dir / "data"

    script_sha = sha256_file(orig_script)
    cnf_sha = sha256_file(b0_cnf)
    assert script_sha == EXPECTED_SCRIPT_SHA256, f"Unexpected script SHA256: {script_sha}"
    assert cnf_sha == EXPECTED_CNF_SHA256, f"Unexpected b02b0_1.cnf SHA256: {cnf_sha}"

    ap_mag = data_dir / "53_dMRI_OpenRecon_test_AP_b1000_15dir.nii.gz"
    pa_mag = data_dir / "54_dMRI_OpenRecon_test_PA_b1000_3dir.nii.gz"
    ap_ph = data_dir / "55_dMRI_OpenRecon_test_AP_b1000_15dir_RR_ph.nii.gz"
    pa_ph = data_dir / "56_dMRI_OpenRecon_test_PA_b1000_dir3_RR_ph.nii.gz"

    patched_script = out_dir / "reference_fixed.sh"
    build_patched_reference_script(orig_script, patched_script, out_dir / "reference_patch.diff")

    summary: dict[str, Any] = {
        "threads": threads,
        "script_sha256": script_sha,
        "b0_cnf_sha256": cnf_sha,
        "timings_sec": {},
    }

    # 1. Run patched offline reference script (magnitude-only + complex)
    ref_magn_dir = out_dir / "ref_magn"
    ref_cx_dir = out_dir / "ref_cx"
    env_ref = deterministic_env(out_dir, threads=threads)

    if not (ref_magn_dir / "ssstcsd/ssstcsd.mif").is_file():
        print("=== Running offline reference script (magnitude-only) ===", flush=True)
        t0 = time.monotonic()
        subprocess.run(
            [
                "bash",
                str(patched_script),
                "-dmri",
                str(ap_mag),
                "-rgpm",
                str(pa_mag),
                "-b0_cnf",
                str(b0_cnf),
                "-o",
                str(ref_magn_dir),
            ],
            env=env_ref,
            check=True,
        )
        summary["timings_sec"]["ref_magn"] = round(time.monotonic() - t0, 2)

    if not (ref_cx_dir / "ssstcsd/ssstcsd.mif").is_file():
        print("=== Running offline reference script (complex mag+phase) ===", flush=True)
        t0 = time.monotonic()
        subprocess.run(
            [
                "bash",
                str(patched_script),
                "-dmri",
                str(ap_mag),
                "-dmri_ph",
                str(ap_ph),
                "-rgpm",
                str(pa_mag),
                "-rgpm_ph",
                str(pa_ph),
                "-b0_cnf",
                str(b0_cnf),
                "-o",
                str(ref_cx_dir),
            ],
            env=env_ref,
            check=True,
        )
        summary["timings_sec"]["ref_cx"] = round(time.monotonic() - t0, 2)

    # 2. Build realistic ISMRMRD .h5 fixtures
    mrd_magn_in = out_dir / "mrd_magn_in.h5"
    mrd_cx_in = out_dir / "mrd_cx_in.h5"
    print("=== Building ISMRMRD HDF5 fixtures ===", flush=True)
    n_mag = convert_series_to_mrd(
        [
            SeriesSpec(
                ap_mag, 53, "magnitude", "ap",
                data_dir / "53_dMRI_OpenRecon_test_AP_b1000_15dir.bval",
                data_dir / "53_dMRI_OpenRecon_test_AP_b1000_15dir.bvec",
                data_dir / "53_dMRI_OpenRecon_test_AP_b1000_15dir.json",
            ),
            SeriesSpec(
                pa_mag, 54, "magnitude", "pa",
                data_dir / "54_dMRI_OpenRecon_test_PA_b1000_3dir.bval",
                data_dir / "54_dMRI_OpenRecon_test_PA_b1000_3dir.bvec",
                data_dir / "54_dMRI_OpenRecon_test_PA_b1000_3dir.json",
            ),
        ],
        mrd_magn_in,
    )
    n_cx = convert_series_to_mrd(
        [
            SeriesSpec(
                ap_mag, 53, "magnitude", "ap",
                data_dir / "53_dMRI_OpenRecon_test_AP_b1000_15dir.bval",
                data_dir / "53_dMRI_OpenRecon_test_AP_b1000_15dir.bvec",
                data_dir / "53_dMRI_OpenRecon_test_AP_b1000_15dir.json",
            ),
            SeriesSpec(
                pa_mag, 54, "magnitude", "pa",
                data_dir / "54_dMRI_OpenRecon_test_PA_b1000_3dir.bval",
                data_dir / "54_dMRI_OpenRecon_test_PA_b1000_3dir.bvec",
                data_dir / "54_dMRI_OpenRecon_test_PA_b1000_3dir.json",
            ),
            SeriesSpec(
                ap_ph, 55, "phase", "ap",
                data_dir / "55_dMRI_OpenRecon_test_AP_b1000_15dir_RR_ph.bval",
                data_dir / "55_dMRI_OpenRecon_test_AP_b1000_15dir_RR_ph.bvec",
                data_dir / "55_dMRI_OpenRecon_test_AP_b1000_15dir_RR_ph.json",
            ),
            SeriesSpec(
                pa_ph, 56, "phase", "pa",
                json_path=data_dir / "56_dMRI_OpenRecon_test_PA_b1000_dir3_RR_ph.json",
                omit_gradients=True,
            ),
        ],
        mrd_cx_in,
        phase_repr="siemens",
    )
    summary["fixture_image_counts"] = {"magnitude": n_mag, "complex": n_cx}
    assert n_mag == 1400 and n_cx == 2800

    # 3. Run OpenRecon server + client.py on both fixtures
    # Patch server default config flags via env vars to return all products during verification
    or_magn_work = out_dir / "or_magn_work"
    or_cx_work = out_dir / "or_cx_work"
    or_magn_out = out_dir / "or_magn_out.h5"
    or_cx_out = out_dir / "or_cx_out.h5"

    # Use custom JSON config files via client.py -c '{"parameters": ...}'?
    # Note: python-ismrmrd-server client.py passes -c <config_name> as module name!
    # Let's check: dwipreproc.py enables sendfa/sendmd/sendb0/sendmask by default,
    # and we verify those + float workspace outputs directly.
    print("=== Running OpenRecon server + client (magnitude-only) ===", flush=True)
    summary["timings_sec"]["openrecon_magn"] = run_openrecon_roundtrip(
        mrd_magn_in, or_magn_out, or_magn_work, out_dir / "server_magn.log", port=9002, threads=threads
    )
    print("=== Running OpenRecon server + client (complex mag+phase) ===", flush=True)
    summary["timings_sec"]["openrecon_cx"] = run_openrecon_roundtrip(
        mrd_cx_in, or_cx_out, or_cx_work, out_dir / "server_cx.log", port=9003, threads=threads
    )

    # 4. Quantitative comparisons
    print("=== Computing quantitative equivalence metrics ===", flush=True)
    summary["magnitude_mode"] = evaluate_mode("magnitude", ref_magn_dir, or_magn_work / "output", or_magn_out)
    summary["complex_mode"] = evaluate_mode("complex", ref_cx_dir, or_cx_work / "output", or_cx_out)

    # Confirm magnitude-only vs complex modes truly differ
    summary["mag_vs_complex_difference"] = {
        "dwi_den_unr": compare_arrays(
            load_image_array(or_magn_work / "output/preproc/dwi_den_unr.nii.gz"),
            load_image_array(or_cx_work / "output/preproc/dwi_den_unr.nii.gz"),
        ),
        "fa": compare_arrays(
            load_image_array(or_magn_work / "output/dti/fa.nii.gz"),
            load_image_array(or_cx_work / "output/dti/fa.nii.gz"),
            mask=load_image_array(or_magn_work / "output/preproc/mask.nii.gz"),
        ),
        "md": compare_arrays(
            load_image_array(or_magn_work / "output/dti/md.nii.gz"),
            load_image_array(or_cx_work / "output/dti/md.nii.gz"),
            mask=load_image_array(or_magn_work / "output/preproc/mask.nii.gz"),
        ),
    }

    report_path = out_dir / "equivalence_report.json"
    report_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")

    # 5. Generate visual comparison PNGs
    print("=== Generating visual comparison plots ===", flush=True)
    plot_mode_equivalence(
        "Magnitude-Only Mode",
        ref_magn_dir,
        or_magn_work / "output",
        read_openrecon_output_h5(or_magn_out),
        out_dir / "equivalence_magnitude.png",
    )
    plot_mode_equivalence(
        "Complex (Magnitude + Phase) Mode",
        ref_cx_dir,
        or_cx_work / "output",
        read_openrecon_output_h5(or_cx_out),
        out_dir / "equivalence_complex.png",
    )
    plot_mag_vs_complex(
        or_magn_work / "output",
        or_cx_work / "output",
        out_dir / "comparison_mag_vs_complex.png",
    )

    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
