#!/usr/bin/env python3
"""Lightweight synthetic smoke tests for dwipreproc container release validation."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import ismrmrd
import nibabel as nib
import numpy as np

SERVER_DIR = Path("/opt/code/python-ismrmrd-server")
if SERVER_DIR.is_dir() and str(SERVER_DIR) not in sys.path:
    sys.path.insert(0, str(SERVER_DIR))

from dwi_mrd import assemble_mrd_dataset, fsl_bvec_to_lps, lps_bvec_to_fsl
from dwi_outputs import build_output_batches
from dwi_pipeline import PipelineConfig, PipelineResult, run_pipeline, subprocess_env
from nifti_to_mrd import SeriesSpec, convert_series_to_mrd


def _make_synthetic_dwi(root: Path) -> dict[str, Path]:
    rng = np.random.default_rng(42)
    shape = (18, 18, 10)
    n_ap = 8
    n_pa = 4
    # Build exact orthonormal oblique LAS affine (matching real Siemens dcm2niix geometry)
    r0 = np.array([-0.999776, 0.0211117, -0.00170789], dtype=float)
    r0 /= np.linalg.norm(r0)
    r1 = np.array([0.0211169, 0.999772, -0.00310263], dtype=float)
    r1 -= np.dot(r1, r0) * r0
    r1 /= np.linalg.norm(r1)
    r2 = np.cross(-r0, r1)  # right-handed LPS slice_dir converted to RAS LAS
    r2 /= np.linalg.norm(r2)
    affine = np.eye(4, dtype=float)
    affine[:3, 0] = r0 * 2.0
    affine[:3, 1] = r1 * 2.0
    affine[:3, 2] = r2 * 2.0
    affine[:3, 3] = [18.0, -18.0, -10.0]
    # Build smooth ellipsoid phantom
    xx, yy, zz = np.meshgrid(
        np.linspace(-1, 1, shape[0]),
        np.linspace(-1, 1, shape[1]),
        np.linspace(-1, 1, shape[2]),
        indexing="ij",
    )
    ellipsoid = ((xx / 0.75) ** 2 + (yy / 0.8) ** 2 + (zz / 0.85) ** 2) <= 1.0
    base = np.where(ellipsoid, 1200.0, 20.0)

    ap_bvals = np.array([0, 1000, 1000, 1000, 1000, 1000, 1000, 1000], dtype=float)
    raw_dirs = np.array(
        [
            [0, 0, 0],
            [1, 0, 0],
            [0, 1, 0],
            [0, 0, 1],
            [1, 1, 0],
            [1, 0, 1],
            [0, 1, 1],
            [-1, 1, 1],
        ],
        dtype=float,
    )
    ap_bvecs = np.zeros((3, n_ap), dtype=float)
    for idx in range(1, n_ap):
        ap_bvecs[:, idx] = raw_dirs[idx] / np.linalg.norm(raw_dirs[idx])

    pa_bvals = np.array([0, 0, 1000, 0], dtype=float)
    pa_bvecs = np.array([[0, 0, 1, 0], [0, 0, 0, 0], [0, 0, 0, 0]], dtype=float)

    ap_mag = np.zeros((*shape, n_ap), dtype=np.float32)
    for v in range(n_ap):
        scale = 1.0 if ap_bvals[v] == 0 else 0.55
        ap_mag[..., v] = np.clip(base * scale + rng.normal(0, 12, size=shape), 0, 4000)

    pa_mag = np.zeros((*shape, n_pa), dtype=np.float32)
    for v in range(n_pa):
        scale = 1.0 if pa_bvals[v] == 0 else 0.55
        pa_mag[..., v] = np.clip(base * scale + rng.normal(0, 12, size=shape), 0, 4000)

    # Signed Siemens phase in [-4096, 4094] with step 2
    ap_ph_raw = rng.integers(0, 4096, size=(*shape, n_ap), dtype=np.int16)
    pa_ph_raw = rng.integers(0, 4096, size=(*shape, n_pa), dtype=np.int16)
    ap_ph_signed = (2 * ap_ph_raw.astype(np.int32) - 4096).astype(np.float32)
    pa_ph_signed = (2 * pa_ph_raw.astype(np.int32) - 4096).astype(np.float32)

    paths: dict[str, Path] = {}
    for name, arr in (
        ("ap_mag", ap_mag),
        ("pa_mag", pa_mag),
        ("ap_ph", ap_ph_signed),
        ("pa_ph", pa_ph_signed),
    ):
        p = root / f"{name}.nii.gz"
        nii = nib.Nifti1Image(arr, affine)
        nii.set_qform(affine, code=1)
        nii.set_sform(affine, code=1)
        nib.save(nii, str(p))
        paths[name] = p

    for prefix, bv, bvc in (("ap", ap_bvals, ap_bvecs), ("pa", pa_bvals, pa_bvecs)):
        p_bval = root / f"{prefix}.bval"
        p_bvec = root / f"{prefix}.bvec"
        p_bval.write_text(" ".join(f"{x:g}" for x in bv) + "\n", encoding="utf-8")
        p_bvec.write_text(
            "\n".join(" ".join(f"{x:.8g}" for x in bvc[r]) for r in range(3)) + "\n",
            encoding="utf-8",
        )
        paths[f"{prefix}_bval"] = p_bval
        paths[f"{prefix}_bvec"] = p_bvec

    (root / "ap.json").write_text(
        json.dumps(
            {
                "SeriesDescription": "synth_AP_dwi",
                "ImageType": ["ORIGINAL", "PRIMARY", "DIFFUSION", "NONE"],
                "PhaseEncodingDirection": "j-",
                "TotalReadoutTime": 0.0393245,
            }
        ),
        encoding="utf-8",
    )
    (root / "pa.json").write_text(
        json.dumps(
            {
                "SeriesDescription": "synth_PA_dwi",
                "ImageType": ["ORIGINAL", "PRIMARY", "M", "NONE"],
                "PhaseEncodingDirection": "j",
                "TotalReadoutTime": 0.0393245,
            }
        ),
        encoding="utf-8",
    )
    paths["ap_json"] = root / "ap.json"
    paths["pa_json"] = root / "pa.json"
    return paths


def _read_mrd_images(h5_path: Path) -> tuple[list[ismrmrd.Image], str]:
    dset = ismrmrd.Dataset(str(h5_path), "dataset", create_if_needed=False)
    try:
        xml_hdr = dset.read_xml_header()
        images: list[ismrmrd.Image] = []
        for name in sorted(dset.list()):
            if name.startswith("image_"):
                count = dset.number_of_images(name)
                for i in range(count):
                    images.append(dset.read_image(name, i))
        return images, xml_hdr
    finally:
        dset.close()


def check_executables_and_fsl_python() -> None:
    required = [
        "mrconvert",
        "mrcalc",
        "dwidenoise",
        "mrdegibbs",
        "dwiextract",
        "dwi2mask",
        "dwi2tensor",
        "tensor2metric",
        "dwi2response",
        "dwi2fod",
        "dwibiascorrect",
        "mrmath",
        "N4BiasFieldCorrection",
        "topup",
        "eddy_cpu",
        "eddy_quad",
        "bet",
        "fslmaths",
        "fslmerge",
        "fslval",
        "fslroi",
        "slicer",
        "select_dwi_vols",
    ]
    missing = [exe for exe in required if shutil.which(exe) is None]
    if missing:
        raise AssertionError(f"Missing required executables on PATH: {missing}")

    fsl_python = Path("/opt/fsl/bin/python")
    if fsl_python.is_file():
        subprocess.run(
            [str(fsl_python), "-c", "import eddy_qc, fsl.data.image; print('fsl_python ok')"],
            check=True,
        )


def check_synthetic_pipelines_and_mrd() -> None:
    with tempfile.TemporaryDirectory(prefix="dwipreproc_smoke_") as tmp:
        root = Path(tmp)
        paths = _make_synthetic_dwi(root)

        # 1. Synthetic magnitude-only denoising run
        res_mag = run_pipeline(
            PipelineConfig(
                dmri_path=paths["ap_mag"],
                bval_path=paths["ap_bval"],
                bvec_path=paths["ap_bvec"],
                rgpm_path=paths["pa_mag"],
                rgpm_bval_path=paths["pa_bval"],
                rgpm_bvec_path=paths["pa_bvec"],
                out_dir=root / "out_mag",
                threads=1,
                stop_after="denoise",
            )
        )
        assert res_mag.denoising_mode == "magnitude"
        assert res_mag.artifacts["dwi_den_unr"].is_file()

        # 2. Synthetic complex denoising run
        res_cx = run_pipeline(
            PipelineConfig(
                dmri_path=paths["ap_mag"],
                bval_path=paths["ap_bval"],
                bvec_path=paths["ap_bvec"],
                rgpm_path=paths["pa_mag"],
                rgpm_bval_path=paths["pa_bval"],
                rgpm_bvec_path=paths["pa_bvec"],
                dmri_ph_path=paths["ap_ph"],
                rgpm_ph_path=paths["pa_ph"],
                out_dir=root / "out_cx",
                threads=1,
                stop_after="denoise",
            )
        )
        assert res_cx.denoising_mode == "complex"
        assert res_cx.artifacts["noise_map_cx"].is_file()

        mag_arr = np.asarray(nib.load(str(res_mag.artifacts["dwi_den_unr"])).dataobj)
        cx_arr = np.asarray(nib.load(str(res_cx.artifacts["dwi_den_unr"])).dataobj)
        assert not np.allclose(mag_arr, cx_arr), "Complex and magnitude denoising must differ"

        # 3. Shuffled MRD round-trip for mag-only + all 3 phase representations (siemens, signed, radians)
        ref_ap_mag = np.asarray(nib.load(str(paths["ap_mag"])).get_fdata(dtype=np.float32))
        ref_ap_ph = np.asarray(nib.load(str(paths["ap_ph"])).get_fdata(dtype=np.float32))
        ref_aff = nib.load(str(paths["ap_mag"])).affine
        ref_bvec = np.loadtxt(str(paths["ap_bvec"]), dtype=float)

        mag_h5 = root / "mag.h5"
        convert_series_to_mrd(
            [
                SeriesSpec(paths["ap_mag"], 53, "magnitude", "ap", paths["ap_bval"], paths["ap_bvec"], paths["ap_json"]),
                SeriesSpec(paths["pa_mag"], 54, "magnitude", "pa", paths["pa_bval"], paths["pa_bvec"], paths["pa_json"]),
            ],
            mag_h5,
            shuffle_seed=7,
        )
        imgs_mag, xml_mag = _read_mrd_images(mag_h5)
        ds_mag = assemble_mrd_dataset(imgs_mag, xml_mag)
        assert ds_mag.use_phase is False
        assert np.allclose(ds_mag.ap_mag.voxels, ref_ap_mag, atol=1e-4)
        assert np.allclose(ds_mag.ap_mag.affine, ref_aff, atol=1e-4)
        assert np.allclose(ds_mag.ap_mag.bvecs_fsl, ref_bvec, atol=1e-6)

        for phase_repr, tol in (("siemens", 1e-4), ("signed", 1e-4), ("radians", 1e-2)):
            cx_h5 = root / f"cx_{phase_repr}.h5"
            convert_series_to_mrd(
                [
                    SeriesSpec(paths["ap_mag"], 53, "magnitude", "ap", paths["ap_bval"], paths["ap_bvec"], paths["ap_json"]),
                    SeriesSpec(paths["pa_mag"], 54, "magnitude", "pa", paths["pa_bval"], paths["pa_bvec"], paths["pa_json"]),
                    SeriesSpec(paths["ap_ph"], 55, "phase", "ap", paths["ap_bval"], paths["ap_bvec"]),
                    SeriesSpec(paths["pa_ph"], 56, "phase", "pa", omit_gradients=True),
                ],
                cx_h5,
                phase_repr=phase_repr,
                shuffle_seed=13,
            )
            imgs_cx, xml_cx = _read_mrd_images(cx_h5)
            ds_cx = assemble_mrd_dataset(imgs_cx, xml_cx)
            assert ds_cx.use_phase is True
            assert ds_cx.ap_phase is not None
            assert np.allclose(ds_cx.ap_phase.voxels, ref_ap_ph, atol=tol)

        # 4. Reject incomplete phase (AP phase without PA phase)
        partial_h5 = root / "partial.h5"
        convert_series_to_mrd(
            [
                SeriesSpec(paths["ap_mag"], 53, "magnitude", "ap", paths["ap_bval"], paths["ap_bvec"], paths["ap_json"]),
                SeriesSpec(paths["pa_mag"], 54, "magnitude", "pa", paths["pa_bval"], paths["pa_bvec"], paths["pa_json"]),
                SeriesSpec(paths["ap_ph"], 55, "phase", "ap", paths["ap_bval"], paths["ap_bvec"]),
            ],
            partial_h5,
        )
        imgs_partial, xml_partial = _read_mrd_images(partial_h5)
        try:
            assemble_mrd_dataset(imgs_partial, xml_partial)
            raise AssertionError("Incomplete phase should have been rejected")
        except ValueError as exc:
            assert "Incomplete phase" in str(exc)

        # 5. Single-PE fallback (magnitude-only & complex) + strict dual-PE rejection
        ap_only_h5 = root / "ap_only.h5"
        convert_series_to_mrd(
            [
                SeriesSpec(paths["ap_mag"], 53, "magnitude", "ap", paths["ap_bval"], paths["ap_bvec"], paths["ap_json"]),
            ],
            ap_only_h5,
        )
        imgs_ap, xml_ap = _read_mrd_images(ap_only_h5)
        ds_sp_mag = assemble_mrd_dataset(imgs_ap, xml_ap)
        assert ds_sp_mag.pe_mode == "single"
        assert ds_sp_mag.pa_mag is None
        assert ds_sp_mag.use_phase is False
        try:
            assemble_mrd_dataset(imgs_ap, xml_ap, pe_mode="dual")
            raise AssertionError("AP-only input should have been rejected in pe_mode='dual'")
        except ValueError as exc:
            assert "reverse phase-encoding" in str(exc).lower()

        ap_only_cx_h5 = root / "ap_only_cx.h5"
        convert_series_to_mrd(
            [
                SeriesSpec(paths["ap_mag"], 53, "magnitude", "ap", paths["ap_bval"], paths["ap_bvec"], paths["ap_json"]),
                SeriesSpec(paths["ap_ph"], 55, "phase", "ap", paths["ap_bval"], paths["ap_bvec"]),
            ],
            ap_only_cx_h5,
        )
        imgs_ap_cx, xml_ap_cx = _read_mrd_images(ap_only_cx_h5)
        ds_sp_cx = assemble_mrd_dataset(imgs_ap_cx, xml_ap_cx)
        assert ds_sp_cx.pe_mode == "single"
        assert ds_sp_cx.pa_mag is None
        assert ds_sp_cx.use_phase is True
        sp_inputs = ds_sp_cx.write_nifti_inputs(root / "sp_inputs")
        assert "rgpm" not in sp_inputs and "dmri_ph" in sp_inputs
        res_sp = run_pipeline(
            PipelineConfig(
                dmri_path=sp_inputs["dmri"],
                bval_path=sp_inputs["bval"],
                bvec_path=sp_inputs["bvec"],
                dmri_ph_path=sp_inputs["dmri_ph"],
                out_dir=root / "out_single_pe_cx",
                threads=1,
                stop_after="topup",
            )
        )
        assert res_sp.pe_mode == "single"
        assert res_sp.topup_applied is False
        assert res_sp.denoising_mode == "complex"
        assert "topup_skipped_single_pe" in res_sp.warnings

        # 6. Output packaging + openrecon_metadata stamping smoke check
        fa_p = root / "fa.nii.gz"
        md_p = root / "md.nii.gz"
        b0_p = root / "b0.nii.gz"
        mask_p = root / "mask.nii.gz"
        nib.save(nib.Nifti1Image(np.full(ref_ap_mag.shape[:3], 0.45, dtype=np.float32), ref_aff), str(fa_p))
        nib.save(nib.Nifti1Image(np.full(ref_ap_mag.shape[:3], 0.0008, dtype=np.float32), ref_aff), str(md_p))
        nib.save(nib.Nifti1Image(ref_ap_mag[..., 0], ref_aff), str(b0_p))
        nib.save(nib.Nifti1Image(np.ones(ref_ap_mag.shape[:3], dtype=np.uint8), ref_aff), str(mask_p))
        fake_res = PipelineResult(
            denoising_mode="magnitude",
            pe_profile="reference",
            ap_pe_row="0 1 0 0.050",
            pa_pe_row="0 -1 0 0.050",
            threads=1,
            eddy_seed=1,
            out_dir=root,
            artifacts={"fa": fa_p, "md": md_p, "meanb0": b0_p, "mask": mask_p},
        )
        batches = build_output_batches(
            ds_mag,
            fake_res,
            adapter_path=Path(__file__).resolve(),
            parameters={"phaseunits": "auto", "peprofile": "reference"},
        )
        assert [name for name, _ in batches] == ["fa", "md", "meanb0", "mask"]

        # 7. Real ANTs N4 bias-field correction smoke test (dwibiascorrect ants)
        n4_dir = root / "n4_test"
        n4_dir.mkdir()
        env = subprocess_env(n4_dir, threads=1)
        subprocess.run(
            [
                "dwibiascorrect",
                "ants",
                str(res_mag.artifacts["dwi_den_unr_mif"]),
                str(n4_dir / "ba.mif"),
                "-scratch",
                env["MRTRIX_TMPFILE_DIR"],
                "-force",
            ],
            cwd=str(n4_dir),
            env=env,
            check=True,
        )
        assert (n4_dir / "ba.mif").is_file()

        # 8. LPS <-> FSL bvec round-trip check
        g_fsl = np.array([0.388772, -0.918117, 0.0769303])
        g_fsl = g_fsl / np.linalg.norm(g_fsl)
        assert np.allclose(lps_bvec_to_fsl(fsl_bvec_to_lps(g_fsl, ref_aff), ref_aff), g_fsl, atol=1e-10)


def main() -> int:
    check_executables_and_fsl_python()
    check_synthetic_pipelines_and_mrd()
    print("dwipreproc smoke tests PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
