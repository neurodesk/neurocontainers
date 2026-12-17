"""Unit tests for dwipreproc MRD ingestion, dynamic mag/phase detection, and output packaging."""

from __future__ import annotations

import json
from pathlib import Path

import ismrmrd
import nibabel as nib
import numpy as np
import pytest

from dwi_mrd import (
    assemble_mrd_dataset,
    fsl_bvec_to_lps,
    get_meta,
    lps_bvec_to_fsl,
    mrd_plane_to_nifti_slice,
    nifti_slice_to_mrd_plane,
    normalize_phase_to_signed_counts,
)
from dwi_outputs import build_output_batches, quantize_dynamic_uint16, quantize_fixed_scale
from dwi_pipeline import PipelineResult
from dwipreproc import _normalize_legacy_flags, _parse_settings
from nifti_to_mrd import SeriesSpec, convert_series_to_mrd


def _make_dataset_files(tmp_path: Path) -> dict[str, Path]:
    rng = np.random.default_rng(123)
    shape = (10, 12, 5)
    r0 = np.array([-0.999776, 0.0211117, -0.00170789], dtype=float)
    r0 /= np.linalg.norm(r0)
    r1 = np.array([0.0211169, 0.999772, -0.00310263], dtype=float)
    r1 -= np.dot(r1, r0) * r0
    r1 /= np.linalg.norm(r1)
    r2 = np.cross(-r0, r1)
    r2 /= np.linalg.norm(r2)
    affine = np.eye(4, dtype=float)
    affine[:3, 0] = r0 * 2.0
    affine[:3, 1] = r1 * 2.0
    affine[:3, 2] = r2 * 2.0
    affine[:3, 3] = [120.932709, -145.273087, -78.414864]
    ap_mag = rng.integers(10, 2000, size=(*shape, 4), dtype=np.int16)
    pa_mag = rng.integers(10, 2000, size=(*shape, 2), dtype=np.int16)
    ap_ph = (2 * rng.integers(0, 4096, size=(*shape, 4), dtype=np.int32) - 4096).astype(np.int16)
    pa_ph = (2 * rng.integers(0, 4096, size=(*shape, 2), dtype=np.int32) - 4096).astype(np.int16)

    out: dict[str, Path] = {}
    for name, arr in (("ap_mag", ap_mag), ("pa_mag", pa_mag), ("ap_ph", ap_ph), ("pa_ph", pa_ph)):
        p = tmp_path / f"{name}.nii.gz"
        img = nib.Nifti1Image(arr, affine)
        img.set_qform(affine, code=1)
        img.set_sform(affine, code=1)
        nib.save(img, str(p))
        out[name] = p

    ap_bvals = np.array([0, 1000, 1000, 1000], dtype=float)
    ap_bvecs = np.array(
        [
            [0.0, 0.388772, 0.265822, 0.311413],
            [0.0, -0.918117, 0.959014, 0.318238],
            [0.0, 0.0769303, -0.0981376, -0.895403],
        ],
        dtype=float,
    )
    for col in range(1, 4):
        ap_bvecs[:, col] /= np.linalg.norm(ap_bvecs[:, col])

    pa_bvals = np.array([0, 1000], dtype=float)
    pa_bvecs = np.array([[0.0, 1.0], [0.0, 0.0], [0.0, 0.0]], dtype=float)

    for prefix, bv, bvc in (("ap", ap_bvals, ap_bvecs), ("pa", pa_bvals, pa_bvecs)):
        pbv = tmp_path / f"{prefix}.bval"
        pbvc = tmp_path / f"{prefix}.bvec"
        pbv.write_text(" ".join(f"{v:g}" for v in bv) + "\n", encoding="utf-8")
        pbvc.write_text(
            "\n".join(" ".join(f"{v:.10g}" for v in bvc[r]) for r in range(3)) + "\n",
            encoding="utf-8",
        )
        out[f"{prefix}_bval"] = pbv
        out[f"{prefix}_bvec"] = pbvc

    (tmp_path / "ap.json").write_text(
        json.dumps(
            {
                "SeriesDescription": "dMRI_OpenRecon_test_AP_b1000",
                "ImageType": ["ORIGINAL", "PRIMARY", "DIFFUSION", "NONE"],
                "PhaseEncodingDirection": "j-",
                "TotalReadoutTime": 0.0393245,
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "pa.json").write_text(
        json.dumps(
            {
                "SeriesDescription": "dMRI_OpenRecon_test_PA_b1000",
                "ImageType": ["ORIGINAL", "PRIMARY", "M", "NONE"],
                "PhaseEncodingDirection": "j",
                "TotalReadoutTime": 0.0393245,
            }
        ),
        encoding="utf-8",
    )
    out["ap_json"] = tmp_path / "ap.json"
    out["pa_json"] = tmp_path / "pa.json"
    out["affine"] = affine
    return out


def _read_all_images(h5_path: Path) -> tuple[list[ismrmrd.Image], str]:
    dset = ismrmrd.Dataset(str(h5_path), "dataset", create_if_needed=False)
    try:
        xml = dset.read_xml_header()
        imgs: list[ismrmrd.Image] = []
        for group in sorted(dset.list()):
            if group.startswith("image_"):
                for i in range(dset.number_of_images(group)):
                    imgs.append(dset.read_image(group, i))
        return imgs, xml
    finally:
        dset.close()


def test_geometry_and_bvec_round_trip() -> None:
    arr = np.arange(30, dtype=np.float32).reshape(5, 6)
    assert np.array_equal(mrd_plane_to_nifti_slice(nifti_slice_to_mrd_plane(arr)), arr)

    affine_las = np.array(
        [
            [-1.999551, 0.042234, -0.003284, 120.9],
            [0.042223, 1.999545, 0.006276, -145.3],
            [-0.003416, -0.006205, 1.999988, -78.4],
            [0.0, 0.0, 0.0, 1.0],
        ]
    )
    affine_ras = affine_las.copy()
    affine_ras[:, 0] *= -1.0
    g = np.array([0.388772, -0.918117, 0.0769303])
    g = g / np.linalg.norm(g)
    for aff in (affine_las, affine_ras):
        rt = lps_bvec_to_fsl(fsl_bvec_to_lps(g, aff), aff)
        assert np.allclose(rt, g, atol=1e-12)


def test_dynamic_magnitude_only_and_complex_detection(tmp_path: Path) -> None:
    files = _make_dataset_files(tmp_path)
    ap_mag_ref = np.asarray(nib.load(str(files["ap_mag"])).get_fdata(dtype=np.float32))
    ap_ph_ref = np.asarray(nib.load(str(files["ap_ph"])).get_fdata(dtype=np.float32))
    ap_bvec_ref = np.loadtxt(str(files["ap_bvec"]), dtype=float)

    # Magnitude-only
    mag_h5 = tmp_path / "mag.h5"
    convert_series_to_mrd(
        [
            SeriesSpec(files["ap_mag"], 53, "magnitude", "ap", files["ap_bval"], files["ap_bvec"], files["ap_json"]),
            SeriesSpec(files["pa_mag"], 54, "magnitude", "pa", files["pa_bval"], files["pa_bvec"], files["pa_json"]),
        ],
        mag_h5,
        shuffle_seed=99,
    )
    imgs, xml = _read_all_images(mag_h5)
    ds_mag = assemble_mrd_dataset(imgs, xml)
    assert ds_mag.use_phase is False
    assert ds_mag.ap_phase is None and ds_mag.pa_phase is None
    assert np.array_equal(ds_mag.ap_mag.voxels, ap_mag_ref)
    assert np.allclose(ds_mag.ap_mag.affine, files["affine"], atol=1e-4)
    assert np.allclose(ds_mag.ap_mag.bvecs_fsl, ap_bvec_ref, atol=1e-6)
    assert ds_mag.ap_metadata_pe_row == "0 -1 0 0.0393245"
    assert ds_mag.pa_metadata_pe_row == "0 1 0 0.0393245"

    # Complex (raw Siemens, signed, radians)
    for rep, atol in (("siemens", 1e-4), ("signed", 1e-4), ("radians", 1e-2)):
        cx_h5 = tmp_path / f"cx_{rep}.h5"
        convert_series_to_mrd(
            [
                SeriesSpec(files["ap_mag"], 53, "magnitude", "ap", files["ap_bval"], files["ap_bvec"], files["ap_json"]),
                SeriesSpec(files["pa_mag"], 54, "magnitude", "pa", files["pa_bval"], files["pa_bvec"], files["pa_json"]),
                SeriesSpec(files["ap_ph"], 55, "phase", "ap", files["ap_bval"], files["ap_bvec"]),
                SeriesSpec(files["pa_ph"], 56, "phase", "pa", omit_gradients=True),
            ],
            cx_h5,
            phase_repr=rep,
            shuffle_seed=17,
        )
        imgs_c, xml_c = _read_all_images(cx_h5)
        ds_cx = assemble_mrd_dataset(imgs_c, xml_c)
        assert ds_cx.use_phase is True
        assert ds_cx.ap_phase is not None and ds_cx.pa_phase is not None
        assert np.allclose(ds_cx.ap_phase.voxels, ap_ph_ref, atol=atol)


def test_reject_incomplete_phase_and_missing_pa(tmp_path: Path) -> None:
    files = _make_dataset_files(tmp_path)

    partial = tmp_path / "partial.h5"
    convert_series_to_mrd(
        [
            SeriesSpec(files["ap_mag"], 53, "magnitude", "ap", files["ap_bval"], files["ap_bvec"], files["ap_json"]),
            SeriesSpec(files["pa_mag"], 54, "magnitude", "pa", files["pa_bval"], files["pa_bvec"], files["pa_json"]),
            SeriesSpec(files["ap_ph"], 55, "phase", "ap", files["ap_bval"], files["ap_bvec"]),
        ],
        partial,
    )
    imgs, xml = _read_all_images(partial)
    with pytest.raises(ValueError, match="Incomplete phase"):
        assemble_mrd_dataset(imgs, xml)

    ap_only = tmp_path / "ap_only.h5"
    convert_series_to_mrd(
        [
            SeriesSpec(files["ap_mag"], 53, "magnitude", "ap", files["ap_bval"], files["ap_bvec"], files["ap_json"]),
        ],
        ap_only,
    )
    imgs2, xml2 = _read_all_images(ap_only)
    # Default pe_mode='auto' activates single-PE fallback cleanly
    ds_single = assemble_mrd_dataset(imgs2, xml2)
    assert ds_single.pe_mode == "single"
    assert ds_single.pa_mag is None
    assert ds_single.use_phase is False
    assert "single_pe_fallback_no_pa_series" in ds_single.warnings
    sp_paths = ds_single.write_nifti_inputs(tmp_path / "sp_mag_inputs")
    assert "dmri" in sp_paths and "rgpm" not in sp_paths

    # Explicit pe_mode='dual' still requires reverse-PE PA
    with pytest.raises(ValueError, match="reverse phase-encoding"):
        assemble_mrd_dataset(imgs2, xml2, pe_mode="dual")

    # Single-PE complex (AP mag + AP phase, no PA)
    ap_only_cx = tmp_path / "ap_only_cx.h5"
    convert_series_to_mrd(
        [
            SeriesSpec(files["ap_mag"], 53, "magnitude", "ap", files["ap_bval"], files["ap_bvec"], files["ap_json"]),
            SeriesSpec(files["ap_ph"], 55, "phase", "ap", files["ap_bval"], files["ap_bvec"]),
        ],
        ap_only_cx,
    )
    imgs3, xml3 = _read_all_images(ap_only_cx)
    ds_single_cx = assemble_mrd_dataset(imgs3, xml3)
    assert ds_single_cx.pe_mode == "single"
    assert ds_single_cx.pa_mag is None
    assert ds_single_cx.use_phase is True
    assert ds_single_cx.ap_phase is not None and ds_single_cx.pa_phase is None
    sp_cx_paths = ds_single_cx.write_nifti_inputs(tmp_path / "sp_cx_inputs")
    assert "dmri_ph" in sp_cx_paths and "rgpm" not in sp_cx_paths and "rgpm_ph" not in sp_cx_paths


def test_single_pe_unlabeled_pa_promotion_and_force_single(tmp_path: Path) -> None:
    files = _make_dataset_files(tmp_path)

    # Standalone series with no AP/PA role tokens and no PE metadata
    unlabeled_h5 = tmp_path / "unlabeled.h5"
    convert_series_to_mrd(
        [
            SeriesSpec(files["ap_mag"], 10, "magnitude", "ap", files["ap_bval"], files["ap_bvec"]),
        ],
        unlabeled_h5,
    )
    imgs, xml = _read_all_images(unlabeled_h5)
    for im in imgs:
        meta = ismrmrd.Meta.deserialize(im.attribute_string)
        meta.pop("OpenReconAcquisitionRole", None)
        meta["SeriesDescription"] = "ep2d_diff_mddw_b1000"
        im.attribute_string = meta.serialize()
    ds = assemble_mrd_dataset(imgs, xml)
    assert ds.pe_mode == "single"
    assert ds.ap_mag.series_index == 10

    # Standalone PA-labeled scan gets promoted to primary slot in single-PE fallback
    pa_only_h5 = tmp_path / "pa_only.h5"
    convert_series_to_mrd(
        [
            SeriesSpec(files["ap_mag"], 20, "magnitude", "pa", files["ap_bval"], files["ap_bvec"], files["pa_json"]),
        ],
        pa_only_h5,
    )
    imgs_pa, xml_pa = _read_all_images(pa_only_h5)
    ds_pa = assemble_mrd_dataset(imgs_pa, xml_pa)
    assert ds_pa.pe_mode == "single"
    assert ds_pa.ap_mag.series_index == 20
    assert ds_pa.pa_mag is None

    # Force single-PE even when both AP and PA arrive
    dual_h5 = tmp_path / "dual.h5"
    convert_series_to_mrd(
        [
            SeriesSpec(files["ap_mag"], 53, "magnitude", "ap", files["ap_bval"], files["ap_bvec"], files["ap_json"]),
            SeriesSpec(files["pa_mag"], 54, "magnitude", "pa", files["pa_bval"], files["pa_bvec"], files["pa_json"]),
        ],
        dual_h5,
    )
    imgs_dual, xml_dual = _read_all_images(dual_h5)
    ds_forced = assemble_mrd_dataset(imgs_dual, xml_dual, pe_mode="single")
    assert ds_forced.pe_mode == "single"
    assert ds_forced.ap_mag.series_index == 53
    assert ds_forced.pa_mag is None


def test_qsmxt_style_phase_classification_derived_filter_and_diagnostics(tmp_path: Path) -> None:
    from dwi_mrd import classify_component_detailed, summarize_mrd_stream

    files = _make_dataset_files(tmp_path)
    cx_h5 = tmp_path / "scanner_like.h5"
    convert_series_to_mrd(
        [
            SeriesSpec(files["ap_mag"], 53, "magnitude", "ap", files["ap_bval"], files["ap_bvec"], files["ap_json"]),
            SeriesSpec(files["ap_ph"], 55, "phase", "ap", files["ap_bval"], files["ap_bvec"]),
            SeriesSpec(files["pa_mag"], 99, "magnitude", "pa", files["pa_bval"], files["pa_bvec"], files["pa_json"]),
        ],
        cx_h5,
        phase_repr="siemens",
    )
    imgs, xml = _read_all_images(cx_h5)
    # Simulate Siemens scanner leaving image_type=IMTYPE_MAGNITUDE on phase with ImageTypeValue3=P / _Pha
    # and injecting an inline derived ADC series (99).
    for im in imgs:
        sidx = int(im.getHead().image_series_index)
        meta = ismrmrd.Meta.deserialize(im.attribute_string)
        if sidx == 55:
            head = im.getHead()
            head.image_type = ismrmrd.IMTYPE_MAGNITUDE
            im.setHead(head)
            meta.pop("ComplexImageComponent", None)
            meta.pop("ImageType", None)
            meta["ImageTypeValue3"] = "P"
            meta["SeriesDescription"] = "dMRI_AP_Pha"
            im.attribute_string = meta.serialize()
        elif sidx == 99:
            meta["ImageType"] = "DERIVED\\PRIMARY\\DIFFUSION\\ADC"
            meta["SeriesDescription"] = "dMRI_AP_ADC"
            im.attribute_string = meta.serialize()

    ph_img = next(im for im in imgs if int(im.getHead().image_series_index) == 55)
    comp, reason = classify_component_detailed(ph_img, get_meta(ph_img), {})
    assert comp == "phase"
    assert "overriding IMTYPE_MAGNITUDE" in reason

    diag_lines = summarize_mrd_stream(imgs, xml, {})
    joined = "\n".join(diag_lines)
    assert "series=55" in joined and "comp=phase" in joined
    assert "series=99" in joined and "derived=ADC" in joined
    assert "pixels=(min=" in joined

    ds = assemble_mrd_dataset(imgs, xml)
    assert ds.pe_mode == "single"
    assert ds.use_phase is True
    assert ds.ap_phase is not None and ds.ap_phase.phase_units_resolved == "siemens"
    assert any("skipped_derived_series:99:ADC" in w for w in ds.warnings)


def test_phase_normalization_avoids_double_rescale() -> None:
    raw = np.array([0.0, 2048.0, 4095.0], dtype=np.float32)
    signed, mode = normalize_phase_to_signed_counts(
        raw, [{"RescaleSlope": 2.0, "RescaleIntercept": -4096.0}], phase_units="auto"
    )
    assert mode == "siemens"
    assert np.allclose(signed, [-4096.0, 0.0, 4094.0])

    already_signed, mode2 = normalize_phase_to_signed_counts(
        signed, [{"RescaleSlope": 2.0, "RescaleIntercept": -4096.0}], phase_units="auto"
    )
    assert mode2 == "signed"
    assert np.allclose(already_signed, [-4096.0, 0.0, 4094.0])


def test_output_quantization_and_metadata(tmp_path: Path) -> None:
    files = _make_dataset_files(tmp_path)
    mag_h5 = tmp_path / "mag.h5"
    convert_series_to_mrd(
        [
            SeriesSpec(files["ap_mag"], 53, "magnitude", "ap", files["ap_bval"], files["ap_bvec"], files["ap_json"]),
            SeriesSpec(files["pa_mag"], 54, "magnitude", "pa", files["pa_bval"], files["pa_bvec"], files["pa_json"]),
        ],
        mag_h5,
    )
    imgs, xml = _read_all_images(mag_h5)
    ds = assemble_mrd_dataset(imgs, xml)
    aff = ds.ap_mag.affine
    s3 = ds.ap_mag.voxels.shape[:3]

    fa_p = tmp_path / "fa.nii.gz"
    md_p = tmp_path / "md.nii.gz"
    b0_p = tmp_path / "b0.nii.gz"
    mask_p = tmp_path / "mask.nii.gz"
    dec_p = tmp_path / "dec.nii.gz"
    nib.save(nib.Nifti1Image(np.full(s3, 0.55, dtype=np.float32), aff), str(fa_p))
    nib.save(nib.Nifti1Image(np.full(s3, 0.00075, dtype=np.float32), aff), str(md_p))
    nib.save(nib.Nifti1Image(ds.ap_mag.voxels[..., 0], aff), str(b0_p))
    nib.save(nib.Nifti1Image(np.ones(s3, dtype=np.uint8), aff), str(mask_p))
    nib.save(nib.Nifti1Image(np.full((*s3, 3), 0.25, dtype=np.float32), aff), str(dec_p))

    res = PipelineResult(
        denoising_mode="magnitude",
        pe_profile="reference",
        ap_pe_row="0 1 0 0.050",
        pa_pe_row="0 -1 0 0.050",
        threads=1,
        eddy_seed=1,
        out_dir=tmp_path,
        artifacts={"fa": fa_p, "md": md_p, "meanb0": b0_p, "mask": mask_p, "dec": dec_p},
    )
    batches = build_output_batches(
        ds,
        res,
        adapter_path=Path(__file__),
        parameters={"phaseunits": "auto"},
        send_dec=True,
    )
    names = [n for n, _ in batches]
    assert names == ["fa", "md", "meanb0", "mask", "dec_x", "dec_y", "dec_z"]
    fa_meta = get_meta(batches[0][1][0])
    assert fa_meta["OpenReconProduct"] == "DWI_FA"
    assert fa_meta["OpenReconDenoisingMode"] == "magnitude"
    assert "BValue" not in fa_meta
    assert "DiffusionGradientDirection" not in fa_meta

    # Overflow must saturate and record clipped_count rather than aborting a finished run
    q_clip = quantize_fixed_scale(
        np.array([-0.1, 0.001, 0.5]),
        scale=1000000.0,
        dtype=np.int16,
        label="MD",
        window_center=1500,
        window_width=3000,
    )
    assert q_clip.clipped_count == 2
    assert q_clip.array[0] == -32768
    assert q_clip.array[1] == 1000
    assert q_clip.array[2] == 32767

    qv = quantize_dynamic_uint16(np.array([-5.0, 0.0, 100.0]), label="test")
    reconstructed = qv.array.astype(float) * qv.slope + qv.intercept
    assert np.allclose(reconstructed, [-5.0, 0.0, 100.0], atol=qv.slope)


def test_ice_minihead_parsers() -> None:
    from dwi_mrd import _minihead_double_array, _minihead_number

    minihead = """
    <ParamDouble."B_value"> { <Precision> 6  1000.0 }
    <ParamArray."DiffusionGradientDirection"> {
      <Default> <ParamDouble.""> { <Precision> 6 }
      <MaxSize> 3
      { 1.0 } { } { }
    }
    """
    assert _minihead_number(minihead, "B_value") == pytest.approx(1000.0)
    vec = _minihead_double_array(minihead, "DiffusionGradientDirection")
    assert vec is not None and np.allclose(vec, [1.0, 0.0, 0.0])


def test_settings_and_legacy_cli_flags() -> None:
    settings = _parse_settings(json.dumps({"parameters": {"senddwi": True, "threads": 2}}))
    assert settings["senddwi"] is True
    assert settings["threads"] == 2
    assert settings["sendfa"] is True
    assert settings["peprofile"] == "reference"
    assert settings["pemode"] == "auto"

    sp_settings = _parse_settings({"parameters": {"peprofile": "metadata_single"}})
    assert sp_settings["peprofile"] == "metadata"
    assert sp_settings["pemode"] == "single"

    assert _normalize_legacy_flags(["-dmri", "a.nii.gz", "-rgpm_ph", "b.nii.gz", "-stop", "eddy"]) == [
        "--dmri",
        "a.nii.gz",
        "--rgpm-ph",
        "b.nii.gz",
        "--stop-after",
        "topup",
    ]
