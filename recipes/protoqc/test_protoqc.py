"""Comprehensive deterministic test suite for protoqc."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import nibabel as nib
import numpy as np
import pytest
import yaml

# Allow running directly via `pytest recipes/protoqc/test_protoqc.py`
_RECIPE_DIR = Path(__file__).resolve().parent
if str(_RECIPE_DIR.parent) not in sys.path:
    sys.path.insert(0, str(_RECIPE_DIR.parent))

from protoqc.calibrate import calibrate_protocol, load_baseline
from protoqc.cli import main as cli_main
from protoqc.engine import assess, assess_path, exit_code_for_report
from protoqc.io_loader import InputLoadError, load_series
from protoqc.phantom import (
    apply_injections,
    generate_phantom,
    write_phantom_dicom,
    write_phantom_nifti,
)
from protoqc.profile import (
    PRESET_NAMES,
    ProfileValidationError,
    get_preset,
    init_profile_from_series,
    load_profile,
    profile_sha256,
    validate_profile_dict,
)
from protoqc.report import write_outputs


def _check(report, check_id: str) -> dict:
    return next(c for c in report.payload["checks"] if c["id"] == check_id)


# =============================================================================
# 1. Clean baseline specificity across presets and seeds
# =============================================================================
@pytest.mark.parametrize("contrast,preset", [("t1w", "t1w-3d"), ("t2w", "t2w-2d"), ("epi", "epi-bold")])
def test_clean_phantoms_pass_specificity(tmp_path: Path, contrast: str, preset: str) -> None:
    voxel = (1.5, 1.5, 4.5) if contrast == "t2w" else (2.0, 2.0, 2.0)
    shape = (64, 64, 24) if contrast == "t2w" else (64, 64, 36)
    for seed in (11, 22, 33, 44, 55):
        vol, aff, meta = generate_phantom(shape=shape, voxel_sizes_mm=voxel, contrast=contrast, seed=seed)
        nii, _ = write_phantom_nifti(vol, aff, meta, tmp_path / f"clean_{contrast}_{seed}.nii.gz")
        rep = assess_path(nii, preset=preset)
        assert rep.payload["verdict"] == "PASS", f"False positive on {contrast} seed={seed}: {rep.payload['checks']}"
        if contrast == "t2w":
            assert rep.payload["tiling"]["mode"] == "2d_inplane"
        else:
            assert rep.payload["tiling"]["mode"] == "3d_volumetric"


# =============================================================================
# 2. Missing slices: DICOM header-level (classic oblique + Enhanced MR)
# =============================================================================
def test_dicom_missing_slice_gap_and_oblique_order_invariance(tmp_path: Path) -> None:
    vol, aff, meta = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=7)
    vol_d, aff_d, meta_d, gt = apply_injections(vol, aff, meta, ["drop-file:14"])

    dcm_ordered = write_phantom_dicom(
        vol_d, (2.0, 2.0, 2.0), meta_d, tmp_path / "dcm_ordered", oblique=True, dicom_ops=gt["dicom_ops"], seed=7
    )
    dcm_shuffled = write_phantom_dicom(
        vol_d,
        (2.0, 2.0, 2.0),
        meta_d,
        tmp_path / "dcm_shuffled",
        oblique=True,
        shuffle_instances=True,
        dicom_ops=gt["dicom_ops"],
        seed=7,
    )

    r_ord = assess_path(dcm_ordered, preset="t1w-3d")
    r_shuf = assess_path(dcm_shuffled, preset="t1w-3d")

    hdr = _check(r_ord, "missing_slice_header")
    assert hdr["status"] == "fail"
    assert hdr["value"]["missing_estimated"] == 1
    assert any(f["kind"] == "missing_slice_gap" and f["missing_estimated"] == 1 for f in hdr["findings"])
    assert r_ord.payload["input"]["grid_regular"] is False

    # Shuffling InstanceNumbers must yield identical check statuses and missing slice findings
    assert _check(r_shuf, "missing_slice_header")["value"] == hdr["value"]
    assert r_shuf.payload["verdict"] == r_ord.payload["verdict"]


def test_dicom_duplicate_position_and_enhanced_mr(tmp_path: Path) -> None:
    vol, aff, meta = generate_phantom(shape=(64, 64, 28), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=9)
    # Duplicate position in classic DICOM
    vol_dp, _, meta_dp, gt_dp = apply_injections(vol, aff, meta, ["duplicate-pos:12"])
    dcm_dup = write_phantom_dicom(
        vol_dp, (2.0, 2.0, 2.0), meta_dp, tmp_path / "dcm_dup", dicom_ops=gt_dp["dicom_ops"], seed=9
    )
    r_dup = assess_path(dcm_dup, preset="t1w-3d")
    hdr_dup = _check(r_dup, "missing_slice_header")
    assert hdr_dup["status"] == "fail"
    assert hdr_dup["value"]["duplicate_positions"] == 1
    assert any(f["kind"] == "duplicate_slice_position" and f["identical_pixels"] for f in hdr_dup["findings"])

    # Enhanced MR multi-frame DICOM with dropped frame
    vol_e, _, meta_e, gt_e = apply_injections(vol, aff, meta, ["drop-file:10"])
    dcm_enh = write_phantom_dicom(
        vol_e, (2.0, 2.0, 2.0), meta_e, tmp_path / "dcm_enh", enhanced=True, oblique=True, dicom_ops=gt_e["dicom_ops"], seed=9
    )
    r_enh = assess_path(dcm_enh, preset="t1w-3d")
    hdr_enh = _check(r_enh, "missing_slice_header")
    assert hdr_enh["status"] == "fail"
    assert hdr_enh["value"]["missing_estimated"] == 1


# =============================================================================
# 3. Missing slices & slice integrity: Image-level (NIfTI)
# =============================================================================
def test_nifti_zero_corrupt_deleted_duplicate_interleave_and_truncation(tmp_path: Path) -> None:
    vol, aff, meta = generate_phantom(shape=(64, 64, 36), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=19)

    # Zeroed interior slice
    v_z, a_z, m_z, _ = apply_injections(vol, aff, meta, ["zero-slice:18"])
    r_z = assess_path(write_phantom_nifti(v_z, a_z, m_z, tmp_path / "zero.nii.gz")[0], preset="t1w-3d")
    assert _check(r_z, "blank_slice")["status"] == "fail"
    assert any(f["slice"] == 18 for f in _check(r_z, "blank_slice")["findings"])

    # Corrupted single slice -> 2-hop disambiguates as corrupted_single_slice
    v_c, a_c, m_c, _ = apply_injections(vol, aff, meta, ["corrupt-slice:18"])
    r_c = assess_path(write_phantom_nifti(v_c, a_c, m_c, tmp_path / "corrupt.nii.gz")[0], preset="t1w-3d")
    disc_c = _check(r_c, "slice_discontinuity")
    assert disc_c["status"] in ("warn", "fail")
    assert any(f["kind"] == "corrupted_single_slice" and f["slice"] == 18 for f in disc_c["findings"])

    # Deleted slab of slices from NIfTI (off the ellipsoid symmetry equator) -> image discontinuity gap
    v_del, a_del, m_del, _ = apply_injections(vol, aff, meta, ["delete-slice:12:4"])
    # Also test without SliceTiming mismatch by updating SliceTiming
    m_del_clean = dict(m_del)
    m_del_clean["SliceTiming"] = m_del["SliceTiming"][: v_del.shape[2]]
    r_del = assess_path(write_phantom_nifti(v_del, a_del, m_del_clean, tmp_path / "del.nii.gz")[0], preset="t1w-3d")
    disc_del = _check(r_del, "slice_discontinuity")
    assert disc_del["status"] in ("warn", "fail")
    assert any(
        f["kind"] == "suspected_missing_slice_gap" and abs(f["slice"] - 11) <= 1 for f in disc_del["findings"]
    )

    # Duplicated adjacent slice
    v_dup, a_dup, m_dup, _ = apply_injections(vol, aff, meta, ["duplicate-slice:16"])
    r_dup = assess_path(write_phantom_nifti(v_dup, a_dup, m_dup, tmp_path / "dup.nii.gz")[0], preset="t1w-3d")
    assert _check(r_dup, "duplicate_slice")["status"] == "fail"
    assert any(f["slices"] == [16, 17] for f in _check(r_dup, "duplicate_slice")["findings"])

    # Interleaved odd-slice attenuation
    v_il, a_il, m_il, _ = apply_injections(vol, aff, meta, ["interleave-drop:0.72"])
    r_il = assess_path(write_phantom_nifti(v_il, a_il, m_il, tmp_path / "il.nii.gz")[0], preset="t1w-3d")
    assert _check(r_il, "interleave_modulation")["status"] == "fail"

    # Slab truncation: opt-in only!
    v_tr, a_tr, m_tr, _ = apply_injections(vol, aff, meta, ["truncate-top:12"])
    tr_nii, _ = write_phantom_nifti(v_tr, a_tr, m_tr, tmp_path / "trunc.nii.gz")
    r_tr_off = assess_path(tr_nii, preset="t1w-3d")
    assert _check(r_tr_off, "slab_truncation")["status"] == "skipped"
    prof_on = get_preset("t1w-3d")
    prof_on["geometry"]["expect_unclipped_ends"] = True
    prof_on["checks"]["slab_truncation"]["severity"] = "fail"
    prof_path = tmp_path / "trunc_prof.yaml"
    prof_path.write_text(yaml.safe_dump(prof_on), encoding="utf-8")
    r_tr_on = assess_path(tr_nii, profile_path=prof_path)
    assert _check(r_tr_on, "slab_truncation")["status"] == "fail"


def test_4d_temporal_slice_dropout(tmp_path: Path) -> None:
    vol, aff, meta = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=8, seed=31)
    v_td, a_td, m_td, _ = apply_injections(vol, aff, meta, ["temporal-drop:4:12:0.55"])
    nii, _ = write_phantom_nifti(v_td, a_td, m_td, tmp_path / "epi_drop.nii.gz")
    rep = assess_path(nii, preset="epi-bold")
    chk = _check(rep, "temporal_slice_dropout")
    assert chk["status"] == "fail"
    assert any(f["volume"] == 4 and f["slice"] == 12 for f in chk["findings"])


# =============================================================================
# 4. Localised quality effects + localisation + dose response
# =============================================================================
def test_local_signal_void_and_coil_dropout(tmp_path: Path) -> None:
    vol, aff, meta = generate_phantom(shape=(64, 64, 36), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=51)
    v_void, a_void, m_void, gt = apply_injections(vol, aff, meta, ["signal-void:0.15"])
    nii, _ = write_phantom_nifti(v_void, a_void, m_void, tmp_path / "void.nii.gz")
    rep = assess_path(nii, preset="t1w-3d")
    chk = _check(rep, "local_signal_void")
    assert chk["status"] == "fail"
    assert len(chk["findings"]) >= 1
    # Check spatial localisation near injected void center (0.3*64, 0.3*64, 0.5*36) = (19.2, 19.2, 18)
    gt_center = np.asarray(gt["injections"][0]["center_vox"])
    found_center = np.asarray(chk["findings"][0]["centroid_vox"])
    assert np.linalg.norm(found_center - gt_center) < 12.0


def test_local_noise_elevation_including_zeroed_air(tmp_path: Path) -> None:
    vol, aff, meta = generate_phantom(shape=(64, 64, 36), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=61)
    # Test with zeroed air background too!
    v_n, a_n, m_n, gt = apply_injections(vol, aff, meta, ["local-noise:5.0", "zero-air"])
    nii, _ = write_phantom_nifti(v_n, a_n, m_n, tmp_path / "noise_zero_air.nii.gz")
    rep = assess_path(nii, preset="t1w-3d")

    assert rep.payload["tiling"]["has_air_background"] is False
    # Ghosting must cleanly skip when air is zeroed
    assert _check(rep, "pe_ghosting")["status"] == "skipped"
    # Local noise must still catch the quadrant elevation!
    chk = _check(rep, "local_noise")
    assert chk["status"] == "fail"
    bbox = gt["injections"][0]["bbox_vox"]
    cx, cy, cz = chk["findings"][0]["centroid_vox"]
    assert bbox[0] - 8 <= cx <= bbox[1] + 8
    assert bbox[2] - 8 <= cy <= bbox[3] + 8


def test_local_blur_and_pe_motion_anisotropy(tmp_path: Path) -> None:
    vol, aff, meta = generate_phantom(shape=(64, 64, 36), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=71, pe_axis=0)

    # Localised Gaussian blur patch
    v_b, a_b, m_b, gt = apply_injections(vol, aff, meta, ["local-blur:3.5"], pe_axis=0)
    r_b = assess_path(write_phantom_nifti(v_b, a_b, m_b, tmp_path / "blur.nii.gz")[0], preset="t1w-3d")
    chk_b = _check(r_b, "local_blur")
    assert chk_b["status"] in ("warn", "fail")
    bbox = gt["injections"][0]["bbox_vox"]
    cx, cy, _ = chk_b["findings"][0]["centroid_vox"]
    assert bbox[0] - 10 <= cx <= bbox[1] + 10
    assert bbox[2] - 10 <= cy <= bbox[3] + 10

    # Directional PE motion blur
    v_m, a_m, m_m, _ = apply_injections(vol, aff, meta, ["pe-motion:3.0"], pe_axis=0)
    r_m = assess_path(write_phantom_nifti(v_m, a_m, m_m, tmp_path / "pemotion.nii.gz")[0], preset="t1w-3d")
    chk_m = _check(r_m, "local_blur")
    assert chk_m["status"] == "fail"
    assert any(f.get("kind") == "pe_directional_motion_blur" for f in chk_m["findings"])


def test_rf_spike_and_zipper_line(tmp_path: Path) -> None:
    vol, aff, meta = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=81)

    # RF k-space spike on slice 16
    v_s, a_s, m_s, _ = apply_injections(vol, aff, meta, ["rf-spike:16:0.16"])
    r_s = assess_path(write_phantom_nifti(v_s, a_s, m_s, tmp_path / "spike.nii.gz")[0], preset="t1w-3d")
    chk_s = _check(r_s, "rf_spike")
    assert chk_s["status"] == "fail"
    assert any(f["slice"] == 16 for f in chk_s["findings"])

    # Column zipper on slice 14 at col 32
    v_z, a_z, m_z, _ = apply_injections(vol, aff, meta, ["zipper:14:32"])
    r_z = assess_path(write_phantom_nifti(v_z, a_z, m_z, tmp_path / "zipper.nii.gz")[0], preset="t1w-3d")
    chk_z = _check(r_z, "zipper_line")
    assert chk_z["status"] == "fail"
    assert any(f["slice"] == 14 and f["axis"] == "col" and f["index"] == 32 for f in chk_z["findings"])


def test_pe_ghosting_axis_swap_and_gibbs_ringing(tmp_path: Path) -> None:
    # PE along axis 0
    vol0, aff0, meta0 = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=91, pe_axis=0)
    vg0, ag0, mg0, _ = apply_injections(vol0, aff0, meta0, ["pe-ghost:0.14"], pe_axis=0)
    rg0 = assess_path(write_phantom_nifti(vg0, ag0, mg0, tmp_path / "ghost_pe0.nii.gz")[0], preset="t1w-3d")
    assert _check(rg0, "pe_ghosting")["status"] == "fail"

    # Swap metadata PE axis to 1 (ghost is actually on axis 0 -> RO null cancels it!)
    mg0_swapped = dict(mg0)
    mg0_swapped["PhaseEncodingDirection"] = "j"
    rg0_swap = assess_path(write_phantom_nifti(vg0, ag0, mg0_swapped, tmp_path / "ghost_swap.nii.gz")[0], preset="t1w-3d")
    assert _check(rg0_swap, "pe_ghosting")["status"] == "pass"

    # Gibbs ringing via k-space truncation (default severity='info', escalates to 'warn' when configured)
    vgib, agib, mgib, _ = apply_injections(vol0, aff0, mg0, ["gibbs-ringing:0.42"], pe_axis=0)
    gib_nii, _ = write_phantom_nifti(vgib, agib, mgib, tmp_path / "gibbs.nii.gz")
    rgib = assess_path(gib_nii, preset="t1w-3d")
    chk_g = _check(rgib, "local_gibbs")
    assert chk_g["status"] == "info" and len(chk_g["findings"]) > 0
    p_gw = get_preset("t1w-3d")
    p_gw["checks"]["local_gibbs"]["severity"] = "warn"
    assert _check(assess(load_series(gib_nii), p_gw), "local_gibbs")["status"] == "warn"


# =============================================================================
# 5. Determinism, Scale Invariance, Dose-Response, Protocol Conformance, Calibration
# =============================================================================
def test_scale_invariance_and_byte_identical_outputs(tmp_path: Path) -> None:
    vol, aff, meta = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=101)
    v_def, a_def, m_def, _ = apply_injections(vol, aff, meta, ["signal-void:0.20", "rf-spike:15:0.16"])
    nii1, _ = write_phantom_nifti(v_def, a_def, m_def, tmp_path / "s1.nii.gz")
    nii1000, _ = write_phantom_nifti(v_def * 1000.0, a_def, m_def, tmp_path / "s1000.nii.gz")

    r1 = assess_path(nii1, preset="t1w-3d")
    r1000 = assess_path(nii1000, preset="t1w-3d")

    # Scaling intensities by 1000x must produce identical check statuses & values
    assert r1.payload["verdict"] == r1000.payload["verdict"]
    for c1, c2 in zip(r1.payload["checks"], r1000.payload["checks"]):
        assert c1["status"] == c2["status"], f"Scale invariance broken on {c1['id']}"

    # Two runs of write_outputs must be byte-for-byte identical
    o1, o2 = tmp_path / "out1", tmp_path / "out2"
    write_outputs(r1, o1, write_maps=True, write_html=True)
    write_outputs(r1, o2, write_maps=True, write_html=True)
    for rel in (
        "report.json",
        "slices.tsv",
        "tiles.tsv",
        "report.html",
        "maps/local_noise_log_ratio.nii.gz",
        "maps/local_relative_field.nii.gz",
        "maps/local_rf_spike_energy.nii.gz",
    ):
        assert (o1 / rel).read_bytes() == (o2 / rel).read_bytes(), f"Non-deterministic bytes in {rel}"


def test_dose_response_monotonicity(tmp_path: Path) -> None:
    vol, aff, meta = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=111)
    # Stronger local noise multiplier -> monotonically higher peak z-score
    zs = []
    for mult in (2.5, 4.5, 7.0):
        vn, an, mn, _ = apply_injections(vol, aff, meta, [f"local-noise:{mult}"])
        r = assess_path(write_phantom_nifti(vn, an, mn, tmp_path / f"dose_{mult}.nii.gz")[0], preset="t1w-3d")
        zs.append(float(_check(r, "local_noise")["value"]))
    assert zs[0] < zs[1] < zs[2], f"Expected monotonic dose-response, got {zs}"


def test_protocol_conformance_extends_and_strict_schema(tmp_path: Path) -> None:
    # Unknown key must fail strict schema validation
    bad_prof = tmp_path / "bad.yaml"
    bad_prof.write_text("profile_version: 1\nname: bad\nunknown_key: 123\n", encoding="utf-8")
    with pytest.raises(ProfileValidationError):
        load_profile(bad_prof)

    # Custom protocol extending preset:t1w-3d with TR, slice count, and metadata regex rules
    vol, aff, meta = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=121)
    good_nii, _ = write_phantom_nifti(vol, aff, meta, tmp_path / "good.nii.gz")
    series = load_series(good_nii)
    drafted = init_profile_from_series(series, name="site-mprage", preset="t1w-3d")
    drafted["acquisition"]["metadata_rules"] = {"SeriesDescription": {"regex": "^synthetic_t1w$"}}
    prof_path = tmp_path / "site.yaml"
    prof_path.write_text(yaml.safe_dump(drafted), encoding="utf-8")

    # Good scan passes custom protocol
    r_good = assess_path(good_nii, profile_path=prof_path)
    assert r_good.payload["verdict"] == "PASS"
    assert _check(r_good, "acquisition_conformance")["status"] == "pass"

    # Protocol mismatch (TR off by 50%) fails acquisition_conformance
    vm, am, mm, _ = apply_injections(vol, aff, meta, ["protocol-mismatch"])
    bad_nii, _ = write_phantom_nifti(vm, am, mm, tmp_path / "wrong_tr.nii.gz")
    r_bad = assess_path(bad_nii, profile_path=prof_path)
    assert _check(r_bad, "acquisition_conformance")["status"] == "fail"
    assert r_bad.payload["verdict"] == "FAIL"


def test_calibration_end_to_end_and_hash_guard(tmp_path: Path) -> None:
    from scipy import ndimage

    ref_paths = []
    for seed in (201, 202, 203, 204):
        vol, aff, meta = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=seed)
        nii, _ = write_phantom_nifti(vol, aff, meta, tmp_path / f"ref_{seed}.nii.gz")
        ref_paths.append(nii)

    # Use default mode='auto' from preset directly (exact documented init-profile -> calibrate -> run flow)
    prof = get_preset("t1w-3d")
    prof_path = tmp_path / "cal_prof.yaml"
    prof_path.write_text(yaml.safe_dump(prof), encoding="utf-8")

    baseline = calibrate_protocol(ref_paths, prof, min_scans=3)
    assert baseline["n_reference_scans"] == 4
    assert baseline["leave_one_out_fpr"] == 0.0
    base_path = tmp_path / "baseline.json"
    base_path.write_text(json.dumps(baseline), encoding="utf-8")

    # Duplicate reference scans must be rejected
    with pytest.raises(ValueError, match="Duplicate reference scans"):
        calibrate_protocol([ref_paths[0], ref_paths[0], ref_paths[1]], prof, min_scans=3)

    # Held-out clean scan passes under calibrated baseline
    vol_test, aff_test, meta_test = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=299)
    test_clean, _ = write_phantom_nifti(vol_test, aff_test, meta_test, tmp_path / "test_clean.nii.gz")
    r_ok = assess_path(test_clean, profile_path=prof_path, baseline=load_baseline(base_path))
    assert r_ok.payload["verdict"] == "PASS"
    assert _check(r_ok, "local_noise")["extra"]["mode_used"] == "baseline"

    # Poisoned baseline MUST change the verdict of a clean scan to FAIL
    poisoned = json.loads(json.dumps(baseline))
    for m_obj in poisoned["metrics"].values():
        m_obj["global"]["median"] = -100.0
        m_obj["global"]["sigma"] = 0.01
        for b_obj in m_obj["spatial_bins"].values():
            b_obj["median"] = -100.0
            b_obj["sigma"] = 0.01
    r_poison = assess_path(test_clean, profile_path=prof_path, baseline=poisoned)
    assert r_poison.payload["verdict"] == "FAIL"

    # Globally noisy scan fails under calibrated baseline (even though noise is uniform across tiles!)
    vol_noisy, aff_n, meta_n = generate_phantom(
        shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), noise_sigma=0.08, seed=305
    )
    test_gnoise, _ = write_phantom_nifti(vol_noisy, aff_n, meta_n, tmp_path / "test_gnoise.nii.gz")
    r_gnoise = assess_path(test_gnoise, profile_path=prof_path, baseline=load_baseline(base_path))
    assert _check(r_gnoise, "local_noise")["status"] == "fail"

    # Globally blurred scan fails under calibrated baseline
    vol_gblur = ndimage.gaussian_filter(vol_test, sigma=(2.5, 2.5, 0.5))
    test_gblur, _ = write_phantom_nifti(vol_gblur, aff_test, meta_test, tmp_path / "test_gblur.nii.gz")
    r_gblur = assess_path(test_gblur, profile_path=prof_path, baseline=load_baseline(base_path))
    assert _check(r_gblur, "local_blur")["status"] == "fail"

    # Mismatched profile must be rejected
    with pytest.raises(ValueError, match="profile_sha256"):
        assess_path(test_clean, preset="t2w-2d", baseline=load_baseline(base_path))


def test_cli_subcommands_and_exit_codes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert cli_main(["selftest"]) == 0
    assert cli_main(["list-metrics", "--json"]) == 0
    assert cli_main(["list-presets"]) == 0

    clean_nii = tmp_path / "cli_clean.nii.gz"
    assert cli_main(["phantom", "--contrast", "t1w", "--shape", "64,64,32", "--voxel", "2,2,2", "--out", str(clean_nii)]) == 0
    assert cli_main(["run", str(clean_nii), "--preset", "t1w-3d", "--out", str(tmp_path / "out_clean"), "--html", "--write-maps"]) == 0

    bad_nii = tmp_path / "cli_bad.nii.gz"
    assert cli_main(["phantom", "--shape", "64,64,32", "--voxel", "2,2,2", "--inject", "zero-slice:16", "--out", str(bad_nii)]) == 0
    assert cli_main(["run", str(bad_nii), "--preset", "t1w-3d", "--out", str(tmp_path / "out_bad")]) == 1

    # Invalid input returns exit code 3
    assert cli_main(["run", str(tmp_path / "nonexistent.nii.gz"), "--out", str(tmp_path / "out_err")]) == 3

    # Unexpected internal exception must return exit code 3 (never 1)
    import protoqc.cli as cli_mod

    def _boom(_args):
        raise RuntimeError("simulated internal bug")

    monkeypatch.setattr(cli_mod, "_cmd_list_presets", _boom)
    assert cli_main(["list-presets"]) == 3


# =============================================================================
# 6. Round 1 Council Regression Tests (real scans, DICOM/Enhanced MR, 4D, schema)
# =============================================================================
def test_real_nibabel_scans_do_not_false_fail() -> None:
    data_dir = Path(nib.__file__).resolve().parent / "tests" / "data"
    for fname in ("example4d.nii.gz", "anatomical.nii"):
        rep = assess_path(data_dir / fname, preset="generic-3d")
        assert rep.payload["verdict"] != "FAIL", (
            f"False FAIL on real scan {fname}: "
            f"{[c for c in rep.payload['checks'] if c['status'] == 'fail']}"
        )
        assert _check(rep, "zipper_line")["status"] != "fail"


def test_enhanced_mr_affine_metadata_and_single_frame(tmp_path: Path) -> None:
    vol, aff, meta = generate_phantom(shape=(48, 48, 20), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=311)
    dcm_classic = write_phantom_dicom(
        vol, (2.0, 2.0, 2.0), meta, tmp_path / "classic_obl", oblique=True, enhanced=False, seed=311
    )
    dcm_enh = write_phantom_dicom(
        vol, (2.0, 2.0, 2.0), meta, tmp_path / "enh_obl", oblique=True, enhanced=True, seed=311
    )
    s_classic = load_series(dcm_classic)
    s_enh = load_series(dcm_enh)

    assert np.allclose(s_enh.affine, s_classic.affine, atol=1e-4)
    assert s_enh.pe_axis == 0  # COLUMN -> axis 0
    assert s_enh.metadata.get("RepetitionTimeMs") == pytest.approx(2300.0, rel=1e-3)
    assert s_enh.metadata.get("EchoTimeMs") == pytest.approx(2.98, rel=1e-2)
    assert s_enh.metadata.get("FlipAngle") == pytest.approx(9.0, rel=1e-3)

    # Single-frame Enhanced MR must parse functional groups AND run assess() without IndexError
    dcm_single = write_phantom_dicom(
        vol[:, :, :1], (2.0, 2.0, 2.0), meta, tmp_path / "enh_1f", oblique=True, enhanced=True, seed=312
    )
    # Also attach MultiValue InversionTimes in MRModifierSequence to verify MultiValue extraction
    import pydicom
    from pydicom.dataset import Dataset
    from pydicom.sequence import Sequence as DcmSeq

    enh_file = dcm_single / "enhanced_mr.dcm"
    ds_1f = pydicom.dcmread(str(enh_file))
    mod_ds = Dataset()
    mod_ds.InversionTimes = [900.0, 1800.0]
    ds_1f.SharedFunctionalGroupsSequence[0].MRModifierSequence = DcmSeq([mod_ds])
    ds_1f.save_as(str(enh_file))

    s_single = load_series(dcm_single)
    assert s_single.source_format == "dicom"
    assert s_single.pe_axis == 0
    assert s_single.metadata.get("RepetitionTimeMs") == pytest.approx(2300.0, rel=1e-3)
    assert s_single.metadata.get("InversionTimeMs") == pytest.approx(900.0, rel=1e-3)
    r_single = assess(s_single, get_preset("t1w-3d"))
    assert r_single.payload["verdict"] in ("PASS", "WARN", "FAIL", "UNAVAILABLE")


def test_dicom_header_edge_cases_and_mosaic_rejection(tmp_path: Path) -> None:
    import pydicom

    vol, aff, meta = generate_phantom(shape=(48, 48, 12), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=401)

    # 1. Missing IPP/IOP with require_header_positions=True -> UNAVAILABLE + exit 2 under --strict-evidence
    dcm_nopos = write_phantom_dicom(vol, (2.0, 2.0, 2.0), meta, tmp_path / "nopos", seed=401)
    for f in sorted(dcm_nopos.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        del ds.ImagePositionPatient
        del ds.ImageOrientationPatient
        ds.InstanceNumber = ""  # Also verify empty integer tags don't crash
        ds.AcquisitionNumber = ""
        ds.save_as(str(f))
    prof = get_preset("t1w-3d")
    prof["checks"]["missing_slice_header"]["require_header_positions"] = True
    s_nopos = load_series(dcm_nopos)
    r_nopos = assess(s_nopos, prof)
    assert _check(r_nopos, "missing_slice_header")["status"] == "unavailable"
    assert exit_code_for_report(r_nopos, strict_evidence=True) == 2

    # 2. All-duplicate stack (all slices share identical IPP) -> FAIL duplicate_slice_position
    dcm_alldup = write_phantom_dicom(vol, (2.0, 2.0, 2.0), meta, tmp_path / "alldup", seed=402)
    for f in sorted(dcm_alldup.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        ds.ImagePositionPatient = [0.0, 0.0, 0.0]
        ds.save_as(str(f))
    r_alldup = assess_path(dcm_alldup, preset="t1w-3d")
    hdr_ad = _check(r_alldup, "missing_slice_header")
    assert hdr_ad["status"] == "fail"
    assert hdr_ad["value"]["duplicate_positions"] >= 1

    # 3. 90-degree in-plane rotation (same normal, rotated row/col vectors) -> FAIL orientation_mismatch
    dcm_rot = write_phantom_dicom(vol, (2.0, 2.0, 2.0), meta, tmp_path / "rot90", seed=403)
    files_rot = sorted(dcm_rot.glob("*.dcm"))
    ds_mid = pydicom.dcmread(str(files_rot[5]))
    ds_mid.ImageOrientationPatient = [0.0, 1.0, 0.0, -1.0, 0.0, 0.0]  # Same normal [0,0,1], rotated 90 deg
    ds_mid.save_as(str(files_rot[5]))
    r_rot = assess_path(dcm_rot, preset="t1w-3d")
    hdr_rot = _check(r_rot, "missing_slice_header")
    assert hdr_rot["status"] == "fail"
    assert any(f["kind"] == "orientation_inconsistency" for f in hdr_rot["findings"])

    # 4. Misaligned equal-length multi-volume groups -> FAIL group_position_mismatch + grid_regular=False
    dcm_mis = write_phantom_dicom(vol[:, :, :6], (2.0, 2.0, 2.0), meta, tmp_path / "misaligned", seed=404)
    for idx, f in enumerate(sorted(dcm_mis.glob("*.dcm"))):
        ds = pydicom.dcmread(str(f))
        if idx < 3:
            ds.AcquisitionNumber = 1
            ds.ImagePositionPatient = [0.0, 0.0, float(idx * 2.0)]
        else:
            ds.AcquisitionNumber = 2
            ds.ImagePositionPatient = [0.0, 0.0, float((idx - 3) * 2.0 + 2.0)]  # Shifted by +2 mm!
        ds.save_as(str(f))
    r_mis = assess_path(dcm_mis, preset="t1w-3d")
    hdr_mis = _check(r_mis, "missing_slice_header")
    assert hdr_mis["status"] == "fail"
    assert any(f["kind"] == "group_position_mismatch" for f in hdr_mis["findings"])
    assert r_mis.payload["input"]["grid_regular"] is False

    # 5. Siemens MOSAIC must be rejected cleanly with InputLoadError
    dcm_mos = write_phantom_dicom(vol[:, :, :2], (2.0, 2.0, 2.0), meta, tmp_path / "mosaic", seed=405)
    for f in sorted(dcm_mos.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        ds.ImageType = ["ORIGINAL", "PRIMARY", "M", "ND", "MOSAIC"]
        ds.save_as(str(f))
    with pytest.raises(InputLoadError, match="MOSAIC"):
        load_series(dcm_mos)


def test_4d_later_volume_defects_and_insufficient_dwi_shells(tmp_path: Path) -> None:
    vol, aff, meta = generate_phantom(
        shape=(48, 48, 20), voxel_sizes_mm=(2.0, 2.0, 2.0), contrast="epi", n_volumes=5, seed=501
    )

    # 1. RF spike ONLY in later volume t=3 must FAIL rf_spike
    v_sp = vol.copy()
    v3_sp, _, _, _ = apply_injections(v_sp[:, :, :, 3], aff, meta, ["rf-spike:10:0.18"])
    v_sp[:, :, :, 3] = v3_sp
    r_sp = assess_path(write_phantom_nifti(v_sp, aff, meta, tmp_path / "epi_spike_t3.nii.gz")[0], preset="epi-bold")
    chk_sp = _check(r_sp, "rf_spike")
    assert chk_sp["status"] == "fail"
    assert any(f.get("volume") == 3 and f.get("slice") == 10 for f in chk_sp["findings"])

    # 2. All-NaN slice ONLY in later volume t=2 must FAIL blank_slice
    v_nan = vol.copy()
    v_nan[:, :, 9, 2] = np.nan
    r_nan = assess_path(write_phantom_nifti(v_nan, aff, meta, tmp_path / "epi_nan_t2.nii.gz")[0], preset="epi-bold")
    chk_bl = _check(r_nan, "blank_slice")
    assert chk_bl["status"] == "fail"
    assert any(f.get("volume") == 2 and f.get("slice") == 9 for f in chk_bl["findings"])

    # 3. 4D DWI where every b-shell has < 4 volumes -> temporal_slice_dropout is unavailable (NOT pass!)
    nii_dwi, _ = write_phantom_nifti(vol, aff, meta, tmp_path / "dwi_small_shells.nii.gz")
    bval_p = tmp_path / "dwi_small_shells.bval"
    bval_p.write_text("0 0 500 500 1000 1000 2000 2000\n", encoding="utf-8")
    r_dwi = assess_path(nii_dwi, preset="dwi-4d", bval_path=bval_p)
    assert _check(r_dwi, "temporal_slice_dropout")["status"] == "unavailable"

    # Provenance: changing .bval MUST alter input_sha256
    bval_p2 = tmp_path / "dwi_small_shells_alt.bval"
    bval_p2.write_text("0 500 500 500 1000 1000 2000 2000\n", encoding="utf-8")
    s1 = load_series(nii_dwi, bval_path=bval_p)
    s2 = load_series(nii_dwi, bval_path=bval_p2)
    assert s1.input_sha256 != s2.input_sha256


def test_sagittal_init_profile_validation_severity_and_conformance_types(tmp_path: Path) -> None:
    # 1. Sagittal NIfTI (slice_axis=0, PE=j -> native axis 1) round-trips through init-profile without collision
    vol, aff, meta = generate_phantom(shape=(32, 64, 64), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=601)
    meta_sag = dict(meta)
    meta_sag["SliceEncodingDirection"] = "i"
    meta_sag["PhaseEncodingDirection"] = "j"
    meta_sag["SliceTiming"] = [round(z * 0.05, 4) for z in range(32)]
    sag_nii, _ = write_phantom_nifti(vol, aff, meta_sag, tmp_path / "sagittal.nii.gz")
    s_sag = load_series(sag_nii)
    assert s_sag.slice_axis == 0 and s_sag.pe_axis_native == 1
    drafted = init_profile_from_series(s_sag, name="sag-proto", preset="t1w-3d")
    sag_prof = tmp_path / "sag.yaml"
    sag_prof.write_text(yaml.safe_dump(drafted), encoding="utf-8")
    r_sag = assess_path(sag_nii, profile_path=sag_prof)
    assert r_sag.payload["input"]["slice_axis"] == 0
    assert r_sag.payload["input"]["pe_axis_native"] == 1

    # 2. Strict profile value validation rejects bad types, out-of-range percentiles, and inverted thresholds
    for bad_patch in (
        {"checks": {"local_noise": {"edge_exclude_percentile": 120}}},
        {"checks": {"local_noise": {"warn_z": "4"}}},
        {"checks": {"local_noise": {"warn_z": 6.0, "fail_z": 4.0}}},
        {"checks": {"local_noise": {"min_cluster_tiles": True}}},
    ):
        p = get_preset("t1w-3d")
        for k, v in bad_patch["checks"]["local_noise"].items():
            p["checks"]["local_noise"][k] = v
        bp = tmp_path / "bad_val.yaml"
        bp.write_text(yaml.safe_dump(p), encoding="utf-8")
        with pytest.raises(ProfileValidationError):
            load_profile(bp)

    # 3. severity='info', required=True, and non-numeric conformance rules
    vol3, aff3, meta3 = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=602)
    meta3["ImageType"] = ["ORIGINAL", "PRIMARY"]
    nii3, _ = write_phantom_nifti(vol3, aff3, meta3, tmp_path / "conf.nii.gz")
    p_info = get_preset("t1w-3d")
    p_info["acquisition"]["missing_policy"] = "skip"
    p_info["acquisition"]["metadata_rules"] = {
        "ImageType": {"value": ["ORIGINAL", "PRIMARY"]},
        "Manufacturer": {"min": 1, "severity": "info"},  # Non-numeric vs min -> info, no crash!
        "MissingRequiredTag": {"required": True, "severity": "info"},
    }
    p_info_path = tmp_path / "info_prof.yaml"
    p_info_path.write_text(yaml.safe_dump(p_info), encoding="utf-8")
    r_info = assess_path(nii3, profile_path=p_info_path)
    assert r_info.payload["verdict"] == "PASS"  # info does NOT degrade PASS to WARN!
    assert r_info.payload["summary"]["info"] >= 1
    assert _check(r_info, "acquisition_conformance")["status"] == "info"

    # Required tag with default severity=fail must fail even under missing_policy=skip
    p_req = get_preset("t1w-3d")
    p_req["acquisition"]["missing_policy"] = "skip"
    p_req["acquisition"]["metadata_rules"] = {"MissingRequiredTag": {"required": True}}
    r_req = assess(load_series(nii3), p_req)
    assert _check(r_req, "acquisition_conformance")["status"] == "fail"


def test_defaced_mask_affine_meter_units_and_stale_output_cleanup(tmp_path: Path) -> None:
    # 1. Defaced planar zero-cut passes when geometry.defaced=True
    vol, aff, meta = generate_phantom(shape=(64, 64, 36), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=701)
    v_df, a_df, m_df, _ = apply_injections(vol, aff, meta, ["defaced"])
    df_nii, _ = write_phantom_nifti(v_df, a_df, m_df, tmp_path / "defaced.nii.gz")
    p_df = get_preset("t1w-3d")
    p_df["geometry"]["defaced"] = True
    r_df = assess(load_series(df_nii), p_df)
    assert _check(r_df, "local_signal_void")["status"] == "pass"

    # 2. NIfTI meter spatial units normalized to mm
    img_m = nib.Nifti1Image(vol.astype(np.float32), aff * np.diag([0.001, 0.001, 0.001, 1.0]))
    img_m.header.set_xyzt_units("meter", "sec")
    meter_nii = tmp_path / "meter.nii.gz"
    nib.save(img_m, str(meter_nii))
    s_m = load_series(meter_nii)
    assert np.allclose(s_m.voxel_sizes_mm, (2.0, 2.0, 2.0), atol=1e-3)

    # 3. External mask: affine mismatch rejected; valid relative mask recorded in mask_sha256
    clean_nii, _ = write_phantom_nifti(vol, aff, meta, tmp_path / "for_mask.nii.gz")
    mask_arr = (vol > np.percentile(vol, 60)).astype(np.uint8)
    bad_mask = tmp_path / "bad_mask.nii.gz"
    nib.save(nib.Nifti1Image(mask_arr, aff + np.diag([0.5, 0.0, 0.0, 0.0])), str(bad_mask))
    with pytest.raises(InputLoadError, match="affine"):
        assess_path(clean_nii, preset="t1w-3d", mask_path=bad_mask)

    prof_dir = tmp_path / "pdir"
    prof_dir.mkdir()
    good_mask = prof_dir / "rel_mask.nii.gz"
    nib.save(nib.Nifti1Image(mask_arr, aff), str(good_mask))
    p_m = get_preset("t1w-3d")
    p_m["mask"]["method"] = "file"
    p_m["mask"]["file"] = "rel_mask.nii.gz"  # Relative to profile directory!
    p_m_path = prof_dir / "with_mask.yaml"
    p_m_path.write_text(yaml.safe_dump(p_m), encoding="utf-8")
    r_m = assess_path(clean_nii, profile_path=p_m_path)
    assert r_m.payload["input"]["mask_sha256"] is not None

    # 4. Stale protoqc artifacts are removed while unrelated user files in maps/ are preserved
    out_dir = tmp_path / "reuse_out"
    write_outputs(r_m, out_dir, write_maps=True, write_html=True)
    user_map = out_dir / "maps" / "handdrawn_mask.nii.gz"
    user_map.write_bytes(b"user-owned-data")
    assert (out_dir / "maps" / "local_noise_log_ratio.nii.gz").is_file()
    assert (out_dir / "report.html").is_file()
    write_outputs(r_m, out_dir, write_maps=False, write_html=False)
    assert not (out_dir / "maps" / "local_noise_log_ratio.nii.gz").exists()
    assert user_map.is_file() and user_map.read_bytes() == b"user-owned-data"
    assert not (out_dir / "report.html").exists()


# =============================================================================
# 7. Round 2 Council Regression Tests (geometry, 4D noise, baselines, DICOM 3D)
# =============================================================================
def test_round2_dicom_3d_geometry_strict_evidence_and_dedup(tmp_path: Path) -> None:
    import pydicom

    vol, aff, meta = generate_phantom(shape=(48, 48, 8), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=801)

    # 1. Missing IOP on ONE frame must still return UNAVAILABLE under require_header_positions + strict_evidence
    dcm_1iop = write_phantom_dicom(vol, (2.0, 2.0, 2.0), meta, tmp_path / "miss1iop", seed=801)
    files_1 = sorted(dcm_1iop.glob("*.dcm"))
    ds_one = pydicom.dcmread(str(files_1[3]))
    del ds_one.ImageOrientationPatient
    ds_one.save_as(str(files_1[3]))
    prof_strict = get_preset("t1w-3d")
    prof_strict["checks"]["missing_slice_header"]["require_header_positions"] = True
    r_1iop = assess(load_series(dcm_1iop), prof_strict)
    assert _check(r_1iop, "missing_slice_header")["status"] == "unavailable"
    assert exit_code_for_report(r_1iop, strict_evidence=True) == 2

    # 2. Cross-group 10 mm in-plane translation -> FAIL + grid_regular=False
    dcm_shift = write_phantom_dicom(vol[:, :, :6], (2.0, 2.0, 2.0), meta, tmp_path / "inplane_shift", seed=802)
    for idx, f in enumerate(sorted(dcm_shift.glob("*.dcm"))):
        ds = pydicom.dcmread(str(f))
        if idx < 3:
            ds.AcquisitionNumber = 1
            ds.ImagePositionPatient = [0.0, 0.0, float(idx * 2.0)]
        else:
            ds.AcquisitionNumber = 2
            ds.ImagePositionPatient = [10.0, 0.0, float((idx - 3) * 2.0)]
        ds.save_as(str(f))
    r_shift = assess_path(dcm_shift, preset="t1w-3d")
    assert _check(r_shift, "missing_slice_header")["status"] == "fail"
    assert r_shift.payload["input"]["grid_regular"] is False

    # 3. Cross-group 90-deg in-plane rotation -> FAIL + grid_regular=False
    dcm_xrot = write_phantom_dicom(vol[:, :, :6], (2.0, 2.0, 2.0), meta, tmp_path / "xrot90", seed=803)
    for idx, f in enumerate(sorted(dcm_xrot.glob("*.dcm"))):
        ds = pydicom.dcmread(str(f))
        if idx < 3:
            ds.AcquisitionNumber = 1
            ds.ImagePositionPatient = [0.0, 0.0, float(idx * 2.0)]
        else:
            ds.AcquisitionNumber = 2
            ds.ImagePositionPatient = [0.0, 0.0, float((idx - 3) * 2.0)]
            ds.ImageOrientationPatient = [0.0, 1.0, 0.0, -1.0, 0.0, 0.0]
        ds.save_as(str(f))
    r_xrot = assess_path(dcm_xrot, preset="t1w-3d")
    assert _check(r_xrot, "missing_slice_header")["status"] == "fail"
    assert r_xrot.payload["input"]["grid_regular"] is False

    # 4. Within-group in-plane origin shift -> FAIL + grid_regular=False
    dcm_drift = write_phantom_dicom(vol[:, :, :6], (2.0, 2.0, 2.0), meta, tmp_path / "drift", seed=804)
    for idx, f in enumerate(sorted(dcm_drift.glob("*.dcm"))):
        ds = pydicom.dcmread(str(f))
        ds.ImagePositionPatient = [float(idx * 2.0), 0.0, float(idx * 2.0)]
        ds.save_as(str(f))
    r_drift = assess_path(dcm_drift, preset="t1w-3d")
    assert _check(r_drift, "missing_slice_header")["status"] == "fail"
    assert r_drift.payload["input"]["grid_regular"] is False

    # 5. Confirmed missing slice gap below fail_missing_count -> WARN (never PASS!)
    vol_g, _, meta_g, gt_g = apply_injections(vol, aff, meta, ["drop-file:4"])
    dcm_gap = write_phantom_dicom(vol_g, (2.0, 2.0, 2.0), meta_g, tmp_path / "gap_warn", dicom_ops=gt_g["dicom_ops"], seed=805)
    prof_f2 = get_preset("t1w-3d")
    prof_f2["checks"]["missing_slice_header"]["fail_missing_count"] = 2
    r_gap_w = assess(load_series(dcm_gap), prof_f2)
    assert _check(r_gap_w, "missing_slice_header")["status"] == "warn"

    # 6. Copying DICOM files under reversed filenames yields IDENTICAL input_sha256
    dcm_a = write_phantom_dicom(vol, (2.0, 2.0, 2.0), meta, tmp_path / "copy_a", seed=806)
    dcm_b = tmp_path / "copy_b"
    dcm_b.mkdir()
    src_files = sorted(dcm_a.glob("*.dcm"))
    for i, sf in enumerate(reversed(src_files)):
        (dcm_b / f"renamed_{i:04d}.dcm").write_bytes(sf.read_bytes())
    assert load_series(dcm_a).input_sha256 == load_series(dcm_b).input_sha256

    # 7. Non-overlapping AcquisitionNumber concatenations merge into a single regular volume
    dcm_cat = write_phantom_dicom(vol, (2.0, 2.0, 2.0), meta, tmp_path / "concat", seed=807)
    for idx, f in enumerate(sorted(dcm_cat.glob("*.dcm"))):
        ds = pydicom.dcmread(str(f))
        ds.AcquisitionNumber = 1 if idx % 2 == 0 else 2
        ds.save_as(str(f))
    s_cat = load_series(dcm_cat)
    assert s_cat.data.ndim == 3 and s_cat.data.shape[2] == 8 and s_cat.grid_regular is True


def test_round2_baseline_bval_dwi_and_profile_hardening(tmp_path: Path) -> None:
    # 1. Explicit mode='baseline' without a baseline returns UNAVAILABLE (never silent intra fallback)
    vol, aff, meta = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=901)
    nii, _ = write_phantom_nifti(vol, aff, meta, tmp_path / "base_test.nii.gz")
    p_base = get_preset("t1w-3d")
    p_base["checks"]["local_noise"]["mode"] = "baseline"
    r_nobase = assess(load_series(nii), p_base, baseline=None)
    assert _check(r_nobase, "local_noise")["status"] == "unavailable"

    # 2. Empty/null profile_sha256 in baseline is rejected; empty calibration evidence is rejected
    with pytest.raises(ValueError, match="profile_sha256"):
        assess(load_series(nii), p_base, baseline={"profile_sha256": "", "metrics": {"log_noise_proxy": {"global": {"count": 1, "median": 0.0, "sigma": 0.1}}}})
    zero_paths = []
    for i in range(3):
        # Distinct non-positive constant volumes (distinct image hashes, zero foreground tiles)
        zp, _ = write_phantom_nifti(np.full((32, 32, 16), -float(i), dtype=np.float32), aff, meta, tmp_path / f"z_{i}.nii.gz")
        zero_paths.append(zp)
    with pytest.raises(ValueError, match="insufficient tile evidence"):
        calibrate_protocol(zero_paths, get_preset("t1w-3d"), min_scans=3)

    # 3. Invalid .bval (non-finite or count mismatch) raises InputLoadError
    vol4, aff4, meta4 = generate_phantom(shape=(48, 48, 16), voxel_sizes_mm=(2.0, 2.0, 2.0), contrast="t1w", n_volumes=5, seed=902)
    nii4, _ = write_phantom_nifti(vol4, aff4, meta4, tmp_path / "dwi5.nii.gz")
    bad_bval_len = tmp_path / "bad_len.bval"
    bad_bval_len.write_text("0 0 1000 1000 1000 1000 1000 1000\n", encoding="utf-8")
    with pytest.raises(InputLoadError, match="bval count"):
        load_series(nii4, bval_path=bad_bval_len)
    bad_bval_nan = tmp_path / "bad_nan.bval"
    bad_bval_nan.write_text("0 nan 1000 1000 1000\n", encoding="utf-8")
    with pytest.raises(InputLoadError, match="Non-finite"):
        load_series(nii4, bval_path=bad_bval_nan)

    # 4. NaN slice in a 1-volume shell MUST fail temporal_slice_dropout (not escape shell gate!)
    vol4_nan = vol4.copy()
    vol4_nan[:, :, 8, 0] = np.nan
    nii4_nan, _ = write_phantom_nifti(vol4_nan, aff4, meta4, tmp_path / "dwi5_nan.nii.gz")
    bval_1b0 = tmp_path / "one_b0.bval"
    bval_1b0.write_text("0 1000 1000 1000 1000\n", encoding="utf-8")
    r_dwi_nan = assess_path(nii4_nan, preset="dwi-4d", bval_path=bval_1b0)
    assert _check(r_dwi_nan, "temporal_slice_dropout")["status"] == "fail"
    # DWI with only 1 b=0 volume must NOT compute repeat_diff_sigma across b=1000 directions
    assert "repeat_diff_sigma" not in _check(r_dwi_nan, "local_noise")["extra"]

    # 5. Profile validation rejects bool version, NaN in list value, axis collision, scalar mask
    for raw_text in (
        "profile_version: true\nname: bad\n",
        "profile_version: 1\nname: bad\ngeometry:\n  slice_axis: '0'\n  phase_encode_axis: i\n",
        "profile_version: 1\nname: bad\nmask: scalar_not_dict\n",
        "profile_version: 1\nname: bad\nacquisition:\n  metadata_rules:\n    Foo:\n      value: [.nan]\n",
    ):
        bp = tmp_path / "bad_r2.yaml"
        bp.write_text(raw_text, encoding="utf-8")
        with pytest.raises(ProfileValidationError):
            load_profile(bp)

    # 6. Parent-relative mask.file via extends resolves relative to parent AND profile_sha256 is portable
    parent_dir = tmp_path / "parent_dir"
    child_dir = tmp_path / "child_dir"
    parent_dir.mkdir()
    child_dir.mkdir()
    mask_arr = (vol > np.percentile(vol, 60)).astype(np.uint8)
    nib.save(nib.Nifti1Image(mask_arr, aff), str(parent_dir / "shared_mask.nii.gz"))
    parent_p = parent_dir / "parent.yaml"
    parent_p.write_text(
        yaml.safe_dump({"profile_version": 1, "name": "parent", "mask": {"method": "file", "file": "shared_mask.nii.gz"}}),
        encoding="utf-8",
    )
    child_p = child_dir / "child.yaml"
    child_p.write_text(
        yaml.safe_dump({"profile_version": 1, "name": "child", "extends": str(parent_p)}),
        encoding="utf-8",
    )
    loaded_child = load_profile(child_p)
    assert Path(loaded_child["mask"]["file"]).is_file()
    # Moving the resolved path directory must preserve profile_sha256
    moved = json.loads(json.dumps(loaded_child))
    moved["mask"]["file"] = "/some/other/dir/shared_mask.nii.gz"
    assert profile_sha256(loaded_child) == profile_sha256(moved)


def test_round2_multigeometry_specificity_and_4d_noise_invariance(tmp_path: Path) -> None:
    # Multi-geometry clean phantom specificity sweep (0 FAILs across all geometries)
    for contrast, preset, shape, vox in (
        ("epi", "epi-bold", (48, 48, 24), (3.0, 3.0, 3.0)),
        ("t1w", "t1w-3d", (64, 64, 40), (1.5, 1.5, 1.5)),
        ("t1w", "t1w-3d", (48, 48, 32), (3.0, 3.0, 3.0)),
        ("t2w", "t2w-2d", (64, 64, 24), (2.0, 2.0, 4.0)),
    ):
        vol, aff, meta = generate_phantom(shape=shape, voxel_sizes_mm=vox, contrast=contrast, seed=77)
        p, _ = write_phantom_nifti(vol, aff, meta, tmp_path / f"spec_{preset}_{shape[0]}_{vox[0]}.nii.gz")
        r = assess_path(p, preset=preset)
        assert r.payload["verdict"] != "FAIL", f"Unexpected FAIL on {preset} {shape} {vox}: {r.payload['checks']}"

    # 4D 12-volume calibration vs 3-volume test with identical noise must PASS
    refs = []
    for s in (10, 20, 30):
        v, a, m = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), contrast="t1w", n_volumes=12, seed=s)
        refs.append(write_phantom_nifti(v, a, m, tmp_path / f"ref12_{s}.nii.gz")[0])
    prof = get_preset("t1w-3d")
    base = calibrate_protocol(refs, prof, min_scans=3)
    assert base["leave_one_out_fpr"] == 0.0
    v3, a3, m3 = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), contrast="t1w", n_volumes=3, seed=99)
    p3, _ = write_phantom_nifti(v3, a3, m3, tmp_path / "test3.nii.gz")
    r3 = assess_path(p3, preset="t1w-3d", baseline=base)
    assert r3.payload["verdict"] == "PASS"


# =============================================================================
# 8. Round 3 Council Regression Tests
# =============================================================================
def test_round3_dicom_half_drop_pixel_spacing_single_slice_and_scalar_iop(tmp_path: Path) -> None:
    import pydicom

    vol, aff, meta = generate_phantom(shape=(48, 48, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=1001)

    # 1. Deleting every other slice (2x SpacingBetweenSlices) MUST FAIL with missing_estimated=15
    dcm_half = write_phantom_dicom(vol, (2.0, 2.0, 2.0), meta, tmp_path / "half_drop", oblique=True, seed=1001)
    for idx, f in enumerate(sorted(dcm_half.glob("*.dcm"))):
        if idx % 2 == 1:
            f.unlink()
    r_half = assess_path(dcm_half, preset="t1w-3d")
    hdr_half = _check(r_half, "missing_slice_header")
    assert hdr_half["status"] == "fail"
    assert hdr_half["value"]["missing_estimated"] == 15

    # 2. Missing PixelSpacing on frame 0 MUST FAIL header QC and set grid_regular=False
    dcm_ps = write_phantom_dicom(vol[:, :, :8], (2.0, 2.0, 2.0), meta, tmp_path / "miss_ps", seed=1002)
    f0 = sorted(dcm_ps.glob("*.dcm"))[0]
    ds0 = pydicom.dcmread(str(f0))
    del ds0.PixelSpacing
    ds0.save_as(str(f0))
    r_ps = assess_path(dcm_ps, preset="t1w-3d")
    assert _check(r_ps, "missing_slice_header")["status"] == "fail"
    assert r_ps.payload["input"]["grid_regular"] is False

    # 3. Shifted single-slice temporal groups (1 slice per group, 10 mm in-plane shift) -> FAIL
    dcm_1sl = write_phantom_dicom(vol[:, :, :2], (2.0, 2.0, 2.0), meta, tmp_path / "shift_1sl", seed=1003)
    f_1sl = sorted(dcm_1sl.glob("*.dcm"))
    ds_a = pydicom.dcmread(str(f_1sl[0]))
    ds_a.AcquisitionNumber = 1
    ds_a.ImagePositionPatient = [0.0, 0.0, 0.0]
    ds_a.save_as(str(f_1sl[0]))
    ds_b = pydicom.dcmread(str(f_1sl[1]))
    ds_b.AcquisitionNumber = 2
    ds_b.ImagePositionPatient = [10.0, 0.0, 0.0]
    ds_b.save_as(str(f_1sl[1]))
    r_1sl = assess_path(dcm_1sl, preset="t1w-3d")
    assert _check(r_1sl, "missing_slice_header")["status"] == "fail"
    assert r_1sl.payload["input"]["grid_regular"] is False

    # 4. Malformed scalar ImageOrientationPatient must not crash with TypeError
    dcm_iop = write_phantom_dicom(vol[:, :, :4], (2.0, 2.0, 2.0), meta, tmp_path / "scalar_iop", seed=1004)
    fi0 = sorted(dcm_iop.glob("*.dcm"))[0]
    dsi = pydicom.dcmread(str(fi0))
    dsi.ImageOrientationPatient = 1.0
    dsi.save_as(str(fi0))
    p_strict = get_preset("t1w-3d")
    p_strict["checks"]["missing_slice_header"]["require_header_positions"] = True
    r_iop = assess(load_series(dcm_iop), p_strict)
    assert _check(r_iop, "missing_slice_header")["status"] == "unavailable"


def test_round3_large_noise_blur_patches_and_tiny_volume(tmp_path: Path) -> None:
    # Large noise patch (WITHOUT zero-air) and blur patch across multiple seeds & shapes
    for shape in ((64, 64, 36), (64, 64, 40)):
        for seed in (11, 44, 71):
            vol, aff, meta = generate_phantom(shape=shape, voxel_sizes_mm=(2.0, 2.0, 2.0), seed=seed)
            vn, an, mn, _ = apply_injections(vol, aff, meta, ["local-noise:5.0"], seed=seed + 100)
            rn = assess_path(write_phantom_nifti(vn, an, mn, tmp_path / f"ln_{shape[2]}_{seed}.nii.gz")[0], preset="t1w-3d")
            assert _check(rn, "local_noise")["status"] == "fail"

            vb, ab, mb, _ = apply_injections(vol, aff, meta, ["local-blur:3.0"], seed=seed + 100)
            rb = assess_path(write_phantom_nifti(vb, ab, mb, tmp_path / f"lb_{shape[2]}_{seed}.nii.gz")[0], preset="t1w-3d")
            assert _check(rb, "local_blur")["status"] == "fail"

    # Tiny (2, 3, 1) FOV volume must not emit nan or RuntimeWarning
    tiny = np.ones((2, 3, 1), dtype=np.float32) * 100.0
    tiny_nii = tmp_path / "tiny.nii.gz"
    nib.save(nib.Nifti1Image(tiny, np.eye(4)), str(tiny_nii))
    p_fov = get_preset("t1w-3d")
    p_fov["mask"]["method"] = "fov"
    r_tiny = assess(load_series(tiny_nii), p_fov)
    assert "nan" not in _check(r_tiny, "local_noise")["message"].lower()


def test_round3_baseline_mask_binding_strict_evidence_and_short_4d_nan(tmp_path: Path) -> None:
    vol, aff, meta = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=1101)
    nii_ref1, _ = write_phantom_nifti(vol, aff, meta, tmp_path / "r1.nii.gz")
    v2, a2, m2 = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=1102)
    nii_ref2, _ = write_phantom_nifti(v2, a2, m2, tmp_path / "r2.nii.gz")

    # 1. Explicit baseline mode on all-zero scan MUST return UNAVAILABLE (not skipped/PASS)
    zero_nii, _ = write_phantom_nifti(np.zeros((32, 32, 16), dtype=np.float32), aff, meta, tmp_path / "zero.nii.gz")
    p_only_base = get_preset("t1w-3d")
    for cname, ccfg in p_only_base["checks"].items():
        ccfg["enabled"] = cname in ("local_noise", "local_gibbs")
    p_only_base["checks"]["local_noise"]["mode"] = "baseline"
    p_only_base["checks"]["local_gibbs"]["mode"] = "baseline"
    r_zero_b = assess(load_series(zero_nii), p_only_base, baseline=None)
    assert _check(r_zero_b, "local_noise")["status"] == "unavailable"
    assert _check(r_zero_b, "local_gibbs")["status"] == "unavailable"
    assert r_zero_b.payload["verdict"] == "UNAVAILABLE"

    # 2. Calibration requires evidence from EVERY reference scan (1 usable + 1 blank -> rejected)
    with pytest.raises(ValueError, match="insufficient tile evidence"):
        calibrate_protocol([nii_ref1, zero_nii], get_preset("t1w-3d"), min_scans=2)

    # 3. Baseline binds mask_sha256: swapping mask content with same filename MUST be rejected!
    dir_a = tmp_path / "mask_a"
    dir_b = tmp_path / "mask_b"
    dir_a.mkdir()
    dir_b.mkdir()
    mask_a = (vol > 0.25 * float(np.max(vol))).astype(np.uint8)
    mask_b = (vol > 0.45 * float(np.max(vol))).astype(np.uint8)
    nib.save(nib.Nifti1Image(mask_a, aff), str(dir_a / "roi.nii.gz"))
    nib.save(nib.Nifti1Image(mask_b, aff), str(dir_b / "roi.nii.gz"))
    p_a = get_preset("t1w-3d")
    p_a["mask"]["method"] = "file"
    p_a["mask"]["file"] = str(dir_a / "roi.nii.gz")
    base_masked = calibrate_protocol([nii_ref1, nii_ref2], p_a, min_scans=2)
    assert base_masked["mask_sha256"] is not None
    # Running with mask_b (different content, same basename) must fail mask_sha256 check
    p_b_path = dir_b / "prof.yaml"
    p_b = get_preset("t1w-3d")
    p_b["mask"]["method"] = "file"
    p_b["mask"]["file"] = "roi.nii.gz"
    p_b_path.write_text(yaml.safe_dump(p_b), encoding="utf-8")
    with pytest.raises(ValueError, match="mask_sha256"):
        assess_path(nii_ref1, profile_path=p_b_path, baseline=base_masked)

    # 4. In-memory assess() validates baseline identically to load_baseline (spatial_bins: null -> ValueError)
    bad_base = json.loads(json.dumps(base_masked))
    bad_base["metrics"]["log_noise_proxy"]["spatial_bins"] = None
    with pytest.raises(ValueError, match="spatial_bins"):
        assess(load_series(nii_ref1), p_a, baseline=bad_base, external_mask=mask_a, mask_sha256=base_masked["mask_sha256"])

    # 5. Short 2-volume 4D scan with NaN plane MUST FAIL temporal_slice_dropout even if blank_slice disabled
    v2vol, a2vol, m2vol = generate_phantom(shape=(48, 48, 16), voxel_sizes_mm=(2.0, 2.0, 2.0), contrast="t1w", n_volumes=2, seed=1103)
    v2vol[:, :, 8, 1] = np.nan
    nii_2v, _ = write_phantom_nifti(v2vol, a2vol, m2vol, tmp_path / "short4d_nan.nii.gz")
    p_noblank = get_preset("epi-bold")
    p_noblank["checks"]["blank_slice"]["enabled"] = False
    r_2v = assess(load_series(nii_2v), p_noblank)
    assert _check(r_2v, "temporal_slice_dropout")["status"] == "fail"

    # 6. metadata_rules with null value must be skipped (not fail)
    p_null_meta = get_preset("t1w-3d")
    p_null_meta["acquisition"]["metadata_rules"] = {"Manufacturer": None}
    r_nm = assess(load_series(nii_ref1), p_null_meta)
    assert _check(r_nm, "acquisition_conformance")["status"] == "skipped"


# =============================================================================
# 9. Round 4 Council Regression Tests
# =============================================================================
def test_round4_dicom_pixel_spacing_zero_slice_axis_and_sbs_gap(tmp_path: Path) -> None:
    import pydicom

    vol, aff, meta = generate_phantom(shape=(48, 48, 20), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=1201)

    # 1. Invalid non-positive PixelSpacing=[0, 2] MUST FAIL header QC, set grid_regular=False,
    #    and never crash write_outputs(..., write_maps=True) with singular affine!
    dcm_ps0 = write_phantom_dicom(vol[:, :, :8], (2.0, 2.0, 2.0), meta, tmp_path / "ps_zero", seed=1201)
    for f in sorted(dcm_ps0.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        ds.PixelSpacing = [0.0, 2.0]
        ds.save_as(str(f))
    r_ps0 = assess_path(dcm_ps0, preset="t1w-3d")
    assert _check(r_ps0, "missing_slice_header")["status"] == "fail"
    assert r_ps0.payload["input"]["grid_regular"] is False
    write_outputs(r_ps0, tmp_path / "out_ps0", write_maps=True, write_html=True)

    # 2. Incompatible DICOM slice_axis override ('0') raises InputLoadError
    dcm_ok = write_phantom_dicom(vol[:, :, :8], (2.0, 2.0, 2.0), meta, tmp_path / "dcm_ok", seed=1202)
    with pytest.raises(InputLoadError, match="axis 2"):
        load_series(dcm_ok, slice_axis_spec="0")

    # 3. Profile acquisition.slice_spacing_mm=2 MUST NOT suppress SpacingBetweenSlices=3 discrepancy!
    dcm_sbs3 = write_phantom_dicom(vol[:, :, :8], (2.0, 2.0, 2.0), meta, tmp_path / "sbs3", seed=1203)
    for f in sorted(dcm_sbs3.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        ds.SpacingBetweenSlices = 3.0
        ds.save_as(str(f))
    p_sp2 = get_preset("t1w-3d")
    p_sp2["acquisition"]["slice_spacing_mm"] = 2.0
    r_sbs3 = assess(load_series(dcm_sbs3), p_sp2)
    hdr_sbs3 = _check(r_sbs3, "missing_slice_header")
    assert hdr_sbs3["status"] == "warn"
    assert any(f["kind"] == "spacing_header_discrepancy" for f in hdr_sbs3["findings"])

    # 4. Vendor gap-only SpacingBetweenSlices=1 (SliceThickness=5, centers 6 mm apart) -> WARN, NOT FAIL!
    v20, a20, m20 = generate_phantom(shape=(48, 48, 20), voxel_sizes_mm=(2.0, 2.0, 6.0), contrast="t2w", seed=1204)
    m20["SliceThickness"] = 5.0
    m20["SpacingBetweenSlices"] = 1.0
    dcm_gap_sbs = write_phantom_dicom(v20, (2.0, 2.0, 6.0), m20, tmp_path / "gap_sbs", seed=1204)
    r_gsbs = assess_path(dcm_gap_sbs, preset="t2w-2d")
    hdr_gsbs = _check(r_gsbs, "missing_slice_header")
    assert hdr_gsbs["status"] == "warn"
    assert hdr_gsbs["value"]["missing_estimated"] == 0
    assert any(f["kind"] == "spacing_header_discrepancy" for f in hdr_gsbs["findings"])


def test_round4_coarse_specificity_high_z_profile_respect_and_min_scans(tmp_path: Path) -> None:
    # 1. Clean coarse (48,48,60) at 2.0/2.5mm + (128,128,20) t2w-2d must have 0 FAILs
    for vox in ((2.5, 2.5, 2.5), (2.0, 2.0, 2.0)):
        for seed in (301, 517, 733):
            v, a, m = generate_phantom(shape=(48, 48, 60), voxel_sizes_mm=vox, seed=seed)
            r = assess_path(write_phantom_nifti(v, a, m, tmp_path / f"c48_{vox[0]}_{seed}.nii.gz")[0], preset="t1w-3d")
            assert r.payload["verdict"] != "FAIL", f"False FAIL on (48,48,60) vox={vox} seed={seed}: {r.payload['checks']}"

    v_t2, a_t2, m_t2 = generate_phantom(shape=(128, 128, 20), voxel_sizes_mm=(0.8, 0.8, 5.0), contrast="t2w", seed=733)
    r_t2 = assess_path(write_phantom_nifti(v_t2, a_t2, m_t2, tmp_path / "t2_128.nii.gz")[0], preset="t2w-2d")
    assert _check(r_t2, "pe_ghosting")["status"] == "pass"

    # 2. Custom profile with very high warn_z/fail_z must be strictly honored (no fixed fallback override)
    v, a, m = generate_phantom(shape=(64, 64, 36), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=11)
    vn, an, mn, _ = apply_injections(v, a, m, ["local-noise:5.0"], seed=111)
    vb, ab, mb, _ = apply_injections(v, a, m, ["local-blur:3.0"], seed=111)
    p_hi = get_preset("t1w-3d")
    p_hi["checks"]["local_noise"]["warn_z"] = 1_000_000.0
    p_hi["checks"]["local_noise"]["fail_z"] = 1_000_000.0
    p_hi["checks"]["local_blur"]["warn_z"] = 1_000_000.0
    p_hi["checks"]["local_blur"]["fail_z"] = 1_000_000.0
    rn_hi = assess(load_series(write_phantom_nifti(vn, an, mn, tmp_path / "hi_n.nii.gz")[0]), p_hi)
    rb_hi = assess(load_series(write_phantom_nifti(vb, ab, mb, tmp_path / "hi_b.nii.gz")[0]), p_hi)
    assert _check(rn_hi, "local_noise")["status"] == "pass"
    assert _check(rb_hi, "local_blur")["status"] == "pass"
    assert "large_patch_fail_z" in _check(rn_hi, "local_noise")["threshold"]
    assert "large_drop_fail_z" in _check(rb_hi, "local_blur")["threshold"]

    # 3. min_scans < 2 rejected cleanly at entry (not inside LOO)
    ref1, _ = write_phantom_nifti(v, a, m, tmp_path / "single_ref.nii.gz")
    with pytest.raises(ValueError, match="min_scans must be >= 2"):
        calibrate_protocol([ref1], get_preset("t1w-3d"), min_scans=1)


# =============================================================================
# 23. Round 5 hardening: blank short scans, geometry, metadata, blur/noise
# =============================================================================
def test_round5_geometry_blank_metadata_and_duplicate_calibration(tmp_path: Path) -> None:
    import shutil
    import pydicom

    # 1. All-zero 1-slice and 2-slice NIfTI volumes must FAIL blank_slice
    for nz in (1, 2):
        zpath = tmp_path / f"blank_{nz}.nii.gz"
        nib.save(nib.Nifti1Image(np.zeros((64, 64, nz), dtype=np.float32), np.eye(4)), str(zpath))
        rz = assess_path(zpath, preset="generic-3d")
        assert _check(rz, "blank_slice")["status"] == "fail"
        assert rz.payload["verdict"] == "FAIL"

    # 2. Singular NIfTI sform fails header QC (even if sidecar sets spatial_affine_singular=false),
    #    sets grid_regular=False, and skips map writing; NaN voxel sizes / NaN sform never crash JSON output.
    v, a, m = generate_phantom(shape=(32, 32, 16), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=1501)
    sing_aff = np.array([[2, 2, 0, 0], [0, 0, 0, 0], [0, 0, 2, 0], [0, 0, 0, 1]], dtype=np.float64)
    img_s = nib.Nifti1Image(v.astype(np.float32), sing_aff)
    img_s.set_sform(sing_aff, code=1)
    p_sing = tmp_path / "singular.nii.gz"
    nib.save(img_s, str(p_sing))
    (tmp_path / "singular.json").write_text('{"spatial_affine_singular": false}\n', encoding="utf-8")
    rs = assess_path(p_sing, preset="t1w-3d")
    assert rs.series.grid_regular is False
    assert _check(rs, "missing_slice_header")["status"] == "fail"
    out_s = write_outputs(rs, tmp_path / "out_sing", write_maps=True)
    assert not any(k.startswith("map_") for k in out_s)

    img_nan = nib.Nifti1Image(v.astype(np.float32), np.eye(4))
    img_nan.header["qform_code"] = 1
    img_nan.header["sform_code"] = 1
    img_nan.header["srow_x"] = [np.nan, 0.0, 0.0, 0.0]
    img_nan.header["pixdim"][1] = np.nan
    p_nan = tmp_path / "nan_geom.nii"
    with p_nan.open("wb") as fh:
        img_nan.header.write_to(fh)
        fh.write(v.astype(np.float32).tobytes(order="F"))
    p_qdiff = get_preset("t1w-3d")
    p_qdiff["acquisition"]["metadata_rules"] = {"qform_sform_max_diff": {"max": 0.1, "severity": "fail"}}
    validate_profile_dict(p_qdiff)
    r_nan = assess(load_series(p_nan), p_qdiff)
    assert r_nan.series.grid_regular is False
    assert r_nan.series.metadata.get("qform_sform_max_diff") is None
    assert _check(r_nan, "missing_slice_header")["status"] == "fail"
    write_outputs(r_nan, tmp_path / "out_nan", write_maps=True, write_html=True)

    # 3. Non-orthogonal DICOM ImageOrientationPatient fails header QC & sets grid_regular=False
    d_iop = write_phantom_dicom(v, (2.0, 2.0, 2.0), m, tmp_path / "bad_iop", seed=1502)
    for fp in sorted(d_iop.glob("*.dcm")):
        ds = pydicom.dcmread(str(fp))
        ds.ImageOrientationPatient = [1.0, 0.0, 0.0, 0.8, 0.6, 0.0]
        ds.save_as(str(fp))
    riop = assess_path(d_iop, preset="t1w-3d")
    assert riop.series.grid_regular is False
    assert _check(riop, "missing_slice_header")["status"] == "fail"

    # 4. Multivalued DICOM tags (ImageType) preserved for validated acquisition.metadata_rules
    d_mv = write_phantom_dicom(v, (2.0, 2.0, 2.0), m, tmp_path / "mv_meta", seed=1503)
    for fp in sorted(d_mv.glob("*.dcm")):
        ds = pydicom.dcmread(str(fp))
        ds.ImageType = ["ORIGINAL", "PRIMARY", "M"]
        ds.save_as(str(fp))
    pmv = get_preset("t1w-3d")
    pmv["acquisition"]["metadata_rules"] = {"ImageType": {"value": ["ORIGINAL", "PRIMARY", "M"], "severity": "fail"}}
    validate_profile_dict(pmv)
    rmv = assess(load_series(d_mv), pmv)
    assert rmv.series.metadata.get("ImageType") == ["ORIGINAL", "PRIMARY", "M"]
    assert _check(rmv, "acquisition_conformance")["status"] == "pass"
    pmv_bad = get_preset("t1w-3d")
    pmv_bad["acquisition"]["metadata_rules"] = {"ImageType": {"value": ["DERIVED", "SECONDARY"], "severity": "fail"}}
    validate_profile_dict(pmv_bad)
    assert _check(assess(load_series(d_mv), pmv_bad), "acquisition_conformance")["status"] == "fail"

    # 5. DICOM spacing consistency: 2.45/2.0 warns with 0 irregulars, ST=3.5 or 4.0/SBS=2/step=4 fails,
    #    uniform 3mm with rel_tol=0.6 passes header, expected_spacing=4 with SBS=2 records finding
    d_245 = write_phantom_dicom(v, (2.0, 2.0, 2.45), m, tmp_path / "d245", seed=1504)
    for fp in sorted(d_245.glob("*.dcm")):
        ds = pydicom.dcmread(str(fp))
        ds.SpacingBetweenSlices = 2.0
        ds.save_as(str(fp))
    c245 = _check(assess_path(d_245, preset="t1w-3d"), "missing_slice_header")
    assert c245["status"] == "warn"
    assert any(f["kind"] == "spacing_header_discrepancy" for f in c245["findings"])
    assert not any(f["kind"] == "irregular_slice_spacing" for f in c245["findings"])
    assert any("using measured spacing." in w for w in c245["extra"]["warnings"])

    for st_val in (3.0, 3.5, 4.0):
        d_ov = write_phantom_dicom(v, (2.0, 2.0, 4.0), m, tmp_path / f"dov_{st_val}", seed=1505)
        for fp in sorted(d_ov.glob("*.dcm")):
            ds = pydicom.dcmread(str(fp))
            ds.SliceThickness = st_val
            ds.SpacingBetweenSlices = 2.0
            ds.save_as(str(fp))
        assert _check(assess_path(d_ov, preset="t1w-3d"), "missing_slice_header")["status"] == "fail"

    m30 = dict(m, SpacingBetweenSlices=3.0, SliceThickness=3.0)
    d_30 = write_phantom_dicom(v, (2.0, 2.0, 3.0), m30, tmp_path / "d30", seed=1506)
    p30 = get_preset("t1w-3d")
    p30["acquisition"]["slice_spacing_mm"] = {"value": 2.0, "rel_tol": 0.6, "severity": "warn"}
    assert _check(assess(load_series(d_30), p30), "missing_slice_header")["status"] == "pass"

    p40 = get_preset("t1w-3d")
    p40["acquisition"]["slice_spacing_mm"] = 4.0
    c40 = _check(assess(load_series(d_ov), p40), "missing_slice_header")
    assert c40["status"] == "warn" and any(f["kind"] == "spacing_header_discrepancy" for f in c40["findings"])
    assert any("using protocol spacing." in w for w in c40["extra"]["warnings"])

    # 6. Whitespace-only JSON sidecar edits and gzip-recompressed NIfTIs cannot bypass duplicate guard
    import gzip

    p1 = tmp_path / "dup1.nii.gz"
    p2 = tmp_path / "dup2.nii.gz"
    write_phantom_nifti(v, a, m, p1)
    shutil.copy2(p1, p2)
    (tmp_path / "dup1.json").write_text('{"RepetitionTime": 2.0}\n', encoding="utf-8")
    (tmp_path / "dup2.json").write_text('{  "RepetitionTime" :   2.0   }\n\n', encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate"):
        calibrate_protocol([p1, p2], get_preset("t1w-3d"), min_scans=2)

    p3 = tmp_path / "dup3_recompressed.nii.gz"
    raw_nii = gzip.decompress(p1.read_bytes())
    with gzip.GzipFile(filename=str(p3), mode="wb", mtime=123456789) as gf:
        gf.write(raw_nii)
    with pytest.raises(ValueError, match="Duplicate"):
        calibrate_protocol([p1, p3], get_preset("t1w-3d"), min_scans=2)


def test_round5_blur_monotonicity_fail_z_and_multigeometry_specificity(tmp_path: Path) -> None:
    # 1. Real anatomical.nii under t1w-3d must not false FAIL
    anat = Path(nib.__file__).parent / "tests" / "data" / "anatomical.nii"
    r_anat = assess_path(anat, preset="t1w-3d")
    assert r_anat.payload["verdict"] != "FAIL", r_anat.payload["checks"]

    # 2. Clean 2D thick-slice and 2-3 mm EPI geometries must not false FAIL
    for label, kw, preset in (
        ("t2w24", dict(contrast="t2w", shape=(96, 96, 24), voxel_sizes_mm=(1.5, 1.5, 4.0), seed=42), "t2w-2d"),
        ("t2w128", dict(contrast="t2w", shape=(96, 128, 24), voxel_sizes_mm=(1.0, 1.0, 4.5), seed=17), "t2w-2d"),
        ("epi3mm", dict(contrast="epi", shape=(64, 64, 32), voxel_sizes_mm=(3.0, 3.0, 3.0), seed=1), "epi-bold"),
        ("epi2mm", dict(contrast="epi", shape=(96, 96, 60), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=42), "epi-bold"),
    ):
        v, a, m = generate_phantom(**kw)
        r = assess_path(write_phantom_nifti(v, a, m, tmp_path / f"clean_{label}.nii.gz")[0], preset=preset)
        assert r.payload["verdict"] != "FAIL", f"False FAIL on {label}: {r.payload['checks']}"

    # 3. Severe blur (sigma=5, 8) must never drop out and pass
    v0, a0, m0 = generate_phantom(shape=(64, 64, 40), voxel_sizes_mm=(1.5, 1.5, 1.5), seed=42)
    for sig in (2.0, 5.0, 8.0):
        vb, ab, mb, _ = apply_injections(v0, a0, m0, [f"local-blur:{sig}"], seed=142)
        rb = assess_path(write_phantom_nifti(vb, ab, mb, tmp_path / f"blur_{sig}.nii.gz")[0], preset="t1w-3d")
        assert _check(rb, "local_blur")["status"] == "fail"

    # 4. local_blur respects raised fail_z even when warn_z is unchanged
    vb2, ab2, mb2, _ = apply_injections(v0, a0, m0, ["local-blur:2.0"], seed=111)
    pb2 = write_phantom_nifti(vb2, ab2, mb2, tmp_path / "blur_fz.nii.gz")[0]
    p_fz = get_preset("t1w-3d")
    p_fz["checks"]["local_blur"]["fail_z"] = 1_000_000.0
    p_fz["checks"]["local_blur"]["warn_z"] = 2.8
    p_fz["checks"]["local_blur"]["min_edge_width_ratio"] = 1.05
    assert _check(assess(load_series(pb2), p_fz), "local_blur")["status"] != "fail"

    # 5. Coarse (48,48,60) 2 mm large noise and blur defects give at least WARN
    vc, ac, mc = generate_phantom(shape=(48, 48, 60), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=42)
    vnc, aff_nc, mnc, _ = apply_injections(vc, ac, mc, ["local-noise:5.0"], seed=142)
    vbc, aff_bc, mbc, _ = apply_injections(vc, ac, mc, ["local-blur:3.0"], seed=142)
    assert _check(assess_path(write_phantom_nifti(vnc, aff_nc, mnc, tmp_path / "c48_n.nii.gz")[0], preset="t1w-3d"), "local_noise")["status"] in ("warn", "fail")
    assert _check(assess_path(write_phantom_nifti(vbc, aff_bc, mbc, tmp_path / "c48_b.nii.gz")[0], preset="t1w-3d"), "local_blur")["status"] in ("warn", "fail")


# =============================================================================
# 24. Real-world feedback regressions (quantized int16, zero-pad zipper,
#     anatomical cavities, mixed mag+phase DICOM, 4D drift/DWI, air motion)
# =============================================================================
def test_realworld_int16_zero_pad_cavity_and_mixed_mag_phase_dicom(tmp_path: Path) -> None:
    import pydicom
    from pydicom.dataset import Dataset
    from pydicom.sequence import Sequence as DcmSeq

    # 1. Low-amplitude quantized int16 scan (like clinical FLAIR/T1w) must not false-FAIL local_noise
    v, a, m = generate_phantom(shape=(64, 64, 24), voxel_sizes_mm=(1.5, 1.5, 4.0), contrast="t2w", noise_sigma=0.015, seed=2401)
    v_int16 = np.rint(v * 0.25).astype(np.int16)  # ~250 max, low noise -> strong int16 quantization
    p_i16 = tmp_path / "quant_int16.nii.gz"
    nib.save(nib.Nifti1Image(v_int16, a), str(p_i16))
    r_i16 = assess_path(p_i16, preset="flair")
    assert _check(r_i16, "local_noise")["status"] != "fail"

    # 2. Zero-padded FOV border (40% zero columns) must not false-FAIL zipper_line, while a real 1-px zipper still fails
    v2, a2, m2 = generate_phantom(shape=(64, 64, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=2402)
    v_zp = v2.copy()
    v_zp[:, :10, :] = 0.0
    v_zp[:, -10:, :] = 0.0
    p_zp, _ = write_phantom_nifti(v_zp, a2, m2, tmp_path / "zero_pad.nii.gz")
    assert _check(assess_path(p_zp, preset="t1w-3d"), "zipper_line")["status"] == "pass"

    v_zp_zip, _, m_zp_zip, _ = apply_injections(v_zp, a2, m2, ["zipper:12:32"], seed=2403)
    p_zp_zip, _ = write_phantom_nifti(v_zp_zip, a2, m_zp_zip, tmp_path / "zero_pad_zip.nii.gz")
    assert _check(assess_path(p_zp_zip, preset="t1w-3d"), "zipper_line")["status"] == "fail"

    # 3. Zero-intensity interior anatomical cavity (simulating paranasal sinus / FLAIR-nulled ventricle)
    #    must not trigger local_signal_void, while attenuated coil dropout (signal-void:0.15) still fails.
    v_cav = v2.copy()
    v_cav[28:36, 28:36, 10:15] = 0.0
    p_cav, _ = write_phantom_nifti(v_cav, a2, m2, tmp_path / "sinus_cavity.nii.gz")
    assert _check(assess_path(p_cav, preset="flair"), "local_signal_void")["status"] == "pass"

    # 4. Mixed Magnitude + signed Phase Enhanced MR DICOM separates phase from magnitude QC
    v_enh, _, m_enh = generate_phantom(shape=(48, 48, 16), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=2404)
    dcm_dir = write_phantom_dicom(v_enh, (2.0, 2.0, 2.0), m_enh, tmp_path / "mixed_enh", enhanced=True, seed=2404)
    enh_f = dcm_dir / "enhanced_mr.dcm"
    ds = pydicom.dcmread(str(enh_f))
    orig_pix = ds.pixel_array.copy()  # (16, 48, 48)
    rng = np.random.default_rng(2405)
    phase_raw = rng.integers(0, 4096, size=orig_pix.shape, dtype=orig_pix.dtype)
    ds.PixelData = np.concatenate([orig_pix, phase_raw], axis=0).tobytes()
    ds.NumberOfFrames = int(orig_pix.shape[0] * 2)
    orig_pffg = list(ds.PerFrameFunctionalGroupsSequence)
    phase_pffg = []
    for fg in orig_pffg:
        fg_copy = pydicom.Dataset()
        for elem in fg:
            fg_copy.add(elem)
        pt = Dataset()
        pt.RescaleSlope = 1.53455
        pt.RescaleIntercept = -3142.0
        fg_copy.PixelValueTransformationSequence = DcmSeq([pt])
        fc = Dataset()
        fc.TemporalPositionIndex = 2
        fg_copy.FrameContentSequence = DcmSeq([fc])
        phase_pffg.append(fg_copy)
    ds.PerFrameFunctionalGroupsSequence = DcmSeq(orig_pffg + phase_pffg)
    ds.save_as(str(enh_f))

    s_mix = load_series(dcm_dir)
    assert s_mix.data.ndim == 3 and s_mix.data.shape == (48, 48, 16)
    assert float(np.min(s_mix.data)) >= 0.0
    assert any("phase/fieldmap" in w.lower() for w in s_mix.warnings)
    r_mix = assess(s_mix, get_preset("t1w-3d"))
    assert r_mix.payload["verdict"] != "FAIL", r_mix.payload["checks"]


def test_realworld_4d_drift_highb_dwi_and_calibrated_air_motion(tmp_path: Path) -> None:
    # 1. Uniform 18% whole-volume intensity drift must not trigger single-slice temporal_slice_dropout
    vol4, aff4, meta4 = generate_phantom(shape=(48, 48, 20), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=8, seed=2501)
    v_drift = vol4.copy()
    v_drift[:, :, :, 5] *= 0.82
    p_drift, _ = write_phantom_nifti(v_drift, aff4, meta4, tmp_path / "epi_drift.nii.gz")
    assert _check(assess_path(p_drift, preset="epi-bold"), "temporal_slice_dropout")["status"] == "pass"

    # 2. High-b (b=1500) 25% directional anisotropy modulation does not false-FAIL DWI temporal_slice_dropout
    v_dwi = vol4.copy()
    v_dwi[:, :, 10, 5] *= 0.75
    p_dwi, _ = write_phantom_nifti(v_dwi, aff4, meta4, tmp_path / "dwi_aniso.nii.gz")
    bval_p = tmp_path / "dwi_aniso.bval"
    bval_p.write_text("0 1500 1500 1500 1500 1500 1500 1500\n", encoding="utf-8")
    assert _check(assess_path(p_dwi, preset="dwi-4d", bval_path=bval_p), "temporal_slice_dropout")["status"] == "pass"

    # 3. Calibrated air_motion_p90 catches elevated background motion energy while clean scans pass
    refs = []
    for seed in (2510, 2511, 2512):
        v, a, m = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), noise_sigma=0.015, seed=seed)
        refs.append(write_phantom_nifti(v, a, m, tmp_path / f"am_ref_{seed}.nii.gz")[0])
    prof = get_preset("t1w-3d")
    base = calibrate_protocol(refs, prof, min_scans=3)
    assert "log_air_motion_p90" in base["metrics"]
    assert base["leave_one_out_fpr"] == 0.0

    # Inject 3x air-background motion energy (preserving interior signal) -> must FAIL local_blur via air motion
    v_mot, a_mot, m_mot = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), noise_sigma=0.015, seed=2599)
    rng = np.random.default_rng(2599)
    air_mask = v_mot < np.percentile(v_mot, 40)
    v_mot[air_mask] += np.abs(rng.normal(0.0, 80.0, size=int(np.count_nonzero(air_mask))))
    p_mot, _ = write_phantom_nifti(v_mot, a_mot, m_mot, tmp_path / "am_motion.nii.gz")
    r_mot = assess_path(p_mot, preset="t1w-3d", baseline=base)
    chk_blur = _check(r_mot, "local_blur")
    assert chk_blur["status"] == "fail"
    assert any(f.get("kind") == "elevated_air_background_signal" for f in chk_blur["findings"])


# =============================================================================
# 12. Fable 5.2 & Astra 6.2 Review Hardening Regression Tests
# =============================================================================
def test_empty_external_mask_and_unavailable_local_checks(tmp_path: Path) -> None:
    vol, aff, meta = generate_phantom(shape=(64, 64, 36), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=51)
    vol_def, aff_def, meta_def, _ = apply_injections(vol, aff, meta, ["signal-void:0.15"], seed=51)
    def_nii, _ = write_phantom_nifti(vol_def, aff_def, meta_def, tmp_path / "defective.nii.gz")

    # 1. Empty all-zero and all-NaN external masks MUST be rejected (never mask defects into PASS!)
    zero_mask = tmp_path / "zero_mask.nii.gz"
    nan_mask = tmp_path / "nan_mask.nii.gz"
    nib.save(nib.Nifti1Image(np.zeros(vol.shape, dtype=np.uint8), aff), str(zero_mask))
    nib.save(nib.Nifti1Image(np.full(vol.shape, np.nan, dtype=np.float32), aff), str(nan_mask))
    with pytest.raises(InputLoadError, match="no positive finite foreground"):
        assess_path(def_nii, preset="t1w-3d", mask_path=zero_mask)
    with pytest.raises(InputLoadError, match="no positive finite foreground"):
        assess_path(def_nii, preset="t1w-3d", mask_path=nan_mask)

    # 2. Negated non-positive scan produces UNAVAILABLE on local checks (not skipped/PASS)
    neg_nii, _ = write_phantom_nifti(-np.abs(vol), aff, meta, tmp_path / "negated.nii.gz")
    p_local = get_preset("t1w-3d")
    for cname, ccfg in p_local["checks"].items():
        ccfg["enabled"] = cname in ("local_noise", "local_blur", "local_signal_void", "local_gibbs")
    r_neg = assess(load_series(neg_nii), p_local)
    assert r_neg.payload["verdict"] == "UNAVAILABLE"
    for cid in ("local_noise", "local_blur", "local_signal_void", "local_gibbs"):
        assert _check(r_neg, cid)["status"] == "unavailable"
    assert exit_code_for_report(r_neg, strict_evidence=True) == 2


def test_sharp_total_void_and_monotonic_deep_void(tmp_path: Path) -> None:
    vol, aff, meta = generate_phantom(shape=(64, 64, 36), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=51)

    # 1. Sharp zero-intensity interior spherical void (r=14 mm) MUST FAIL local_signal_void
    v_sharp = vol.copy()
    zz, yy, xx = np.ogrid[:64, :64, :36]
    dist_mm = np.sqrt(((zz - 32) * 2.0) ** 2 + ((yy - 32) * 2.0) ** 2 + ((xx - 18) * 2.0) ** 2)
    v_sharp[dist_mm <= 14.0] = 0.0
    p_sharp, _ = write_phantom_nifti(v_sharp, aff, meta, tmp_path / "sharp_void.nii.gz")
    r_sharp = assess_path(p_sharp, preset="t1w-3d")
    chk_v = _check(r_sharp, "local_signal_void")
    assert chk_v["status"] == "fail"
    assert any(f.get("kind") == "focal_total_signal_void" for f in chk_v["findings"])

    # 2. Monotonic deep smooth voids: signal-void:0.0, 0.01, 0.15 must ALL FAIL
    for depth in ("0.0", "0.01", "0.15"):
        vd, ad, md, _ = apply_injections(vol, aff, meta, [f"signal-void:{depth}"], seed=51)
        pd, _ = write_phantom_nifti(vd, ad, md, tmp_path / f"void_{depth}.nii.gz")
        rd = assess_path(pd, preset="t1w-3d")
        assert _check(rd, "local_signal_void")["status"] == "fail", f"Expected FAIL for signal-void:{depth}"


def test_dicom_component_separation_and_multiecho_handling(tmp_path: Path) -> None:
    import pydicom
    from pydicom.dataset import Dataset
    from pydicom.sequence import Sequence

    vol, aff, meta = generate_phantom(shape=(48, 48, 12), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=2601)

    # 1. Enhanced MR with explicit MAGNITUDE + unsigned PHASE (RescaleIntercept=0) selects MAGNITUDE only
    dcm_dir = write_phantom_dicom(vol, (2.0, 2.0, 2.0), meta, tmp_path / "enh_mp", enhanced=True, seed=2601)
    dcm_file = dcm_dir / "enhanced_mr.dcm"
    ds = pydicom.dcmread(str(dcm_file))
    mag_frames = ds.pixel_array
    n_f = int(ds.NumberOfFrames)
    # Build unsigned phase frames (0..4095, all non-negative!) + explicit ComplexImageComponent tags
    rng = np.random.default_rng(2601)
    phase_frames = rng.integers(500, 3500, size=mag_frames.shape, dtype=np.uint16)
    new_pffg = []
    for i in range(n_f):
        pf_m = ds.PerFrameFunctionalGroupsSequence[i]
        ft_m = Dataset()
        ft_m.FrameType = ["ORIGINAL", "PRIMARY", "M_FFE", "M", "FFE"]
        ft_m.ComplexImageComponent = "MAGNITUDE"
        pf_m.MRImageFrameTypeSequence = Sequence([ft_m])
        new_pffg.append(pf_m)
    for i in range(n_f):
        pf_p = Dataset()
        pp = Dataset()
        pp.ImagePositionPatient = list(ds.PerFrameFunctionalGroupsSequence[i].PlanePositionSequence[0].ImagePositionPatient)
        pf_p.PlanePositionSequence = Sequence([pp])
        ft_p = Dataset()
        ft_p.FrameType = ["ORIGINAL", "PRIMARY", "PHASE MAP", "P", "FFE"]
        ft_p.ComplexImageComponent = "PHASE"
        pf_p.MRImageFrameTypeSequence = Sequence([ft_p])
        new_pffg.append(pf_p)
    ds.PerFrameFunctionalGroupsSequence = Sequence(new_pffg)
    ds.NumberOfFrames = 2 * n_f
    ds.PixelData = np.concatenate([mag_frames, phase_frames], axis=0).tobytes()
    ds.save_as(str(dcm_file))

    s_mp = load_series(dcm_dir)
    assert s_mp.data.ndim == 3 and s_mp.data.shape == (48, 48, 12)
    assert s_mp.metadata.get("SelectedComponent") == "MAGNITUDE"
    assert any("MAGNITUDE" in w and "PHASE" in w for w in s_mp.warnings)

    # 2. Multi-echo 4D Enhanced MR (2 echoes x 4 dynamics = 8 vols, TE2 attenuated by 0.5x)
    vol4, aff4, meta4 = generate_phantom(shape=(48, 48, 12), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=4, seed=2602)
    vol4 = vol4[:, :, :, :4]
    vol8 = np.concatenate([vol4, vol4 * 0.50], axis=3)
    me_dir = write_phantom_dicom(vol8, (2.5, 2.5, 2.5), meta4, tmp_path / "enh_me", enhanced=True, seed=2602)
    me_file = me_dir / "enhanced_mr.dcm"
    ds_me = pydicom.dcmread(str(me_file))
    for idx_f, pf in enumerate(ds_me.PerFrameFunctionalGroupsSequence):
        t_idx = idx_f // 12
        e_idx = 1 if t_idx < 4 else 2
        dyn_idx = (t_idx % 4) + 1
        fc = Dataset()
        fc.TemporalPositionIndex = dyn_idx
        pf.FrameContentSequence = Sequence([fc])
        ec = Dataset()
        ec.EffectiveEchoTime = 8.2 if e_idx == 1 else 23.2
        pf.MREchoSequence = Sequence([ec])
    ds_me.save_as(str(me_file))

    # Without --echo: warns, separates echoes in temporal_slice_dropout (no false TE2 dropout FAIL!)
    r_me = assess_path(me_dir, preset="epi-bold")
    assert any("--echo" in w for w in r_me.payload["input"]["warnings"])
    chk_td = _check(r_me, "temporal_slice_dropout")
    assert chk_td["status"] == "pass"
    assert len(chk_td["extra"]["evaluated_groups"]) == 2

    # With --echo 1 / --echo 2: selects 4 volumes; --echo 3 raises InputLoadError
    s_e1 = load_series(me_dir, echo_index=1)
    s_e2 = load_series(me_dir, echo_index=2)
    assert s_e1.data.shape == (48, 48, 12, 4)
    assert s_e2.data.shape == (48, 48, 12, 4)
    assert abs(float(s_e1.metadata["EchoTimeMs"]) - 8.2) < 0.01
    assert abs(float(s_e2.metadata["EchoTimeMs"]) - 23.2) < 0.01
    with pytest.raises(InputLoadError, match="out of range"):
        load_series(me_dir, echo_index=3)


def test_transient_4d_pe_ghosting_and_nifti_pixdim_affine_mismatch(tmp_path: Path) -> None:
    # 1. Transient single-volume PE Nyquist ghost in 4D EPI MUST FAIL pe_ghosting and report volume
    vol4, aff4, meta4 = generate_phantom(shape=(64, 64, 20), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=8, seed=2701)
    v_one, _, _, _ = apply_injections(vol4[:, :, :, 3].copy(), aff4, meta4, ["pe-ghost:0.22"], seed=2701)
    vol4[:, :, :, 3] = v_one
    p_ghost4, _ = write_phantom_nifti(vol4, aff4, meta4, tmp_path / "epi_transient_ghost.nii.gz")
    r_g4 = assess_path(p_ghost4, preset="epi-bold")
    chk_g = _check(r_g4, "pe_ghosting")
    assert chk_g["status"] == "fail"
    assert any(f.get("volume") == 3 for f in chk_g["findings"])

    # 2. NIfTI pixdim vs sole coded sform scale mismatch -> FAIL missing_slice_header + affine governs measurements
    vol, aff, meta = generate_phantom(shape=(48, 48, 20), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=2702)
    img = nib.Nifti1Image(vol.astype(np.float32), np.diag([3.0, 3.0, 4.0, 1.0]))
    img.set_qform(np.eye(4), code=0)
    img.set_sform(np.diag([3.0, 3.0, 4.0, 1.0]), code=1)
    img.header["pixdim"][1:4] = [2.0, 2.0, 2.0]
    bad_mm = tmp_path / "pixdim_mismatch.nii.gz"
    nib.save(img, str(bad_mm))
    r_mm = assess_path(bad_mm, preset="t1w-3d")
    chk_h = _check(r_mm, "missing_slice_header")
    assert chk_h["status"] == "fail"
    assert any(f.get("kind") == "pixdim_affine_scale_mismatch" for f in chk_h["findings"])
    assert r_mm.payload["input"]["grid_regular"] is False
    assert r_mm.payload["input"]["voxel_sizes_mm"] == [3.0, 3.0, 4.0]
    written_mm = write_outputs(r_mm, tmp_path / "out_mm", write_maps=True)
    assert not any(k.startswith("map_") for k in written_mm)

    # 3. Complex-valued NIfTI explicitly rejected with InputLoadError
    cplx = (vol.astype(np.float32) + 1j * 0.1 * vol.astype(np.float32)).astype(np.complex64)
    cplx_p = tmp_path / "complex.nii.gz"
    nib.save(nib.Nifti1Image(cplx, aff), str(cplx_p))
    with pytest.raises(InputLoadError, match="Complex-valued NIfTI"):
        load_series(cplx_p)


def test_calibration_and_baseline_hardening(tmp_path: Path) -> None:
    import pydicom
    from protoqc.engine import algorithm_sha256

    refs = []
    for s in (2801, 2802, 2803):
        v, a, m = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=s)
        refs.append(write_phantom_nifti(v, a, m, tmp_path / f"cal_ref_{s}.nii.gz")[0])
    prof = get_preset("t1w-3d")
    base = calibrate_protocol(refs, prof, min_scans=3)
    assert base["algorithm_sha256"] == algorithm_sha256()

    # 1. Renaming profile name/description preserves profile_sha256
    prof_renamed = get_preset("t1w-3d")
    prof_renamed["name"] = "renamed-site-protocol"
    prof_renamed["description"] = "Cosmetic rename"
    assert profile_sha256(prof_renamed) == profile_sha256(prof)
    r_ren = assess(load_series(refs[0]), prof_renamed, baseline=base)
    assert r_ren.payload["verdict"] != "FAIL"

    # 2. Corrupt/failing reference scan rejected by calibrate_protocol unless overridden
    v_bad, a_bad, m_bad = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=2804)
    v_sp, a_sp, m_sp, _ = apply_injections(v_bad, a_bad, m_bad, ["rf-spike:12:0.25"], seed=2804)
    bad_ref, _ = write_phantom_nifti(v_sp, a_sp, m_sp, tmp_path / "bad_ref.nii.gz")
    with pytest.raises(ValueError, match="failed QC during calibration"):
        calibrate_protocol([refs[0], refs[1], bad_ref], prof, min_scans=3)
    base_ov = calibrate_protocol([refs[0], refs[1], bad_ref], prof, min_scans=3, allow_failing_references=True)
    assert base_ov["warnings"]
    # Baseline warnings must be surfaced in assess() report warnings
    r_ov = assess(load_series(refs[0]), prof, baseline=base_ov)
    assert any("Baseline warning:" in w for w in r_ov.payload["input"]["warnings"])

    # 3. Invalid baselines (bad schema_version, tool, n_reference_scans, unknown-only metric, bad version/algo)
    for mutate, pat in (
        (lambda b: b.update({"schema_version": 99}), "schema_version"),
        (lambda b: b.update({"tool": "other"}), "tool"),
        (lambda b: b.update({"n_reference_scans": 1}), "n_reference_scans"),
        (lambda b: b.update({"metrics": {"fake_metric": {"global": {"count": 5, "median": 0.0, "sigma": 0.1}}}}), "recognized"),
        (lambda b: b.update({"tool_version": "99.0.0"}), "tool_version"),
        (lambda b: b.update({"algorithm_sha256": "0" * 64}), "algorithm_sha256"),
    ):
        bad_b = json.loads(json.dumps(base))
        mutate(bad_b)
        with pytest.raises(ValueError, match=pat):
            assess(load_series(refs[0]), prof, baseline=bad_b)

    # 4. Enhanced MR copy with altered AcquisitionNumber is still rejected as duplicate in calibration
    v_e, a_e, m_e = generate_phantom(shape=(48, 48, 12), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=2805)
    d1 = write_phantom_dicom(v_e, (2.0, 2.0, 2.0), m_e, tmp_path / "enh_dup1", enhanced=True, seed=2805)
    d2 = tmp_path / "enh_dup2"
    d2.mkdir()
    ds_copy = pydicom.dcmread(str(d1 / "enhanced_mr.dcm"))
    ds_copy.AcquisitionNumber = 99
    ds_copy.save_as(str(d2 / "enhanced_mr.dcm"))
    assert load_series(d1).image_sha256 == load_series(d2).image_sha256
    with pytest.raises(ValueError, match="Duplicate reference scans"):
        calibrate_protocol([d1, d2], prof, min_scans=2)

    # 5. tiling.min_cluster_tiles applies cleanly when per-check min_cluster_tiles is None
    p_cl = get_preset("t1w-3d")
    p_cl["tiling"]["min_cluster_tiles"] = 5
    assert p_cl["checks"]["local_noise"]["min_cluster_tiles"] is None
    assert profile_sha256(p_cl) != profile_sha256(prof)


def test_zero_fill_rf_spike_ragged_zipper_bonferroni_and_cli_hygiene(tmp_path: Path) -> None:
    from protoqc.local_qc import _bonferroni_pair

    vol, aff, meta = generate_phantom(shape=(64, 64, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=2901)

    # 1. Clean 64x64x24 phantoms pass slice_discontinuity (no skull-cap false FAIL)
    for s in (2901, 2902, 2903):
        vc, ac, mc = generate_phantom(shape=(64, 64, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=s)
        pc, _ = write_phantom_nifti(vc, ac, mc, tmp_path / f"clean24_{s}.nii.gz")
        rc = assess_path(pc, preset="t1w-3d")
        assert _check(rc, "slice_discontinuity")["status"] == "pass"

    # 2. Zero-filled k-space (x1.5 and x2.0) passes rf_spike; real spike inside x1.5 zero-fill STILL fails
    v_sp, _, _, _ = apply_injections(vol, aff, meta, ["rf-spike:12:0.18"], seed=2901)
    for mult in (1.5, 2.0):
        nx2 = int(round(64 * mult))
        s0 = (nx2 - 64) // 2
        zf_clean = np.zeros((nx2, nx2, 24), dtype=np.float32)
        for z in range(24):
            kp = np.zeros((nx2, nx2), dtype=np.complex128)
            kp[s0 : s0 + 64, s0 : s0 + 64] = np.fft.fftshift(np.fft.fft2(vol[:, :, z]))
            zf_clean[:, :, z] = np.abs(np.fft.ifft2(np.fft.ifftshift(kp)))
        p_zfc, _ = write_phantom_nifti(zf_clean, np.diag([2.0 / mult, 2.0 / mult, 2.0, 1.0]), meta, tmp_path / f"zf_clean_{mult}.nii.gz")
        assert _check(assess_path(p_zfc, preset="t1w-3d"), "rf_spike")["status"] == "pass"
    zf_sp = np.zeros((96, 96, 24), dtype=np.float32)
    for z in range(24):
        kp = np.zeros((96, 96), dtype=np.complex128)
        kp[16:80, 16:80] = np.fft.fftshift(np.fft.fft2(v_sp[:, :, z]))
        zf_sp[:, :, z] = np.abs(np.fft.ifft2(np.fft.ifftshift(kp)))
    p_zfs, _ = write_phantom_nifti(zf_sp, np.diag([2.0 / 1.5, 2.0 / 1.5, 2.0, 1.0]), meta, tmp_path / "zf_spike.nii.gz")
    assert _check(assess_path(p_zfs, preset="t1w-3d"), "rf_spike")["status"] == "fail"

    # 3. Ragged zero-masked air strip does not false-FAIL zipper_line
    v_rag = vol.copy()
    v_rag[0:20, 0:6, :] = 0.0
    v_rag[10:25, 6, :] = 0.0
    p_rag, _ = write_phantom_nifti(v_rag, aff, meta, tmp_path / "ragged_zero.nii.gz")
    assert _check(assess_path(p_rag, preset="t1w-3d"), "zipper_line")["status"] == "pass"

    # 4. Whole-volume 4D dropout (both 20% and 0% all-zero volume) never puts -1 in flagged_slices
    vol4, aff4, meta4 = generate_phantom(shape=(48, 48, 16), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=8, seed=2904)
    for scale in (0.20, 0.0):
        vd4 = vol4.copy()
        vd4[:, :, :, 4] *= scale
        pd4, _ = write_phantom_nifti(vd4, aff4, meta4, tmp_path / f"wvd_{scale}.nii.gz")
        rd4 = assess_path(pd4, preset="epi-bold")
        chk_td = _check(rd4, "temporal_slice_dropout")
        assert chk_td["status"] == "fail"
        assert any(f.get("kind") == "whole_volume_dropout" and f.get("volume") == 4 for f in chk_td["findings"])
        assert all(s >= 0 for s in rd4.payload["summary"]["flagged_slices"])

    # 5. Truly oblique DICOM tilts slice normal off Z; 4D DICOM & Enhanced duplicate-pos work
    d_obl = write_phantom_dicom(vol[:, :, :10], (2.0, 2.0, 2.0), meta, tmp_path / "obl_true", oblique=True, shuffle_instances=True, seed=2905)
    s_obl = load_series(d_obl)
    n_vec = s_obl.affine[:3, 2] / np.linalg.norm(s_obl.affine[:3, 2])
    assert abs(float(n_vec[2])) < 0.98 and abs(float(n_vec[1])) > 0.20
    d_4d = write_phantom_dicom(vol4[:, :, :8, :4], (2.5, 2.5, 2.5), meta4, tmp_path / "dcm_4d", enhanced=True, seed=2906)
    assert load_series(d_4d).data.shape == (48, 48, 8, 4)
    d_edup = write_phantom_dicom(
        vol[:, :, :10], (2.0, 2.0, 2.0), meta, tmp_path / "enh_dup_pos", enhanced=True, dicom_ops=[{"op": "duplicate_pos", "slice": 4}], seed=2907
    )
    assert _check(assess_path(d_edup, preset="t1w-3d"), "missing_slice_header")["status"] == "fail"

    # 6. Bonferroni pair strictly preserves warn_z < fail_z even on dense tile grids
    wz_d, fz_d = _bonferroni_pair(3.3, 4.2, 10000, 0.01)
    assert fz_d - wz_d >= 0.89

    # 7. CLI usage errors exit 3 (never colliding with strict-evidence exit 2)
    with pytest.raises(SystemExit) as exc_info:
        cli_main(["run", "--nonexistent-flag"])
    assert exc_info.value.code == 3


# =============================================================================
# 13. Sol 6.2 & Opus 5.5 Independent Review Regression Tests
# =============================================================================
def test_sol_opus_dicom_echo_phase_and_per_slice_acq_fixes(tmp_path: Path) -> None:
    import pydicom

    vol, aff, meta = generate_phantom(shape=(48, 48, 12), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3001)

    # 1. Classic 2-echo DICOM without EchoNumbers + 1 missing slice in echo 2:
    #    --echo 2 isolates the 11-slice 24ms stack and fails missing_slice_header; --echo 3 rejected.
    d_e1 = write_phantom_dicom(vol, (2.0, 2.0, 2.0), meta, tmp_path / "me_e1", seed=3001)
    d_e2 = write_phantom_dicom(
        vol * 0.6, (2.0, 2.0, 2.0), meta, tmp_path / "me_e2", dicom_ops=[{"op": "drop_file", "slice": 5}], seed=3001
    )
    d_me = tmp_path / "classic_me_no_echonum"
    d_me.mkdir()
    counter = 0
    for src_dir, te_ms in ((d_e1, 8.0), (d_e2, 24.0)):
        for f in sorted(src_dir.glob("*.dcm")):
            counter += 1
            ds = pydicom.dcmread(str(f))
            ds.EchoTime = te_ms
            if "EchoNumbers" in ds:
                del ds.EchoNumbers
            ds.SOPInstanceUID = f"1.2.826.0.1.3680043.10.3001.{counter}"
            ds.file_meta.MediaStorageSOPInstanceUID = ds.SOPInstanceUID
            ds.InstanceNumber = counter
            ds.save_as(str(d_me / f"f_{counter:04d}.dcm"))

    s_e2 = load_series(d_me, echo_index=2)
    assert s_e2.data.shape == (48, 48, 11)
    assert abs(float(s_e2.metadata["EchoTimeMs"]) - 24.0) < 0.01
    assert _check(assess(s_e2, get_preset("t1w-3d")), "missing_slice_header")["status"] == "fail"
    with pytest.raises(InputLoadError, match="out of range"):
        load_series(d_me, echo_index=3)

    # Single-echo DICOM with --echo 2 and NIfTI with --echo 1 MUST raise InputLoadError
    with pytest.raises(InputLoadError, match="out of range"):
        load_series(d_e1, echo_index=2)
    nii_one, _ = write_phantom_nifti(vol, aff, meta, tmp_path / "one.nii.gz")
    with pytest.raises(InputLoadError, match="only supported for DICOM"):
        load_series(nii_one, echo_index=1)

    # Classic DICOM with EchoNumbers only (no EchoTime) must NOT store EchoNumbers as EchoTimeMs
    d_en_only = write_phantom_dicom(vol, (2.0, 2.0, 2.0), meta, tmp_path / "en_only", seed=3002)
    for f in sorted(d_en_only.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        if "EchoTime" in ds:
            del ds.EchoTime
        ds.EchoNumbers = 2
        ds.save_as(str(f))
    s_en = load_series(d_en_only)
    assert s_en.metadata["EchoTimeMs"] is None

    # 2. Mixed 12-slice MAGNITUDE + 11-slice unsigned PHASE (RescaleType=RAD): selects complete MAGNITUDE
    d_phase = write_phantom_dicom(
        vol, (2.0, 2.0, 2.0), meta, tmp_path / "phase_11", dicom_ops=[{"op": "drop_file", "slice": 4}], seed=3001
    )
    d_mix = tmp_path / "mix_unequal_mp"
    d_mix.mkdir()
    counter = 0
    for f in sorted(d_e1.glob("*.dcm")):
        counter += 1
        ds = pydicom.dcmread(str(f))
        ds.ImageType = ["ORIGINAL", "PRIMARY", "M"]
        ds.SOPInstanceUID = f"1.2.826.0.1.3680043.10.3002.{counter}"
        ds.file_meta.MediaStorageSOPInstanceUID = ds.SOPInstanceUID
        ds.save_as(str(d_mix / f"m_{counter:04d}.dcm"))
    for f in sorted(d_phase.glob("*.dcm")):
        counter += 1
        ds = pydicom.dcmread(str(f))
        ds.RescaleType = "RAD"
        ds.SOPInstanceUID = f"1.2.826.0.1.3680043.10.3002.{counter}"
        ds.file_meta.MediaStorageSOPInstanceUID = ds.SOPInstanceUID
        ds.save_as(str(d_mix / f"p_{counter:04d}.dcm"))

    s_mix = load_series(d_mix)
    assert s_mix.data.shape == (48, 48, 12)
    assert s_mix.metadata["SelectedComponent"] == "MAGNITUDE"
    assert _check(assess(s_mix, get_preset("t1w-3d")), "missing_slice_header")["status"] == "pass"

    # Phase-only DICOM (RescaleType=RAD) must NEVER PASS magnitude QC -> UNAVAILABLE + warning
    d_phase_only = tmp_path / "phase_only"
    d_phase_only.mkdir()
    for i, f in enumerate(sorted(d_e1.glob("*.dcm")), start=1):
        ds = pydicom.dcmread(str(f))
        ds.RescaleType = "RAD"
        ds.save_as(str(d_phase_only / f"po_{i:04d}.dcm"))
    r_po = assess_path(d_phase_only, preset="t1w-3d")
    assert r_po.payload["verdict"] == "UNAVAILABLE"
    assert any("non-magnitude" in w.lower() for w in r_po.payload["input"]["warnings"])
    for cid in ("local_noise", "local_blur", "local_signal_void", "pe_ghosting", "local_gibbs"):
        assert _check(r_po, cid)["status"] == "unavailable"

    # 3. Per-slice AcquisitionNumber = InstanceNumber (1 slice per group) merges into a regular 3D stack
    d_persl = write_phantom_dicom(vol, (2.0, 2.0, 2.0), meta, tmp_path / "per_slice_acq", seed=3003)
    for idx, f in enumerate(sorted(d_persl.glob("*.dcm")), start=1):
        ds = pydicom.dcmread(str(f))
        ds.AcquisitionNumber = idx
        ds.save_as(str(f))
    s_ps = load_series(d_persl)
    assert s_ps.data.shape == (48, 48, 12) and s_ps.grid_regular is True
    assert _check(assess(s_ps, get_preset("t1w-3d")), "missing_slice_header")["status"] == "pass"


def test_sol_opus_4d_dedup_provenance_bids_spacing_and_ghost_fixes(tmp_path: Path) -> None:
    import pydicom
    from protoqc.calibrate import load_baseline

    # 1. Swapping AcquisitionNumber in a 4D DICOM preserves image_sha256 -> calibration rejects duplicate
    vol4, aff4, meta4 = generate_phantom(shape=(48, 48, 12), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=4, seed=3101)
    vol4 = vol4[:, :, :, :4]
    d4_a = write_phantom_dicom(vol4, (2.5, 2.5, 2.5), meta4, tmp_path / "dcm4_a", seed=3101)
    d4_b = tmp_path / "dcm4_b"
    d4_b.mkdir()
    for f in sorted(d4_a.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        if int(ds.AcquisitionNumber) == 1:
            ds.AcquisitionNumber = 2
            ds.TemporalPositionIdentifier = 2
        elif int(ds.AcquisitionNumber) == 2:
            ds.AcquisitionNumber = 1
            ds.TemporalPositionIdentifier = 1
        ds.save_as(str(d4_b / f.name))
    assert load_series(d4_a).image_sha256 == load_series(d4_b).image_sha256
    with pytest.raises(ValueError, match="Duplicate reference scans"):
        calibrate_protocol([d4_a, d4_b], get_preset("epi-bold"), min_scans=2)

    # 2. Strict baseline provenance (load_baseline rejects missing/null algorithm_sha256, tool_version,
    #    missing mask_sha256 key, and non-list warnings!)
    refs = []
    for s in (3110, 3111):
        v, a, m = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=s)
        refs.append(write_phantom_nifti(v, a, m, tmp_path / f"prov_{s}.nii.gz")[0])
    base = calibrate_protocol(refs, get_preset("t1w-3d"), min_scans=2)
    for mutate, pat in (
        (lambda b: b.pop("algorithm_sha256"), "algorithm_sha256"),
        (lambda b: b.update({"algorithm_sha256": None}), "algorithm_sha256"),
        (lambda b: b.pop("tool_version"), "tool_version"),
        (lambda b: b.update({"tool_version": ""}), "tool_version"),
        (lambda b: b.pop("mask_sha256"), "mask_sha256"),
        (lambda b: b.update({"warnings": 123}), "warnings"),
    ):
        bad_b = json.loads(json.dumps(base))
        mutate(bad_b)
        bp = tmp_path / "bad_prov.json"
        bp.write_text(json.dumps(bad_b), encoding="utf-8")
        with pytest.raises(ValueError, match=pat):
            load_baseline(bp)

    # 3. NIfTI pixdim vs affine mismatch keeps affine spacing/coverage even with conflicting BIDS sidecar
    vol12, _, meta12 = generate_phantom(shape=(48, 48, 12), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3120)
    img = nib.Nifti1Image(vol12.astype(np.float32), np.diag([2.0, 2.0, 4.0, 1.0]))
    img.set_qform(np.eye(4), code=0)
    img.set_sform(np.diag([2.0, 2.0, 4.0, 1.0]), code=1)
    img.header["pixdim"][1:4] = [2.0, 2.0, 2.0]
    p_bm = tmp_path / "bids_mismatch.nii.gz"
    nib.save(img, str(p_bm))
    (tmp_path / "bids_mismatch.json").write_text(
        json.dumps({"SpacingBetweenSlices": 2.0, "SliceThickness": 2.0}), encoding="utf-8"
    )
    s_bm = load_series(p_bm)
    assert s_bm.spatial_affine_scale_mismatch is True
    assert s_bm.slice_spacing_mm == 4.0
    assert s_bm.coverage_mm == 46.0

    # 4. 4D pe_ghosting catches a 22% Nyquist ghost on an 8%-intensity dimmer long-echo volume
    v_le, a_le, m_le = generate_phantom(shape=(64, 64, 16), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=8, seed=3130)
    v_dim = v_le[:, :, :, 7] * 0.08
    v_dim_g, _, _, _ = apply_injections(v_dim, a_le, m_le, ["pe-ghost:0.22"], seed=3130)
    v_le[:, :, :, 7] = v_dim_g
    p_le, _ = write_phantom_nifti(v_le, a_le, m_le, tmp_path / "dim_echo_ghost.nii.gz")
    r_le = assess_path(p_le, preset="epi-bold")
    chk_g = _check(r_le, "pe_ghosting")
    assert chk_g["status"] == "fail"
    assert chk_g["extra"]["evaluated_volumes"] == 8
    assert any(f.get("volume") == 7 for f in chk_g["findings"])

    # 5. 1-voxel external mask marks local_signal_void as unavailable (consistent with other local checks)
    v1, a1, m1 = generate_phantom(shape=(48, 48, 20), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3140)
    p1, _ = write_phantom_nifti(v1, a1, m1, tmp_path / "one_vox_src.nii.gz")
    mask1 = np.zeros(v1.shape, dtype=np.uint8)
    mask1[24, 24, 10] = 1
    mp1 = tmp_path / "one_vox_mask.nii.gz"
    nib.save(nib.Nifti1Image(mask1, a1), str(mp1))
    r1 = assess_path(p1, preset="t1w-3d", mask_path=mp1)
    assert _check(r1, "local_signal_void")["status"] == "unavailable"

    # 6. 1.7x zero-filled k-space: clean passes rf_spike, injected spike still fails rf_spike
    v_zf, a_zf, m_zf = generate_phantom(shape=(64, 64, 20), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3150)
    v_zf_sp, _, _, _ = apply_injections(v_zf, a_zf, m_zf, ["rf-spike:10:0.18"], seed=3150)
    nx2 = int(round(64 * 1.7))
    s0 = (nx2 - 64) // 2
    for lbl, src, exp in (("clean", v_zf, "pass"), ("spike", v_zf_sp, "fail")):
        arr = np.zeros((nx2, nx2, 20), dtype=np.float32)
        for z in range(20):
            kp = np.zeros((nx2, nx2), dtype=np.complex128)
            kp[s0 : s0 + 64, s0 : s0 + 64] = np.fft.fftshift(np.fft.fft2(src[:, :, z]))
            arr[:, :, z] = np.abs(np.fft.ifft2(np.fft.ifftshift(kp)))
        pz, _ = write_phantom_nifti(arr, np.diag([2.0 / 1.7, 2.0 / 1.7, 2.0, 1.0]), m_zf, tmp_path / f"zf17_{lbl}.nii.gz")
        assert _check(assess_path(pz, preset="t1w-3d"), "rf_spike")["status"] == exp


def test_round2_sol_opus_edge_cases(tmp_path: Path) -> None:
    import pydicom
    from protoqc.calibrate import load_baseline

    vol, aff, meta = generate_phantom(shape=(48, 48, 12), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3201)

    # 1. --echo distinguishes 1.000 vs 1.001 ms AND handles partial EchoTime + EchoNumbers
    d1 = write_phantom_dicom(vol, (2.0, 2.0, 2.0), meta, tmp_path / "e_1000", seed=3201)
    d2 = write_phantom_dicom(vol * 0.7, (2.0, 2.0, 2.0), meta, tmp_path / "e_1001", seed=3201)
    d_close = tmp_path / "close_te"
    d_close.mkdir()
    c = 0
    for sdir, te in ((d1, 1.000), (d2, 1.001)):
        for f in sorted(sdir.glob("*.dcm")):
            c += 1
            ds = pydicom.dcmread(str(f))
            ds.EchoTime = te
            ds.EchoNumbers = 1 if te == 1.000 else 2
            ds.SOPInstanceUID = f"1.2.826.0.1.3680043.10.3201.{c}"
            ds.file_meta.MediaStorageSOPInstanceUID = ds.SOPInstanceUID
            ds.InstanceNumber = c
            ds.save_as(str(d_close / f"c_{c:04d}.dcm"))
    s_c1 = load_series(d_close, echo_index=1)
    s_c2 = load_series(d_close, echo_index=2)
    assert s_c1.data.ndim == 3 and abs(float(s_c1.metadata["EchoTimeMs"]) - 1.000) < 1e-5
    assert s_c2.data.ndim == 3 and abs(float(s_c2.metadata["EchoTimeMs"]) - 1.001) < 1e-5

    # Partial EchoTime (echo 1 has TE=8, EN=1; echo 2 has no TE, EN=2) -> --echo 2 succeeds!
    d_part = tmp_path / "partial_te"
    d_part.mkdir()
    c = 0
    for sdir, has_te, en in ((d1, True, 1), (d2, False, 2)):
        for f in sorted(sdir.glob("*.dcm")):
            c += 1
            ds = pydicom.dcmread(str(f))
            ds.EchoNumbers = en
            if has_te:
                ds.EchoTime = 8.0
            elif "EchoTime" in ds:
                del ds.EchoTime
            ds.SOPInstanceUID = f"1.2.826.0.1.3680043.10.3202.{c}"
            ds.file_meta.MediaStorageSOPInstanceUID = ds.SOPInstanceUID
            ds.InstanceNumber = c
            ds.save_as(str(d_part / f"p_{c:04d}.dcm"))
    s_p2 = load_series(d_part, echo_index=2)
    assert s_p2.data.shape == (48, 48, 12)

    # 2. Discarded PHASE frames with different orientation OR smaller matrix shape never corrupt MAGNITUDE
    vol_small = vol[:32, :32, :]
    d_small_p = write_phantom_dicom(vol_small, (2.0, 2.0, 2.0), meta, tmp_path / "small_phase", seed=3201)
    d_iso = tmp_path / "phase_first_diff_geom"
    d_iso.mkdir()
    c = 0
    # Put PHASE first with rotated IOP and 32x32 matrix
    for f in sorted(d_small_p.glob("*.dcm")):
        c += 1
        ds = pydicom.dcmread(str(f))
        ds.ImageType = ["ORIGINAL", "PRIMARY", "P"]
        ds.ImageOrientationPatient = [0.0, 1.0, 0.0, 0.0, 0.0, 1.0]
        ds.AcquisitionNumber = 1
        ds.SOPInstanceUID = f"1.2.826.0.1.3680043.10.3203.{c}"
        ds.file_meta.MediaStorageSOPInstanceUID = ds.SOPInstanceUID
        ds.save_as(str(d_iso / f"a_phase_{c:04d}.dcm"))
    for f in sorted(d1.glob("*.dcm")):
        c += 1
        ds = pydicom.dcmread(str(f))
        ds.ImageType = ["ORIGINAL", "PRIMARY", "M"]
        ds.AcquisitionNumber = 2
        ds.SOPInstanceUID = f"1.2.826.0.1.3680043.10.3203.{c}"
        ds.file_meta.MediaStorageSOPInstanceUID = ds.SOPInstanceUID
        ds.save_as(str(d_iso / f"z_mag_{c:04d}.dcm"))
    r_iso = assess_path(d_iso, preset="t1w-3d")
    assert r_iso.payload["input"]["shape"] == [48, 48, 12]
    assert _check(r_iso, "missing_slice_header")["status"] == "pass"

    # 3. EchoNumbers-only 4D multi-echo (no EchoTime, echo 2 at 20% intensity) separates in temporal_slice_dropout
    vol4, aff4, meta4 = generate_phantom(shape=(48, 48, 10), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=4, seed=3204)
    vol4 = vol4[:, :, :, :4]
    d_en4 = tmp_path / "en_only_4d"
    d_en4.mkdir()
    c = 0
    for en, scale in ((1, 1.0), (2, 0.20)):
        dtmp = write_phantom_dicom(vol4 * scale, (2.5, 2.5, 2.5), meta4, tmp_path / f"en4_{en}", seed=3204)
        for f in sorted(dtmp.glob("*.dcm")):
            c += 1
            ds = pydicom.dcmread(str(f))
            if "EchoTime" in ds:
                del ds.EchoTime
            ds.EchoNumbers = en
            ds.SOPInstanceUID = f"1.2.826.0.1.3680043.10.3204.{c}"
            ds.file_meta.MediaStorageSOPInstanceUID = ds.SOPInstanceUID
            ds.save_as(str(d_en4 / f"e_{c:04d}.dcm"))
    r_en4 = assess_path(d_en4, preset="epi-bold")
    chk_td = _check(r_en4, "temporal_slice_dropout")
    assert chk_td["status"] == "pass" and len(chk_td["extra"]["evaluated_groups"]) == 2

    # 4. Per-slice AcquisitionNumber = InstanceNumber handles dropped slice, duplicate pos, AND 4D!
    # 4a. Dropped interior slice -> missing_estimated == 1
    d_ps_drop = write_phantom_dicom(
        vol, (2.0, 2.0, 2.0), meta, tmp_path / "ps_drop", dicom_ops=[{"op": "drop_file", "slice": 5}], seed=3205
    )
    for idx, f in enumerate(sorted(d_ps_drop.glob("*.dcm")), start=1):
        ds = pydicom.dcmread(str(f))
        ds.AcquisitionNumber = idx
        ds.save_as(str(f))
    r_psd = assess_path(d_ps_drop, preset="t1w-3d")
    hdr_psd = _check(r_psd, "missing_slice_header")
    assert hdr_psd["status"] == "fail" and hdr_psd["value"]["missing_estimated"] == 1

    # 4b. Duplicate slice position -> duplicate_positions >= 1
    d_ps_dup = write_phantom_dicom(
        vol, (2.0, 2.0, 2.0), meta, tmp_path / "ps_dup", dicom_ops=[{"op": "duplicate_pos", "slice": 5}], seed=3206
    )
    for idx, f in enumerate(sorted(d_ps_dup.glob("*.dcm")), start=1):
        ds = pydicom.dcmread(str(f))
        ds.AcquisitionNumber = idx
        ds.save_as(str(f))
    r_psdup = assess_path(d_ps_dup, preset="t1w-3d")
    assert _check(r_psdup, "missing_slice_header")["value"]["duplicate_positions"] >= 1

    # 4c. Clean 4D with AcquisitionNumber = InstanceNumber -> loads as 4D and passes header QC
    d_ps_4d = write_phantom_dicom(vol4, (2.5, 2.5, 2.5), meta4, tmp_path / "ps_4d", seed=3207)
    for idx, f in enumerate(sorted(d_ps_4d.glob("*.dcm")), start=1):
        ds = pydicom.dcmread(str(f))
        ds.AcquisitionNumber = idx
        ds.TemporalPositionIdentifier = 1
        ds.save_as(str(f))
    r_ps4 = assess_path(d_ps_4d, preset="epi-bold")
    assert r_ps4.payload["input"]["shape"] == [48, 48, 10, 4]
    assert _check(r_ps4, "missing_slice_header")["status"] == "pass"

    # 5. Transient 22% ghost injected onto a zero-air 4D reference MUST FAIL pe_ghosting
    v_za, a_za, m_za = generate_phantom(shape=(64, 64, 16), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=8, seed=3208)
    air_m = v_za[:, :, :, 0] < np.percentile(v_za[:, :, :, 0], 45)
    v_za[air_m, :] = 0.0
    v_g1, _, _, _ = apply_injections(v_za[:, :, :, 5].copy(), a_za, m_za, ["pe-ghost:0.22"], seed=3208)
    v_za[:, :, :, 5] = v_g1
    r_za = assess_path(write_phantom_nifti(v_za, a_za, m_za, tmp_path / "za_ghost.nii.gz")[0], preset="epi-bold")
    assert _check(r_za, "pe_ghosting")["status"] == "fail"

    # 6. Malformed baseline with non-finite leave_one_out_fpr rejected by load_baseline
    refs = [write_phantom_nifti(*generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=s), tmp_path / f"loo_{s}.nii.gz")[0] for s in (3210, 3211)]
    base = calibrate_protocol(refs, get_preset("t1w-3d"), min_scans=2)
    base_nan = dict(base, leave_one_out_fpr=float("nan"))
    bp = tmp_path / "nan_loo.json"
    bp.write_text(json.dumps(base_nan, allow_nan=True), encoding="utf-8")
    with pytest.raises(ValueError, match="leave_one_out_fpr"):
        load_baseline(bp)

    # 7. Moderate RF spike retains 'fail' severity across 1.0x, 1.25x, 1.5x, 1.7x, 2.0x zero-fill
    v_sp0, a_sp0, m_sp0 = generate_phantom(shape=(64, 64, 16), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3220)
    v_sp1, _, _, _ = apply_injections(v_sp0, a_sp0, m_sp0, ["rf-spike:8:0.12"], seed=3220)
    assert _check(assess_path(write_phantom_nifti(v_sp1, a_sp0, m_sp0, tmp_path / "sp_1x.nii.gz")[0], preset="t1w-3d"), "rf_spike")["status"] == "fail"
    for mult in (1.25, 1.5, 1.7, 2.0):
        nx2 = int(round(64 * mult))
        s0 = (nx2 - 64) // 2
        arr = np.zeros((nx2, nx2, 16), dtype=np.float32)
        for z in range(16):
            kp = np.zeros((nx2, nx2), dtype=np.complex128)
            kp[s0 : s0 + 64, s0 : s0 + 64] = np.fft.fftshift(np.fft.fft2(v_sp1[:, :, z]))
            arr[:, :, z] = np.abs(np.fft.ifft2(np.fft.ifftshift(kp)))
        assert _check(
            assess_path(write_phantom_nifti(arr, np.diag([2.0 / mult, 2.0 / mult, 2.0, 1.0]), m_sp0, tmp_path / f"sp_{mult}x.nii.gz")[0], preset="t1w-3d"),
            "rf_spike",
        )["status"] == "fail"


def test_round3_sol_opus_edge_cases(tmp_path: Path) -> None:
    """Verify Round 3 Sol/Opus findings: selected-frame metadata, missing single-slice TE,
    4D per-slice AcquisitionNumber with TPI & dropped frame, explicit background='air' +
    single-slice transient ghost, zero-fill RF spike parity, and huge-int baseline errors."""
    import pydicom

    # 1a. Phase-first DICOM where discarded PHASE has wrong PE axis -> MAGNITUDE supplies PE axis & ghost FAILS
    vol_g0, aff_g, meta_g = generate_phantom(shape=(64, 64, 16), voxel_sizes_mm=(2.0, 2.0, 2.0), pe_axis=0, seed=3301)
    vol_g1, _, _, _ = apply_injections(vol_g0.copy(), aff_g, meta_g, ["pe-ghost:0.20"], seed=3301)
    d_ph = tmp_path / "phase_first_pe"
    d_ph.mkdir()
    d_m_tmp = write_phantom_dicom(vol_g1, (2.0, 2.0, 2.0), meta_g, tmp_path / "pf_m", seed=3301)
    d_p_tmp = write_phantom_dicom(vol_g0 * 0.5, (2.0, 2.0, 2.0), meta_g, tmp_path / "pf_p", seed=3302)
    suid = pydicom.dcmread(str(sorted(d_m_tmp.glob("*.dcm"))[0])).SeriesInstanceUID
    for idx, f in enumerate(sorted(d_p_tmp.glob("*.dcm")), start=1):
        ds = pydicom.dcmread(str(f))
        ds.SeriesInstanceUID = suid
        ds.ImageType = ["ORIGINAL", "PRIMARY", "P", "ND"]
        ds.InPlanePhaseEncodingDirection = "ROW"  # axis 1 (wrong for MAGNITUDE)
        ds.InstanceNumber = idx
        ds.save_as(str(d_ph / f"00_phase_{idx:03d}.dcm"))
    for idx, f in enumerate(sorted(d_m_tmp.glob("*.dcm")), start=1):
        ds = pydicom.dcmread(str(f))
        ds.SeriesInstanceUID = suid
        ds.ImageType = ["ORIGINAL", "PRIMARY", "M", "ND"]
        ds.InPlanePhaseEncodingDirection = "COL"  # axis 0 (true PE axis for ghost)
        ds.InstanceNumber = 100 + idx
        ds.save_as(str(d_ph / f"01_mag_{idx:03d}.dcm"))
    s_ph = load_series(d_ph)
    assert s_ph.metadata["InPlanePhaseEncodingDirection"] == "COL"
    assert s_ph.pe_axis == 0
    assert _check(assess(s_ph, get_preset("t1w-3d")), "pe_ghosting")["status"] == "fail"

    # 1b. Partial-TE --echo 2 (Echo 1 TE=8ms, Echo 2 no TE) -> EchoTimeMs is None (does not inherit 8ms)
    vol, aff, meta = generate_phantom(shape=(48, 48, 12), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3303)
    d_pte = tmp_path / "partial_te_meta"
    d_pte.mkdir()
    d_e1 = write_phantom_dicom(vol, (2.0, 2.0, 2.0), meta, tmp_path / "pte_e1", seed=3303)
    d_e2 = write_phantom_dicom(vol * 0.6, (2.0, 2.0, 2.0), meta, tmp_path / "pte_e2", seed=3304)
    suid_pte = pydicom.dcmread(str(sorted(d_e1.glob("*.dcm"))[0])).SeriesInstanceUID
    for idx, f in enumerate(sorted(d_e1.glob("*.dcm")), start=1):
        ds = pydicom.dcmread(str(f))
        ds.SeriesInstanceUID = suid_pte
        ds.EchoNumbers = 1
        ds.EchoTime = 8.0
        ds.InstanceNumber = idx
        ds.save_as(str(d_pte / f"e1_{idx:03d}.dcm"))
    for idx, f in enumerate(sorted(d_e2.glob("*.dcm")), start=1):
        ds = pydicom.dcmread(str(f))
        ds.SeriesInstanceUID = suid_pte
        ds.EchoNumbers = 2
        if "EchoTime" in ds:
            del ds.EchoTime
        ds.InstanceNumber = 100 + idx
        ds.save_as(str(d_pte / f"e2_{idx:03d}.dcm"))
    s_e2 = load_series(d_pte, echo_index=2)
    assert s_e2.metadata["EchoTimeMs"] is None
    assert float(np.mean(s_e2.data)) < 0.75 * float(np.mean(vol))

    # 2. One missing EchoTime on a single slice of a complete 12-slice stack with EchoNumbers=1
    d_mte = write_phantom_dicom(vol, (2.0, 2.0, 2.0), meta, tmp_path / "missing_one_te", seed=3305)
    for idx, f in enumerate(sorted(d_mte.glob("*.dcm")), start=1):
        ds = pydicom.dcmread(str(f))
        ds.EchoNumbers = 1
        if idx == 6 and "EchoTime" in ds:
            del ds.EchoTime
        else:
            ds.EchoTime = 8.0
        ds.save_as(str(f))
    s_mte = load_series(d_mte, echo_index=1)
    assert list(s_mte.data.shape) == [48, 48, 12]
    assert s_mte.metadata["EchoTimeMs"] == 8.0
    assert _check(assess(s_mte, get_preset("t1w-3d")), "missing_slice_header")["status"] == "pass"

    # 3a. 4D per-slice AcquisitionNumber WITH per-volume TemporalPositionIdentifier -> 4 clean volumes
    vol4, aff4, meta4 = generate_phantom(shape=(48, 48, 16), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=4, seed=3306)
    d_tpi = write_phantom_dicom(vol4, (2.5, 2.5, 2.5), meta4, tmp_path / "ps_4d_tpi", seed=3306)
    files_tpi = sorted(d_tpi.glob("*.dcm"))
    for idx, f in enumerate(files_tpi, start=1):
        ds = pydicom.dcmread(str(f))
        ds.AcquisitionNumber = idx
        ds.save_as(str(f))
    r_tpi = assess_path(d_tpi, preset="epi-bold")
    assert r_tpi.payload["input"]["shape"] == list(vol4.shape)
    assert _check(r_tpi, "missing_slice_header")["status"] == "pass"

    # 3b. 4D per-slice AcquisitionNumber with constant TPI=1 and 1 dropped frame -> missing_estimated=1
    d_const = write_phantom_dicom(vol4, (2.5, 2.5, 2.5), meta4, tmp_path / "ps_4d_const_drop", seed=3307)
    files_const = sorted(d_const.glob("*.dcm"))
    for idx, f in enumerate(files_const, start=1):
        ds = pydicom.dcmread(str(f))
        ds.AcquisitionNumber = idx
        ds.TemporalPositionIdentifier = 1
        ds.InstanceNumber = idx
        ds.save_as(str(f))
    files_const[20].unlink()  # drop 1 frame from volume 2 -> 63 frames
    r_const = assess_path(d_const, preset="epi-bold")
    hdr_const = _check(r_const, "missing_slice_header")
    assert hdr_const["status"] == "fail"
    assert hdr_const["value"]["missing_estimated"] == 1

    # 4. Explicit background='air' on zero-air transient ghost MUST FAIL, single-slice ghost FAILS in auto,
    #    and ghost-free zero-air with background='air' returns 'unavailable' (never false PASS).
    v_za, a_za, m_za = generate_phantom(shape=(64, 64, 16), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=6, seed=3308)
    air_m = v_za[:, :, :, 0] < float(np.percentile(v_za[:, :, :, 0], 95)) * 0.14
    v_za[air_m, :] = 0.0
    p_clean_za = write_phantom_nifti(v_za.copy(), a_za, m_za, tmp_path / "za_clean_air.nii.gz")[0]
    prof_air = get_preset("epi-bold")
    prof_air["geometry"]["background"] = "air"
    r_za_clean_air = assess(load_series(p_clean_za), prof_air)
    assert _check(r_za_clean_air, "pe_ghosting")["status"] == "unavailable"

    v_za_1sl = v_za.copy()
    v_za_1sl[:, :, 8, 3] = v_za_1sl[:, :, 8, 3] + 0.22 * np.roll(v_za_1sl[:, :, 8, 3], shift=32, axis=0)
    p_za_1sl = write_phantom_nifti(v_za_1sl, a_za, m_za, tmp_path / "za_1sl_ghost.nii.gz")[0]
    assert _check(assess(load_series(p_za_1sl), get_preset("epi-bold")), "pe_ghosting")["status"] == "fail"
    assert _check(assess(load_series(p_za_1sl), prof_air), "pe_ghosting")["status"] == "fail"

    # 5. Huge integer 10**400 in baseline leave_one_out_fpr or stat block raises ValueError (not OverflowError)
    refs = [write_phantom_nifti(*generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=s), tmp_path / f"huge_{s}.nii.gz")[0] for s in (3310, 3311)]
    base = calibrate_protocol(refs, get_preset("t1w-3d"), min_scans=2)
    bp_huge = tmp_path / "huge_loo.json"
    bp_huge.write_text(json.dumps(dict(base, leave_one_out_fpr=10**400)), encoding="utf-8")
    with pytest.raises(ValueError, match="leave_one_out_fpr"):
        load_baseline(bp_huge)
    base_hmed = json.loads(json.dumps(base))
    first_m = next(iter(base_hmed["metrics"].values()))
    first_m["global"]["median"] = 10**400
    bp_hmed = tmp_path / "huge_med.json"
    bp_hmed.write_text(json.dumps(base_hmed), encoding="utf-8")
    with pytest.raises(ValueError, match="median/sigma"):
        load_baseline(bp_hmed)


def test_round4_sol_edge_cases(tmp_path: Path) -> None:
    """Verify Round 4 Sol findings: subdir basename/pixel collision, single missing EchoNumbers,
    and slice-major dropped-frame volume attribution."""
    import pydicom

    # 1. Subdir basename + pixel-digest collision between PHASE and MAGNITUDE on slice 0
    vol_g0, aff_g, meta_g = generate_phantom(shape=(64, 64, 16), voxel_sizes_mm=(2.0, 2.0, 2.0), pe_axis=0, seed=3401)
    vol_g1, _, _, _ = apply_injections(vol_g0.copy(), aff_g, meta_g, ["pe-ghost:0.20"], seed=3401)
    # Make slice 0 identical in both MAG and PHASE to force a basename+pixel_sha256 collision
    vol_p = vol_g0.copy() * 0.5
    vol_p[:, :, 0] = vol_g1[:, :, 0]
    d_root = tmp_path / "subdir_collision"
    d_p_sub = d_root / "00_phase"
    d_m_sub = d_root / "01_mag"
    d_p_sub.mkdir(parents=True)
    d_m_sub.mkdir(parents=True)
    d_m_tmp = write_phantom_dicom(vol_g1, (2.0, 2.0, 2.0), meta_g, tmp_path / "sc_m", seed=3401)
    d_p_tmp = write_phantom_dicom(vol_p, (2.0, 2.0, 2.0), meta_g, tmp_path / "sc_p", seed=3402)
    suid = pydicom.dcmread(str(sorted(d_m_tmp.glob("*.dcm"))[0])).SeriesInstanceUID
    for idx, f in enumerate(sorted(d_p_tmp.glob("*.dcm")), start=1):
        ds = pydicom.dcmread(str(f))
        ds.SeriesInstanceUID = suid
        ds.ImageType = ["ORIGINAL", "PRIMARY", "P", "ND"]
        ds.InPlanePhaseEncodingDirection = "ROW"
        ds.InstanceNumber = idx
        ds.save_as(str(d_p_sub / f"slice_{idx:03d}.dcm"))
    for idx, f in enumerate(sorted(d_m_tmp.glob("*.dcm")), start=1):
        ds = pydicom.dcmread(str(f))
        ds.SeriesInstanceUID = suid
        ds.ImageType = ["ORIGINAL", "PRIMARY", "M", "ND"]
        ds.InPlanePhaseEncodingDirection = "COL"
        ds.InstanceNumber = 100 + idx
        ds.save_as(str(d_m_sub / f"slice_{idx:03d}.dcm"))
    s_sc = load_series(d_root)
    assert s_sc.metadata["InPlanePhaseEncodingDirection"] == "COL"
    assert s_sc.pe_axis == 0
    assert _check(assess(s_sc, get_preset("t1w-3d")), "pe_ghosting")["status"] == "fail"

    # 2. One missing EchoNumbers tag on a complete 12-slice stack with consistent EchoTime=8.0
    vol, aff, meta = generate_phantom(shape=(48, 48, 12), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3403)
    d_men = write_phantom_dicom(vol, (2.0, 2.0, 2.0), meta, tmp_path / "missing_one_en", seed=3403)
    for idx, f in enumerate(sorted(d_men.glob("*.dcm")), start=1):
        ds = pydicom.dcmread(str(f))
        ds.EchoTime = 8.0
        if idx == 6:
            if "EchoNumbers" in ds:
                del ds.EchoNumbers
        else:
            ds.EchoNumbers = 2
        ds.save_as(str(f))
    s_men = load_series(d_men, echo_index=1)
    assert list(s_men.data.shape) == [48, 48, 12]
    assert _check(assess(s_men, get_preset("t1w-3d")), "missing_slice_header")["status"] == "pass"

    # 3. Slice-major numbering (k_rep=4) with 1 frame dropped from volume 2 -> [16, 15, 16, 16]
    vol4, aff4, meta4 = generate_phantom(shape=(48, 48, 16), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=4, seed=3404)
    vol4 = vol4[:, :, :, :4]
    d_sm = write_phantom_dicom(vol4, (2.5, 2.5, 2.5), meta4, tmp_path / "slice_major_drop", seed=3404)
    # Reassign slice-major InstanceNumbers: slice z gets [4*z+1, 4*z+2, 4*z+3, 4*z+4]
    by_z: dict[int, list[Path]] = {}
    for f in sorted(d_sm.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        z_key = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
        by_z.setdefault(z_key, []).append(f)
    drop_file: Path | None = None
    for s_idx, zk in enumerate(sorted(by_z.keys())):
        fs_z = sorted(by_z[zk], key=lambda p: int(pydicom.dcmread(str(p)).TemporalPositionIdentifier))
        for v_idx, f in enumerate(fs_z):
            ds = pydicom.dcmread(str(f))
            inst = s_idx * 4 + v_idx + 1
            ds.InstanceNumber = inst
            ds.AcquisitionNumber = inst
            ds.TemporalPositionIdentifier = 1
            ds.save_as(str(f))
            if s_idx == 7 and v_idx == 1:
                drop_file = f
    assert drop_file is not None
    drop_file.unlink()
    s_sm = load_series(d_sm)
    group_counts = [
        len([r for r in s_sm.frames if r.group_key == gk])
        for gk in sorted({r.group_key for r in s_sm.frames})
    ]
    assert group_counts == [16, 15, 16, 16], f"Expected [16, 15, 16, 16], got {group_counts}"
    hdr_sm = _check(assess(s_sm, get_preset("epi-bold")), "missing_slice_header")
    assert hdr_sm["status"] == "fail"
    assert hdr_sm["value"]["missing_estimated"] == 1


def test_open_dataset_consensus_improvements(tmp_path: Path) -> None:
    """Verify Fable/Astra consensus improvements: tapering blank_slice recovery, DICOM IOP-to-NIfTI
    axis projection, exterior-connected air/sinus guard, axis-free air-shadow motion + EFC,
    subject-aware calibration, and strided/12-vol slice-major DICOM gap attribution."""
    import nibabel as nib
    import pydicom
    from protoqc.local_qc import build_masks

    # 1. Tapering edge slice must NOT trigger blank_slice; interior dropout WITH recovery MUST fail
    vol, aff, meta = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3501)
    vol_taper = vol.copy()
    # Add a small tapering crown at the top edge
    vol_taper[:, :, 28] *= 0.0
    vol_taper[28:36, 28:36, 28] = vol[28:36, 28:36, 20]
    vol_taper[:, :, 29] *= 0.0
    vol_taper[30:34, 30:34, 29] = vol[30:34, 30:34, 20]
    vol_taper[:, :, 30:] = 0.0
    p_tap, _ = write_phantom_nifti(vol_taper, aff, meta, tmp_path / "taper.nii.gz")
    assert _check(assess_path(p_tap, preset="t1w-3d"), "blank_slice")["status"] == "pass"

    vol_drop = vol.copy()
    vol_drop[:, :, 16] *= 0.01  # interior foreground dropout with tissue on both sides
    p_drp, _ = write_phantom_nifti(vol_drop, aff, meta, tmp_path / "int_drop.nii.gz")
    assert _check(assess_path(p_drp, preset="t1w-3d"), "blank_slice")["status"] == "fail"

    # 2. Sagittal NIfTI with stale dim_info=(1,0,2) and DICOM IOP+InPlanePE=ROW -> resolves (slice=0, pe=1)
    # Build sagittal phantom: slice axis=0 (len 24), PE axis=1 (len 64), RO axis=2 (len 64)
    vol_s0, _, meta_s = generate_phantom(shape=(64, 64, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), pe_axis=0, seed=3502)
    vol_sg, _, _, _ = apply_injections(vol_s0.copy(), np.diag([2.0, 2.0, 2.0, 1.0]), meta_s, ["pe-ghost:0.20"], seed=3502)
    # Transpose (PE=0, RO=1, SL=2) -> (SL=0, PE=1, RO=2)
    vol_sag = np.transpose(vol_sg, (2, 0, 1)).astype(np.float32)
    aff_sag = np.diag([2.0, 2.0, 2.0, 1.0])
    img_sag = nib.Nifti1Image(vol_sag, aff_sag)
    img_sag.header.set_dim_info(freq=1, phase=0, slice=2)  # stale dcm2niix dim_info!
    p_sag = tmp_path / "sag_iop.nii.gz"
    nib.save(img_sag, str(p_sag))
    # IOP: row=[0,-1,0] (LPS->RAS=[0,1,0]=axis 1), col=[0,0,-1] (LPS->RAS=[0,0,-1]=axis 2), normal=axis 0
    (tmp_path / "sag_iop.json").write_text(
        json.dumps(
            {
                "MRAcquisitionType": "3D",
                "ImageOrientationPatientDICOM": [0.0, -1.0, 0.0, 0.0, 0.0, -1.0],
                "InPlanePhaseEncodingDirectionDICOM": "ROW",
            }
        ),
        encoding="utf-8",
    )
    s_sag = load_series(p_sag)
    assert s_sag.slice_axis == 0
    assert s_sag.pe_axis_native == 1
    assert s_sag.metadata["SliceAxisSource"] == "dicom_iop"
    assert s_sag.metadata["PhaseEncodeAxisSource"] == "dicom_iop"
    assert any("conflicts" in w for w in s_sag.warnings)
    assert _check(assess(s_sag, get_preset("t1w-3d")), "pe_ghosting")["status"] == "fail"

    # 3. Axis-free air-shadow motion ratio + global EFC detect global motion WITHOUT a baseline
    vol_m, aff_m, meta_m = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3503)
    p_clean_m, _ = write_phantom_nifti(vol_m, aff_m, meta_m, tmp_path / "clean_m.nii.gz")
    r_clean_m = assess_path(p_clean_m, preset="t1w-3d")
    blur_clean = _check(r_clean_m, "local_blur")
    assert blur_clean["status"] == "pass"
    assert blur_clean["extra"]["air_shadow_motion_ratio"] is not None
    assert blur_clean["extra"]["air_shadow_motion_ratio"] < 1.5
    efc_clean = blur_clean["extra"]["global_efc"]
    assert efc_clean is not None and 0.0 < efc_clean < 1.0

    # Smear motion energy into single-axis air shadow along axis 1 (outside unshadowed corners)
    vol_mot = vol_m.copy()
    masks_m = build_masks(load_series(p_clean_m), get_preset("t1w-3d"))
    bg_m = masks_m["bg_mask"]
    hull_m = masks_m["body_hull"]
    p0 = np.any(hull_m, axis=0)[None, :, :]
    p1 = np.any(hull_m, axis=1)[:, None, :]
    p2 = np.any(hull_m, axis=2)[:, :, None]
    only1 = bg_m & p1 & (~p0) & (~p2)
    vol_mot[only1] = np.maximum(vol_mot[only1] * 4.5, 0.08 * float(np.percentile(vol_m, 95)))
    p_mot, _ = write_phantom_nifti(vol_mot, aff_m, meta_m, tmp_path / "air_shadow_mot.nii.gz")
    r_mot = assess_path(p_mot, preset="t1w-3d")
    blur_mot = _check(r_mot, "local_blur")
    assert blur_mot["status"] == "warn"
    assert blur_mot["extra"]["air_shadow_motion_ratio"] >= 3.3
    assert blur_mot["extra"]["global_efc"] > efc_clean
    assert any(f.get("kind") == "air_shadow_motion_artifact" for f in blur_mot["findings"])
    # Explicit opt-in air_shadow_fail promotes the same artifact to FAIL
    prof_asr_fail = get_preset("t1w-3d")
    prof_asr_fail["checks"]["local_blur"]["air_shadow_fail"] = 3.30
    r_mot_fail = assess(load_series(p_mot), prof_asr_fail)
    assert _check(r_mot_fail, "local_blur")["status"] == "fail"

    # 4. Subject-aware calibration emits n_scans, global_efc, and leave_one_out_warn_or_fail_rate
    refs = [
        write_phantom_nifti(*generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=s), tmp_path / f"cal_{s}.nii.gz")[0]
        for s in (3510, 3511, 3512)
    ]
    base = calibrate_protocol(refs, get_preset("t1w-3d"), min_scans=3)
    assert "leave_one_out_warn_or_fail_rate" in base
    assert 0.0 <= base["leave_one_out_warn_or_fail_rate"] <= 1.0
    assert "global_efc" in base["metrics"]
    assert base["metrics"]["log_noise_proxy"]["global"]["n_scans"] == 3
    bp_bad = tmp_path / "bad_wf.json"
    bp_bad.write_text(json.dumps(dict(base, leave_one_out_warn_or_fail_rate=10**400)), encoding="utf-8")
    with pytest.raises(ValueError, match="leave_one_out_warn_or_fail_rate"):
        load_baseline(bp_bad)

    # 5. Strided (step=3) AND 12-volume slice-major DICOM dropped-frame attribution -> exact vol 2 (index 1)
    for k_rep, step in ((4, 3), (12, 1)):
        v4, _, m4 = generate_phantom(shape=(32, 32, 8), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=k_rep, seed=3520 + k_rep)
        v4 = v4[:, :, :, :k_rep]
        d_s = write_phantom_dicom(v4, (2.5, 2.5, 2.5), m4, tmp_path / f"sm_k{k_rep}_st{step}", seed=3520 + k_rep)
        by_z: dict[int, list[Path]] = {}
        for f in sorted(d_s.glob("*.dcm")):
            ds = pydicom.dcmread(str(f))
            zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
            by_z.setdefault(zk, []).append(f)
        drop_f: Path | None = None
        for s_idx, zk in enumerate(sorted(by_z.keys())):
            fs_z = sorted(by_z[zk], key=lambda p: int(pydicom.dcmread(str(p)).TemporalPositionIdentifier))
            for v_idx, f in enumerate(fs_z):
                ds = pydicom.dcmread(str(f))
                inst = 1 + (s_idx * k_rep + v_idx) * step
                ds.InstanceNumber = inst
                ds.AcquisitionNumber = inst
                ds.TemporalPositionIdentifier = 1
                ds.save_as(str(f))
                if s_idx == 4 and v_idx == 1:
                    drop_f = f
        assert drop_f is not None
        drop_f.unlink()
        s_loaded = load_series(d_s)
        counts = [
            len([r for r in s_loaded.frames if r.group_key == gk])
            for gk in sorted({r.group_key for r in s_loaded.frames})
        ]
        expected_counts = [8] * k_rep
        expected_counts[1] = 7
        assert counts == expected_counts, f"k={k_rep}, step={step}: expected {expected_counts}, got {counts}"


# =============================================================================
# 48. Opus 5.5 + Sol 6.2 Consensus Review Fixes
# =============================================================================
def test_opus_sol_consensus_review_fixes(tmp_path: Path) -> None:
    import pydicom
    from protoqc.calibrate import _fit_robust_stats
    from protoqc.engine import validate_baseline_dict

    # 1. Valid phase-encoding alias overrides ("row", "col", "column") work on NIfTI input
    vol_a, aff_a, meta_a = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3601)
    p_a, _ = write_phantom_nifti(vol_a, aff_a, meta_a, tmp_path / "pe_alias.nii.gz")
    for spec, expected_ax in (("row", 1), ("col", 0), ("column", 0)):
        s_ov = load_series(p_a, pe_axis_spec=spec)
        assert s_ov.pe_axis_native == expected_ax
        assert s_ov.metadata["PhaseEncodeAxisSource"] == "profile"

    # 2. Flip invariance on odd-sized 3D volume (tile grid symmetry)
    vol_f, aff_f, meta_f = generate_phantom(shape=(71, 63, 29), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3602)
    # Inject a subtle localized noise patch so max_z is nontrivial
    vol_f_inj, _, _, _ = apply_injections(vol_f.copy(), aff_f, meta_f, ["local-noise:0.15"], seed=3603)
    p_f0, _ = write_phantom_nifti(vol_f_inj, aff_f, meta_f, tmp_path / "flip_orig.nii.gz")
    r_f0 = assess_path(p_f0, preset="t1w-3d")
    nz_0 = _check(r_f0, "local_noise")["value"]
    for axis in (0, 1, 2):
        p_fi, _ = write_phantom_nifti(np.flip(vol_f_inj, axis=axis).copy(), aff_f, meta_f, tmp_path / f"flip_ax{axis}.nii.gz")
        r_fi = assess_path(p_fi, preset="t1w-3d")
        assert r_fi.payload["verdict"] == r_f0.payload["verdict"]
        assert abs(float(_check(r_fi, "local_noise")["value"]) - float(nz_0)) < 1e-6

    # 3. Static multiplicative radial receive-sensitivity field does NOT trigger air_shadow_motion_artifact
    vol_r, aff_r, meta_r = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3604)
    gx, gy, gz = np.meshgrid(
        np.linspace(-1.0, 1.0, 64),
        np.linspace(-1.0, 1.0, 64),
        np.linspace(-1.0, 1.0, 32),
        indexing="ij",
    )
    rad_field = 1.0 + 4.0 * np.exp(-2.0 * (gx**2 + gy**2 + gz**2))
    vol_rad = (vol_r * rad_field).astype(np.float32)
    p_rad, _ = write_phantom_nifti(vol_rad, aff_r, meta_r, tmp_path / "radial_recv.nii.gz")
    r_rad = assess_path(p_rad, preset="t1w-3d")
    blur_rad = _check(r_rad, "local_blur")
    assert blur_rad["status"] == "pass"
    assert float(blur_rad["extra"]["air_shadow_motion_ratio"]) < 1.8
    assert get_preset("t2w-2d")["checks"]["local_blur"]["air_shadow_warn"] is None
    assert get_preset("t2w-2d")["checks"]["local_blur"]["air_shadow_fail"] is None

    # 4. 4D tapering crown passes blank_slice; edge-adjacent 2%-scaled interior slice fails blank_slice
    v4_t, aff4, m4 = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), contrast="epi", n_volumes=4, seed=3605)
    v4_t = v4_t[:, :, :, :4].copy()
    p_4t, _ = write_phantom_nifti(v4_t, aff4, m4, tmp_path / "taper_4d.nii.gz")
    assert _check(assess_path(p_4t, preset="epi-bold"), "blank_slice")["status"] == "pass"

    vol_e, aff_e, meta_e = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3606)
    fg_counts = [int(np.count_nonzero(vol_e[:, :, z] > 0.25 * np.percentile(vol_e, 95))) for z in range(32)]
    max_fg_c = max(fg_counts)
    active_z = [z for z, c in enumerate(fg_counts) if c >= 0.15 * max_fg_c]
    edge_adj_z = active_z[-2]  # interior slice immediately adjacent to terminal active slice span_hi
    vol_e_drop = vol_e.copy()
    vol_e_drop[:, :, edge_adj_z] *= 0.02
    p_ed, _ = write_phantom_nifti(vol_e_drop, aff_e, meta_e, tmp_path / "edge_adj_drop.nii.gz")
    assert _check(assess_path(p_ed, preset="t1w-3d"), "blank_slice")["status"] == "fail"

    # 5. Deep 95% smooth cortical coil dropout FAILS local_signal_void, while a small shallow
    #    peripheral shading shelf (min_rel_field > 0.30, no deep core) does NOT false-FAIL
    vol_c, aff_c, meta_c = generate_phantom(shape=(96, 96, 64), voxel_sizes_mm=(1.5, 1.5, 1.5), seed=3607)
    vol_c_drop, _, _, _ = apply_injections(vol_c.copy(), aff_c, meta_c, ["signal-void:0.05"], seed=3608)
    p_cd, _ = write_phantom_nifti(vol_c_drop, aff_c, meta_c, tmp_path / "cortical_drop95.nii.gz")
    assert _check(assess_path(p_cd, preset="t1w-3d"), "local_signal_void")["status"] == "fail"

    # Shallow peripheral dim spot (retains 55% intensity) must not false-FAIL
    vol_sh = vol_c.copy()
    gxc, gyc, gzc = np.ogrid[:96, :96, :64]
    d2_sh = (gxc - 22) ** 2 + (gyc - 48) ** 2 + (gzc - 32) ** 2
    vol_sh = (vol_sh * (1.0 - 0.45 * np.exp(-0.5 * d2_sh / (8.0**2)))).astype(np.float32)
    p_sh, _ = write_phantom_nifti(vol_sh, aff_c, meta_c, tmp_path / "shallow_periph.nii.gz")
    assert _check(assess_path(p_sh, preset="t1w-3d"), "local_signal_void")["status"] != "fail"

    # 6. Calibration orthogonal variance decomposition (no sqrt(2) double-counting) + baseline validation
    stat_const = _fit_robust_stats([np.zeros(10), np.ones(10), np.full(10, 2.0)], floor=0.01)
    assert abs(stat_const["median"] - 1.0) < 1e-9
    assert abs(stat_const["sigma"] - 1.4826) < 1e-6
    refs_v = [
        write_phantom_nifti(*generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=s), tmp_path / f"cv_{s}.nii.gz")[0]
        for s in (3610, 3611, 3612)
    ]
    base_v = calibrate_protocol(refs_v, get_preset("t1w-3d"), min_scans=3)
    bad_nscans = json.loads(json.dumps(base_v))
    bad_nscans["metrics"]["log_noise_proxy"]["global"]["n_scans"] = 99
    with pytest.raises(ValueError, match="n_scans"):
        validate_baseline_dict(bad_nscans)
    bad_loo = json.loads(json.dumps(base_v))
    bad_loo["leave_one_out_fpr"] = 0.5
    bad_loo["leave_one_out_warn_or_fail_rate"] = 0.1
    with pytest.raises(ValueError, match="leave_one_out_fpr"):
        validate_baseline_dict(bad_loo)

    # 7. Strided slice-major DICOM WITH an inter-block numbering gap attributes exact dropped volume
    k_rep, step = 12, 3
    v4g, _, m4g = generate_phantom(shape=(32, 32, 8), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=k_rep, seed=3620)
    v4g = v4g[:, :, :, :k_rep]
    d_gap = write_phantom_dicom(v4g, (2.5, 2.5, 2.5), m4g, tmp_path / "sm_interblock_gap", seed=3620)
    by_zg: dict[int, list[Path]] = {}
    for f in sorted(d_gap.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
        by_zg.setdefault(zk, []).append(f)
    drop_fg: Path | None = None
    for s_idx, zk in enumerate(sorted(by_zg.keys())):
        fs_z = sorted(by_zg[zk], key=lambda p: int(pydicom.dcmread(str(p)).TemporalPositionIdentifier))
        # Inter-block numbering gap: each slice block starts at 1000 * (s_idx + 1)
        for v_idx, f in enumerate(fs_z):
            ds = pydicom.dcmread(str(f))
            inst = 1000 * (s_idx + 1) + v_idx * step
            ds.InstanceNumber = inst
            ds.AcquisitionNumber = inst
            ds.TemporalPositionIdentifier = 1
            ds.save_as(str(f))
            if s_idx == 4 and v_idx == 1:
                drop_fg = f
    assert drop_fg is not None
    drop_fg.unlink()
    s_gap = load_series(d_gap)
    gap_counts = [
        len([r for r in s_gap.frames if r.group_key == gk])
        for gk in sorted({r.group_key for r in s_gap.frames})
    ]
    exp_gap = [8] * k_rep
    exp_gap[1] = 7
    assert gap_counts == exp_gap, f"inter-block gap slice-major failed: {gap_counts}"

    # 8. Mutating LoadedSeries.data in-place between two assess() calls does not use a stale 4D ref cache
    s_mut = load_series(p_4t)
    r_mut1 = assess(s_mut, get_preset("epi-bold"))
    assert _check(r_mut1, "blank_slice")["status"] == "pass"
    s_mut.data[:, :, 12, :] = 0.0
    r_mut2 = assess(s_mut, get_preset("epi-bold"))
    assert _check(r_mut2, "blank_slice")["status"] == "fail"


# =============================================================================
# 49. Round 2 Opus 5.5 + Sol 6.2 Fixes
# =============================================================================
def test_round2_opus_sol_fixes(tmp_path: Path) -> None:
    import pydicom
    from protoqc.engine import validate_baseline_dict

    # 1. Adjacent incomplete slice-major DICOM blocks with uniform inter-block gap (Sol P1-2 + Opus P3-1)
    k_rep, step = 8, 3
    v4a, _, m4a = generate_phantom(shape=(32, 32, 8), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=k_rep, seed=3701)
    v4a = v4a[:, :, :, :k_rep]
    for case_name, drops, expected_counts in (
        ("adj_same_vol0", [(3, 0), (4, 0)], [6, 8, 8, 8, 8, 8, 8, 8]),
        ("adj_opp_ends", [(3, 0), (4, 7)], [7, 8, 8, 8, 8, 8, 8, 7]),
    ):
        d_dir = write_phantom_dicom(v4a, (2.5, 2.5, 2.5), m4a, tmp_path / f"sm_{case_name}", seed=3701)
        by_z: dict[int, list[Path]] = {}
        for f in sorted(d_dir.glob("*.dcm")):
            ds = pydicom.dcmread(str(f))
            zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
            by_z.setdefault(zk, []).append(f)
        to_drop: list[Path] = []
        for s_idx, zk in enumerate(sorted(by_z.keys())):
            fs_z = sorted(by_z[zk], key=lambda p: int(pydicom.dcmread(str(p)).TemporalPositionIdentifier))
            for v_idx, f in enumerate(fs_z):
                ds = pydicom.dcmread(str(f))
                inst = 301 + 137 * s_idx + step * v_idx
                ds.InstanceNumber = inst
                ds.AcquisitionNumber = inst
                ds.TemporalPositionIdentifier = 1
                ds.save_as(str(f))
                if (s_idx, v_idx) in drops:
                    to_drop.append(f)
        assert len(to_drop) == len(drops)
        for f in to_drop:
            f.unlink()
        s_ld = load_series(d_dir)
        counts = [
            len([r for r in s_ld.frames if r.group_key == gk])
            for gk in sorted({r.group_key for r in s_ld.frames})
        ]
        assert counts == expected_counts, f"{case_name}: expected {expected_counts}, got {counts}"

    # 2. blank_slice respects --mask (external_mask) and does not count bright tissue outside mask (Sol P2-1)
    vol_m, aff_m, meta_m = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3702)
    p_m, _ = write_phantom_nifti(vol_m, aff_m, meta_m, tmp_path / "ext_mask_scan.nii.gz")
    # Supply a sub-slab mask covering only slices 8..15 while bright tissue exists outside on 4..20
    sub_mask = np.zeros_like(vol_m, dtype=np.uint8)
    sub_mask[:, :, 8:16] = (vol_m[:, :, 8:16] > 0.25 * float(np.percentile(vol_m, 95))).astype(np.uint8)
    p_subm = tmp_path / "sub_slab_mask.nii.gz"
    nib.save(nib.Nifti1Image(sub_mask, aff_m), str(p_subm))
    r_subm = assess_path(p_m, preset="t1w-3d", mask_path=p_subm)
    assert _check(r_subm, "blank_slice")["status"] == "pass"

    # 3. Baseline validation rejects count > 0 with n_scans == 0 (Sol P2-2)
    refs_b = [
        write_phantom_nifti(*generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=s), tmp_path / f"b2_{s}.nii.gz")[0]
        for s in (3710, 3711, 3712)
    ]
    base_b = calibrate_protocol(refs_b, get_preset("t1w-3d"), min_scans=3)
    bad_zero_ns = json.loads(json.dumps(base_b))
    bad_zero_ns["metrics"]["log_noise_proxy"]["global"]["count"] = 64
    bad_zero_ns["metrics"]["log_noise_proxy"]["global"]["n_scans"] = 0
    with pytest.raises(ValueError, match="n_scans"):
        validate_baseline_dict(bad_zero_ns)

    # 4. Whitespace-only BIDS PhaseEncodingDirection does not raise IndexError (Sol P3)
    p_ws, p_ws_js = write_phantom_nifti(vol_m, aff_m, dict(meta_m, PhaseEncodingDirection="   "), tmp_path / "ws_pe.nii.gz")
    s_ws = load_series(p_ws, pe_axis_spec="column")
    assert s_ws.pe_axis_native == 0
    assert s_ws.metadata["PhaseEncodeAxisSource"] == "profile"

    # 5. PE blur halo (pe-motion:3) is NOT misclassified as local_signal_void (Opus P2-2)
    v_pm, a_pm, m_pm = generate_phantom(shape=(80, 80, 48), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3705)
    v_pm_inj, a_pm_inj, m_pm_inj, _ = apply_injections(v_pm.copy(), a_pm, m_pm, ["pe-motion:3"], seed=3705)
    p_pm, _ = write_phantom_nifti(v_pm_inj, a_pm_inj, m_pm_inj, tmp_path / "pe_mot3.nii.gz")
    assert _check(assess_path(p_pm, preset="t1w-3d"), "local_signal_void")["status"] == "pass"


# =============================================================================
# 50. Round 3 Opus 5.5 + Sol 6.2 Fixes
# =============================================================================
def test_round3_opus_sol_fixes(tmp_path: Path) -> None:
    import pydicom

    # 1. Compact non-overlapping slice-major DICOM block strides (22 and 23 for k_rep=8, step=3)
    #    with adjacent missing frames attribute exact frame counts without shifting survivors.
    k_rep, step = 8, 3
    v4c, _, m4c = generate_phantom(shape=(32, 32, 8), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=k_rep, seed=3801)
    v4c = v4c[:, :, :, :k_rep]
    for b_stride in (22, 23):
        d_c = write_phantom_dicom(v4c, (2.5, 2.5, 2.5), m4c, tmp_path / f"sm_stride{b_stride}", seed=3801)
        by_z: dict[int, list[Path]] = {}
        for f in sorted(d_c.glob("*.dcm")):
            ds = pydicom.dcmread(str(f))
            zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
            by_z.setdefault(zk, []).append(f)
        drops: list[Path] = []
        for s_idx, zk in enumerate(sorted(by_z.keys())):
            fs_z = sorted(by_z[zk], key=lambda p: int(pydicom.dcmread(str(p)).TemporalPositionIdentifier))
            for v_idx, f in enumerate(fs_z):
                ds = pydicom.dcmread(str(f))
                inst = 100 + b_stride * s_idx + step * v_idx
                ds.InstanceNumber = inst
                ds.AcquisitionNumber = inst
                ds.TemporalPositionIdentifier = 1
                ds.save_as(str(f))
                if s_idx in (3, 4) and v_idx == 0:
                    drops.append(f)
        for f in drops:
            f.unlink()
        s_c = load_series(d_c)
        counts = [
            len([r for r in s_c.frames if r.group_key == gk])
            for gk in sorted({r.group_key for r in s_c.frames})
        ]
        assert counts == [6, 8, 8, 8, 8, 8, 8, 8], f"stride={b_stride}: got {counts}"

    # 2. Irregular multi-period gaps (all r0 % 24 == 1) do NOT silently bypass ambiguity warning
    d_irr = write_phantom_dicom(v4c, (2.5, 2.5, 2.5), m4c, tmp_path / "sm_irreg_mod", seed=3802)
    by_zi: dict[int, list[Path]] = {}
    for f in sorted(d_irr.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
        by_zi.setdefault(zk, []).append(f)
    # Irregular starts all congruent to 1 mod 24: [1, 25, 49, 97, 145, 193, 217, 241]
    irreg_starts = [1, 25, 49, 97, 145, 193, 217, 241]
    drop_i: Path | None = None
    for s_idx, zk in enumerate(sorted(by_zi.keys())):
        fs_z = sorted(by_zi[zk], key=lambda p: int(pydicom.dcmread(str(p)).TemporalPositionIdentifier))
        for v_idx, f in enumerate(fs_z):
            ds = pydicom.dcmread(str(f))
            inst = irreg_starts[s_idx] + step * v_idx
            ds.InstanceNumber = inst
            ds.AcquisitionNumber = inst
            ds.TemporalPositionIdentifier = 1
            ds.save_as(str(f))
            if s_idx == 3 and v_idx == 0:
                drop_i = f
    assert drop_i is not None
    drop_i.unlink()
    s_irr = load_series(d_irr)
    assert any("Ambiguous slice-major" in w for w in s_irr.warnings)

    # 3. Monotonic deep signal-void on 64x64x32 seed 4211 across 0.15..0.0 ALL FAIL (Sol P2-1)
    v_m, a_m, m_m = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=4211)
    for frac in ("0.15", "0.02", "0.01", "0.005", "0.001", "0.0"):
        vi, ai, mi, _ = apply_injections(v_m.copy(), a_m, m_m, [f"signal-void:{frac}"], seed=4211)
        pi, _ = write_phantom_nifti(vi, ai, mi, tmp_path / f"sv4211_{frac}.nii.gz")
        assert _check(assess_path(pi, preset="t1w-3d"), "local_signal_void")["status"] == "fail", f"frac={frac}"

    # 4. External mask scopes blank_slice stats: zeroing masked interior slice FAILS, out-of-mask NaN PASSES (Sol P2-2)
    v_ex, a_ex, m_ex = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=3804)
    ext_m = np.zeros_like(v_ex, dtype=np.uint8)
    ext_m[14:34, 14:34, 6:18] = 1
    p_em = tmp_path / "ext_mask.nii.gz"
    nib.save(nib.Nifti1Image(ext_m, a_ex), str(p_em))
    # Case A: zero all masked voxels on interior slice 12 while out-of-mask tissue stays bright -> FAIL
    v_zero_in = v_ex.copy()
    v_zero_in[:, :, 12][ext_m[:, :, 12] > 0] = 0.0
    p_zi, _ = write_phantom_nifti(v_zero_in, a_ex, m_ex, tmp_path / "zero_in_mask.nii.gz")
    assert _check(assess_path(p_zi, preset="t1w-3d", mask_path=p_em), "blank_slice")["status"] == "fail"
    # Case B: NaN strictly outside external mask -> PASS
    v_nan_out = v_ex.astype(np.float32).copy()
    v_nan_out[0, 0, 12] = np.nan
    p_no, _ = write_phantom_nifti(v_nan_out, a_ex, m_ex, tmp_path / "nan_out_mask.nii.gz")
    assert _check(assess_path(p_no, preset="t1w-3d", mask_path=p_em), "blank_slice")["status"] == "pass"

    # 5. PE blur halo pe-motion:2 at 80x80x48 (2mm) across 3 seeds PASSES local_signal_void (Opus P2-1)
    for sd in (1, 2, 3):
        vp2, ap2, mp2 = generate_phantom(shape=(80, 80, 48), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=sd)
        vp2_i, ap2_i, mp2_i, _ = apply_injections(vp2.copy(), ap2, mp2, ["pe-motion:2"], seed=sd)
        pp2, _ = write_phantom_nifti(vp2_i, ap2_i, mp2_i, tmp_path / f"pm2_s{sd}.nii.gz")
        assert _check(assess_path(pp2, preset="t1w-3d"), "local_signal_void")["status"] == "pass"


# =============================================================================
# 51. Round 4 Opus 5.5 + Sol 6.2 Fixes
# =============================================================================
def test_round4_opus_sol_fixes(tmp_path: Path) -> None:
    import pydicom

    # 1. Cropped FOV face does NOT hide severe signal-void:0.01 on seed-4211 (Sol P2-1)
    v_c, a_c, m_c = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=4211)
    v_cv, _, _, _ = apply_injections(v_c.copy(), a_c, m_c, ["signal-void:0.01"], seed=4211)
    p_cc, _ = write_phantom_nifti(v_c[15:, :, :], a_c, m_c, tmp_path / "crop15_clean.nii.gz")
    p_cv, _ = write_phantom_nifti(v_cv[15:, :, :], a_c, m_c, tmp_path / "crop15_void001.nii.gz")
    assert _check(assess_path(p_cc, preset="t1w-3d"), "local_signal_void")["status"] == "pass"
    assert _check(assess_path(p_cv, preset="t1w-3d"), "local_signal_void")["status"] == "fail"

    # 2. External-mask nonfinite scoping in 3D (single in-mask NaN FAILS) and 4D
    #    (out-of-mask NaN PASSES both blank_slice and temporal_slice_dropout; in-mask NaN FAILS) (Sol P2-2)
    v_3d, a_3d, m_3d = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=4101)
    ext_3d = np.zeros_like(v_3d, dtype=np.uint8)
    ext_3d[14:34, 14:34, 6:18] = 1
    p_m3 = tmp_path / "ext_m3.nii.gz"
    nib.save(nib.Nifti1Image(ext_3d, a_3d), str(p_m3))

    v_nan_in = v_3d.astype(np.float32).copy()
    v_nan_in[20, 20, 12] = np.nan
    p_ni, _ = write_phantom_nifti(v_nan_in, a_3d, m_3d, tmp_path / "nan_in_3d.nii.gz")
    assert _check(assess_path(p_ni, preset="t1w-3d", mask_path=p_m3), "blank_slice")["status"] == "fail"

    v_4d, a_4d, m_4d = generate_phantom(shape=(40, 40, 16), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=6, seed=4102)
    ext_4d = np.zeros(v_4d.shape[:3], dtype=np.uint8)
    ext_4d[12:28, 12:28, 4:12] = 1
    p_m4 = tmp_path / "ext_m4.nii.gz"
    nib.save(nib.Nifti1Image(ext_4d, a_4d), str(p_m4))

    v_4d_out = v_4d.astype(np.float32).copy()
    v_4d_out[0, 0, 8, 2] = np.nan
    p_4o, _ = write_phantom_nifti(v_4d_out, a_4d, m_4d, tmp_path / "nan_out_4d.nii.gz")
    r_4o = assess_path(p_4o, preset="epi-bold", mask_path=p_m4)
    assert _check(r_4o, "blank_slice")["status"] == "pass"
    assert _check(r_4o, "temporal_slice_dropout")["status"] == "pass"

    v_4d_in = v_4d.astype(np.float32).copy()
    v_4d_in[18, 18, 8, 2] = np.nan
    p_4i, _ = write_phantom_nifti(v_4d_in, a_4d, m_4d, tmp_path / "nan_in_4d.nii.gz")
    r_4i = assess_path(p_4i, preset="epi-bold", mask_path=p_m4)
    assert _check(r_4i, "blank_slice")["status"] == "fail"
    assert _check(r_4i, "temporal_slice_dropout")["status"] == "fail"

    # 3. Gapped/empty-plane and tiny-ROI external masks do NOT false-fail blank_slice in 3D or 4D (Opus P2-1, Sol P2-3)
    gap_3d = ext_3d.copy()
    gap_3d[:, :, 11:13] = 0  # two-slab ROI with empty interior planes
    gap_3d[:, :, 13] = 0
    gap_3d[20:22, 20:22, 13] = 1  # tiny 4-voxel ROI plane on intact tissue
    p_g3 = tmp_path / "gap_m3.nii.gz"
    nib.save(nib.Nifti1Image(gap_3d, a_3d), str(p_g3))
    p_clean3, _ = write_phantom_nifti(v_3d, a_3d, m_3d, tmp_path / "clean_3d_gap.nii.gz")
    assert _check(assess_path(p_clean3, preset="t1w-3d", mask_path=p_g3), "blank_slice")["status"] == "pass"

    gap_4d = ext_4d.copy()
    gap_4d[:, :, 8] = 0  # single empty interior mask plane in 4D
    p_g4 = tmp_path / "gap_m4.nii.gz"
    nib.save(nib.Nifti1Image(gap_4d, a_4d), str(p_g4))
    p_clean4, _ = write_phantom_nifti(v_4d, a_4d, m_4d, tmp_path / "clean_4d_gap.nii.gz")
    r_g4 = assess_path(p_clean4, preset="epi-bold", mask_path=p_g4)
    assert _check(r_g4, "blank_slice")["status"] == "pass"
    assert _check(r_g4, "temporal_slice_dropout")["status"] == "pass"

    # 4. Impossible slice-major DICOM block alignment (valid_cands == 0) emits ambiguity warning (Sol P2-4, Opus P3-4)
    k_rep, step = 8, 3
    v4i, _, m4i = generate_phantom(shape=(32, 32, 6), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=k_rep, seed=4105)
    v4i = v4i[:, :, :, :k_rep]
    d_imp = write_phantom_dicom(v4i, (2.5, 2.5, 2.5), m4i, tmp_path / "sm_impossible", seed=4105)
    by_z: dict[int, list[Path]] = {}
    for f in sorted(d_imp.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
        by_z.setdefault(zk, []).append(f)
    # Slice 2 sits in an impossibly narrow interval [73..82] between slice 1 end (61) and slice 3 start (83):
    # full_span = 21, so any cand_lo > 61 has cand_hi >= 83 == next_start -> valid_cands == 0.
    starts_imp = [10, 40, 73, 83, 115, 145]
    drops_imp: list[Path] = []
    for s_idx, zk in enumerate(sorted(by_z.keys())):
        fs_z = sorted(by_z[zk], key=lambda p: int(pydicom.dcmread(str(p)).TemporalPositionIdentifier))
        for v_idx, f in enumerate(fs_z):
            ds = pydicom.dcmread(str(f))
            if s_idx == 2:
                if v_idx < 4:
                    drops_imp.append(f)
                    continue
                inst = 73 + step * (v_idx - 4)  # 73, 76, 79, 82
            else:
                inst = starts_imp[s_idx] + step * v_idx
            ds.InstanceNumber = inst
            ds.AcquisitionNumber = inst
            ds.TemporalPositionIdentifier = 1
            ds.save_as(str(f))
    for f in drops_imp:
        f.unlink()
    s_imp = load_series(d_imp)
    assert any("Ambiguous slice-major" in w for w in s_imp.warnings)


# =============================================================================
# 52. Round 5 Opus 5.5 + Sol 6.2 Fixes
# =============================================================================
def test_round5_opus_sol_fixes(tmp_path: Path) -> None:
    import pydicom

    # 1. Deeper crop [17:, :, :] on seed-4211 still FAILS signal-void:0.01 (Sol P2-1)
    v_c, a_c, m_c = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=4211)
    v_cv, _, _, _ = apply_injections(v_c.copy(), a_c, m_c, ["signal-void:0.01"], seed=4211)
    p_cc17, _ = write_phantom_nifti(v_c[17:, :, :], a_c, m_c, tmp_path / "crop17_clean.nii.gz")
    p_cv17, _ = write_phantom_nifti(v_cv[17:, :, :], a_c, m_c, tmp_path / "crop17_void001.nii.gz")
    assert _check(assess_path(p_cc17, preset="t1w-3d"), "local_signal_void")["status"] == "pass"
    assert _check(assess_path(p_cv17, preset="t1w-3d"), "local_signal_void")["status"] == "fail"

    # 2. One-voxel external-mask planes (two-slab bridge + stacked spheres) PASS intact 3D/4D
    #    and FAIL when that 1-voxel plane is zeroed (Opus P2-1, Sol P2-2)
    v3, a3, m3 = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=4201)
    m_1v = np.zeros_like(v3, dtype=np.uint8)
    m_1v[16:32, 16:32, 7:11] = 1
    m_1v[24, 24, 11] = 1  # single-voxel bridge plane
    m_1v[16:32, 16:32, 12:16] = 1
    p_m1 = tmp_path / "mask_1vox_3d.nii.gz"
    nib.save(nib.Nifti1Image(m_1v, a3), str(p_m1))
    p_v3, _ = write_phantom_nifti(v3, a3, m3, tmp_path / "clean_1vox_3d.nii.gz")
    assert _check(assess_path(p_v3, preset="t1w-3d", mask_path=p_m1), "blank_slice")["status"] == "pass"

    v3_z = v3.copy()
    v3_z[24, 24, 11] = 0.0
    p_v3z, _ = write_phantom_nifti(v3_z, a3, m3, tmp_path / "zero_1vox_3d.nii.gz")
    assert _check(assess_path(p_v3z, preset="t1w-3d", mask_path=p_m1), "blank_slice")["status"] == "fail"

    v4, a4, m4 = generate_phantom(shape=(40, 40, 16), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=8, seed=4202)
    m_1v4 = np.zeros(v4.shape[:3], dtype=np.uint8)
    m_1v4[12:28, 12:28, 4:7] = 1
    m_1v4[20, 20, 7] = 1  # single-voxel bridge plane in 4D
    m_1v4[12:28, 12:28, 8:11] = 1
    p_m14 = tmp_path / "mask_1vox_4d.nii.gz"
    nib.save(nib.Nifti1Image(m_1v4, a4), str(p_m14))
    p_v4, _ = write_phantom_nifti(v4, a4, m4, tmp_path / "clean_1vox_4d.nii.gz")
    assert _check(assess_path(p_v4, preset="epi-bold", mask_path=p_m14), "blank_slice")["status"] == "pass"

    # 3. 95% transient signal loss on a 4-voxel external-mask ROI plane FAILS temporal_slice_dropout (Sol P2-3)
    m_4v = np.zeros(v4.shape[:3], dtype=np.uint8)
    m_4v[12:28, 12:28, 4:12] = 1
    m_4v[:, :, 8] = 0
    m_4v[19:21, 19:21, 8] = 1  # 4-voxel ROI plane (< 0.5% whole-plane area)
    p_m4v = tmp_path / "mask_4vox_4d.nii.gz"
    nib.save(nib.Nifti1Image(m_4v, a4), str(p_m4v))
    v4_drop = v4.copy()
    v4_drop[:, :, 8, 3] *= 0.05  # 95% transient signal drop on volume 3, slice 8
    p_v4d, _ = write_phantom_nifti(v4_drop, a4, m4, tmp_path / "drop_4vox_4d.nii.gz")
    r_v4d = assess_path(p_v4d, preset="epi-bold", mask_path=p_m4v)
    assert _check(r_v4d, "temporal_slice_dropout")["status"] == "fail"

    # 4. Incomplete slice-major DICOM block [67, 75, 85, 88] (span==full_span but non-step-congruent)
    #    emits the ambiguity warning instead of silently shifting frame 75 (Sol P2-4)
    k_rep, step = 8, 3
    v4s, _, m4s = generate_phantom(shape=(32, 32, 6), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=k_rep, seed=4203)
    v4s = v4s[:, :, :, :k_rep]
    d_nsc = write_phantom_dicom(v4s, (2.5, 2.5, 2.5), m4s, tmp_path / "sm_nonstep", seed=4203)
    by_z: dict[int, list[Path]] = {}
    for f in sorted(d_nsc.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
        by_z.setdefault(zk, []).append(f)
    starts_nsc = [10, 38, 67, 100, 128, 160]
    custom_s2 = [67, 75, 85, 88]  # total_span=21==full_span, but 75-67=8 % 3 != 0
    drops_nsc: list[Path] = []
    for s_idx, zk in enumerate(sorted(by_z.keys())):
        fs_z = sorted(by_z[zk], key=lambda p: int(pydicom.dcmread(str(p)).TemporalPositionIdentifier))
        for v_idx, f in enumerate(fs_z):
            ds = pydicom.dcmread(str(f))
            if s_idx == 2:
                if v_idx >= len(custom_s2):
                    drops_nsc.append(f)
                    continue
                inst = custom_s2[v_idx]
            else:
                inst = starts_nsc[s_idx] + step * v_idx
            ds.InstanceNumber = inst
            ds.AcquisitionNumber = inst
            ds.TemporalPositionIdentifier = 1
            ds.save_as(str(f))
    for f in drops_nsc:
        f.unlink()
    s_nsc = load_series(d_nsc)
    assert any("Ambiguous slice-major" in w for w in s_nsc.warnings)

    # 5. Valid external mask covering only NaN image voxels reports blank_slice FAIL rather than ValueError (Sol P3)
    v3_allnan = v3.astype(np.float32).copy()
    v3_allnan[m_1v > 0] = np.nan
    p_an, _ = write_phantom_nifti(v3_allnan, a3, m3, tmp_path / "allnan_roi.nii.gz")
    r_an = assess_path(p_an, preset="t1w-3d", mask_path=p_m1)
    assert _check(r_an, "blank_slice")["status"] == "fail"


# =============================================================================
# 53. Round 6 Opus 5.5 + Sol 6.2 Fixes
# =============================================================================
def test_round6_opus_sol_fixes(tmp_path: Path) -> None:
    import pydicom

    # 1. Deeper crops [19:, :, :] and [20:, :, :] on seed-4211 still FAIL signal-void:0.01 while clean PASSES (Sol P2-1)
    v_c, a_c, m_c = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=4211)
    v_cv, _, _, _ = apply_injections(v_c.copy(), a_c, m_c, ["signal-void:0.01"], seed=4211)
    for crop_x in (19, 20):
        p_cc, _ = write_phantom_nifti(v_c[crop_x:, :, :], a_c, m_c, tmp_path / f"crop{crop_x}_clean.nii.gz")
        p_cv, _ = write_phantom_nifti(v_cv[crop_x:, :, :], a_c, m_c, tmp_path / f"crop{crop_x}_void001.nii.gz")
        assert _check(assess_path(p_cc, preset="t1w-3d"), "local_signal_void")["status"] == "pass"
        assert _check(assess_path(p_cv, preset="t1w-3d"), "local_signal_void")["status"] == "fail"

    # 2. Whole-brain external mask on 4D BOLD with a jittered sparse terminal edge plane PASSES
    #    temporal_slice_dropout (Opus P2), and zeroed 4D 1-voxel bridge FAILS (Opus P3)
    v4, a4, m4 = generate_phantom(shape=(40, 40, 16), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=12, seed=4301)
    v4_jit = v4.copy()
    mean_v4 = np.mean(v4_jit, axis=3)
    thr_bm = 0.2 * float(np.percentile(mean_v4[mean_v4 > 0], 98.0))
    bm = (mean_v4 > thr_bm).astype(np.uint8)
    # Add a sparse 4-voxel terminal cap at slice 1 (below fg_floor) and drop it 45% in one volume (head-nod edge motion)
    bm[:, :, 0:2] = 0
    bm[19:21, 19:21, 1] = 1
    v4_jit[:, :, 1, 5] *= 0.55
    p_bm = tmp_path / "brain_mask_4d.nii.gz"
    nib.save(nib.Nifti1Image(bm, a4), str(p_bm))
    p_v4j, _ = write_phantom_nifti(v4_jit, a4, m4, tmp_path / "bold_edge_jitter.nii.gz")
    assert _check(assess_path(p_v4j, preset="epi-bold", mask_path=p_bm), "temporal_slice_dropout")["status"] == "pass"

    m_br4 = np.zeros(v4.shape[:3], dtype=np.uint8)
    m_br4[12:28, 12:28, 4:7] = 1
    m_br4[20, 20, 7] = 1
    m_br4[12:28, 12:28, 8:11] = 1
    p_br4 = tmp_path / "bridge_1vox_4d.nii.gz"
    nib.save(nib.Nifti1Image(m_br4, a4), str(p_br4))
    v4_zbr = v4.copy()
    v4_zbr[20, 20, 7, 4] = 0.0
    p_v4zb, _ = write_phantom_nifti(v4_zbr, a4, m4, tmp_path / "zero_1vox_bridge_4d.nii.gz")
    assert _check(assess_path(p_v4zb, preset="epi-bold", mask_path=p_br4), "blank_slice")["status"] == "fail"

    # 3. Zeroed terminal 1-voxel ROI plane FAILS in both 3D and 4D (Sol P2-2)
    v3, a3, m3 = generate_phantom(shape=(48, 48, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=4302)
    m_term3 = np.zeros_like(v3, dtype=np.uint8)
    m_term3[24, 24, 6] = 1  # terminal 1-voxel first ROI plane
    m_term3[16:32, 16:32, 7:15] = 1
    p_mt3 = tmp_path / "term_1vox_3d.nii.gz"
    nib.save(nib.Nifti1Image(m_term3, a3), str(p_mt3))
    v3_zt = v3.copy()
    v3_zt[24, 24, 6] = 0.0
    p_v3zt, _ = write_phantom_nifti(v3_zt, a3, m3, tmp_path / "zero_term_3d.nii.gz")
    assert _check(assess_path(p_v3zt, preset="t1w-3d", mask_path=p_mt3), "blank_slice")["status"] == "fail"

    m_term4 = np.zeros(v4.shape[:3], dtype=np.uint8)
    m_term4[20, 20, 4] = 1  # terminal 1-voxel first ROI plane in 4D
    m_term4[12:28, 12:28, 5:11] = 1
    p_mt4 = tmp_path / "term_1vox_4d.nii.gz"
    nib.save(nib.Nifti1Image(m_term4, a4), str(p_mt4))
    v4_zt = v4.copy()
    v4_zt[20, 20, 4, 2] = 0.0
    p_v4zt, _ = write_phantom_nifti(v4_zt, a4, m4, tmp_path / "zero_term_4d.nii.gz")
    assert _check(assess_path(p_v4zt, preset="epi-bold", mask_path=p_mt4), "blank_slice")["status"] == "fail"

    # 4. Incomplete DICOM blocks with missing or duplicate InstanceNumber ([67, None, 85, 88] and [67, 67, 85, 88])
    #    emit an ambiguity warning (Sol P2-3)
    k_rep, step = 8, 3
    v4d, _, m4d = generate_phantom(shape=(32, 32, 6), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=k_rep, seed=4303)
    v4d = v4d[:, :, :, :k_rep]
    starts_d = [10, 38, 67, 100, 128, 160]
    for tag, custom_vals in [("missing_inst", [67, None, 85, 88]), ("dup_inst", [67, 67, 85, 88])]:
        d_sub = write_phantom_dicom(v4d, (2.5, 2.5, 2.5), m4d, tmp_path / f"sm_{tag}", seed=4303)
        by_z: dict[int, list[Path]] = {}
        for f in sorted(d_sub.glob("*.dcm")):
            ds = pydicom.dcmread(str(f))
            zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
            by_z.setdefault(zk, []).append(f)
        drops_d: list[Path] = []
        for s_idx, zk in enumerate(sorted(by_z.keys())):
            fs_z = sorted(by_z[zk], key=lambda p: int(pydicom.dcmread(str(p)).TemporalPositionIdentifier))
            for v_idx, f in enumerate(fs_z):
                ds = pydicom.dcmread(str(f))
                if s_idx == 2:
                    if v_idx >= len(custom_vals):
                        drops_d.append(f)
                        continue
                    val = custom_vals[v_idx]
                    if val is None:
                        del ds.InstanceNumber
                    else:
                        ds.InstanceNumber = val
                    ds.AcquisitionNumber = 1
                else:
                    inst = starts_d[s_idx] + step * v_idx
                    ds.InstanceNumber = inst
                    ds.AcquisitionNumber = 1
                ds.TemporalPositionIdentifier = 1
                ds.save_as(str(f))
        for f in drops_d:
            f.unlink()
        s_sub = load_series(d_sub)
        assert any("Ambiguous" in w for w in s_sub.warnings), f"missing warning for {tag}"

    # 5. Fully NaN 4D ROI runs cleanly under -W error::RuntimeWarning and reports blank_slice FAIL (Sol P3)
    v4_allnan = v4.astype(np.float32).copy()
    v4_allnan[m_br4 > 0, :] = np.nan
    p_4an, _ = write_phantom_nifti(v4_allnan, a4, m4, tmp_path / "allnan_roi_4d.nii.gz")
    r_4an = assess_path(p_4an, preset="epi-bold", mask_path=p_br4)
    assert _check(r_4an, "blank_slice")["status"] == "fail"


# =============================================================================
# 54. Round 7 Sol 6.2 Fixes
# =============================================================================
def test_round7_sol_fixes(tmp_path: Path) -> None:
    import pydicom

    # 1. Monotonic deep void at crop [22:, :, :] on seed-4211: 0.01, 0.001, and 0.0 ALL FAIL while clean PASSES (Sol P2-1)
    v_c, a_c, m_c = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=4211)
    p_cc22, _ = write_phantom_nifti(v_c[22:, :, :], a_c, m_c, tmp_path / "crop22_clean.nii.gz")
    assert _check(assess_path(p_cc22, preset="t1w-3d"), "local_signal_void")["status"] == "pass"
    for frac in ("0.01", "0.001", "0.0"):
        v_cv, _, _, _ = apply_injections(v_c.copy(), a_c, m_c, [f"signal-void:{frac}"], seed=4211)
        p_cv22, _ = write_phantom_nifti(v_cv[22:, :, :], a_c, m_c, tmp_path / f"crop22_void_{frac}.nii.gz")
        assert _check(assess_path(p_cv22, preset="t1w-3d"), "local_signal_void")["status"] == "fail", f"frac={frac}"

    # 2. Regularly spaced affine DICOM blocks with duplicate InstanceNumber [66, 66, 84, 87] emit ambiguity warning (Sol P2-3)
    k_rep, step = 8, 3
    v4a, _, m4a = generate_phantom(shape=(32, 32, 6), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=k_rep, seed=4401)
    v4a = v4a[:, :, :, :k_rep]
    d_aff = write_phantom_dicom(v4a, (2.5, 2.5, 2.5), m4a, tmp_path / "sm_aff_dup", seed=4401)
    by_z: dict[int, list[Path]] = {}
    for f in sorted(d_aff.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
        by_z.setdefault(zk, []).append(f)
    starts_aff = [10, 38, 66, 94, 122, 150]
    custom_dup = [66, 66, 84, 87]
    drops_aff: list[Path] = []
    for s_idx, zk in enumerate(sorted(by_z.keys())):
        fs_z = sorted(by_z[zk], key=lambda p: int(pydicom.dcmread(str(p)).TemporalPositionIdentifier))
        for v_idx, f in enumerate(fs_z):
            ds = pydicom.dcmread(str(f))
            if s_idx == 2:
                if v_idx >= len(custom_dup):
                    drops_aff.append(f)
                    continue
                ds.InstanceNumber = custom_dup[v_idx]
            else:
                ds.InstanceNumber = starts_aff[s_idx] + step * v_idx
            ds.AcquisitionNumber = 1
            ds.TemporalPositionIdentifier = 1
            ds.save_as(str(f))
    for f in drops_aff:
        f.unlink()
    s_aff = load_series(d_aff)
    assert any("Ambiguous" in w for w in s_aff.warnings)


# =============================================================================
# 55. Round 8 Opus 5.5 + Sol 6.2 Fixes
# =============================================================================
def test_round8_opus_sol_fixes(tmp_path: Path) -> None:
    import pydicom

    # 1. Monotonic deep void at deeper crop [24:, :, :] on seed-4211: 0.01, 0.005, 0.001, 0.0 ALL FAIL (Sol P2-1)
    v_c, a_c, m_c = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=4211)
    p_cc24, _ = write_phantom_nifti(v_c[24:, :, :], a_c, m_c, tmp_path / "crop24_clean.nii.gz")
    assert _check(assess_path(p_cc24, preset="t1w-3d"), "local_signal_void")["status"] == "pass"
    for frac in ("0.01", "0.005", "0.001", "0.0"):
        v_cv, _, _, _ = apply_injections(v_c.copy(), a_c, m_c, [f"signal-void:{frac}"], seed=4211)
        p_cv24, _ = write_phantom_nifti(v_cv[24:, :, :], a_c, m_c, tmp_path / f"crop24_void_{frac}.nii.gz")
        assert _check(assess_path(p_cv24, preset="t1w-3d"), "local_signal_void")["status"] == "fail", f"frac={frac}"

    # 2. Duplicate InstanceNumber in BOTH complete slice-major AND incomplete volume-major DICOM stacks
    #    emits an ambiguity warning (Sol P2-2)
    k_rep, n_sl = 4, 5
    v4d, _, m4d = generate_phantom(shape=(32, 32, n_sl), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=k_rep, seed=4501)
    v4d = v4d[:, :, :, :k_rep]

    # Case A: complete slice-major stack with two tied InstanceNumbers on slice 2
    d_csm = write_phantom_dicom(v4d, (2.5, 2.5, 2.5), m4d, tmp_path / "complete_sm_dup", seed=4501)
    by_z: dict[int, list[Path]] = {}
    for f in sorted(d_csm.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
        by_z.setdefault(zk, []).append(f)
    for s_idx, zk in enumerate(sorted(by_z.keys())):
        fs_z = sorted(by_z[zk], key=lambda p: int(pydicom.dcmread(str(p)).TemporalPositionIdentifier))
        for v_idx, f in enumerate(fs_z):
            ds = pydicom.dcmread(str(f))
            inst = 10 + 20 * s_idx + 2 * (1 if (s_idx == 2 and v_idx == 2) else v_idx)
            ds.InstanceNumber = inst
            ds.AcquisitionNumber = 1
            ds.TemporalPositionIdentifier = 1
            ds.save_as(str(f))
    s_csm = load_series(d_csm)
    assert any("Ambiguous temporal volume ordering" in w for w in s_csm.warnings)

    # Case B: incomplete volume-major stack with two tied InstanceNumbers on slice 2
    d_ivm = write_phantom_dicom(v4d, (2.5, 2.5, 2.5), m4d, tmp_path / "incomplete_vm_dup", seed=4502)
    by_zv: dict[int, list[Path]] = {}
    for f in sorted(d_ivm.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
        by_zv.setdefault(zk, []).append(f)
    drop_v: Path | None = None
    for s_idx, zk in enumerate(sorted(by_zv.keys())):
        fs_z = sorted(by_zv[zk], key=lambda p: int(pydicom.dcmread(str(p)).TemporalPositionIdentifier))
        for v_idx, f in enumerate(fs_z):
            if s_idx == 2 and v_idx == 3:
                drop_v = f
                continue
            ds = pydicom.dcmread(str(f))
            eff_v = 0 if (s_idx == 2 and v_idx == 1) else v_idx
            ds.InstanceNumber = 1 + eff_v * n_sl + s_idx
            ds.AcquisitionNumber = 1
            ds.TemporalPositionIdentifier = 1
            ds.save_as(str(f))
    assert drop_v is not None
    drop_v.unlink()
    s_ivm = load_series(d_ivm)
    assert any("Ambiguous temporal volume ordering" in w for w in s_ivm.warnings)


# =============================================================================
# 56. Round 9 Sol P1 & P2-2 + Opus P3-2 Fixes
# =============================================================================
def test_round9_sol_opus_fixes(tmp_path: Path) -> None:
    import pydicom
    from scipy import ndimage

    # 1. External mask with an interior 14 mm radius carved exclusion hole over bright tissue
    #    MUST NOT trigger focal_total_signal_void, while an actual enclosed zero-signal cavity
    #    inside the mask still FAILS (Sol P1)
    v3, a3, m3 = generate_phantom(shape=(64, 64, 40), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=4601)
    p_v3, _ = write_phantom_nifti(v3, a3, m3, tmp_path / "clean_hole_mask.nii.gz")
    fg_bin = ndimage.binary_fill_holes(v3 > 0.35 * float(np.max(v3))).astype(np.uint8)
    g = np.indices(v3.shape, dtype=np.float64)
    c_mid = np.array([32.0, 32.0, 20.0])
    dist_mm = np.sqrt(sum(((g[i] - c_mid[i]) * 2.0) ** 2 for i in range(3)))
    hole_sphere = dist_mm <= 14.0

    # Case A: solid mask vs mask with 14 mm radius hole carved out of bright tissue -> BOTH PASS
    p_msolid = tmp_path / "mask_solid.nii.gz"
    nib.save(nib.Nifti1Image(fg_bin, a3), str(p_msolid))
    assert _check(assess_path(p_v3, preset="t1w-3d", mask_path=p_msolid), "local_signal_void")["status"] == "pass"
    m_hole = fg_bin.copy()
    m_hole[hole_sphere] = 0
    p_mhole = tmp_path / "mask_with_14mm_hole.nii.gz"
    nib.save(nib.Nifti1Image(m_hole, a3), str(p_mhole))
    assert _check(assess_path(p_v3, preset="t1w-3d", mask_path=p_mhole), "local_signal_void")["status"] == "pass"

    # Case B: solid external mask WITH a real 14 mm radius zero-signal cavity inside the mask -> FAILS
    v3_zero = v3.copy()
    v3_zero[hole_sphere] = 0.0
    p_v3z, _ = write_phantom_nifti(v3_zero, a3, m3, tmp_path / "real_cavity_in_mask.nii.gz")
    assert _check(assess_path(p_v3z, preset="t1w-3d", mask_path=p_msolid), "local_signal_void")["status"] == "fail"

    # 2. Deleting ANY single InstanceNumber (all 20 slice x volume positions, including first/last slice
    #    and last volume) from a complete 5-slice x 4-volume volume-major DICOM stack emits an ambiguity
    #    warning, updates split wording, and preserves exact pixel ordering across all 4 volumes (Sol P2-2 + Round 10 P2)
    k_rep, n_sl = 4, 5
    v4, _, m4 = generate_phantom(shape=(32, 32, n_sl), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=k_rep, seed=4602)
    v4 = v4[:, :, :, :k_rep].copy()
    for vi in range(k_rep):
        v4[:, :, :, vi] += (vi + 1) * 200.0
    d_base = write_phantom_dicom(v4, (2.5, 2.5, 2.5), m4, tmp_path / "complete_vm_base", seed=4602)
    by_z_base: dict[int, list[Path]] = {}
    for f in sorted(d_base.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
        by_z_base.setdefault(zk, []).append(f)
    sorted_zks = sorted(by_z_base.keys())
    for s_idx, zk in enumerate(sorted_zks):
        fs_z = sorted(by_z_base[zk], key=lambda p: int(pydicom.dcmread(str(p)).TemporalPositionIdentifier))
        for v_idx, f in enumerate(fs_z):
            ds = pydicom.dcmread(str(f))
            ds.InstanceNumber = 1 + v_idx * n_sl + s_idx
            ds.AcquisitionNumber = 1
            ds.TemporalPositionIdentifier = 1
            ds.save_as(str(f))
    s_intact = load_series(d_base)
    # Test first slice, middle slice, and last slice across first, middle, and last volumes (including Sol's s=4, v=3!)
    for del_s, del_v in ((0, 0), (0, 3), (2, 0), (2, 2), (4, 0), (4, 2), (4, 3)):
        d_sub = tmp_path / f"miss_s{del_s}_v{del_v}"
        d_sub.mkdir()
        for f in sorted(d_base.glob("*.dcm")):
            dst = d_sub / f.name
            ds = pydicom.dcmread(str(f))
            zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
            s_idx = sorted_zks.index(zk)
            v_idx = (int(ds.InstanceNumber) - 1 - s_idx) // n_sl
            if s_idx == del_s and v_idx == del_v:
                del ds.InstanceNumber
            ds.save_as(str(dst))
        s_m = load_series(d_sub)
        assert any("missing InstanceNumber" in w for w in s_m.warnings)
        assert any("best-effort fallback where InstanceNumber was missing" in w for w in s_m.warnings)
        assert np.array_equal(s_m.data, s_intact.data), f"volumes scrambled for del (s={del_s}, v={del_v})"

    # 2b. Non-linear and interleaved volume-major layouts also preserve exact volume ordering
    #     and dropped-frame attribution without slope extrapolation regressions (Sol Round 11 P2s)
    from collections import Counter
    for tag_name, stride_v, offsets_s, probe_pairs in (
        ("nonlinear", 7, [0, 2, 4, 6, 1], ((4, 0), (3, 3), (0, 0))),
        ("interleaved", 5, [0, 3, 1, 4, 2], ((3, 3), (3, 1), (0, 0))),
    ):
        for del_s, del_v in probe_pairs:
            d_del = tmp_path / f"{tag_name}_del_s{del_s}_v{del_v}"
            d_drp = tmp_path / f"{tag_name}_drp_s{del_s}_v{del_v}"
            d_del.mkdir()
            d_drp.mkdir()
            for f in sorted(d_base.glob("*.dcm")):
                ds = pydicom.dcmread(str(f))
                zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
                s_idx = sorted_zks.index(zk)
                v_idx = (int(ds.InstanceNumber) - 1 - s_idx) // n_sl
                ds.InstanceNumber = 1 + stride_v * v_idx + offsets_s[s_idx]
                if not (s_idx == del_s and v_idx == del_v):
                    ds.save_as(str(d_drp / f.name))
                else:
                    del ds.InstanceNumber
                ds.save_as(str(d_del / f.name))
            s_del = load_series(d_del)
            assert any("missing InstanceNumber" in w for w in s_del.warnings)
            assert np.array_equal(s_del.data, s_intact.data), f"{tag_name} tag del ({del_s},{del_v}) scrambled"
            s_drp = load_series(d_drp)
            gc = Counter(fr.group_key[-1] for fr in s_drp.frames)
            assert gc[del_v] == n_sl - 1 and all(gc[ov] == n_sl for ov in range(k_rep) if ov != del_v), (
                f"{tag_name} drop ({del_s},{del_v}) misattributed: {dict(gc)}"
            )

    # 2c. Ambiguous volume-major drops emit explicit ambiguity warning & best-effort wording (Sol Round 12 P2)
    #     and 1-based origin tie-break prefers completing origin 1 ahead of interval distance (Opus Round 12 P3)
    for amb_name, base_v, stride_v, offsets_s, del_s, del_v, expect_exact in (
        ("zero_il_00", 0, 5, [0, 3, 1, 4, 2], 0, 0, False),
        ("off101_il_33", 101, 5, [0, 3, 1, 4, 2], 3, 3, False),
        ("asym_gap_00", 1, 10, [0, 5, 6, 7, 8], 0, 0, True),
    ):
        d_amb = tmp_path / f"amb_{amb_name}"
        d_amb.mkdir()
        for f in sorted(d_base.glob("*.dcm")):
            ds = pydicom.dcmread(str(f))
            zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
            s_idx = sorted_zks.index(zk)
            v_idx = (int(ds.InstanceNumber) - 1 - s_idx) // n_sl
            if s_idx == del_s and v_idx == del_v:
                continue
            ds.InstanceNumber = base_v + stride_v * v_idx + offsets_s[s_idx]
            ds.save_as(str(d_amb / f.name))
        s_amb = load_series(d_amb)
        assert any("Ambiguous volume-major InstanceNumber alignment" in w for w in s_amb.warnings), (
            f"{amb_name} missing ambiguity warning: {s_amb.warnings}"
        )
        assert any("best-effort volume attribution where alignment was ambiguous" in w for w in s_amb.warnings), (
            f"{amb_name} split wording not updated: {s_amb.warnings}"
        )
        if expect_exact:
            gc = Counter(fr.group_key[-1] for fr in s_amb.frames)
            assert gc[del_v] == n_sl - 1 and all(gc[ov] == n_sl for ov in range(k_rep) if ov != del_v), (
                f"{amb_name} expected exact attribution: {dict(gc)}"
            )

    # 2d. Uneven volume spacing warns whenever multiple disjoint-volume-order assignments exist
    #     (gap drops (0,0) and (0,1)) while keeping exact best-effort attribution on (0,1), and stays
    #     silent on strictly interior drop (2,1) where volume assignment is uniquely forced
    for drop_s, drop_v, expect_warn, expect_exact in (
        (0, 0, True, False),
        (0, 1, True, True),
        (2, 1, False, True),
    ):
        d_un = tmp_path / f"uneven_spacing_drop_s{drop_s}_v{drop_v}"
        d_un.mkdir()
        for f in sorted(d_base.glob("*.dcm")):
            ds = pydicom.dcmread(str(f))
            zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
            s_idx = sorted_zks.index(zk)
            v_idx = (int(ds.InstanceNumber) - 1 - s_idx) // n_sl
            if s_idx == drop_s and v_idx == drop_v:
                continue
            ds.InstanceNumber = [1, 16, 26, 37][v_idx] if s_idx == 0 else ([10, 20, 31, 45][v_idx] + s_idx - 1)
            ds.save_as(str(d_un / f.name))
        s_un = load_series(d_un)
        has_amb = any("Ambiguous volume-major InstanceNumber alignment" in w for w in s_un.warnings)
        assert has_amb is expect_warn, f"uneven drop ({drop_s},{drop_v}) expect_warn={expect_warn}, warnings={s_un.warnings}"
        if expect_warn:
            assert any("best-effort volume attribution where alignment was ambiguous" in w for w in s_un.warnings)
        if expect_exact:
            gc = Counter(fr.group_key[-1] for fr in s_un.frames)
            assert gc[drop_v] == n_sl - 1 and all(gc[ov] == n_sl for ov in range(k_rep) if ov != drop_v)

    # 2f. Incomplete slice changing order within a single volume ([10,6,7,8,9] at v=1, drop (0,2))
    #     cannot silently suppress the ambiguity warning because multiple volume-order assignments fit
    d_inc_rev = tmp_path / "incomplete_slice_order_change"
    d_inc_rev.mkdir()
    for f in sorted(d_base.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
        s_idx = sorted_zks.index(zk)
        v_idx = (int(ds.InstanceNumber) - 1 - s_idx) // n_sl
        if s_idx == 0 and v_idx == 2:
            continue
        ds.InstanceNumber = [10, 6, 7, 8, 9][s_idx] if v_idx == 1 else (1 + 5 * v_idx + s_idx)
        ds.save_as(str(d_inc_rev / f.name))
    s_inc_rev = load_series(d_inc_rev)
    assert any("Ambiguous volume-major InstanceNumber alignment" in w for w in s_inc_rev.warnings)
    assert any("best-effort volume attribution where alignment was ambiguous" in w for w in s_inc_rev.warnings)

    # 2g. Best-effort fallback never moves a frame whose volume is uniquely forced by disjoint intervals
    v5, _, m5 = generate_phantom(shape=(32, 32, 4), voxel_sizes_mm=(2.5, 2.5, 2.5), contrast="epi", n_volumes=5, seed=4605)
    v5 = v5[:, :, :, :5].copy()
    for vi in range(5):
        v5[:, :, :, vi] += (vi + 1) * 200.0
    d_forced = write_phantom_dicom(v5, (2.5, 2.5, 2.5), m5, tmp_path / "forced_frame_fallback", seed=4605)
    rows_inst = [
        [4, 6, 3, 5],
        [9, 11, 8, 10],
        [34, 36, 28, 22],
        [45, 42, 44, 38],
        [55, 60, 67, 68],
    ]
    by_z5: dict[int, list[Path]] = {}
    for f in sorted(d_forced.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        by_z5.setdefault(int(round(float(ds.ImagePositionPatient[2]) * 100.0)), []).append(f)
    for s_idx, zk in enumerate(sorted(by_z5.keys())):
        fs_z = sorted(by_z5[zk], key=lambda p: int(pydicom.dcmread(str(p)).TemporalPositionIdentifier))
        for v_idx, f in enumerate(fs_z):
            if s_idx == 0 and v_idx == 3:
                f.unlink()
                continue
            ds = pydicom.dcmread(str(f))
            ds.InstanceNumber = rows_inst[v_idx][s_idx]
            ds.AcquisitionNumber = 1
            ds.TemporalPositionIdentifier = 1
            ds.save_as(str(f))
    s_forced = load_series(d_forced)
    assert any("Ambiguous volume-major InstanceNumber alignment" in w for w in s_forced.warnings)
    gc_forced = Counter(fr.group_key[-1] for fr in s_forced.frames)
    # Volumes 0, 1, and 2 have uniquely forced slice-0 frames (4, 9, 34); drop must be in vol 3 or 4
    assert gc_forced[0] == 4 and gc_forced[1] == 4 and gc_forced[2] == 4
    assert (gc_forced[3], gc_forced[4]) in ((3, 4), (4, 3))

    # 2e. Reversed per-volume slice order disables single-regime shortcut and warns, and an earlier
    #     unnumbered slice never suppresses the volume-major ambiguity warning (Sol Round 14 P2s)
    d_rev = tmp_path / "reversed_vol_slice_order"
    d_rev.mkdir()
    for f in sorted(d_base.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
        s_idx = sorted_zks.index(zk)
        v_idx = (int(ds.InstanceNumber) - 1 - s_idx) // n_sl
        if s_idx == 0 and v_idx == 3:
            continue
        ds.InstanceNumber = 1 + 5 * v_idx + ((4 - s_idx) if v_idx in (1, 2) else s_idx)
        ds.save_as(str(d_rev / f.name))
    s_rev = load_series(d_rev)
    assert any("Ambiguous volume-major InstanceNumber alignment" in w for w in s_rev.warnings)
    assert any("best-effort volume attribution where alignment was ambiguous" in w for w in s_rev.warnings)

    d_comb = tmp_path / "unnumbered_slice0_plus_ambig_drop4"
    d_comb.mkdir()
    for f in sorted(d_base.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
        s_idx = sorted_zks.index(zk)
        v_idx = (int(ds.InstanceNumber) - 1 - s_idx) // n_sl
        if s_idx == 4 and v_idx == 3:
            continue
        if s_idx == 0:
            del ds.InstanceNumber
        ds.save_as(str(d_comb / f.name))
    s_comb = load_series(d_comb)
    assert any("Ambiguous temporal volume alignment" in w for w in s_comb.warnings)
    assert any("Ambiguous volume-major InstanceNumber alignment" in w for w in s_comb.warnings)
    assert any("best-effort fallback where InstanceNumber was missing" in w for w in s_comb.warnings)
    assert any("best-effort volume attribution where alignment was ambiguous" in w for w in s_comb.warnings)

    # 3. Complete volume-major stack with duplicate InstanceNumber also emits ambiguity warning (Opus P3-2)
    d_cvm = write_phantom_dicom(v4, (2.5, 2.5, 2.5), m4, tmp_path / "complete_vm_dup", seed=4603)
    by_zv: dict[int, list[Path]] = {}
    for f in sorted(d_cvm.glob("*.dcm")):
        ds = pydicom.dcmread(str(f))
        zk = int(round(float(ds.ImagePositionPatient[2]) * 100.0))
        by_zv.setdefault(zk, []).append(f)
    for s_idx, zk in enumerate(sorted(by_zv.keys())):
        fs_z = sorted(by_zv[zk], key=lambda p: int(pydicom.dcmread(str(p)).TemporalPositionIdentifier))
        for v_idx, f in enumerate(fs_z):
            ds = pydicom.dcmread(str(f))
            eff_v = 0 if (s_idx == 2 and v_idx == 1) else v_idx
            ds.InstanceNumber = 1 + eff_v * n_sl + s_idx
            ds.AcquisitionNumber = 1
            ds.TemporalPositionIdentifier = 1
            ds.save_as(str(f))
    s_cvm = load_series(d_cvm)
    assert any("Ambiguous temporal volume ordering" in w for w in s_cvm.warnings)


# =============================================================================
# 23. ProtoQC 0.2.0 Ergonomics (BIDS inheritance, init-profile, show, mosaic)
# =============================================================================
def test_bids_sidecar_inheritance_and_symlinks(tmp_path: Path) -> None:
    import os

    bids_root = tmp_path / "ds_bids"
    (bids_root / "sub-01" / "anat").mkdir(parents=True)
    (bids_root / "sub-01" / "func").mkdir(parents=True)
    (bids_root / ".git" / "annex" / "objects").mkdir(parents=True)

    (bids_root / "dataset_description.json").write_text(
        json.dumps({"Name": "Demo", "BIDSVersion": "1.9.0"}), encoding="utf-8"
    )
    (bids_root / "T1w.json").write_text(
        json.dumps({"RepetitionTime": 2.5, "EchoTime": 0.00393, "FlipAngle": 8.0, "MagneticFieldStrength": 3.0}),
        encoding="utf-8",
    )
    (bids_root / "task-flanker_bold.json").write_text(
        json.dumps({"RepetitionTime": 2.0, "TaskName": "flanker"}), encoding="utf-8"
    )
    # Unrelated subject sidecar at root must never match sub-01
    (bids_root / "sub-02_T1w.json").write_text(json.dumps({"RepetitionTime": 9.9}), encoding="utf-8")

    # 1. Root inheritance + subject override on sub-01_T1w.nii.gz
    vol, aff, _ = generate_phantom(shape=(32, 32, 24), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=5101)
    t1_path = bids_root / "sub-01" / "anat" / "sub-01_T1w.nii.gz"
    nib.save(nib.Nifti1Image(vol.astype(np.float32), aff), str(t1_path))
    s_root = load_series(t1_path)
    assert abs(s_root.metadata["RepetitionTimeMs"] - 2500.0) < 1e-6
    assert abs(s_root.metadata["EchoTimeMs"] - 3.93) < 1e-6
    assert s_root.sidecar_sources == ["T1w.json"]

    # Subject-level sidecar overrides TR while preserving root TE (BIDS-root-relative provenance)
    (bids_root / "sub-01" / "anat" / "sub-01_T1w.json").write_text(
        json.dumps({"RepetitionTime": 2.3}), encoding="utf-8"
    )
    s_ov = load_series(t1_path)
    assert abs(s_ov.metadata["RepetitionTimeMs"] - 2300.0) < 1e-6
    assert abs(s_ov.metadata["EchoTimeMs"] - 3.93) < 1e-6
    assert s_ov.sidecar_sources == ["T1w.json", "sub-01/anat/sub-01_T1w.json"]

    # Explicit sidecar replaces auto-discovery
    override_sc = tmp_path / "explicit.json"
    override_sc.write_text(json.dumps({"RepetitionTime": 1.8}), encoding="utf-8")
    s_exp = load_series(t1_path, sidecar_path=override_sc)
    assert abs(s_exp.metadata["RepetitionTimeMs"] - 1800.0) < 1e-6
    assert "EchoTimeMs" not in s_exp.metadata
    assert s_exp.sidecar_sources == ["explicit.json"]

    # Non-object JSON sidecar must fail explicitly rather than being silently ignored
    bad_list_sc = tmp_path / "bad_list.json"
    bad_list_sc.write_text("[]", encoding="utf-8")
    with pytest.raises(InputLoadError, match="must decode to a JSON object"):
        load_series(t1_path, sidecar_path=bad_list_sc)

    # 2. DataLad-style symlink preserves logical BIDS path for task-flanker_bold.json
    vol_b, aff_b, _ = generate_phantom(shape=(32, 32, 20), voxel_sizes_mm=(2.0, 2.0, 2.0), contrast="epi", n_volumes=8, seed=5102)
    annex_blob = bids_root / ".git" / "annex" / "objects" / "MD5E-bold-blob.nii.gz"
    nib.save(nib.Nifti1Image(vol_b.astype(np.float32), aff_b), str(annex_blob))
    bold_link = bids_root / "sub-01" / "func" / "sub-01_task-flanker_run-1_bold.nii.gz"
    os.symlink(os.path.relpath(annex_blob, bold_link.parent), bold_link)
    s_bold = load_series(bold_link)
    assert abs(s_bold.metadata["RepetitionTimeMs"] - 2000.0) < 1e-6
    assert s_bold.metadata["TaskName"] == "flanker"
    assert s_bold.sidecar_sources == ["task-flanker_bold.json"]

    # Ambiguous same-level sidecars emit a warning
    (bids_root / "run-1_bold.json").write_text(json.dumps({"EchoTime": 0.03}), encoding="utf-8")
    s_ambig = load_series(bold_link)
    assert any("Ambiguous BIDS sidecars" in w for w in s_ambig.warnings)
    (bids_root / "run-1_bold.json").unlink()

    # 3. Derivative / sourcedata boundary blocks inheriting raw root sidecars when derivative lacks dataset_description.json
    deriv_dir = bids_root / "derivatives" / "custom" / "sub-01" / "anat"
    deriv_dir.mkdir(parents=True)
    deriv_t1 = deriv_dir / "sub-01_desc-preproc_T1w.nii.gz"
    nib.save(nib.Nifti1Image(vol.astype(np.float32), aff), str(deriv_t1))
    s_deriv = load_series(deriv_t1)
    assert "RepetitionTimeMs" not in s_deriv.metadata
    assert s_deriv.sidecar_sources == []

    # When derivative has its OWN dataset_description.json, it inherits only within that derivative root
    (bids_root / "derivatives" / "custom" / "dataset_description.json").write_text(
        json.dumps({"Name": "CustomDeriv", "BIDSVersion": "1.9.0", "DatasetType": "derivative"}),
        encoding="utf-8",
    )
    (bids_root / "derivatives" / "custom" / "T1w.json").write_text(
        json.dumps({"RepetitionTime": 1.5}), encoding="utf-8"
    )
    s_deriv_own = load_series(deriv_t1)
    assert abs(s_deriv_own.metadata["RepetitionTimeMs"] - 1500.0) < 1e-6
    assert "EchoTimeMs" not in s_deriv_own.metadata
    assert s_deriv_own.sidecar_sources == ["T1w.json"]

    # 4. Non-BIDS directory (no dataset_description.json) never inherits parent JSON
    non_bids = tmp_path / "plain" / "sub"
    non_bids.mkdir(parents=True)
    (tmp_path / "plain" / "T1w.json").write_text(json.dumps({"RepetitionTime": 7.7}), encoding="utf-8")
    plain_t1 = non_bids / "sub-01_T1w.nii.gz"
    nib.save(nib.Nifti1Image(vol.astype(np.float32), aff), str(plain_t1))
    s_plain = load_series(plain_t1)
    assert "RepetitionTimeMs" not in s_plain.metadata


def test_calibrate_sidecar_and_cli_stdout(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    # 1. Shared --sidecar on non-BIDS reference scans
    shared_sc = tmp_path / "shared_t1w.json"
    shared_sc.write_text(
        json.dumps({"RepetitionTime": 2.3, "EchoTime": 0.003, "SliceEncodingDirection": "k"}),
        encoding="utf-8",
    )
    refs = []
    for seed in (5201, 5202, 5203):
        vol, aff, _ = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=seed)
        p = tmp_path / f"ref_{seed}.nii.gz"
        nib.save(nib.Nifti1Image(vol.astype(np.float32), aff), str(p))
        refs.append(str(p))

    prof_path = tmp_path / "prof.yaml"
    prof_path.write_text(
        yaml.safe_dump(
            {
                "profile_version": 1,
                "name": "cal-sidecar-test",
                "extends": "t1w-3d",
                "acquisition": {"tr_ms": {"value": 2300.0, "rel_tol": 0.02}},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    out_base = tmp_path / "baseline.json"
    rc = cli_main(["calibrate", *refs, "--profile", str(prof_path), "--sidecar", str(shared_sc), "--out", str(out_base)])
    assert rc == 0
    captured = capsys.readouterr()
    assert "leave_one_out_fpr=" in captured.out
    assert "leave_one_out_warn_or_fail_rate=" in captured.out
    assert "profile_sha256=" in captured.out
    assert out_base.is_file()

    # 2. BIDS root inheritance works automatically in calibrate without --sidecar
    bids = tmp_path / "bids_cal"
    bids.mkdir()
    (bids / "dataset_description.json").write_text(json.dumps({"Name": "Cal", "BIDSVersion": "1.9.0"}), encoding="utf-8")
    (bids / "T1w.json").write_text(
        json.dumps({"RepetitionTime": 2.3, "SliceEncodingDirection": "k"}), encoding="utf-8"
    )
    bids_refs = []
    for idx, seed in enumerate((5211, 5212, 5213), start=1):
        sub_dir = bids / f"sub-0{idx}" / "anat"
        sub_dir.mkdir(parents=True)
        vol, aff, _ = generate_phantom(shape=(64, 64, 32), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=seed)
        p = sub_dir / f"sub-0{idx}_T1w.nii.gz"
        nib.save(nib.Nifti1Image(vol.astype(np.float32), aff), str(p))
        bids_refs.append(str(p))
    out_bids_base = tmp_path / "bids_baseline.json"
    rc_b = cli_main(["calibrate", *bids_refs, "--profile", str(prof_path), "--out", str(out_bids_base)])
    assert rc_b == 0
    assert out_bids_base.is_file()


def test_init_profile_compact_flags_and_unknown_axis(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    # Under-specified sagittal NIfTI (shape 32x64x64, no dim_info, no SliceEncodingDirection)
    vol, aff, _ = generate_phantom(shape=(32, 64, 64), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=5301)
    raw_nii = tmp_path / "sag_noslice.nii.gz"
    nib.save(nib.Nifti1Image(vol.astype(np.float32), aff), str(raw_nii))

    # 1. Without --slice-axis: warns on stderr, omits guessed slice_axis and num_slices, emits compact extends
    draft_unknown = tmp_path / "draft_unknown.yaml"
    rc1 = cli_main(["init-profile", str(raw_nii), "--preset", "t1w-3d", "--name", "unknown-axis", "--out", str(draft_unknown)])
    assert rc1 == 0
    cap1 = capsys.readouterr()
    assert "--slice-axis" in cap1.err
    d1 = yaml.safe_load(draft_unknown.read_text(encoding="utf-8"))
    assert d1["extends"] == "t1w-3d"
    assert "checks" not in d1
    assert "slice_axis" not in d1.get("geometry", {})
    assert "num_slices" not in d1["acquisition"]
    assert cli_main(["validate-profile", str(draft_unknown)]) == 0
    capsys.readouterr()

    # 2. With --slice-axis 0 --defaced: no unknown-axis warning, locks axis 0 & num_slices=32 & defaced=True
    draft_sag = tmp_path / "draft_sag.yaml"
    rc2 = cli_main(
        [
            "init-profile",
            str(raw_nii),
            "--preset",
            "t1w-3d",
            "--slice-axis",
            "0",
            "--defaced",
            "--name",
            "sag-custom",
            "--out",
            str(draft_sag),
        ]
    )
    assert rc2 == 0
    cap2 = capsys.readouterr()
    assert "--slice-axis" not in cap2.err
    d2 = yaml.safe_load(draft_sag.read_text(encoding="utf-8"))
    assert d2["extends"] == "t1w-3d"
    assert "checks" not in d2
    assert d2["geometry"]["slice_axis"] == "0"
    assert d2["geometry"]["defaced"] is True
    assert d2["acquisition"]["num_slices"] == {"value": 32, "tol": 0}
    assert cli_main(["validate-profile", str(draft_sag)]) == 0
    capsys.readouterr()

    # 3. With --full: emits expanded profile including checks
    draft_full = tmp_path / "draft_full.yaml"
    rc3 = cli_main(["init-profile", str(raw_nii), "--preset", "t1w-3d", "--slice-axis", "0", "--full", "--out", str(draft_full)])
    assert rc3 == 0
    d3 = yaml.safe_load(draft_full.read_text(encoding="utf-8"))
    assert "extends" not in d3
    assert "checks" in d3
    assert cli_main(["validate-profile", str(draft_full)]) == 0


def test_cli_summary_show_mosaic_and_default_out(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    vol, aff, meta = generate_phantom(shape=(64, 64, 36), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=5401)
    vol_z, aff_z, meta_z, _ = apply_injections(vol, aff, meta, ["zero-slice:18"])
    z_nii, _ = write_phantom_nifti(vol_z, aff_z, meta_z, tmp_path / "blank_demo.nii.gz")

    # 1. Default --out directory under ./protoqc_out/<stem>
    monkeypatch.chdir(tmp_path)
    rc_def = cli_main(["run", str(z_nii), "--preset", "t1w-3d", "--html"])
    assert rc_def == 1
    cap_def = capsys.readouterr()
    first_line = cap_def.out.splitlines()[0]
    assert first_line.startswith("verdict=FAIL ")
    assert "[FAIL] blank_slice:" in cap_def.out
    assert "slice=18" in cap_def.out
    default_out = tmp_path / "protoqc_out" / "blank_demo"
    assert (default_out / "report.json").is_file()
    assert (default_out / "report.html").is_file()
    assert (default_out / "mosaic.png").is_file()
    assert (default_out / "mosaic.png").read_bytes().startswith(b"\x89PNG\r\n\x1a\n")

    # 2. Default --out allows idempotent re-run of the SAME input, but refuses to overwrite a DIFFERENT input
    assert cli_main(["run", str(z_nii), "--preset", "t1w-3d", "--quiet"]) == 1
    capsys.readouterr()

    other_dir = tmp_path / "other"
    other_dir.mkdir()
    vol2, aff2, meta2 = generate_phantom(shape=(64, 64, 36), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=5402)
    other_same_stem, _ = write_phantom_nifti(vol2, aff2, meta2, other_dir / "blank_demo.nii.gz")
    rc_coll = cli_main(["run", str(other_same_stem), "--preset", "t1w-3d"])
    assert rc_coll == 3
    cap_coll = capsys.readouterr()
    assert "different input" in cap_coll.err

    # 3. Byte-identical mosaic.png across repeated runs, and --write-mosaic without --html
    out_m1 = tmp_path / "out_m1"
    out_m2 = tmp_path / "out_m2"
    assert cli_main(["run", str(z_nii), "--preset", "t1w-3d", "--out", str(out_m1), "--write-mosaic", "--quiet"]) == 1
    cap_q = capsys.readouterr()
    assert len(cap_q.out.strip().splitlines()) == 1
    assert (out_m1 / "mosaic.png").is_file()
    assert not (out_m1 / "report.html").exists()

    assert cli_main(["run", str(z_nii), "--preset", "t1w-3d", "--out", str(out_m2), "--write-mosaic", "--quiet"]) == 1
    capsys.readouterr()
    assert (out_m1 / "mosaic.png").read_bytes() == (out_m2 / "mosaic.png").read_bytes()

    # Stale mosaic.png removed when re-run without --html / --write-mosaic
    assert cli_main(["run", str(z_nii), "--preset", "t1w-3d", "--out", str(out_m1), "--quiet"]) == 1
    capsys.readouterr()
    assert not (out_m1 / "mosaic.png").exists()

    # 4. protoqc show displays slice_axis_source and sidecar_sources persisted in report.json
    assert cli_main(["show", str(default_out)]) == 0
    cap_show = capsys.readouterr()
    assert "blank_demo.nii.gz" in cap_show.out
    assert "slice_axis: 2 (bids_sidecar)" in cap_show.out
    assert "sidecars: blank_demo.json" in cap_show.out
    assert "blank_slice" in cap_show.out
    assert "slice=18" in cap_show.out

    assert cli_main(["show", str(default_out / "report.json")]) == 0
    capsys.readouterr()
    assert cli_main(["show", str(tmp_path / "does_not_exist")]) == 3
    capsys.readouterr()

    # Malformed saved report.json exits 3 cleanly without traceback
    for bad_payload in ({"verdict": "PASS", "checks": None}, {"verdict": "PASS", "checks": [], "input": []}):
        bad_rep = tmp_path / "bad_report.json"
        bad_rep.write_text(json.dumps(bad_payload), encoding="utf-8")
        assert cli_main(["show", str(bad_rep)]) == 3
        assert "error:" in capsys.readouterr().err
