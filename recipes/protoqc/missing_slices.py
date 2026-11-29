"""Deterministic two-layer missing-slice and slice-integrity assessment."""

from __future__ import annotations

from typing import Any

import numpy as np
from scipy import ndimage

from .io_loader import FrameRecord, LoadedSeries, get_reference_volume_3d


def _status_for_severity(severity: str, level: str) -> str:
    """Map check severity ('fail'|'warn'|'info') and trigger level ('fail'|'warn') to status."""
    if severity == "info":
        return "info"
    if level == "fail" and severity == "fail":
        return "fail"
    return "warn"


def _robust_mad_sigma(values: np.ndarray, floor: float = 1e-6) -> tuple[float, float]:
    arr = np.asarray(values, dtype=np.float64)
    arr = arr[np.isfinite(arr)]
    if arr.size == 0:
        return 0.0, floor
    med = float(np.median(arr))
    mad = float(np.median(np.abs(arr - med)))
    sigma = max(1.4826 * mad, floor)
    return med, sigma


def _sliding_median(arr: np.ndarray, window: int) -> np.ndarray:
    """Deterministic sliding median with edge clamping."""
    n = arr.shape[0]
    if n == 0:
        return arr.copy()
    w = max(3, int(window) | 1)
    half = w // 2
    out = np.empty(n, dtype=np.float64)
    for i in range(n):
        lo = max(0, i - half)
        hi = min(n, i + half + 1)
        seg = arr[lo:hi]
        finite = seg[np.isfinite(seg)]
        out[i] = float(np.median(finite)) if finite.size > 0 else np.nan
    return out


def _ncc_masked(a: np.ndarray, b: np.ndarray, mask: np.ndarray) -> float:
    """Normalized cross-correlation over a boolean foreground union mask."""
    if not np.any(mask):
        return np.nan
    xa = a[mask].astype(np.float64, copy=False)
    xb = b[mask].astype(np.float64, copy=False)
    finite = np.isfinite(xa) & np.isfinite(xb)
    if np.count_nonzero(finite) < 8:
        return np.nan
    xa = xa[finite]
    xb = xb[finite]
    da = xa - float(np.mean(xa))
    db = xb - float(np.mean(xb))
    denom = float(np.linalg.norm(da) * np.linalg.norm(db))
    if denom <= 1e-12:
        return np.nan
    return float(np.clip(np.dot(da, db) / denom, -1.0, 1.0))


def _nrmse_masked(a: np.ndarray, b: np.ndarray, mask: np.ndarray) -> float:
    if not np.any(mask):
        return np.nan
    xa = a[mask].astype(np.float64, copy=False)
    xb = b[mask].astype(np.float64, copy=False)
    finite = np.isfinite(xa) & np.isfinite(xb)
    if np.count_nonzero(finite) < 8:
        return np.nan
    xa = xa[finite]
    xb = xb[finite]
    denom = float(np.linalg.norm(xa))
    if denom <= 1e-12:
        return np.nan
    return float(np.linalg.norm(xa - xb) / denom)


def _orient_slice_last(volume: np.ndarray, slice_axis: int) -> np.ndarray:
    """Return a view with native slice axis moved to axis 2 (no resampling)."""
    inplane = [ax for ax in (0, 1, 2) if ax != slice_axis]
    if volume.ndim == 3:
        return np.transpose(volume, (inplane[0], inplane[1], slice_axis))
    return np.transpose(volume, (inplane[0], inplane[1], slice_axis, 3))


def assess_header_missing_slices(
    series: LoadedSeries,
    profile: dict[str, Any],
) -> dict[str, Any]:
    """Layer 1: DICOM/header physical geometry missing-slice and consistency check."""
    cfg = profile["checks"]["missing_slice_header"]
    if not cfg["enabled"]:
        return {
            "id": "missing_slice_header",
            "status": "skipped",
            "severity": cfg["severity"],
            "message": "Check disabled by profile.",
            "value": None,
            "findings": [],
        }

    if series.source_format != "dicom" or not series.frames:
        status = "unavailable" if cfg.get("require_header_positions", False) else "skipped"
        st = series.metadata.get("SliceTiming")
        n_slices = int(series.data.shape[series.slice_axis])
        if series.spatial_affine_singular:
            return {
                "id": "missing_slice_header",
                "status": _status_for_severity(cfg["severity"], "fail"),
                "severity": cfg["severity"],
                "message": (
                    "NIfTI spatial affine is singular, non-finite, or has non-positive voxel sizes; "
                    "physical slice geometry is invalid."
                ),
                "value": {"missing_estimated": None, "n_slices": n_slices},
                "findings": [
                    {
                        "kind": "singular_spatial_affine",
                        "source_label": series.source_label,
                    }
                ],
            }
        if series.spatial_affine_scale_mismatch:
            return {
                "id": "missing_slice_header",
                "status": _status_for_severity(cfg["severity"], "fail"),
                "severity": cfg["severity"],
                "message": (
                    "NIfTI pixdim voxel sizes disagree with coded sform/qform affine scales; "
                    "physical slice geometry is inconsistent."
                ),
                "value": {"missing_estimated": None, "n_slices": n_slices},
                "findings": [
                    {
                        "kind": "pixdim_affine_scale_mismatch",
                        "source_label": series.source_label,
                        "affine_voxel_sizes_mm": [round(float(v), 4) for v in series.voxel_sizes_mm],
                    }
                ],
            }
        if isinstance(st, list) and len(st) != n_slices:
            return {
                "id": "missing_slice_header",
                "status": _status_for_severity(cfg["severity"], "fail"),
                "severity": cfg["severity"],
                "message": (
                    f"BIDS SliceTiming length ({len(st)}) disagrees with volume slice count ({n_slices}); "
                    "per-slice physical positions unavailable in NIfTI."
                ),
                "value": {"slice_timing_len": len(st), "n_slices": n_slices},
                "findings": [
                    {
                        "kind": "slice_timing_mismatch",
                        "expected": len(st),
                        "observed": n_slices,
                    }
                ],
            }
        return {
            "id": "missing_slice_header",
            "status": status,
            "severity": cfg["severity"],
            "message": (
                "Per-slice DICOM physical positions are unavailable in NIfTI input; "
                "relying on acquisition slice count and image-level discontinuity checks."
            ),
            "value": {"missing_estimated": None, "n_slices": n_slices},
            "findings": [],
        }

    groups: dict[tuple[Any, ...], list[FrameRecord]] = {}
    for rec in series.frames:
        groups.setdefault(rec.group_key, []).append(rec)

    gap_tol = float(cfg["gap_tol_rel"])
    dup_tol = float(cfg["duplicate_pos_mm"])
    ori_tol = float(cfg["orientation_tol_cos"])
    fail_missing = int(cfg["fail_missing_count"])
    req_pos = bool(cfg.get("require_header_positions", False))

    acq_spacing_rule = profile["acquisition"].get("slice_spacing_mm")
    expected_spacing: float | None = None
    if isinstance(acq_spacing_rule, (int, float)):
        expected_spacing = float(acq_spacing_rule)
    elif isinstance(acq_spacing_rule, dict) and isinstance(acq_spacing_rule.get("value"), (int, float)):
        expected_spacing = float(acq_spacing_rule["value"])

    findings: list[dict[str, Any]] = []
    total_missing_est = 0
    total_duplicates = 0
    total_irregular = 0
    total_ori_errors = 0
    total_missing_pos_frames = 0
    total_group_misalignments = 0
    total_inplane_shifts = 0
    total_ps_mismatches = 0
    sbs_warnings: list[str] = []

    group_keys = sorted(groups.keys())
    group_counts = [len(groups[gk]) for gk in group_keys]
    if len(set(group_counts)) > 1:
        findings.append(
            {
                "kind": "incomplete_temporal_or_echo_group",
                "group_counts": {str(gk): len(groups[gk]) for gk in group_keys},
            }
        )

    # Establish ONE series-wide reference orientation and pixel spacing from earliest valid frame
    series_ref_r: np.ndarray | None = None
    series_ref_c: np.ndarray | None = None
    series_ref_n: np.ndarray | None = None
    series_ref_ps: np.ndarray | None = None
    for gk in group_keys:
        for r in groups[gk]:
            if series_ref_r is None and r.has_iop and r.row_vec is not None and r.col_vec is not None and r.normal is not None:
                series_ref_r = np.asarray(r.row_vec, dtype=np.float64)
                series_ref_c = np.asarray(r.col_vec, dtype=np.float64)
                series_ref_n = np.asarray(r.normal, dtype=np.float64)
            if series_ref_ps is None and r.pixel_spacing_mm is not None:
                series_ref_ps = np.asarray(r.pixel_spacing_mm, dtype=np.float64)
            if series_ref_r is not None and series_ref_ps is not None:
                break
        if series_ref_r is not None and series_ref_ps is not None:
            break

    # Track reference group's full 3D positions for cross-group alignment check
    ref_group_3d: list[tuple[float, float, float]] | None = None
    ref_group_key = group_keys[0]

    for gk in group_keys:
        recs = groups[gk]

        # Flag geometrically invalid (non-unit / non-orthogonal) ImageOrientationPatient as orientation errors
        invalid_iop_recs = [r for r in recs if r.iop_invalid]
        if invalid_iop_recs:
            total_ori_errors += len(invalid_iop_recs)
            findings.append(
                {
                    "kind": "invalid_image_orientation",
                    "group": str(gk),
                    "invalid_frames": len(invalid_iop_recs),
                    "total_frames": len(recs),
                    "sample_files": [r.source_file for r in invalid_iop_recs[:5]],
                }
            )

        # Enforce original per-frame IPP and IOP presence independently of reprojection!
        missing_pos = [r for r in recs if (not r.has_ipp) or ((not r.has_iop) and (not r.iop_invalid))]
        if missing_pos:
            total_missing_pos_frames += len(missing_pos)
            findings.append(
                {
                    "kind": "missing_frame_geometry",
                    "group": str(gk),
                    "missing_frames": len(missing_pos),
                    "total_frames": len(recs),
                    "missing_ipp": sum(1 for r in missing_pos if not r.has_ipp),
                    "missing_iop": sum(1 for r in missing_pos if (not r.has_iop) and (not r.iop_invalid)),
                    "sample_files": [r.source_file for r in missing_pos[:5]],
                }
            )

        # Full series-wide orientation consistency: check BOTH row_vec and col_vec against series_ref
        if series_ref_r is not None and series_ref_c is not None:
            for idx, r in enumerate(recs):
                if not r.has_iop or r.row_vec is None or r.col_vec is None:
                    continue
                cos_r = float(np.dot(series_ref_r, np.asarray(r.row_vec, dtype=np.float64)))
                cos_c = float(np.dot(series_ref_c, np.asarray(r.col_vec, dtype=np.float64)))
                if cos_r < ori_tol or cos_c < ori_tol:
                    total_ori_errors += 1
                    findings.append(
                        {
                            "kind": "orientation_inconsistency",
                            "group": str(gk),
                            "slice_index": idx,
                            "source_file": r.source_file,
                            "cos_row": round(cos_r, 6),
                            "cos_col": round(cos_c, 6),
                        }
                    )

        # PixelSpacing presence and consistency across frames
        if series_ref_ps is not None:
            for idx, r in enumerate(recs):
                if r.pixel_spacing_mm is None:
                    total_ps_mismatches += 1
                    findings.append(
                        {
                            "kind": "pixel_spacing_missing",
                            "group": str(gk),
                            "slice_index": idx,
                            "source_file": r.source_file,
                            "reference_mm": [round(float(x), 4) for x in series_ref_ps],
                        }
                    )
                    continue
                ps_diff = float(np.max(np.abs(np.asarray(r.pixel_spacing_mm, dtype=np.float64) - series_ref_ps)))
                if ps_diff > 1e-3:
                    total_ps_mismatches += 1
                    findings.append(
                        {
                            "kind": "pixel_spacing_mismatch",
                            "group": str(gk),
                            "slice_index": idx,
                            "source_file": r.source_file,
                            "observed_mm": [round(float(x), 4) for x in r.pixel_spacing_mm],
                            "reference_mm": [round(float(x), 4) for x in series_ref_ps],
                        }
                    )
        else:
            total_ps_mismatches += len(recs)
            findings.append(
                {
                    "kind": "pixel_spacing_missing",
                    "group": str(gk),
                    "missing_frames": len(recs),
                    "sample_files": [r.source_file for r in recs[:5]],
                }
            )

        pos_recs = [r for r in recs if r.has_ipp and r.position_mm is not None and r.projected_pos_mm is not None]
        if not pos_recs:
            continue

        # Full 3D cross-group alignment check (runs for >= 1 slice per group, catching shifted single-slice groups!)
        pos_3d_list = [r.position_mm for r in pos_recs if r.position_mm is not None]
        if gk == ref_group_key:
            ref_group_3d = pos_3d_list
        elif ref_group_3d is not None and len(pos_3d_list) == len(ref_group_3d):
            max_shift_3d = max(
                float(np.linalg.norm(np.asarray(p, dtype=np.float64) - np.asarray(p0, dtype=np.float64)))
                for p, p0 in zip(pos_3d_list, ref_group_3d)
            )
            if max_shift_3d > max(0.1, dup_tol * 10.0):
                total_group_misalignments += 1
                findings.append(
                    {
                        "kind": "group_position_mismatch",
                        "group": str(gk),
                        "reference_group": str(ref_group_key),
                        "max_position_diff_mm": round(max_shift_3d, 4),
                    }
                )

        if len(pos_recs) < 2:
            continue

        coords = np.asarray([float(r.projected_pos_mm) for r in pos_recs], dtype=np.float64)

        # Within-group in-plane origin collinearity check along series_ref_n
        if series_ref_n is not None:
            for k in range(len(pos_recs) - 1):
                dp = np.asarray(pos_recs[k + 1].position_mm, dtype=np.float64) - np.asarray(
                    pos_recs[k].position_mm, dtype=np.float64
                )
                proj_step = float(np.dot(dp, series_ref_n))
                inplane_drift = float(np.linalg.norm(dp - proj_step * series_ref_n))
                if inplane_drift > max(0.1, dup_tol * 10.0):
                    total_inplane_shifts += 1
                    findings.append(
                        {
                            "kind": "inplane_origin_shift",
                            "group": str(gk),
                            "between_slices": [k, k + 1],
                            "inplane_shift_mm": round(inplane_drift, 4),
                            "files": [pos_recs[k].source_file, pos_recs[k + 1].source_file],
                        }
                    )

        diffs = np.diff(coords)

        # Detect duplicate positions BEFORE inferring spacing s_star so an all-duplicate stack
        # ([0, 0, 0], where pos_diffs is empty) STILL reports duplicate_slice_position!
        for k, d in enumerate(diffs):
            if abs(d) <= dup_tol:
                r0 = pos_recs[k]
                r1 = pos_recs[k + 1]
                total_duplicates += 1
                findings.append(
                    {
                        "kind": "duplicate_slice_position",
                        "group": str(gk),
                        "slice_index": k,
                        "next_slice_index": k + 1,
                        "position_mm": round(float(coords[k]), 4),
                        "delta_mm": round(float(d), 6),
                        "identical_pixels": r0.pixel_sha256 == r1.pixel_sha256,
                        "files": [r0.source_file, r1.source_file],
                    }
                )

        pos_diffs = diffs[diffs > dup_tol]
        med_diff = float(np.median(pos_diffs)) if pos_diffs.size > 0 else None
        sbs_vals = [
            float(r.spacing_between_slices_mm)
            for r in pos_recs
            if r.spacing_between_slices_mm is not None and float(r.spacing_between_slices_mm) > 0.0
        ]
        sbs_med = float(np.median(sbs_vals)) if sbs_vals else None
        st_vals = [
            float(r.slice_thickness_mm)
            for r in pos_recs
            if r.slice_thickness_mm is not None and float(r.slice_thickness_mm) > 0.0
        ]
        st_med = float(np.median(st_vals)) if st_vals else None

        # Determine nominal spacing s* and check SpacingBetweenSlices vs measured step.
        # Only trust SpacingBetweenSlices as a dropped-interleave nominal step when:
        #   (a) expected_spacing is not explicitly overriding nominal spacing,
        #   (b) med_diff / sbs_med is close to 2 (half-drop / dropped interleave packet), AND
        #   (c) it does NOT tightly match the vendor gap-only convention (step ~= SliceThickness +
        #       SpacingBetweenSlices within min(10% of step, 0.25 mm) with sbs_med < 0.8 * SliceThickness).
        #       This separates true gap-only headers (ST=5, SBS=1, step=6 -> WARN) from overlapping-slice
        #       half-drops (ST=3.5 or 4.0, SBS=2, step=4 -> FAIL).
        is_half_drop_sbs = False
        s_star: float | None = None
        used_protocol_spacing = False
        if expected_spacing is not None and expected_spacing > 0.0:
            if med_diff is not None:
                exp_ratio = med_diff / expected_spacing
                exp_mult = round(exp_ratio)
                if abs(med_diff - expected_spacing) <= gap_tol * expected_spacing or (
                    exp_mult >= 2 and abs(exp_ratio - exp_mult) <= 2.0 * gap_tol
                ):
                    s_star = expected_spacing
                    used_protocol_spacing = True
                else:
                    s_star = med_diff
            else:
                s_star = expected_spacing
                used_protocol_spacing = True

        if sbs_med is not None and med_diff is not None:
            ratio_sbs = med_diff / sbs_med
            is_gap_only_sbs = (
                st_med is not None
                and sbs_med < 0.8 * st_med
                and abs(med_diff - (st_med + sbs_med)) <= min(0.10 * med_diff, 0.25)
            )
            if expected_spacing is None and (not is_gap_only_sbs) and abs(ratio_sbs - 2.0) <= 2.0 * gap_tol:
                is_half_drop_sbs = True
                msg_sbs = (
                    f"Measured median slice step ({med_diff:.4g} mm) is ~2x DICOM "
                    f"SpacingBetweenSlices ({sbs_med:.4g} mm); checking against declared SpacingBetweenSlices."
                )
                sbs_warnings.append(msg_sbs)
            elif abs(sbs_med - med_diff) > gap_tol * min(sbs_med, med_diff):
                msg_sbs = (
                    f"DICOM SpacingBetweenSlices ({sbs_med:.4g} mm) disagrees with median "
                    f"projected step ({med_diff:.4g} mm); using {'protocol' if used_protocol_spacing else 'measured'} spacing."
                )
                sbs_warnings.append(msg_sbs)
                findings.append(
                    {
                        "kind": "spacing_header_discrepancy",
                        "group": str(gk),
                        "spacing_between_slices_mm": round(sbs_med, 4),
                        "measured_step_mm": round(med_diff, 4),
                        "slice_thickness_mm": round(st_med, 4) if st_med is not None else None,
                    }
                )

        if s_star is None:
            if is_half_drop_sbs and sbs_med is not None:
                s_star = sbs_med
            else:
                s_star = med_diff if med_diff is not None else sbs_med

        if s_star is None or s_star <= 0:
            continue

        # Classify non-duplicate steps:
        # - Missing slice gap: d >= (2 - gap_tol) * s_star (at least one full missing plane)
        # - Irregular spacing: |d - s_star| > gap_tol * s_star without reaching a missing-plane step
        for k, d in enumerate(diffs):
            if abs(d) <= dup_tol:
                continue
            r0 = pos_recs[k]
            r1 = pos_recs[k + 1]
            if d >= (2.0 - gap_tol) * s_star:
                est_missing = max(1, int(round(d / s_star)) - 1)
                total_missing_est += est_missing
                findings.append(
                    {
                        "kind": "missing_slice_gap",
                        "group": str(gk),
                        "between_slices": [k, k + 1],
                        "from_pos_mm": round(float(coords[k]), 4),
                        "to_pos_mm": round(float(coords[k + 1]), 4),
                        "delta_mm": round(float(d), 4),
                        "expected_spacing_mm": round(float(s_star), 4),
                        "missing_estimated": est_missing,
                        "files": [r0.source_file, r1.source_file],
                    }
                )
            elif abs(d - s_star) > gap_tol * s_star:
                total_irregular += 1
                findings.append(
                    {
                        "kind": "irregular_slice_spacing",
                        "group": str(gk),
                        "between_slices": [k, k + 1],
                        "delta_mm": round(float(d), 4),
                        "expected_spacing_mm": round(float(s_star), 4),
                    }
                )

    has_hard_issue = (
        total_missing_est >= fail_missing
        or total_duplicates > 0
        or total_irregular > 0
        or total_ori_errors > 0
        or total_group_misalignments > 0
        or total_inplane_shifts > 0
        or total_ps_mismatches > 0
        or len(set(group_counts)) > 1
    )

    if has_hard_issue:
        status = _status_for_severity(cfg["severity"], "fail")
    elif total_missing_pos_frames > 0:
        status = "unavailable" if req_pos else _status_for_severity(cfg["severity"], "warn")
    elif total_missing_est > 0 or sbs_warnings:
        # Confirmed missing slice gap below fail_missing_count or header/step discrepancy -> WARN, never PASS!
        status = _status_for_severity(cfg["severity"], "warn")
    else:
        status = "pass"

    if status == "pass":
        msg = f"DICOM geometry OK ({len(series.frames)} frames across {len(group_keys)} group(s))."
    elif status == "unavailable":
        msg = (
            f"Required DICOM slice position/orientation metadata unavailable on "
            f"{total_missing_pos_frames}/{len(series.frames)} frame(s)."
        )
    else:
        msg = (
            f"DICOM geometry anomalies: missing_est={total_missing_est}, "
            f"duplicates={total_duplicates}, irregular={total_irregular}, "
            f"orientation={total_ori_errors}, inplane_shifts={total_inplane_shifts}, "
            f"pixel_spacing={total_ps_mismatches}, group_misaligned={total_group_misalignments}, "
            f"missing_pos_frames={total_missing_pos_frames}, "
            f"spacing_discrepancies={len(sbs_warnings)}."
        )
    return {
        "id": "missing_slice_header",
        "status": status,
        "severity": cfg["severity"],
        "message": msg,
        "value": {
            "missing_estimated": total_missing_est,
            "duplicate_positions": total_duplicates,
            "irregular_spacings": total_irregular,
            "orientation_errors": total_ori_errors,
            "inplane_shifts": total_inplane_shifts,
            "pixel_spacing_mismatches": total_ps_mismatches,
            "group_misalignments": total_group_misalignments,
            "missing_position_frames": total_missing_pos_frames,
        },
        "extra": {"warnings": sbs_warnings} if sbs_warnings else {},
        "findings": findings,
    }


def assess_image_slices(
    series: LoadedSeries,
    fg_mask_native: np.ndarray,
    profile: dict[str, Any],
    *,
    _ref_vol: tuple[np.ndarray, str] | None = None,
    has_external_mask: bool = False,
    raw_external_mask: np.ndarray | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Layer 2: Image-level per-slice integrity checks along the native slice axis."""
    data_sl = _orient_slice_last(series.data, series.slice_axis)
    mask_sl = _orient_slice_last(fg_mask_native, series.slice_axis).astype(bool)
    raw_m_sl = (
        _orient_slice_last(raw_external_mask, series.slice_axis).astype(bool)
        if raw_external_mask is not None
        else mask_sl
    )

    vol_nat, ref_vol_desc = _ref_vol if _ref_vol is not None else get_reference_volume_3d(series)
    vol3d = _orient_slice_last(vol_nat, series.slice_axis)
    n_vols = int(data_sl.shape[3]) if data_sl.ndim == 4 else 1

    nx, ny, nz = vol3d.shape
    use_ext_mask = bool(has_external_mask or profile["mask"].get("file") is not None)
    has_mask_z = np.asarray([bool(np.any(raw_m_sl[:, :, z])) for z in range(nz)], dtype=bool)
    if use_ext_mask and np.any(raw_m_sl):
        global_finite = vol3d[raw_m_sl & np.isfinite(vol3d)]
    else:
        global_finite = vol3d[np.isfinite(vol3d)]
    global_std = float(np.std(global_finite)) if global_finite.size > 0 else 0.0

    # Per-slice core quantities on representative 3D volume
    slice_std = np.zeros(nz, dtype=np.float64)
    slice_fg_frac = np.zeros(nz, dtype=np.float64)
    slice_fg_med = np.full(nz, np.nan, dtype=np.float64)
    slice_zero_frac = np.zeros(nz, dtype=np.float64)
    slice_nonfinite = np.zeros(nz, dtype=np.int64)
    slice_n_fin_ext = np.zeros(nz, dtype=np.int64)
    slice_all_zero_ext = np.zeros(nz, dtype=bool)

    for z in range(nz):
        sl = vol3d[:, :, z]
        m = mask_sl[:, :, z]
        raw_m = raw_m_sl[:, :, z]
        fin = np.isfinite(sl)
        fm = m & fin
        if use_ext_mask:
            fm_raw = raw_m & fin
            slice_nonfinite[z] = int(np.count_nonzero(raw_m & (~fin)))
            slice_n_fin_ext[z] = int(np.count_nonzero(fm_raw))
            slice_all_zero_ext[z] = bool(slice_n_fin_ext[z] > 0 and np.all(sl[fm_raw] == 0.0))
            slice_zero_frac[z] = float(np.mean(sl[fm_raw] == 0.0)) if slice_n_fin_ext[z] > 0 else (1.0 if np.any(raw_m) else 0.0)
            slice_std[z] = float(np.std(sl[fm_raw])) if slice_n_fin_ext[z] > 0 else 0.0
        else:
            slice_nonfinite[z] = int(np.count_nonzero(~fin))
            slice_zero_frac[z] = float(np.mean(sl[fin] == 0.0)) if np.any(fin) else 1.0
            slice_std[z] = float(np.std(sl[fin])) if np.any(fin) else 0.0
        slice_fg_frac[z] = float(np.mean(m))
        if np.count_nonzero(fm) >= 4:
            slice_fg_med[z] = float(np.median(sl[fm]))

    # Adjacent correlation r(z, z+1), 2-hop correlation r(z-1, z+1), NRMSE, neighbour prediction error
    corr_mask_sl = np.zeros_like(mask_sl, dtype=bool)
    for z in range(nz):
        if np.any(mask_sl[:, :, z]):
            corr_mask_sl[:, :, z] = ndimage.binary_dilation(mask_sl[:, :, z], iterations=3)

    adj_corr = np.full(max(0, nz - 1), np.nan, dtype=np.float64)
    adj_nrmse = np.full(max(0, nz - 1), np.nan, dtype=np.float64)
    adj_exact_eq = np.zeros(max(0, nz - 1), dtype=bool)
    for z in range(nz - 1):
        u_fg = mask_sl[:, :, z] | mask_sl[:, :, z + 1]
        u_corr = corr_mask_sl[:, :, z] | corr_mask_sl[:, :, z + 1]
        a = vol3d[:, :, z]
        b = vol3d[:, :, z + 1]
        adj_corr[z] = _ncc_masked(a, b, u_corr)
        adj_nrmse[z] = _nrmse_masked(a, b, u_fg)
        if np.any(u_fg):
            fa = a[u_fg]
            fb = b[u_fg]
            if np.all(np.isfinite(fa)) and np.all(np.isfinite(fb)) and np.array_equal(fa, fb):
                adj_exact_eq[z] = True

    skip_corr = np.full(nz, np.nan, dtype=np.float64)
    pred_err = np.full(nz, np.nan, dtype=np.float64)
    for z in range(1, nz - 1):
        u_skip = corr_mask_sl[:, :, z - 1] | corr_mask_sl[:, :, z + 1]
        skip_corr[z] = _ncc_masked(vol3d[:, :, z - 1], vol3d[:, :, z + 1], u_skip)
        u_pred = corr_mask_sl[:, :, z] | u_skip
        if np.any(u_pred):
            pred = 0.5 * (vol3d[:, :, z - 1] + vol3d[:, :, z + 1])
            pred_err[z] = _nrmse_masked(vol3d[:, :, z], pred, u_pred)

    checks_out: list[dict[str, Any]] = []

    # --- Check 1: blank_slice (scans ALL volumes in 4D for nonfinite/zero/constant/dropout slices!) ---
    cfg_blank = profile["checks"]["blank_slice"]
    blank_flags: list[dict[str, Any]] = []
    # For automatic otsu_lcc masks, a dropped slice near the slab edge can disconnect the
    # remaining terminal slice(s) from the 3D largest connected component. Recover per-slice
    # above-threshold tissue fraction (without 3D LCC severance) so edge-adjacent dropouts
    # remain strictly interior between active slices.
    # For external masks, measure image-intensity active fraction WITHIN each masked plane
    # (skipping empty-mask planes) so small or gapped ROIs never trigger false dropout fails.
    blank_fg_frac = slice_fg_frac.copy()
    if use_ext_mask and np.any(raw_m_sl):
        blank_fg_frac = np.zeros(nz, dtype=np.float64)
        ext_vals_b = vol3d[raw_m_sl & np.isfinite(vol3d)]
        pos_ext_b = ext_vals_b[ext_vals_b > 0.0]
        if pos_ext_b.size >= 16:
            fg_thr_ext = min(float(np.percentile(pos_ext_b, 2.0)), 0.10 * float(np.median(pos_ext_b)))
        elif pos_ext_b.size > 0:
            fg_thr_ext = 0.10 * float(np.median(pos_ext_b))
        else:
            fg_thr_ext = 0.0
        for z in range(nz):
            if not has_mask_z[z]:
                continue
            sl_b = vol3d[:, :, z]
            raw_m = raw_m_sl[:, :, z]
            fin_b = np.isfinite(sl_b)
            if fg_thr_ext > 0.0:
                blank_fg_frac[z] = float(np.mean((fin_b & (sl_b >= fg_thr_ext))[raw_m]))
            else:
                blank_fg_frac[z] = float(np.mean((fin_b & (sl_b != 0.0))[raw_m]))
    elif (not use_ext_mask) and np.any(mask_sl):
        fg_vals_b = vol3d[mask_sl & np.isfinite(vol3d)]
        if fg_vals_b.size >= 16:
            fg_thr_b = float(np.percentile(fg_vals_b, 2.0))
            if np.isfinite(fg_thr_b) and fg_thr_b > 0.0:
                for z in range(nz):
                    sl_b = vol3d[:, :, z]
                    fin_b = np.isfinite(sl_b)
                    raw_f = float(np.mean(fin_b & (sl_b >= fg_thr_b)))
                    if raw_f > blank_fg_frac[z]:
                        blank_fg_frac[z] = raw_f
    max_fg_frac = float(np.max(slice_fg_frac)) if nz > 0 else 0.0
    max_blank_fg_frac = float(np.max(blank_fg_frac)) if nz > 0 else 0.0
    if cfg_blank["enabled"]:
        min_std_abs = float(cfg_blank["min_std_rel"]) * max(global_std, 1e-12)
        nbr_min = float(cfg_blank["neighbour_fg_min_frac"]) * max(max_blank_fg_frac, 1e-6)
        if use_ext_mask:
            active_indices = np.where(has_mask_z & (blank_fg_frac >= nbr_min))[0]
        else:
            active_indices = np.where(blank_fg_frac >= nbr_min)[0]
        span_lo = int(active_indices[0]) if active_indices.size > 0 else 0
        span_hi = int(active_indices[-1]) if active_indices.size > 0 else nz - 1
        # Wide local baseline foreground fraction handles consecutive dropped interior slices
        active_med_fg = float(np.median(blank_fg_frac[active_indices])) if active_indices.size > 0 else max_blank_fg_frac

        all_blank_3d = global_std <= 1e-12 or active_indices.size == 0
        if data_sl.ndim == 3:
            for z in range(nz):
                if use_ext_mask and not has_mask_z[z]:
                    continue
                reasons: list[str] = []
                if slice_nonfinite[z] > 0:
                    reasons.append(f"nonfinite_voxels={int(slice_nonfinite[z])}")
                small_ext_roi = bool(use_ext_mask and slice_n_fin_ext[z] < 8)
                if all_blank_3d:
                    if small_ext_roi:
                        if slice_all_zero_ext[z]:
                            reasons.append("constant_or_zero_slice(all_zero_small_roi=True)")
                    elif slice_std[z] <= max(min_std_abs, 1e-12):
                        reasons.append(f"constant_or_zero_slice(std={slice_std[z]:.4g})")
                elif use_ext_mask or (span_lo < z < span_hi):
                    if small_ext_roi:
                        is_const_zero = bool(slice_all_zero_ext[z])
                    else:
                        is_const_zero = bool(slice_std[z] <= min_std_abs)
                    if is_const_zero:
                        reasons.append(
                            "constant_or_zero_slice(all_zero_small_roi=True)"
                            if small_ext_roi
                            else f"constant_or_zero_slice(std={slice_std[z]:.4g})"
                        )
                    elif span_lo < z < span_hi:
                        # Compare against immediate neighbours OR wider active median (catches consecutive dropouts),
                        # and require tissue recovery on BOTH sides so a monotonically tapering scalp crown or
                        # neck edge is never misclassified as an interior dropout.
                        local_nbr = max(
                            0.5 * (blank_fg_frac[z - 1] + blank_fg_frac[z + 1]),
                            0.5 * active_med_fg,
                        )
                        if blank_fg_frac[z] < float(cfg_blank["min_fg_frac_rel"]) * max(local_nbr, 1e-6):
                            left_max = float(np.max(blank_fg_frac[span_lo:z]))
                            right_max = float(np.max(blank_fg_frac[z + 1 : span_hi + 1]))
                            rec_floor = max(2.5 * blank_fg_frac[z], nbr_min)
                            if left_max >= rec_floor and right_max >= rec_floor:
                                reasons.append(f"foreground_dropout(fg_frac={blank_fg_frac[z]:.4f})")
                if reasons:
                    blank_flags.append({"slice": z, "reasons": reasons})
        else:
            # 4D: inspect EVERY (volume, slice) pair for non-finite or zero/constant interior/all-blank slices
            for t in range(n_vols):
                vt = data_sl[:, :, :, t]
                fin_t = vt[raw_m_sl & np.isfinite(vt)] if (use_ext_mask and np.any(raw_m_sl)) else vt[np.isfinite(vt)]
                std_t_global = float(np.std(fin_t)) if fin_t.size > 0 else 0.0
                min_std_t = float(cfg_blank["min_std_rel"]) * max(std_t_global, 1e-12)
                vol_all_blank = std_t_global <= 1e-12
                for z in range(nz):
                    if use_ext_mask and not has_mask_z[z]:
                        continue
                    sl = vt[:, :, z]
                    fin = np.isfinite(sl)
                    raw_mz = raw_m_sl[:, :, z]
                    n_bad = int(np.count_nonzero(raw_mz & (~fin))) if use_ext_mask else int(np.count_nonzero(~fin))
                    reasons = []
                    if n_bad > 0:
                        reasons.append(f"nonfinite_voxels={n_bad}")
                    if vol_all_blank or use_ext_mask or (span_lo < z < span_hi):
                        sl_vals = sl[raw_mz & fin] if use_ext_mask else sl[fin]
                        if use_ext_mask and sl_vals.size < 8:
                            if sl_vals.size > 0 and bool(np.all(sl_vals == 0.0)):
                                reasons.append("constant_or_zero_slice(all_zero_small_roi=True)")
                        else:
                            sl_std = float(np.std(sl_vals)) if sl_vals.size > 0 else 0.0
                            if sl_std <= max(min_std_t, 1e-12 if vol_all_blank else 0.0):
                                reasons.append(f"constant_or_zero_slice(std={sl_std:.4g})")
                    if reasons:
                        blank_flags.append({"volume": t, "slice": z, "reasons": reasons})
            # Check severe foreground dropout on the 3D reference volume (with the same both-sided
            # recovery guard as 3D so tapering crowns/necks never false-fail in 4D either).
            for z in range(span_lo + 1, span_hi):
                if use_ext_mask and not has_mask_z[z]:
                    continue
                local_nbr = max(
                    0.5 * (blank_fg_frac[z - 1] + blank_fg_frac[z + 1]),
                    0.5 * active_med_fg,
                )
                if blank_fg_frac[z] < float(cfg_blank["min_fg_frac_rel"]) * max(local_nbr, 1e-6):
                    left_max = float(np.max(blank_fg_frac[span_lo:z]))
                    right_max = float(np.max(blank_fg_frac[z + 1 : span_hi + 1]))
                    rec_floor = max(2.5 * blank_fg_frac[z], nbr_min)
                    if left_max >= rec_floor and right_max >= rec_floor:
                        blank_flags.append(
                            {
                                "reference_volume": ref_vol_desc,
                                "slice": z,
                                "reasons": [f"foreground_dropout(fg_frac={blank_fg_frac[z]:.4f})"],
                            }
                        )

        status = "pass" if not blank_flags else _status_for_severity(cfg_blank["severity"], "fail")
        checks_out.append(
            {
                "id": "blank_slice",
                "status": status,
                "severity": cfg_blank["severity"],
                "message": (
                    f"No blank, constant, or non-finite interior slices detected across {n_vols} volume(s)."
                    if not blank_flags
                    else f"Detected {len(blank_flags)} blank/corrupted/non-finite slice event(s)."
                ),
                "value": len(blank_flags),
                "extra": {"evaluated_volumes": n_vols},
                "findings": blank_flags[:50],
            }
        )
    else:
        checks_out.append(
            {"id": "blank_slice", "status": "skipped", "severity": cfg_blank["severity"], "message": "Disabled.", "value": None, "findings": []}
        )

    blank_set = {f["slice"] for f in blank_flags if f.get("volume", 0) == 0}

    # --- Check 2: slice_discontinuity (two-sided linear notch + 2-hop skip-correlation) ---
    cfg_disc = profile["checks"]["slice_discontinuity"]
    disc_flags: list[dict[str, Any]] = []
    if cfg_disc["enabled"] and nz >= 5:
        win = int(cfg_disc["detrend_window"])
        warn_z = float(cfg_disc["warn_z"])
        fail_z = float(cfg_disc["fail_z"])
        min_corr_drop = float(cfg_disc["min_corr_drop"])
        min_pred_excess = float(cfg_disc["min_pred_err_excess"])
        skip_margin = float(cfg_disc["skip_corr_margin"])
        min_skip_corr = float(cfg_disc["min_skip_corr"])
        min_fg_rel = float(cfg_disc["min_slice_fg_rel"])

        fg_floor = max(min_fg_rel * max_fg_frac, 0.01)
        valid_adj = np.asarray(
            [
                np.isfinite(adj_corr[z])
                and slice_fg_frac[z] >= fg_floor
                and slice_fg_frac[z + 1] >= fg_floor
                for z in range(nz - 1)
            ],
            dtype=bool,
        )

        notch_drop = np.full(max(0, nz - 1), np.nan, dtype=np.float64)
        for z in range(1, nz - 2):
            if valid_adj[z - 1] and valid_adj[z] and valid_adj[z + 1]:
                local_interp = 0.5 * (float(adj_corr[z - 1]) + float(adj_corr[z + 1]))
                notch_drop[z] = local_interp - float(adj_corr[z])

        valid_notch = np.isfinite(notch_drop)
        _, notch_sigma = _robust_mad_sigma(notch_drop[valid_notch], floor=0.015)
        notch_z = notch_drop / notch_sigma

        valid_pred = np.asarray(
            [
                1 <= z <= nz - 2
                and np.isfinite(pred_err[z])
                and slice_fg_frac[z] >= fg_floor
                and slice_fg_frac[z - 1] >= fg_floor
                and slice_fg_frac[z + 1] >= fg_floor
                for z in range(nz)
            ],
            dtype=bool,
        )
        pred_for_detrend = np.where(valid_pred, pred_err, np.nan)
        pred_trend = _sliding_median(pred_for_detrend, win)
        pred_excess = pred_for_detrend - pred_trend
        _, pred_sigma = _robust_mad_sigma(pred_excess[valid_pred], floor=0.02)
        pred_z = pred_excess / pred_sigma

        corrupted_slices: set[int] = set()
        eff_skip_corr_min = max(min_skip_corr, 0.75)
        cap_nbr_fg_floor = max(0.35 * max_fg_frac, fg_floor)
        for z in range(1, nz - 1):
            if z in blank_set or not valid_pred[z]:
                continue
            if slice_fg_frac[z - 1] < cap_nbr_fg_floor or slice_fg_frac[z + 1] < cap_nbr_fg_floor:
                continue
            skip_ok = (
                np.isfinite(skip_corr[z])
                and skip_corr[z] >= eff_skip_corr_min
                and np.isfinite(adj_corr[z - 1])
                and np.isfinite(adj_corr[z])
                and (skip_corr[z] > max(adj_corr[z - 1], adj_corr[z]) + skip_margin)
            )
            pred_spike = pred_excess[z] >= min_pred_excess and pred_z[z] >= warn_z
            if skip_ok and pred_spike:
                corrupted_slices.add(z)
                z_score = float(pred_z[z])
                disc_flags.append(
                    {
                        "kind": "corrupted_single_slice",
                        "slice": z,
                        "z_score": round(z_score, 3),
                        "adj_corr_prev": round(float(adj_corr[z - 1]), 4),
                        "adj_corr_next": round(float(adj_corr[z]), 4),
                        "skip_corr": round(float(skip_corr[z]), 4),
                        "pred_err": round(float(pred_err[z]), 4),
                        "level": "fail" if z_score >= fail_z else "warn",
                    }
                )

        for z in range(1, nz - 2):
            if z in corrupted_slices or (z + 1) in corrupted_slices or z in blank_set or (z + 1) in blank_set:
                continue
            if not valid_notch[z]:
                continue
            local_env = min(float(adj_corr[z - 1]), float(adj_corr[z + 1]))
            if local_env < 0.50:
                continue
            if notch_drop[z] >= min_corr_drop and notch_z[z] >= warn_z:
                z_score = float(notch_z[z])
                disc_flags.append(
                    {
                        "kind": "suspected_missing_slice_gap",
                        "between_slices": [z, z + 1],
                        "slice": z,
                        "z_score": round(z_score, 3),
                        "adj_corr": round(float(adj_corr[z]), 4),
                        "local_neighbor_corr_min": round(local_env, 4),
                        "corr_drop": round(float(notch_drop[z]), 4),
                        "level": "fail" if z_score >= fail_z else "warn",
                    }
                )

        max_z = max((f["z_score"] for f in disc_flags), default=0.0)
        if any(f["level"] == "fail" for f in disc_flags):
            status = _status_for_severity(cfg_disc["severity"], "fail")
        elif disc_flags:
            status = _status_for_severity(cfg_disc["severity"], "warn")
        else:
            status = "pass"
        checks_out.append(
            {
                "id": "slice_discontinuity",
                "status": status,
                "severity": cfg_disc["severity"],
                "message": (
                    "No inter-slice structural discontinuities detected."
                    if not disc_flags
                    else f"Detected {len(disc_flags)} inter-slice discontinuity event(s) (max z={max_z:.2f})."
                ),
                "value": round(max_z, 3),
                "threshold": {"warn_z": warn_z, "fail_z": fail_z},
                "extra": {"reference_volume": ref_vol_desc},
                "findings": disc_flags,
            }
        )
    else:
        checks_out.append(
            {
                "id": "slice_discontinuity",
                "status": "skipped",
                "severity": cfg_disc["severity"],
                "message": "Disabled or fewer than 5 slices.",
                "value": None,
                "findings": [],
            }
        )

    # --- Check 3: slice_intensity_jump ---
    cfg_int = profile["checks"]["slice_intensity_jump"]
    int_flags: list[dict[str, Any]] = []
    if cfg_int["enabled"] and nz >= 5:
        win = int(cfg_int["detrend_window"])
        pos_fg = slice_fg_frac[slice_fg_frac > 0.01]
        med_active_fg = float(np.median(pos_fg)) if pos_fg.size > 0 else max_fg_frac
        # Exclude pole slices where tissue mix transitions abruptly from scalp/bone to brain
        fg_floor = max(0.25 * med_active_fg, 0.01)
        valid_int = np.asarray(
            [np.isfinite(slice_fg_med[z]) and slice_fg_med[z] > 0 and slice_fg_frac[z] >= fg_floor for z in range(nz)],
            dtype=bool,
        )
        med_arr = np.where(valid_int, slice_fg_med, np.nan)
        med_trend = _sliding_median(med_arr, win)
        log_ratio = np.where(
            valid_int & np.isfinite(med_trend) & (med_trend > 0),
            np.log(np.maximum(med_arr, 1e-12) / np.maximum(med_trend, 1e-12)),
            np.nan,
        )
        _, lr_sigma = _robust_mad_sigma(log_ratio[valid_int], floor=0.025)
        lr_z = np.abs(log_ratio) / lr_sigma

        for z in range(1, nz - 1):
            if not (valid_int[z] and valid_int[z - 1] and valid_int[z + 1]):
                continue
            if not np.isfinite(log_ratio[z]):
                continue
            # Confirm genuine two-sided spike/dip relative to BOTH immediate neighbours
            # so monotonic anatomical transitions (e.g. scalp -> brain) never trigger false jumps.
            d_prev = float(np.log(max(float(slice_fg_med[z]), 1e-12) / max(float(slice_fg_med[z - 1]), 1e-12)))
            d_next = float(np.log(max(float(slice_fg_med[z]), 1e-12) / max(float(slice_fg_med[z + 1]), 1e-12)))
            if d_prev * d_next <= 0.0:
                continue
            if d_prev * float(log_ratio[z]) <= 0.0:
                continue
            alr = float(abs(log_ratio[z]))
            az = float(lr_z[z])
            eff_alr = min(alr, abs(d_prev), abs(d_next))
            if eff_alr >= float(cfg_int["fail_log_ratio"]) and az >= float(cfg_int["fail_z"]):
                lvl = "fail"
            elif eff_alr >= float(cfg_int["warn_log_ratio"]) and az >= float(cfg_int["warn_z"]):
                lvl = "warn"
            else:
                continue
            int_flags.append(
                {
                    "slice": z,
                    "log_ratio": round(float(log_ratio[z]), 4),
                    "z_score": round(az, 3),
                    "slice_median": round(float(slice_fg_med[z]), 4),
                    "local_trend_median": round(float(med_trend[z]), 4),
                    "level": lvl,
                }
            )
        max_alr = max((abs(f["log_ratio"]) for f in int_flags), default=0.0)
        if any(f["level"] == "fail" for f in int_flags):
            status = _status_for_severity(cfg_int["severity"], "fail")
        elif int_flags:
            status = _status_for_severity(cfg_int["severity"], "warn")
        else:
            status = "pass"
        checks_out.append(
            {
                "id": "slice_intensity_jump",
                "status": status,
                "severity": cfg_int["severity"],
                "message": (
                    "Slice intensity profile is smooth."
                    if not int_flags
                    else f"Detected {len(int_flags)} slice intensity jump(s) (max |log ratio|={max_alr:.3f})."
                ),
                "value": round(max_alr, 4),
                "findings": int_flags,
            }
        )
    else:
        checks_out.append(
            {"id": "slice_intensity_jump", "status": "skipped", "severity": cfg_int["severity"], "message": "Disabled or < 5 slices.", "value": None, "findings": []}
        )

    # --- Check 4: duplicate_slice ---
    cfg_dup = profile["checks"]["duplicate_slice"]
    dup_flags: list[dict[str, Any]] = []
    if cfg_dup["enabled"] and nz >= 2:
        max_nrmse = float(cfg_dup["max_nrmse"])
        min_fg = float(cfg_dup["min_fg_frac"])
        for z in range(nz - 1):
            if slice_fg_frac[z] < min_fg or slice_fg_frac[z + 1] < min_fg:
                continue
            if slice_std[z] <= 1e-12 or slice_std[z + 1] <= 1e-12:
                continue
            if adj_exact_eq[z] or (np.isfinite(adj_nrmse[z]) and adj_nrmse[z] <= max_nrmse):
                dup_flags.append(
                    {
                        "slices": [z, z + 1],
                        "exact_equal": bool(adj_exact_eq[z]),
                        "nrmse": round(float(adj_nrmse[z]), 6) if np.isfinite(adj_nrmse[z]) else 0.0,
                        "corr": round(float(adj_corr[z]), 6) if np.isfinite(adj_corr[z]) else 1.0,
                    }
                )
        status = "pass" if not dup_flags else _status_for_severity(cfg_dup["severity"], "fail")
        checks_out.append(
            {
                "id": "duplicate_slice",
                "status": status,
                "severity": cfg_dup["severity"],
                "message": (
                    "No duplicated adjacent slices detected."
                    if not dup_flags
                    else f"Detected {len(dup_flags)} duplicated slice pair(s): {[f['slices'] for f in dup_flags]}."
                ),
                "value": len(dup_flags),
                "findings": dup_flags,
            }
        )
    else:
        checks_out.append(
            {"id": "duplicate_slice", "status": "skipped", "severity": cfg_dup["severity"], "message": "Disabled.", "value": None, "findings": []}
        )

    # --- Check 5: interleave_modulation (odd/even venetian-blind) ---
    cfg_il = profile["checks"]["interleave_modulation"]
    if cfg_il["enabled"] and nz >= 6:
        fg_floor = max(0.15 * max_fg_frac, 0.02)
        signed_diffs: list[float] = []
        valid_meds: list[float] = []
        for z in range(1, nz - 1):
            if (
                slice_fg_frac[z - 1] >= fg_floor
                and slice_fg_frac[z] >= fg_floor
                and slice_fg_frac[z + 1] >= fg_floor
                and np.isfinite(slice_fg_med[z - 1])
                and np.isfinite(slice_fg_med[z])
                and np.isfinite(slice_fg_med[z + 1])
            ):
                nbr_avg = 0.5 * (slice_fg_med[z - 1] + slice_fg_med[z + 1])
                sign = 1.0 if (z % 2 == 0) else -1.0
                signed_diffs.append(sign * (slice_fg_med[z] - nbr_avg))
                valid_meds.append(slice_fg_med[z])
        if len(signed_diffs) >= 4:
            il_index = float(abs(np.median(signed_diffs)) / max(abs(float(np.median(valid_meds))), 1e-12))
            if il_index >= float(cfg_il["fail_index"]):
                status = _status_for_severity(cfg_il["severity"], "fail")
            elif il_index >= float(cfg_il["warn_index"]):
                status = _status_for_severity(cfg_il["severity"], "warn")
            else:
                status = "pass"
            checks_out.append(
                {
                    "id": "interleave_modulation",
                    "status": status,
                    "severity": cfg_il["severity"],
                    "message": (
                        f"Interleave modulation index={il_index:.4f} within tolerance."
                        if status == "pass"
                        else f"Detected odd/even interleaved slice modulation (index={il_index:.4f})."
                    ),
                    "value": round(il_index, 4),
                    "threshold": {"warn": cfg_il["warn_index"], "fail": cfg_il["fail_index"]},
                    "findings": ([] if status == "pass" else [{"interleave_index": round(il_index, 4)}]),
                }
            )
        else:
            checks_out.append(
                {"id": "interleave_modulation", "status": "skipped", "severity": cfg_il["severity"], "message": "Too few foreground slices.", "value": None, "findings": []}
            )
    else:
        checks_out.append(
            {"id": "interleave_modulation", "status": "skipped", "severity": cfg_il["severity"], "message": "Disabled or < 6 slices.", "value": None, "findings": []}
        )

    # --- Check 6: temporal_slice_dropout (4D / b-shell + echo aware, NaN-safe) ---
    cfg_tmp = profile["checks"]["temporal_slice_dropout"]
    if cfg_tmp["enabled"] and data_sl.ndim == 4 and n_vols >= 2:
        has_bvals = series.bvals is not None and len(series.bvals) == n_vols
        has_echo_te = series.echo_times_ms is not None and len(series.echo_times_ms) == n_vols
        has_echo_grp = series.echo_group_ids is not None and len(series.echo_group_ids) == n_vols
        shells: dict[tuple[int, int | float | None], list[int]] = {}
        for t in range(n_vols):
            b_key = int(round(series.bvals[t] / 100.0) * 100) if has_bvals else 0
            if has_echo_te:
                e_key: int | float | None = round(float(series.echo_times_ms[t]), 4)
            elif has_echo_grp:
                e_key = series.echo_group_ids[t]
            else:
                e_key = None
            shells.setdefault((b_key, e_key), []).append(t)

        tmp_flags: list[dict[str, Any]] = []
        evaluated_shells: list[int] = []
        evaluated_groups: list[dict[str, Any]] = []
        skipped_shells: dict[str, int] = {}
        total_slice_comparisons = 0
        pos_fg_tmp = slice_fg_frac[slice_fg_frac > 0.01]
        med_active_fg_tmp = float(np.median(pos_fg_tmp)) if pos_fg_tmp.size > 0 else max_fg_frac
        # Exclude sparse superior/inferior cap slices where tiny head nodding changes foreground fraction sharply
        fg_floor = max(0.25 * med_active_fg_tmp, 0.02)

        # Always detect non-finite slices across ALL volumes BEFORE shell-size gates (even for 2-3 vol 4D!)
        nonfinite_seen: set[tuple[int, int]] = set()
        for (shell_key, echo_ms), t_indices in sorted(shells.items(), key=lambda kv: (kv[0][0], kv[0][1] or 0.0)):
            for t in t_indices:
                for z in range(nz):
                    if use_ext_mask:
                        if not has_mask_z[z]:
                            continue
                        has_nf = bool(np.any(~np.isfinite(data_sl[:, :, z, t][raw_m_sl[:, :, z]])))
                    else:
                        has_nf = bool(not np.all(np.isfinite(data_sl[:, :, z, t])))
                    if has_nf:
                        nonfinite_seen.add((int(t), int(z)))
                        nf_item: dict[str, Any] = {
                            "volume": int(t),
                            "slice": int(z),
                            "b_shell": int(shell_key),
                            "kind": "nonfinite_slice",
                            "level": "fail",
                        }
                        if echo_ms is not None:
                            nf_item["echo_time_ms" if has_echo_te else "echo_group"] = echo_ms
                        tmp_flags.append(nf_item)

        if use_ext_mask:
            above_ext = [z for z in range(nz) if has_mask_z[z] and slice_fg_frac[z] >= fg_floor]
            if above_ext:
                lo_a, hi_a = above_ext[0], above_ext[-1]
                active_z_tmp = [
                    z
                    for z in range(nz)
                    if has_mask_z[z] and (slice_fg_frac[z] >= fg_floor or lo_a < z < hi_a)
                ]
            else:
                active_z_tmp = [z for z in range(nz) if has_mask_z[z]]
        else:
            active_z_tmp = [z for z in range(nz) if slice_fg_frac[z] >= fg_floor]
            if not active_z_tmp:
                active_z_tmp = [z for z in range(nz) if slice_fg_frac[z] >= max(0.05 * max_fg_frac, 0.005)]

        base_min_rel_drop = float(cfg_tmp["min_rel_drop"])
        for (shell_key, echo_ms), t_indices in sorted(shells.items(), key=lambda kv: (kv[0][0], kv[0][1] or 0.0)):
            if echo_ms is None:
                grp_label = f"b{shell_key}"
            elif has_echo_te:
                grp_label = f"b{shell_key}_te{echo_ms:g}ms"
            else:
                grp_label = f"b{shell_key}_echo{echo_ms}"
            if len(t_indices) < 4:
                skipped_shells[grp_label] = len(t_indices)
                continue
            n_sh = len(t_indices)
            eff_warn_drop = max(base_min_rel_drop, 0.35) if shell_key >= 500 else base_min_rel_drop
            eff_fail_drop = max(base_min_rel_drop, 0.45) if shell_key >= 500 else base_min_rel_drop

            meds_mat = np.full((len(active_z_tmp), n_sh), np.nan, dtype=np.float64)
            for row_i, z in enumerate(active_z_tmp):
                m = raw_m_sl[:, :, z] if use_ext_mask else mask_sl[:, :, z]
                for col_j, t in enumerate(t_indices):
                    if (int(t), int(z)) in nonfinite_seen:
                        continue
                    vals = data_sl[:, :, z, t][m]
                    if vals.size > 0 and np.all(np.isfinite(vals)):
                        meds_mat[row_i, col_j] = float(np.median(vals))

            slice_base = np.full(len(active_z_tmp), np.nan, dtype=np.float64)
            for row_i in range(len(active_z_tmp)):
                fin_r = meds_mat[row_i, np.isfinite(meds_mat[row_i, :])]
                if fin_r.size >= 3:
                    slice_base[row_i] = float(np.median(fin_r))

            # Per-volume global scale relative to shell/echo baseline
            vol_scale = np.ones(n_sh, dtype=np.float64)
            raw_vol_scale = np.ones(n_sh, dtype=np.float64)
            whole_vol_dropped: set[int] = set()
            valid_rows = np.isfinite(slice_base) & (np.abs(slice_base) > 1e-12)
            if int(np.count_nonzero(valid_rows)) >= 3:
                for col_j in range(n_sh):
                    ratios = meds_mat[valid_rows, col_j] / slice_base[valid_rows]
                    fin_ratios = ratios[np.isfinite(ratios)]
                    if fin_ratios.size >= 3:
                        vs = float(np.median(fin_ratios))
                        raw_vol_scale[col_j] = vs
                        if vs > 1e-6:
                            vol_scale[col_j] = vs
                vs_med, vs_sig = _robust_mad_sigma(raw_vol_scale, floor=0.02)
                for col_j, t in enumerate(t_indices):
                    v_drop = (vs_med - raw_vol_scale[col_j]) / max(abs(vs_med), 1e-12)
                    v_z = (vs_med - raw_vol_scale[col_j]) / vs_sig
                    if v_drop >= 0.50 and v_z >= float(cfg_tmp["fail_z"]):
                        whole_vol_dropped.add(int(t))
                        wv_item: dict[str, Any] = {
                            "volume": int(t),
                            "b_shell": int(shell_key),
                            "kind": "whole_volume_dropout",
                            "rel_drop": round(float(v_drop), 4),
                            "z_score": round(float(v_z), 3),
                            "level": "fail",
                        }
                        if echo_ms is not None:
                            wv_item["echo_time_ms" if has_echo_te else "echo_group"] = echo_ms
                        tmp_flags.append(wv_item)

            shell_comparisons = 0
            for row_i, z in enumerate(active_z_tmp):
                meds = meds_mat[row_i, :] / vol_scale
                finite_meds = meds[np.isfinite(meds)]
                if finite_meds.size < 3:
                    continue
                med_t, sig_t = _robust_mad_sigma(
                    finite_meds, floor=max(0.015 * abs(float(np.median(finite_meds))), 1e-6)
                )
                if abs(med_t) <= 1e-12:
                    continue
                shell_comparisons += 1
                total_slice_comparisons += 1
                for idx_in_shell, t in enumerate(t_indices):
                    if int(t) in whole_vol_dropped or not np.isfinite(meds[idx_in_shell]):
                        continue
                    rel_drop = (med_t - meds[idx_in_shell]) / abs(med_t)
                    z_drop = (med_t - meds[idx_in_shell]) / sig_t
                    if rel_drop >= eff_warn_drop and z_drop >= float(cfg_tmp["warn_z"]):
                        is_fail = rel_drop >= eff_fail_drop and z_drop >= float(cfg_tmp["fail_z"])
                        sl_item: dict[str, Any] = {
                            "volume": int(t),
                            "slice": int(z),
                            "b_shell": int(shell_key),
                            "rel_drop": round(float(rel_drop), 4),
                            "z_score": round(float(z_drop), 3),
                            "level": "fail" if is_fail else "warn",
                        }
                        if echo_ms is not None:
                            sl_item["echo_time_ms" if has_echo_te else "echo_group"] = echo_ms
                        tmp_flags.append(sl_item)
            if shell_comparisons > 0:
                if int(shell_key) not in evaluated_shells:
                    evaluated_shells.append(int(shell_key))
                eg_rec: dict[str, Any] = {"b_shell": int(shell_key), "n_volumes": n_sh}
                if echo_ms is not None:
                    eg_rec["echo_time_ms" if has_echo_te else "echo_group"] = echo_ms
                evaluated_groups.append(eg_rec)
            else:
                skipped_shells[grp_label] = len(t_indices)

        if any(f["level"] == "fail" for f in tmp_flags):
            status = _status_for_severity(cfg_tmp["severity"], "fail")
            checks_out.append(
                {
                    "id": "temporal_slice_dropout",
                    "status": status,
                    "severity": cfg_tmp["severity"],
                    "message": f"Detected {len(tmp_flags)} 4D slice dropout / non-finite event(s).",
                    "value": len(tmp_flags),
                    "extra": {
                        "evaluated_shells": evaluated_shells,
                        "evaluated_groups": evaluated_groups,
                        "skipped_shells": skipped_shells,
                        "evaluated_slice_comparisons": total_slice_comparisons,
                    },
                    "findings": tmp_flags,
                }
            )
        elif n_vols < 4:
            checks_out.append(
                {
                    "id": "temporal_slice_dropout",
                    "status": "skipped",
                    "severity": cfg_tmp["severity"],
                    "message": f"No non-finite slices across {n_vols} volume(s); temporal dropout statistics require >= 4 volumes.",
                    "value": None,
                    "extra": {
                        "evaluated_shells": [],
                        "skipped_shells": skipped_shells,
                        "evaluated_slice_comparisons": 0,
                    },
                    "findings": [],
                }
            )
        elif not evaluated_shells or total_slice_comparisons == 0:
            checks_out.append(
                {
                    "id": "temporal_slice_dropout",
                    "status": "unavailable",
                    "severity": cfg_tmp["severity"],
                    "message": (
                        f"Insufficient temporal evidence: no b-shell had >= 4 volumes with eligible foreground slices "
                        f"(shell counts: {skipped_shells})."
                    ),
                    "value": None,
                    "extra": {
                        "evaluated_shells": [],
                        "skipped_shells": skipped_shells,
                        "evaluated_slice_comparisons": 0,
                    },
                    "findings": [],
                }
            )
        else:
            status = _status_for_severity(cfg_tmp["severity"], "warn") if tmp_flags else "pass"
            checks_out.append(
                {
                    "id": "temporal_slice_dropout",
                    "status": status,
                    "severity": cfg_tmp["severity"],
                    "message": (
                        f"No 4D temporal slice dropouts across {len(evaluated_shells)} shell(s) ({n_vols} volumes)."
                        if not tmp_flags
                        else f"Detected {len(tmp_flags)} 4D slice dropout event(s)."
                    ),
                    "value": len(tmp_flags),
                    "extra": {
                        "evaluated_shells": evaluated_shells,
                        "evaluated_groups": evaluated_groups,
                        "skipped_shells": skipped_shells,
                        "evaluated_slice_comparisons": total_slice_comparisons,
                    },
                    "findings": tmp_flags,
                }
            )
    else:
        checks_out.append(
            {
                "id": "temporal_slice_dropout",
                "status": "skipped",
                "severity": cfg_tmp["severity"],
                "message": "Disabled or input is not a 4D series with >= 4 volumes.",
                "value": None,
                "findings": [],
            }
        )

    # --- Check 7: slab_truncation (opt-in via geometry.expect_unclipped_ends) ---
    cfg_trunc = profile["checks"]["slab_truncation"]
    if cfg_trunc["enabled"] and profile["geometry"]["expect_unclipped_ends"] and nz >= 3 and max_fg_frac > 0:
        first_ratio = float(slice_fg_frac[0] / max_fg_frac)
        last_ratio = float(slice_fg_frac[-1] / max_fg_frac)
        max_ratio = max(first_ratio, last_ratio)
        limit = float(cfg_trunc["max_end_fg_ratio"])
        trunc_flags = []
        if first_ratio > limit:
            trunc_flags.append({"end": "first", "slice": 0, "fg_ratio": round(first_ratio, 4)})
        if last_ratio > limit:
            trunc_flags.append({"end": "last", "slice": nz - 1, "fg_ratio": round(last_ratio, 4)})
        status = "pass" if not trunc_flags else _status_for_severity(cfg_trunc["severity"], "fail")
        checks_out.append(
            {
                "id": "slab_truncation",
                "status": status,
                "severity": cfg_trunc["severity"],
                "message": (
                    f"Slab boundary slices unclipped (ratios {first_ratio:.3f}, {last_ratio:.3f})."
                    if not trunc_flags
                    else f"Slab boundary truncation detected: {trunc_flags}."
                ),
                "value": round(max_ratio, 4),
                "threshold": {"max_end_fg_ratio": limit},
                "findings": trunc_flags,
            }
        )
    else:
        checks_out.append(
            {
                "id": "slab_truncation",
                "status": "skipped",
                "severity": cfg_trunc["severity"],
                "message": "Skipped (geometry.expect_unclipped_ends is false or check disabled).",
                "value": None,
                "findings": [],
            }
        )

    slice_rows: list[dict[str, Any]] = []
    for z in range(nz):
        slice_rows.append(
            {
                "slice": z,
                "fg_fraction": round(float(slice_fg_frac[z]), 5),
                "fg_median": round(float(slice_fg_med[z]), 5) if np.isfinite(slice_fg_med[z]) else None,
                "slice_std": round(float(slice_std[z]), 5),
                "zero_fraction": round(float(slice_zero_frac[z]), 5),
                "nonfinite_count": int(slice_nonfinite[z]),
                "adj_corr_next": round(float(adj_corr[z]), 5) if z < nz - 1 and np.isfinite(adj_corr[z]) else None,
                "skip_corr": round(float(skip_corr[z]), 5) if np.isfinite(skip_corr[z]) else None,
                "pred_err": round(float(pred_err[z]), 5) if np.isfinite(pred_err[z]) else None,
            }
        )

    return checks_out, slice_rows
