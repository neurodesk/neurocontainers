"""Deterministic reference-scan protocol baseline calibration."""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

import numpy as np

from .engine import (
    BASELINE_SCHEMA_VERSION,
    TOOL_VERSION,
    algorithm_sha256,
    assess,
    load_external_mask,
    validate_baseline_dict,
)
from .io_loader import load_series
from .profile import profile_sha256

CALIBRATED_TILE_METRICS = {
    "log_noise_proxy": 0.08,
    "log_tenengrad": 0.12,
    "pe_ro_anisotropy": 0.05,
    "gibbs_index": 0.02,
    "rel_field_mean": 0.05,
}

CALIBRATED_SCAN_METRICS = {
    "log_air_motion_p90": 0.15,
    "global_efc": 0.015,
}


def _fit_robust_stats(
    values: list[float],
    floor: float,
    *,
    per_scan_values: list[list[float]] | None = None,
) -> dict[str, Any]:
    arr = np.asarray(values, dtype=np.float64)
    arr = arr[np.isfinite(arr)]
    n_scans = (
        sum(1 for vs in per_scan_values if len(vs) > 0)
        if per_scan_values is not None
        else (1 if arr.size > 0 else 0)
    )
    if arr.size == 0:
        return {"count": 0, "n_scans": 0, "median": 0.0, "sigma": floor, "p01": 0.0, "p99": 0.0}
    med = float(np.median(arr))
    if per_scan_values is not None:
        scan_meds: list[float] = []
        centered_resids: list[np.ndarray] = []
        for vs in per_scan_values:
            if not vs:
                continue
            va = np.asarray(vs, dtype=np.float64)
            va = va[np.isfinite(va)]
            if va.size > 0:
                sm = float(np.median(va))
                scan_meds.append(sm)
                if va.size >= 2:
                    centered_resids.append(va - sm)
        # Decompose dispersion into orthogonal within-scan and between-scan robust MADs
        # so between-scan variance is never double-counted.
        if centered_resids:
            all_res = np.concatenate(centered_resids)
            within_sig = 1.4826 * float(np.median(np.abs(all_res)))
        else:
            within_sig = 0.0
        if len(scan_meds) >= 2:
            sm_arr = np.asarray(scan_meds, dtype=np.float64)
            sm_med = float(np.median(sm_arr))
            between_sig = 1.4826 * float(np.median(np.abs(sm_arr - sm_med)))
        else:
            between_sig = 0.0
        sig = max(math.hypot(within_sig, between_sig), floor)
    else:
        mad = float(np.median(np.abs(arr - med)))
        sig = max(1.4826 * mad, floor)
    return {
        "count": int(arr.size),
        "n_scans": int(n_scans),
        "median": round(med, 6),
        "sigma": round(sig, 6),
        "p01": round(float(np.percentile(arr, 1.0)), 6),
        "p99": round(float(np.percentile(arr, 99.0)), 6),
    }


def _collect_scan_tile_samples(
    report: Any,
) -> dict[str, tuple[list[float], dict[str, list[float]]]]:
    """Extract global and 4x4x4 spatial-bin samples for each calibrated metric from one scan."""
    samples: dict[str, tuple[list[float], dict[str, list[float]]]] = {
        m: ([], {}) for m in (*CALIBRATED_TILE_METRICS.keys(), *CALIBRATED_SCAN_METRICS.keys())
    }
    for row in report.tile_rows:
        bkey = row.get("rel_bin")
        for m in CALIBRATED_TILE_METRICS:
            if m == "log_tenengrad":
                raw = row.get("tenengrad")
                val = float(np.log(max(float(raw), 1e-12))) if raw is not None else None
            else:
                raw = row.get(m)
                val = float(raw) if raw is not None else None
            if val is None or not np.isfinite(val):
                continue
            glist, bmap = samples[m]
            glist.append(val)
            if isinstance(bkey, str) and bkey:
                bmap.setdefault(bkey, []).append(val)
    for chk in report.payload.get("checks", []):
        if chk.get("id") == "local_blur":
            extra = chk.get("extra") or {}
            for skey in CALIBRATED_SCAN_METRICS:
                val_s = extra.get(skey)
                if isinstance(val_s, (int, float)) and not isinstance(val_s, bool) and math.isfinite(float(val_s)):
                    samples[skey][0].append(float(val_s))
    return samples


def _build_baseline_from_samples(
    per_scan_samples: list[dict[str, tuple[list[float], dict[str, list[float]]]]],
    prof_hash: str,
    input_hashes: list[str],
    mask_sha256: str | None = None,
) -> dict[str, Any]:
    metrics_out: dict[str, Any] = {}
    for m, floor in CALIBRATED_TILE_METRICS.items():
        all_global: list[float] = []
        per_scan_global: list[list[float]] = []
        all_bins: dict[str, list[float]] = {}
        per_scan_bins: dict[str, list[list[float]]] = {}
        for scan_s in per_scan_samples:
            glist, bmap = scan_s[m]
            all_global.extend(glist)
            per_scan_global.append(glist)
            for bk, vals in bmap.items():
                all_bins.setdefault(bk, []).extend(vals)
                per_scan_bins.setdefault(bk, []).append(vals)
        metrics_out[m] = {
            "global": _fit_robust_stats(all_global, floor, per_scan_values=per_scan_global),
            "spatial_bins": {
                bk: _fit_robust_stats(all_bins[bk], floor, per_scan_values=per_scan_bins[bk])
                for bk in sorted(all_bins.keys())
            },
        }
    for m, floor in CALIBRATED_SCAN_METRICS.items():
        all_scan: list[float] = []
        per_scan_vals: list[list[float]] = []
        for scan_s in per_scan_samples:
            vs = scan_s[m][0]
            all_scan.extend(vs)
            per_scan_vals.append(vs)
        if len(all_scan) >= 2:
            metrics_out[m] = {
                "global": _fit_robust_stats(all_scan, floor, per_scan_values=per_scan_vals),
                "spatial_bins": {},
            }
    return {
        "schema_version": BASELINE_SCHEMA_VERSION,
        "tool": "protoqc",
        "tool_version": TOOL_VERSION,
        "algorithm_sha256": algorithm_sha256(),
        "profile_sha256": prof_hash,
        "mask_sha256": mask_sha256,
        "n_reference_scans": len(per_scan_samples),
        "reference_input_sha256s": sorted(input_hashes),
        "metrics": metrics_out,
    }


def calibrate_protocol(
    reference_paths: list[str | Path],
    profile: dict[str, Any],
    *,
    min_scans: int = 3,
    mask_path: str | Path | None = None,
    sidecar_path: str | Path | None = None,
    allow_failing_references: bool = False,
    series_uid: str | None = None,
    echo_index: int | None = None,
) -> dict[str, Any]:
    """Fit a deterministic protocol baseline from N >= min_scans distinct reference scans."""
    if min_scans < 2:
        raise ValueError(
            f"min_scans must be >= 2 (leave-one-out calibration requires at least 2 reference scans), got {min_scans}."
        )
    paths = sorted(Path(p) for p in reference_paths)
    if len(paths) < min_scans:
        raise ValueError(f"Calibration requires at least {min_scans} reference scans, got {len(paths)}.")

    any_base_mode = any(
        profile["checks"][cname].get("enabled", False)
        and profile["checks"][cname].get("mode") in ("auto", "baseline")
        for cname in ("local_noise", "local_blur", "local_signal_void", "local_gibbs")
        if cname in profile["checks"]
    )
    if not any_base_mode:
        raise ValueError(
            "Cannot calibrate baseline: no enabled local QC check uses mode='auto' or mode='baseline'."
        )

    prof_hash = profile_sha256(profile)
    mpath = mask_path or profile["mask"].get("file")

    # Stream decoded voxel arrays one scan at a time while retaining compact per-scan scalar samples.
    input_hashes: list[str] = []
    image_hashes: list[str] = []
    per_scan_samples: list[dict[str, tuple[list[float], dict[str, list[float]]]]] = []
    failed_refs: list[str] = []
    ref_mask_sha: str | None = None

    for p in paths:
        s = load_series(
            p,
            slice_axis_spec=str(profile["geometry"]["slice_axis"]),
            pe_axis_spec=str(profile["geometry"]["phase_encode_axis"]),
            sidecar_path=sidecar_path,
            series_uid=series_uid,
            echo_index=echo_index,
        )
        ih = s.input_sha256
        imh = s.image_sha256 or ih
        if ih in input_hashes or imh in image_hashes:
            raise ValueError(
                "Duplicate reference scans detected (identical image data or input_sha256). "
                "Provide distinct reference acquisitions for valid baseline calibration."
            )
        input_hashes.append(ih)
        image_hashes.append(imh)

        em, msha = load_external_mask(mpath, s) if mpath is not None else (None, None)
        if ref_mask_sha is None:
            ref_mask_sha = msha
        rep = assess(s, profile, baseline=None, external_mask=em, mask_sha256=msha)
        per_scan_samples.append(_collect_scan_tile_samples(rep))
        if rep.payload["verdict"] == "FAIL":
            failed_refs.append(
                f"{p.name} ({[c['id'] for c in rep.payload['checks'] if c['status'] == 'fail']})"
            )
        del rep, em, s

    baseline = _build_baseline_from_samples(per_scan_samples, prof_hash, input_hashes, mask_sha256=ref_mask_sha)

    # Require EVERY reference scan to provide valid tile evidence for each enabled calibrated check
    check_to_metric = {
        "local_noise": "log_noise_proxy",
        "local_blur": "log_tenengrad",
        "local_signal_void": "rel_field_mean",
        "local_gibbs": "gibbs_index",
    }
    insufficient: list[str] = []
    for cname, m in check_to_metric.items():
        if profile["checks"][cname].get("enabled", False) and profile["checks"][cname].get("mode") in ("auto", "baseline"):
            scans_with_data = sum(1 for scan_s in per_scan_samples if len(scan_s[m][0]) > 0)
            if scans_with_data < len(paths):
                insufficient.append(f"{m} ({scans_with_data}/{len(paths)} scans)")
    if insufficient:
        raise ValueError(
            f"Calibration produced insufficient tile evidence across reference scans for {insufficient}. "
            "Every reference scan must provide eligible foreground tiles for enabled calibrated checks."
        )

    # Reject reference scans that fail QC themselves (e.g. missing slices, RF spikes, severe defects)
    # so corrupted scans cannot poison the protocol baseline unless explicitly overridden.
    if failed_refs and not allow_failing_references:
        raise ValueError(
            f"Reference scan(s) failed QC during calibration: {failed_refs}. "
            "Remove defective reference scans or pass allow_failing_references / --allow-failing-references to override."
        )

    # Validate assembled baseline so calibrate_protocol can never emit an unloadable file
    validate_baseline_dict(baseline)

    # Leave-one-out false positive check (streaming one scan at a time to bound peak memory)
    loo_fails = 0
    loo_warn_or_fails = 0
    for i, p in enumerate(paths):
        loo_samples = [per_scan_samples[j] for j in range(len(paths)) if j != i]
        loo_hashes = [input_hashes[j] for j in range(len(paths)) if j != i]
        loo_base = _build_baseline_from_samples(loo_samples, prof_hash, loo_hashes, mask_sha256=ref_mask_sha)
        s_i = load_series(
            p,
            slice_axis_spec=str(profile["geometry"]["slice_axis"]),
            pe_axis_spec=str(profile["geometry"]["phase_encode_axis"]),
            sidecar_path=sidecar_path,
            series_uid=series_uid,
            echo_index=echo_index,
        )
        em_i, msha_i = load_external_mask(mpath, s_i) if mpath is not None else (None, None)
        r_loo = assess(
            s_i,
            profile,
            baseline=loo_base,
            external_mask=em_i,
            mask_sha256=msha_i,
            _min_baseline_refs=1,
        )
        if r_loo.payload["verdict"] == "FAIL":
            loo_fails += 1
            loo_warn_or_fails += 1
        elif r_loo.payload["verdict"] == "WARN":
            loo_warn_or_fails += 1
        del r_loo, em_i, s_i

    loo_fpr = round(float(loo_fails / len(paths)), 4)
    loo_wf_rate = round(float(loo_warn_or_fails / len(paths)), 4)
    baseline["leave_one_out_fpr"] = loo_fpr
    baseline["leave_one_out_warn_or_fail_rate"] = loo_wf_rate
    baseline["warnings"] = []
    if len(paths) < 10:
        baseline["warnings"].append(
            f"Baseline calibrated from only {len(paths)} reference scan(s); >=10 clean protocol scans are recommended for stable site thresholds."
        )
    if failed_refs:
        baseline["warnings"].append(
            f"Baseline was calibrated with --allow-failing-references despite {len(failed_refs)} failing reference scan(s)."
        )
    if loo_fpr >= 0.20:
        baseline["warnings"].append(
            f"High leave-one-out failure rate ({loo_fpr:.2%}) on reference scans; inspect reference scans and profile thresholds."
        )
    if loo_wf_rate >= 0.35:
        baseline["warnings"].append(
            f"High leave-one-out WARN/FAIL rate ({loo_wf_rate:.2%}) on reference scans; consider expanding the reference cohort."
        )
    return baseline


def load_baseline(path: str | Path) -> dict[str, Any]:
    """Load and strictly validate a calibrated baseline JSON file."""
    p = Path(path)
    if not p.is_file():
        raise ValueError(f"Baseline file not found: {p}")
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except Exception as exc:
        raise ValueError(f"Failed to parse baseline JSON {p}: {exc}") from exc
    return validate_baseline_dict(data)
