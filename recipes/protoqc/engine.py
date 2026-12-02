"""Pure functional MRI QC assessment engine and metric catalog."""

from __future__ import annotations

import hashlib
import math
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import nibabel as nib
import numpy as np

from .io_loader import InputLoadError, LoadedSeries, get_reference_volume_3d, load_series
from .local_qc import assess_local_quality, build_masks
from .missing_slices import assess_header_missing_slices, assess_image_slices
from .profile import load_profile, profile_sha256

REPORT_SCHEMA_VERSION = 1
BASELINE_SCHEMA_VERSION = 1
TOOL_VERSION = "0.2.0"

RECOGNIZED_BASELINE_METRICS: frozenset[str] = frozenset(
    {
        "log_noise_proxy",
        "log_tenengrad",
        "pe_ro_anisotropy",
        "gibbs_index",
        "rel_field_mean",
        "log_air_motion_p90",
        "global_efc",
    }
)


def algorithm_sha256() -> str:
    """Deterministic SHA-256 over the metric, profile, and assessment implementation modules."""
    pkg_dir = Path(__file__).resolve().parent
    h = hashlib.sha256()
    for fname in ("engine.py", "io_loader.py", "local_qc.py", "missing_slices.py", "profile.py"):
        fpath = pkg_dir / fname
        h.update(fname.encode("utf-8"))
        h.update(b"\0")
        h.update(fpath.read_bytes())
        h.update(b"\0")
    return h.hexdigest()

METRIC_CATALOG: list[dict[str, Any]] = [
    {
        "id": "acquisition_conformance",
        "category": "protocol",
        "units": "mixed",
        "prerequisites": ["profile.acquisition rules"],
        "description": "Validates observed geometry, timing, and arbitrary DICOM/BIDS metadata against protocol expectations.",
    },
    {
        "id": "missing_slice_header",
        "category": "missing_slices",
        "units": "slices / mm",
        "prerequisites": ["DICOM ImagePositionPatient + ImageOrientationPatient (or BIDS SliceTiming)"],
        "description": "Projects slice coordinates onto unit plane normal to detect missing-slice gaps, duplicate positions, irregular spacing, orientation tilt, and incomplete multi-volume groups.",
    },
    {
        "id": "blank_slice",
        "category": "missing_slices",
        "units": "count",
        "prerequisites": ["3D/4D image"],
        "description": "Detects non-finite (NaN/Inf), zero, constant, or interior foreground-dropout slices.",
    },
    {
        "id": "slice_discontinuity",
        "category": "missing_slices",
        "units": "robust z-score",
        "prerequisites": ["3D/4D image with >= 5 slices"],
        "description": "Local sliding-median detrended adjacent NCC and neighbour-prediction error with 2-hop skip-correlation disambiguation separating single corrupted slices from omitted-slice gaps.",
    },
    {
        "id": "slice_intensity_jump",
        "category": "missing_slices",
        "units": "log intensity ratio",
        "prerequisites": ["3D/4D image with >= 5 slices"],
        "description": "Flags abrupt interior single-slice foreground median intensity spikes or dips (two-sided departures from immediate neighbours and local sliding median).",
    },
    {
        "id": "duplicate_slice",
        "category": "missing_slices",
        "units": "count / NRMSE",
        "prerequisites": ["3D/4D image"],
        "description": "Detects exact or near-identical duplicated adjacent slices within foreground.",
    },
    {
        "id": "interleave_modulation",
        "category": "missing_slices",
        "units": "dimensionless index",
        "prerequisites": ["3D/4D image with >= 6 slices"],
        "description": "Quantifies coherent odd/even alternating slice intensity modulation (venetian-blind / interleaved spin-history dropout).",
    },
    {
        "id": "temporal_slice_dropout",
        "category": "missing_slices",
        "units": "count / robust z-score",
        "prerequisites": ["4D image (non-finite slices checked for >= 2 vols; intensity dropout stats for >= 4 vols per b-shell)"],
        "description": "Detects non-finite slices and per-volume intensity dropouts across repeated 4D volumes or matching DWI b-shells (intensity-preserving single-volume corruption is outside intensity-based temporal dropout).",
    },
    {
        "id": "slab_truncation",
        "category": "missing_slices",
        "units": "boundary fg ratio",
        "prerequisites": ["geometry.expect_unclipped_ends = true"],
        "description": "Opt-in check flagging truncated slab/head coverage when terminal slices retain high foreground area.",
    },
    {
        "id": "local_noise",
        "category": "localised_quality",
        "units": "log noise ratio / SNR",
        "prerequisites": ["3D/4D image"],
        "description": "Edge-excluded 2D Immerkaer 70%-trimmed half-normal noise proxy and local SNR on native mm tiles (works even with zeroed background air), plus optional non-zero Rayleigh air noise and 4D repeat-difference noise.",
    },
    {
        "id": "local_blur",
        "category": "localised_quality",
        "units": "log Tenengrad drop / edge width (vox) / PE-RO anisotropy",
        "prerequisites": ["3D/4D image (PE axis for directional anisotropy)"],
        "description": "Edge-gated localised sharpness loss via two-scale Parseval sharpness ratio, Marziliano edge-rise width, mid-band Hann FFT HFER, PE-vs-RO motion anisotropy, and baseline-calibrated air background signal.",
    },
    {
        "id": "local_signal_void",
        "category": "localised_quality",
        "units": "relative field ratio / mm^3",
        "prerequisites": ["3D/4D image"],
        "description": "Masked normalized Gaussian smooth field with attenuated-halo recovery and enclosed total-void EDT detection separating peripheral coil-element dropout from focal interior signal voids and B1 bias shading.",
    },
    {
        "id": "rf_spike",
        "category": "localised_quality",
        "units": "robust k-space z-score",
        "prerequisites": ["3D/4D image (>= 16x16 in-plane)"],
        "description": "Per-slice Hann-windowed 2D FFT ring-mean and 4-quadrant ring-median support-edge verified k-space spike detector reporting wavelength, angle, and inverse-FFT energy map.",
    },
    {
        "id": "zipper_line",
        "category": "localised_quality",
        "units": "robust line z-score",
        "prerequisites": ["3D/4D image (>= 12x12 in-plane)"],
        "description": "Detects localised RF zipper / single-line column or row high-pass anomalies per slice.",
    },
    {
        "id": "pe_ghosting",
        "category": "localised_quality",
        "units": "GSR_pe - GSR_ro",
        "prerequisites": ["Known phase_encode_axis and unzeroed air background"],
        "description": "Phase-encode N/2 Nyquist ghost-to-signal ratio minus readout-axis null control, with readout-strip localisation.",
    },
    {
        "id": "local_gibbs",
        "category": "localised_quality",
        "units": "step-normalized oscillation index",
        "prerequisites": ["3D/4D image with strong axis-aligned edges"],
        "description": "Measures alternating second-difference oscillation along normal profiles of strong axis-aligned edges, aggregated per tile.",
    },
]


@dataclass
class QCReport:
    """Complete deterministic QC assessment result."""

    payload: dict[str, Any]
    slice_rows: list[dict[str, Any]]
    tile_rows: list[dict[str, Any]]
    native_maps: dict[str, np.ndarray]
    series: LoadedSeries
    profile: dict[str, Any]
    extra: dict[str, Any] = field(default_factory=dict)


def _status_for_severity(severity: str, level: str) -> str:
    """Map check/rule severity ('fail'|'warn'|'info') and breach level ('fail'|'warn') to status."""
    if severity == "info":
        return "info"
    if severity == "warn":
        return "warn"
    return level


def _as_finite_float(val: Any) -> float | None:
    if isinstance(val, bool) or val is None:
        return None
    try:
        out = float(val)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def _sanitize_json_value(val: Any) -> Any:
    """Replace non-finite floats (NaN/Inf) with None so JSON serialization with allow_nan=False never fails."""
    if isinstance(val, float):
        return val if math.isfinite(val) else None
    if isinstance(val, list):
        return [_sanitize_json_value(v) for v in val]
    if isinstance(val, tuple):
        return [_sanitize_json_value(v) for v in val]
    if isinstance(val, dict):
        return {k: _sanitize_json_value(v) for k, v in val.items()}
    return val


def _evaluate_rule(
    field_name: str,
    observed: Any,
    rule: Any,
    default_missing_policy: str,
) -> dict[str, Any]:
    """Evaluate a single acquisition/metadata conformance rule deterministically."""
    observed = _sanitize_json_value(observed)
    if isinstance(rule, dict):
        missing_policy = rule.get("missing_policy", default_missing_policy)
        severity = rule.get("severity", "fail")
    else:
        missing_policy = default_missing_policy
        severity = "fail"

    if observed is None or (isinstance(observed, str) and observed == ""):
        if isinstance(rule, dict) and rule.get("forbidden"):
            return {
                "field": field_name,
                "status": "pass",
                "observed": None,
                "expected": rule,
                "message": "Forbidden field absent as expected.",
            }
        effective_missing = missing_policy
        if isinstance(rule, dict) and rule.get("required") and effective_missing == "skip":
            effective_missing = _status_for_severity(severity, "fail")
        if effective_missing == "skip":
            return {
                "field": field_name,
                "status": "skipped",
                "observed": None,
                "expected": rule,
                "message": f"Metadata field '{field_name}' not present (missing_policy=skip).",
            }
        return {
            "field": field_name,
            "status": effective_missing,  # fail | warn | unavailable | info
            "observed": None,
            "expected": rule,
            "message": f"Required metadata field '{field_name}' is missing.",
        }

    # Exact scalar or list shorthand
    if not isinstance(rule, dict):
        if isinstance(rule, list):
            if not isinstance(observed, (list, tuple)) or len(observed) != len(rule):
                ok = False
            else:
                ok = True
                for o, e in zip(observed, rule):
                    if isinstance(e, (int, float)) and not isinstance(e, bool):
                        of = _as_finite_float(o)
                        if of is None or abs(of - float(e)) > 1e-6:
                            ok = False
                            break
                    elif str(o) != str(e):
                        ok = False
                        break
        elif isinstance(rule, (int, float)) and not isinstance(rule, bool):
            of = _as_finite_float(observed)
            ok = of is not None and abs(of - float(rule)) <= 1e-6
        else:
            ok = str(observed) == str(rule)
        return {
            "field": field_name,
            "status": "pass" if ok else _status_for_severity(severity, "fail"),
            "observed": observed,
            "expected": rule,
            "message": "Matches protocol." if ok else f"Expected {rule!r}, observed {observed!r}.",
        }

    # Mapping rule
    if rule.get("forbidden"):
        return {
            "field": field_name,
            "status": _status_for_severity(severity, "fail"),
            "observed": observed,
            "expected": rule,
            "message": f"Forbidden metadata field '{field_name}' is present.",
        }

    failures: list[str] = []
    if "value" in rule and rule["value"] is not None:
        exp = rule["value"]
        tol = rule.get("tol")
        rel_tol = rule.get("rel_tol")
        if isinstance(exp, list):
            if not isinstance(observed, (list, tuple)) or len(observed) != len(exp):
                failures.append(f"length mismatch (expected {exp}, observed {observed})")
            else:
                for i, (o, e) in enumerate(zip(observed, exp)):
                    if isinstance(e, (int, float)) and not isinstance(e, bool):
                        of = _as_finite_float(o)
                        if of is None:
                            failures.append(f"element[{i}] {o!r} is not numeric (expected {e})")
                            continue
                        ef = float(e)
                        lim = 0.0
                        if tol is not None:
                            lim = max(lim, float(tol))
                        if rel_tol is not None:
                            lim = max(lim, abs(ef) * float(rel_tol))
                        if tol is None and rel_tol is None:
                            lim = 1e-6
                        if abs(of - ef) > lim + 1e-12:
                            failures.append(f"element[{i}] {of} != {ef} (±{lim:.4g})")
                    else:
                        if str(o) != str(e):
                            failures.append(f"element[{i}] {o!r} != {e!r}")
        elif isinstance(exp, (int, float)) and not isinstance(exp, bool):
            of = _as_finite_float(observed)
            if of is None:
                failures.append(f"observed {observed!r} is not numeric (expected {exp})")
            else:
                ef = float(exp)
                lim = 0.0
                if tol is not None:
                    lim = max(lim, float(tol))
                if rel_tol is not None:
                    lim = max(lim, abs(ef) * float(rel_tol))
                if tol is None and rel_tol is None:
                    lim = 1e-6
                if abs(of - ef) > lim + 1e-12:
                    failures.append(f"observed {of} outside {ef} ± {lim:.4g}")
        else:
            if str(observed) != str(exp):
                failures.append(f"observed {observed!r} != expected {exp!r}")

    if "min" in rule and rule["min"] is not None:
        of = _as_finite_float(observed)
        if of is None:
            failures.append(f"observed {observed!r} is not numeric (cannot compare to min {rule['min']})")
        elif of < float(rule["min"]) - 1e-12:
            failures.append(f"observed {observed} < min {rule['min']}")

    if "max" in rule and rule["max"] is not None:
        of = _as_finite_float(observed)
        if of is None:
            failures.append(f"observed {observed!r} is not numeric (cannot compare to max {rule['max']})")
        elif of > float(rule["max"]) + 1e-12:
            failures.append(f"observed {observed} > max {rule['max']}")

    if "regex" in rule and rule["regex"] is not None:
        if re.search(rule["regex"], str(observed)) is None:
            failures.append(f"observed {observed!r} does not match /{rule['regex']}/")

    if failures:
        return {
            "field": field_name,
            "status": _status_for_severity(severity, "fail"),
            "observed": observed,
            "expected": rule,
            "message": "; ".join(failures),
        }
    return {
        "field": field_name,
        "status": "pass",
        "observed": observed,
        "expected": rule,
        "message": "Matches protocol.",
    }


def _assess_acquisition_conformance(
    series: LoadedSeries,
    profile: dict[str, Any],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    acq = profile["acquisition"]
    default_missing = acq["missing_policy"]

    observed_map: dict[str, Any] = {
        "num_slices": int(series.data.shape[series.slice_axis]),
        "num_volumes": int(series.data.shape[3]) if series.data.ndim == 4 else 1,
        "matrix_shape": [int(x) for x in series.data.shape[:3]],
        "voxel_size_mm": [round(float(v), 6) if math.isfinite(float(v)) else None for v in series.voxel_sizes_mm],
        "slice_thickness_mm": series.slice_thickness_mm if (series.slice_thickness_mm is not None and math.isfinite(float(series.slice_thickness_mm))) else None,
        "slice_spacing_mm": series.slice_spacing_mm if (series.slice_spacing_mm is not None and math.isfinite(float(series.slice_spacing_mm))) else None,
        "coverage_mm": series.coverage_mm if (series.coverage_mm is not None and math.isfinite(float(series.coverage_mm))) else None,
        "tr_ms": series.metadata.get("RepetitionTimeMs"),
        "te_ms": series.metadata.get("EchoTimeMs"),
        "ti_ms": series.metadata.get("InversionTimeMs"),
        "flip_angle_deg": series.metadata.get("FlipAngle"),
        "field_strength_t": series.metadata.get("MagneticFieldStrength"),
    }

    rows: list[dict[str, Any]] = []
    for fname, obs in observed_map.items():
        rule = acq.get(fname)
        if rule is None:
            continue
        rows.append(_evaluate_rule(fname, obs, rule, default_missing))

    for mkey in sorted(acq.get("metadata_rules", {}).keys()):
        mrule = acq["metadata_rules"][mkey]
        if mrule is None:
            continue
        rows.append(_evaluate_rule(f"metadata.{mkey}", series.metadata.get(mkey), mrule, default_missing))

    if not rows:
        check = {
            "id": "acquisition_conformance",
            "status": "skipped",
            "severity": "fail",
            "message": "No acquisition parameter constraints configured in profile.",
            "value": 0,
            "findings": [],
        }
        return check, rows

    failed = [r for r in rows if r["status"] == "fail"]
    warned = [r for r in rows if r["status"] == "warn"]
    unavail = [r for r in rows if r["status"] == "unavailable"]
    info_rows = [r for r in rows if r["status"] == "info"]
    if failed:
        status = "fail"
        msg = f"{len(failed)}/{len(rows)} protocol acquisition rule(s) failed: {[r['field'] for r in failed]}."
    elif unavail:
        status = "unavailable"
        msg = f"{len(unavail)} required acquisition metadata field(s) unavailable: {[r['field'] for r in unavail]}."
    elif warned:
        status = "warn"
        msg = f"{len(warned)}/{len(rows)} protocol acquisition rule(s) warned: {[r['field'] for r in warned]}."
    elif info_rows:
        status = "info"
        msg = f"{len(info_rows)}/{len(rows)} informational acquisition rule(s) noted: {[r['field'] for r in info_rows]}."
    else:
        status = "pass"
        msg = f"All {len(rows)} protocol acquisition rule(s) passed."

    check = {
        "id": "acquisition_conformance",
        "status": status,
        "severity": "fail",
        "message": msg,
        "value": len(failed),
        "findings": failed + warned + unavail + info_rows,
    }
    return check, rows


def load_external_mask(
    mask_path: str | Path,
    series: LoadedSeries,
) -> tuple[np.ndarray, str]:
    """Load an external NIfTI foreground mask, verifying shape and spatial affine alignment."""
    mp = Path(mask_path)
    if not mp.is_file():
        raise InputLoadError(f"External mask file not found: {mp}")
    try:
        mask_sha = hashlib.sha256(mp.read_bytes()).hexdigest()
        mimg = nib.load(str(mp))
        ext_mask = np.asarray(mimg.get_fdata(dtype=np.float64), dtype=np.float64)
        m_aff = np.asarray(mimg.affine, dtype=np.float64).copy()
        units = mimg.header.get_xyzt_units()
        xyz_unit = units[0] if units else "unknown"
        scale = 1000.0 if xyz_unit == "meter" else (0.001 if xyz_unit == "micron" else 1.0)
        if scale != 1.0:
            m_aff[:3, :] *= scale
    except InputLoadError:
        raise
    except Exception as exc:
        raise InputLoadError(f"Failed to load external mask {mp}: {exc}") from exc

    if ext_mask.shape != series.data.shape[:3]:
        raise InputLoadError(
            f"External mask shape {ext_mask.shape} does not match volume spatial shape {series.data.shape[:3]}."
        )
    if not np.allclose(m_aff, series.affine, atol=1e-3):
        raise InputLoadError(
            f"External mask affine does not match input series affine (max diff={float(np.max(np.abs(m_aff - series.affine))):.4f} mm)."
        )
    if not np.any(np.isfinite(ext_mask) & (ext_mask > 0)):
        raise InputLoadError(
            f"External mask {mp} contains no positive finite foreground voxels."
        )
    return ext_mask, mask_sha


def _validate_baseline_stat_block(label: str, block: Any, *, max_scans: int | None = None) -> None:
    if not isinstance(block, dict):
        raise ValueError(f"Baseline {label} must be a mapping")
    cnt = block.get("count")
    if isinstance(cnt, bool) or not isinstance(cnt, int) or cnt < 0:
        raise ValueError(f"Baseline {label}.count must be a non-negative integer")
    if "n_scans" in block and block["n_scans"] is not None:
        ns = block["n_scans"]
        if isinstance(ns, bool) or not isinstance(ns, int) or ns < 0:
            raise ValueError(f"Baseline {label}.n_scans must be a non-negative integer")
        if max_scans is not None and ns > max_scans:
            raise ValueError(
                f"Baseline {label}.n_scans ({ns}) cannot exceed n_reference_scans ({max_scans})"
            )
        if ns > cnt:
            raise ValueError(
                f"Baseline {label}.n_scans ({ns}) cannot exceed sample count ({cnt})"
            )
        if cnt > 0 and ns < 1:
            raise ValueError(
                f"Baseline {label}.n_scans must be >= 1 when count ({cnt}) > 0"
            )
    med = block.get("median")
    sig = block.get("sigma")
    if isinstance(med, bool) or isinstance(sig, bool):
        raise ValueError(f"Baseline {label}.median/sigma must be numeric")
    try:
        med_f = float(med)
        sig_f = float(sig)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"Baseline {label}.median/sigma must be finite numbers") from exc
    if not math.isfinite(med_f) or not math.isfinite(sig_f) or sig_f <= 0.0:
        raise ValueError(f"Baseline {label} must have finite median and sigma > 0")


def validate_baseline_dict(data: Any, *, min_reference_scans: int = 2) -> dict[str, Any]:
    """Strictly validate a calibrated baseline dictionary (used by both load_baseline and assess)."""
    if not isinstance(data, dict):
        raise ValueError("Baseline root must be a JSON object")
    prof_hash = data.get("profile_sha256")
    if not isinstance(prof_hash, str) or not prof_hash.strip():
        raise ValueError("Baseline must contain a non-empty string 'profile_sha256'")
    sv = data.get("schema_version")
    if isinstance(sv, bool) or sv != BASELINE_SCHEMA_VERSION:
        raise ValueError(
            f"Unsupported baseline schema_version={sv!r}; expected {BASELINE_SCHEMA_VERSION}"
        )
    if data.get("tool") != "protoqc":
        raise ValueError(f"Baseline 'tool' must be 'protoqc', got {data.get('tool')!r}")
    b_ver = data.get("tool_version")
    if not isinstance(b_ver, str) or not b_ver.strip():
        raise ValueError("Baseline must contain a non-empty string 'tool_version'")
    if b_ver.strip().split(".")[:2] != TOOL_VERSION.split(".")[:2]:
        raise ValueError(
            f"Baseline tool_version ({b_ver}) disagrees with protoqc {TOOL_VERSION} (major.minor mismatch)."
        )
    b_alg = data.get("algorithm_sha256")
    if not isinstance(b_alg, str) or not b_alg.strip():
        raise ValueError("Baseline must contain a non-empty string 'algorithm_sha256'")
    cur_alg = algorithm_sha256()
    if b_alg.strip() != cur_alg:
        raise ValueError(
            f"Baseline algorithm_sha256 ({b_alg[:12]}...) does not match current protoqc metric "
            f"implementation ({cur_alg[:12]}...). Recalibrate the baseline with this protoqc build."
        )
    n_ref = data.get("n_reference_scans")
    if isinstance(n_ref, bool) or not isinstance(n_ref, int) or n_ref < min_reference_scans:
        raise ValueError(
            f"Baseline 'n_reference_scans' must be an integer >= {min_reference_scans}, got {n_ref!r}"
        )
    if "mask_sha256" not in data:
        raise ValueError("Baseline must explicitly include 'mask_sha256' (string or null)")
    if data["mask_sha256"] is not None:
        if not isinstance(data["mask_sha256"], str) or not data["mask_sha256"].strip():
            raise ValueError("Baseline 'mask_sha256' must be a non-empty string or null")
    if "warnings" in data and data["warnings"] is not None:
        if not isinstance(data["warnings"], list) or not all(isinstance(w, str) for w in data["warnings"]):
            raise ValueError("Baseline 'warnings' must be a list of strings")
    parsed_rates: dict[str, float] = {}
    for rate_key in ("leave_one_out_fpr", "leave_one_out_warn_or_fail_rate"):
        if rate_key in data and data[rate_key] is not None:
            loo = data[rate_key]
            if isinstance(loo, bool) or not isinstance(loo, (int, float)):
                raise ValueError(f"Baseline {rate_key!r} must be a finite number in [0, 1] or null, got {loo!r}")
            try:
                loo_f = float(loo)
            except OverflowError as exc:
                raise ValueError(f"Baseline {rate_key!r} must be a finite number in [0, 1] or null, got {loo!r}") from exc
            if not math.isfinite(loo_f) or not (0.0 <= loo_f <= 1.0):
                raise ValueError(f"Baseline {rate_key!r} must be a finite number in [0, 1] or null, got {loo!r}")
            parsed_rates[rate_key] = loo_f
    if (
        "leave_one_out_fpr" in parsed_rates
        and "leave_one_out_warn_or_fail_rate" in parsed_rates
        and parsed_rates["leave_one_out_fpr"] > parsed_rates["leave_one_out_warn_or_fail_rate"] + 1e-9
    ):
        raise ValueError(
            f"Baseline 'leave_one_out_fpr' ({parsed_rates['leave_one_out_fpr']}) cannot exceed "
            f"'leave_one_out_warn_or_fail_rate' ({parsed_rates['leave_one_out_warn_or_fail_rate']})"
        )
    metrics = data.get("metrics")
    if not isinstance(metrics, dict) or not metrics:
        raise ValueError("Baseline must contain a non-empty 'metrics' mapping")
    any_recognized_nonzero = False
    for mname, mobj in metrics.items():
        if not isinstance(mobj, dict) or "global" not in mobj:
            raise ValueError(f"Baseline metrics.{mname} must contain a 'global' block")
        _validate_baseline_stat_block(f"metrics.{mname}.global", mobj["global"], max_scans=n_ref)
        if mname in RECOGNIZED_BASELINE_METRICS and mobj["global"]["count"] > 0:
            any_recognized_nonzero = True
        sb = mobj.get("spatial_bins", {})
        if not isinstance(sb, dict):
            raise ValueError(f"Baseline metrics.{mname}.spatial_bins must be a mapping")
        for bkey, bval in sb.items():
            _validate_baseline_stat_block(f"metrics.{mname}.spatial_bins[{bkey}]", bval, max_scans=n_ref)
    if not any_recognized_nonzero:
        raise ValueError(
            "Baseline contains no recognized calibrated metrics with non-zero sample count"
        )
    return data


def assess(
    series: LoadedSeries,
    profile: dict[str, Any],
    baseline: dict[str, Any] | None = None,
    external_mask: np.ndarray | None = None,
    mask_sha256: str | None = None,
    *,
    _min_baseline_refs: int = 2,
) -> QCReport:
    """Pure functional MRI QC assessment over a LoadedSeries and validated profile."""
    prof_hash = profile_sha256(profile)
    extra_warnings: list[str] = []

    if baseline is not None:
        validate_baseline_dict(baseline, min_reference_scans=_min_baseline_refs)
        b_hash = baseline["profile_sha256"]
        if b_hash != prof_hash:
            raise ValueError(
                f"Baseline profile_sha256 ({b_hash[:12]}...) does not match active profile ({prof_hash[:12]}...). "
                "Recalibrate the baseline against this protocol profile."
            )
        b_msha = baseline["mask_sha256"]
        if b_msha != mask_sha256:
            raise ValueError(
                f"Baseline mask_sha256 ({str(b_msha)[:12]!r}) does not match active external mask "
                f"({str(mask_sha256)[:12]!r}). Recalibrate the baseline with the matching mask."
            )
        for bw in baseline.get("warnings") or []:
            if bw.strip():
                extra_warnings.append(f"Baseline warning: {bw.strip()}")
        any_base_mode = any(
            profile["checks"][cname].get("enabled", False)
            and profile["checks"][cname].get("mode") in ("auto", "baseline")
            for cname in ("local_noise", "local_blur", "local_signal_void", "local_gibbs")
            if cname in profile["checks"]
        )
        if not any_base_mode:
            extra_warnings.append(
                "A baseline was supplied, but no enabled check uses mode='auto' or mode='baseline'; baseline metrics were not applied."
            )

    ref_vol_pair = get_reference_volume_3d(series)
    masks = build_masks(series, profile, external_mask=external_mask, _ref_vol=ref_vol_pair)

    acq_check, acq_rows = _assess_acquisition_conformance(series, profile)
    header_check = assess_header_missing_slices(series, profile)
    slice_checks, slice_rows = assess_image_slices(
        series,
        masks["fg_mask"],
        profile,
        _ref_vol=ref_vol_pair,
        has_external_mask=(external_mask is not None or profile["mask"].get("file") is not None),
        raw_external_mask=masks.get("raw_ext_mask"),
    )
    local_checks, tile_rows, native_maps, local_extra = assess_local_quality(
        series, masks, profile, baseline=baseline, _ref_vol=ref_vol_pair
    )

    # Merge per-slice PE ghosting into slice_rows
    ghost_sl = local_extra.get("ghost_per_slice", [])
    for idx, row in enumerate(slice_rows):
        row["pe_ghost_diff"] = ghost_sl[idx] if idx < len(ghost_sl) else None

    all_checks = [acq_check, header_check] + slice_checks + local_checks

    n_fail = sum(1 for c in all_checks if c["status"] == "fail")
    n_warn = sum(1 for c in all_checks if c["status"] == "warn")
    n_unavail = sum(1 for c in all_checks if c["status"] == "unavailable")
    n_pass = sum(1 for c in all_checks if c["status"] == "pass")
    n_info = sum(1 for c in all_checks if c["status"] == "info")
    n_skip = sum(1 for c in all_checks if c["status"] == "skipped")

    if n_fail > 0:
        verdict = "FAIL"
    elif n_unavail > 0:
        verdict = "UNAVAILABLE"
    elif n_warn > 0:
        verdict = "WARN"
    else:
        verdict = "PASS"

    # Collect flagged slice indices across all slice-bearing checks (non-negative ints only)
    flagged_slices: set[int] = set()
    for chk in all_checks:
        if chk["status"] not in ("fail", "warn"):
            continue
        for f in chk.get("findings", []):
            if isinstance(f, dict):
                sl_idx = f.get("slice")
                if isinstance(sl_idx, int) and not isinstance(sl_idx, bool) and sl_idx >= 0:
                    flagged_slices.add(sl_idx)
                for key in ("slices", "between_slices"):
                    if isinstance(f.get(key), list):
                        for s in f[key]:
                            if isinstance(s, int) and not isinstance(s, bool) and s >= 0:
                                flagged_slices.add(s)

    payload: dict[str, Any] = {
        "schema_version": REPORT_SCHEMA_VERSION,
        "tool": "protoqc",
        "tool_version": TOOL_VERSION,
        "verdict": verdict,
        "summary": {
            "pass": n_pass,
            "warn": n_warn,
            "fail": n_fail,
            "unavailable": n_unavail,
            "info": n_info,
            "skipped": n_skip,
            "flagged_slices": sorted(flagged_slices),
        },
        "input": {
            "source_label": series.source_label,
            "source_format": series.source_format,
            "input_sha256": series.input_sha256,
            "mask_sha256": mask_sha256,
            "shape": [int(x) for x in series.data.shape],
            "voxel_sizes_mm": [round(float(v), 5) if math.isfinite(float(v)) else None for v in series.voxel_sizes_mm],
            "slice_axis": int(series.slice_axis),
            "slice_axis_source": series.metadata.get("SliceAxisSource") or ("dicom" if series.source_format == "dicom" else None),
            "sidecar_sources": list(series.sidecar_sources),
            "pe_axis_inplane": series.pe_axis,
            "pe_axis_native": series.pe_axis_native,
            "grid_regular": bool(series.grid_regular),
            "slice_thickness_mm": series.slice_thickness_mm if (series.slice_thickness_mm is not None and math.isfinite(float(series.slice_thickness_mm))) else None,
            "slice_spacing_mm": series.slice_spacing_mm if (series.slice_spacing_mm is not None and math.isfinite(float(series.slice_spacing_mm))) else None,
            "coverage_mm": (
                round(float(series.coverage_mm), 4)
                if (series.coverage_mm is not None and math.isfinite(float(series.coverage_mm)))
                else None
            ),
            "reference_volume": local_extra.get("reference_volume"),
            "warnings": list(series.warnings) + extra_warnings,
        },
        "profile": {
            "name": profile["name"],
            "profile_version": profile["profile_version"],
            "profile_sha256": prof_hash,
        },
        "baseline": (
            _sanitize_json_value(
                {
                    "n_reference_scans": baseline.get("n_reference_scans"),
                    "profile_sha256": baseline.get("profile_sha256"),
                    "leave_one_out_fpr": baseline.get("leave_one_out_fpr"),
                }
            )
            if baseline is not None
            else None
        ),
        "tiling": {
            "mode": local_extra["tiling_mode"],
            "n_tiles": local_extra["n_tiles"],
            "has_air_background": local_extra["has_air_background"],
            "air_fraction": local_extra["air_fraction"],
        },
        "acquisition_conformance": acq_rows,
        "checks": all_checks,
    }

    return QCReport(
        payload=payload,
        slice_rows=slice_rows,
        tile_rows=tile_rows,
        native_maps=native_maps,
        series=series,
        profile=profile,
        extra=local_extra,
    )


def exit_code_for_report(
    report: QCReport,
    *,
    fail_on_warn: bool = False,
    strict_evidence: bool = False,
) -> int:
    """Return deterministic CLI exit code (0=pass, 1=qc fail, 2=missing required evidence)."""
    verdict = report.payload["verdict"]
    if verdict == "FAIL":
        return 1
    if verdict == "WARN" and fail_on_warn:
        return 1
    if verdict == "UNAVAILABLE":
        return 2 if strict_evidence else 1
    return 0


def assess_path(
    input_path: str | Path,
    *,
    profile_path: str | Path | None = None,
    preset: str | None = None,
    baseline: dict[str, Any] | None = None,
    sidecar_path: str | Path | None = None,
    bval_path: str | Path | None = None,
    mask_path: str | Path | None = None,
    series_uid: str | None = None,
    echo_index: int | None = None,
) -> QCReport:
    """Convenience wrapper loading profile, series, and optional mask, then running assess()."""
    profile = load_profile(profile_path=profile_path, preset=preset)
    series = load_series(
        input_path,
        slice_axis_spec=str(profile["geometry"]["slice_axis"]),
        pe_axis_spec=str(profile["geometry"]["phase_encode_axis"]),
        sidecar_path=sidecar_path,
        bval_path=bval_path,
        series_uid=series_uid,
        echo_index=echo_index,
    )
    ext_mask = None
    mask_sha = None
    mpath = mask_path or profile["mask"].get("file")
    if mpath is not None:
        ext_mask, mask_sha = load_external_mask(mpath, series)
    return assess(series, profile, baseline=baseline, external_mask=ext_mask, mask_sha256=mask_sha)
