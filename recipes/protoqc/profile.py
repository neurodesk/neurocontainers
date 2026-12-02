"""Strict, deterministic protocol profile schema, presets, and inheritance."""

from __future__ import annotations

import copy
import hashlib
import json
import math
import re
from pathlib import Path
from typing import Any

import yaml

PROFILE_VERSION = 1

VALID_SLICE_AXES = ("auto", "0", "1", "2", "i", "j", "k")
VALID_PE_AXES = ("auto", "row", "col", "column", "0", "1", "2", "i", "j", "k")
VALID_BACKGROUND_MODES = ("auto", "air", "zeroed")
VALID_MASK_METHODS = ("otsu_lcc", "percentile", "file", "fov")
VALID_SEVERITIES = ("fail", "warn", "info")
VALID_MISSING_POLICIES = ("fail", "warn", "skip", "unavailable")
VALID_LOCAL_MODES = ("auto", "intra", "baseline")


class ProfileValidationError(ValueError):
    """Raised when a protocol profile violates schema or semantic rules."""


def _is_finite_number(val: Any) -> bool:
    return (
        isinstance(val, (int, float))
        and not isinstance(val, bool)
        and math.isfinite(float(val))
    )


def _require_finite_float(path: str, val: Any, *, lo: float | None = None, hi: float | None = None, gt: float | None = None) -> float:
    if not _is_finite_number(val):
        raise ProfileValidationError(f"{path}: expected finite number, got {val!r}")
    f = float(val)
    if lo is not None and f < lo:
        raise ProfileValidationError(f"{path}: must be >= {lo}, got {f}")
    if hi is not None and f > hi:
        raise ProfileValidationError(f"{path}: must be <= {hi}, got {f}")
    if gt is not None and f <= gt:
        raise ProfileValidationError(f"{path}: must be > {gt}, got {f}")
    return f


def _require_int(path: str, val: Any, *, lo: int | None = None, hi: int | None = None) -> int:
    if isinstance(val, bool) or not isinstance(val, int):
        raise ProfileValidationError(f"{path}: expected integer, got {val!r}")
    if lo is not None and val < lo:
        raise ProfileValidationError(f"{path}: must be >= {lo}, got {val}")
    if hi is not None and val > hi:
        raise ProfileValidationError(f"{path}: must be <= {hi}, got {val}")
    return val


def _base_profile() -> dict[str, Any]:
    """Return the canonical default profile dictionary."""
    return {
        "profile_version": PROFILE_VERSION,
        "name": "generic-3d",
        "description": "Generic deterministic MRI protocol QC profile.",
        "geometry": {
            "slice_axis": "auto",
            "phase_encode_axis": "auto",
            "expect_unclipped_ends": False,
            "defaced": False,
            "background": "auto",
        },
        "acquisition": {
            "missing_policy": "skip",
            "num_slices": None,
            "num_volumes": None,
            "matrix_shape": None,
            "voxel_size_mm": None,
            "slice_thickness_mm": None,
            "slice_spacing_mm": None,
            "coverage_mm": None,
            "tr_ms": None,
            "te_ms": None,
            "ti_ms": None,
            "flip_angle_deg": None,
            "field_strength_t": None,
            "metadata_rules": {},
        },
        "mask": {
            "method": "otsu_lcc",
            "percentile": 35.0,
            "closing_mm": 4.0,
            "min_air_fraction": 0.05,
            "file": None,
        },
        "tiling": {
            "size_mm": [24.0, 24.0, 24.0],
            "stride_frac": 0.5,
            "min_fg_frac": 0.5,
            "anisotropic_ratio": 2.0,
            "min_cluster_tiles": 2,
            "bonferroni_alpha": 0.01,
        },
        "exclude_rois": [],
        "checks": {
            # Layer 1: Header/Geometry missing-slice & consistency
            "missing_slice_header": {
                "enabled": True,
                "severity": "fail",
                "gap_tol_rel": 0.20,
                "duplicate_pos_mm": 1e-3,
                "orientation_tol_cos": 0.9999,
                "fail_missing_count": 1,
                "require_header_positions": False,
            },
            # Layer 2: Image-level missing/corrupted/duplicated slices
            "blank_slice": {
                "enabled": True,
                "severity": "fail",
                "min_std_rel": 1e-5,
                "min_fg_frac_rel": 0.15,
                "neighbour_fg_min_frac": 0.05,
            },
            "slice_discontinuity": {
                "enabled": True,
                "severity": "fail",
                "detrend_window": 5,
                "warn_z": 4.0,
                "fail_z": 6.0,
                "min_corr_drop": 0.08,
                "min_pred_err_excess": 0.10,
                "skip_corr_margin": 0.05,
                "min_skip_corr": 0.60,
                "min_slice_fg_rel": 0.25,
            },
            "slice_intensity_jump": {
                "enabled": True,
                "severity": "fail",
                "detrend_window": 5,
                "warn_log_ratio": 0.18,
                "fail_log_ratio": 0.32,
                "warn_z": 4.0,
                "fail_z": 6.0,
            },
            "duplicate_slice": {
                "enabled": True,
                "severity": "fail",
                "max_nrmse": 1e-3,
                "min_fg_frac": 0.02,
            },
            "interleave_modulation": {
                "enabled": True,
                "severity": "fail",
                "warn_index": 0.08,
                "fail_index": 0.15,
            },
            "temporal_slice_dropout": {
                "enabled": True,
                "severity": "fail",
                "warn_z": 4.0,
                "fail_z": 5.5,
                "min_rel_drop": 0.15,
            },
            "slab_truncation": {
                "enabled": True,
                "severity": "warn",
                "max_end_fg_ratio": 0.25,
            },
            # Layer 3: Localised quality effects
            "local_noise": {
                "enabled": True,
                "severity": "fail",
                "mode": "auto",
                "warn_z": 3.3,
                "fail_z": 4.2,
                "min_log_ratio": 0.45,
                "min_cluster_tiles": None,
                "edge_exclude_percentile": 75.0,
            },
            "local_blur": {
                "enabled": True,
                "severity": "fail",
                "mode": "auto",
                "warn_z": 2.8,
                "fail_z": 4.0,
                "min_edge_fraction": 0.06,
                "min_tenengrad_log_drop": 0.55,
                "min_edge_width_ratio": 1.35,
                "pe_anisotropy_warn": 0.14,
                "pe_anisotropy_fail": 0.22,
                "air_shadow_warn": 2.75,
                "air_shadow_fail": None,
                "min_cluster_tiles": None,
            },
            "local_signal_void": {
                "enabled": True,
                "severity": "fail",
                "mode": "auto",
                "smooth_sigma_mm": 6.0,
                "void_ratio_warn": 0.40,
                "void_ratio_fail": 0.31,
                "min_void_volume_mm3": 400.0,
                "bias_ratio_warn": 3.0,
                "bias_ratio_fail": 4.5,
                "warn_z": 3.5,
                "fail_z": 4.8,
                "min_cluster_tiles": None,
            },
            "rf_spike": {
                "enabled": True,
                "severity": "fail",
                "dc_exclude_frac": 0.12,
                "median_kernel": 9,
                "warn_power_ratio": 25.0,
                "fail_power_ratio": 45.0,
                "warn_z": 4.0,
                "fail_z": 5.0,
            },
            "zipper_line": {
                "enabled": True,
                "severity": "fail",
                "warn_z": 5.5,
                "fail_z": 7.5,
                "min_excess_ratio": 2.2,
                "min_line_coverage": 0.55,
            },
            "pe_ghosting": {
                "enabled": True,
                "severity": "fail",
                "warn_gsr_diff": 0.04,
                "fail_gsr_diff": 0.08,
                "ro_strip_count": 4,
            },
            "local_gibbs": {
                "enabled": True,
                "severity": "info",
                "mode": "auto",
                "edge_percentile": 95.0,
                "warn_index": 0.14,
                "fail_index": 0.22,
                "warn_z": 3.0,
                "fail_z": 5.0,
                "min_cluster_tiles": None,
            },
        },
    }


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    out = copy.deepcopy(base)
    for key, value in override.items():
        if key in out and isinstance(out[key], dict) and isinstance(value, dict):
            if key == "metadata_rules":
                merged = copy.deepcopy(out[key])
                merged.update(copy.deepcopy(value))
                out[key] = merged
            else:
                out[key] = _deep_merge(out[key], value)
        else:
            out[key] = copy.deepcopy(value)
    return out


_PRESET_OVERRIDES: dict[str, dict[str, Any]] = {
    "generic-3d": {
        "name": "generic-3d",
        "description": "Generic deterministic 3D MRI protocol profile.",
    },
    "t1w-3d": {
        "name": "t1w-3d",
        "description": "3D T1-weighted structural MRI (e.g. MPRAGE/SPGR).",
        "geometry": {"expect_unclipped_ends": False, "background": "auto"},
        "tiling": {"size_mm": [20.0, 20.0, 20.0], "stride_frac": 0.5},
        "checks": {
            "temporal_slice_dropout": {"enabled": False},
            "slab_truncation": {"enabled": True, "severity": "warn"},
        },
    },
    "t2w-2d": {
        "name": "t2w-2d",
        "description": "2D multi-slice T2-weighted TSE/FSE protocol (thick slices).",
        "tiling": {"size_mm": [24.0, 24.0, 24.0], "anisotropic_ratio": 1.8},
        "checks": {
            "temporal_slice_dropout": {"enabled": False},
            "local_blur": {"air_shadow_warn": None, "air_shadow_fail": None},
            "interleave_modulation": {"enabled": True, "severity": "fail"},
        },
    },
    "flair": {
        "name": "flair",
        "description": "T2-FLAIR structural protocol with CSF suppression.",
        "tiling": {"size_mm": [24.0, 24.0, 24.0]},
        "checks": {
            "temporal_slice_dropout": {"enabled": False},
            "local_signal_void": {"void_ratio_warn": 0.40, "void_ratio_fail": 0.30},
        },
    },
    "epi-bold": {
        "name": "epi-bold",
        "description": "4D BOLD-EPI functional MRI protocol.",
        "tiling": {"size_mm": [24.0, 24.0, 24.0]},
        "checks": {
            "temporal_slice_dropout": {"enabled": True, "severity": "fail", "min_rel_drop": 0.20},
            "local_blur": {"air_shadow_warn": None, "air_shadow_fail": None},
            "pe_ghosting": {"enabled": True, "severity": "fail", "warn_gsr_diff": 0.05, "fail_gsr_diff": 0.10},
            "interleave_modulation": {"enabled": True, "severity": "fail"},
        },
    },
    "dwi-4d": {
        "name": "dwi-4d",
        "description": "4D diffusion-weighted MRI (b-shell aware temporal slice dropout).",
        "tiling": {"size_mm": [24.0, 24.0, 24.0]},
        "checks": {
            "temporal_slice_dropout": {"enabled": True, "severity": "fail", "min_rel_drop": 0.20},
            "local_blur": {"air_shadow_warn": None, "air_shadow_fail": None},
            "pe_ghosting": {"enabled": True, "severity": "fail", "warn_gsr_diff": 0.05, "fail_gsr_diff": 0.10},
            "interleave_modulation": {"enabled": True, "severity": "fail"},
        },
    },
    "gre-swi": {
        "name": "gre-swi",
        "description": "3D gradient-echo / SWI / QSM magnitude protocol.",
        "tiling": {"size_mm": [20.0, 20.0, 20.0]},
        "checks": {
            "temporal_slice_dropout": {"enabled": False},
            "local_signal_void": {"void_ratio_warn": 0.40, "void_ratio_fail": 0.30},
        },
    },
}

PRESET_NAMES: tuple[str, ...] = tuple(sorted(_PRESET_OVERRIDES.keys()))


def get_preset(name: str) -> dict[str, Any]:
    """Return a validated deep copy of a built-in protocol preset."""
    if name not in _PRESET_OVERRIDES:
        raise ProfileValidationError(
            f"Unknown preset {name!r}. Available presets: {', '.join(PRESET_NAMES)}"
        )
    merged = _deep_merge(_base_profile(), _PRESET_OVERRIDES[name])
    validate_profile_dict(merged)
    return merged


def _validate_rule(path: str, rule: Any, *, allow_vector: bool = False, numeric_only: bool = True) -> None:
    if rule is None:
        return
    if _is_finite_number(rule):
        return
    if not numeric_only and isinstance(rule, (str, bool)):
        return
    if allow_vector and isinstance(rule, list):
        if not rule:
            raise ProfileValidationError(f"{path}: list must be non-empty")
        if numeric_only:
            if not all(_is_finite_number(v) for v in rule):
                raise ProfileValidationError(f"{path}: list entries must be finite numbers")
        else:
            for item in rule:
                if not isinstance(item, (str, int, float, bool)):
                    raise ProfileValidationError(f"{path}: list entries must be primitives")
                if isinstance(item, float) and not math.isfinite(item):
                    raise ProfileValidationError(f"{path}: list float entries must be finite")
        return
    if not isinstance(rule, dict):
        raise ProfileValidationError(f"{path}: expected scalar, null, or rule mapping")
    allowed = {"value", "tol", "rel_tol", "min", "max", "regex", "required", "forbidden", "missing_policy", "severity"}
    unknown = set(rule.keys()) - allowed
    if unknown:
        raise ProfileValidationError(f"{path}: unknown rule keys: {sorted(unknown)}")
    if "missing_policy" in rule and rule["missing_policy"] not in VALID_MISSING_POLICIES:
        raise ProfileValidationError(f"{path}.missing_policy: invalid value {rule['missing_policy']!r}")
    if "severity" in rule and rule["severity"] not in VALID_SEVERITIES:
        raise ProfileValidationError(f"{path}.severity: invalid value {rule['severity']!r}")
    for bkey in ("required", "forbidden"):
        if bkey in rule and not isinstance(rule[bkey], bool):
            raise ProfileValidationError(f"{path}.{bkey}: must be boolean")
    if "regex" in rule and rule["regex"] is not None:
        if not isinstance(rule["regex"], str):
            raise ProfileValidationError(f"{path}.regex must be a string")
        try:
            re.compile(rule["regex"])
        except re.error as exc:
            raise ProfileValidationError(f"{path}.regex invalid regex: {exc}") from exc
    if "value" in rule and rule["value"] is not None:
        v = rule["value"]
        if numeric_only:
            if allow_vector and isinstance(v, list):
                if not v or not all(_is_finite_number(item) for item in v):
                    raise ProfileValidationError(f"{path}.value: list entries must be finite numbers")
            elif not _is_finite_number(v):
                raise ProfileValidationError(f"{path}.value: expected finite number, got {v!r}")
        else:
            if isinstance(v, list):
                for item in v:
                    if not isinstance(item, (str, int, float, bool)):
                        raise ProfileValidationError(f"{path}.value: list entries must be primitives")
                    if isinstance(item, float) and not math.isfinite(item):
                        raise ProfileValidationError(f"{path}.value: list float entries must be finite")
            elif not isinstance(v, (str, int, float, bool)):
                raise ProfileValidationError(f"{path}.value: unsupported value type {type(v).__name__}")
            elif isinstance(v, float) and not math.isfinite(v):
                raise ProfileValidationError(f"{path}.value: float must be finite")
    for num_key in ("tol", "rel_tol", "min", "max"):
        if num_key in rule and rule[num_key] is not None:
            _require_finite_float(
                f"{path}.{num_key}",
                rule[num_key],
                lo=0.0 if num_key in ("tol", "rel_tol") else None,
            )
    if "min" in rule and "max" in rule and rule["min"] is not None and rule["max"] is not None:
        if float(rule["min"]) > float(rule["max"]):
            raise ProfileValidationError(f"{path}: min ({rule['min']}) > max ({rule['max']})")


def _validate_check_params(cname: str, ccfg: dict[str, Any]) -> None:
    p = f"checks.{cname}"
    if cname == "missing_slice_header":
        _require_finite_float(f"{p}.gap_tol_rel", ccfg["gap_tol_rel"], gt=0.0, hi=0.95)
        _require_finite_float(f"{p}.duplicate_pos_mm", ccfg["duplicate_pos_mm"], lo=0.0)
        _require_finite_float(f"{p}.orientation_tol_cos", ccfg["orientation_tol_cos"], lo=0.0, hi=1.0)
        _require_int(f"{p}.fail_missing_count", ccfg["fail_missing_count"], lo=1)
        if not isinstance(ccfg["require_header_positions"], bool):
            raise ProfileValidationError(f"{p}.require_header_positions must be boolean")
    elif cname == "blank_slice":
        _require_finite_float(f"{p}.min_std_rel", ccfg["min_std_rel"], lo=0.0)
        _require_finite_float(f"{p}.min_fg_frac_rel", ccfg["min_fg_frac_rel"], lo=0.0, hi=1.0)
        _require_finite_float(f"{p}.neighbour_fg_min_frac", ccfg["neighbour_fg_min_frac"], lo=0.0, hi=1.0)
    elif cname == "slice_discontinuity":
        _require_int(f"{p}.detrend_window", ccfg["detrend_window"], lo=3)
        wz = _require_finite_float(f"{p}.warn_z", ccfg["warn_z"], gt=0.0)
        fz = _require_finite_float(f"{p}.fail_z", ccfg["fail_z"], gt=0.0)
        if wz > fz:
            raise ProfileValidationError(f"{p}: warn_z ({wz}) > fail_z ({fz})")
        _require_finite_float(f"{p}.min_corr_drop", ccfg["min_corr_drop"], lo=0.0, hi=2.0)
        _require_finite_float(f"{p}.min_pred_err_excess", ccfg["min_pred_err_excess"], lo=0.0)
        _require_finite_float(f"{p}.skip_corr_margin", ccfg["skip_corr_margin"], lo=0.0, hi=2.0)
        _require_finite_float(f"{p}.min_skip_corr", ccfg["min_skip_corr"], lo=-1.0, hi=1.0)
        _require_finite_float(f"{p}.min_slice_fg_rel", ccfg["min_slice_fg_rel"], lo=0.0, hi=1.0)
    elif cname == "slice_intensity_jump":
        _require_int(f"{p}.detrend_window", ccfg["detrend_window"], lo=3)
        wl = _require_finite_float(f"{p}.warn_log_ratio", ccfg["warn_log_ratio"], gt=0.0)
        fl = _require_finite_float(f"{p}.fail_log_ratio", ccfg["fail_log_ratio"], gt=0.0)
        if wl > fl:
            raise ProfileValidationError(f"{p}: warn_log_ratio ({wl}) > fail_log_ratio ({fl})")
        wz = _require_finite_float(f"{p}.warn_z", ccfg["warn_z"], gt=0.0)
        fz = _require_finite_float(f"{p}.fail_z", ccfg["fail_z"], gt=0.0)
        if wz > fz:
            raise ProfileValidationError(f"{p}: warn_z ({wz}) > fail_z ({fz})")
    elif cname == "duplicate_slice":
        _require_finite_float(f"{p}.max_nrmse", ccfg["max_nrmse"], lo=0.0)
        _require_finite_float(f"{p}.min_fg_frac", ccfg["min_fg_frac"], lo=0.0, hi=1.0)
    elif cname == "interleave_modulation":
        wi = _require_finite_float(f"{p}.warn_index", ccfg["warn_index"], gt=0.0)
        fi = _require_finite_float(f"{p}.fail_index", ccfg["fail_index"], gt=0.0)
        if wi > fi:
            raise ProfileValidationError(f"{p}: warn_index ({wi}) > fail_index ({fi})")
    elif cname == "temporal_slice_dropout":
        wz = _require_finite_float(f"{p}.warn_z", ccfg["warn_z"], gt=0.0)
        fz = _require_finite_float(f"{p}.fail_z", ccfg["fail_z"], gt=0.0)
        if wz > fz:
            raise ProfileValidationError(f"{p}: warn_z ({wz}) > fail_z ({fz})")
        _require_finite_float(f"{p}.min_rel_drop", ccfg["min_rel_drop"], gt=0.0, hi=1.0)
    elif cname == "slab_truncation":
        _require_finite_float(f"{p}.max_end_fg_ratio", ccfg["max_end_fg_ratio"], gt=0.0, hi=1.0)
    elif cname == "local_noise":
        wz = _require_finite_float(f"{p}.warn_z", ccfg["warn_z"], gt=0.0)
        fz = _require_finite_float(f"{p}.fail_z", ccfg["fail_z"], gt=0.0)
        if wz > fz:
            raise ProfileValidationError(f"{p}: warn_z ({wz}) > fail_z ({fz})")
        _require_finite_float(f"{p}.min_log_ratio", ccfg["min_log_ratio"], gt=0.0)
        if ccfg["min_cluster_tiles"] is not None:
            _require_int(f"{p}.min_cluster_tiles", ccfg["min_cluster_tiles"], lo=1)
        _require_finite_float(f"{p}.edge_exclude_percentile", ccfg["edge_exclude_percentile"], lo=0.0, hi=100.0)
    elif cname == "local_blur":
        wz = _require_finite_float(f"{p}.warn_z", ccfg["warn_z"], gt=0.0)
        fz = _require_finite_float(f"{p}.fail_z", ccfg["fail_z"], gt=0.0)
        if wz > fz:
            raise ProfileValidationError(f"{p}: warn_z ({wz}) > fail_z ({fz})")
        _require_finite_float(f"{p}.min_edge_fraction", ccfg["min_edge_fraction"], gt=0.0, hi=1.0)
        _require_finite_float(f"{p}.min_tenengrad_log_drop", ccfg["min_tenengrad_log_drop"], gt=0.0)
        _require_finite_float(f"{p}.min_edge_width_ratio", ccfg["min_edge_width_ratio"], gt=0.0)
        wa = _require_finite_float(f"{p}.pe_anisotropy_warn", ccfg["pe_anisotropy_warn"], gt=0.0)
        fa = _require_finite_float(f"{p}.pe_anisotropy_fail", ccfg["pe_anisotropy_fail"], gt=0.0)
        if wa > fa:
            raise ProfileValidationError(f"{p}: pe_anisotropy_warn ({wa}) > pe_anisotropy_fail ({fa})")
        asw = ccfg.get("air_shadow_warn")
        asf = ccfg.get("air_shadow_fail")
        if asw is not None:
            asw_f = _require_finite_float(f"{p}.air_shadow_warn", asw, gt=1.0)
        else:
            asw_f = None
        if asf is not None:
            asf_f = _require_finite_float(f"{p}.air_shadow_fail", asf, gt=1.0)
        else:
            asf_f = None
        if asw_f is not None and asf_f is not None and asw_f > asf_f:
            raise ProfileValidationError(f"{p}: air_shadow_warn ({asw_f}) > air_shadow_fail ({asf_f})")
        if ccfg["min_cluster_tiles"] is not None:
            _require_int(f"{p}.min_cluster_tiles", ccfg["min_cluster_tiles"], lo=1)
    elif cname == "local_signal_void":
        _require_finite_float(f"{p}.smooth_sigma_mm", ccfg["smooth_sigma_mm"], gt=0.0)
        vw = _require_finite_float(f"{p}.void_ratio_warn", ccfg["void_ratio_warn"], gt=0.0, hi=1.0)
        vf = _require_finite_float(f"{p}.void_ratio_fail", ccfg["void_ratio_fail"], gt=0.0, hi=1.0)
        if vf > vw:
            raise ProfileValidationError(f"{p}: void_ratio_fail ({vf}) > void_ratio_warn ({vw})")
        _require_finite_float(f"{p}.min_void_volume_mm3", ccfg["min_void_volume_mm3"], gt=0.0)
        bw = _require_finite_float(f"{p}.bias_ratio_warn", ccfg["bias_ratio_warn"], gt=1.0)
        bf = _require_finite_float(f"{p}.bias_ratio_fail", ccfg["bias_ratio_fail"], gt=1.0)
        if bw > bf:
            raise ProfileValidationError(f"{p}: bias_ratio_warn ({bw}) > bias_ratio_fail ({bf})")
        wz = _require_finite_float(f"{p}.warn_z", ccfg["warn_z"], gt=0.0)
        fz = _require_finite_float(f"{p}.fail_z", ccfg["fail_z"], gt=0.0)
        if wz > fz:
            raise ProfileValidationError(f"{p}: warn_z ({wz}) > fail_z ({fz})")
        if ccfg["min_cluster_tiles"] is not None:
            _require_int(f"{p}.min_cluster_tiles", ccfg["min_cluster_tiles"], lo=1)
    elif cname == "rf_spike":
        _require_finite_float(f"{p}.dc_exclude_frac", ccfg["dc_exclude_frac"], lo=0.0, hi=0.9)
        _require_int(f"{p}.median_kernel", ccfg["median_kernel"], lo=3)
        wp = _require_finite_float(f"{p}.warn_power_ratio", ccfg["warn_power_ratio"], gt=1.0)
        fp = _require_finite_float(f"{p}.fail_power_ratio", ccfg["fail_power_ratio"], gt=1.0)
        if wp > fp:
            raise ProfileValidationError(f"{p}: warn_power_ratio ({wp}) > fail_power_ratio ({fp})")
        wz = _require_finite_float(f"{p}.warn_z", ccfg["warn_z"], gt=0.0)
        fz = _require_finite_float(f"{p}.fail_z", ccfg["fail_z"], gt=0.0)
        if wz > fz:
            raise ProfileValidationError(f"{p}: warn_z ({wz}) > fail_z ({fz})")
    elif cname == "zipper_line":
        wz = _require_finite_float(f"{p}.warn_z", ccfg["warn_z"], gt=0.0)
        fz = _require_finite_float(f"{p}.fail_z", ccfg["fail_z"], gt=0.0)
        if wz > fz:
            raise ProfileValidationError(f"{p}: warn_z ({wz}) > fail_z ({fz})")
        _require_finite_float(f"{p}.min_excess_ratio", ccfg["min_excess_ratio"], gt=1.0)
        _require_finite_float(f"{p}.min_line_coverage", ccfg["min_line_coverage"], gt=0.0, hi=1.0)
    elif cname == "pe_ghosting":
        wg = _require_finite_float(f"{p}.warn_gsr_diff", ccfg["warn_gsr_diff"], gt=0.0)
        fg = _require_finite_float(f"{p}.fail_gsr_diff", ccfg["fail_gsr_diff"], gt=0.0)
        if wg > fg:
            raise ProfileValidationError(f"{p}: warn_gsr_diff ({wg}) > fail_gsr_diff ({fg})")
        _require_int(f"{p}.ro_strip_count", ccfg["ro_strip_count"], lo=1)
    elif cname == "local_gibbs":
        _require_finite_float(f"{p}.edge_percentile", ccfg["edge_percentile"], lo=50.0, hi=99.9)
        wi = _require_finite_float(f"{p}.warn_index", ccfg["warn_index"], gt=0.0)
        fi = _require_finite_float(f"{p}.fail_index", ccfg["fail_index"], gt=0.0)
        if wi > fi:
            raise ProfileValidationError(f"{p}: warn_index ({wi}) > fail_index ({fi})")
        wz = _require_finite_float(f"{p}.warn_z", ccfg["warn_z"], gt=0.0)
        fz = _require_finite_float(f"{p}.fail_z", ccfg["fail_z"], gt=0.0)
        if wz > fz:
            raise ProfileValidationError(f"{p}: warn_z ({wz}) > fail_z ({fz})")
        if ccfg["min_cluster_tiles"] is not None:
            _require_int(f"{p}.min_cluster_tiles", ccfg["min_cluster_tiles"], lo=1)


def validate_profile_dict(profile: Any) -> dict[str, Any]:
    """Strictly validate a resolved protocol profile dictionary (no unknown keys, finite ranges)."""
    if not isinstance(profile, dict):
        raise ProfileValidationError("Profile root must be a mapping")

    template = _base_profile()
    allowed_top = set(template.keys()) | {"extends"}
    unknown_top = set(profile.keys()) - allowed_top
    if unknown_top:
        raise ProfileValidationError(f"Unknown top-level profile keys: {sorted(unknown_top)}")

    pv = profile.get("profile_version")
    if isinstance(pv, bool) or pv != PROFILE_VERSION:
        raise ProfileValidationError(
            f"Unsupported profile_version={pv!r}; expected {PROFILE_VERSION}"
        )

    if not isinstance(profile.get("name"), str) or not profile["name"].strip():
        raise ProfileValidationError("Profile 'name' must be a non-empty string")
    if not isinstance(profile.get("description", ""), str):
        raise ProfileValidationError("Profile 'description' must be a string")

    # Geometry
    geom = profile.get("geometry")
    if not isinstance(geom, dict):
        raise ProfileValidationError("'geometry' must be a mapping")
    unknown_geom = set(geom.keys()) - set(template["geometry"].keys())
    if unknown_geom:
        raise ProfileValidationError(f"Unknown geometry keys: {sorted(unknown_geom)}")
    slice_ax_s = str(geom.get("slice_axis")).strip().lower()
    if slice_ax_s not in VALID_SLICE_AXES:
        raise ProfileValidationError(f"geometry.slice_axis must be one of {VALID_SLICE_AXES}")
    pe_ax_s = str(geom.get("phase_encode_axis")).strip().lower()
    if pe_ax_s not in VALID_PE_AXES:
        raise ProfileValidationError(f"geometry.phase_encode_axis must be one of {VALID_PE_AXES}")
    native_axis_map = {"0": 0, "1": 1, "2": 2, "i": 0, "j": 1, "k": 2}
    if slice_ax_s in native_axis_map and pe_ax_s in native_axis_map:
        if native_axis_map[slice_ax_s] == native_axis_map[pe_ax_s]:
            raise ProfileValidationError(
                f"geometry.slice_axis ({geom.get('slice_axis')!r}) and "
                f"geometry.phase_encode_axis ({geom.get('phase_encode_axis')!r}) collide on the same axis"
            )
    if geom.get("background") not in VALID_BACKGROUND_MODES:
        raise ProfileValidationError(f"geometry.background must be one of {VALID_BACKGROUND_MODES}")
    for bkey in ("expect_unclipped_ends", "defaced"):
        if not isinstance(geom.get(bkey), bool):
            raise ProfileValidationError(f"geometry.{bkey} must be a boolean")

    # Acquisition
    acq = profile.get("acquisition")
    if not isinstance(acq, dict):
        raise ProfileValidationError("'acquisition' must be a mapping")
    unknown_acq = set(acq.keys()) - set(template["acquisition"].keys())
    if unknown_acq:
        raise ProfileValidationError(f"Unknown acquisition keys: {sorted(unknown_acq)}")
    if acq.get("missing_policy") not in VALID_MISSING_POLICIES:
        raise ProfileValidationError(f"acquisition.missing_policy must be one of {VALID_MISSING_POLICIES}")
    for key in (
        "num_slices",
        "num_volumes",
        "slice_thickness_mm",
        "slice_spacing_mm",
        "coverage_mm",
        "tr_ms",
        "te_ms",
        "ti_ms",
        "flip_angle_deg",
        "field_strength_t",
    ):
        _validate_rule(f"acquisition.{key}", acq.get(key), allow_vector=False, numeric_only=True)
    for key in ("matrix_shape", "voxel_size_mm"):
        _validate_rule(f"acquisition.{key}", acq.get(key), allow_vector=True, numeric_only=True)
    meta_rules = acq.get("metadata_rules", {})
    if not isinstance(meta_rules, dict):
        raise ProfileValidationError("acquisition.metadata_rules must be a mapping")
    for mkey, mrule in meta_rules.items():
        if not isinstance(mkey, str) or not mkey.strip():
            raise ProfileValidationError("acquisition.metadata_rules keys must be non-empty strings")
        _validate_rule(f"acquisition.metadata_rules.{mkey}", mrule, allow_vector=True, numeric_only=False)

    # Mask
    mask = profile.get("mask")
    if not isinstance(mask, dict):
        raise ProfileValidationError("'mask' must be a mapping")
    unknown_mask = set(mask.keys()) - set(template["mask"].keys())
    if unknown_mask:
        raise ProfileValidationError(f"Unknown mask keys: {sorted(unknown_mask)}")
    if mask.get("method") not in VALID_MASK_METHODS:
        raise ProfileValidationError(f"mask.method must be one of {VALID_MASK_METHODS}")
    _require_finite_float("mask.percentile", mask.get("percentile"), lo=0.0, hi=100.0)
    _require_finite_float("mask.closing_mm", mask.get("closing_mm"), lo=0.0)
    _require_finite_float("mask.min_air_fraction", mask.get("min_air_fraction"), lo=0.0, hi=1.0)
    if mask.get("file") is not None and (not isinstance(mask.get("file"), str) or not mask["file"].strip()):
        raise ProfileValidationError("mask.file must be null or a non-empty path string")

    # Tiling
    tiling = profile.get("tiling")
    if not isinstance(tiling, dict):
        raise ProfileValidationError("'tiling' must be a mapping")
    unknown_tiling = set(tiling.keys()) - set(template["tiling"].keys())
    if unknown_tiling:
        raise ProfileValidationError(f"Unknown tiling keys: {sorted(unknown_tiling)}")
    size_mm = tiling.get("size_mm")
    if not isinstance(size_mm, list) or len(size_mm) != 3 or not all(_is_finite_number(v) and float(v) > 0 for v in size_mm):
        raise ProfileValidationError("tiling.size_mm must be a list of 3 positive finite numbers")
    _require_finite_float("tiling.stride_frac", tiling.get("stride_frac"), lo=0.1, hi=1.0)
    _require_finite_float("tiling.min_fg_frac", tiling.get("min_fg_frac"), lo=0.05, hi=1.0)
    _require_finite_float("tiling.anisotropic_ratio", tiling.get("anisotropic_ratio"), gt=1.0)
    _require_int("tiling.min_cluster_tiles", tiling.get("min_cluster_tiles"), lo=1)
    _require_finite_float("tiling.bonferroni_alpha", tiling.get("bonferroni_alpha"), gt=0.0, hi=0.5)

    # Exclude ROIs
    exclude_rois = profile.get("exclude_rois", [])
    if not isinstance(exclude_rois, list):
        raise ProfileValidationError("'exclude_rois' must be a list")
    for idx, roi in enumerate(exclude_rois):
        if not isinstance(roi, dict):
            raise ProfileValidationError(f"exclude_rois[{idx}] must be a mapping")
        unknown_roi = set(roi.keys()) - {"name", "box_rel"}
        if unknown_roi:
            raise ProfileValidationError(f"exclude_rois[{idx}]: unknown keys {sorted(unknown_roi)}")
        box = roi.get("box_rel")
        if not isinstance(box, list) or len(box) != 3:
            raise ProfileValidationError(f"exclude_rois[{idx}].box_rel must be [[x0,x1],[y0,y1],[z0,z1]]")
        for axis_idx, pair in enumerate(box):
            if (
                not isinstance(pair, list)
                or len(pair) != 2
                or not all(_is_finite_number(v) for v in pair)
                or not (0.0 <= float(pair[0]) < float(pair[1]) <= 1.0)
            ):
                raise ProfileValidationError(
                    f"exclude_rois[{idx}].box_rel[{axis_idx}] must satisfy 0 <= lo < hi <= 1"
                )

    # Checks
    checks = profile.get("checks")
    if not isinstance(checks, dict):
        raise ProfileValidationError("'checks' must be a mapping")
    template_checks = template["checks"]
    unknown_checks = set(checks.keys()) - set(template_checks.keys())
    if unknown_checks:
        raise ProfileValidationError(f"Unknown check names: {sorted(unknown_checks)}")
    for cname, tcfg in template_checks.items():
        if cname not in checks or not isinstance(checks[cname], dict):
            raise ProfileValidationError(f"checks.{cname} must be a mapping")
        ccfg = checks[cname]
        unknown_ck = set(ccfg.keys()) - set(tcfg.keys())
        if unknown_ck:
            raise ProfileValidationError(f"checks.{cname}: unknown keys {sorted(unknown_ck)}")
        if not isinstance(ccfg.get("enabled"), bool):
            raise ProfileValidationError(f"checks.{cname}.enabled must be boolean")
        if ccfg.get("severity") not in VALID_SEVERITIES:
            raise ProfileValidationError(f"checks.{cname}.severity must be one of {VALID_SEVERITIES}")
        if "mode" in ccfg and ccfg["mode"] not in VALID_LOCAL_MODES:
            raise ProfileValidationError(f"checks.{cname}.mode must be one of {VALID_LOCAL_MODES}")
        _validate_check_params(cname, ccfg)

    return profile


def _resolve_extends(raw: dict[str, Any], base_dir: Path | None, seen: set[str]) -> dict[str, Any]:
    extends = raw.get("extends")
    stripped = copy.deepcopy({k: v for k, v in raw.items() if k != "extends"})
    # Resolve any relative mask.file against the declaring profile file's own directory
    raw_mask = stripped.get("mask")
    if isinstance(raw_mask, dict):
        mf = raw_mask.get("file")
        if isinstance(mf, str) and mf.strip() and base_dir is not None:
            mp = Path(mf)
            if not mp.is_absolute():
                raw_mask["file"] = str((base_dir / mp).resolve())
    if extends is None:
        return _deep_merge(_base_profile(), stripped)
    if not isinstance(extends, str) or not extends.strip():
        raise ProfileValidationError("'extends' must be a non-empty string")
    if extends.startswith("preset:"):
        preset_name = extends.split(":", 1)[1].strip()
        parent = get_preset(preset_name)
    elif extends in _PRESET_OVERRIDES:
        parent = get_preset(extends)
    else:
        ext_path = Path(extends)
        if not ext_path.is_absolute() and base_dir is not None:
            ext_path = (base_dir / ext_path).resolve()
        else:
            ext_path = ext_path.resolve()
        key = str(ext_path)
        if key in seen:
            raise ProfileValidationError(f"Cyclic profile extends detected at {ext_path}")
        seen.add(key)
        if not ext_path.is_file():
            raise ProfileValidationError(f"Extended profile not found: {ext_path}")
        parent_raw = _load_raw_mapping(ext_path)
        parent = _resolve_extends(parent_raw, ext_path.parent, seen)
    return _deep_merge(parent, stripped)


def _load_raw_mapping(path: Path) -> dict[str, Any]:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ProfileValidationError(f"Unable to read profile {path}: {exc}") from exc
    try:
        if path.suffix.lower() == ".json":
            data = json.loads(text)
        else:
            data = yaml.safe_load(text)
    except Exception as exc:
        raise ProfileValidationError(f"Unable to parse profile {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ProfileValidationError(f"Profile {path} must decode to a mapping")
    return data


def load_profile(profile_path: str | Path | None = None, preset: str | None = None) -> dict[str, Any]:
    """Load, merge, and strictly validate a profile from file or built-in preset."""
    if profile_path is not None and preset is not None:
        raise ProfileValidationError("Specify either profile_path or preset, not both")
    if profile_path is None:
        return get_preset(preset or "generic-3d")
    path = Path(profile_path).resolve()
    raw = _load_raw_mapping(path)
    resolved = _resolve_extends(raw, path.parent, {str(path)})
    return validate_profile_dict(resolved)


def profile_sha256(profile: dict[str, Any]) -> str:
    """Return canonical deterministic SHA-256 hex digest of a resolved profile.

    Excludes cosmetic `name`/`description` fields and normalizes `mask.file` to
    its basename so renaming or relocating a profile does not invalidate calibrated
    baselines (mask content is tracked via `mask_sha256`).
    """
    norm = copy.deepcopy(profile)
    norm.pop("name", None)
    norm.pop("description", None)
    mask_cfg = norm.get("mask")
    if isinstance(mask_cfg, dict) and isinstance(mask_cfg.get("file"), str) and mask_cfg["file"].strip():
        mask_cfg["file"] = Path(mask_cfg["file"]).name
    tiling_cfg = norm.get("tiling")
    checks_cfg = norm.get("checks")
    if isinstance(tiling_cfg, dict) and isinstance(checks_cfg, dict):
        default_cl = tiling_cfg.get("min_cluster_tiles")
        for cname in ("local_noise", "local_blur", "local_signal_void", "local_gibbs"):
            ccfg = checks_cfg.get(cname)
            if isinstance(ccfg, dict) and ccfg.get("min_cluster_tiles") is None:
                ccfg["min_cluster_tiles"] = default_cl
    canonical = json.dumps(norm, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def init_profile_from_series(
    series: Any,
    name: str | None = None,
    preset: str = "generic-3d",
    *,
    compact: bool = True,
    defaced: bool = False,
) -> dict[str, Any]:
    """Draft a protocol profile from a reference LoadedSeries.

    By default (`compact=True`), emits a concise `extends: <preset>` profile containing
    only geometry overrides and measured acquisition constraints. Pass `compact=False`
    to emit the full expanded preset dictionary.

    When the input's slice axis could not be inferred from header/sidecar or explicit
    override (`SliceAxisSource == "default"`), `geometry.slice_axis` and slice-axis-dependent
    constraints (`num_slices`, `slice_thickness_mm`, `slice_spacing_mm`, `coverage_mm`) are
    omitted rather than silently locking a guessed axis into a hard rule.
    """
    base = get_preset(preset)
    prof_name = name or series.metadata.get("SeriesDescription") or "custom-protocol"
    prof_desc = f"Protocol profile drafted from {series.source_label}."
    slice_axis_known = series.metadata.get("SliceAxisSource") != "default"

    geom_overrides: dict[str, Any] = {}
    if slice_axis_known:
        geom_overrides["slice_axis"] = str(series.slice_axis)
    # Serialize native axis index (not in-plane index) so reloading round-trips cleanly
    if series.pe_axis_native is not None:
        geom_overrides["phase_encode_axis"] = str(series.pe_axis_native)
    if defaced:
        geom_overrides["defaced"] = True

    acq: dict[str, Any] = {"missing_policy": "warn"}
    if slice_axis_known:
        acq["num_slices"] = {"value": int(series.data.shape[series.slice_axis]), "tol": 0}
    if series.data.ndim == 4:
        acq["num_volumes"] = {"value": int(series.data.shape[3]), "tol": 0}
    acq["matrix_shape"] = {"value": [int(x) for x in series.data.shape[:3]], "tol": 0}
    acq["voxel_size_mm"] = {"value": [round(float(v), 4) for v in series.voxel_sizes_mm], "rel_tol": 0.02}
    if slice_axis_known:
        if series.slice_thickness_mm is not None:
            acq["slice_thickness_mm"] = {"value": round(float(series.slice_thickness_mm), 4), "rel_tol": 0.02}
        if series.slice_spacing_mm is not None:
            acq["slice_spacing_mm"] = {"value": round(float(series.slice_spacing_mm), 4), "rel_tol": 0.02}
        if series.coverage_mm is not None:
            acq["coverage_mm"] = {"min": round(float(series.coverage_mm) * 0.98, 3)}
    for field, key in (
        ("tr_ms", "RepetitionTimeMs"),
        ("te_ms", "EchoTimeMs"),
        ("ti_ms", "InversionTimeMs"),
        ("flip_angle_deg", "FlipAngle"),
        ("field_strength_t", "MagneticFieldStrength"),
    ):
        val = series.metadata.get(key)
        if val is not None and _is_finite_number(val):
            acq[field] = {"value": round(float(val), 4), "rel_tol": 0.02}

    if compact:
        draft: dict[str, Any] = {
            "profile_version": 1,
            "name": prof_name,
            "extends": preset,
            "description": prof_desc,
        }
        if geom_overrides:
            draft["geometry"] = geom_overrides
        draft["acquisition"] = acq
        validate_profile_dict(_resolve_extends(draft, None, set()))
        return draft

    prof = base
    prof["name"] = prof_name
    prof["description"] = prof_desc
    prof["geometry"].update(geom_overrides)
    prof["acquisition"].update(acq)
    validate_profile_dict(prof)
    return prof
