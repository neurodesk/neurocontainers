"""Quantitative MRI support for the OpenRecon webapp adapter.

Delivers physical maps (T1 in ms, R2* in 1/s, fat fraction in %) as unsigned
12-bit pixels with one linear DICOM rescale, so that
``value = stored * RescaleSlope + RescaleIntercept`` recovers the physical unit.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

try:
    import numpy as np
except ImportError:  # pragma: no cover - minimal host validation env without numpy
    np = None  # type: ignore[assignment]

# The 12-bit unsigned range that scanner viewers window without conversion.
# Signed maps are centered so that zero is a stored code.
QUANTITATIVE_MAX_CODE = 4095
QUANTITATIVE_SIGNED_ZERO_CODE = 2048


@dataclass(frozen=True)
class QuantizedMap:
    """Stored codes of a physical map: value = stored * slope + intercept."""

    codes: np.ndarray
    slope: float
    intercept: float
    zero_code: int
    unit: str
    clipped_voxels: int
    nonfinite_voxels: int
    window: tuple[float, float]


def finite_pair(value: Any) -> tuple[float, float] | None:
    if (
        not isinstance(value, list)
        or len(value) != 2
        or any(isinstance(v, bool) or not isinstance(v, (int, float)) for v in value)
        or not all(math.isfinite(v) for v in value)
    ):
        return None
    return float(value[0]), float(value[1])


def validate_quantitative_output(out: dict[str, Any]) -> None:
    """Validate the unit, valid_range and window keys of one profile output."""
    role = out.get("role")
    keys = {"unit", "valid_range", "window"} & set(out)
    if out.get("delivery") != "source-quantitative":
        if keys:
            raise ValueError(
                f"Output {role!r} sets {sorted(keys)}, which only apply to "
                "delivery 'source-quantitative'"
            )
        return
    if "display_max" in out:
        raise ValueError(
            f"Output {role!r}: use 'window' instead of 'display_max' for "
            "delivery 'source-quantitative'"
        )
    unit = out.get("unit")
    if unit is not None and (
        not isinstance(unit, str) or not unit.strip() or len(unit) > 32
    ):
        raise ValueError(f"Output {role!r} unit must be 1..32 characters, got {unit!r}")
    if "valid_range" in out:
        limits = finite_pair(out["valid_range"])
        if limits is None or not limits[0] <= 0.0 < limits[1]:
            raise ValueError(
                f"Output {role!r} valid_range must be [low, high] with "
                f"low <= 0 < high, got {out['valid_range']!r}"
            )
    if "window" in out:
        window = finite_pair(out["window"])
        if window is None or window[1] <= 0.0:
            raise ValueError(
                f"Output {role!r} window must be [center, width] with width > 0, "
                f"got {out['window']!r}"
            )


def _rescale_text(value: float) -> str:
    """Format a rescale value within the 16 characters of a DICOM decimal string."""
    text = f"{value:.10g}"
    if len(text) > 16:
        raise ValueError(f"Rescale value {value!r} does not fit a DICOM decimal string")
    return text


def _quantitative_slope(extent: float, codes: int) -> float:
    """Smallest slope with 4 significant digits that covers extent with codes."""
    if not extent > 0.0:
        return 1.0
    raw = extent / codes
    step = 10.0 ** (math.floor(math.log10(raw)) - 3)
    slope = float(_rescale_text(math.ceil(round(raw / step, 6)) * step))
    if not (math.isfinite(slope) and slope > 0.0):
        raise ValueError(f"Cannot scale a quantitative map with extent {extent!r}")
    return slope


def quantize_quantitative_map(
    data: np.ndarray,
    *,
    unit: str = "",
    valid_range: tuple[float, float] | None = None,
    window: tuple[float, float] | None = None,
) -> QuantizedMap:
    """Convert a physical map to unsigned 12-bit codes and one linear rescale.

    Zero always has an exact code: 0 for non-negative maps, 2048 for signed ones.
    Webapp CLIs write zero where a fit failed or outside their mask, so the
    background reads as exactly zero after rescaling. Non-finite voxels are
    stored as zero too and counted. A profile ``valid_range`` fixes the scale;
    values outside it saturate at the nearest limit and are counted.
    """
    values = np.asarray(data, dtype=np.float64)
    finite = np.isfinite(values)
    nonfinite_voxels = int(values.size - np.count_nonzero(finite))
    if values.size and nonfinite_voxels == values.size:
        raise ValueError("Quantitative map contains no finite voxels")
    values = np.where(finite, values, 0.0)
    if valid_range is not None:
        low, high = valid_range
    else:
        low = min(0.0, float(values.min())) if values.size else 0.0
        high = max(0.0, float(values.max())) if values.size else 0.0
    clipped_voxels = int(np.count_nonzero((values < low) | (values > high)))

    if low < 0.0:
        zero_code = QUANTITATIVE_SIGNED_ZERO_CODE
        slope = _quantitative_slope(
            max(-low, high), QUANTITATIVE_MAX_CODE - QUANTITATIVE_SIGNED_ZERO_CODE
        )
    else:
        zero_code = 0
        slope = _quantitative_slope(high, QUANTITATIVE_MAX_CODE)
    codes = np.rint(np.clip(values, low, high) / slope) + zero_code
    codes = np.clip(codes, 0, QUANTITATIVE_MAX_CODE).astype(np.uint16)

    if window is None:
        shown = values[(values != 0.0) & (values >= low) & (values <= high)]
        lower, upper = np.percentile(shown, [2, 98]) if shown.size else (0.0, high)
        lower = float(lower) if low < 0.0 else 0.0
        width = max(float(upper) - lower, slope)
        window = (lower + width / 2.0, width)
    return QuantizedMap(
        codes=codes,
        slope=slope,
        intercept=float(_rescale_text(-zero_code * slope)) if zero_code else 0.0,
        zero_code=zero_code,
        unit=unit,
        clipped_voxels=clipped_voxels,
        nonfinite_voxels=nonfinite_voxels,
        window=window,
    )


def stamp_quantitative_meta(meta: Any, quantized: QuantizedMap) -> None:
    slope = _rescale_text(quantized.slope)
    intercept = _rescale_text(quantized.intercept)
    # "US" is DICOM's Rescale Type for an unspecified or dimensionless unit.
    dimensionless = quantized.unit in ("", "1")
    meta["RescaleSlope"] = slope
    meta["RescaleIntercept"] = intercept
    meta["RescaleType"] = "US" if dimensionless else quantized.unit
    # Windowing follows the rescale, so these values are in physical units.
    meta["WindowCenter"] = f"{quantized.window[0]:.6g}"
    meta["WindowWidth"] = f"{quantized.window[1]:.6g}"
    meta["OpenReconUnits"] = "1" if dimensionless else quantized.unit
    meta["OpenReconQuantizationSlope"] = slope
    meta["OpenReconQuantizationIntercept"] = intercept
    meta["OpenReconClippedVoxels"] = str(quantized.clipped_voxels)
    meta["OpenReconNonfiniteVoxels"] = str(quantized.nonfinite_voxels)


def quantitative_comment(quantized: QuantizedMap) -> str:
    unit = "" if quantized.unit in ("", "1") else f" {quantized.unit}"
    text = f"value = stored * {_rescale_text(quantized.slope)}"
    if quantized.intercept:
        text += f" - {_rescale_text(-quantized.intercept)}"
    text += unit
    if quantized.clipped_voxels:
        text += f"; {quantized.clipped_voxels} voxels outside the range saturated"
    if quantized.nonfinite_voxels:
        text += f"; {quantized.nonfinite_voxels} non-finite voxels set to 0"
    return text
