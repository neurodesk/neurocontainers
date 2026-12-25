"""Quantitative MRI support for the OpenRecon webapp adapter.

Delivers physical maps (T1 in ms, R2* in 1/s, fat fraction in %) as unsigned
12-bit pixels with one linear DICOM rescale, so that
``value = stored * RescaleSlope + RescaleIntercept`` recovers the physical unit.

Combines the echoes, inversion times, flip angles or dynamics of one acquisition
into a 4D input and reads the timing the fit needs from the images and MRD header.
A profile requests this with::

    "input": {
      "role": "echoes", "stream": "multi-frame", "min_slices": 1,
      "frames": {"min": 3, "axes": ["contrast", "series"], "order_by": "echo_time"}
    },
    "options": {
      "times": {
        "derive": "echo_times_ms",
        "expose": {"id": "echotimes", "type": "string", "default": "auto", ...}
      }
    }

``axes`` lists the MRD counters that may differ between frames. ``derive`` fills an
option from the acquisition; with ``expose``, the operator can replace the value by
changing it from the default. ``when`` limits a derived option to some modes. The
CLI also gets the same values as a BIDS sidecar beside its input.
"""

from __future__ import annotations

import base64
import binascii
import json
import math
import re
from dataclasses import dataclass, replace
from types import SimpleNamespace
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


# ---------------------------------------------------------------------------
# Multi-frame input: echoes, inversion times, flip angles or dynamics as 4D
# ---------------------------------------------------------------------------

SIEMENS_TICK_SECONDS = 0.0025
TICKS_PER_DAY = round(86400 / SIEMENS_TICK_SECONDS)
GYROMAGNETIC_RATIO_MHZ_PER_T = 42.577478518
MAX_SERIES_IMAGES = 65535  # image_index in the MRD image header is uint16
# Image metadata often holds rounded copies of the protocol values in the MRD
# header, so the header value wins when both agree this closely (ms or degrees).
ROUNDING_TOLERANCE = 0.5
# Where each counter sits in openrecon_webapp.mrd_group_key.
FRAME_AXES = {
    "series": (1, 2),
    "contrast": (3,),
    "phase": (4,),
    "repetition": (5,),
    "set": (6,),
}
ORDER_BY_COUNTER = "counter"


@dataclass(frozen=True)
class FrameParameter:
    """One acquisition parameter and where scanners record it."""

    label: str
    meta_keys: tuple[str, ...]
    minihead_key: str | None
    dicom_tag: str | None
    header_field: str | None
    bids_keys: tuple[str, str]  # for a constant value, for one value per frame
    bids_scale: float
    # The largest value of a series must fall in this range. It catches seconds
    # stored as milliseconds, which would scale every fitted map by 1000.
    plausible: tuple[float, float]


FRAME_PARAMETERS = {
    "echo_time": FrameParameter(
        "echo time",
        ("EchoTime", "TE"),
        "TE",
        "00180081",
        "TE",
        ("EchoTime", "EchoTimes"),
        1e-3,
        (0.5, 5000.0),
    ),
    "inversion_time": FrameParameter(
        "inversion time",
        ("InversionTime", "TI"),
        "TI",
        "00180082",
        "TI",
        ("InversionTime", "InversionTimes"),
        1e-3,
        (20.0, 60000.0),
    ),
    "repetition_time": FrameParameter(
        "repetition time",
        ("RepetitionTime", "TR"),
        "TR",
        "00180080",
        "TR",
        ("RepetitionTime", "RepetitionTimes"),
        1e-3,
        (1.0, 60000.0),
    ),
    "flip_angle": FrameParameter(
        "flip angle",
        ("FlipAngle",),
        "FlipAngle",
        "00181314",
        "flipAngle_deg",
        ("FlipAngle", "FlipAngles"),
        1.0,
        (0.5, 360.0),
    ),
    # MRD and DICOM have no standard field for these two; a sequence can write
    # the metadata key, otherwise the operator enters the list.
    "spin_lock_time": FrameParameter(
        "spin-lock time",
        ("SpinLockTime",),
        None,
        None,
        None,
        ("SpinLockTime", "SpinLockTimes"),
        1e-3,
        (2.0, 1000.0),
    ),
    "saturation_offset": FrameParameter(
        "saturation offset",
        ("SaturationOffsetPpm",),
        None,
        None,
        None,
        ("SaturationOffsetPpm", "SaturationOffsetsPpm"),
        1.0,
        (0.1, 10000.0),
    ),
}

# Quantities that hold one value per frame. An operator can replace these.
LIST_QUANTITIES = {
    "echo_times_ms": "echo_time",
    "inversion_times_ms": "inversion_time",
    "flip_angles_deg": "flip_angle",
    "spin_lock_times_ms": "spin_lock_time",
    "saturation_offsets_ppm": "saturation_offset",
}
SCALAR_QUANTITIES = {
    "echo_time_ms": ("echo_time", 1.0),
    "repetition_time_ms": ("repetition_time", 1.0),
    "repetition_time_s": ("repetition_time", 1e-3),
    "flip_angle_deg": ("flip_angle", 1.0),
}
PER_FRAME_QUANTITIES = frozenset((*LIST_QUANTITIES, "frame_times_s"))
OTHER_QUANTITIES = (
    "echo_time_difference_ms",
    "echo_spacing_ms",
    "frame_times_s",
    "frame_interval_s",
    "field_strength_t",
    "imaging_frequency_mhz",
)
DERIVED_QUANTITIES = frozenset(
    (*LIST_QUANTITIES, *SCALAR_QUANTITIES, *OTHER_QUANTITIES)
)


@dataclass(frozen=True)
class FrameStack:
    """Ordered 3D volumes of one 4D acquisition and what is known about them."""

    volumes: list[Any]
    parameters: dict[str, list[float]]
    times_s: list[float] | None
    field_strength_t: float | None
    imaging_frequency_mhz: float | None
    # Different echo times in the whole scan, which can be more than this input has.
    scan_echo_times: list[float] | None = None

    @property
    def data(self) -> np.ndarray:
        return np.stack([volume.volume_xyz for volume in self.volumes], axis=3)


def _positive_int(value: Any, minimum: int) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= minimum


def validate_frames_config(input_cfg: dict[str, Any]) -> None:
    """Validate ``input.frames`` of a multi-frame profile."""
    frames = input_cfg.get("frames")
    if not isinstance(frames, dict):
        raise ValueError("input.stream 'multi-frame' requires an input.frames object")
    unknown = sorted(set(frames) - {"min", "max", "axes", "order_by"})
    if unknown:
        raise ValueError(f"input.frames has unknown keys: {unknown}")
    low, high = frames.get("min"), frames.get("max", MAX_SERIES_IMAGES)
    if not _positive_int(low, 2) or not _positive_int(high, low):
        raise ValueError(
            f"input.frames requires integers 2 <= min <= max, got {low!r}, {high!r}"
        )
    axes = frames.get("axes")
    if (
        not isinstance(axes, list)
        or not axes
        or any(not isinstance(axis, str) or axis not in FRAME_AXES for axis in axes)
    ):
        raise ValueError(
            f"input.frames.axes must list some of {sorted(FRAME_AXES)}, got {axes!r}"
        )
    order_by = frames.get("order_by")
    choices = [order_by]
    if isinstance(order_by, dict):
        cases = order_by.get("cases")
        if (
            set(order_by) != {"option", "cases"}
            or not isinstance(order_by["option"], str)
            or not isinstance(cases, dict)
            or not cases
        ):
            raise ValueError("input.frames.order_by requires 'option' and 'cases'")
        choices = list(cases.values())
    for choice in choices:
        if choice != ORDER_BY_COUNTER and choice not in FRAME_PARAMETERS:
            raise ValueError(
                f"input.frames.order_by must be {ORDER_BY_COUNTER!r} or one of "
                f"{sorted(FRAME_PARAMETERS)}, got {choice!r}"
            )


def validate_derived_option(name: str, spec: dict[str, Any]) -> None:
    """Validate the 'derive' and 'when' keys of one profile option."""
    if "derive" not in spec:
        if "when" in spec:
            raise ValueError(f"Profile option {name!r}: 'when' requires 'derive'")
        return
    if spec["derive"] not in DERIVED_QUANTITIES:
        raise ValueError(
            f"Profile option {name!r} derives unknown quantity {spec['derive']!r} "
            f"(supported: {sorted(DERIVED_QUANTITIES)})"
        )
    when = spec.get("when", {})
    if not isinstance(when, dict) or not all(
        isinstance(values, list) and values for values in when.values()
    ):
        raise ValueError(
            f"Profile option {name!r}.when must map option names to value lists"
        )


def referenced_options(profile: dict[str, Any]) -> set[str]:
    """Option names that conditions in the profile depend on."""
    names = {
        name
        for spec in profile.get("options", {}).values()
        for name in spec.get("when", {})
    }
    order_by = (profile["input"].get("frames") or {}).get("order_by")
    if isinstance(order_by, dict):
        names.add(order_by["option"])
    return names


def _with_defaults(
    options: dict[str, Any], descriptor: dict[str, Any]
) -> dict[str, Any]:
    defaults = {
        opt["name"]: opt["default"]
        for opt in descriptor.get("options", [])
        if "default" in opt
    }
    return {**defaults, **options}


def _applies(spec: dict[str, Any], options: dict[str, Any]) -> bool:
    return all(
        options.get(name) in values for name, values in spec.get("when", {}).items()
    )


def _parse_number(value: Any) -> float | None:
    if isinstance(value, (list, tuple)):
        value = value[0] if value else None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _parse_number_list(text: str, label: str) -> list[float]:
    try:
        values = [float(token) for token in re.split(r"[\s,;]+", text.strip()) if token]
    except ValueError as exc:
        raise ValueError(f"{label} must be a list of numbers, got {text!r}") from exc
    if not values or not all(math.isfinite(value) for value in values):
        raise ValueError(f"{label} must be a list of finite numbers, got {text!r}")
    return values


def _decode_base64(text: Any) -> str:
    if isinstance(text, (list, tuple)):
        text = text[0] if text else ""
    try:
        return base64.b64decode(str(text or ""), validate=False).decode(
            "utf-8", errors="replace"
        )
    except (binascii.Error, ValueError):
        return ""


def _dicom_json(meta: Any) -> dict[str, Any]:
    """The DICOM header that dicom2mrd stores for replayed images."""
    try:
        parsed = json.loads(_decode_base64(meta.get("DicomJson")) or "{}")
    except json.JSONDecodeError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _dicom_value(dicom: dict[str, Any], tag: str) -> Any:
    element = dicom.get(tag)
    values = element.get("Value") if isinstance(element, dict) else None
    return values[0] if isinstance(values, list) and values else None


def _image_parameters(meta: Any) -> dict[str, float]:
    """Acquisition parameters recorded with one image."""
    dicom = _dicom_json(meta)
    minihead = _decode_base64(meta.get("IceMiniHead"))
    found = {}
    for name, parameter in FRAME_PARAMETERS.items():
        value = None
        for key in parameter.meta_keys:
            value = _parse_number(meta.get(key)) if value is None else value
        if value is None and parameter.minihead_key and minihead:
            match = re.search(
                rf'<ParamDouble\."{parameter.minihead_key}">\s*\{{'
                r"(?:\s*<Precision>\s*\d+)?\s*([-+0-9.eE]+)\s*\}",
                minihead,
            )
            value = _parse_number(match.group(1)) if match else None
        if value is None and parameter.dicom_tag:
            value = _parse_number(_dicom_value(dicom, parameter.dicom_tag))
        if value is not None:
            found[name] = value
    seconds = _dicom_time_seconds(_dicom_value(dicom, "00080032"))
    if seconds is not None:
        found["acquisition_time_s"] = seconds
    return found


def _dicom_time_seconds(value: Any) -> float | None:
    match = re.fullmatch(r"(\d{2})(\d{2})(\d{2}(?:\.\d+)?)", str(value or "").strip())
    if match is None:
        return None
    return int(match[1]) * 3600 + int(match[2]) * 60 + float(match[3])


def _header_values(metadata: Any, field: str | None) -> list[float]:
    raw = getattr(getattr(metadata, "sequenceParameters", None), field or "", None)
    if raw is None:
        return []
    values = [
        _parse_number(v) for v in (raw if isinstance(raw, (list, tuple)) else [raw])
    ]
    return [] if None in values else values  # type: ignore[return-value]


def _values_from_header(values: list[float], volumes: list[Any]) -> list[float] | None:
    """Assign the header's protocol list to frames, or None if that is ambiguous."""
    if len(values) == 1:
        return values * len(volumes)
    contrasts = [volume.group_key[3] for volume in volumes]
    if len(set(contrasts)) == len(volumes) and max(contrasts) < len(values):
        return [values[contrast] for contrast in contrasts]
    return list(values) if len(values) == len(volumes) else None


def _frame_values(
    name: str, volumes: list[Any], image_values: list[list[dict]], metadata: Any
) -> list[float] | None:
    parameter = FRAME_PARAMETERS[name]
    header = _values_from_header(
        _header_values(metadata, parameter.header_field), volumes
    )
    resolved: list[float] = []
    for index, slices in enumerate(image_values):
        values = [found[name] for found in slices if name in found]
        value = header[index] if header else None
        if len(values) == len(slices):
            mean = sum(values) / len(values)
            if max(values) - min(values) > max(ROUNDING_TOLERANCE, 0.05 * abs(mean)):
                raise ValueError(
                    f"The slices of frame {index + 1} have different "
                    f"{parameter.label}s: {min(values):g} to {max(values):g}"
                )
            if value is None or abs(mean - value) > ROUNDING_TOLERANCE:
                value = mean
        if value is None:
            return None
        resolved.append(float(value))
    return resolved


def _check_plausible(name: str, values: list[float]) -> None:
    parameter = FRAME_PARAMETERS[name]
    largest = max(abs(value) for value in values)
    if not parameter.plausible[0] <= largest <= parameter.plausible[1]:
        raise ValueError(
            f"Implausible {parameter.label}s {values[:8]}: the largest must be within "
            f"{parameter.plausible[0]:g}..{parameter.plausible[1]:g} "
            "(times in ms, angles in degrees, offsets in ppm)"
        )


def _frame_times(
    volumes: list[Any], image_values: list[list[dict]]
) -> list[float] | None:
    """Start of each frame in seconds after the first, from acquisition times."""
    stamps = [
        [int(getattr(img.getHead(), "acquisition_time_stamp", 0)) for img in v.sources]
        for v in volumes
    ]
    if all(min(frame) > 0 for frame in stamps):
        starts = [min(frame) * SIEMENS_TICK_SECONDS for frame in stamps]
    elif all(
        "acquisition_time_s" in found for frame in image_values for found in frame
    ):
        starts = [min(f["acquisition_time_s"] for f in frame) for frame in image_values]
    else:
        return None
    # Both clocks count from midnight, where they wrap to zero.
    times = [round((start - starts[0]) % 86400.0, 4) for start in starts]
    return times if all(b > a for a, b in zip(times, times[1:])) else None


def _varying(volumes: list[Any], positions: tuple[int, ...]) -> bool:
    return len({tuple(v.group_key[p] for p in positions) for v in volumes}) > 1


def _check_one_acquisition(volumes: list[Any], axes: list[str]) -> None:
    for label, positions in (("measurements", (0,)), ("averages", (7,))):
        if _varying(volumes, positions):
            raise ValueError(f"The received images belong to different {label}")
    for axis, positions in FRAME_AXES.items():
        if axis not in axes and _varying(volumes, positions):
            raise ValueError(
                f"The received images differ in {axis}, but this container only "
                f"combines images over {', '.join(axes)}"
            )
    reference = volumes[0]
    shape = np.array(reference.volume_xyz.shape)
    corners = np.array(
        [[x, y, z, 1] for x in (0, 1) for y in (0, 1) for z in (0, 1)], dtype=float
    ).T
    corners[:3] *= (shape - 1)[:, None]
    voxel = np.linalg.norm(reference.affine[:3, :3], axis=0)
    for index, volume in enumerate(volumes[1:], start=2):
        if volume.volume_xyz.shape != reference.volume_xyz.shape:
            raise ValueError(
                f"Frame {index} has shape {volume.volume_xyz.shape}, frame 1 has "
                f"{reference.volume_xyz.shape}"
            )
        shift = np.linalg.norm(
            ((volume.affine - reference.affine) @ corners)[:3], axis=0
        ).max()
        voxel_drift = np.abs(np.linalg.norm(volume.affine[:3, :3], axis=0) - voxel)
        if shift > 0.1 * voxel.min() or voxel_drift.max() > 0.01 * voxel.min():
            raise ValueError(
                f"Frame {index} is not on the grid of frame 1 (up to {shift:.2f} mm away)"
            )


def build_frame_stack(
    volumes: list[Any],
    frames_cfg: dict[str, Any],
    *,
    order_by: str,
    metadata: Any,
    read_meta: Any,
    overrides: dict[str, list[float]] | None = None,
) -> FrameStack:
    """Combine 3D volumes that differ in one acquisition parameter or in time.

    ``volumes`` are PreparedVolume objects, one per frame. ``read_meta`` returns
    the MRD metadata of an image. ``overrides`` holds operator-entered values per
    frame, in acquisition order.
    """
    overrides = overrides or {}
    low, high = frames_cfg["min"], frames_cfg.get("max", MAX_SERIES_IMAGES)
    if not low <= len(volumes) <= high:
        raise ValueError(
            f"Received {len(volumes)} frames; this container needs {low} to {high}"
            if "max" in frames_cfg
            else f"Received {len(volumes)} frames; this container needs at least {low}"
        )
    volumes = sorted(
        volumes, key=lambda v: (v.group_key[2], v.group_key[1], v.group_key[3:])
    )
    _check_one_acquisition(volumes, frames_cfg["axes"])

    image_values = [
        [_image_parameters(read_meta(img)) for img in volume.sources]
        for volume in volumes
    ]
    parameters = _read_parameters(volumes, image_values, metadata, overrides)

    order = list(range(len(volumes)))
    if order_by == ORDER_BY_COUNTER or order_by in overrides:
        counters = [
            axis
            for axis, positions in FRAME_AXES.items()
            if axis != "series" and _varying(volumes, positions)
        ]
        if len(counters) > 1:
            raise ValueError(
                f"The frame order is ambiguous: images differ in {', '.join(counters)}"
            )
    else:
        label = FRAME_PARAMETERS[order_by].label
        if order_by not in parameters:
            raise MissingQuantityError(order_by, f"the {label} of each frame")
        keys = parameters[order_by]
        order.sort(key=lambda index: keys[index])
        for first, second in zip(order, order[1:]):
            if keys[second] - keys[first] < 1e-3:
                raise ValueError(
                    f"Two frames have the same {label} ({keys[first]:g}); send one "
                    "series with one image set per frame"
                )
    return _timed_stack(
        [volumes[index] for index in order],
        [image_values[index] for index in order],
        {
            name: [values[index] for index in order]
            for name, values in parameters.items()
        },
        metadata,
    )


def _read_parameters(
    volumes: list[Any],
    image_values: list[list[dict]],
    metadata: Any,
    overrides: dict[str, list[float]],
) -> dict[str, list[float]]:
    parameters: dict[str, list[float]] = {}
    for name, parameter in FRAME_PARAMETERS.items():
        values = overrides.get(name)
        if values is None:
            values = _frame_values(name, volumes, image_values, metadata)
        elif len(values) != len(volumes):
            raise ValueError(
                f"{len(values)} {parameter.label}s were entered for "
                f"{len(volumes)} frames"
            )
        if values is not None:
            parameters[name] = values
    return parameters


def _timed_stack(
    volumes: list[Any],
    image_values: list[list[dict]],
    parameters: dict[str, list[float]],
    metadata: Any,
) -> FrameStack:
    system = getattr(metadata, "acquisitionSystemInformation", None)
    field = _parse_number(getattr(system, "systemFieldStrength_T", None))
    frequency = _parse_number(
        getattr(
            getattr(metadata, "experimentalConditions", None),
            "H1resonanceFrequency_Hz",
            None,
        )
    )
    return FrameStack(
        volumes=volumes,
        parameters=parameters,
        times_s=_frame_times(volumes, image_values),
        field_strength_t=field if field and field > 0 else None,
        imaging_frequency_mhz=frequency / 1e6 if frequency and frequency > 0 else None,
    )


def read_role_timing(
    volumes: list[Any], images: list[Any], *, metadata: Any, read_meta: Any
) -> FrameStack:
    """What is known about the volumes of one input of a multi-role scan.

    ``volumes`` keep their order. ``images`` are all images of the scan.
    """
    image_values = [
        [_image_parameters(read_meta(img)) for img in volume.sources]
        for volume in volumes
    ]
    stack = _timed_stack(
        volumes,
        image_values,
        _read_parameters(volumes, image_values, metadata, {}),
        metadata,
    )
    header = _header_values(metadata, FRAME_PARAMETERS["echo_time"].header_field)
    seen = [_image_parameters(read_meta(image)).get("echo_time") for image in images]
    # The images can hold rounded values, so the protocol's list goes first.
    for times in (header, seen):
        known = sorted({round(time, 3) for time in times if time is not None})
        if len(known) > 1:
            return replace(stack, scan_echo_times=known)
    return stack


class MissingQuantityError(ValueError):
    """The images and the MRD header lack something the analysis depends on."""

    def __init__(self, quantity: str, description: str):
        super().__init__(
            f"Could not read {description} from the images or the MRD header"
        )
        self.quantity = quantity


def _regular_step(values: list[float], label: str, slack: float) -> float:
    steps = [b - a for a, b in zip(values, values[1:])]
    step = (values[-1] - values[0]) / len(steps)
    if step <= 0 or max(abs(s - step) for s in steps) > max(slack, 0.05 * step):
        raise ValueError(f"The {label} are not evenly spaced: {values[:8]}")
    return round(step, 6)


def derive_quantity(stack: FrameStack, quantity: str) -> float | list[float]:
    """One value for the whole acquisition, or one per frame."""
    if quantity in LIST_QUANTITIES or quantity in SCALAR_QUANTITIES:
        name, scale = SCALAR_QUANTITIES.get(quantity) or (
            LIST_QUANTITIES[quantity],
            1.0,
        )
        parameter = FRAME_PARAMETERS[name]
        if name not in stack.parameters:
            raise MissingQuantityError(quantity, f"the {parameter.label}")
        values = stack.parameters[name]
        _check_plausible(name, values)
        if quantity in LIST_QUANTITIES:
            return values
        if max(values) - min(values) > ROUNDING_TOLERANCE:
            raise ValueError(
                f"The frames have different {parameter.label}s: {values[:8]}"
            )
        return round(values[0] * scale, 9)
    if quantity == "echo_spacing_ms":
        echo_times = derive_quantity(stack, "echo_times_ms")
        assert isinstance(echo_times, list)
        spacing = _regular_step(echo_times, "echo times", 0.1)
        if abs(echo_times[0] - spacing) > max(0.1, 0.05 * spacing):
            raise ValueError(
                f"The first echo time ({echo_times[0]:g} ms) differs from the echo "
                f"spacing ({spacing:g} ms), which the signal model does not support"
            )
        return spacing
    if quantity == "echo_time_difference_ms":
        times = stack.scan_echo_times or stack.parameters.get("echo_time", [])
        if len(times) < 2:
            raise MissingQuantityError(quantity, "two echo times")
        _check_plausible("echo_time", times)
        if len(times) != 2:
            raise ValueError(f"Expected a scan with two echo times, got {times[:8]}")
        return round(times[1] - times[0], 6)
    if quantity in ("frame_times_s", "frame_interval_s"):
        if stack.times_s is None:
            raise MissingQuantityError(
                quantity, "increasing acquisition times of the frames"
            )
        if quantity == "frame_times_s":
            return stack.times_s
        return _regular_step(stack.times_s, "frame times", 4 * SIEMENS_TICK_SECONDS)
    if quantity == "imaging_frequency_mhz" and stack.imaging_frequency_mhz:
        return stack.imaging_frequency_mhz
    if quantity == "field_strength_t" and stack.field_strength_t:
        return stack.field_strength_t
    raise MissingQuantityError(
        quantity, f"the {quantity.rsplit('_', 1)[0].replace('_', ' ')}"
    )


def resolve_order_by(
    profile: dict[str, Any], options: dict[str, Any], descriptor: dict[str, Any]
) -> str:
    order_by = profile["input"]["frames"]["order_by"]
    if isinstance(order_by, str):
        return order_by
    value = _with_defaults(options, descriptor).get(order_by["option"])
    if value not in order_by["cases"]:
        raise ValueError(
            f"input.frames.order_by has no case for {order_by['option']}={value!r}"
        )
    return order_by["cases"][value]


def operator_frame_values(
    profile: dict[str, Any], options: dict[str, Any], descriptor: dict[str, Any]
) -> dict[str, list[float]]:
    """Per-frame lists that the operator entered instead of the scanner's values."""
    known = _with_defaults(options, descriptor)
    entered = {}
    for name, spec in profile.get("options", {}).items():
        parameter = LIST_QUANTITIES.get(spec.get("derive", ""))
        if parameter and name in options and _applies(spec, known):
            entered[parameter] = _parse_number_list(
                str(options[name]), spec["expose"]["label"]
            )
    return entered


def derive_options(
    profile: dict[str, Any],
    options: dict[str, Any],
    descriptor: dict[str, Any],
    stacks: dict[str, FrameStack],
) -> dict[str, Any]:
    """Fill in the options the operator left to the scanner.

    The CLIs assume a typical protocol when timing is missing, which would return
    plausible but wrong maps. A quantity that cannot be read is therefore an error.
    ``stacks`` holds the timing of each input role; an option reads it from the
    reference input unless its ``role`` names another one.
    """
    known = _with_defaults(options, descriptor)
    types = {opt["name"]: opt["type"] for opt in descriptor.get("options", [])}
    resolved = dict(options)
    for name, spec in profile.get("options", {}).items():
        if "derive" not in spec:
            continue
        if not _applies(spec, known):
            resolved.pop(name, None)
            continue
        stack = stacks[spec.get("role", profile["input"]["role"])]
        if name not in options:
            value = derive_quantity(stack, spec["derive"])
        elif spec["derive"] in PER_FRAME_QUANTITIES:
            label = spec["expose"]["label"]
            value = _parse_number_list(str(options[name]), label)
            if len(value) != len(stack.volumes):
                raise ValueError(
                    f"{len(value)} values were entered in {label!r} for "
                    f"{len(stack.volumes)} frames"
                )
        else:
            continue
        if types[name] == "string":
            values = value if isinstance(value, list) else [value]
            resolved[name] = ",".join(f"{item:.8g}" for item in values)
        else:
            resolved[name] = value
    return resolved


def operator_hint(profile: dict[str, Any], error: MissingQuantityError) -> str:
    """Name the scanner parameter in which the operator can enter the value."""
    for spec in profile.get("options", {}).values():
        derived = spec.get("derive")
        if "expose" in spec and (
            derived == error.quantity or LIST_QUANTITIES.get(derived) == error.quantity
        ):
            return f"{error}. Enter it in the parameter {spec['expose']['label']!r}."
    return str(error)


def build_sidecar(stack: FrameStack) -> dict[str, Any]:
    """BIDS metadata of the 4D input, holding only values that were measured."""
    sidecar: dict[str, Any] = {}
    for name, values in stack.parameters.items():
        parameter = FRAME_PARAMETERS[name]
        scaled = [round(value * parameter.bids_scale, 9) for value in values]
        if max(values) - min(values) <= 1e-6:
            sidecar[parameter.bids_keys[0]] = scaled[0]
        else:
            sidecar[parameter.bids_keys[1]] = scaled
    if stack.times_s is not None:
        sidecar["VolumeTiming"] = stack.times_s
    if stack.field_strength_t is not None:
        sidecar["MagneticFieldStrength"] = stack.field_strength_t
    if stack.imaging_frequency_mhz is not None:
        sidecar["ImagingFrequency"] = stack.imaging_frequency_mhz
    return sidecar


def original_series(groups: dict[tuple, list[Any]]) -> list[Any]:
    """The received images of each series, ordered by frame and then by slice.

    ``groups`` maps openrecon_webapp.mrd_group_key values to images.
    """
    series: dict[tuple[int, str], list[Any]] = {}
    for key in sorted(groups):
        images = sorted(
            groups[key],
            key=lambda image: (image.getHead().slice, image.getHead().image_index),
        )
        series.setdefault((key[2], key[1]), []).extend(images)
    for images in series.values():
        if len(images) > MAX_SERIES_IMAGES:
            raise ValueError(f"A series of {len(images)} images exceeds the MRD limit")
    return [SimpleNamespace(sources=images) for images in series.values()]
