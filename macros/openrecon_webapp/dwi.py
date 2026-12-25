#!/usr/bin/env python3
"""4D diffusion MRI support for the declarative OpenRecon webapp adapter.

``openrecon_webapp.process_profile`` calls into this module when a profile
declares ``input.stream: "dwi-4d-series"``. It covers:

- grouping ISMRMRD slices into ordered diffusion volumes,
- reading b-values and gradient directions from MRD metadata, the Siemens
  ``IceMiniHead`` or the MRD XML header and writing FSL ``.bval``/``.bvec``,
- writing an acquisition JSON sidecar from the metadata that is present,
- returning corrected 4D series with their per-volume diffusion metadata.

Gradient frames
---------------
Scanner directions are unit vectors in the patient LPS frame (DICOM
``DiffusionGradientOrientation``). FSL ``.bvec`` files hold directions along the
NIfTI voxel axes, with x negated when the affine has a positive determinant.
Every conversion here goes through the affine of the NIfTI that is written, so
it holds for oblique and left-handed slice stacks.
"""

from __future__ import annotations

import base64
import binascii
import json
import logging
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any

try:
    import numpy as np
except ImportError:  # pragma: no cover - minimal host validation env without numpy
    np = None  # type: ignore[assignment]

STREAM = "dwi-4d-series"
DELIVERY = "source-dwi"
ENCODING = "dwi-4d"
CAPABILITY = "input.4d-dwi"

# Volumes at or below this b-value (s/mm2) may lack a gradient direction.
B0_MAX = 50.0
# Slice-to-slice disagreement allowed within one diffusion volume.
BVALUE_TOLERANCE = 1.0
DIRECTION_TOLERANCE_DEG = 1.0
# A corrected gradient table differs from its source by the head rotation. A
# larger typical change means a different gradient convention.
MAX_MEDIAN_ROTATION_DEG = 30.0
SLICE_POSITION_TOLERANCE_MM = 0.05

# Inline maps that Siemens sends next to the source diffusion series.
DERIVED_TOKENS = frozenset({"ADC", "EXP", "COLFA", "TENSOR", "FA"})
TRACE_TOKENS = frozenset({"TRACEW", "TRACE"})

VOLUME_COUNTERS = ("repetition", "average", "set", "contrast", "phase")
VOLUME_INDEX_KEYS = ("OpenReconVolumeIndex", "DiffusionVolumeIndex")
BVALUE_KEYS = ("DiffusionBValue", "BValue", "B_value")
DIFFUSION_META_KEYS = frozenset(
    {
        *BVALUE_KEYS,
        "BVecFSL",
        "BVecLPS",
        "DiffusionBMatrix",
        "DiffusionDirectionality",
        "DiffusionGradientDirection",
        "DiffusionGradientFrame",
        "DiffusionGradientOrientation",
        *VOLUME_INDEX_KEYS,
    }
)

_LPS_TO_RAS = (-1.0, -1.0, 1.0)
_NUMBER_RE = re.compile(r"[-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?")


@dataclass(frozen=True)
class DwiSeries:
    """One 4D diffusion series, ready to be written as NIfTI + bval + bvec."""

    volumes: tuple[Any, ...]  # PreparedVolume per diffusion volume, in order
    reference: Any  # PreparedVolume of the first lowest-b volume
    bvals: np.ndarray  # (nv,) s/mm2
    bvecs_lps: np.ndarray  # (nv, 3) unit vectors, or zeros without a direction
    has_directions: bool
    sidecar: dict[str, Any]

    @property
    def affine(self) -> np.ndarray:
        return self.reference.affine

    @property
    def shape(self) -> tuple[int, int, int, int]:
        return (*self.reference.volume_xyz.shape, len(self.volumes))

    @property
    def sources(self) -> list[Any]:
        """Every source image, volume by volume and slice by slice."""
        return [source for volume in self.volumes for source in volume.sources]


# ---------------------------------------------------------------------------
# Gradient frames
# ---------------------------------------------------------------------------


def _voxel_axes(affine_ras: Any) -> tuple[np.ndarray, bool]:
    """Unit voxel axes in RAS (as columns) and whether FSL negates x."""
    matrix = np.asarray(affine_ras, dtype=float)[:3, :3]
    lengths = np.linalg.norm(matrix, axis=0)
    if not np.all(np.isfinite(matrix)) or np.any(lengths <= 0):
        raise ValueError("NIfTI affine has a zero-length or non-finite axis")
    return matrix / lengths, float(np.linalg.det(matrix)) > 0


def lps_to_fsl_bvecs(directions_lps: Any, affine_ras: Any) -> np.ndarray:
    """Convert (n, 3) patient LPS directions to FSL voxel-frame directions."""
    axes, negate_x = _voxel_axes(affine_ras)
    ras = np.atleast_2d(np.asarray(directions_lps, dtype=float)) * _LPS_TO_RAS
    voxel = ras @ axes
    if negate_x:
        voxel[:, 0] *= -1.0
    return _unit_rows(voxel)


def fsl_to_lps_bvecs(directions_fsl: Any, affine_ras: Any) -> np.ndarray:
    """Inverse of :func:`lps_to_fsl_bvecs`."""
    axes, negate_x = _voxel_axes(affine_ras)
    voxel = np.atleast_2d(np.array(directions_fsl, dtype=float, copy=True))
    if negate_x:
        voxel[:, 0] *= -1.0
    return _unit_rows((voxel @ axes.T) * _LPS_TO_RAS)


def _unit_rows(vectors: np.ndarray) -> np.ndarray:
    norms = np.linalg.norm(vectors, axis=1, keepdims=True)
    return np.divide(vectors, norms, out=np.zeros_like(vectors), where=norms > 1e-6)


def _axis_angles_deg(first: Any, second: Any) -> np.ndarray:
    """Angle between unit rows, ignoring sign: g and -g weight identically."""
    cosines = np.abs(np.sum(np.asarray(first) * np.asarray(second), axis=1))
    return np.degrees(np.arccos(np.clip(cosines, 0.0, 1.0)))


# ---------------------------------------------------------------------------
# MRD metadata readers
# ---------------------------------------------------------------------------


def _values(meta: Any, key: str) -> list[str]:
    raw = meta.get(key)
    if raw is None:
        return []
    items = raw if isinstance(raw, (list, tuple)) else [raw]
    return [text for text in (str(item).strip() for item in items) if text]


def _text(meta: Any, key: str) -> str:
    values = _values(meta, key)
    return values[0] if values else ""


def _number(meta: Any, key: str) -> float | None:
    text = _text(meta, key)
    if not text:
        return None
    try:
        value = float(text)
    except ValueError as exc:
        raise ValueError(f"Invalid numeric {key} metadata value: {text!r}") from exc
    if not np.isfinite(value):
        raise ValueError(f"Non-finite {key} metadata value: {text!r}")
    return value


def _vector(meta: Any, key: str) -> np.ndarray | None:
    values = _values(meta, key)
    if not values:
        return None
    parts = [part for text in values for part in re.split(r"[\s,;\\]+", text) if part]
    try:
        vector = np.asarray([float(part) for part in parts], dtype=float)
    except ValueError as exc:
        raise ValueError(f"Malformed {key} metadata vector: {values!r}") from exc
    if vector.shape != (3,) or not np.all(np.isfinite(vector)):
        raise ValueError(f"Malformed {key} metadata vector: {values!r}")
    return vector


def _minihead(meta: Any) -> str:
    encoded = _text(meta, "IceMiniHead")
    if not encoded:
        return ""
    try:
        return base64.b64decode(encoded).decode("utf-8", errors="replace")
    except (binascii.Error, ValueError):
        return ""


def _braced(text: str, start: int) -> tuple[str, int] | None:
    """Content and end index of the ``{ ... }`` block that opens at ``start``."""
    depth = 0
    quoted = False
    for index in range(start, len(text)):
        char = text[index]
        if char == '"':
            quoted = not quoted
        elif not quoted and char == "{":
            depth += 1
        elif not quoted and char == "}":
            depth -= 1
            if depth == 0:
                return text[start + 1 : index], index + 1
    return None


def _minihead_body(minihead: str, kind: str, name: str) -> str | None:
    match = re.search(rf'<{kind}\."{re.escape(name)}">\s*\{{', minihead)
    block = _braced(minihead, match.end() - 1) if match else None
    if block is None:
        return None
    # Drop XProtocol attributes such as <Precision> 6 or <LimitRange> { ... }.
    body = re.sub(r"<(?:Precision|MinSize|MaxSize)>\s*\d+", " ", block[0])
    body = re.sub(r"<LimitRange>\s*\{[^}]*\}", " ", body)
    body = re.sub(r"<Default>\s*<Param\w+\.\s*\"[^\"]*\">\s*\{[^}]*\}", " ", body)
    return re.sub(r"<(?:Label|Tooltip|Unit|Visible|Class)>\s*\"[^\"]*\"", " ", body)


def _minihead_text(minihead: str, name: str) -> str:
    body = _minihead_body(minihead, "ParamString", name)
    match = re.search(r'"([^"]*)"', body) if body else None
    return match.group(1).strip() if match else ""


def _minihead_number(minihead: str, name: str) -> float | None:
    """A ParamLong/ParamDouble. XProtocol writes zero as an empty ``{ }``."""
    body = _minihead_body(minihead, "Param(?:Long|Double)", name)
    if body is None:
        return None
    numbers = _NUMBER_RE.findall(body)
    return float(numbers[-1]) if numbers else 0.0


def _minihead_vector(minihead: str, name: str) -> np.ndarray | None:
    body = _minihead_body(minihead, "ParamArray", name)
    if body is None:
        return None
    values: list[float] = []
    position = body.find("{")
    while position != -1:
        element = _braced(body, position)
        if element is None:
            return None
        numbers = _NUMBER_RE.findall(element[0])
        values.append(float(numbers[0]) if numbers else 0.0)
        position = body.find("{", element[1])
    return np.asarray(values, dtype=float) if len(values) == 3 else None


class _Frame:
    """A source image with its metadata decoded once."""

    def __init__(self, image: Any, engine: Any, mrd_mod: Any):
        self.image = image
        self.head = image.getHead()
        self.meta = engine._meta_from_image(image, mrd_mod)
        self.minihead = _minihead(self.meta)
        self.series_uid = engine._source_series_uid(image, mrd_mod)

    def counter(self, name: str) -> int:
        return int(getattr(self.head, name, 0))

    @property
    def series_key(self) -> tuple[int, str, int]:
        return (
            self.counter("measurement_uid"),
            self.series_uid,
            self.counter("image_series_index"),
        )

    def tokens(self) -> set[str]:
        """Image type values, plus map names from the series description."""
        found: set[str] = set()
        texts = [
            value
            for key in (
                "ImageType",
                "DicomImageType",
                "ImageTypeValue3",
                "ImageTypeValue4",
            )
            for value in _values(self.meta, key)
        ]
        texts.append(_minihead_text(self.minihead, "ImageType"))
        for text in texts:
            found.update(part.upper() for part in re.split(r"[\\/\s,]+", text) if part)
        named = DERIVED_TOKENS | TRACE_TOKENS
        description = _text(self.meta, "SeriesDescription").upper()
        # "FA" alone is too common in protocol names (flip angle, "fa15").
        found.update(set(re.split(r"[^A-Z0-9]+", description)) & (named - {"FA"}))
        return found

    def is_phase(self) -> bool:
        component = (
            _text(self.meta, "ComplexImageComponent")
            or _minihead_text(self.minihead, "ComplexImageComponent")
        ).upper()
        if component:
            return component in {"PHASE", "P"}
        return bool(self.tokens() & {"P", "PHASE"})

    def bvalue(self) -> float | None:
        for key in BVALUE_KEYS:
            value = _number(self.meta, key)
            if value is not None:
                return value
        return _minihead_number(self.minihead, "B_value")

    def direction_lps(self) -> np.ndarray | None:
        frame = _text(self.meta, "DiffusionGradientFrame").lower()
        if frame not in ("", "lps"):
            raise ValueError(
                f"Unsupported DiffusionGradientFrame {frame!r}; expected patient LPS"
            )
        for key in ("DiffusionGradientDirection", "DiffusionGradientOrientation"):
            vector = _vector(self.meta, key)
            if vector is not None:
                return vector
        return _minihead_vector(self.minihead, "DiffusionGradientDirection")


# ---------------------------------------------------------------------------
# MRD XML header
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _XmlInfo:
    dimension: str | None = None
    table: tuple[tuple[float, tuple[float, float, float] | None], ...] = ()
    multiband: int | None = None
    echo_time_ms: float | None = None
    repetition_time_ms: float | None = None


def _parse_xml(metadata: Any) -> _XmlInfo:
    """Read the MRD diffusion table and timing from a header object or XML text."""
    if metadata is None:
        return _XmlInfo()
    text = metadata
    if hasattr(metadata, "toXML"):
        try:
            text = metadata.toXML()
        except Exception:
            logging.warning("Could not serialize the MRD XML header")
            return _XmlInfo()
    if isinstance(text, bytes):
        text = text.decode("utf-8", errors="replace")
    if not isinstance(text, str) or "<" not in text:
        return _XmlInfo()
    try:
        root = ET.fromstring(text)
    except (ET.ParseError, ValueError):
        logging.warning("Could not parse the MRD XML header")
        return _XmlInfo()

    def local(element: Any) -> str:
        return element.tag.rsplit("}", 1)[-1]

    def number(element: Any) -> float | None:
        try:
            value = float((element.text or "").strip())
        except ValueError:
            return None
        return value if np.isfinite(value) else None

    dimension: str | None = None
    table: list[tuple[float, tuple[float, float, float] | None]] = []
    first: dict[str, float] = {}
    for element in root.iter():
        name = local(element)
        if name == "diffusionDimension":
            dimension = (element.text or "").strip().lower() or None
        elif name in ("TE", "TR", "multiband_factor"):
            value = number(element)
            if value is not None and value > 0:
                first.setdefault(name, value)
        elif name == "diffusion":
            fields = {local(child): child for child in element}
            bvalue = number(fields["bvalue"]) if "bvalue" in fields else None
            if bvalue is None:
                continue
            axes = {
                local(child): number(child)
                for child in fields.get("gradientDirection", ())
            }
            # MRD rl/ap/fh increase toward patient left, posterior and head: LPS.
            vector = (axes.get("rl"), axes.get("ap"), axes.get("fh"))
            table.append((bvalue, vector if None not in vector else None))
    multiband = first.get("multiband_factor")
    return _XmlInfo(
        dimension=dimension,
        table=tuple(table),
        multiband=int(multiband) if multiband else None,
        echo_time_ms=first.get("TE"),
        repetition_time_ms=first.get("TR"),
    )


# ---------------------------------------------------------------------------
# Series selection and volume grouping
# ---------------------------------------------------------------------------


def _select_series(frames: list[_Frame]) -> list[_Frame]:
    """Keep the one acquired magnitude diffusion series of a transaction."""
    groups: dict[tuple[int, str, int], list[_Frame]] = {}
    for frame in frames:
        groups.setdefault(frame.series_key, []).append(frame)

    kept: dict[tuple[int, str, int], list[_Frame]] = {}
    traces: dict[tuple[int, str, int], list[_Frame]] = {}
    for key, members in groups.items():
        tokens = members[0].tokens()
        if members[0].is_phase():
            logging.info("Skipping phase series %s (%d images)", key, len(members))
        elif tokens & DERIVED_TOKENS:
            logging.info(
                "Skipping derived %s series %s (%d images)",
                "/".join(sorted(tokens & DERIVED_TOKENS)),
                key,
                len(members),
            )
        elif tokens & TRACE_TOKENS:
            traces[key] = members
        else:
            kept[key] = members
    # Trace-weighted images are the input only when no directional series came.
    selected = kept or traces
    if not selected:
        raise ValueError("No magnitude diffusion series was received")
    if len(selected) > 1:
        raise ValueError(
            "Expected one diffusion series per transaction, received "
            f"{len(selected)}: {sorted(selected)}"
        )
    return next(iter(selected.values()))


def _volume_order(frame: _Frame) -> tuple[int, ...]:
    return (
        *(frame.counter(name) for name in VOLUME_COUNTERS),
        frame.counter("acquisition_time_stamp"),
        frame.counter("image_index"),
    )


def _explicit_volume_indices(frames: list[_Frame]) -> list[int] | None:
    for key in VOLUME_INDEX_KEYS:
        values = [_number(frame.meta, key) for frame in frames]
        if all(value is not None for value in values):
            return [int(round(float(value))) for value in values if value is not None]
    return None


def split_volumes(
    frames: list[_Frame], engine: Any, mrd_mod: Any
) -> list[list[_Frame]]:
    """Group images into diffusion volumes without relying on arrival order.

    Images are stacked per slice position and ordered by the MRD counters, then
    acquisition time and image index. The n-th image of every stack belongs to
    volume n, which works whichever counter the sequence uses for directions.
    """
    explicit = _explicit_volume_indices(frames)
    if explicit is not None:
        by_index: dict[int, list[_Frame]] = {}
        for index, frame in zip(explicit, frames):
            by_index.setdefault(index, []).append(frame)
        volumes = [by_index[index] for index in sorted(by_index)]
        sizes = sorted({len(volume) for volume in volumes})
        if len(sizes) > 1:
            raise ValueError(f"Diffusion volumes have differing slice counts: {sizes}")
        return volumes

    _, _, slice_dir = engine._image_directions(frames[0].image, mrd_mod)
    located = sorted(
        (
            (float(np.dot(np.asarray(f.head.position, dtype=float), slice_dir)), f)
            for f in frames
        ),
        key=lambda item: item[0],
    )
    stacks: list[list[_Frame]] = []
    previous: float | None = None
    for location, frame in located:
        if previous is None or location - previous > SLICE_POSITION_TOLERANCE_MM:
            stacks.append([])
        stacks[-1].append(frame)
        previous = location
    counts = sorted({len(stack) for stack in stacks})
    if len(counts) > 1:
        raise ValueError(
            f"Incomplete diffusion series: {len(stacks)} slice positions hold between "
            f"{counts[0]} and {counts[-1]} images"
        )
    for stack in stacks:
        stack.sort(key=_volume_order)
    return [list(volume) for volume in zip(*stacks)]


def _volume_bvalue(
    frames: list[_Frame], index: int, total: int, xml: _XmlInfo
) -> tuple[float, tuple[float, float, float] | None]:
    """The b-value every slice of a volume agrees on, and its direction in the header.

    The direction is None when the images carry the b-value themselves.
    """
    bvalues = [frame.bvalue() for frame in frames]
    vector = None
    if any(value is None for value in bvalues):
        if any(value is not None for value in bvalues):
            raise ValueError(
                f"Diffusion volume {index} has a b-value on only some slices"
            )
        row = index
        if xml.dimension in VOLUME_COUNTERS:
            row = frames[0].counter(xml.dimension)
        elif len(xml.table) != total:
            row = -1
        if not 0 <= row < len(xml.table):
            raise ValueError(
                f"Diffusion volume {index} has no b-value in its MRD metadata, "
                "IceMiniHead or the MRD XML header"
            )
        value, vector = xml.table[row]
        bvalues = [value]
    bvalue = float(bvalues[0])  # type: ignore[arg-type]
    if bvalue < 0 or any(
        abs(float(b) - bvalue) > BVALUE_TOLERANCE
        for b in bvalues  # type: ignore[arg-type]
    ):
        raise ValueError(
            f"Diffusion volume {index} has invalid or conflicting b-values: "
            f"{sorted({float(b) for b in bvalues})}"  # type: ignore[arg-type]
        )
    return bvalue, vector


def _volume_gradient(
    frames: list[_Frame], index: int, total: int, xml: _XmlInfo
) -> tuple[float, np.ndarray | None]:
    """The (b-value, unit LPS direction or None) every slice of a volume agrees on."""
    bvalue, vector = _volume_bvalue(frames, index, total, xml)
    directions: list[np.ndarray | None]
    if frames[0].bvalue() is not None:
        directions = [frame.direction_lps() for frame in frames]
    else:
        directions = [None if vector is None else np.asarray(vector, dtype=float)]
    units = [
        _unit_rows(vector[np.newaxis])[0]
        for vector in directions
        if vector is not None and float(np.linalg.norm(vector)) > 1e-6
    ]
    if not units:
        return bvalue, None
    if len(units) != len(directions) or np.any(
        _axis_angles_deg(units, [units[0]] * len(units)) > DIRECTION_TOLERANCE_DEG
    ):
        raise ValueError(
            f"Diffusion volume {index} has conflicting gradient directions across slices"
        )
    return bvalue, units[0]


# ---------------------------------------------------------------------------
# Acquisition sidecar
# ---------------------------------------------------------------------------


def phase_encoding(frame: _Frame) -> tuple[str | None, bool | None]:
    """In-plane phase-encoding axis (``i`` rows, ``j`` columns) and Siemens polarity.

    Each is None when the image does not carry it.
    """
    axis = (
        _text(frame.meta, "InPlanePhaseEncodingDirectionDICOM")
        or _text(frame.meta, "InPlanePhaseEncodingDirection")
        or _minihead_text(frame.minihead, "InPlanePhaseEncodingDirection")
    ).upper()
    positive = _number(frame.meta, "PhaseEncodingDirectionPositive")
    if positive is None:
        positive = _minihead_number(frame.minihead, "PhaseEncodingDirectionPositive")
    return (
        {"COL": "j", "COLUMN": "j", "ROW": "i"}.get(axis),
        positive == 1.0 if positive in (0.0, 1.0) else None,
    )


def _phase_encoding_direction(frame: _Frame) -> str | None:
    """BIDS PhaseEncodingDirection along the axes of the NIfTI that is written.

    The adapter keeps MRD row order (NIfTI y runs along +phase_dir), so a positive
    Siemens polarity is ``i``/``j``. dcm2niix flips rows and reports ``j-`` for the
    same acquisition.
    """
    letter, positive = phase_encoding(frame)
    if letter is None or positive is None:
        return None
    return letter if positive else f"{letter}-"


def readout_time(frame: _Frame, steps: int) -> float | None:
    """Total readout time in s, from the images' own value or their echo spacing."""

    def number(name: str) -> float | None:
        value = _number(frame.meta, name)
        if value is None:
            value = _minihead_number(frame.minihead, name)
        return value if value is not None and value > 0 else None

    readout = number("TotalReadoutTime")
    if readout is not None or steps < 2:
        return readout
    spacing = number("EffectiveEchoSpacing")
    bandwidth = number("BandwidthPerPixelPhaseEncode")
    if spacing is None and bandwidth is not None:
        spacing = 1.0 / (bandwidth * steps)
    return None if spacing is None else spacing * (steps - 1)


def first_b0(
    images: list[Any], xml: _XmlInfo, *, engine: Any, mrd_mod: Any
) -> list[Any]:
    """The first volume with b <= B0_MAX of the one magnitude series in ``images``.

    Without any b-value the scan is not a diffusion scan, and its first volume is used.
    """
    frames = _select_series([_Frame(image, engine, mrd_mod) for image in images])
    volumes = split_volumes(frames, engine, mrd_mod)
    if xml.table or any(frame.bvalue() is not None for frame in frames):
        for index, members in enumerate(volumes):
            if _volume_bvalue(members, index, len(volumes), xml)[0] <= B0_MAX:
                return [frame.image for frame in members]
        raise ValueError(f"None of the {len(volumes)} diffusion volumes has b=0")
    return [frame.image for frame in volumes[0]]


def build_sidecar(
    frame: _Frame, shape_xyz: tuple[int, ...], xml: _XmlInfo
) -> dict[str, Any]:
    """Acquisition JSON from the metadata present; unknown values are left out."""
    sidecar: dict[str, Any] = {"Modality": "MR"}

    def number(name: str) -> float | None:
        value = _number(frame.meta, name)
        if value is None:
            value = _minihead_number(frame.minihead, name)
        return value if value is not None and value > 0 else None

    direction = _phase_encoding_direction(frame)
    if direction is not None:
        sidecar["PhaseEncodingDirection"] = direction
        steps = shape_xyz["ij".index(direction[0])]
        readout = number("TotalReadoutTime")
        spacing = number("EffectiveEchoSpacing")
        bandwidth = number("BandwidthPerPixelPhaseEncode")
        if spacing is None and bandwidth is not None:
            spacing = 1.0 / (bandwidth * steps)
        if readout is None and spacing is not None and steps > 1:
            readout = spacing * (steps - 1)
        if spacing is not None:
            sidecar["EffectiveEchoSpacing"] = spacing
        if readout is not None:
            sidecar["TotalReadoutTime"] = readout

    multiband = number("MultibandAccelerationFactor") or xml.multiband
    if multiband and float(multiband).is_integer():
        sidecar["MultibandAccelerationFactor"] = int(multiband)
    if xml.echo_time_ms:
        sidecar["EchoTime"] = xml.echo_time_ms / 1000.0
    if xml.repetition_time_ms:
        sidecar["RepetitionTime"] = xml.repetition_time_ms / 1000.0
    return sidecar


# ---------------------------------------------------------------------------
# Assembly
# ---------------------------------------------------------------------------


def assemble_dwi_series(
    images: list[Any],
    metadata: Any,
    *,
    engine: Any,
    min_slices: int = 2,
    min_volumes: int = 2,
    require_directions: bool = True,
    allow_explicit_3d: bool = True,
    mrd_mod: Any = None,
) -> DwiSeries:
    """Build one ordered, geometry-checked 4D diffusion series from MRD images."""
    mrd_mod = mrd_mod or engine.ismrmrd
    if not images:
        raise ValueError("No MRD images supplied")
    frames = _select_series([_Frame(image, engine, mrd_mod) for image in images])
    engine._validate_uniform_group_metadata([f.image for f in frames], mrd_mod)
    intercept = _number(frames[0].meta, "RescaleIntercept")
    if intercept:
        raise ValueError(
            "Diffusion models need intensities proportional to the MR signal, but "
            f"the series declares RescaleIntercept={intercept:g}"
        )

    grouped = split_volumes(frames, engine, mrd_mod)
    if len(grouped) < min_volumes:
        raise ValueError(
            f"Expected at least {min_volumes} diffusion volumes, received {len(grouped)}"
        )

    xml = _parse_xml(metadata)
    volumes: list[Any] = []
    bvals: list[float] = []
    directions: list[np.ndarray | None] = []
    for index, members in enumerate(grouped):
        volume = engine.mrd_images_to_volume(
            [frame.image for frame in members],
            min_slices=min_slices,
            allow_explicit_3d=allow_explicit_3d,
            mrd_mod=mrd_mod,
        )
        if volumes and (
            volume.volume_xyz.shape != volumes[0].volume_xyz.shape
            or not np.allclose(volume.affine, volumes[0].affine, atol=1e-2)
        ):
            raise ValueError(
                f"Diffusion volume {index} does not lie on the grid of volume 0"
            )
        bvalue, direction = _volume_gradient(members, index, len(grouped), xml)
        volumes.append(volume)
        bvals.append(bvalue)
        directions.append(direction)

    missing = [
        index
        for index, (bvalue, direction) in enumerate(zip(bvals, directions))
        if bvalue > B0_MAX and direction is None
    ]
    if missing and require_directions:
        raise ValueError(
            f"{len(missing)} diffusion-weighted volumes have no gradient direction "
            f"(first: volume {missing[0]}, b={bvals[missing[0]]:g} s/mm2)"
        )
    if max(bvals) <= B0_MAX:
        raise ValueError("The series has no diffusion-weighted volume (all b <= 50)")

    table = np.asarray(bvals, dtype=float)
    return DwiSeries(
        volumes=tuple(volumes),
        reference=volumes[int(np.argmin(table))],
        bvals=table,
        bvecs_lps=np.asarray(
            [np.zeros(3) if vector is None else vector for vector in directions]
        ),
        has_directions=not missing,
        sidecar=build_sidecar(grouped[0][0], volumes[0].volume_xyz.shape, xml),
    )


def raw_original_view(images: list[Any]) -> Any:
    """Source images in stream order, for returning originals after a failed assembly."""
    return SimpleNamespace(sources=list(images))


# ---------------------------------------------------------------------------
# CLI files
# ---------------------------------------------------------------------------


def _as_stored_integers(data: np.ndarray) -> np.ndarray:
    """Return 16-bit integers when every value is one, else the data unchanged.

    MR magnitudes are 16-bit integers, and dcm2niix writes them as such. Some
    tools treat floating-point input differently: NiFreeze's estimator, which hmc
    ports, replaces float volumes in place with a map clipped to 0-255.
    """
    low, high = float(data.min()), float(data.max())
    for dtype in (np.uint16, np.int16):
        limits = np.iinfo(dtype)
        if limits.min <= low and high <= limits.max:
            stored = data.astype(dtype)
            return stored if np.array_equal(stored, data) else data
    return data


def write_inputs(
    series: DwiSeries,
    input_dir: Path,
    descriptor: dict[str, Any],
    image_role: str,
    nib: Any,
) -> dict[str, str]:
    """Write NIfTI, bval, bvec and JSON; return paths by descriptor input role."""
    roles = {entry["role"] for entry in descriptor["inputs"]}
    paths = {image_role: input_dir / "input.nii.gz"}
    data = _as_stored_integers(
        np.stack([volume.volume_xyz for volume in series.volumes], axis=3)
    )
    nifti = nib.Nifti1Image(data, series.affine)
    nifti.header.set_xyzt_units(xyz="mm", t="sec")
    if series.sidecar.get("RepetitionTime"):
        zooms = nifti.header.get_zooms()[:3]
        nifti.header.set_zooms((*zooms, series.sidecar["RepetitionTime"]))
    nifti.set_qform(series.affine, code=1)
    nifti.set_sform(series.affine, code=1)
    nib.save(nifti, str(paths[image_role]))

    if "bval" in roles:
        paths["bval"] = input_dir / "input.bval"
        paths["bval"].write_text(
            " ".join(f"{value:.10g}" for value in series.bvals) + "\n", encoding="utf-8"
        )
    if "bvec" in roles and series.has_directions:
        rows = lps_to_fsl_bvecs(series.bvecs_lps, series.affine).T
        paths["bvec"] = input_dir / "input.bvec"
        paths["bvec"].write_text(
            "".join(" ".join(f"{v:.10f}" for v in row) + "\n" for row in rows),
            encoding="utf-8",
        )
    if "sidecar" in roles:
        paths["sidecar"] = input_dir / "input.json"
        paths["sidecar"].write_text(
            json.dumps(series.sidecar, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
    return {role: str(path) for role, path in paths.items()}


def _read_table(path: Path) -> np.ndarray:
    rows = [line.split() for line in path.read_text(encoding="utf-8").splitlines()]
    try:
        return np.asarray([[float(v) for v in row] for row in rows if row], dtype=float)
    except ValueError as exc:
        raise ValueError(f"Malformed gradient table {path.name}") from exc


def read_output_bvecs(
    series: DwiSeries, bvec_path: Path | None, bval_path: Path | None
) -> np.ndarray:
    """LPS directions of a corrected series, from the CLI's own gradient table.

    Motion correction rotates the directions, so the CLI's table replaces the
    acquired one. A CLI that reports no table leaves the directions unchanged.
    """
    count = len(series.bvals)
    if bval_path is not None:
        bvals = _read_table(bval_path).reshape(-1)
        if bvals.shape != (count,) or not np.allclose(
            bvals, series.bvals, atol=BVALUE_TOLERANCE
        ):
            raise ValueError("CLI b-values do not match the input diffusion volumes")
    if bvec_path is None or not series.has_directions:
        return series.bvecs_lps

    table = _read_table(bvec_path)
    if table.shape == (3, count):
        table = table.T
    elif table.shape != (count, 3):
        raise ValueError(
            f"CLI b-vectors have shape {table.shape}, expected (3, {count})"
        )
    weighted = series.bvals > B0_MAX
    norms = np.linalg.norm(table, axis=1)
    if not np.all(np.isfinite(table[weighted])) or np.any(
        np.abs(norms[weighted] - 1.0) > 0.1
    ):
        raise ValueError("CLI b-vectors are not finite unit vectors")
    rotated = fsl_to_lps_bvecs(np.nan_to_num(table), series.affine)
    change = float(
        np.median(_axis_angles_deg(rotated[weighted], series.bvecs_lps[weighted]))
    )
    if change > MAX_MEDIAN_ROTATION_DEG:
        raise ValueError(
            f"CLI b-vectors differ from the acquired directions by {change:.1f} degrees "
            "(median), which is not a plausible head rotation"
        )
    return rotated


# ---------------------------------------------------------------------------
# MRD output
# ---------------------------------------------------------------------------


def _edit_meta(image: Any, engine: Any, mrd_mod: Any, updates: dict[str, Any]) -> None:
    meta = engine._meta_from_image(image, mrd_mod)
    for key in [key for key in meta.keys() if key in DIFFUSION_META_KEYS]:
        del meta[key]
    for key, value in updates.items():
        meta[key] = value
    image.attribute_string = meta.serialize()


def finish_map_series(images: list[Any], *, engine: Any, mrd_mod: Any = None) -> None:
    """Remove the reference volume's diffusion identity from a derived 3D map."""
    mrd_mod = mrd_mod or engine.ismrmrd
    for image in images:
        header = image.getHead()
        for name in VOLUME_COUNTERS:
            setattr(header, name, 0)
        image.setHead(header)
        _edit_meta(image, engine, mrd_mod, {})


def build_dwi_series(
    data_xyzt: np.ndarray,
    series: DwiSeries,
    bvecs_lps: np.ndarray,
    *,
    engine: Any,
    series_index: int,
    suffix: str,
    product: str,
    software_tag: str,
    comment: str,
    processing: dict[str, str],
    require_nonzero_voxels: bool = False,
    mrd_mod: Any = None,
) -> list[Any]:
    """Pack a corrected 4D series onto its source slices, volume by volume."""
    mrd_mod = mrd_mod or engine.ismrmrd
    if data_xyzt.shape != series.shape:
        raise ValueError(
            f"Output grid {data_xyzt.shape} does not match source grid {series.shape}"
        )
    series_uid = engine.openrecon_metadata.new_uid()
    description = engine._derived_description(
        series.volumes[0].sources[0], suffix, mrd_mod, software_tag
    )
    source_dtype = np.asarray(series.volumes[0].sources[0].data).dtype
    outputs: list[Any] = []
    clamped = 0
    for index, volume in enumerate(series.volumes):
        values = np.asarray(data_xyzt[..., index], dtype=np.float64)
        # Interpolation and regression can undershoot; magnitudes stay >= 0.
        negative = values < 0
        clamped += int(np.count_nonzero(negative))
        cast, _ = engine._cast_for_delivery(
            np.where(negative, 0.0, values), DELIVERY, source_dtype
        )
        if require_nonzero_voxels and not np.any(cast):
            raise ValueError(f"Output {product} volume {index} is all zeros")
        updates: dict[str, Any] = {
            "OpenReconVolumeIndex": index,
            "DiffusionBValue": f"{series.bvals[index]:.10g}",
            "BValue": f"{series.bvals[index]:.10g}",
        }
        if np.any(bvecs_lps[index]):
            updates["DiffusionGradientFrame"] = "lps"
            updates["DiffusionGradientDirection"] = [
                f"{component:.8f}" for component in bvecs_lps[index]
            ]
        for slice_index, source in enumerate(volume.sources):
            if volume.is_explicit_3d:
                pixels = np.ascontiguousarray(cast.transpose((2, 1, 0)))[np.newaxis]
            else:
                pixels = np.ascontiguousarray(cast[:, :, slice_index].T)
                pixels = pixels[np.newaxis, np.newaxis]
            image = mrd_mod.Image.from_array(pixels, transpose=False)
            engine._stamp_mrd_image(
                image,
                source,
                series_index=series_index,
                image_index=len(outputs),
                series_uid=series_uid,
                description=description,
                software_tag=software_tag,
                product=product,
                comment=comment,
                display_max=None,
                processing=processing,
                mrd_mod=mrd_mod,
            )
            _edit_meta(image, engine, mrd_mod, updates)
            outputs.append(image)
    if clamped:
        logging.info(
            "Output %s: clamped %d negative voxels to 0 (%.3f%%)",
            product,
            clamped,
            100.0 * clamped / data_xyzt.size,
        )
    return outputs


def summary(series: DwiSeries) -> dict[str, Any]:
    """Acquisition facts for the log and the output provenance (no identifiers)."""
    shells: dict[str, int] = {}
    for value in series.bvals:
        shell = f"{0 if value <= B0_MAX else int(round(value / 50.0) * 50)}"
        shells[shell] = shells.get(shell, 0) + 1
    return {
        "volumes": len(series.volumes),
        "shells": dict(sorted(shells.items(), key=lambda item: int(item[0]))),
        "gradient_directions": series.has_directions,
        "phase_encoding_direction": series.sidecar.get("PhaseEncodingDirection"),
        "total_readout_time": series.sidecar.get("TotalReadoutTime"),
        "multiband": series.sidecar.get("MultibandAccelerationFactor"),
    }
