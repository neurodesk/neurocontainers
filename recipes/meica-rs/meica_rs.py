"""OpenRecon image-to-image adapter for meica-rs, the Rust port of tedana ME-ICA.

The adapter writes reconstructed multi-echo magnitude MRD images as one 4D NIfTI
file per echo, runs `meica`, and returns the denoised BOLD series, with optional
optimally combined series, maps and component weights, as 12-bit MRD images.
"""

from __future__ import annotations

import base64
import copy
import csv
from dataclasses import asdict, dataclass
from functools import cached_property
import json
import logging
import math
import os
from pathlib import Path
import re
import subprocess
import tempfile
import uuid

import ismrmrd
import nibabel as nib
from nibabel.orientations import apply_orientation, inv_ornt_aff, io_orientation
from nibabel.processing import resample_from_to
import numpy as np
from scipy import ndimage
from skimage.filters import threshold_triangle

from openrecon_metadata import new_uid, processing_metadata, stamp_derived

try:
    import constants
except ImportError:
    class constants:
        MRD_LOGGING_ERROR = 3


SOFTWARE = "ME-ICA RS"
DEFAULT_BINARY = "/opt/meica-rs/bin/meica"
OPENRECON_WORK_ROOT = Path("/tmp/share/meica_rs_openrecon")
OUTPUT_SERIES_START = 300
# Separates this adapter's original-image UIDs from those of recipes/meica, so
# both containers can process one scan.
UID_NAMESPACE = "meica-rs-openrecon"

STORED_MAX = 4095
SIGNED_ZERO = 2048
PADDING = 0
SIEMENS_TICK_SECONDS = 0.0025
TICKS_PER_DAY = round(86400 / SIEMENS_TICK_SECONDS)
MAX_TR_SECONDS = 60.0
# How far an image EchoTime may be from the header TE it is a rounded copy of.
ECHO_TIME_TOLERANCE_MS = 0.5
# How far the EchoTime of images of one echo may differ.
SAME_ECHO_TIME_MS = 0.1
# How far the geometry of images on one grid may differ.
POSITION_TOLERANCE_MM = 0.1
DIRECTION_TOLERANCE = 1e-3
# image_index in the MRD image header is uint16 and starts at 1.
MAX_SERIES_IMAGES = 65535
MOTION_TREES = ("motion_aroma", "motion_f")

# Parameter id: (default, allowed values). Mirrors OpenReconLabel.json.
PARAMETERS = {
    "config": ("meica_rs", ("meica_rs",)),
    "sendoriginal": (True, bool),
    "moco": (True, bool),
    "tree": ("tedana_orig", ("tedana_orig", "meica", "minimal", *MOTION_TREES)),
    "tedpca": ("aic", ("aic", "kic", "mdl")),
    "dummyscans": (0, range(0, 10000)),
    "seed": (42, range(0, 2**31)),
    "maxit": (500, range(1, 5001)),
    "maxrestart": (10, range(0, 101)),
    "nthreads": (0, range(0, 65)),
    "sendoptcom": (False, bool),
    "sendmaps": (
        "t2star",
        ("none", "t2star", "s0", "mask", "t2star_s0", "t2star_mask", "s0_mask", "all"),
    ),
    "sendcomponents": ("none", ("none", "accepted", "all")),
    "maskmode": ("auto", ("auto", "phantom")),
}
MAPS = ("t2star", "s0", "mask")

# Multi-frame parent references that tie an image to its source DICOM object.
SOURCE_PARENT_REFERENCE_META_KEYS = {
    "DicomEngineDimString",
    "MFInstanceNumber",
    "MultiFrameSOPInstanceUID",
    "PSMultiFrameSOPInstanceUID",
    "PSSeriesInstanceUID",
}
SOURCE_PARENT_REFERENCE_META_PREFIXES = (
    "ReferencedGSPS",
    "ReferencedImageSequence",
)
# Source values that do not describe a derived image.
SOURCE_ONLY_META_KEYS = (
    "EchoIndex",
    "EchoNo",
    "EchoNumber",
    "EchoTime",
    "TE",
    "IceMiniHead",
    "SOPInstanceUID",
    "SeriesInstanceUID",
    "PixelPaddingRangeLimit",
    "PixelPaddingValue",
    "RescaleIntercept",
    "RescaleSlope",
    "RescaleType",
    "VOILUTFunction",
    "WindowCenter",
    "WindowWidth",
)


@dataclass(frozen=True)
class Settings:
    config: str
    sendoriginal: bool
    moco: bool
    tree: str
    tedpca: str
    dummyscans: int
    seed: int
    maxit: int
    maxrestart: int
    nthreads: int
    sendoptcom: bool
    sendmaps: str
    sendcomponents: str
    maskmode: str

    @property
    def maps(self) -> tuple[str, ...]:
        if self.sendmaps == "all":
            return MAPS
        return tuple(name for name in MAPS if name in self.sendmaps.split("_"))


class Frame:
    """One received MRD image with its header and metadata parsed once."""

    def __init__(self, image: ismrmrd.Image):
        self.image = image
        self.head = image.getHead()
        try:
            self.meta = ismrmrd.Meta.deserialize(image.attribute_string or "")
        except Exception:
            self.meta = ismrmrd.Meta()

    @cached_property
    def minihead(self) -> str:
        return _decode_minihead(self.meta)

    @cached_property
    def axes(self) -> np.ndarray:
        """LPS unit vectors along increasing pixel column, row and slice, as columns."""
        return _pixel_axes(self.head, self.meta)

    @property
    def is_packed(self) -> bool:
        return self.head.matrix_size[2] > 1

    def __str__(self) -> str:
        head = self.head
        return (
            f"image {head.image_index} (contrast {head.contrast}, "
            f"repetition {head.repetition}, slice {head.slice})"
        )


@dataclass(frozen=True)
class Inputs:
    """The echoes on disk and the source images that define the output geometry."""

    datasets: list[Path]
    echo_times_ms: list[float]
    tr_seconds: float | None
    tr_source: str
    mask: Path | None
    # Echo 1's images for each time point, in physical slice order.
    sources: list[list[Frame]]
    shape: tuple[int, int, int]
    affine: np.ndarray

    @property
    def timepoints(self) -> int:
        return len(self.sources)


@dataclass(frozen=True)
class Product:
    token: str
    description: str
    units: str
    interpolation_order: int = 1


PRODUCTS = {
    "bold": Product("OR_MEICARS_BOLD", "MEICARS denoised BOLD", "a.u."),
    "optcom": Product("OR_MEICARS_OPTCM", "MEICARS optcom BOLD", "a.u."),
    "t2star": Product("OR_MEICARS_T2S", "MEICARS T2* map", "ms"),
    "s0": Product("OR_MEICARS_S0", "MEICARS S0 map", "a.u."),
    "mask": Product(
        "OR_MEICARS_MASK", "MEICARS good echo count", "echoes", interpolation_order=0
    ),
    "accepted": Product(
        "OR_MEICARS_ACC", "MEICARS ICA accepted", "standardized regression weight"
    ),
    "components": Product(
        "OR_MEICARS_ICA", "MEICARS ICA all", "standardized regression weight"
    ),
}


@dataclass(frozen=True)
class Encoding:
    """How physical values map to 12-bit pixels: value = pixel * slope + intercept."""

    slope: float
    window: tuple[float, float]
    signed: bool = False
    maximum: int = STORED_MAX

    @property
    def intercept(self) -> float:
        return -SIGNED_ZERO * self.slope if self.signed else 0.0

    def encode(self, values: np.ndarray) -> tuple[np.ndarray, int]:
        """Return the pixels and how many values were outside the pixel range."""
        stored = np.rint(np.nan_to_num(values, posinf=0.0, neginf=0.0) / self.slope)
        if self.signed:
            stored += SIGNED_ZERO
        minimum = PADDING + 1 if self.signed else 0
        clipped = int(np.count_nonzero((stored < minimum) | (stored > self.maximum)))
        return np.clip(stored, minimum, self.maximum).astype(np.uint16), clipped


@dataclass(frozen=True)
class Output:
    """One derived series before it is converted to MRD images."""

    product: Product
    data: np.ndarray  # x, y, z, volume
    encoding: Encoding
    # Source time point whose images supply each volume's header and metadata.
    source_times: list[int]
    volume_meta: list[dict[str, str]]


def process(connection, config, metadata):
    """Run ME-ICA RS for all reconstructed magnitude images in one MRD stream."""
    logging.info("ME-ICA RS OpenRecon config: %s", config)
    try:
        frames = []
        for item in connection:
            if item is None:
                break
            if isinstance(item, ismrmrd.Image):
                frames.append(Frame(item))
            else:
                logging.info("Ignoring unsupported MRD message %s", type(item).__name__)

        parameters = _config_parameters(config)
        # Originals go out before anything that can fail, including validation.
        if frames and _wants_originals(parameters):
            # Images without source UIDs need new ones that no other scan can share.
            measurement_id = uuid.uuid4().hex
            connection.send_image([
                _original_passthrough(frame, metadata, measurement_id, number)
                for number, frame in enumerate(frames)
            ])
        settings = _settings(parameters)
        OPENRECON_WORK_ROOT.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix="run_", dir=str(OPENRECON_WORK_ROOT)
        ) as work_name:
            work_dir = Path(work_name)
            inputs = write_inputs(frames, metadata, work_dir / "input", settings)
            output_dir = _run_meica(inputs, work_dir, settings)
            series = _derived_series(output_dir, inputs, settings, frames)
        for images in series:
            connection.send_image(images)
    except Exception as error:
        logging.exception("ME-ICA RS OpenRecon processing failed")
        connection.send_logging(
            constants.MRD_LOGGING_ERROR, f"ME-ICA RS failed: {error}"
        )
    finally:
        connection.send_close()


# --- Parameters ---


def _config_parameters(config) -> dict:
    if isinstance(config, str):
        try:
            config = json.loads(config)
        except json.JSONDecodeError:
            return {}
    if not isinstance(config, dict):
        return {}
    parameters = config.get("parameters", config)
    return parameters if isinstance(parameters, dict) else {}


def _wants_originals(parameters: dict) -> bool:
    try:
        return _parameter(parameters, "sendoriginal")
    except ValueError:
        return True  # _settings reports the invalid value after the originals are sent.


def _settings(parameters: dict) -> Settings:
    unknown = sorted(set(parameters) - set(PARAMETERS))
    if unknown:
        logging.warning("Ignoring unknown ME-ICA RS parameters: %s", unknown)
    settings = Settings(**{name: _parameter(parameters, name) for name in PARAMETERS})
    if settings.tree in MOTION_TREES and not settings.moco:
        raise ValueError(
            f"tree={settings.tree} requires moco=true: motion correction generates the "
            "fMRIPrep motion confounds this decision tree classifies components with. "
            "Enable moco or select tedana_orig, meica or minimal"
        )
    return settings


def _parameter(parameters: dict, name: str):
    default, allowed = PARAMETERS[name]
    value = parameters.get(name, default)
    text = str(value).strip()
    if allowed is bool:
        if text.lower() in {"1", "true", "yes", "on"}:
            return True
        if text.lower() in {"0", "false", "no", "off"}:
            return False
        raise ValueError(f"{name} must be true or false, not {value!r}")
    if isinstance(allowed, range):
        # Scanners may serialize integers as 42 or 42.0.
        match = re.fullmatch(r"(-?\d+)(?:\.0*)?", text)
        if match and int(match.group(1)) in allowed:
            return int(match.group(1))
        raise ValueError(
            f"{name} must be an integer from {allowed[0]} to {allowed[-1]}, not {value!r}"
        )
    if text not in allowed:
        raise ValueError(f"{name} must be one of {', '.join(allowed)}, not {value!r}")
    return text


# --- MRD images to NIfTI ---


def write_inputs(
    frames: list[Frame], metadata, input_dir: Path, settings: Settings
) -> Inputs:
    """Write one 4D NIfTI file for each echo, in ascending echo time order."""
    input_dir.mkdir(parents=True, exist_ok=True)
    frames = _select_bold_frames(frames)
    if not frames:
        raise ValueError("No reconstructed magnitude fMRI images were received")
    axes = _shared_axes(frames)
    echo_groups = _group_echoes(frames)
    if len(echo_groups) < 3:
        raise ValueError(
            f"At least three echoes are required; detected {len(echo_groups)}"
        )
    echo_groups, echo_times_ms = _order_by_echo_time(echo_groups, metadata)

    echoes = _align_timepoints([_group_timepoints(group, axes) for group in echo_groups])
    shape, affine = _stack_grid(echoes, axes)
    _check_echo_timing(echoes)
    sources = echoes[0]
    if settings.dummyscans >= len(sources):
        raise ValueError(
            f"dummyscans={settings.dummyscans} leaves no volumes of {len(sources)}"
        )
    series_images = shape[2] * (len(sources) - settings.dummyscans)
    if series_images > MAX_SERIES_IMAGES:
        raise ValueError(
            f"A derived series would have {series_images} images "
            f"({shape[2]} slices x {len(sources) - settings.dummyscans} volumes), but the "
            f"uint16 image_index of MRD allows {MAX_SERIES_IMAGES}. Acquire a shorter run"
        )
    tr_seconds, tr_source = _repetition_time(sources, metadata)
    if settings.moco and (tr_seconds is None or tr_seconds > MAX_TR_SECONDS):
        problem = "missing" if tr_seconds is None else f"{tr_seconds:g} s, over 60 s"
        raise ValueError(
            f"moco=true needs the volume repetition time, but it is {problem} "
            f"({tr_source}). Check the acquisition time stamps and the MRD header TR"
        )

    mask = None
    datasets = []
    for number, timepoints in enumerate(echoes, 1):
        data = np.empty((*shape, len(timepoints)), dtype=np.float32, order="F")
        for index, slices in enumerate(timepoints):
            data[..., index] = np.concatenate([_frame_volume(f) for f in slices], axis=2)
        path = input_dir / f"echo-{number}_bold.nii"
        _save_nifti(path, data, affine, tr_seconds)
        datasets.append(path)
        if number == 1 and settings.maskmode == "phantom":
            mask = input_dir / "phantom_mask.nii"
            _save_nifti(mask, _phantom_mask(data.mean(axis=3)), affine)

    logging.info(
        "Prepared %d echoes of %s x %d volumes: TE=%s ms, TR=%s s (%s)",
        len(datasets), shape, len(sources), echo_times_ms, tr_seconds, tr_source,
    )
    return Inputs(
        datasets, echo_times_ms, tr_seconds, tr_source, mask, sources, shape, affine
    )


def _save_nifti(path: Path, data: np.ndarray, affine: np.ndarray, tr_seconds=None):
    image = nib.Nifti1Image(data, affine)
    image.set_qform(affine, code=1)
    image.set_sform(affine, code=1)
    image.header.set_xyzt_units("mm", "sec")
    if tr_seconds is not None:
        image.header["pixdim"][4] = tr_seconds
    nib.save(image, str(path))


def _phantom_mask(mean: np.ndarray) -> np.ndarray:
    """Voxels above the background noise, without speckles, gaps and enclosed holes."""
    mean = np.nan_to_num(mean)
    signal = mean > 0
    if not signal.any():
        raise ValueError("maskmode=phantom found no nonzero voxels in echo 1")
    threshold = _background_threshold(mean)
    if threshold is None:
        logging.warning("Phantom mask: no background found, so all nonzero voxels are used")
        foreground = signal
    else:
        foreground = mean > threshold
    labels, _ = ndimage.label(foreground)
    sizes = np.bincount(labels.ravel())
    sizes[0] = 0
    # Speckles are single voxels or tiny next to the phantom's largest part.
    foreground = (sizes >= max(2, 0.001 * sizes.max()))[labels]
    if not foreground.any():
        raise ValueError("maskmode=phantom found only isolated voxels in echo 1")
    # Pad so that closing does not erode foreground at the edge of the image.
    closed = ndimage.binary_closing(np.pad(foreground, 1))[1:-1, 1:-1, 1:-1]
    mask = ndimage.binary_fill_holes(closed | foreground)
    logging.info(
        "Phantom mask: %d of %d voxels (%.1f%%)",
        mask.sum(), mask.size, 100.0 * mask.mean(),
    )
    return mask.astype(np.uint8)


def _background_threshold(mean: np.ndarray) -> float | None:
    """Upper edge of the background intensities, or None if there is no background.

    The triangle method finds the edge of the histogram's highest peak. If the phantom
    fills most of the image, that peak is the phantom, and the threshold would drop its
    dim parts. It is then repeated on the darker voxels until the background is highest.
    """
    found = None
    values = mean.ravel()
    while True:
        threshold = threshold_triangle(values)
        darker = values[values <= threshold]
        if darker.size < 0.01 * mean.size:
            return found
        # The histogram is coarse for a bright phantom, so also clear the noise by 5 SDs.
        median = np.median(darker)
        deviation = 1.4826 * np.median(np.abs(darker - median))
        edge = max(threshold, median + 5 * deviation)
        # A threshold within the phantom, or within the noise, leaves no gap around it.
        above = mean > edge
        if above.any() and (
            np.percentile(mean[above], 5) > 1.2 * np.percentile(mean[~above], 95)
        ):
            found = edge
        if darker.size == values.size or _histogram_peak(values) <= threshold:
            return found
        values = darker


def _histogram_peak(values: np.ndarray) -> float:
    counts, edges = np.histogram(values, bins=256)
    return edges[counts.argmax()]


def _select_bold_frames(frames: list[Frame]) -> list[Frame]:
    """Keep magnitude fMRI images, excluding reference and noise images."""
    selected = []
    excluded = {}
    for frame in frames:
        reason = (
            _scanner_image_role(frame) if _is_magnitude(frame) else "non-magnitude"
        )
        if reason is None:
            selected.append(frame)
        else:
            excluded[reason] = excluded.get(reason, 0) + 1
    logging.info(
        "Selected %d fMRI images; excluded image counts: %s", len(selected), excluded
    )
    return selected


def _is_magnitude(frame: Frame) -> bool:
    return int(frame.head.image_type) in (0, ismrmrd.IMTYPE_MAGNITUDE)


def _scanner_image_role(frame: Frame) -> str | None:
    description = str(_meta_first(frame.meta, "SequenceDescription") or "")
    if "sbref" in description.lower():
        return "reference"
    value4 = frame.meta.get("ImageTypeValue4", [])
    if not isinstance(value4, (list, tuple)):
        value4 = [value4]
    tokens = {
        token.upper()
        for value in value4
        for token in re.split(r"[\s\\,]+", str(value))
    }
    # Siemens keeps CMRR's NOISE marker in its base64 XProtocol minihead.
    if not description:
        if "sbref" in _minihead_value(frame.minihead, "SequenceDescription").lower():
            return "reference"
    tokens.update(_minihead_array(frame.minihead, "ImageTypeValue4"))
    if "SBREF" in tokens:
        return "reference"
    if "NOISE" in tokens:
        return "noise"
    return None


def _group_echoes(frames: list[Frame]) -> list[list[Frame]]:
    """Split frames by the first identity field that distinguishes the echoes."""
    identities = {
        "number": [_echo_number(frame) for frame in frames],
        "contrast": [int(frame.head.contrast) for frame in frames],
        "time": _distinct_echo_times(frames),
        "series": [int(frame.head.image_series_index) for frame in frames],
    }
    for field, keys in identities.items():
        if len(set(keys) - {None}) > 1:
            break
    else:
        raise ValueError(
            "Could not separate the echoes. Preserve EchoNumber, EchoTime, "
            "contrast, or distinct series metadata in the MRD image stream."
        )
    if None in keys:
        raise ValueError(f"Some images are missing the echo {field} that others have")
    groups = {}
    for frame, key in zip(frames, keys):
        groups.setdefault(key, []).append(frame)
    logging.info(
        "Detected echoes by %s: %s",
        field, {key: len(groups[key]) for key in sorted(groups)},
    )
    return [groups[key] for key in sorted(groups)]


def _distinct_echo_times(frames: list[Frame]) -> list[float | None]:
    """Each image's EchoTime in ms, with times that differ only by rounding made equal."""
    times = [_echo_time_ms(frame) for frame in frames]
    known = np.array([time for time in times if time is not None])
    if not known.size:
        return times
    ranks = _ranks(known, SAME_ECHO_TIME_MS)
    first = known[np.unique(ranks, return_index=True)[1]]
    merged = iter(first[ranks].tolist())
    return [None if time is None else next(merged) for time in times]


def _order_by_echo_time(
    groups: list[list[Frame]], metadata
) -> tuple[list[list[Frame]], list[float]]:
    """Return the echoes in ascending echo time order with those times in ms.

    The header supplies echo times only if no image has one. It never replaces image
    echo times that contradict each other.
    """
    header_times = _header_echo_times_ms(metadata)
    image_times = _image_echo_times_ms(groups)
    if image_times:
        # Images can carry rounded times, so prefer the matching header value.
        times = []
        for time in image_times:
            nearest = min(header_times, key=lambda te: abs(te - time), default=None)
            if nearest is None or not abs(nearest - time) <= ECHO_TIME_TOLERANCE_MS:
                logging.warning("No MRD header TE matches image EchoTime %g ms", time)
                nearest = time
            times.append(nearest)
    elif not header_times:
        raise ValueError("Echo times are missing from the images and the MRD header")
    elif len(header_times) != len(groups):
        raise ValueError(
            f"Detected {len(groups)} echoes but the MRD header has "
            f"{len(header_times)} echo times"
        )
    else:
        times = header_times
    times = [round(time, 6) for time in times]
    if not all(math.isfinite(time) and time > 0 for time in times) or len(
        set(times)
    ) != len(times):
        raise ValueError(f"Echo times must be finite, positive and unique: {times} ms")
    order = sorted(range(len(groups)), key=times.__getitem__)
    if order != list(range(len(groups))):
        logging.info("Reordering echoes with TE=%s ms to ascending echo time", times)
    return [groups[index] for index in order], [times[index] for index in order]


def _image_echo_times_ms(groups: list[list[Frame]]) -> list[float]:
    """The image EchoTime of each echo, or an empty list if no image has one."""
    times = [
        [time for frame in group if (time := _echo_time_ms(frame)) is not None]
        for group in groups
    ]
    if not any(times):
        return []
    if not all(times):
        raise ValueError(
            "Echo times are inconsistent: only some echoes have an image EchoTime"
        )
    for number, group in enumerate(times, 1):
        if not np.ptp(group) <= SAME_ECHO_TIME_MS:
            raise ValueError(
                f"Echo times are inconsistent: images of echo {number} have EchoTime "
                f"{', '.join(f'{time:g}' for time in sorted(set(group))[:6])} ms"
            )
    first = [group[0] for group in times]
    if not all(later - earlier > SAME_ECHO_TIME_MS for earlier, later in zip(first, first[1:])):
        raise ValueError(
            "Echo times are inconsistent: image EchoTime must increase with the echo "
            f"number, but is {first} ms"
        )
    return first


def _repetition_time(sources: list[list[Frame]], metadata) -> tuple[float | None, str]:
    """Return the volume TR in seconds and where it came from.

    Time stamps come first because the header TR of a 3D EPI is the excitation
    TR, not the volume TR.
    """
    header_tr = _header_tr_seconds(metadata)
    stamps = np.array(
        [[int(frame.head.acquisition_time_stamp) for frame in slices] for slices in sources],
        dtype=np.int64,
    )
    steps = _ticks_between(stamps[:-1], stamps[1:])
    if steps.size and steps.min() > 0:
        step = float(steps.mean())
        if np.ptp(steps) <= max(4.0, 0.05 * step):
            tr_seconds = round(step * SIEMENS_TICK_SECONDS, 6)
            logging.info(
                "TR %g s from acquisition time stamps (MRD header TR: %s s)",
                tr_seconds, header_tr,
            )
            return tr_seconds, "acquisition time stamps"
    if header_tr is None:
        return None, "no regular acquisition time stamps and no MRD header TR"
    logging.warning(
        "Acquisition time stamps are missing or irregular; using MRD header TR %g s. "
        "For a 3D EPI this can be the excitation TR instead of the volume TR",
        header_tr,
    )
    return header_tr, "MRD header"


def _header_tr_seconds(metadata) -> float | None:
    """ISMRMRD defines sequenceParameters.TR in milliseconds, whatever its size."""
    values = _header_numbers(metadata, "TR")
    if not values or not math.isfinite(values[0]) or values[0] <= 0:
        return None
    return round(values[0] / 1000.0, 9)


def _header_echo_times_ms(metadata) -> list[float]:
    return [
        value * 1000.0 if 0 < value < 1 else value
        for value in _header_numbers(metadata, "TE")
    ]


def _header_numbers(metadata, name: str) -> list[float]:
    values = getattr(getattr(metadata, "sequenceParameters", None), name, None)
    if values is None:
        return []
    if not isinstance(values, (list, tuple)):
        values = [values]
    return [float(value) for value in values]


@dataclass(frozen=True)
class Timepoints:
    """One echo's images by time point, each in physical slice order."""

    slices: list[list[Frame]]
    # The MRD counters of each time point: always the repetition, and others that change.
    identities: list[dict[str, int]]


def _group_timepoints(frames: list[Frame], axes: np.ndarray) -> Timepoints:
    # The slice number is not always the physical order, so slices are identified by
    # their position along the slice axis.
    offsets = np.array([frame.head.position for frame in frames], dtype=float) @ axes[:, 2]
    if not np.isfinite(offsets).all():
        raise ValueError("Some images have no finite slice position")
    ranks = _ranks(offsets, POSITION_TOLERANCE_MM).tolist()
    _check_slice_numbers(frames)

    names = ("repetition", "phase", "set", "average")
    values = np.array([[int(getattr(frame.head, name)) for name in names] for frame in frames])
    changing = np.ptp(values, axis=0) > 0
    ranked = list(zip(ranks, frames))
    if changing.any():
        groups = {}
        for identity, item in zip(map(tuple, values[:, changing].tolist()), ranked):
            groups.setdefault(identity, []).append(item)
        timepoints = [groups[identity] for identity in sorted(groups)]
    else:
        # Without repetition counters, images arrive in time and slice order.
        ranked.sort(key=lambda item: (int(item[1].head.image_index), item[0]))
        slice_count = max(ranks) + 1
        if len(ranked) % slice_count != 0:
            raise ValueError(
                f"Cannot divide {len(ranked)} images into {slice_count}-slice time points"
            )
        timepoints = [
            ranked[start:start + slice_count]
            for start in range(0, len(ranked), slice_count)
        ]

    expected = {rank for rank, _ in timepoints[0]}
    for number, timepoint in enumerate(timepoints, 1):
        actual = {rank for rank, _ in timepoint}
        if len(timepoint) != len(actual):
            raise ValueError(
                f"Time point {number} contains duplicate images; "
                "reference images or multiple source series may share its repetition"
            )
        if actual != expected:
            raise ValueError(
                f"Time point {number} has {len(actual)} slices; "
                f"expected {len(expected)} at matching positions "
                f"({len(expected - actual)} missing, {len(actual - expected)} unexpected)"
            )
        if len(timepoint) > 1 and any(frame.is_packed for _, frame in timepoint):
            raise ValueError("A time point mixes packed volumes and separate slices")
    slices = [
        [frame for _, frame in sorted(timepoint, key=lambda item: item[0])]
        for timepoint in timepoints
    ]
    # A constant repetition still counts, because it can differ between echoes. The other
    # counters can be constant numbers of the echo itself.
    compared = [
        name for name, changes in zip(names, changing) if changes or name == "repetition"
    ]
    return Timepoints(slices, [
        {name: int(getattr(timepoint[0].head, name)) for name in compared}
        for timepoint in slices
    ])


def _ranks(values: np.ndarray, tolerance: float) -> np.ndarray:
    """Rank the values, giving sorted neighbours within the tolerance the same rank."""
    order = np.argsort(values, kind="stable")
    ranks = np.zeros(len(values), dtype=int)
    ranks[order[1:]] = np.cumsum(np.diff(values[order]) > tolerance)
    return ranks


def _check_slice_numbers(frames: list[Frame]) -> None:
    """A number that no image has is a slice missing from every time point."""
    numbers = {int(frame.head.slice) for frame in frames if not frame.is_packed}
    missing = sorted(set(range(max(numbers, default=-1) + 1)) - numbers)
    if missing:
        raise ValueError(f"Slices {missing} are missing at every time point")


def _align_timepoints(echoes: list[Timepoints]) -> list[list[list[Frame]]]:
    """Return each echo's slices after checking that all echoes have the same time points."""
    first = echoes[0]
    for number, echo in enumerate(echoes[1:], 2):
        if len(echo.slices) != len(first.slices):
            raise ValueError(
                "All echoes need the same number of time points; echo 1 has "
                f"{len(first.slices)}, but echo {number} has {len(echo.slices)}"
            )
        for index, (ours, theirs) in enumerate(zip(first.identities, echo.identities), 1):
            if ours != theirs:
                raise ValueError(
                    f"Echoes have different time points: time point {index} has "
                    f"{_format_counters(ours)} in echo 1, but {_format_counters(theirs)} "
                    f"in echo {number}"
                )
    return [echo.slices for echo in echoes]


def _format_counters(identity: dict[str, int]) -> str:
    return ", ".join(f"{name} {value}" for name, value in identity.items())


def _check_echo_timing(echoes: list[list[list[Frame]]]) -> None:
    """Reject an echo acquired at least half a repetition time away from echo 1.

    Repetition counters can be missing or wrong, so equal counters do not prove that
    the echoes of a time point belong together.
    """
    # echo, time point, slice
    stamps = np.array([
        [[int(frame.head.acquisition_time_stamp) for frame in slices] for slices in timepoints]
        for timepoints in echoes
    ], dtype=np.int64)
    present = stamps != 0
    steps = _ticks_between(stamps[0, :-1], stamps[0, 1:])[present[0, :-1] & present[0, 1:]]
    step = float(np.median(steps)) if steps.size else 0.0
    if step <= 0 or not present.any(axis=(1, 2)).all():
        logging.warning("Not all echoes have time stamps, so their alignment is not checked")
        return
    shifts = np.where(present & present[0], _ticks_between(stamps[0], stamps), 0)
    if np.abs(shifts).max() >= step / 2:
        echo, timepoint, slice_index = np.unravel_index(np.abs(shifts).argmax(), shifts.shape)
        raise ValueError(
            f"Echoes have different time points: echo {echo + 1} time point {timepoint + 1} "
            f"was acquired {shifts[echo, timepoint, slice_index] * SIEMENS_TICK_SECONDS:+g} s "
            f"from echo 1, with a repetition time of {step * SIEMENS_TICK_SECONDS:g} s"
        )


def _ticks_between(earlier: np.ndarray, later: np.ndarray) -> np.ndarray:
    """Signed time stamp difference. Stamps count from midnight, where they wrap to zero."""
    half_day = TICKS_PER_DAY // 2
    return (later - earlier + half_day) % TICKS_PER_DAY - half_day


# --- Geometry, in MRD's LPS patient coordinates ---


def _pixel_axes(head, meta) -> np.ndarray:
    """LPS unit vectors along increasing pixel column, row and slice, as columns.

    read_dir, phase_dir and slice_dir are acquisition directions. If the reconstruction
    flipped or rotated the image, its pixel directions are in the metadata instead.
    """
    row, column, normal = (
        _unit_vector(name, meta[name]) if name in meta else None
        for name in ("ImageRowDir", "ImageColumnDir", "ImageSliceDir")
    )
    reoriented = row is not None or column is not None
    if row is None:
        row = _unit_vector("read_dir", head.read_dir)
    if column is None:
        column = _unit_vector("phase_dir", head.phase_dir)
    if normal is None:
        acquired = np.asarray(head.slice_dir, dtype=float)
        if reoriented or not acquired.any():
            normal = np.cross(row, column)  # checked below with the other two
            # Reorienting the pixels in the plane does not reverse the slices.
            if normal @ acquired < 0:
                normal = -normal
        else:
            normal = _unit_vector("slice_dir", acquired)
    axes = np.column_stack((row, column, normal))
    if np.abs(axes.T @ axes - np.eye(3)).max() > DIRECTION_TOLERANCE:
        raise ValueError(
            "The image row, column and slice directions are not perpendicular: "
            f"{np.round(axes.T, 4).tolist()}"
        )
    return axes


def _unit_vector(name: str, value) -> np.ndarray:
    try:
        vector = np.asarray(value, dtype=float)
    except (TypeError, ValueError):
        vector = np.empty(0)
    norm = np.linalg.norm(vector)
    if vector.shape != (3,) or not np.isfinite(norm) or norm < 1e-6:
        raise ValueError(f"{name} is not a direction in space: {np.asarray(value).tolist()}")
    return vector / norm


def _shared_axes(frames: list[Frame]) -> np.ndarray:
    """Return the pixel axes after checking that all images have the same in-plane grid."""
    first = frames[0]
    for frame in frames:
        for name, ours, theirs, tolerance in (
            ("matrix size", frame.head.matrix_size, first.head.matrix_size, 0),
            ("field of view", frame.head.field_of_view, first.head.field_of_view,
             POSITION_TOLERANCE_MM),
            ("row, column and slice directions", frame.axes.T, first.axes.T,
             DIRECTION_TOLERANCE),
        ):
            ours, theirs = np.array(ours, dtype=float), np.array(theirs, dtype=float)
            if not np.abs(ours - theirs).max() <= tolerance:
                raise ValueError(
                    f"All images need the same grid, but the {name} of {frame} is "
                    f"{np.round(ours, 4).tolist()} and of {first} is "
                    f"{np.round(theirs, 4).tolist()}"
                )
    return first.axes


def _stack_grid(
    echoes: list[list[list[Frame]]], axes: np.ndarray
) -> tuple[tuple[int, int, int], np.ndarray]:
    """Return the shape and NIfTI affine that every volume of every echo shares."""
    counts = [len(timepoints[0]) for timepoints in echoes]
    if len(set(counts)) > 1:
        raise ValueError(f"All echoes need the same number of slices, not {counts}")
    # echo, time point, slice, (row, column, slice axis)
    positions = np.array([
        [[frame.head.position for frame in slices] for slices in timepoints]
        for timepoints in echoes
    ], dtype=float) @ axes
    reference = positions[0, 0]
    head = echoes[0][0][0].head
    shape = (
        int(head.matrix_size[0]), int(head.matrix_size[1]),
        int(head.matrix_size[2]) if counts[0] == 1 else counts[0],
    )
    fov = np.asarray(head.field_of_view, dtype=float)
    voxel = fov / shape
    if counts[0] > 1:
        voxel[2] = (reference[-1, 2] - reference[0, 2]) / (counts[0] - 1)
        regular = np.tile(reference[0], (counts[0], 1))
        regular[:, 2] += voxel[2] * np.arange(counts[0])
        if not np.abs(reference - regular).max() <= POSITION_TOLERANCE_MM:
            raise ValueError(
                "Slices are not evenly spaced on one line; a slice may be missing. "
                "Positions along the slice axis: "
                f"{np.round(reference[:, 2], 2).tolist()} mm"
            )
    elif shape[2] > 1 and voxel[2] < min(voxel[:2]) * 0.1:
        # Some streams give a packed volume the thickness of one slice as its FOV.
        voxel[2] = fov[2]
    if not (np.isfinite(voxel).all() and voxel.min() > 0):
        raise ValueError(f"The voxel size {voxel.tolist()} mm is not positive")

    moved = np.abs(positions - reference).max(axis=(2, 3))
    if not moved.max() <= POSITION_TOLERANCE_MM:
        echo, timepoint = np.unravel_index(np.argmax(moved), moved.shape)
        raise ValueError(
            f"All volumes need the same slice positions, but echo {echo + 1} time point "
            f"{timepoint + 1} is {moved.max():.2f} mm away from the first volume"
        )

    # Position is the center of an image, or of a whole packed volume.
    corner = reference[0] - voxel * (shape[0] - 1, shape[1] - 1, 0) / 2.0
    if counts[0] == 1:
        corner[2] -= voxel[2] * (shape[2] - 1) / 2.0
    affine = np.eye(4)
    affine[:3, :3] = axes * voxel
    affine[:3, 3] = axes @ corner
    return shape, np.diag([-1.0, -1.0, 1.0, 1.0]) @ affine  # LPS to NIfTI RAS


def _frame_volume(frame: Frame) -> np.ndarray:
    data = np.asarray(frame.image.data)  # channel, z, y, x
    if data.shape[0] > 1:
        data = np.sqrt(np.sum(np.abs(data).astype(np.float32) ** 2, axis=0))
    else:
        data = np.abs(data[0]) if np.iscomplexobj(data) else data[0]
    return np.transpose(data.astype(np.float32), (2, 1, 0))


# --- meica ---


def _run_meica(inputs: Inputs, work_dir: Path, settings: Settings) -> Path:
    binary = os.environ.get("MEICA_RS_BINARY") or DEFAULT_BINARY
    output_dir = work_dir / "output"
    # meica --moco keeps its intermediate images in TMPDIR.
    temporary_dir = work_dir / "tmp"
    output_dir.mkdir()
    temporary_dir.mkdir()
    command = [
        binary,
        "-d", *map(str, inputs.datasets),
        "-e", *(f"{time:.9g}" for time in inputs.echo_times_ms),
        "--out-dir", str(output_dir),
        "--tree", settings.tree,
        "--tedpca", settings.tedpca,
        "--dummy-scans", str(settings.dummyscans),
        "--seed", str(settings.seed),
        "--maxit", str(settings.maxit),
        "--maxrestart", str(settings.maxrestart),
        "--n-threads", str(settings.nthreads),
    ]
    if settings.moco:
        command.append("--moco")
    if inputs.mask is not None:
        command += ["--mask", str(inputs.mask)]
    logging.info("Running %s", " ".join(command))
    result = subprocess.run(
        command,
        cwd=work_dir,
        env={**os.environ, "TMPDIR": str(temporary_dir)},
        text=True,
        errors="replace",
        capture_output=True,
        check=False,
    )
    for name, text in (("stdout", result.stdout), ("stderr", result.stderr)):
        if text:
            logging.info("meica %s:\n%s", name, text)
    if result.returncode != 0:
        # meica's progress lines start with "["; its error follows them.
        lines = [line for line in result.stderr.splitlines() if not line.startswith("[")]
        message = "\n".join(lines[-20:]).strip() or "no error message"
        if settings.maskmode == "auto" and re.search(
            r"mask|mindgrab|no voxel", message, re.IGNORECASE
        ):
            message += (
                "\nAutomatic masking may not have found a brain. "
                "For a phantom, set maskmode=phantom"
            )
        raise RuntimeError(f"meica exited with code {result.returncode}: {message}")
    return output_dir


# --- meica outputs to MRD images ---


def _derived_series(
    output_dir: Path, inputs: Inputs, settings: Settings, frames: list[Frame]
) -> list[list[ismrmrd.Image]]:
    bold = _load_output(output_dir, "desc-denoised_bold", inputs, "bold")
    dummies = inputs.timepoints - bold.shape[3]
    expected = settings.dummyscans or (None if settings.moco else 0)
    if dummies < 0 or expected not in (None, dummies):
        raise RuntimeError(
            f"meica returned {bold.shape[3]} volumes from {inputs.timepoints}; "
            f"expected {inputs.timepoints - (expected or 0)}"
        )
    components = _read_components(output_dir)
    classes = [component["MeicaRsComponentClassification"] for component in components]
    accepted, rejected = classes.count("accepted"), classes.count("rejected")
    logging.info(
        "ME-ICA RS: %d components accepted, %d rejected; %d dummy scans removed",
        accepted, rejected, dummies,
    )
    if rejected == 0:
        logging.warning(
            "No components were rejected, so the denoised BOLD equals the optimal combination"
        )
    if accepted == 0:
        logging.warning("No components were accepted as BOLD")
    if settings.moco:
        _log_motion(output_dir)
    _log_mask_coverage(output_dir, settings)

    outputs = _select_outputs(output_dir, bold, dummies, components, inputs, settings)
    processing = processing_metadata(SOFTWARE, __file__, {
        **asdict(settings),
        "echo_times_ms": inputs.echo_times_ms,
        "repetition_time_s": inputs.tr_seconds,
        "repetition_time_source": inputs.tr_source,
        "removed_dummy_scans": dummies,
    })
    offset = (
        "unknown" if inputs.tr_seconds is None
        else _format_number(dummies * inputs.tr_seconds)
    )
    run_meta = {
        "MeicaRsInputTimepoints": str(inputs.timepoints),
        "MeicaRsDummyScans": str(dummies),
        "MeicaRsOutputTimepoints": str(bold.shape[3]),
        "MeicaRsTimeOffsetSeconds": offset,
        "MeicaRsRepetitionTimeSource": inputs.tr_source,
        "MeicaRsAcceptedComponents": str(accepted),
        "MeicaRsRejectedComponents": str(rejected),
    }
    used_series = {int(frame.head.image_series_index) for frame in frames}
    series = []
    for output in outputs:
        index = OUTPUT_SERIES_START
        while index in used_series:
            index += 1
        used_series.add(index)
        series.append(_mrd_series(output, inputs, index, run_meta, processing))
    return series


def _select_outputs(
    output_dir: Path, bold: np.ndarray, dummies: int,
    components: list[dict[str, str]], inputs: Inputs, settings: Settings,
) -> list[Output]:
    """Load the requested outputs and choose how each one is stored."""
    volumes = bold.shape[3]
    times = list(range(dummies, inputs.timepoints))
    optcom = None
    maximum = _positive_maximum(bold)
    if settings.sendoptcom:
        optcom = _load_output(output_dir, "desc-optcom_bold", inputs, "optcom")
        if optcom.shape != bold.shape:
            raise RuntimeError(f"meica optcom shape {optcom.shape} is not {bold.shape}")
        # One slope for both series keeps their pixels directly comparable.
        maximum = max(maximum, _positive_maximum(optcom))
    slope = _slope_for(maximum)
    outputs = [
        Output(
            PRODUCTS[name], data,
            Encoding(slope, _positive_percentiles(data, 1, 99)), times, [{}] * volumes,
        )
        for name, data in (("bold", bold), ("optcom", optcom))
        if data is not None
    ]

    for name in settings.maps:
        filename = {
            "t2star": "T2starmap", "s0": "S0map", "mask": "desc-adaptiveGoodSignal_mask",
        }[name]
        data = _load_output(output_dir, filename, inputs, name)
        if name == "t2star":
            data = data * 1000.0  # meica writes seconds
            high = min(409.0, _positive_percentiles(data, 95)[0])
            encoding = Encoding(0.1, (0.0, high))
        elif name == "s0":
            high = _positive_percentiles(data, 99.5)[0]
            encoding = Encoding(_slope_for(high), (0.0, high))
        else:
            echoes = len(inputs.datasets)
            encoding = Encoding(1.0, (0.0, float(echoes)), maximum=echoes)
        outputs.append(Output(PRODUCTS[name], data, encoding, [dummies], [{}]))

    if settings.sendcomponents != "none":
        name = "components" if settings.sendcomponents == "all" else "accepted"
        keep = [
            index for index, component in enumerate(components)
            if name == "components"
            or component["MeicaRsComponentClassification"] == "accepted"
        ]
        if keep:
            data = _load_output(output_dir, "desc-ICA_stat-z_components", inputs, name)
            if data.shape[3] != len(components):
                raise RuntimeError(
                    f"meica wrote {data.shape[3]} component maps but "
                    f"{len(components)} component metrics"
                )
            outputs.append(Output(
                PRODUCTS[name], data[..., keep],
                Encoding(0.001, (-0.5, 0.5), signed=True),
                [dummies] * len(keep), [components[index] for index in keep],
            ))
        else:
            logging.warning("Omitting the ICA component series: no component to return")
    return outputs


def _load_output(output_dir: Path, name: str, inputs: Inputs, product: str) -> np.ndarray:
    """Load a meica output as x, y, z, volume on the scanner grid."""
    path = output_dir / f"{name}.nii.gz"
    if not path.is_file():
        raise FileNotFoundError(f"meica did not write {path.name}")
    image = nib.load(str(path))
    data = np.asarray(image.dataobj, dtype=np.float32)
    if data.ndim == 3:
        data = data[..., np.newaxis]
    if data.ndim != 4:
        raise ValueError(f"{path.name} must be 3D or 4D, not {data.shape}")
    # Reordering axes keeps every value; interpolate only onto a truly different grid.
    orientation = io_orientation(np.linalg.inv(inputs.affine) @ image.affine)
    affine = image.affine @ inv_ornt_aff(orientation, data.shape[:3])
    reordered = apply_orientation(data, orientation)
    if reordered.shape[:3] == inputs.shape and np.allclose(
        affine, inputs.affine, rtol=1e-5, atol=1e-3
    ):
        data = reordered
    else:
        logging.info("Resampling %s from %s to %s", path.name, data.shape, inputs.shape)
        order = PRODUCTS[product].interpolation_order
        data = np.stack([
            resample_from_to(
                nib.Nifti1Image(data[..., index], image.affine),
                (inputs.shape, inputs.affine),
                order=order,
            ).get_fdata(dtype=np.float32)
            for index in range(data.shape[3])
        ], axis=3)
    invalid = np.count_nonzero(~np.isfinite(data))
    if invalid:
        logging.warning("%s has %d non-finite values; storing zero", path.name, invalid)
        data = np.nan_to_num(data, nan=0.0, posinf=0.0, neginf=0.0)
    return data


def _read_components(output_dir: Path) -> list[dict[str, str]]:
    """Return the metadata of each ICA component in component map order."""
    path = output_dir / "desc-tedana_metrics.tsv"
    if not path.is_file():
        raise FileNotFoundError(f"meica did not write {path.name}")
    with path.open(encoding="utf-8", newline="") as stream:
        return [
            {
                "MeicaRsComponentName": row["Component"],
                "MeicaRsComponentClassification": row["classification"],
            }
            for row in csv.DictReader(stream, delimiter="\t")
        ]


def _log_motion(output_dir: Path) -> None:
    path = output_dir / "desc-mocoConfounds_timeseries.tsv"
    if not path.is_file():
        raise FileNotFoundError(f"meica --moco did not write {path.name}")
    with path.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream, delimiter="\t"))
    peaks = {
        name: max(abs(float(row[name])) for row in rows)
        for name in ("trans_x", "trans_y", "trans_z", "rot_x", "rot_y", "rot_z")
    }
    logging.info(
        "Motion confounds for %d volumes; peak mm and radians: %s",
        len(rows), {name: round(value, 4) for name, value in peaks.items()},
    )


def _log_mask_coverage(output_dir: Path, settings: Settings) -> None:
    path = output_dir / "desc-adaptiveGoodSignal_mask.nii.gz"
    if not path.is_file():
        raise FileNotFoundError(f"meica did not write {path.name}")
    good = np.asarray(nib.load(str(path)).dataobj) > 0
    logging.info(
        "maskmode=%s: %d of %d voxels (%.1f%%) have good signal",
        settings.maskmode, good.sum(), good.size, 100.0 * good.mean(),
    )
    if settings.maskmode == "auto" and good.mean() < 0.01:
        logging.warning(
            "Automatic masking kept under 1%% of the image. For a phantom, set maskmode=phantom"
        )


def _positive_maximum(data: np.ndarray) -> float:
    return max(0.0, float(data.max()))


def _positive_percentiles(data: np.ndarray, *percentiles: float) -> tuple[float, ...]:
    positive = data[data > 0]
    if not positive.size:
        return (0.0,) * len(percentiles)
    return tuple(float(value) for value in np.percentile(positive, percentiles))


def _slope_for(maximum: float) -> float:
    """Smallest six-digit slope that stores `maximum` within the pixel range.

    The rounded slope is the one published in RescaleSlope, so pixels decode
    with exactly the value they were encoded with.
    """
    if maximum <= 0:
        return 1.0
    exact = maximum / STORED_MAX
    step = 10.0 ** (math.floor(math.log10(exact)) - 5)
    return float(_format_number(math.ceil(exact / step) * step))


def _format_number(value: float) -> str:
    return f"{float(value):.6g}"


def _mrd_series(
    output: Output, inputs: Inputs, series_index: int,
    run_meta: dict[str, str], processing: dict[str, str],
) -> list[ismrmrd.Image]:
    product, encoding = output.product, output.encoding
    pixels, clipped = encoding.encode(output.data)
    pixels = np.transpose(pixels, (3, 2, 1, 0))  # volume, z, y, x
    volumes, slices = pixels.shape[:2]
    low, high = encoding.window
    formula = f"value = pixel * {_format_number(encoding.slope)}"
    if encoding.signed:
        formula += f" - {_format_number(-encoding.intercept)}"
    logging.info(
        "%s: %d volumes x %d slices, %s, %d clipped values",
        product.token, volumes, slices, formula, clipped,
    )
    comment = (
        f"{product.description} [{product.units}]; {formula}; {clipped} values clipped; "
        f"{run_meta['MeicaRsDummyScans']} of {run_meta['MeicaRsInputTimepoints']} volumes "
        f"dropped as dummy scans (offset {run_meta['MeicaRsTimeOffsetSeconds']} s); "
        f"{run_meta['MeicaRsAcceptedComponents']} components accepted, "
        f"{run_meta['MeicaRsRejectedComponents']} rejected"
    )
    series_meta = {
        "Keep_image_geometry": "1",
        # Stops the scanner from normalizing pixels, which would break the rescaling.
        "DataRole": ["Image", "Quantitative"],
        "ImageProcessingHistory": ["MEICARS", "OPENRECON"],
        "SeriesNumber": str(series_index),
        **run_meta,
        "MeicaRsUnits": product.units,
        "MeicaRsDisplayFormula": formula,
        "MeicaRsDisplayClippedVoxels": str(clipped),
        "RescaleSlope": _format_number(encoding.slope),
        "RescaleIntercept": _format_number(encoding.intercept),
        "RescaleType": "US",
        # Siemens truncates fractional window values, so publish integers.
        "WindowCenter": str(int(np.rint((low + high) / 2.0))),
        "WindowWidth": str(max(1, int(np.rint(high - low)))),
        "NumberOfSlices": str(slices),
        "ImagesInAcquisition": str(slices * volumes),
    }
    if encoding.signed:
        # A width of 1 with DICOM's default LINEAR function shows only black and white.
        series_meta["VOILUTFunction"] = "LINEAR_EXACT"
        series_meta["PixelPaddingValue"] = str(PADDING)
        series_meta["PixelPaddingRangeLimit"] = str(PADDING)
    series_uid = new_uid()

    images = []
    for volume in range(volumes):
        sources = inputs.sources[output.source_times[volume]]
        volume_meta = output.volume_meta[volume]
        volume_comment = "; ".join([comment, *volume_meta.values()])
        for slice_index in range(slices):
            packed = len(sources) != slices
            source = sources[0 if packed else slice_index]
            image = ismrmrd.Image.from_array(
                pixels[volume, slice_index:slice_index + 1], transpose=False
            )
            image.setHead(_derived_head(
                source, image.getHead(), inputs, series_index, len(images) + 1,
                volume, slice_index, slices if packed else None,
            ))
            meta = ismrmrd.Meta(source.meta)
            for key in SOURCE_ONLY_META_KEYS:
                meta.pop(key, None)
            _remove_dicom_json_echo(meta)
            _set_series_label(meta, product.description, series_index)
            meta.update(series_meta)
            meta.update(volume_meta)
            meta["ImageComments"] = volume_comment
            meta["NumberInSeries"] = str(len(images) + 1)
            stamp_derived(
                meta, source.meta, product.token, series_uid, processing,
                image_type_as_list=True,
            )
            image.attribute_string = meta.serialize()
            images.append(image)
    return images


def _derived_head(
    source: Frame, generated, inputs: Inputs, series_index: int, image_index: int,
    volume: int, slice_index: int, packed_slices: int | None,
):
    """The source header, with its time stamps, renumbered for a derived slice."""
    head = copy.deepcopy(source.head)
    head.data_type = generated.data_type
    head.channels = generated.channels
    head.matrix_size[:] = generated.matrix_size[:]
    head.image_type = ismrmrd.IMTYPE_MAGNITUDE
    head.image_series_index = series_index
    head.image_index = image_index
    head.slice = slice_index
    head.repetition = volume
    head.contrast = head.phase = head.set = head.average = 0
    if packed_slices is not None:
        spacing = float(np.linalg.norm(inputs.affine[:3, 2]))
        step = source.axes[:, 2] * spacing
        offset = step * (slice_index - (packed_slices - 1) / 2.0)
        head.position[:] = [float(p + o) for p, o in zip(head.position, offset)]
        head.field_of_view[2] = spacing
    return head


# --- Original images ---


def _original_passthrough(
    frame: Frame, metadata, measurement_id: str, number: int
) -> ismrmrd.Image:
    """Return a relabelled copy of the image at position `number` in the stream."""
    original = copy.deepcopy(frame.image)
    meta = ismrmrd.Meta(frame.meta)
    source_name = next(
        (
            str(name)
            for key in ("SeriesDescription", "SequenceDescription", "ProtocolName")
            if (name := _meta_first(meta, key))
        ),
        "",
    ) or _minihead_value(frame.minihead, "SequenceDescription")
    component = {
        ismrmrd.IMTYPE_PHASE: "phase",
        ismrmrd.IMTYPE_REAL: "real",
        ismrmrd.IMTYPE_IMAG: "imaginary",
    }.get(int(frame.head.image_type), "magnitude")
    role = {"reference": "SBRef ", "noise": "noise "}.get(_scanner_image_role(frame), "")
    echo = _original_echo_number(frame, metadata)
    description = f"MEICARS original {role}{component} te{echo}"
    if source_name:
        description += f"_{source_name}"
    _set_series_label(meta, description, int(frame.head.image_series_index))
    _set_original_uids(meta, frame, measurement_id, number)
    meta["Keep_image_geometry"] = "1"
    original.attribute_string = meta.serialize()
    return original


def _set_original_uids(
    meta: ismrmrd.Meta, frame: Frame, measurement_id: str, number: int
) -> None:
    """Give a relabelled original its own series and instance UIDs.

    Relabelling splits one source acquisition into a series per echo and role.
    If those series kept the source UIDs, the scanner's DicomWriter would join
    frames from different series to one multi-frame parent and abort the
    measurement after the first frame.

    The new UIDs follow from the source UIDs, so the same scan always gets the same
    ones. A missing series UID is replaced by `measurement_id`, which is new for each
    run, and a missing instance UID by the image's place in the stream.
    """
    for key in list(meta):
        if key in SOURCE_PARENT_REFERENCE_META_KEYS or key.startswith(
            SOURCE_PARENT_REFERENCE_META_PREFIXES
        ):
            del meta[key]
    source_series_uid = _source_uid(frame, "SeriesInstanceUID") or measurement_id
    source_sop_uid = _source_uid(frame, "SOPInstanceUID") or f"image-{number}"
    grouping = str(_meta_first(meta, "SeriesNumberRangeNameUID") or "")
    series_uid = _uid("original-series", source_series_uid, grouping)
    sop_uid = _uid(
        "original-instance", series_uid, source_sop_uid,
        *(int(getattr(frame.head, field)) for field in (
            "slice", "contrast", "phase", "repetition", "set", "average",
            "image_index",
        )),
    )
    _update_with_minihead(
        meta, {"SeriesInstanceUID": series_uid, "SOPInstanceUID": sop_uid}
    )


def _source_uid(frame: Frame, key: str) -> str:
    return str(_meta_first(frame.meta, key) or "") or _minihead_value(frame.minihead, key)


def _uid(*parts) -> str:
    seed = "|".join(str(part) for part in (UID_NAMESPACE, *parts))
    return f"2.25.{uuid.uuid5(uuid.NAMESPACE_URL, seed).int}"


def _original_echo_number(frame: Frame, metadata) -> int:
    echo_time = _echo_time_ms(frame)
    for index, time in enumerate(_header_echo_times_ms(metadata), 1):
        if echo_time is not None and np.isclose(echo_time, time):
            return index
    number = _echo_number(frame)
    if number is not None and number > 0:
        return number
    return int(frame.head.contrast) + 1


# --- MRD metadata ---


def _echo_number(frame: Frame) -> int | None:
    for key in ("EchoNumber", "EchoNo", "EchoIndex"):
        try:
            return int(_meta_first(frame.meta, key))
        except (TypeError, ValueError):
            pass
    return None


def _echo_time_ms(frame: Frame) -> float | None:
    for key in ("EchoTime", "TE"):
        try:
            value = float(_meta_first(frame.meta, key))
            return value * 1000.0 if 0 < value < 1 else value
        except (TypeError, ValueError):
            pass
    try:
        return float(_dicom_json(frame.meta)["00180081"]["Value"][0])
    except (ValueError, TypeError, KeyError, IndexError):
        return None


def _dicom_json(meta: ismrmrd.Meta) -> dict:
    """The source DICOM header that the server's dicom2mrd.py attaches to images."""
    try:
        parsed = json.loads(base64.b64decode(str(_meta_first(meta, "DicomJson") or "")))
    except ValueError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _remove_dicom_json_echo(meta: ismrmrd.Meta) -> None:
    """Drop echo 1's EchoTime and EchoNumbers from the attached DICOM header."""
    header = _dicom_json(meta)
    if header.keys() & {"00180081", "00180086"}:
        header.pop("00180081", None)
        header.pop("00180086", None)
        meta["DicomJson"] = base64.b64encode(json.dumps(header).encode()).decode()


def _set_series_label(meta: ismrmrd.Meta, description: str, series_index: int) -> None:
    description = description.replace('"', "'").replace("\r", " ").replace("\n", " ")
    source_group = _meta_first(meta, "SeriesNumberRangeNameUID") or ""
    grouping = f"{source_group}_{description}_{series_index}"
    # Reserve ten of DICOM LO's 64 characters for the scanner's _openrecon suffix.
    description = description[:54]
    _update_with_minihead(meta, {
        "SeriesDescription": description,
        "SequenceDescription": description,
        "ProtocolName": description,
        "SeriesNumberRangeNameUID": grouping,
    })
    meta["SequenceDescriptionAdditional"] = "openrecon"


def _update_with_minihead(meta: ismrmrd.Meta, values: dict[str, str]) -> None:
    """Set metadata values in the MRD attributes and in the Siemens minihead."""
    meta.update(values)
    minihead = _decode_minihead(meta)
    if not minihead:
        return
    for key, value in values.items():
        minihead, count = re.subn(
            rf'(<ParamString\."{key}">\s*\{{\s*)(?:"[^"]*"|[^"}}]*)(\s*\}})',
            lambda match: f'{match.group(1)}"{value}"{match.group(2)}',
            minihead,
        )
        if not count:
            minihead += f'\n<ParamString."{key}">{{ "{value}" }}\n'
    meta["IceMiniHead"] = base64.b64encode(minihead.encode()).decode()


def _decode_minihead(meta: ismrmrd.Meta) -> str:
    encoded = _meta_first(meta, "IceMiniHead")
    if not encoded:
        return ""
    try:
        return base64.b64decode(str(encoded)).decode("utf-8")
    except (ValueError, UnicodeError):
        return ""


def _minihead_value(minihead: str, key: str) -> str:
    match = re.search(rf'<ParamString\."{key}">\s*\{{\s*"([^"]*)"', minihead)
    return match.group(1) if match else ""


def _minihead_array(minihead: str, key: str) -> set[str]:
    """Upper-case string entries of a brace-nested minihead ParamArray."""
    match = re.search(rf'<ParamArray\."{key}">\s*\{{', minihead)
    if not match:
        return set()
    depth = 1
    for end in range(match.end(), len(minihead)):
        depth += (minihead[end] == "{") - (minihead[end] == "}")
        if depth == 0:
            entries = re.findall(r'\{\s*"([^"]+)"\s*\}', minihead[match.end():end])
            return {entry.upper() for entry in entries}
    return set()


def _meta_first(meta, key):
    value = meta.get(key)
    if isinstance(value, (list, tuple)):
        return value[0] if value else None
    return value
