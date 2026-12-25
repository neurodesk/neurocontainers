"""Resampled-grid and QC-report delivery for the OpenRecon webapp adapter.

``openrecon_webapp`` owns the transaction (input grouping, CLI execution, report
containment, metadata stamping). This module adds the deliveries whose pixels do
not live on the acquired source grid:

- ``grid-image`` / ``grid-label``: outputs a CLI writes on its own NIfTI grid
  (``gridMode: "nifti-grid"``), such as a 1 mm isotropic synthesis. Slice headers
  are built from the output shape and affine instead of copied from the source.
- ``secondary-capture``: a JSON QC report (``encoding: "qc-report"``) rendered to
  grayscale pages, using the explicit-volume report convention shared by the
  MuscleMap, OpenMSK, QSMxT and TopoFit recipes.
"""

from __future__ import annotations

import json
import math
import re
from pathlib import Path
from typing import Any

try:
    import nibabel as nib
except ImportError:  # pragma: no cover - minimal host validation env without nibabel
    nib = None  # type: ignore[assignment]

try:
    import numpy as np
except ImportError:  # pragma: no cover - minimal host validation env without numpy
    np = None  # type: ignore[assignment]

GRID_ENCODINGS = {"grid-image": "intensity-image", "grid-label": "label-map"}
QC_DELIVERY = "secondary-capture"
ENVELOPE_SOURCE = "envelope"
ENVELOPE_FIELDS = ("summary", "metrics")
DELIVERIES = frozenset({*GRID_ENCODINGS, QC_DELIVERY})

# Stored range used when an intensity output is not already integer-scaled.
GRID_IMAGE_PEAK = 4095
MIN_UNSCALED_PEAK = 1024
# Metadata that describes the source slice, not a slice on a new grid.
_STALE_GEOMETRY_KEYS = (
    "IceMiniHead",
    "DicomJson",
    "DicomEngineDimString",
    "MFInstanceNumber",
    "ImageOrientationPatient",
    "ImagePositionPatient",
    "PatientPosition",
    "PixelPaddingValue",
    "PixelPaddingRangeLimit",
    "RescaleSlope",
    "RescaleIntercept",
    "RescaleType",
    "SliceThickness",
    "SpacingBetweenSlices",
)
_SLICE_COUNTER_KEYS = (
    "Actual3DImagePartNumber",
    "Actual3DImaPartNumber",
    "AnatomicalPartitionNo",
    "AnatomicalSliceNo",
    "ChronSliceNo",
    "SliceNo",
    "IsmrmrdSliceNo",
    "ProtocolSliceNumber",
)

QC_PAGE_SIZE = 1024
QC_MARGIN = 32
QC_FONT_SIZE = 20
QC_LINE_HEIGHT = 27
QC_MAX_PAGES = 20


def validate_output(out_cfg: dict[str, Any], desc_out: dict[str, Any]) -> None:
    """Check a grid or QC profile output against its scanner.json declaration."""
    role, delivery = out_cfg["role"], out_cfg["delivery"]
    if delivery == QC_DELIVERY:
        if desc_out["encoding"] != "qc-report":
            raise ValueError(
                f"Output {role!r} delivery {delivery!r} requires qc-report encoding"
            )
        if desc_out.get("mediaType", "application/json") != "application/json":
            raise ValueError(
                f"Output {role!r} delivery {delivery!r} renders application/json "
                f"reports, not {desc_out['mediaType']!r}"
            )
        for key in ("include_fields", "exclude_fields"):
            fields = out_cfg.get(key, [])
            if not isinstance(fields, list) or not all(
                isinstance(item, str) and item for item in fields
            ):
                raise ValueError(
                    f"Output {role!r} {key} must be a list of non-empty strings"
                )
        source = out_cfg.get("report_source", role)
        if not isinstance(source, str) or not source:
            raise ValueError(
                f"Output {role!r} report_source must be an artifact role or "
                f"{ENVELOPE_SOURCE!r}"
            )
        return
    if desc_out["encoding"] != GRID_ENCODINGS[delivery]:
        raise ValueError(
            f"Output {role!r} delivery {delivery!r} requires "
            f"{GRID_ENCODINGS[delivery]} encoding"
        )
    if desc_out["gridMode"] != "nifti-grid":
        raise ValueError(
            f"Profile output {role!r} uses resampled-grid delivery {delivery!r}, but "
            f"scanner.json declares gridMode={desc_out['gridMode']!r}"
        )


def artifact_role(out_cfg: dict[str, Any]) -> str | None:
    """Return the --report artifact role to deliver, or None for the report itself.

    Several CLIs declare an optional qc-report output but write the same content
    under another role, or only as ``summary``/``metrics`` in the --report JSON.
    The reviewed profile names that source with ``report_source``.
    """
    if out_cfg["delivery"] != QC_DELIVERY:
        return out_cfg["role"]
    source = out_cfg.get("report_source", out_cfg["role"])
    return None if source == ENVELOPE_SOURCE else source


# ---------------------------------------------------------------------------
# Resampled NIfTI grid
# ---------------------------------------------------------------------------


def conventional_grid(data: Any, affine: Any) -> tuple[np.ndarray, np.ndarray]:
    """Flip and permute a NIfTI grid, losslessly, into DICOM display order.

    A RAS+ NIfTI sliced as is would show upside down and mirrored. The slice axis
    is the coarsest voxel axis, or head-foot for an isotropic grid. In-plane axes
    follow the DICOM convention (axial L,P; coronal L,F; sagittal P,F) and always
    give a right-handed (read, phase, slice) basis. Voxels are never interpolated.
    """
    data = np.asarray(data)
    while data.ndim > 3 and data.shape[-1] == 1:
        data = data[..., 0]
    if data.ndim != 3 or min(data.shape) < 2:
        raise ValueError(f"Expected a 3D output grid, got shape {data.shape}")
    affine = np.asarray(affine, dtype=float)
    if affine.shape != (4, 4) or not np.all(np.isfinite(affine)):
        raise ValueError("Output grid affine is not a finite 4x4 matrix")
    spacing = np.linalg.norm(affine[:3, :3], axis=0)
    if np.any(spacing < 1e-6):
        raise ValueError("Output grid affine is degenerate")
    directions = affine[:3, :3] / spacing
    if not np.allclose(directions.T @ directions, np.eye(3), atol=1e-3):
        raise ValueError(
            "Output grid affine is sheared; MRD headers cannot represent it"
        )

    current = nib.orientations.io_orientation(affine)
    if spacing.max() > spacing.min() * 1.01:
        slice_axis = "RAS"[int(current[int(np.argmax(spacing)), 0])]
    else:
        slice_axis = "S"
    target = nib.orientations.axcodes2ornt(
        {"S": "LPS", "A": "LIP", "R": "PIR"}[slice_axis]
    )
    transform = nib.orientations.ornt_transform(current, target)
    oriented = nib.orientations.apply_orientation(data, transform)
    return (
        np.ascontiguousarray(oriented),
        affine @ nib.orientations.inv_ornt_aff(transform, data.shape),
    )


def percent_inside_sources(affine: np.ndarray, shape: Any, sources: Any) -> float:
    """Percentage of an output grid lying inside at least one acquired volume.

    ``sources`` lists the affine and shape of each volume the output was made from.
    """
    axes = [np.linspace(0, count - 1, min(int(count), 24)) for count in shape]
    voxels = np.stack(np.meshgrid(*axes, indexing="ij"), axis=-1).reshape(-1, 3)
    inside = np.zeros(len(voxels), dtype=bool)
    for source_affine, source_shape in sources:
        to_source = np.linalg.inv(source_affine) @ affine
        mapped = voxels @ to_source[:3, :3].T + to_source[:3, 3]
        limits = np.asarray(source_shape[:3], dtype=float) - 0.5
        inside |= np.all((mapped >= -0.5) & (mapped <= limits), axis=1)
    return float(100.0 * np.mean(inside))


def scale_grid_image(data: np.ndarray) -> tuple[np.ndarray, float]:
    """Convert intensities to int16 and return the factor applied to them.

    Synthesized images are often small floats (SynthSR writes 0..128), which
    plain rounding would reduce to a few grey levels.
    """
    f64 = np.asarray(data, dtype=np.float64)
    if not np.all(np.isfinite(f64)):
        raise ValueError("Webapp output contains NaN or infinite voxels")
    peak = float(np.max(np.abs(f64)))
    keep = peak == 0.0 or MIN_UNSCALED_PEAK <= peak <= np.iinfo(np.int16).max
    scale = 1.0 if keep else GRID_IMAGE_PEAK / peak
    return np.rint(f64 * scale).astype(np.int16), scale


def _delete_meta(meta: Any, keys: Any) -> None:
    present = set(meta.keys())
    for key in keys:
        if key in present:
            del meta[key]


def _write_geometry(
    image: Any,
    mrd_mod: Any,
    *,
    fov: Any,
    position: Any,
    directions: Any,
    slice_index: int,
    slice_count: int,
    keep_geometry: int,
    extra_meta: dict[str, Any],
) -> None:
    """Replace the source geometry a stamped output image inherited."""
    header = image.getHead()
    header.field_of_view[:] = [float(value) for value in fov]
    header.position[:] = [float(value) for value in position]
    for name, vector in zip(("read_dir", "phase_dir", "slice_dir"), directions):
        getattr(header, name)[:] = [float(value) for value in vector]
    header.slice = slice_index
    for name in ("contrast", "phase", "repetition", "set", "average", "flags"):
        if hasattr(header, name):
            setattr(header, name, 0)
    image.setHead(header)

    meta = mrd_mod.Meta.deserialize(image.attribute_string)
    _delete_meta(meta, _STALE_GEOMETRY_KEYS)
    for key, vector in (
        ("ImageRowDir", directions[0]),
        ("ImageColumnDir", directions[1]),
        ("ImageSliceNormDir", directions[2]),
        ("SlicePosLightMarker", position),
    ):
        meta[key] = [f"{float(value):.18f}" for value in vector]
    for key in _SLICE_COUNTER_KEYS:
        meta[key] = str(slice_index)
    meta["NumberInSeries"] = str(slice_index + 1)
    meta["partition_count"] = "1"
    for key in ("slice_count", "NumberOfSlices", "ImagesInAcquisition"):
        meta[key] = str(slice_count)
    meta["Keep_image_geometry"] = keep_geometry
    for key, value in extra_meta.items():
        meta[key] = value
    image.attribute_string = meta.serialize()


def build_grid_series(
    engine: Any,
    data: Any,
    affine: Any,
    prepared: Any,
    *,
    delivery: str,
    suffix: str,
    product: str,
    space: str,
    min_in_bounds_percent: float,
    comment: str,
    require_nonzero_voxels: bool,
    allow_empty_mask: bool,
    display_max_override: int | None,
    source_grids: Any = None,
    **stamp: Any,
) -> list[Any]:
    """Pack an output NIfTI on its own grid into MRD image messages."""
    mrd_mod = stamp["mrd_mod"]
    volume, affine = conventional_grid(data, affine)
    template = space.upper().startswith("MNI")
    if template:
        # Template coordinates share the scanner's axes but not the patient's
        # anatomy, so every image has to say it cannot be used for localization.
        comment = f"{space} TEMPLATE SPACE, NOT PATIENT COORDINATES; {comment}"
    else:
        inside = percent_inside_sources(
            affine,
            volume.shape,
            source_grids or [(prepared.affine, prepared.volume_xyz.shape)],
        )
        if inside < min_in_bounds_percent:
            raise ValueError(
                f"Output {product} grid lies only {inside:.1f}% inside the source "
                f"volume (at least {min_in_bounds_percent:g}% required)"
            )

    extra_meta: dict[str, Any] = {"OpenReconSpace": space}
    if delivery == "grid-label":
        cast, display_max = engine._cast_for_delivery(
            volume, "source-label", np.dtype(np.int16)
        )
        display_max = display_max_override or display_max
    else:
        cast, scale = scale_grid_image(volume)
        display_max = None
        extra_meta["OpenReconStoredScale"] = f"{scale:.9g}"
        foreground = cast[cast != 0]
        high = display_max_override or (
            float(np.percentile(foreground, 99.5)) if foreground.size else 1.0
        )
        high = max(1.0, float(high))
        extra_meta["WindowCenter"] = f"{high / 2:g}"
        extra_meta["WindowWidth"] = f"{high:g}"
    if require_nonzero_voxels and not allow_empty_mask and not np.any(cast):
        raise ValueError(f"Output {product} is empty and empty outputs are disallowed")

    spacing = np.linalg.norm(affine[:3, :3], axis=0)
    lps = np.diag([-1.0, -1.0, 1.0])
    directions = (lps @ (affine[:3, :3] / spacing)).T
    nx, ny, nz = cast.shape
    # An explicit 3D message is centred along the slice axis as well.
    if prepared.is_explicit_3d:
        messages = [(cast.transpose((2, 1, 0)), (nz - 1) / 2.0, nz)]
    else:
        messages = [(cast[:, :, k].T[np.newaxis], float(k), 1) for k in range(nz)]

    series_uid = engine.openrecon_metadata.new_uid()
    description = engine._derived_description(
        prepared.sources[0], suffix, mrd_mod, stamp["software_tag"]
    )
    outputs = []
    for index, (pixels_zyx, center_z, depth) in enumerate(messages):
        image = mrd_mod.Image.from_array(
            np.ascontiguousarray(pixels_zyx)[np.newaxis], transpose=False
        )
        engine._stamp_mrd_image(
            image,
            prepared.sources[0],
            image_index=index,
            series_uid=series_uid,
            description=description,
            product=product,
            comment=comment,
            display_max=display_max,
            **stamp,
        )
        center = affine @ np.array([(nx - 1) / 2.0, (ny - 1) / 2.0, center_z, 1.0])
        _write_geometry(
            image,
            mrd_mod,
            fov=(nx * spacing[0], ny * spacing[1], depth * spacing[2]),
            position=lps @ center[:3],
            directions=directions,
            slice_index=index,
            slice_count=nz,
            keep_geometry=1,
            extra_meta=extra_meta,
        )
        outputs.append(image)
    return outputs


# ---------------------------------------------------------------------------
# QC report pages
# ---------------------------------------------------------------------------


def _label(key: Any) -> str:
    """Turn a JSON key such as ``totalVolumeMl`` or ``volume_ml`` into words."""
    words = re.sub(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", "_", str(key))
    text = " ".join(
        word[0].lower() + word[1:] if word[1:].islower() else word
        for word in re.split(r"[_\-\s]+", words)
        if word
    )
    return text[:1].upper() + text[1:]


def _scalar(value: Any) -> str:
    if value is None:
        return "not available"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, float):
        return f"{value:.4g}" if math.isfinite(value) else "not available"
    text = " ".join(str(value).split())
    # A sandbox path says nothing to a reader and names a scratch directory.
    return Path(text).name if text.startswith("/") else text


def _table(rows: list[dict[str, Any]], pad: str, columns: int) -> list[str] | None:
    """Lay out flat records as an aligned table, or None if they do not fit."""
    keys = list(dict.fromkeys(key for row in rows for key in row))
    if any(isinstance(value, (dict, list)) for row in rows for value in row.values()):
        return None
    cells = [
        [_label(key) for key in keys],
        *([_scalar(row[key]) if key in row else "" for key in keys] for row in rows),
    ]
    widths = [max(len(row[i]) for row in cells) for i in range(len(keys))]
    if len(pad) + sum(widths) + 2 * (len(widths) - 1) > columns:
        return None
    return [
        (pad + "  ".join(text.ljust(w) for text, w in zip(row, widths))).rstrip()
        for row in cells
    ]


def _selected(path: str, include: Any, exclude: Any) -> bool:
    """Whether a dotted path is wanted: listed, inside a listed field, or above one."""
    if path in exclude:
        return False
    return not include or any(
        path == item or path.startswith(f"{item}.") or item.startswith(f"{path}.")
        for item in include
    )


def report_lines(
    payload: Any,
    *,
    include: Any = (),
    exclude: Any = (),
    columns: int = 76,
    indent: int = 0,
    prefix: str = "",
) -> list[str]:
    """Flatten a JSON QC report into indented text lines, in document order."""
    pad = "  " * indent
    lines: list[str] = []

    def nested(value: dict[str, Any], path: str) -> list[str]:
        return report_lines(
            value,
            include=include,
            exclude=exclude,
            columns=columns,
            indent=indent + 1,
            prefix=f"{path}.",
        )

    for key, value in payload.items():
        path = f"{prefix}{key}"
        if value in ({}, []) or not _selected(path, include, exclude):
            continue
        if isinstance(value, dict):
            body = nested(value, path)
            if body:
                lines += [f"{pad}{_label(key)}", *body]
        elif isinstance(value, list) and all(isinstance(v, dict) for v in value):
            rows = [
                {
                    k: v
                    for k, v in row.items()
                    if _selected(f"{path}.{k}", include, exclude)
                }
                for row in value
            ]
            table = _table(rows, f"{pad}  ", columns)
            if table:
                lines += [f"{pad}{_label(key)}", *table]
                continue
            for number, row in enumerate(rows, start=1):
                body = nested(row, path)
                if body:
                    lines += [f"{pad}{_label(key)} {number}/{len(rows)}", *body]
        elif isinstance(value, list):
            items = (
                json.dumps(v) if isinstance(v, (dict, list)) else _scalar(v)
                for v in value
            )
            lines.append(f"{pad}{_label(key)}: {', '.join(items)}")
        else:
            lines.append(f"{pad}{_label(key)}: {_scalar(value)}")
    return lines


def _load_font() -> Any:
    from PIL import ImageFont

    try:
        import matplotlib

        path = Path(matplotlib.get_data_path()) / "fonts" / "ttf" / "DejaVuSansMono.ttf"
        return ImageFont.truetype(str(path), QC_FONT_SIZE)
    except (ImportError, OSError):
        return ImageFont.load_default(size=QC_FONT_SIZE)


def _wrap(line: str, columns: int) -> list[str]:
    """Wrap to the page width, keeping continuation lines under their label."""
    indent = " " * (len(line) - len(line.lstrip()) + 2)
    wrapped = []
    while len(line) > columns:
        cut = line.rfind(" ", len(indent) + 1, columns + 1)
        cut = cut if cut > 0 else columns
        wrapped.append(line[:cut].rstrip())
        line = indent + line[cut:].lstrip()
    return [*wrapped, line]


def render_report_pages(title: str, lines: list[str], warning: str) -> np.ndarray:
    """Render report text to (page, row, column) uint16 pages for the scanner."""
    from PIL import Image, ImageDraw

    font = _load_font()
    width = QC_PAGE_SIZE - 2 * QC_MARGIN
    columns = int(width // font.getlength("M"))
    body = [part for line in lines for part in _wrap(line, columns)]
    header = _wrap(title, columns)
    footer = _wrap(warning, columns)
    # Two rows separate the body from the header rule and from the footer.
    rows = (QC_PAGE_SIZE - 2 * QC_MARGIN) // QC_LINE_HEIGHT
    per_page = rows - len(header) - len(footer) - 3
    chunks = [body[i : i + per_page] for i in range(0, len(body), per_page)]
    if len(chunks) > QC_MAX_PAGES:
        chunks = chunks[:QC_MAX_PAGES]
        chunks[-1][-1] = "[report truncated: too long to display]"

    pages = []
    for number, chunk in enumerate(chunks, start=1):
        canvas = Image.new("L", (QC_PAGE_SIZE, QC_PAGE_SIZE), 0)
        draw = ImageDraw.Draw(canvas)

        def write(row: int, text: str, fill: int) -> None:
            y = QC_MARGIN + row * QC_LINE_HEIGHT
            draw.text((QC_MARGIN, y), text, font=font, fill=fill)

        for row, text in enumerate(header):
            write(row, text, 255)
        write(len(header), f"Page {number}/{len(chunks)}", 160)
        rule = QC_MARGIN + (len(header) + 1) * QC_LINE_HEIGHT + QC_LINE_HEIGHT // 2
        draw.line((QC_MARGIN, rule, QC_PAGE_SIZE - QC_MARGIN, rule), fill=120)
        for row, text in enumerate(chunk, start=len(header) + 2):
            write(row, text, 230)
        for row, text in enumerate(footer, start=rows - len(footer)):
            write(row, text, 255)
        # The scanner viewer shows this synthetic raster rotated by 180 degrees.
        pages.append(np.rot90(np.asarray(canvas, dtype=np.uint16) * 16, 2))
    return np.stack(pages)


def build_qc_series(
    engine: Any,
    payload: Any,
    prepared: Any,
    *,
    title: str,
    suffix: str,
    product: str,
    comment: str,
    include: Any = (),
    exclude: Any = (),
    **stamp: Any,
) -> list[Any]:
    """Render a JSON QC report into one explicit-volume MRD message of pages."""
    mrd_mod = stamp["mrd_mod"]
    if not isinstance(payload, dict):
        raise ValueError(f"QC report {product} must be a JSON object")
    lines = report_lines(payload, include=include, exclude=exclude)
    if not lines:
        raise ValueError(f"QC report {product} contains no reportable values")
    pages = render_report_pages(title, lines, comment)
    image = mrd_mod.Image.from_array(
        np.ascontiguousarray(pages)[np.newaxis], transpose=False
    )
    engine._stamp_mrd_image(
        image,
        prepared.sources[0],
        image_index=0,
        series_uid=engine.openrecon_metadata.new_uid(),
        description=engine._derived_description(
            prepared.sources[0], suffix, mrd_mod, stamp["software_tag"]
        ),
        product=product,
        comment=comment,
        display_max=None,
        **stamp,
    )
    count, height, width = pages.shape
    _write_geometry(
        image,
        mrd_mod,
        fov=(width, height, count),
        position=(0.0, 0.0, 0.0),
        directions=np.eye(3),
        slice_index=0,
        slice_count=count,
        keep_geometry=0,
        extra_meta={
            "DataRole": "Segmentation",
            "WindowCenter": "2040",
            "WindowWidth": "4080",
        },
    )
    return [image]


def build_output_series(
    engine: Any,
    artifact: Path,
    prepared: Any,
    out_cfg: dict[str, Any],
    desc_out: dict[str, Any],
    source_grids: Any = None,
    **stamp: Any,
) -> list[Any]:
    """Load one CLI artifact and build the MRD series its profile delivery asks for."""
    common = {"suffix": out_cfg["series_suffix"], "product": out_cfg["product"]}
    if out_cfg["delivery"] == QC_DELIVERY:
        from_envelope = artifact_role(out_cfg) is None
        return build_qc_series(
            engine,
            json.loads(artifact.read_text(encoding="utf-8")),
            prepared,
            title=str(out_cfg.get("title") or desc_out["seriesDescription"]),
            include=out_cfg.get("include_fields")
            or (ENVELOPE_FIELDS if from_envelope else ()),
            exclude=out_cfg.get("exclude_fields", ()),
            **common,
            **stamp,
        )
    image = nib.load(str(artifact))
    return build_grid_series(
        engine,
        np.asarray(image.dataobj, dtype=np.float64),
        image.affine,
        prepared,
        delivery=out_cfg["delivery"],
        space=str(desc_out.get("space") or "unspecified"),
        min_in_bounds_percent=float(desc_out.get("minInBoundsPercent", 50)),
        require_nonzero_voxels=bool(
            out_cfg.get(
                "require_nonzero_voxels", desc_out.get("requireNonzeroVoxels", True)
            )
        ),
        allow_empty_mask=bool(
            out_cfg.get("allow_empty_mask", desc_out.get("allowEmptyMask", False))
        ),
        display_max_override=out_cfg.get("display_max"),
        source_grids=source_grids,
        **common,
        **stamp,
    )
