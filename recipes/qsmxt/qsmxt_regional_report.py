from __future__ import annotations

import csv
import io
import logging
import math
import textwrap
from dataclasses import dataclass
from pathlib import Path

import numpy as np

# FreeSurfer SynthSeg subcortical / deep gray matter labels, paired left/right
# so iron-rich deep gray matter nuclei appear first on page 1.
DEEP_GRAY_MATTER_LABELS: tuple[int, ...] = (
    10, 49,  # left/right thalamus
    11, 50,  # left/right caudate
    12, 51,  # left/right putamen
    13, 52,  # left/right pallidum
    17, 53,  # left/right hippocampus
    18, 54,  # left/right amygdala
    26, 58,  # left/right accumbens area
    28, 60,  # left/right ventral DC
)

OTHER_SYNTHSEG_LABELS: tuple[int, ...] = (
    2, 41,   # left/right cerebral white matter
    3, 42,   # left/right cerebral cortex
    7, 46,   # left/right cerebellum white matter
    8, 47,   # left/right cerebellum cortex
    16,      # brain-stem
    4, 43,   # left/right lateral ventricle
    5, 44,   # left/right inferior lateral ventricle
    14,      # 3rd ventricle
    15,      # 4th ventricle
    24,      # csf (SynthSeg 2.0)
)

_DEEP_GRAY_RANK = {label: rank for rank, label in enumerate(DEEP_GRAY_MATTER_LABELS)}
_OTHER_SYNTHSEG_RANK = {label: rank for rank, label in enumerate(OTHER_SYNTHSEG_LABELS)}

# Dark-mode grayscale palette matching MuscleMap's scanner table styling (0..255).
_BG_FILL = 0
_TITLE_FILL = 255
_META_FILL = 215
_HEADER_BG = 38
_HEADER_FILL = 255
_HEADER_RULE = 120
_SECTION_BG = 24
_SECTION_FILL = 240
_ROW_FILL = 230
_ROW_RULE = 55
_FOOTER_FILL = 185


@dataclass(frozen=True)
class _RegionRow:
    index: int
    name: str
    n_voxels: int
    n_valid: int
    mean: float
    sd: float
    median: float


@dataclass(frozen=True)
class _RegionalTable:
    rows: tuple[_RegionRow, ...]
    input_variant: str
    requested_reference: str
    reference: str | None
    reference_offset_ppm: float | None


def build_pages(
    output_dir: Path, *, input_variant: str, requested_reference: str,
) -> tuple[np.ndarray, ...]:
    """Read and log one native run's TSV, then render its Chimap ppm rows."""
    candidates = sorted(
        path for path in (output_dir / "derivatives/qsmxt").glob(
            "sub-*/**/anat/*_desc-segmentation_stats.tsv"
        ) if path.is_file()
    )
    if len(candidates) != 1:
        raise ValueError(
            "Regional QSM table requires exactly one per-run segmentation TSV; "
            f"found {len(candidates)} in {output_dir}"
        )
    with candidates[0].open(encoding="utf-8", newline="") as stream:
        raw = stream.read()
    logging.info(
        "QSMxT regional QSM raw TSV input_variant=%s requested_reference=%s source=%s\n%s",
        input_variant, requested_reference, candidates[0], raw,
    )
    table = _parse_table(raw, input_variant, requested_reference)
    return _render_pages(table)


def _parse_table(raw: str, input_variant: str, requested_reference: str) -> _RegionalTable:
    reader = csv.reader(io.StringIO(raw), delimiter="\t", quoting=csv.QUOTE_NONE)
    header = next(reader, [])
    required = {
        "map", "unit", "index", "name", "n_voxels", "n_valid",
        "mean", "sd", "median", "reference", "reference_offset_ppm",
    }
    if len(set(header)) != len(header) or not required <= set(header):
        raise ValueError("Regional QSM TSV has missing or duplicate columns")
    columns = {name: index for index, name in enumerate(header)}
    rows = []
    labels = set()
    provenance = set()
    for line_number, fields in enumerate(reader, start=2):
        if not fields:
            continue
        if len(fields) <= columns["map"]:
            raise ValueError(f"Regional QSM TSV row {line_number} is incomplete")
        if fields[columns["map"]] != "Chimap":
            continue
        if len(fields) != len(header):
            raise ValueError(f"Regional QSM TSV row {line_number} is incomplete")
        values = dict(zip(header, fields))
        try:
            row = _RegionRow(
                index=int(values["index"]), name=values["name"],
                n_voxels=int(values["n_voxels"]), n_valid=int(values["n_valid"]),
                mean=float(values["mean"]), sd=float(values["sd"]),
                median=float(values["median"]),
            )
            reference = values["reference"] or None
            offset_text = values["reference_offset_ppm"]
            offset = float(offset_text) if offset_text else None
        except ValueError as error:
            raise ValueError(f"Regional QSM TSV row {line_number} has invalid numbers") from error
        if values["unit"] != "ppm":
            raise ValueError("Regional QSM Chimap rows must use ppm")
        if not all(math.isfinite(value) for value in (row.mean, row.sd, row.median)):
            raise ValueError("Regional QSM statistics must be finite")
        if offset is not None and not math.isfinite(offset):
            raise ValueError("Regional QSM reference offset must be finite when recorded")
        if row.index <= 0 or not row.name.strip() or row.index in labels:
            raise ValueError("Regional QSM labels must be named, positive and unique")
        if not 0 < row.n_valid <= row.n_voxels or row.sd < 0:
            raise ValueError("Regional QSM counts or standard deviation are invalid")
        labels.add(row.index)
        provenance.add((reference, offset))
        rows.append(row)
    if not rows:
        raise ValueError("Regional QSM TSV has no Chimap ppm rows")
    if len(provenance) != 1:
        raise ValueError("Regional QSM TSV mixes native reference provenance")
    reference, offset = provenance.pop()
    return _RegionalTable(tuple(rows), input_variant, requested_reference, reference, offset)


def _order_sections(
    rows: tuple[_RegionRow, ...],
) -> tuple[tuple[str, tuple[_RegionRow, ...]], ...]:
    deep_gray = sorted(
        (row for row in rows if row.index in _DEEP_GRAY_RANK),
        key=lambda row: _DEEP_GRAY_RANK[row.index],
    )
    other = sorted(
        (row for row in rows if row.index not in _DEEP_GRAY_RANK),
        key=lambda row: (_OTHER_SYNTHSEG_RANK.get(row.index, len(OTHER_SYNTHSEG_LABELS)), row.index),
    )
    sections = []
    if deep_gray:
        sections.append(("Deep gray matter / subcortical", tuple(deep_gray)))
    if other:
        sections.append(("Other brain structures", tuple(other)))
    return tuple(sections)


def _render_pages(table: _RegionalTable) -> tuple[np.ndarray, ...]:
    from matplotlib import font_manager
    from PIL import Image, ImageDraw, ImageFont

    width, height = 1600, 1800
    margin = 56
    font_path = font_manager.findfont("DejaVu Sans Mono")
    font = ImageFont.truetype(font_path, 22)
    meta_font = ImageFont.truetype(font_path, 20)
    title_font = ImageFont.truetype(font_path, 32)
    line_height = 28
    meta_line_height = 26

    def wrap(text, available_width, active_font=font):
        return textwrap.wrap(
            text, width=max(1, int(available_width / active_font.getlength("M"))),
        ) or [""]

    offset = (
        f"{table.reference_offset_ppm:.6f} ppm"
        if table.reference_offset_ppm is not None else "not recorded"
    )
    captions = [
        f"Input variant: {table.input_variant}",
        f"Requested QSM reference: {table.requested_reference}",
        f"Native QSM reference: {table.reference or 'not recorded'}",
        f"Native reference offset: {offset}",
    ]
    caption_lines = [
        line for caption in captions for line in wrap(caption, width - 2 * margin, meta_font)
    ]
    table_top = 78 + len(caption_lines) * meta_line_height + 16
    header_height = 42
    body_top = table_top + header_height
    body_bottom = height - 116
    section_height = 34

    sections = _order_sections(table.rows)
    id_width = max(2, max(len(str(row.index)) for row in table.rows))
    prefix_width = int(font.getlength("M" * (id_width + 2)))
    name_width = max(60, 660 - prefix_width)
    section_layouts = []
    for section_title, section_rows in sections:
        row_layouts = []
        for row in section_rows:
            wrapped_name = wrap(row.name, name_width, font)
            indent = " " * (id_width + 2)
            lines = [
                f"{row.index:>{id_width}}  {wrapped_name[0]}",
                *(f"{indent}{part}" for part in wrapped_name[1:]),
            ]
            row_height = max(38, len(lines) * line_height + 10)
            if body_top + section_height + row_height > body_bottom:
                raise ValueError("Regional QSM label or reference is too long for a report page")
            row_layouts.append((row, lines, row_height))
        section_layouts.append((section_title, row_layouts))

    groups: list[list[tuple[str, object]]] = [[]]
    y = body_top
    for section_title, row_layouts in section_layouts:
        first_row_height = row_layouts[0][2]
        if groups[-1] and y + section_height + first_row_height > body_bottom:
            groups.append([])
            y = body_top
        groups[-1].append(("section", section_title))
        y += section_height
        for layout in row_layouts:
            if y + layout[2] > body_bottom:
                groups.append([])
                y = body_top
                groups[-1].append(("section", f"{section_title} (cont.)"))
                y += section_height
            groups[-1].append(("row", layout))
            y += layout[2]

    pages = []
    for page_index, group in enumerate(groups, start=1):
        image = Image.new("L", (width, height), _BG_FILL)
        draw = ImageDraw.Draw(image)
        draw.text((margin, 32), "Regional QSM table", font=title_font, fill=_TITLE_FILL)
        for index, line in enumerate(caption_lines):
            draw.text(
                (margin, 78 + index * meta_line_height),
                line,
                font=meta_font,
                fill=_META_FILL,
            )
        draw.rectangle((margin, table_top, width - margin, body_top), fill=_HEADER_BG)
        draw.text(
            (margin + 8, table_top + 9),
            "Label / SynthSeg region",
            font=font,
            fill=_HEADER_FILL,
        )
        for x, title in (
            (920, "Mean ppm"), (1110, "SD ppm"),
            (1315, "Median ppm"), (width - margin - 8, "Valid/total"),
        ):
            draw.text((x, table_top + 9), title, anchor="ra", font=font, fill=_HEADER_FILL)
        draw.line((margin, body_top, width - margin, body_top), fill=_HEADER_RULE, width=1)
        y = body_top
        for kind, item in group:
            if kind == "section":
                draw.rectangle(
                    (margin, y + 1, width - margin, y + section_height),
                    fill=_SECTION_BG,
                )
                draw.text(
                    (margin + 8, y + 6),
                    item,
                    font=meta_font,
                    fill=_SECTION_FILL,
                )
                y += section_height
                draw.line((margin, y, width - margin, y), fill=_HEADER_RULE, width=1)
                continue
            row, lines, row_height = item
            for index, line in enumerate(lines):
                draw.text(
                    (margin + 8, y + 6 + index * line_height),
                    line,
                    font=font,
                    fill=_ROW_FILL,
                )
            for x, value in (
                (920, f"{row.mean:.6f}"), (1110, f"{row.sd:.6f}"),
                (1315, f"{row.median:.6f}"), (width - margin - 8, f"{row.n_valid}/{row.n_voxels}"),
            ):
                draw.text((x, y + 6), value, anchor="ra", font=font, fill=_ROW_FILL)
            y += row_height
            draw.line((margin, y, width - margin, y), fill=_ROW_RULE, width=1)
        draw.text(
            (margin, height - 102),
            "Native Chimap statistics; no values recomputed.",
            font=meta_font,
            fill=_FOOTER_FILL,
        )
        draw.text(
            (margin, height - 74),
            "QSMxT excludes zero/nonfinite voxels and regions without valid values.",
            font=meta_font,
            fill=_FOOTER_FILL,
        )
        draw.text(
            (margin, height - 46),
            f"Page {page_index}/{len(groups)}",
            font=meta_font,
            fill=_FOOTER_FILL,
        )
        pages.append((np.asarray(image, dtype=np.uint32) * 4095 // 255).astype(np.uint16))
    return tuple(pages)
