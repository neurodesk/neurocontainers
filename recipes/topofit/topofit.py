#!/usr/bin/env python3
"""OpenRecon image adapter and standalone launcher for BrainNet TopoFit."""

from __future__ import annotations

import argparse
import base64
import copy
import json
import logging
import os
import re
import traceback
import uuid
from dataclasses import asdict
from pathlib import Path

import constants
import ismrmrd
import mrdhelper
import nibabel as nib
import numpy as np
from topofit_core import (
    MODEL_PRESETS,
    RESEARCH_WARNING,
    TopoFitOptions,
    mrd_lps_to_nifti_ras_affine,
    run_topofit_workflow,
    validate_options,
)
from topofit_geometry import SIEMENS_PLANE_ORDERS, siemens_plane_orientation
from topofit_regions import REGIONS

WORKSPACE = Path(os.environ.get("TOPOFIT_OPENRECON_WORKSPACE", "/tmp/share/topofit"))
SEND_CHUNK_SIZE = 64
DEFAULTS = {
    "sendoriginal": True,
    "tfdevice": "cuda",
    "tfmodel": "t1w_1mm",
    "tfconform": True,
    "tfflatpatches": False,
    "tfsulcalmiddepth": False,
    "tfsulcalthreshold": 0.1,
    "tfoverlaythickness": 1,
}
MP2RAGE_IDENTITY_META_KEYS = (
    "SeriesDescription",
    "SequenceDescription",
    "ProtocolName",
    "SequenceName",
    "ImageComments",
    "ImageComment",
    "ImageType",
    "DicomImageType",
    "ImageTypeValue4",
)
# Per-image contrast keys use only structured contrast identifiers (excluding
# scan-level ProtocolName/SequenceName and free-text ImageComments) so an
# MP2RAGE protocol or comment mentioning UNI-DEN cannot misclassify INV1/INV2/UNI.
MP2RAGE_CONTRAST_META_KEYS = (
    "SeriesDescription",
    "SequenceDescription",
    "ImageType",
    "DicomImageType",
    "ImageTypeValue4",
)
MP2RAGE_NON_UNIDEN_TOKENS = ("inv1", "inv2", "t1map", "t1images")


def _config_value(config, key: str, default, value_type: str):
    try:
        return mrdhelper.get_json_config_param(
            config, key, default=default, type=value_type
        )
    except Exception:
        if isinstance(config, dict):
            parameters = config.get("parameters", config)
            if isinstance(parameters, dict):
                return parameters.get(key, default)
        return default


def _config_bool(config, key: str, default: bool) -> bool:
    value = _config_value(config, key, default, "bool")
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    return bool(value)


def _config_int(config, key: str, default: int) -> int:
    value = _config_value(config, key, default, "int")
    try:
        return int(value)
    except (TypeError, ValueError):
        raise ValueError(f"{key} must be an integer, got {value!r}") from None


def _config_float(config, key: str, default: float) -> float:
    value = _config_value(config, key, default, "float")
    try:
        return float(value)
    except (TypeError, ValueError):
        raise ValueError(f"{key} must be a number, got {value!r}") from None


def _meta_from_image(image) -> ismrmrd.Meta:
    attribute_string = getattr(image, "attribute_string", "")
    if not attribute_string:
        return ismrmrd.Meta()
    try:
        return ismrmrd.Meta.deserialize(attribute_string)
    except Exception:
        logging.warning(
            "Could not deserialize source MRD metadata; using a new Meta block"
        )
        return ismrmrd.Meta()


def _copy_meta(image) -> ismrmrd.Meta:
    source = _meta_from_image(image)
    try:
        return ismrmrd.Meta.deserialize(source.serialize())
    except Exception:
        output = ismrmrd.Meta()
        for key in source.keys():
            try:
                output[key] = source[key]
            except Exception:
                pass
        return output


def _meta_text(meta: ismrmrd.Meta, key: str) -> str:
    try:
        value = meta.get(key)
    except Exception:
        return ""
    if isinstance(value, (list, tuple)):
        value = value[0] if value else ""
    return str(value or "").strip()


def _normalized_identity_text(value) -> str:
    """Normalize scanner labels so UNI-DEN, UNI_DEN, and UNIDEN compare alike."""

    if isinstance(value, (list, tuple)):
        value = " ".join(str(item) for item in value)
    return re.sub(r"[^a-z0-9]+", "", str(value or "").lower())


def _decode_ice_minihead(raw: str) -> tuple[str, str] | None:
    if not raw:
        return None
    try:
        payload = base64.b64decode(raw, validate=True)
    except Exception:
        return None
    try:
        return payload.decode("utf-8"), "utf-8"
    except UnicodeDecodeError:
        return payload.decode("latin-1"), "latin-1"


def _minihead_string_value(minihead: str, key: str) -> str:
    match = re.search(
        rf'<ParamString\."{re.escape(key)}">\s*\{{\s*"((?:""|[^"])*)"\s*\}}',
        minihead,
    )
    return match.group(1).replace('""', '"').strip() if match else ""


def _minihead_array_values(minihead: str, key: str) -> list[str]:
    match = re.search(
        rf'^[ \t]*<ParamArray\."{re.escape(key)}">\s*\{{(.*?)^[ \t]*\}}[ \t\r]*$',
        minihead,
        flags=re.DOTALL | re.MULTILINE,
    )
    if not match:
        return []
    return [
        token.replace('""', '"').strip()
        for token in re.findall(
            r'^[ \t]*\{\s*"((?:""|[^"])*)"\s*\}[ \t\r]*$',
            match.group(1),
            flags=re.MULTILINE,
        )
        if token.strip()
    ]


def _source_series_uid(image) -> str:
    meta = _meta_from_image(image)
    uid = _meta_text(meta, "SeriesInstanceUID")
    if uid:
        return uid
    decoded = _decode_ice_minihead(_meta_text(meta, "IceMiniHead"))
    if decoded:
        return _minihead_string_value(decoded[0], "SeriesInstanceUID")
    return ""


def _image_identity_values(
    image, keys: tuple[str, ...] = MP2RAGE_IDENTITY_META_KEYS
) -> list[str]:
    meta = _meta_from_image(image)
    values = []
    for key in keys:
        try:
            value = meta.get(key)
        except Exception:
            continue
        if isinstance(value, (list, tuple)):
            values.extend(str(item) for item in value if item is not None)
        elif value is not None:
            values.append(str(value))
    decoded = _decode_ice_minihead(_meta_text(meta, "IceMiniHead"))
    if decoded:
        minihead = decoded[0]
        for key in keys:
            embedded = _minihead_string_value(minihead, key)
            if embedded:
                values.append(embedded)
            values.extend(_minihead_array_values(minihead, key))
    return values


def _is_mp2rage_uni_den(contrast_values: list[str]) -> bool:
    has_uniden = any("uniden" in value for value in contrast_values)
    if not has_uniden:
        return False
    has_conflict = any(
        token in value
        for value in contrast_values
        for token in MP2RAGE_NON_UNIDEN_TOKENS
    )
    return not has_conflict


def _select_anatomical_input_images(images):
    """For an MP2RAGE stream, retain only its denoised uniform contrast."""

    images = list(images)
    detection_identities = [
        [
            _normalized_identity_text(value)
            for value in _image_identity_values(image, MP2RAGE_IDENTITY_META_KEYS)
        ]
        for image in images
    ]
    if not any(
        "mp2rage" in value for values in detection_identities for value in values
    ):
        return images

    contrast_identities = [
        [
            _normalized_identity_text(value)
            for value in _image_identity_values(image, MP2RAGE_CONTRAST_META_KEYS)
        ]
        for image in images
    ]
    selected = [
        image
        for image, values in zip(images, contrast_identities)
        if _is_mp2rage_uni_den(values)
    ]
    if not selected:
        raise ValueError(
            "MP2RAGE input was detected, but no UNI-DEN contrast was received"
        )
    logging.info(
        "MP2RAGE input detected; selected %d UNI-DEN image(s) and ignored %d "
        "other MP2RAGE image(s)",
        len(selected),
        len(images) - len(selected),
    )
    return selected


def _normalized(vector) -> np.ndarray | None:
    value = np.asarray(vector, dtype=float)
    if value.shape != (3,) or not np.all(np.isfinite(value)):
        return None
    norm = float(np.linalg.norm(value))
    if norm < 1e-8:
        return None
    return value / norm


def _meta_vector(meta: ismrmrd.Meta, key: str) -> np.ndarray | None:
    try:
        value = meta.get(key)
    except Exception:
        return None
    if value is None:
        return None
    if isinstance(value, str):
        value = value.replace("\\", " ").replace(",", " ").split()
    try:
        vector = _normalized(value)
    except (TypeError, ValueError):
        vector = None
    if vector is None:
        logging.warning("Ignoring invalid %s MRD metadata vector: %r", key, value)
    return vector


def _image_directions(image) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Return pixel-axis directions, preferring post-reconstruction metadata."""

    header = image.getHead()
    meta = _meta_from_image(image)
    meta_read_dir = _meta_vector(meta, "ImageRowDir")
    meta_phase_dir = _meta_vector(meta, "ImageColumnDir")
    read_dir = meta_read_dir
    phase_dir = meta_phase_dir
    if meta_read_dir is None:
        read_dir = _normalized(header.read_dir)
    if meta_phase_dir is None:
        phase_dir = _normalized(header.phase_dir)
    slice_dir = _meta_vector(meta, "ImageSliceNormDir")
    if slice_dir is None and meta_read_dir is not None and meta_phase_dir is not None:
        slice_dir = _normalized(np.cross(read_dir, phase_dir))
    if slice_dir is None:
        slice_dir = _normalized(header.slice_dir)
    if read_dir is None or phase_dir is None:
        raise ValueError("MRD image is missing valid in-plane direction vectors")
    if slice_dir is None:
        slice_dir = _normalized(np.cross(read_dir, phase_dir))
    if slice_dir is None:
        raise ValueError("MRD image is missing a valid slice direction vector")
    return read_dir, phase_dir, slice_dir


def _ordered_images(images):
    headers = [image.getHead() for image in images]
    _, _, slice_axis = _image_directions(images[0])
    if slice_axis is None and len(headers) > 1:
        slice_axis = _normalized(
            np.asarray(headers[-1].position) - np.asarray(headers[0].position)
        )
    if slice_axis is None:
        slice_axis = np.asarray([0.0, 0.0, 1.0])

    order = sorted(
        range(len(images)),
        key=lambda index: (
            float(np.dot(np.asarray(headers[index].position, dtype=float), slice_axis)),
            int(getattr(headers[index], "image_index", index)),
        ),
    )
    return [images[index] for index in order], slice_axis


def _slice_spacing(headers, slice_axis: np.ndarray, fallback: float) -> float:
    if len(headers) < 2:
        return fallback
    positions = [np.asarray(header.position, dtype=float) for header in headers]
    if any(
        position.shape != (3,) or not np.all(np.isfinite(position))
        for position in positions
    ):
        raise ValueError("MRD slice positions must contain three finite values")
    locations = sorted(float(np.dot(position, slice_axis)) for position in positions)
    differences = np.diff(locations)
    if np.any(differences <= 1e-4):
        raise ValueError("MRD series contains duplicate or unresolved slice positions")
    spacing = float(np.median(differences))
    if not np.allclose(differences, spacing, rtol=0.05, atol=0.05):
        raise ValueError(
            f"MRD series has irregular slice spacing: {differences.tolist()}"
        )
    return spacing


def _mrd_series_to_nifti(images) -> tuple[list, np.ndarray, np.ndarray]:
    """Validate one MRD image series and return ordered images, data, and affine."""

    if len(images) < 2:
        raise ValueError("TopoFit requires a 3D image series with at least two slices")
    ordered, slice_axis = _ordered_images(images)
    planes = []
    expected_shape = None
    for index, image in enumerate(ordered):
        plane = np.squeeze(np.asarray(image.data))
        if np.iscomplexobj(plane):
            plane = np.abs(plane)
        if plane.ndim != 2:
            raise ValueError(
                f"source image {index} must contain one 2D plane, "
                f"got shape {plane.shape}"
            )
        if expected_shape is None:
            expected_shape = plane.shape
        elif plane.shape != expected_shape:
            raise ValueError(
                f"source image shapes differ: expected {expected_shape}, "
                f"got {plane.shape}"
            )
        planes.append(np.asarray(plane, dtype=np.float32))

    header = ordered[0].getHead()
    matrix = np.asarray(header.matrix_size, dtype=float)
    field_of_view = np.asarray(header.field_of_view, dtype=float)
    if matrix.shape != (3,) or field_of_view.shape != (3,):
        raise ValueError(
            "MRD matrix_size and field_of_view must each have three values"
        )
    if (
        matrix[0] <= 0
        or matrix[1] <= 0
        or field_of_view[0] <= 0
        or field_of_view[1] <= 0
    ):
        raise ValueError("MRD in-plane matrix and field of view must be positive")
    data_matrix = (int(expected_shape[1]), int(expected_shape[0]))
    header_matrix = (int(matrix[0]), int(matrix[1]))
    if header_matrix != data_matrix:
        raise ValueError(
            "MRD in-plane matrix does not match its pixel data: "
            f"header={header_matrix} data={data_matrix}"
        )

    fallback_spacing = (
        float(field_of_view[2] / matrix[2])
        if matrix[2] > 1
        else float(field_of_view[2])
    )
    if fallback_spacing <= 0:
        fallback_spacing = 1.0
    spacing = _slice_spacing(
        [image.getHead() for image in ordered], slice_axis, fallback_spacing
    )
    voxel_size = (field_of_view[0] / matrix[0], field_of_view[1] / matrix[1], spacing)
    read_dir, phase_dir, _ = _image_directions(ordered[0])
    affine = mrd_lps_to_nifti_ras_affine(
        header.position,
        read_dir,
        phase_dir,
        slice_axis,
        voxel_size,
        (expected_shape[1], expected_shape[0]),
    )
    volume_yxz = np.stack(planes, axis=2)
    volume_xyz = np.ascontiguousarray(volume_yxz.transpose((1, 0, 2)))
    return ordered, volume_xyz, affine


def _series_description(image, fallback: str) -> str:
    meta = _meta_from_image(image)
    return (
        _meta_text(meta, "SeriesDescription")
        or _meta_text(meta, "SequenceDescription")
        or fallback
    )


def _derived_series_description(
    source_image, suffix: str, fallback: str = "mprage"
) -> str:
    base = _series_description(source_image, fallback)
    max_base = max(0, 64 - len(suffix))
    return f"{base[:max_base]}{suffix}"[:64]


def _region_series_label(region_id: str) -> str:
    """Return a concise scanner-friendly ROI label such as ROI_V1 or ROI."""
    token = region_id.split(":", 1)[-1]
    if token.startswith("lobe-"):
        token = token[len("lobe-"):]
    token = re.sub(r"[^A-Za-z0-9_]+", "_", token).strip("_")
    if 1 <= len(token) <= 12:
        return f"ROI_{token}"
    return "ROI"


def _sanitize_minihead_text(value: str) -> str:
    return re.sub(r"[\x00-\x1f\x7f]+", " ", str(value)).replace('"', "'").strip()


def _matching_brace_offset(text: str, open_index: int) -> int | None:
    in_string = False
    depth = 0
    index = open_index
    length = len(text)
    while index < length:
        ch = text[index]
        if ch == '"':
            if in_string and index + 1 < length and text[index + 1] == '"':
                index += 2
                continue
            in_string = not in_string
        elif not in_string:
            if ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    return index
        index += 1
    return None


def _minihead_insertion_offset(minihead: str) -> int | None:
    """Return the index inside the root XProtocol / ParamMap block for appends.

    Handles both `<XProtocol> { <ParamMap.""> { ... } }` and
    `<XProtocol> <ParamMap."DICOM"> { ... } </XProtocol>` layouts.
    """
    # Prefer the first top-level <ParamMap."..."> { ... } block (e.g. "" or "DICOM").
    param_map_match = re.search(r'<ParamMap\."[^"]*">\s*\{', minihead)
    if param_map_match:
        close_index = _matching_brace_offset(minihead, param_map_match.end() - 1)
        if close_index is not None:
            return close_index
    root_brace_match = re.search(r"<XProtocol>\s*\{", minihead)
    if root_brace_match:
        return _matching_brace_offset(minihead, root_brace_match.end() - 1)
    close_tag = minihead.rfind("</XProtocol>")
    if close_tag != -1:
        return close_tag
    return None


def _insert_minihead_param(minihead: str, entry: str) -> str:
    line_ending = "\r\n" if "\r\n" in minihead else "\n"
    offset = _minihead_insertion_offset(minihead)
    if offset is None:
        return minihead.rstrip() + f"{line_ending}{entry}{line_ending}"
    prefix = minihead[:offset].rstrip(" \t")
    if not prefix.endswith(("\n", "\r")):
        prefix += line_ending
    return f"{prefix}  {entry}{line_ending}{minihead[offset:]}"


def _encode_safe_for(value: str, encoding: str) -> str:
    try:
        value.encode(encoding)
        return value
    except UnicodeEncodeError:
        return value.encode(encoding, errors="replace").decode(encoding)


def _replace_or_insert_minihead_string(
    minihead: str, name: str, value: str, encoding: str = "utf-8"
) -> tuple[str, bool]:
    clean = _encode_safe_for(_sanitize_minihead_text(value), encoding)
    if not clean:
        return minihead, False
    pattern = re.compile(
        rf'(<ParamString\."{re.escape(name)}">\s*\{{\s*)(?:"(?:""|[^"])*"|[^"\}}]*)(\s*\}})'
    )
    matches = list(pattern.finditer(minihead))
    replacement_literal = f'"{clean}"'
    if matches:
        updated = pattern.sub(
            lambda m: f"{m.group(1)}{replacement_literal}{m.group(2)}",
            minihead,
        )
        return updated, updated != minihead
    return (
        _insert_minihead_param(minihead, f'<ParamString."{name}">\t{{ "{clean}" }}'),
        True,
    )


def _replace_or_insert_minihead_long(
    minihead: str, name: str, value: int
) -> tuple[str, bool]:
    value_text = str(int(value))
    pattern = re.compile(
        rf'(<ParamLong\."{re.escape(name)}">\s*\{{\s*)(-?\d*)(\s*\}})'
    )
    matches = list(pattern.finditer(minihead))
    if matches:
        updated = pattern.sub(
            lambda m: f"{m.group(1)}{value_text}{m.group(3)}",
            minihead,
        )
        return updated, updated != minihead
    return (
        _insert_minihead_param(minihead, f'<ParamLong."{name}">\t{{ {value_text} }}'),
        True,
    )


def _replace_minihead_array_or_string(
    minihead: str,
    name: str,
    tokens: list[str],
    string_value: str,
    encoding: str = "utf-8",
) -> tuple[str, bool]:
    clean_tokens = [
        _encode_safe_for(_sanitize_minihead_text(t), encoding)
        for t in tokens
        if _sanitize_minihead_text(t)
    ]
    array_pattern = re.compile(
        rf'^[ \t]*<ParamArray\."{re.escape(name)}">\s*\{{.*?^[ \t]*\}}[ \t\r]*$',
        flags=re.DOTALL | re.MULTILINE,
    )
    if array_pattern.search(minihead) and clean_tokens:
        line_ending = "\r\n" if "\r\n" in minihead else "\n"
        token_lines = line_ending.join(f'    {{ "{t}" }}' for t in clean_tokens)

        def replace_block(match):
            block = match.group(0)
            block = re.sub(
                r"(<DefaultSize>\s*)\d+",
                rf"\g<1>{len(clean_tokens)}",
                block,
            )
            token_pattern = re.compile(
                r'^[ \t]*\{\s*"(?:""|[^"])*"\s*\}[ \t]*(?:\r?\n|$)',
                flags=re.MULTILINE,
            )
            if token_pattern.search(block):
                first = True

                def _sub_token(m):
                    nonlocal first
                    if first:
                        first = False
                        suffix = line_ending if m.group(0).endswith("\n") else ""
                        return token_lines + suffix
                    return ""

                return token_pattern.sub(_sub_token, block)
            return re.sub(
                r"(^[ \t]*\}[ \t\r]*$)",
                f"{token_lines}{line_ending}\\1",
                block,
                count=1,
                flags=re.MULTILINE,
            )

        updated = array_pattern.sub(replace_block, minihead)
        return updated, updated != minihead
    return _replace_or_insert_minihead_string(minihead, name, string_value, encoding)


def _patch_ice_minihead(
    meta: ismrmrd.Meta,
    string_fields: dict[str, str],
    *,
    long_fields: dict[str, int] | None = None,
    array_or_string_fields: dict[str, tuple[list[str], str]] | None = None,
) -> None:
    """Keep embedded Siemens IceMiniHead aligned with Meta without corrupting bytes."""
    decoded = _decode_ice_minihead(_meta_text(meta, "IceMiniHead"))
    if decoded is None:
        return
    minihead, encoding = decoded
    if "<Param" not in minihead:
        return
    changed = False
    for name, value in string_fields.items():
        if not value:
            continue
        minihead, did_change = _replace_or_insert_minihead_string(
            minihead, name, value, encoding
        )
        changed = changed or did_change
    for name, (tokens, string_value) in (array_or_string_fields or {}).items():
        minihead, did_change = _replace_minihead_array_or_string(
            minihead, name, tokens, string_value, encoding
        )
        changed = changed or did_change
    for name, value in (long_fields or {}).items():
        minihead, did_change = _replace_or_insert_minihead_long(minihead, name, value)
        changed = changed or did_change
    if changed:
        meta["IceMiniHead"] = base64.b64encode(minihead.encode(encoding)).decode("ascii")


def _strip_instance_identity(meta: ismrmrd.Meta) -> None:
    keys = {
        "SOPInstanceUID",
        "MultiFrameSOPInstanceUID",
        "PSMultiFrameSOPInstanceUID",
        "PSSeriesInstanceUID",
    }
    for key in list(meta.keys()):
        if key in keys or key.startswith("ReferencedImageSequence"):
            try:
                del meta[key]
            except Exception:
                pass


def _stamp_output(
    output,
    source,
    series_index: int,
    image_index: int,
    series_uid: str,
    series_description: str,
    processing_history: list[str],
    warning: str = "",
    details: str = "",
    *,
    header=None,
    sequence_description_additional: str | None = None,
    product_token: str | None = None,
    update_sequence_identity: bool = False,
) -> None:
    explicit_header = header is not None
    header = copy.copy(source.getHead() if header is None else header)
    header.data_type = output.data_type
    if update_sequence_identity or header.image_type == 0:
        header.image_type = ismrmrd.IMTYPE_MAGNITUDE
    header.image_series_index = series_index
    header.image_index = image_index + 1
    if not explicit_header:
        header.slice = image_index
    output.setHead(header)

    meta = _copy_meta(source)
    _strip_instance_identity(meta)
    series_description = _sanitize_minihead_text(series_description)[:64]
    uid_tail = series_uid.rsplit(".", 1)[-1][-8:]
    series_grouping = f"{series_description[:38]}_{series_index}_{uid_tail}"
    sop_uid = _new_series_uid()
    storage_counters = {
        "NumberInSeries": image_index + 1,
        "ChronSliceNo": image_index,
        "SliceNo": image_index,
        "IsmrmrdSliceNo": image_index,
        "AnatomicalSliceNo": image_index,
        "ProtocolSliceNumber": image_index,
    }
    meta["DataRole"] = "Image"
    meta["ImageProcessingHistory"] = processing_history
    meta["Keep_image_geometry"] = 1
    meta["SeriesInstanceUID"] = series_uid
    meta["SOPInstanceUID"] = sop_uid
    meta["SeriesDescription"] = series_description
    meta["SeriesNumberRangeNameUID"] = series_grouping
    for key, value in storage_counters.items():
        meta[key] = str(value)
    if update_sequence_identity:
        meta["SequenceDescription"] = series_description
        meta["ProtocolName"] = series_description
        if sequence_description_additional:
            meta["SequenceDescriptionAdditional"] = sequence_description_additional
        array_or_string_fields: dict[str, tuple[list[str], str]] = {}
        minihead_strings = {
            "SeriesDescription": series_description,
            "SequenceDescription": series_description,
            "ProtocolName": series_description,
            "SequenceDescriptionAdditional": sequence_description_additional or "",
            "SeriesNumberRangeNameUID": series_grouping,
            "SeriesInstanceUID": series_uid,
            "SOPInstanceUID": sop_uid,
        }
        if product_token:
            image_type = f"DERIVED\\PRIMARY\\M\\{product_token}"
            meta["ImageType"] = image_type
            meta["DicomImageType"] = image_type
            meta["ImageTypeValue3"] = "M"
            meta["ImageTypeValue4"] = product_token
            meta["ComplexImageComponent"] = "MAGNITUDE"
            minihead_strings["ComplexImageComponent"] = "MAGNITUDE"
            array_or_string_fields["ImageType"] = (
                ["DERIVED", "PRIMARY", "M", product_token],
                image_type,
            )
            array_or_string_fields["ImageTypeValue3"] = (["M"], "M")
            array_or_string_fields["ImageTypeValue4"] = (
                [product_token],
                product_token,
            )
        _patch_ice_minihead(
            meta,
            minihead_strings,
            long_fields=storage_counters,
            array_or_string_fields=array_or_string_fields,
        )
    else:
        _patch_ice_minihead(
            meta,
            {
                "SeriesDescription": series_description,
                "SeriesNumberRangeNameUID": series_grouping,
                "SeriesInstanceUID": series_uid,
                "SOPInstanceUID": sop_uid,
            },
            long_fields=storage_counters,
        )
    if warning:
        comment = f"{warning}; {details}" if details else warning
        meta["ImageComment"] = comment
        meta["ImageComments"] = comment
        meta["TopoFitStatus"] = "SURFACE_READY_RESEARCH_ONLY"
        meta["TopoFitPrescriptionStatus"] = "WITHHELD"
        meta["BurnedInAnnotation"] = "YES"
        meta["WindowCenter"] = "2048"
        meta["WindowWidth"] = "4096"
    output.attribute_string = meta.serialize()


def _new_series_uid() -> str:
    return f"2.25.{uuid.uuid4().int}"


def _clone_original_series(images, series_index: int) -> list:
    series_uid = _new_series_uid()
    description = _derived_series_description(images[0], "_original")
    output = []
    for index, source in enumerate(images):
        clone = ismrmrd.Image.from_array(
            np.array(source.data, copy=True), transpose=False
        )
        _stamp_output(
            clone,
            source,
            series_index,
            index,
            series_uid,
            description,
            ["PYTHON", "TOPOFIT", "ORIGINAL"],
        )
        output.append(clone)
    return output


def _format_flat_patch_comment(flat_patches) -> str:
    parts = []
    for patch_id, patch in flat_patches.items():
        center = ",".join(f"{value:.2f}" for value in patch.center_lph_mm)
        orientation = siemens_plane_orientation(patch.normal_lph)
        parts.append(
            f"TopoFit patch {patch_id} {patch.surface} LPH_mm center=({center}) "
            f"plane={orientation.primary_text} in_plane_rotation=unknown "
            f"area_mm2={patch.area_mm2:.1f} rms_mm={patch.rms_distance_mm:.3f}"
        )
        if sum(len(part) + 2 for part in parts) > 8000:
            parts.pop()
            parts.append("See TopoFit_table for all patch coordinates and plane angles.")
            break
    return "; ".join(parts)


def _render_patch_report_pages(flat_patches) -> list[np.ndarray]:
    from PIL import Image, ImageDraw, ImageFont

    width, height = 1200, 900
    margin, line_height, rows_per_page = 24, 28, 22
    font = ImageFont.load_default(size=18)
    rows, angle_rows = [], []
    for patch_id, patch in flat_patches.items():
        orientation = siemens_plane_orientation(patch.normal_lph)
        rows.append((
            patch_id,
            *(f"{value:.2f}" for value in patch.center_lph_mm),
            orientation.primary_text,
            f"{patch.area_mm2:.1f}", f"{patch.rms_distance_mm:.3f}",
            f"{patch.score:.3f}",
        ))
        angle_rows.append((patch_id, *(pair.degree_pair_text for pair in orientation.variants)))
    batch_count = max(1, (len(rows) + rows_per_page - 1) // rows_per_page)
    page_count = batch_count * (2 if rows else 1)
    pages = []
    main_headers = (
        "Patch", "L mm", "P mm", "H mm", "Siemens plane", "Area mm2", "RMS mm", "Score"
    )
    angle_headers = ("Patch", *(">".join(order) for order in SIEMENS_PLANE_ORDERS))
    for batch_index in range(batch_count):
        for detail in range(2 if rows else 1):
            canvas = Image.new("L", (width, height), 0)
            draw = ImageDraw.Draw(canvas)
            start = batch_index * rows_per_page
            title_lines = (
                "TopoFit cortical patches" if not detail else "TopoFit plane angles in degrees",
                "Patient LPH: +Left, +Posterior, +Head. Centers in mm; Siemens signed plane tilts."
                if not detail else "Patient LPH: +Left, +Posterior, +Head. Siemens signed plane tilts in degrees.",
                "LH/RH numbered independently, lowest score first; overlapping candidates skipped."
                if not detail else "Each column describes the same plane; cells give first, second signed angles.",
                "Score = RMS plane-fit error + radius * (1 - normal coherence). Lower is flatter."
                if not detail else "undef* = first angle undefined when base and first target components are both zero.",
                f"Page {len(pages) + 1}/{page_count}    Accepted patches: {len(rows)}    In-plane rotation: unknown",
            )
            for index, line in enumerate(title_lines):
                draw.text((margin, margin + index * line_height), line, font=font, fill=255)
            y = margin + 6 * line_height
            headers = angle_headers if detail else main_headers
            widths = (
                (84, 178, 178, 178, 178, 178, 178) if detail
                else (85, 90, 90, 90, 385, 115, 105, 92)
            )
            positions = np.cumsum((margin, *widths[:-1]))
            for x, header in zip(positions, headers):
                draw.text((int(x), y), header, font=font, fill=255)
            draw.line((margin, y + line_height - 2, width - margin, y + line_height - 2), fill=160)
            page_rows = (angle_rows if detail else rows)[start:start + rows_per_page]
            for row_index, row in enumerate(page_rows, start=1):
                for x, value in zip(positions, row):
                    draw.text((int(x), y + row_index * line_height), value, font=font, fill=240)
            if not rows:
                draw.text((margin, y + line_height), "No patch met the quality criteria.", font=font, fill=240)
            draw.text((margin, height - 2 * line_height), RESEARCH_WARNING, font=font, fill=255)
            # OpenMSK, MuscleMap, SynthSeg, QSMxT, and WhiteMatterLesions use
            # this 180-degree pre-rotation for scanner-displayed report tables.
            pages.append(np.rot90(np.asarray(canvas, dtype=np.uint16) * 16, 2).copy())
    return pages


def _patch_report_mrd_images(flat_patches, source_images, series_index: int) -> list:
    pages = _render_patch_report_pages(flat_patches)
    volume = np.stack(pages)
    page_count, height, width = volume.shape
    output = ismrmrd.Image.from_array(np.ascontiguousarray(volume), transpose=False)
    header = copy.copy(source_images[0].getHead())
    header.channels = 1
    header.matrix_size[:] = (width, height, page_count)
    header.field_of_view[:] = (float(width), float(height), float(page_count))
    header.position[:] = (0.0, 0.0, 0.0)
    header.read_dir[:] = (1.0, 0.0, 0.0)
    header.phase_dir[:] = (0.0, 1.0, 0.0)
    header.slice_dir[:] = (0.0, 0.0, 1.0)
    if hasattr(header, "patient_table_position"):
        header.patient_table_position[:] = (0.0, 0.0, 0.0)
    for field in ("slice", "contrast", "phase", "repetition", "set", "average", "flags"):
        setattr(header, field, 0)
    _stamp_output(
        output, source_images[0], series_index, 0, _new_series_uid(),
        "TopoFit_table", ["PYTHON", "TOPOFIT", "PATCH_TABLE"],
        RESEARCH_WARNING,
        "Patch centers in patient LPH mm; Siemens signed plane angles in degrees. "
        "In-plane rotation unknown. "
        "LPH = left, posterior, head, equivalent to DICOM LPS.",
        header=header,
        sequence_description_additional="TopoFit_table",
        product_token="TOPOFIT_TABLE",
        update_sequence_identity=True,
    )
    meta = _meta_from_image(output)
    stale_report_keys = {
        "IceMiniHead",
        "SOPInstanceUID",
        "DicomJson",
        "DicomEngineDimString",
        "MFInstanceNumber",
        "ImageTypeValue3",
        "SegmentSourceGeometry",
        "SegmentOutputGeometry",
        "SegmentPostProcessing",
        "SegmentPostProcessingChildRole",
        "ExamDataRole",
        "RescaleSlope",
        "RescaleIntercept",
        "RescaleType",
        "PixelPaddingValue",
        "PixelPaddingRangeLimit",
        "ImageOrientationPatient",
        "ImagePositionPatient",
        "PatientPosition",
    }
    for key in list(meta.keys()):
        if key in stale_report_keys or key.startswith("ReferencedGSPS"):
            try:
                del meta[key]
            except Exception:
                pass
    meta["DataRole"] = "Segmentation"
    meta["Keep_image_geometry"] = "0"
    meta["partition_count"] = "1"
    meta["NumberInSeries"] = "1"
    for key in ("slice_count", "NumberOfSlices", "ImagesInAcquisition"):
        meta[key] = str(page_count)
    for key in (
        "Actual3DImagePartNumber",
        "Actual3DImaPartNumber",
        "AnatomicalPartitionNo",
        "AnatomicalSliceNo",
        "ChronSliceNo",
        "SliceNo",
        "IsmrmrdSliceNo",
        "ProtocolSliceNumber",
    ):
        meta[key] = "0"
    for key, values in (
        ("ImageRowDir", header.read_dir), ("ImageColumnDir", header.phase_dir),
        ("ImageSliceNormDir", header.slice_dir), ("SlicePosLightMarker", header.position),
    ):
        meta[key] = [f"{value:.18f}" for value in values]
    meta["TopoFitPatchCount"] = str(len(flat_patches))
    meta["TopoFitCoordinateSystem"] = "LPH"
    output.attribute_string = meta.serialize()
    return [output]


def _format_sulcal_middepth_comment(sulci) -> str:
    if not sulci:
        return ""
    counts = ", ".join(
        f"{hemisphere}={sulci[hemisphere]['intersecting_voxel_count']}"
        for hemisphere in ("lh", "rh")
    )
    return f"TopoFit sulcal mid-depth research voxels: {counts}"


def _source_grid_mrd_images(
    image_path: Path,
    source_images,
    series_index: int,
    description_suffix: str,
    processing_role: str,
    details: str,
    *,
    sequence_description_additional: str,
    product_token: str,
) -> list:
    image = nib.load(str(image_path))
    volume_xyz = np.asarray(image.get_fdata(dtype=np.float32))
    if volume_xyz.shape != (
        source_images[0].data.shape[-1],
        source_images[0].data.shape[-2],
        len(source_images),
    ):
        raise ValueError(
            "TopoFit source-grid output does not match the source MRD series: "
            f"output={volume_xyz.shape} source_yx={source_images[0].data.shape[-2:]} "
            f"source_z={len(source_images)}"
        )
    volume_yxz = np.rint(volume_xyz.transpose((1, 0, 2))).astype(np.int16)
    series_uid = _new_series_uid()
    description = _derived_series_description(source_images[0], description_suffix)
    output = []
    for index, source in enumerate(source_images):
        plane = np.ascontiguousarray(volume_yxz[:, :, index])
        derived = ismrmrd.Image.from_array(
            plane[np.newaxis, np.newaxis, :, :], transpose=False
        )
        _stamp_output(
            derived,
            source,
            series_index,
            index,
            series_uid,
            description,
            ["PYTHON", "BRAINNET", "TOPOFIT", processing_role],
            RESEARCH_WARNING,
            details,
            sequence_description_additional=sequence_description_additional,
            product_token=product_token,
            update_sequence_identity=True,
        )
        output.append(derived)
    return output


def _qc_mrd_images(
    qc_path: Path,
    source_images,
    series_index: int,
    flat_patches=None,
    sulci=None,
    patch_search_enabled: bool = False,
) -> list:
    patch_comment = _format_flat_patch_comment(flat_patches or {})
    if patch_search_enabled:
        patch_comment = f"Accepted cortical patches: {len(flat_patches or {})}. " + (
            patch_comment or "No patch met the quality criteria; no prescription coordinates."
        )
    sulcal_comment = _format_sulcal_middepth_comment(sulci or {})
    return _source_grid_mrd_images(
        qc_path,
        source_images,
        series_index,
        "_topofit_surf",
        "SURFACE_QC",
        "; ".join(part for part in (patch_comment, sulcal_comment) if part),
        sequence_description_additional="TopoFit_surf",
        product_token="TOPOFIT_SURF",
    )


def _patch_qc_mrd_images(
    patch_qc_path: Path,
    source_images,
    series_index: int,
    flat_patches,
) -> list:
    details = "; ".join(
        part
        for part in (
            _format_flat_patch_comment(flat_patches),
            "TopoFit normal glyph: dot=increasing slice position, "
            "cross=decreasing slice position",
        )
        if part
    )
    return _source_grid_mrd_images(
        patch_qc_path,
        source_images,
        series_index,
        "_topofit_patches",
        "PATCH_QC",
        details,
        sequence_description_additional="TopoFit_patches",
        product_token="TOPOFIT_PATCHES",
    )


def _region_qc_mrd_images(
    region_qc_path: Path,
    source_images,
    series_index: int,
    region_id: str,
    flat_patches,
) -> list:
    region = REGIONS[region_id]
    label = _region_series_label(region_id)
    return _source_grid_mrd_images(
        region_qc_path,
        source_images,
        series_index,
        f"_topofit_{label}",
        "REGION_QC",
        f"TopoFit search region {region.id} ({region.name}) at 50% cortical depth; "
        f"fsaverage atlas estimate, not individual anatomy; "
        f"accepted cortical patches: {len(flat_patches)}",
        sequence_description_additional=f"TopoFit_{label}",
        product_token="TOPOFIT_ROI",
    )


def _send_images(connection, images, label: str) -> None:
    for start in range(0, len(images), SEND_CHUNK_SIZE):
        chunk = images[start : start + SEND_CHUNK_SIZE]
        logging.info(
            "Sending %s images %d-%d/%d",
            label,
            start + 1,
            start + len(chunk),
            len(images),
        )
        connection.send_image(chunk)


def _options_from_config(config) -> TopoFitOptions:
    patch_region = str(_config_value(config, "tfpatchregion", "cortex", "str"))
    options = TopoFitOptions(
        device=str(_config_value(config, "tfdevice", DEFAULTS["tfdevice"], "str"))
        .strip()
        .lower(),
        preset=str(_config_value(config, "tfmodel", DEFAULTS["tfmodel"], "str"))
        .strip()
        .lower(),
        conform=_config_bool(config, "tfconform", DEFAULTS["tfconform"]),
        patch_roi=(str(_config_value(config, "tfpatchroi", "", "str")).strip() or None)
        if patch_region == "roi" else None,
        patch_count=_config_int(config, "tfpatchcount", 3),
        patch_radius_mm=_config_float(config, "tfpatchradius", 10.0),
        patch_max_rms_mm=_config_float(config, "tfpatchmaxrms", 0.5),
        patch_min_area_fraction=_config_float(config, "tfpatchminarea", 0.25),
        patch_hemisphere=str(_config_value(config, "tfpatchhemisphere", "both", "str")),
        patch_search_region=patch_region,
        find_flat_patches=_config_bool(
            config, "tfflatpatches", DEFAULTS["tfflatpatches"]
        ),
        find_sulcal_middepth=_config_bool(
            config, "tfsulcalmiddepth", DEFAULTS["tfsulcalmiddepth"]
        ),
        sulcal_curvature_threshold_mm_inv=_config_float(
            config, "tfsulcalthreshold", DEFAULTS["tfsulcalthreshold"]
        ),
        overlay_thickness=_config_int(
            config,
            "tfoverlaythickness",
            DEFAULTS["tfoverlaythickness"],
        ),
    )
    validate_options(options)
    return options


def _ordered_original_images(images):
    if len(images) < 2:
        return list(images)
    try:
        ordered, _ = _ordered_images(images)
        return ordered
    except ValueError:
        return sorted(
            images,
            key=lambda image: int(getattr(image.getHead(), "image_index", 0)),
        )


def _allocate_series_index(used: set[int]) -> int:
    """Allocate the next unused unsigned 16-bit MRD image_series_index."""
    candidate = (max(used) + 1) if used else 1
    if candidate > 65535:
        candidate = 1
    for _ in range(65535):
        if candidate not in used:
            used.add(candidate)
            return candidate
        candidate = 1 if candidate >= 65535 else candidate + 1
    raise ValueError("no free 16-bit MRD image_series_index values remain")


def _group_images_by_series(
    images, *, include_image_type: bool
) -> dict[tuple, list]:
    """Group MRD images into logical series, reconciling missing optional tags.

    Images sharing a non-empty SeriesInstanceUID (such as Siemens concatenations)
    merge into one series unless they carry explicitly conflicting non-empty
    descriptions or ImageTypeValue4 contrast tokens.
    """
    uid_non_empty_desc: dict[tuple, set[str]] = {}
    uid_non_empty_token: dict[tuple, set[str]] = {}
    entries = []
    for image in images:
        header = image.getHead()
        meta = _meta_from_image(image)
        source_uid = _source_series_uid(image)
        image_type = int(header.image_type) if include_image_type else 0
        # Use explicit SeriesDescription (without SequenceDescription fallback)
        # when reconciling within a shared SeriesInstanceUID so a missing
        # SeriesDescription on some slices does not conflict with SequenceDescription.
        raw_series_desc = _meta_text(meta, "SeriesDescription")
        desc = raw_series_desc if source_uid else _series_description(image, "")
        token = _meta_text(meta, "ImageTypeValue4")
        entries.append((image, source_uid, int(header.image_series_index), image_type, desc, token))
        if source_uid:
            base_key = (source_uid, image_type)
            if desc:
                uid_non_empty_desc.setdefault(base_key, set()).add(desc)
            if token:
                uid_non_empty_token.setdefault(base_key, set()).add(token)

    groups: dict[tuple, list] = {}
    for image, source_uid, series_index, image_type, desc, token in entries:
        if source_uid:
            base_key = (source_uid, image_type)
            descs = uid_non_empty_desc.get(base_key, set())
            tokens = uid_non_empty_token.get(base_key, set())
            resolved_desc = desc if len(descs) > 1 else (next(iter(descs)) if descs else "")
            resolved_token = token if len(tokens) > 1 else (next(iter(tokens)) if tokens else "")
            key = ("uid", source_uid, image_type, resolved_desc, resolved_token)
        else:
            key = ("index", series_index, image_type, desc, token)
        groups.setdefault(key, []).append(image)
    return groups


def process(connection, config, metadata):
    """Buffer reconstructed MRD images, run TopoFit, and return QC series."""

    del metadata
    try:
        options = _options_from_config(config)
        send_original = _config_bool(config, "sendoriginal", DEFAULTS["sendoriginal"])
        received_images = []
        magnitude_images = []
        skipped = 0
        for item in connection:
            if item is None:
                break
            if not isinstance(item, ismrmrd.Image):
                skipped += 1
                continue
            received_images.append(item)
            if item.image_type not in (ismrmrd.IMTYPE_MAGNITUDE, 0):
                skipped += 1
                continue
            magnitude_images.append(item)

        if not magnitude_images:
            raise ValueError("no magnitude MRD image series was received")
        used_series_indices = {int(image.image_series_index) for image in received_images}
        selected_images = _select_anatomical_input_images(magnitude_images)
        image_groups = _group_images_by_series(selected_images, include_image_type=False)
        all_original_groups = _group_images_by_series(received_images, include_image_type=True)

        logging.info(
            "TopoFit received %d total image series (%d selected for surface "
            "reconstruction) and skipped %d non-magnitude/non-image messages",
            len(all_original_groups),
            len(image_groups),
            skipped,
        )

        # Validate selected inputs before sending anything so invalid streams
        # fail closed. Then return all received original series (including all
        # MP2RAGE contrasts such as INV1, INV2, UNI, and UNI-DEN) before
        # TopoFit runs, so the scanner keeps them even if reconstruction fails.
        volumes = []
        for group_index, images in enumerate(image_groups.values(), start=1):
            ordered, volume_xyz, affine = _mrd_series_to_nifti(images)
            source_series_index = int(ordered[0].getHead().image_series_index)
            volumes.append((group_index, source_series_index, ordered, volume_xyz, affine))

        if send_original:
            for images in all_original_groups.values():
                ordered_originals = _ordered_original_images(images)
                series_index = _allocate_series_index(used_series_indices)
                originals = _clone_original_series(ordered_originals, series_index)
                _send_images(
                    connection,
                    originals,
                    f"restamped original ({_series_description(ordered_originals[0], str(series_index))})",
                )

        for group_index, source_series_index, ordered, volume_xyz, affine in volumes:
            pending_output: list[tuple[str, list]] = []
            run_id = f"series-{source_series_index}-{group_index}-{uuid.uuid4().hex}"
            run_dir = WORKSPACE / run_id
            run_dir.mkdir(parents=True, exist_ok=False)
            input_path = run_dir / "input_mprage.nii.gz"
            nifti = nib.Nifti1Image(volume_xyz, affine)
            nifti.header.set_xyzt_units(xyz="mm", t="sec")
            nifti.set_qform(affine, code=1)
            nifti.set_sform(affine, code=1)
            nib.save(nifti, str(input_path))

            result = run_topofit_workflow(input_path, run_dir, options)
            qc_images = _qc_mrd_images(
                Path(result.qc_image),
                ordered,
                _allocate_series_index(used_series_indices),
                result.flat_patches,
                result.sulci,
                patch_search_enabled=options.find_flat_patches,
            )
            pending_output.append(("TopoFit QC", qc_images))
            if result.patch_qc_image:
                patch_qc_images = _patch_qc_mrd_images(
                    Path(result.patch_qc_image),
                    ordered,
                    _allocate_series_index(used_series_indices),
                    result.flat_patches,
                )
                pending_output.append(("TopoFit patch QC", patch_qc_images))
            if result.region_qc_image:
                region_qc_images = _region_qc_mrd_images(
                    Path(result.region_qc_image),
                    ordered,
                    _allocate_series_index(used_series_indices),
                    options.patch_search_region,
                    result.flat_patches,
                )
                pending_output.append(("TopoFit region QC", region_qc_images))
            if options.find_flat_patches:
                report_images = _patch_report_mrd_images(
                    result.flat_patches,
                    ordered,
                    _allocate_series_index(used_series_indices),
                )
                pending_output.append(("TopoFit patch table", report_images))
            # Sent per series, so a later series' failure cannot discard these.
            for label, images in pending_output:
                _send_images(connection, images, label)
            logging.info(
                "TOPOFIT_OPENRECON_RESULT status=%s elapsed_seconds=%.3f "
                "manifest=%s warning=%s",
                result.status,
                result.elapsed_seconds,
                result.manifest,
                result.warning,
            )

        connection.send_logging(
            constants.MRD_LOGGING_INFO,
            f"TopoFit completed: {len(image_groups)} series; {RESEARCH_WARNING}",
        )
    except Exception:
        message = traceback.format_exc()
        logging.error(message)
        connection.send_logging(constants.MRD_LOGGING_ERROR, message)
    finally:
        connection.send_close()


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run the same BrainNet TopoFit workflow used by the OpenRecon adapter "
            "on a NIfTI image."
        )
    )
    parser.add_argument("input", type=Path, help="Input 3D MRI in NIfTI format")
    parser.add_argument("output_dir", type=Path, help="Directory for surfaces and QC")
    parser.add_argument("--device", choices=("cuda", "cpu"), default="cuda")
    parser.add_argument("--model", choices=tuple(MODEL_PRESETS), default="t1w_1mm")
    parser.add_argument(
        "--no-conform",
        dest="conform",
        action="store_false",
        help="Require an already conformed 1 mm RAS input",
    )
    parser.add_argument(
        "--mock",
        action="store_true",
        help="Generate geometry-valid test surfaces without running BrainNet",
    )
    parser.add_argument(
        "--find-flat-patches",
        action="store_true",
        help="Find and draw ranked mid-cortical patches per hemisphere",
    )
    parser.add_argument(
        "--patch-roi", type=str,
        help="Restrict patch selection to a nonzero NIfTI mask on the input grid",
    )
    parser.add_argument("--patch-count", type=int, default=3, help="Maximum patches per hemisphere, 1-100")
    parser.add_argument("--patch-radius", type=float, default=10.0, help="Mesh-edge radius in mm, 2-20")
    parser.add_argument("--patch-max-rms", type=float, default=0.5, help="Maximum plane-fit error in mm")
    parser.add_argument("--patch-min-area", type=float, default=0.25, help="Minimum area as a fraction of pi * radius^2")
    parser.add_argument("--patch-hemisphere", choices=("both", "lh", "rh"), default="both")
    parser.add_argument(
        "--patch-region", choices=("cortex", "roi", *REGIONS), default="cortex", metavar="REGION",
        help="cortex (default), roi, or a named atlas region such as wang2015:V1, "
        "aparc:lobe-occipital or aparc:pericalcarine; see topofit_regions.REGIONS",
    )
    parser.add_argument(
        "--find-sulcal-middepth",
        action="store_true",
        help="Identify concave pial regions and select their mid-depth voxels",
    )
    parser.add_argument(
        "--sulcal-curvature-threshold",
        type=float,
        default=0.1,
        metavar="MM^-1",
        help="Minimum concave mean curvature for sulcal selection (default: 0.1)",
    )
    parser.add_argument(
        "--overlay-thickness",
        type=int,
        choices=range(4),
        default=1,
        metavar="VOXELS",
        help="In-plane surface dilation radius; 0 draws the undilated trace",
    )
    parser.set_defaults(conform=True)
    return parser.parse_args()


def main() -> int:
    args = _parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    options = TopoFitOptions(
        device=args.device,
        preset=args.model,
        conform=args.conform,
        mock=args.mock,
        find_flat_patches=args.find_flat_patches,
        patch_roi=args.patch_roi,
        patch_count=args.patch_count,
        patch_radius_mm=args.patch_radius,
        patch_max_rms_mm=args.patch_max_rms,
        patch_min_area_fraction=args.patch_min_area,
        patch_hemisphere=args.patch_hemisphere,
        patch_search_region="roi" if args.patch_roi and args.patch_region == "cortex" else args.patch_region,
        find_sulcal_middepth=args.find_sulcal_middepth,
        sulcal_curvature_threshold_mm_inv=args.sulcal_curvature_threshold,
        overlay_thickness=args.overlay_thickness,
    )
    result = run_topofit_workflow(args.input, args.output_dir, options)
    print(json.dumps(asdict(result), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
