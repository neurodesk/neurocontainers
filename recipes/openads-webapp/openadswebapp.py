#!/usr/bin/env python3
"""OpenRecon image adapter entrypoint for OpenADS (neurodesk/webapps CLI).

Supports Siemens acute stroke diffusion workflows:
- single multi-b-value diffusion series (b0 + high-b trace or >=3 directions),
- single transaction carrying both high-b DWI and inline ADC or b0 series,
- separate same-grid high-b DWI and b0/ADC series paired by StudyInstanceUID.

Roles are assigned only from explicit metadata evidence (or verified explicit
operator selection). Ambiguous, missing, non-diffusion, mismatched-grid,
mismatched-patient, or mismatched-study inputs are refused with originals
returned unchanged.
"""

from __future__ import annotations

import copy
import hashlib
import json
import logging
import re
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np

import openrecon_webapp

PROFILE_PATH = Path(__file__).resolve().with_name("openrecon_profile.json")
EVIDENCE_META_KEY = "OpenAdsEvidence"
VALID_SCAN_INPUTS = frozenset({"auto", "dwi", "b0", "adc"})
ROLE_LABELS: dict[str, str] = {"dwi": "high-b DWI", "b0": "b=0", "adc": "ADC"}

B0_MAX = float(openrecon_webapp.dwi.B0_MAX)
HIGH_B_MIN = 500.0
BVALUE_TOLERANCE = float(openrecon_webapp.dwi.BVALUE_TOLERANCE)
DERIVED_OTHER_TOKENS = frozenset({"EXP", "EADC", "FA", "COLFA", "TENSOR"})

CLINICAL_NOTICE = (
    "Research use only, not for diagnosis. Check the brain mask and stroke core "
    "mask against the original DWI and ADC images. An empty mask does not exclude "
    "acute stroke; small, brainstem, or skull-base lesions can be missed."
)
LICENSE_NOTICE = (
    "JHU Non-Profit Research Software License Agreement: non-commercial academic "
    "and non-profit research use only. Commercial use requires a separate written "
    "license agreement with The Johns Hopkins University."
)
FIXED_NOTICES = (CLINICAL_NOTICE, LICENSE_NOTICE)

_UNICODE_DASH_RE = re.compile(r"[\u2010-\u2015\u2212]")
_DATE_RE = re.compile(r"^(\d{4})[-/.]?(\d{2})[-/.]?(\d{2})$")
_NON_DIFFUSION_RE = re.compile(
    r"(?<![a-z0-9])("
    r"t1(?:w|c|ce|gd|n)?|st1w|mp2?[- ]?rage|bravo|fspgr|spgr|vibe|tfe"
    r"|t2\*|t2[- ]?star|t2s|t2(?:w|[- ]?(?:tse|fse|space|blade|propeller|haste|gre|ffe|fl2d|cube|vista))?"
    r"|flair|dark[- ]?fluid|da[- ]?fl|tirm|stir|pdw?"
    r"|swi(?:3d|2d)?|susceptib[a-z]*|swan|qsm|me2d|mffe|hemo|minip"
    r"|tof|mra|angio[a-z]*|localizer|scout|aahead[- ]?scout|survey"
    r"|b0[- ]?map|b1[- ]?map|field[- ]?map|gre[- ]?field[- ]?mapping"
    r"|bold|fmri|pwi|perf[a-z]*|dsc|dce|asl|ttp|cbf|cbv|mtt|mrs|spectro[a-z]*"
    r")(?![a-z0-9])",
    re.IGNORECASE,
)
_DERIVED_OTHER_TEXT_RE = re.compile(
    r"(?<![a-z0-9])(eadc|exp[- ]?adc|col[- ]?fa|tensor|dti[- ]?(?:fa|md|rd|ad))(?![a-z0-9])",
    re.IGNORECASE,
)
_ADC_TEXT_RE = re.compile(r"(?<![a-z0-9])d?adc(?![a-z0-9])", re.IGNORECASE)
_TRACEW_TEXT_RE = re.compile(r"(?<![a-z0-9])tracew(?![a-z0-9])", re.IGNORECASE)
_BVAL_TEXT_RE = re.compile(
    r"(?<![a-z0-9])b[=_\-\s]?(\d{1,4})(?![a-z0-9])", re.IGNORECASE
)
_GENERIC_DIFF_RE = re.compile(
    r"(?<![a-z0-9])("
    r"ep2d[- ]?diff|resolve|diff(?:usion)?|dwi(?:3d|2d)?|mddw|3scan[- ]?trace|4scan[- ]?trace|trace"
    r")(?![a-z0-9])",
    re.IGNORECASE,
)

_CTX = threading.local()


# ---------------------------------------------------------------------------
# Scalar metadata, UID, and patient identity helpers
# ---------------------------------------------------------------------------


def _is_seq(value: Any) -> bool:
    """True only for plain list/tuple containers, never XmlDate or namedtuple subclasses."""
    return type(value) in (list, tuple)


def _texts(value: Any) -> list[str]:
    if value is None:
        return []
    if _is_seq(value):
        out: list[str] = []
        for item in value:
            out.extend(_texts(item))
        return out
    text = str(value).strip()
    return [text] if text else []


def _first_text(value: Any) -> str:
    vals = _texts(value)
    return vals[0] if vals else ""


def _xml_attrs(node: Any, *names: str) -> list[Any]:
    nodes = [node] if node is not None else []
    for name in names:
        nxt: list[Any] = []
        for cur in nodes:
            val = getattr(cur, name, None)
            if val is None:
                continue
            if _is_seq(val):
                nxt.extend(x for x in val if x is not None)
            else:
                nxt.append(val)
        nodes = nxt
    return nodes


def _meta_dict(image: Any, mrd_mod: Any) -> dict[str, Any]:
    if mrd_mod is None:
        return {}
    direct = getattr(image, "meta", None)
    if isinstance(direct, dict):
        return dict(direct)
    raw = getattr(image, "attribute_string", "")
    if not raw:
        return {}
    try:
        meta = mrd_mod.Meta.deserialize(raw)
        return {k: meta[k] for k in meta.keys()}
    except Exception:
        return {}


def _norm_patient_id(raw: str) -> str:
    """Compare PatientID exactly (preserving case and internal whitespace)."""
    return raw.strip()


def _norm_patient_name(raw: str) -> str:
    parts = [re.sub(r"\s+", " ", p).strip() for p in raw.split("^")]
    while parts and not parts[-1]:
        parts.pop()
    return "^".join(parts).lower()


def _norm_date(raw: str) -> str:
    compact = re.sub(r"\s+", "", raw)
    match = _DATE_RE.match(compact)
    return (
        f"{match.group(1)}{match.group(2)}{match.group(3)}"
        if match
        else compact.lower()
    )


_PATIENT_SPECS = (
    ("patient_id", "patientID", "PatientID", _norm_patient_id),
    ("patient_name", "patientName", "PatientName", _norm_patient_name),
    ("patient_birthdate", "patientBirthdate", "PatientBirthDate", _norm_date),
)


def _read_embedded_evidence(images: list[Any], mrd_mod: Any) -> dict[str, Any]:
    if not images:
        return {}
    raw = _first_text(_meta_dict(images[0], mrd_mod).get(EVIDENCE_META_KEY))
    if not raw:
        return {}
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else {}
    except json.JSONDecodeError:
        return {}


def _check_uid_field(raw_val: Any, field_name: str, seen: set[str]) -> None:
    if _is_seq(raw_val):
        has_empty = any(x is None or not str(x).strip() for x in raw_val)
        nonempty = _texts(raw_val)
        if has_empty and nonempty:
            raise ValueError(
                f"Malformed {field_name} contains empty elements alongside a UID; "
                "refusing to process."
            )
    seen.update(_texts(raw_val))


def validate_study_uid(
    images: list[Any], metadata: Any, mrd_mod: Any, *, use_evidence: bool = True
) -> str:
    study_uids: set[str] = set()
    ev = _read_embedded_evidence(images, mrd_mod) if use_evidence else {}
    _check_uid_field(ev.get("study_uid"), "StudyInstanceUID", study_uids)
    _check_uid_field(
        _xml_attrs(metadata, "studyInformation", "studyInstanceUID"),
        "StudyInstanceUID",
        study_uids,
    )
    for im in images:
        _check_uid_field(
            _meta_dict(im, mrd_mod).get("StudyInstanceUID"),
            "StudyInstanceUID",
            study_uids,
        )
    if len(study_uids) > 1:
        raise ValueError(
            "StudyInstanceUID differs within this scan; refusing to process."
        )
    return next(iter(study_uids)) if study_uids else ""


def validate_series_uids(images: list[Any], mrd_mod: Any) -> str:
    series_uids: set[str] = set()
    for im in images:
        _check_uid_field(
            _meta_dict(im, mrd_mod).get("SeriesInstanceUID"),
            "SeriesInstanceUID",
            series_uids,
        )
    if len(series_uids) > 1:
        raise ValueError(
            "SeriesInstanceUID differs within this series; refusing to process."
        )
    return next(iter(series_uids)) if series_uids else ""


def extract_patient_ids(
    images: list[Any], metadata: Any, mrd_mod: Any, *, use_evidence: bool = True
) -> dict[str, str]:
    ev = _read_embedded_evidence(images, mrd_mod) if use_evidence else {}
    raw_pat = ev.get("patient_ids")
    ev_pat: dict[str, Any] = raw_pat if isinstance(raw_pat, dict) else {}
    found: dict[str, str] = {}
    for field, xml_key, meta_key, norm in _PATIENT_SPECS:
        raw_vals = _texts(
            [
                ev_pat.get(field),
                _xml_attrs(metadata, "subjectInformation", xml_key),
                *(_meta_dict(im, mrd_mod).get(meta_key) for im in images),
            ]
        )
        vals = {norm(v) for v in raw_vals if norm(v)}
        if len(vals) > 1:
            raise ValueError(
                "Patient details differ within this scan; refusing to process."
            )
        if vals:
            found[field] = next(iter(vals))
    return found


def compare_role_patients(role_ids: dict[str, dict[str, str]]) -> list[str]:
    roles = list(role_ids)
    for field, _, _, norm in _PATIENT_SPECS:
        present: list[tuple[str, str]] = []
        for role in roles:
            vals = {norm(v) for v in _texts(role_ids[role].get(field)) if norm(v)}
            if len(vals) > 1:
                raise ValueError(
                    f"Patient details differ within role {role}; refusing to mix scans "
                    "from different patients."
                )
            if vals:
                present.append((role, next(iter(vals))))
        if len({val for _, val in present}) > 1:
            affected = ", ".join(role for role, _ in present)
            raise ValueError(
                f"Patient details differ across roles ({affected}); refusing to mix "
                "scans from different patients."
            )
    for i, r1 in enumerate(roles):
        for r2 in roles[i + 1 :]:
            if not (set(role_ids[r1]) & set(role_ids[r2])):
                return [
                    "Patient identity could not be compared across paired scans "
                    "(no common identifier present); verify all scans belong to the "
                    "same patient."
                ]
    return []


# ---------------------------------------------------------------------------
# Per-slice diffusion metadata and per-text role classification
# ---------------------------------------------------------------------------


def _clean_text(raw: str) -> str:
    text = (
        _UNICODE_DASH_RE.sub("-", raw)
        .replace("_", " ")
        .replace("/", " ")
        .replace("\\", " ")
    )
    return re.sub(r"\s+", " ", text).strip()


def classify_single_text(raw: str) -> str:
    """Classify ONE metadata text value independently.

    Returns one of: 'non_diffusion', 'derived_other', 'adc', 'dwi', 'b0',
    'low_b', 'generic_diff', or 'unknown'. Unknown text is never positive evidence.
    """
    norm = _clean_text(raw)
    if not norm:
        return "unknown"
    if _NON_DIFFUSION_RE.search(norm):
        return "non_diffusion"
    if _DERIVED_OTHER_TEXT_RE.search(norm):
        return "derived_other"
    if _ADC_TEXT_RE.search(norm):
        return "adc"

    b_nums = [int(match.group(1)) for match in _BVAL_TEXT_RE.finditer(norm)]
    b_low = [b for b in b_nums if b <= B0_MAX]
    b_high = [b for b in b_nums if b >= HIGH_B_MIN]
    b_mid = [b for b in b_nums if B0_MAX < b < HIGH_B_MIN]
    has_tracew = bool(_TRACEW_TEXT_RE.search(norm))

    if b_low and b_high:
        return "generic_diff"
    if b_high and not b_low:
        return "dwi"
    if b_low and not b_high:
        return "b0"
    if has_tracew and not b_mid:
        return "dwi"
    if b_mid and not b_high and not b_low:
        return "low_b"
    if _GENERIC_DIFF_RE.search(norm):
        return "generic_diff"
    return "unknown"


def _frame_bvalue(frame: Any) -> float | None:
    """Read b-value from ALL multi-valued Meta entries on a slice, then IceMiniHead."""
    found: list[float] = []
    for key in openrecon_webapp.dwi.BVALUE_KEYS:
        for raw in _texts(frame.meta.get(key)):
            try:
                value = float(raw)
            except ValueError as exc:
                raise ValueError(
                    f"Invalid numeric {key} metadata value: {raw!r}"
                ) from exc
            if not np.isfinite(value) or value < 0.0:
                raise ValueError(f"Invalid {key} metadata value: {raw!r}")
            found.append(value)
    if found:
        if any(abs(val - found[0]) > BVALUE_TOLERANCE for val in found[1:]):
            raise ValueError(
                f"Conflicting b-values within slice metadata: {sorted(set(found))}"
            )
        return found[0]
    mini = openrecon_webapp.dwi._minihead_number(frame.minihead, "B_value")
    if mini is not None:
        if not np.isfinite(mini) or mini < 0.0:
            raise ValueError(f"Invalid IceMiniHead B_value: {mini!r}")
        return float(mini)
    return None


def _volume_bvalue(
    frames: list[Any], index: int, total: int, xml: Any
) -> tuple[float | None, tuple[float, float, float] | None]:
    bvalues = [_frame_bvalue(frame) for frame in frames]
    if all(value is None for value in bvalues):
        row = index
        if xml.dimension in openrecon_webapp.dwi.VOLUME_COUNTERS:
            row = frames[0].counter(xml.dimension)
        elif len(xml.table) != total:
            return None, None
        if 0 <= row < len(xml.table):
            bval, vec = xml.table[row]
            if bval < 0.0 or not np.isfinite(bval):
                raise ValueError(
                    f"Diffusion volume {index} has invalid XML b-value: {bval!r}"
                )
            return float(bval), vec
        return None, None
    if any(value is None for value in bvalues):
        raise ValueError(f"Diffusion volume {index} has a b-value on only some slices")
    first = float(bvalues[0])  # type: ignore[arg-type]
    if any(abs(float(val) - first) > BVALUE_TOLERANCE for val in bvalues):  # type: ignore[arg-type]
        raise ValueError(
            f"Diffusion volume {index} has conflicting b-values across slices: "
            f"{sorted({float(val) for val in bvalues})}"  # type: ignore[arg-type]
        )
    return first, None


def _frame_image_type_tokens(frame: Any) -> set[str]:
    found: set[str] = set()
    raw_texts = [
        value
        for key in ("ImageType", "DicomImageType", "ImageTypeValue3", "ImageTypeValue4")
        for value in _texts(frame.meta.get(key))
    ]
    mini_type = openrecon_webapp.dwi._minihead_text(frame.minihead, "ImageType")
    if mini_type:
        raw_texts.append(mini_type)
    for text in raw_texts:
        found.update(part.upper() for part in re.split(r"[\\/\s,]+", text) if part)
    return found


def _series_image_type_cue(frames: list[Any]) -> str:
    """Return 'adc', 'derived_other', 'tracew', or '' across all slices, refusing conflicts."""
    per_slice: set[str] = set()
    for frame in frames:
        tokens = _frame_image_type_tokens(frame)
        has_adc = "ADC" in tokens
        has_other = bool(tokens & DERIVED_OTHER_TOKENS)
        has_tracew = bool(tokens & openrecon_webapp.dwi.TRACE_TOKENS)
        if has_adc and (has_other or has_tracew):
            raise ValueError(
                f"Conflicting ImageType tokens within a slice: {sorted(tokens)}"
            )
        if has_other and has_tracew:
            raise ValueError(
                f"Conflicting ImageType tokens within a slice: {sorted(tokens)}"
            )
        if has_adc:
            per_slice.add("adc")
        elif has_other:
            per_slice.add("derived_other")
        elif has_tracew:
            per_slice.add("tracew")
    if len(per_slice) > 1:
        raise ValueError(
            f"Conflicting ImageType roles across slices in one series: {sorted(per_slice)}"
        )
    return next(iter(per_slice)) if per_slice else ""


def _series_text_cues(
    images: list[Any], metadata: Any, mrd_mod: Any, *, use_evidence: bool = True
) -> tuple[str, str, str]:
    """Judge every series/sequence/protocol text value separately.

    Returns (series_cue, protocol_cue, display_label). Raises ValueError on
    non-diffusion evidence or conflicting specific roles.
    """
    metas = [_meta_dict(im, mrd_mod) for im in images]
    ev = _read_embedded_evidence(images, mrd_mod) if use_evidence else {}
    series_texts = list(
        dict.fromkeys(
            _texts(
                [
                    *(m.get("SeriesDescription") for m in metas),
                    ev.get("series_description"),
                    *(m.get("SequenceDescription") for m in metas),
                    ev.get("sequence_description"),
                ]
            )
        )
    )
    proto_texts = list(
        dict.fromkeys(
            _texts(
                [
                    *(m.get("ProtocolName") for m in metas),
                    ev.get("meta_protocol_name"),
                    _xml_attrs(metadata, "measurementInformation", "protocolName"),
                    ev.get("protocol_name"),
                ]
            )
        )
    )
    label = (series_texts or proto_texts or ["unnamed series"])[0]

    series_classes = {classify_single_text(text) for text in series_texts}
    proto_classes = {classify_single_text(text) for text in proto_texts}

    if "non_diffusion" in series_classes or "non_diffusion" in proto_classes:
        raise ValueError(
            f"Series metadata indicates a non-diffusion sequence ({label}); "
            "OpenADS requires diffusion MRI (high-b DWI with b0 or ADC)."
        )
    if "derived_other" in series_classes or "derived_other" in proto_classes:
        return "derived_other", "derived_other", label

    specific = {"adc", "dwi", "b0", "low_b"}
    s_spec = series_classes & specific
    if len(s_spec) > 1:
        raise ValueError(
            f"Conflicting diffusion role descriptions within series ({label}): "
            f"{sorted(s_spec)}"
        )
    p_spec = proto_classes & specific
    if len(p_spec) > 1:
        raise ValueError(
            f"Conflicting diffusion role names in ProtocolName ({label}): "
            f"{sorted(p_spec)}"
        )

    s_cue = (
        next(iter(s_spec))
        if s_spec
        else ("generic_diff" if "generic_diff" in series_classes else "unknown")
    )
    p_cue = (
        next(iter(p_spec))
        if p_spec
        else ("generic_diff" if "generic_diff" in proto_classes else "unknown")
    )

    # SeriesDescription/SequenceDescription and ProtocolName cross-check:
    # A Siemens inline ADC series can come from a protocol named e.g. ep2d_diff_b1000,
    # so ProtocolName='dwi' + SeriesDescription='adc' is valid ADC. All other specific
    # disagreements refuse.
    if s_cue in specific and p_cue in specific and s_cue != p_cue:
        if not (s_cue == "adc" and p_cue == "dwi"):
            raise ValueError(
                f"SeriesDescription ({s_cue}) disagrees with ProtocolName ({p_cue}) "
                f"for series {label!r}."
            )
    return s_cue, p_cue, label


def _check_zero_intercept(images: list[Any], engine: Any, mrd_mod: Any) -> None:
    engine._validate_uniform_group_metadata(images, mrd_mod)
    _, intercept, _ = engine._calibration_signature(images[0], mrd_mod)
    if intercept:
        raise ValueError(
            f"Diffusion inputs must have RescaleIntercept=0, got {intercept:g}."
        )


def _geometric_mean(arrays: list[np.ndarray]) -> np.ndarray:
    if len(arrays) == 1:
        return arrays[0].astype(np.float32, copy=False)
    acc = np.zeros(arrays[0].shape, dtype=np.float64)
    valid = np.ones(arrays[0].shape, dtype=bool)
    for arr in arrays:
        f64 = np.asarray(arr, dtype=np.float64)
        pos = f64 > 0.0
        valid &= pos
        acc = np.where(pos, acc + np.log(np.where(pos, f64, 1.0)), acc)
    out = np.zeros(arrays[0].shape, dtype=np.float32)
    out[valid] = np.exp(acc[valid] / float(len(arrays))).astype(np.float32)
    return out


def _volume_has_direction(
    frames: list[Any], xml_vec: tuple[float, float, float] | None
) -> bool:
    for frame in frames:
        vec = frame.direction_lps()
        if vec is not None and float(np.linalg.norm(vec)) > 1e-6:
            return True
    if (
        xml_vec is not None
        and float(np.linalg.norm(np.asarray(xml_vec, dtype=float))) > 1e-6
    ):
        return True
    return False


def _acq_ref(images: list[Any], mrd_mod: Any) -> str:
    uids = set(
        _texts([_meta_dict(im, mrd_mod).get("SeriesInstanceUID") for im in images])
    )
    if len(uids) == 1:
        uid = next(iter(uids))
        return f"uid:{uid.rsplit('.', 1)[-1][-10:]}-{hashlib.sha256(uid.encode()).hexdigest()[:6]}"
    digest = hashlib.sha256()
    for im in sorted(
        images, key=lambda x: (int(x.getHead().slice), int(x.getHead().image_index))
    ):
        digest.update(np.ascontiguousarray(np.asarray(im.data)).tobytes())
    return f"sha:{digest.hexdigest()[:10]}"


def _provenance_row(
    role: str,
    images: list[Any],
    metadata: Any,
    mrd_mod: Any,
    *,
    bvalue: float | None,
    assigned_by: str,
    use_evidence: bool = True,
) -> dict[str, str]:
    meta = _meta_dict(images[0], mrd_mod) if images else {}
    ev = _read_embedded_evidence(images, mrd_mod) if use_evidence else {}
    head = images[0].getHead() if images else None
    desc = (
        _first_text(meta.get("SeriesDescription"))
        or _first_text(ev.get("series_description"))
        or _first_text(meta.get("SequenceDescription"))
        or _first_text(ev.get("sequence_description"))
        or _first_text(meta.get("ProtocolName"))
        or _first_text(ev.get("meta_protocol_name"))
        or _first_text(_xml_attrs(metadata, "measurementInformation", "protocolName"))
        or _first_text(ev.get("protocol_name"))
        or role
    )
    series_num = _first_text(meta.get("SeriesNumber")) or (
        str(int(head.image_series_index))
        if head is not None and getattr(head, "image_series_index", None) is not None
        else ""
    )
    raw_t = _first_text(meta.get("AcquisitionTime"))
    acq_time = (
        f"{raw_t[0:2]}:{raw_t[2:4]}:{raw_t[4:6]}"
        if len(raw_t) >= 6 and raw_t[:6].isdigit()
        else raw_t
    )
    return {
        "role": role,
        "series": desc,
        "series_number": series_num or "-",
        "acq_time": acq_time or "-",
        "b_value": f"{bvalue:g}" if bvalue is not None else "-",
        "assigned_by": assigned_by,
        "acq_ref": _acq_ref(images, mrd_mod) if images else "-",
    }


@dataclass
class _ExtractedRole:
    role: str
    item: Any  # multi_input.RoleInput
    provenance: dict[str, str]
    warnings: list[str]
    patient_ids: dict[str, str]
    study_uid: str
    bvalue: float | None
    assigned_by: str


def _classify_single_volume_series(
    frames: list[Any],
    metadata: Any,
    xml: Any,
    scan_id: str,
    *,
    engine: Any,
    mrd_mod: Any,
    use_evidence: bool = True,
) -> tuple[str | None, float | None, str, list[str]]:
    """Classify a single-volume magnitude series into ('dwi'|'b0'|'adc'|None, bval, assigned_by, warnings).

    Returns role=None ONLY for skippable inline derived maps (EXP/FA/COLFA/TENSOR)
    when scan_id == 'auto'. Raises ValueError for any contradiction or ambiguity.
    """
    images = [frame.image for frame in frames]
    img_cue = _series_image_type_cue(frames)
    s_cue, p_cue, label = _series_text_cues(
        images, metadata, mrd_mod, use_evidence=use_evidence
    )
    bval, xml_vec = _volume_bvalue(frames, 0, 1, xml)

    if img_cue == "derived_other" or s_cue == "derived_other":
        if scan_id == "auto":
            return None, bval, "skipped_derived", []
        raise ValueError(
            f"Series {label!r} is a derived diffusion map (EXP/EADC/FA/COLFA/TENSOR), "
            f"not a {ROLE_LABELS[scan_id]} scan."
        )

    # Combine explicit ImageType, text, and b-value cues without guessing.
    text_specific = (
        s_cue
        if s_cue in ("adc", "dwi", "b0", "low_b")
        else (p_cue if p_cue in ("adc", "dwi", "b0", "low_b") else "")
    )
    if text_specific == "low_b":
        raise ValueError(
            f"Series {label!r} indicates an intermediate b-value (50 < b < 500 s/mm2); "
            "OpenADS requires b=0 and high-b DWI (b >= 500 s/mm2) or ADC."
        )

    # Check ImageType vs text contradictions.
    if img_cue == "adc" and text_specific == "b0":
        raise ValueError(
            f"ImageType=ADC contradicts b=0 series description ({label!r})."
        )
    if img_cue == "adc" and s_cue == "dwi":
        raise ValueError(
            f"ImageType=ADC contradicts high-b DWI description ({label!r})."
        )
    if img_cue == "tracew" and text_specific == "adc":
        raise ValueError(
            f"ImageType=TRACEW contradicts ADC series description ({label!r})."
        )

    # Resolve role from clear evidence.
    detected: str | None = None
    evidence_sources: list[str] = []

    if img_cue == "adc" or text_specific == "adc":
        # Siemens inline ADC maps frequently carry the acquisition's max b-value
        # (e.g. b=1000) in IceMiniHead/DiffusionBValue; that is normal for ADC.
        detected = "adc"
        if img_cue == "adc":
            evidence_sources.append("ImageType=ADC")
        if text_specific == "adc":
            evidence_sources.append("series name")
    elif bval is not None:
        if bval <= B0_MAX:
            if text_specific == "dwi":
                raise ValueError(
                    f"b-value={bval:g} s/mm2 contradicts high-b DWI series name ({label!r})."
                )
            detected = "b0"
            evidence_sources.append(f"b={bval:g}")
        elif bval >= HIGH_B_MIN:
            if text_specific == "b0":
                raise ValueError(
                    f"b-value={bval:g} s/mm2 contradicts b=0 series name ({label!r})."
                )
            if img_cue != "tracew" and _volume_has_direction(frames, xml_vec):
                raise ValueError(
                    f"Series {label!r} is a single directional diffusion volume "
                    f"(b={bval:g} s/mm2); OpenADS requires isotropic trace DWI "
                    "(TRACEW) or >=3 diffusion directions."
                )
            detected = "dwi"
            evidence_sources.append(f"b={bval:g}")
            if img_cue == "tracew":
                evidence_sources.append("ImageType=TRACEW")
        else:
            raise ValueError(
                f"Series {label!r} has intermediate b-value {bval:g} s/mm2; "
                "OpenADS requires b<=50 (b0) and b>=500 (high-b DWI) or ADC."
            )
    elif text_specific == "b0":
        detected = "b0"
        evidence_sources.append("series name")
    elif text_specific == "dwi" or img_cue == "tracew":
        detected = "dwi"
        if img_cue == "tracew":
            evidence_sources.append("ImageType=TRACEW")
        if text_specific == "dwi":
            evidence_sources.append("series name")

    if scan_id == "auto":
        if detected is None:
            raise ValueError(
                f"Cannot determine whether series {label!r} is high-b DWI, b=0, or ADC "
                "from its metadata. Send diffusion metadata (b-values or ImageType "
                "TRACEW/ADC) or select 'This scan contains' explicitly."
            )
        return detected, bval, " + ".join(evidence_sources), []

    # Explicit operator selection: scan_id in {'dwi', 'b0', 'adc'}.
    if detected is not None and detected != scan_id:
        raise ValueError(
            f"Scan selected as {ROLE_LABELS[scan_id]} ({scan_id}), but metadata "
            f"indicates {ROLE_LABELS[detected]} ({detected}) for series {label!r}."
        )
    if detected == scan_id:
        return scan_id, bval, f"operator + {' + '.join(evidence_sources)}", []

    # No contradiction, but unknown/generic metadata (never silent positive evidence).
    warning = (
        f"Metadata could not confirm role {scan_id} ({label}); role was assigned "
        f"from operator selection (scaninput={scan_id}). Verify this scan is "
        f"{ROLE_LABELS[scan_id]}."
    )
    return (
        scan_id,
        bval,
        f"operator (scaninput={scan_id}, unconfirmed metadata)",
        [warning],
    )


def _extract_series_roles(
    frames: list[Any],
    metadata: Any,
    xml: Any,
    scan_id: str,
    *,
    engine: Any,
    min_slices: int,
    allow_explicit_3d: bool,
    mrd_mod: Any,
    patient_ids: dict[str, str],
    study_uid: str,
    frame_of_reference: str,
    use_evidence: bool = True,
) -> list[_ExtractedRole]:
    """Extract one or two validated roles (e.g. dwi+b0 from multi-b) from one series."""
    images = [frame.image for frame in frames]
    validate_series_uids(images, mrd_mod)
    _check_zero_intercept(images, engine, mrd_mod)

    # Check if explicit 3D single message vs 2D slices.
    if len(frames) == 1 and int(frames[0].head.matrix_size[2]) > 1:
        vol_groups = [frames]
    else:
        vol_groups = openrecon_webapp.dwi.split_volumes(frames, engine, mrd_mod)

    if len(vol_groups) == 1:
        role, bval, assigned_by, warnings = _classify_single_volume_series(
            vol_groups[0],
            metadata,
            xml,
            scan_id,
            engine=engine,
            mrd_mod=mrd_mod,
            use_evidence=use_evidence,
        )
        if role is None:
            return []
        prepared = engine.mrd_images_to_volume(
            [f.image for f in vol_groups[0]],
            min_slices=min_slices,
            allow_explicit_3d=allow_explicit_3d,
            mrd_mod=mrd_mod,
        )
        desc = engine._series_description(prepared.sources[0], mrd_mod, role)
        role_input = openrecon_webapp.multi_input.RoleInput(
            reference=prepared,
            data_xyzt=prepared.volume_xyz,
            description=desc,
            volumes=1,
            prepared=[prepared],
            frame_of_reference=frame_of_reference,
        )
        prov = _provenance_row(
            role,
            prepared.sources,
            metadata,
            mrd_mod,
            bvalue=bval,
            assigned_by=assigned_by,
            use_evidence=use_evidence,
        )
        return [
            _ExtractedRole(
                role=role,
                item=role_input,
                provenance=prov,
                warnings=warnings,
                patient_ids=patient_ids,
                study_uid=study_uid,
                bvalue=bval,
                assigned_by=assigned_by,
            )
        ]

    # Multi-volume series: require explicit b-value metadata on every volume.
    img_cue = _series_image_type_cue(frames)
    s_cue, p_cue, label = _series_text_cues(
        images, metadata, mrd_mod, use_evidence=use_evidence
    )
    if img_cue == "derived_other" or s_cue == "derived_other":
        if scan_id == "auto":
            return []
        raise ValueError(
            f"Series {label!r} is a derived diffusion map (EXP/EADC/FA/COLFA/TENSOR)."
        )
    if img_cue == "adc" or s_cue == "adc":
        raise ValueError(
            f"ADC series {label!r} has {len(vol_groups)} volumes; expected a single 3D ADC map."
        )
    if scan_id != "auto":
        raise ValueError(
            f"Series {label!r} contains {len(vol_groups)} volumes, but scaninput={scan_id!r} "
            "expects a single-role volume. Use scaninput='auto' for multi-b diffusion series."
        )

    vol_bvals: list[float] = []
    vol_dirs: list[bool] = []
    prepared_vols: list[Any] = []
    for idx, members in enumerate(vol_groups):
        bval, xml_vec = _volume_bvalue(members, idx, len(vol_groups), xml)
        if bval is None:
            raise ValueError(
                f"Multi-volume series {label!r} ({len(vol_groups)} volumes) has no "
                "b-value metadata; refusing to guess which volumes are b=0 and high-b DWI."
            )
        prepared = engine.mrd_images_to_volume(
            [f.image for f in members],
            min_slices=min_slices,
            allow_explicit_3d=allow_explicit_3d,
            mrd_mod=mrd_mod,
        )
        if prepared_vols:
            openrecon_webapp.multi_input._check_same_grid(
                prepared_vols[0], prepared, f"Volumes of series {label!r}"
            )
        vol_bvals.append(bval)
        vol_dirs.append(_volume_has_direction(members, xml_vec))
        prepared_vols.append(prepared)

    b0_indices = [i for i, b in enumerate(vol_bvals) if b <= B0_MAX]
    max_b = max(vol_bvals)
    high_tol = max(50.0, max_b * 0.1)
    high_indices = (
        [
            i
            for i, b in enumerate(vol_bvals)
            if b >= HIGH_B_MIN and max_b - b <= high_tol
        ]
        if max_b >= HIGH_B_MIN
        else []
    )
    if max_b > B0_MAX and not high_indices:
        raise ValueError(
            f"Multi-volume series {label!r} has maximum b-value {max_b:g} s/mm2; "
            "acute stroke DWI requires high-b weighting (b >= 500 s/mm2)."
        )

    extracted: list[_ExtractedRole] = []
    if high_indices:
        if (
            img_cue != "tracew"
            and len(high_indices) < 3
            and any(vol_dirs[i] for i in high_indices)
        ):
            raise ValueError(
                f"Series {label!r} has only {len(high_indices)} directional high-b "
                "volume(s); isotropic trace DWI requires TRACEW or >=3 directions."
            )
        high_vols = [prepared_vols[i] for i in high_indices]
        high_data = _geometric_mean([v.volume_xyz for v in high_vols])
        mean_high_b = float(np.mean([vol_bvals[i] for i in high_indices]))
        desc = engine._series_description(high_vols[0].sources[0], mrd_mod, "dwi")
        assigned = f"b={mean_high_b:g} ({len(high_indices)} vol{'s' if len(high_indices) > 1 else ''})"
        extracted.append(
            _ExtractedRole(
                role="dwi",
                item=openrecon_webapp.multi_input.RoleInput(
                    reference=high_vols[0],
                    data_xyzt=high_data,
                    description=desc,
                    volumes=len(high_vols),
                    prepared=high_vols,
                    frame_of_reference=frame_of_reference,
                ),
                provenance=_provenance_row(
                    "dwi",
                    high_vols[0].sources,
                    metadata,
                    mrd_mod,
                    bvalue=mean_high_b,
                    assigned_by=assigned,
                    use_evidence=use_evidence,
                ),
                warnings=[],
                patient_ids=patient_ids,
                study_uid=study_uid,
                bvalue=mean_high_b,
                assigned_by=assigned,
            )
        )
    if b0_indices:
        b0_vols = [prepared_vols[i] for i in b0_indices]
        b0_data = (
            b0_vols[0].volume_xyz
            if len(b0_vols) == 1
            else np.mean([v.volume_xyz for v in b0_vols], axis=0).astype(np.float32)
        )
        mean_b0 = float(np.mean([vol_bvals[i] for i in b0_indices]))
        desc = engine._series_description(b0_vols[0].sources[0], mrd_mod, "b0")
        assigned = (
            f"b={mean_b0:g} ({len(b0_vols)} vol{'s' if len(b0_vols) > 1 else ''})"
        )
        extracted.append(
            _ExtractedRole(
                role="b0",
                item=openrecon_webapp.multi_input.RoleInput(
                    reference=b0_vols[0],
                    data_xyzt=b0_data,
                    description=desc,
                    volumes=len(b0_vols),
                    prepared=b0_vols,
                    frame_of_reference=frame_of_reference,
                ),
                provenance=_provenance_row(
                    "b0",
                    b0_vols[0].sources,
                    metadata,
                    mrd_mod,
                    bvalue=mean_b0,
                    assigned_by=assigned,
                    use_evidence=use_evidence,
                ),
                warnings=[],
                patient_ids=patient_ids,
                study_uid=study_uid,
                bvalue=mean_b0,
                assigned_by=assigned,
            )
        )
    return extracted


# ---------------------------------------------------------------------------
# Per-image empty XML preservation, evidence attach/strip, and replay proxy
# ---------------------------------------------------------------------------


def _clean_meta_val(value: Any, empty_positions: set[int | None] | None = None) -> Any:
    if isinstance(value, list):
        return [
            ""
            if (
                x is None
                or (empty_positions and idx in empty_positions and x == "None")
            )
            else x
            for idx, x in enumerate(value)
        ]
    return (
        ""
        if (
            value is None
            or (empty_positions and None in empty_positions and value == "None")
        )
        else value
    )


def _image_empty_positions(im: Any, mrd_mod: Any) -> dict[str, set[int | None]]:
    out: dict[str, set[int | None]] = {}
    for k, v in _meta_dict(im, mrd_mod).items():
        if isinstance(v, list):
            pos: set[int | None] = {idx for idx, elem in enumerate(v) if elem is None}
            if pos:
                out[k] = pos
        elif v is None:
            out[k] = {None}
    return out


def _clone_with_meta(im: Any, meta_obj: Any, mrd_mod: Any) -> Any:
    if mrd_mod is not None and hasattr(mrd_mod.Image, "from_array"):
        try:
            clone = mrd_mod.Image.from_array(
                np.array(im.data, copy=True), transpose=False
            )
            clone.setHead(im.getHead())
            if hasattr(clone, "meta"):
                clone.meta = meta_obj
            else:
                clone.attribute_string = meta_obj.serialize()
            return clone
        except Exception:
            pass
    clone = copy.copy(im)
    clone.attribute_string = meta_obj.serialize()
    return clone


def _copy_meta_items(
    items: list[Any], mrd_mod: Any, *, evidence_json: str | None = None
) -> list[Any]:
    out: list[Any] = []
    for item in items:
        if (
            mrd_mod is not None
            and isinstance(item, mrd_mod.Image)
            and (evidence_json is not None or _image_empty_positions(item, mrd_mod))
        ):
            meta = mrd_mod.Meta()
            for k, v in _meta_dict(item, mrd_mod).items():
                meta[k] = _clean_meta_val(v)
            if evidence_json is not None:
                meta[EVIDENCE_META_KEY] = evidence_json
            out.append(_clone_with_meta(item, meta, mrd_mod))
        else:
            out.append(item)
    return out


def _build_evidence_json(
    images: list[Any],
    metadata: Any,
    mrd_mod: Any,
    *,
    study_uid: str,
    patient_ids: dict[str, str],
    scan_id: str,
) -> str:
    metas = [_meta_dict(im, mrd_mod) for im in images]
    ev = {
        "series_description": list(
            dict.fromkeys(_texts([m.get("SeriesDescription") for m in metas]))
        ),
        "sequence_description": list(
            dict.fromkeys(_texts([m.get("SequenceDescription") for m in metas]))
        ),
        "meta_protocol_name": list(
            dict.fromkeys(_texts([m.get("ProtocolName") for m in metas]))
        ),
        "protocol_name": list(
            dict.fromkeys(
                _texts(_xml_attrs(metadata, "measurementInformation", "protocolName"))
            )
        ),
        "study_uid": study_uid,
        "patient_ids": patient_ids,
        "scan_id": scan_id,
    }
    return json.dumps(ev, separators=(",", ":"), sort_keys=True)


def _slice_coord(im: Any) -> tuple[int, int, int, int]:
    head = im.getHead()
    return (
        int(getattr(head, "slice", 0)),
        int(getattr(head, "contrast", 0)),
        int(getattr(head, "phase", 0)),
        int(getattr(head, "repetition", 0)),
    )


def _fallback_key(im: Any) -> tuple[Any, ...]:
    head = im.getHead()
    arr = np.ascontiguousarray(np.asarray(im.data))
    return (
        int(getattr(head, "image_type", 0)),
        *_slice_coord(im),
        arr.shape,
        hashlib.sha256(arr.tobytes()).digest(),
    )


def _build_image_maps(
    images: list[Any], mrd_mod: Any
) -> tuple[
    dict[tuple[Any, ...], Any],
    dict[tuple[Any, ...], dict[str, set[int | None]]],
    dict[tuple[int, int, int, int], dict[str, set[int | None]] | None],
]:
    fallbacks: dict[tuple[Any, ...], Any] = {}
    empty_by_key: dict[tuple[Any, ...], dict[str, set[int | None]]] = {}
    empty_by_coord: dict[
        tuple[int, int, int, int], dict[str, set[int | None]] | None
    ] = {}
    for im in images:
        emp = _image_empty_positions(im, mrd_mod)
        try:
            key = _fallback_key(im)
            coord = _slice_coord(im)
        except Exception:
            continue
        if EVIDENCE_META_KEY not in (getattr(im, "attribute_string", "") or ""):
            fallbacks[key] = None if key in fallbacks else im
        empty_by_key[key] = emp
        empty_by_coord[coord] = None if coord in empty_by_coord else emp
    return fallbacks, empty_by_key, empty_by_coord


def _strip_batch(
    batch: list[Any],
    mrd_mod: Any,
    *,
    fallbacks: dict[tuple[Any, ...], Any] | None = None,
    empty_by_key: dict[tuple[Any, ...], dict[str, set[int | None]]] | None = None,
    empty_by_coord: dict[tuple[int, int, int, int], dict[str, set[int | None]] | None]
    | None = None,
) -> list[Any]:
    out: list[Any] = []
    for im in batch:
        raw = getattr(im, "attribute_string", "") or ""
        has_ev = EVIDENCE_META_KEY in raw
        emp: dict[str, set[int | None]] | None = None
        if empty_by_key or empty_by_coord:
            try:
                key = _fallback_key(im)
                if empty_by_key and key in empty_by_key:
                    emp = empty_by_key[key]
                elif empty_by_coord:
                    emp = empty_by_coord.get(_slice_coord(im))
            except Exception:
                emp = None
        direct_meta = getattr(im, "meta", None)
        needs_fix = (
            has_ev
            or bool(_image_empty_positions(im, mrd_mod))
            or bool(
                emp
                and isinstance(direct_meta, dict)
                and any(k in direct_meta for k in emp)
            )
        )
        if needs_fix:
            stripped = None
            if mrd_mod is not None:
                try:
                    meta = (
                        direct_meta
                        if isinstance(direct_meta, dict)
                        else mrd_mod.Meta.deserialize(raw)
                    )
                    cleaned = mrd_mod.Meta()
                    for k in meta.keys():
                        if k != EVIDENCE_META_KEY:
                            cleaned[k] = _clean_meta_val(
                                meta[k], emp.get(k) if emp else None
                            )
                    candidate = _clone_with_meta(im, cleaned, mrd_mod)
                    if EVIDENCE_META_KEY not in (
                        getattr(candidate, "attribute_string", "") or ""
                    ):
                        stripped = candidate
                except Exception:
                    stripped = None
            if has_ev:
                if stripped is None and fallbacks:
                    try:
                        stripped = fallbacks.get(_fallback_key(im))
                    except Exception:
                        stripped = None
                if stripped is None or EVIDENCE_META_KEY in (
                    getattr(stripped, "attribute_string", "") or ""
                ):
                    raise RuntimeError(
                        f"Failed to remove private {EVIDENCE_META_KEY} metadata."
                    )
                im = stripped
            elif stripped is not None:
                im = stripped
        out.append(im)
    return out


def _send_originals(
    connection: Any, images: list[Any], software_tag: str, mrd_mod: Any
) -> None:
    if not images:
        return
    fallbacks, empty_by_key, empty_by_coord = _build_image_maps(images, mrd_mod)
    clean_imgs = _copy_meta_items(images, mrd_mod)
    next_idx = (
        max(int(getattr(im.getHead(), "image_series_index", 0)) for im in clean_imgs)
        + 1
    )
    batches: list[list[Any]] = []
    try:
        for view in openrecon_webapp.multi_input.original_views(
            clean_imgs, openrecon_webapp, mrd_mod
        ):
            batches.append(
                openrecon_webapp.build_original_series(
                    view, next_idx, software_tag=software_tag, mrd_mod=mrd_mod
                )
            )
            next_idx += 1
    except Exception:
        batches = [clean_imgs]
    for series in batches:
        openrecon_webapp._send_images(
            connection,
            _strip_batch(
                series,
                mrd_mod,
                fallbacks=fallbacks,
                empty_by_key=empty_by_key,
                empty_by_coord=empty_by_coord,
            ),
            "original",
        )


class _ReplayConnection:
    """Replays pre-read MRD items, strips private keys, preserves empty XML, and ensures originals."""

    def __init__(
        self,
        inner: Any,
        items: list[Any],
        originals: list[Any],
        software_tag: str,
        mrd_mod: Any,
    ):
        self._inner = inner
        self._items = items
        self._originals = originals
        self._software_tag = software_tag
        self._mrd = mrd_mod
        self._fallbacks, self._empty_by_key, self._empty_by_coord = _build_image_maps(
            originals, mrd_mod
        )
        self.any_sent = False
        self.transport_failed = False

    def __iter__(self):
        yield from self._items
        yield None

    def send_image(self, batch: Any) -> Any:
        cleaned = _strip_batch(
            list(batch),
            self._mrd,
            fallbacks=self._fallbacks,
            empty_by_key=self._empty_by_key,
            empty_by_coord=self._empty_by_coord,
        )
        try:
            result = self._inner.send_image(cleaned)
        except Exception:
            self.transport_failed = True
            raise
        if cleaned:
            self.any_sent = True
        return result

    def send_logging(self, level: Any, message: Any) -> Any:
        return self._inner.send_logging(level, message)

    def send_close(self) -> Any:
        if not self.any_sent and not self.transport_failed and self._originals:
            _send_originals(self._inner, self._originals, self._software_tag, self._mrd)
            self.any_sent = True
        return self._inner.send_close()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


# ---------------------------------------------------------------------------
# OpenADS multi-role assembly and report enrichment hooks
# ---------------------------------------------------------------------------


def _assemble_openads(
    images: list[Any],
    metadata: Any,
    profile: dict[str, Any],
    config: Any,
    options: dict[str, Any],
    *,
    descriptor: dict[str, Any],
    engine: Any,
    mrd_mod: Any,
) -> Any:
    del descriptor
    input_cfg = profile["input"]
    scan_id = str(engine._config_raw_value(config, "scaninput", "auto", "str")).strip()
    if scan_id not in VALID_SCAN_INPUTS:
        raise ValueError(
            f"Unsupported scaninput={scan_id!r}; expected one of {sorted(VALID_SCAN_INPUTS)}."
        )
    min_slices = int(input_cfg.get("min_slices", 2))
    allow_explicit_3d = bool(input_cfg.get("allow_explicit_3d", True))

    frames = [openrecon_webapp.dwi._Frame(im, engine, mrd_mod) for im in images]
    mag_types = openrecon_webapp.multi_input.IMAGE_TYPES["magnitude"]
    mag_frames = [
        f for f in frames if int(f.head.image_type) in mag_types and not f.is_phase()
    ]
    if not mag_frames:
        raise ValueError("No magnitude diffusion images were received.")

    mag_images = [f.image for f in mag_frames]
    study_uid = validate_study_uid(mag_images, metadata, mrd_mod, use_evidence=False)
    patient_ids = extract_patient_ids(mag_images, metadata, mrd_mod, use_evidence=False)
    frame_of_reference = openrecon_webapp.multi_input._uid(
        mag_images,
        metadata,
        "FrameOfReferenceUID",
        "measurementInformation",
        engine,
        mrd_mod,
    )
    xml = openrecon_webapp.dwi._parse_xml(metadata)

    series_groups: dict[tuple[int, str, int], list[Any]] = {}
    for frame in mag_frames:
        series_groups.setdefault(frame.series_key, []).append(frame)

    if scan_id != "auto" and len(series_groups) > 1:
        raise ValueError(
            f"Received {len(series_groups)} series in one transaction with "
            f"scaninput={scan_id!r}; send one series or use scaninput='auto'."
        )

    current_roles: dict[str, _ExtractedRole] = {}
    for _, members in sorted(series_groups.items()):
        extracted = _extract_series_roles(
            members,
            metadata,
            xml,
            scan_id,
            engine=engine,
            min_slices=min_slices,
            allow_explicit_3d=allow_explicit_3d,
            mrd_mod=mrd_mod,
            patient_ids=patient_ids,
            study_uid=study_uid,
            frame_of_reference=frame_of_reference,
            use_evidence=False,
        )
        for item in extracted:
            if item.role in current_roles:
                raise ValueError(
                    f"Ambiguous input: received multiple series matching role "
                    f"{item.role!r} in one transaction."
                )
            current_roles[item.role] = item

    if not current_roles:
        raise ValueError(
            "No usable DWI, b=0, or ADC series was received (derived EXP/FA/COLFA/TENSOR "
            "maps cannot be analysed without high-b DWI and b=0 or ADC)."
        )

    # Check if this transaction already provides a complete pair (dwi + b0 or dwi + adc).
    all_roles: dict[str, _ExtractedRole] = dict(current_roles)
    store = None
    paired_across_scans = False

    def _is_complete(found: dict[str, _ExtractedRole]) -> bool:
        return "dwi" in found and ("adc" in found or "b0" in found)

    if not _is_complete(all_roles):
        if not study_uid:
            have = ", ".join(sorted(all_roles))
            raise ValueError(
                f"This scan provides only {have} and has no StudyInstanceUID, "
                "so it cannot be paired with the missing scan of the study."
            )
        store = openrecon_webapp.multi_input._StudyStore(
            input_cfg, profile["app"], study_uid
        )
        store.purge()
        measurement_uid = int(getattr(mag_images[0].getHead(), "measurement_uid", 0))
        want = [r for r in ("dwi", "b0", "adc") if r not in all_roles]
        for head, stored_images in store.load(want, mrd_mod):
            stored_role = str(head.get("scan") or "")
            if stored_role not in ("dwi", "b0", "adc") or stored_role in all_roles:
                continue
            openrecon_webapp.multi_input._set_measurement_uid(
                stored_images, measurement_uid
            )
            stored_study = validate_study_uid(
                stored_images, None, mrd_mod, use_evidence=True
            )
            if stored_study and stored_study != study_uid:
                raise ValueError(
                    "Stored scan StudyInstanceUID does not match incoming scan; "
                    "refusing to mix scans from different studies."
                )
            stored_patient = extract_patient_ids(
                stored_images, None, mrd_mod, use_evidence=True
            )
            stored_for = str(head.get("frame_of_reference") or "")
            stored_xml = openrecon_webapp.dwi._XmlInfo(**(head.get("diffusion") or {}))
            stored_ev = _read_embedded_evidence(stored_images, mrd_mod)
            stored_scan_id = str(stored_ev.get("scan_id") or stored_role)
            stored_frames = [
                openrecon_webapp.dwi._Frame(im, engine, mrd_mod) for im in stored_images
            ]
            rebuilt = _extract_series_roles(
                stored_frames,
                None,
                stored_xml,
                stored_scan_id,
                engine=engine,
                min_slices=min_slices,
                allow_explicit_3d=allow_explicit_3d,
                mrd_mod=mrd_mod,
                patient_ids=stored_patient,
                study_uid=stored_study or study_uid,
                frame_of_reference=stored_for,
                use_evidence=True,
            )
            for item in rebuilt:
                if item.role not in all_roles:
                    all_roles[item.role] = item
                    paired_across_scans = True

        # Check patient match even when still waiting (e.g. b0 followed by adc of another patient).
        if len(all_roles) > 1:
            compare_role_patients(
                {r: entry.patient_ids for r, entry in all_roles.items()}
            )

        if not _is_complete(all_roles):
            # Save only this scan's validated role(s) with embedded XML evidence.
            ev_json = _build_evidence_json(
                mag_images,
                metadata,
                mrd_mod,
                study_uid=study_uid,
                patient_ids=patient_ids,
                scan_id=scan_id,
            )
            info = {
                "diffusion": openrecon_webapp.multi_input._diffusion_info(metadata),
                "frame_of_reference": frame_of_reference,
            }
            for role, entry in current_roles.items():
                stored_copies = _copy_meta_items(
                    entry.item.images, mrd_mod, evidence_json=ev_json
                )
                store.save(role, [role], stored_copies, info)
            waiting_for = ["dwi"] if "dwi" not in all_roles else ["b0 or adc"]
            have_names = ", ".join(ROLE_LABELS[r] for r in sorted(current_roles))
            return openrecon_webapp.multi_input.MultiInput(
                waiting_for=waiting_for,
                scan_name=have_names,
            )

    # Select exact pair passed to openads CLI: prefer adc if present (matching CLI),
    # otherwise b0; never pass or report an unused third role.
    secondary_role = "adc" if "adc" in all_roles else "b0"
    used_roles = {"dwi": all_roles["dwi"], secondary_role: all_roles[secondary_role]}

    # Cross-role safety checks: patient identity, FrameOfReferenceUID, and exact voxel grid.
    warnings: list[str] = []
    for entry in used_roles.values():
        for note in entry.warnings:
            if note not in warnings:
                warnings.append(note)
    if paired_across_scans:
        for note in compare_role_patients(
            {r: entry.patient_ids for r, entry in used_roles.items()}
        ):
            if note not in warnings:
                warnings.append(note)

    dwi_item = used_roles["dwi"].item
    sec_item = used_roles[secondary_role].item
    pair_label = f"Inputs 'dwi' and {secondary_role!r}"
    if (
        dwi_item.frame_of_reference
        and sec_item.frame_of_reference
        and dwi_item.frame_of_reference != sec_item.frame_of_reference
    ):
        raise ValueError(f"{pair_label} have different frames of reference.")
    openrecon_webapp.multi_input._check_same_grid(
        dwi_item.reference, sec_item.reference, pair_label
    )

    state = getattr(_CTX, "openads", None)
    if state is not None:
        source_kind = (
            "paired study scans"
            if paired_across_scans
            else (
                "single multi-b scan"
                if len(series_groups) == 1
                else "single multi-series scan"
            )
        )
        state["input_mode"] = f"dwi+{secondary_role} ({source_kind})"
        state["scans_used"] = [
            used_roles["dwi"].provenance,
            used_roles[secondary_role].provenance,
        ]
        state["warnings"] = warnings

    result = openrecon_webapp.multi_input.MultiInput(
        reference=dwi_item.reference,
        roles={"dwi": dwi_item, secondary_role: sec_item},
        options=dict(options),
        scan_name=f"dwi+{secondary_role}",
        store=store if (input_cfg.get("store") or {}).get("consume") else None,
    )
    logging.info("OpenADS inputs: %s", json.dumps(result.provenance(), sort_keys=True))
    return result


def _install_hooks() -> None:
    assemble = openrecon_webapp.multi_input.assemble
    if not getattr(assemble, "_openads_assemble_hook", False):

        def hooked_assemble(images, metadata, profile, config, options, **kwargs):
            if (
                profile.get("app") == "openads"
                and getattr(_CTX, "openads", None) is not None
            ):
                return _assemble_openads(
                    images, metadata, profile, config, options, **kwargs
                )
            return assemble(images, metadata, profile, config, options, **kwargs)

        hooked_assemble._openads_assemble_hook = True  # type: ignore[attr-defined]
        openrecon_webapp.multi_input.assemble = hooked_assemble

    resolve = openrecon_webapp.resolve_report_artifacts
    if not getattr(resolve, "_openads_report_hook", False):

        def hooked_resolve(*args, **kwargs):
            artifacts, metrics = resolve(*args, **kwargs)
            state = getattr(_CTX, "openads", None)
            if (
                kwargs.get("expected_app") == "openads"
                and state is not None
                and "qc-report" in artifacts
            ):
                qc_path = artifacts["qc-report"]
                payload = json.loads(qc_path.read_text(encoding="utf-8"))
                body = {k: v for k, v in payload.items() if k != "notices"}
                enriched: dict[str, Any] = {
                    "notices": list(FIXED_NOTICES),
                    "input_mode": state["input_mode"],
                    "scans_used": state["scans_used"],
                    **body,
                }
                if state["warnings"]:
                    enriched["warnings"] = list(state["warnings"])
                qc_path.write_text(
                    f"{json.dumps(enriched, indent=2)}\n", encoding="utf-8"
                )
            return artifacts, metrics

        hooked_resolve._openads_report_hook = True  # type: ignore[attr-defined]
        openrecon_webapp.resolve_report_artifacts = hooked_resolve


def _validate_options(config: Any) -> None:
    scan_id = str(
        openrecon_webapp._config_raw_value(config, "scaninput", "auto", "str")
    ).strip()
    if scan_id not in VALID_SCAN_INPUTS:
        raise ValueError(
            f"Unsupported 'This scan contains' value {scan_id!r}; choose from "
            f"{', '.join(sorted(VALID_SCAN_INPUTS))}."
        )
    raw_thr = openrecon_webapp._config_raw_value(config, "threshold", 0.5, "str")
    try:
        thr = float(raw_thr)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"Invalid threshold option {raw_thr!r}; must be between 0.1 and 0.9."
        ) from exc
    if not (0.1 <= thr <= 0.9):
        raise ValueError(f"Threshold {thr:g} is out of range [0.1, 0.9].")


def process(connection, config, metadata):
    _install_hooks()
    mrd = openrecon_webapp.ismrmrd
    profile = json.loads(PROFILE_PATH.read_text(encoding="utf-8"))
    software_tag = str(profile.get("software_name") or "OpenADS")

    received: list[Any] = []
    for item in connection:
        if item is None:
            break
        received.append(item)
    all_images = [
        im for im in received if mrd is not None and isinstance(im, mrd.Image)
    ]

    try:
        _validate_options(config)
    except ValueError as exc:
        _send_originals(connection, all_images, software_tag, mrd)
        connection.send_logging(openrecon_webapp.constants.MRD_LOGGING_ERROR, str(exc))
        connection.send_close()
        return

    replay_items = _copy_meta_items(received, mrd)
    replay = _ReplayConnection(connection, replay_items, all_images, software_tag, mrd)
    _CTX.openads = {"input_mode": "", "scans_used": [], "warnings": []}
    try:
        return openrecon_webapp.process_profile(
            replay, config, metadata, PROFILE_PATH, adapter_file=__file__
        )
    finally:
        _CTX.openads = None
