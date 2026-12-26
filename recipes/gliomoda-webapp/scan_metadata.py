#!/usr/bin/env python3
"""Shared MRD metadata validator, provenance, patient check, and replay proxy."""

from __future__ import annotations

import hashlib
import re
from typing import Any

import numpy as np

ROLE_LABELS: dict[str, str] = {"t1c": "T1c", "t2f": "FLAIR", "t1n": "T1", "t2w": "T2"}

_NON_STRUCT_RE = re.compile(
    r"(?:^|[^a-z0-9])(t2\*|t2[-_ ]?star|t2s|t2[-_ ]?(?:gre|ffe|fl2d)|gre[-_ ]?t2|me2d|mffe|hemo"
    r"|swi(?:3d|2d)?|susceptib\w*|swan|qsm|venous[-_ ]?bold|minip"
    r"|dwi(?:3d|2d)?|diff\w*|ep2d[-_ ]?diff|adc|tracew?|b1000|dti"
    r"|tof|angio|mra|localizer|scout|aahead[-_ ]?scout|survey|b0map|b1map"
    r"|bold|fmri|perf\w*|dsc|dce|asl|mrs|spectro\w*|pdw?)(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)
_T1_FLAIR_RE = re.compile(r"(?:^|[^a-z0-9])(t1[-_ ]?(?:w[-_ ]?)?(?:ir[-_ ]?)?(?:flair|tirm)|(?:flair|tirm)[-_ ]?t1)(?:[^a-z0-9]|$)", re.IGNORECASE)
_T2_FLAIR_RE = re.compile(r"(?:^|[^a-z0-9])(t2[-_ ]?(?:w[-_ ]?)?flair|flair|dark[-_ ]?fluid|da[-_ ]?fl|tirm|fluid[-_ ]?attenuat\w*)(?:[^a-z0-9]|$)", re.IGNORECASE)
_T1_RE = re.compile(r"(?:^|[^a-z0-9])(t1(?:w|c|ce|gd|n)?|mp2?[-_ ]?rage|bravo|fspgr|spgr|tfe|vibe|flash)(?:[^a-z0-9]|$)", re.IGNORECASE)
_CONV_T2_RE = re.compile(r"(?:^|[^a-z0-9])(t2(?:w|[-_ ]?(?:tse|fse|space|blade|propeller|haste|cube|vista|frfse|se))?)(?:[^a-z0-9]|$)", re.IGNORECASE)
_NEG_RE = re.compile(
    r"(?:(?:^|[^a-z0-9])(pre|vor|ohne|okm|no|non|w/o|wo|without|sin|sans|senza"
    r"|frei|free|kein|keine|negativ|negative|minus|nativ|native|unenhanced|t1n)(?:[^a-z0-9]|$))"
    r"|(?:(?:^|[^a-z0-9])o(?:\.|[-_ /]+(?:km|kontrast\w*|gd|gad)(?:[^a-z0-9]|$)))"
    r"|(?:(?:^|[^a-z0-9])(?:c|km|gd|gad|ce)-(?:$|[^a-z0-9]))"
    r"|(?:(?:^|\s)-(?:c|km|gd|gad|ce)(?:$|[^a-z0-9]))",
    re.IGNORECASE,
)
_EXPLICIT_POST_RE = re.compile(
    r"(?:(?:^|[^a-z0-9])(t1c|t1ce|t1gd|post|mkm|(?:mit|nach|m|n)\.?[-_ /.]*km|dotarem|gadovist|prohance|clariscan|clariview|elucirem|magnevist|multihance|omniscan)(?:[^a-z0-9]|$))"
    r"|(?:\+[-_ /.]*(?:c|km|gd|gad|ce)(?:[^a-z0-9]|$))|(?:(?:^|[^a-z0-9])(?:c|km|gd|gad)\+(?:[^a-z0-9]|$))",
    re.IGNORECASE,
)
_CONTRAST_NOUN_RE = re.compile(r"(?:^|[^a-z0-9])(contrast|kontrast\w*|ce|gd|gad|gado\w*|km|enhanc\w*)(?:[^a-z0-9]|$)", re.IGNORECASE)
_NO_AGENT = frozenset({"", "none", "no", "n/a", "na", "null", "0", "-", "false", "ohne", "native", "nativ"})


def meta_dict(image: Any, mrd_mod: Any) -> dict[str, Any]:
    raw = getattr(image, "attribute_string", "")
    if not raw or mrd_mod is None:
        return {}
    try:
        meta = mrd_mod.Meta.deserialize(raw)
        return {k: meta[k] for k in meta.keys()}
    except Exception:
        return {}


def text(value: Any) -> str:
    return str((value[0] if value else "") if isinstance(value, (list, tuple)) else (value or "")).strip()


def first_float(*values: Any) -> float | None:
    for raw in values:
        raw = (raw[0] if raw else None) if isinstance(raw, (list, tuple)) else raw
        if raw in (None, ""):
            continue
        try:
            num = float(raw)
        except (TypeError, ValueError):
            continue
        if num == num and abs(num) != float("inf"):
            return num
    return None


def xml_attr(node: Any, *names: str) -> Any:
    for name in names:
        node = getattr(node, name, None)
        node = (node[0] if node else None) if isinstance(node, (list, tuple)) else node
        if node is None:
            return None
    return node


def _acq_ref(images: list[Any], mrd_mod: Any) -> str:
    uids = {text(meta_dict(im, mrd_mod).get("SeriesInstanceUID")) for im in images} - {""}
    if len(uids) == 1:
        uid = next(iter(uids))
        return f"uid:{uid.rsplit('.', 1)[-1][-10:]}-{hashlib.sha256(uid.encode()).hexdigest()[:6]}"
    h = hashlib.sha256()
    for im in sorted(images, key=lambda x: (int(x.getHead().slice), int(x.getHead().image_index))):
        h.update(np.ascontiguousarray(np.asarray(im.data)).tobytes())
    return f"sha:{h.hexdigest()[:10]}"


def scan_provenance(role: str, images: list[Any], metadata: Any, mrd_mod: Any) -> dict[str, str]:
    meta = meta_dict(images[0], mrd_mod) if images else {}
    head = images[0].getHead() if images else None
    desc = text(meta.get("SeriesDescription")) or text(meta.get("SequenceDescription")) or text(meta.get("ProtocolName")) or text(xml_attr(metadata, "measurementInformation", "protocolName")) or role
    series_num = text(meta.get("SeriesNumber")) or (str(int(head.image_series_index)) if head is not None and getattr(head, "image_series_index", None) is not None else "")
    raw_t = text(meta.get("AcquisitionTime"))
    acq_time = f"{raw_t[0:2]}:{raw_t[2:4]}:{raw_t[4:6]}" if len(raw_t) >= 6 and raw_t[:6].isdigit() else raw_t
    ref = _acq_ref(images, mrd_mod) if images else ""
    parts = [p for p in (f"#{series_num}" if series_num else "", acq_time, ref) if p]
    return {
        "role": role, "series": desc, "series_number": series_num or "-",
        "acq_time": acq_time or "-", "acq_ref": ref or "-",
        "label": f"{desc} ({', '.join(parts)})" if parts else desc,
    }


def extract_patient_ids(images: list[Any], metadata: Any, mrd_mod: Any) -> dict[str, str]:
    specs = (("patient_id", "patientID", "PatientID"), ("patient_name", "patientName", "PatientName"), ("patient_birthdate", "patientBirthdate", "PatientBirthDate"))
    found: dict[str, str] = {}
    for field, xml_key, meta_key in specs:
        vals = {re.sub(r"\s+", " ", v).lower() for v in [text(xml_attr(metadata, "subjectInformation", xml_key)), *(text(meta_dict(im, mrd_mod).get(meta_key)) for im in images)] if v}
        if len(vals) > 1:
            raise ValueError("Patient details differ within this scan; refusing to process.")
        if vals:
            found[field] = next(iter(vals))
    return found


def compare_all_role_patients(role_ids: dict[str, dict[str, str]]) -> list[str]:
    """Compare each patient field across all roles; refuse conflicts, warn if incomparable."""
    roles = list(role_ids)
    for field in ("patient_id", "patient_name", "patient_birthdate"):
        present = [(r, role_ids[r][field]) for r in roles if field in role_ids[r]]
        if len({val for _, val in present}) > 1:
            affected = ", ".join(r for r, _ in present)
            raise ValueError(
                f"Patient details differ across roles ({affected}); refusing to mix scans "
                f"from different patients. Resend {affected} for the same patient."
            )
    for i, r1 in enumerate(roles):
        for r2 in roles[i + 1 :]:
            if not (set(role_ids[r1]) & set(role_ids[r2])):
                return ["Patient identity could not be compared across all roles (no common identifier present); verify all scans belong to the same patient."]
    return []


def validate_role_metadata(role: str, images: list[Any], metadata: Any, *, mrd_mod: Any = None, app_label: str | None = None) -> tuple[str, list[str]]:
    if role not in ROLE_LABELS:
        raise ValueError(f"Unsupported MRI role: {role!r}")
    label = scan_provenance("unnamed series" if app_label == "AURORA" else role, images, metadata, mrd_mod)["label"]
    meta = meta_dict(images[0], mrd_mod) if images else {}
    combined = " ".join(n for n in (text(meta.get("SeriesDescription")), text(meta.get("SequenceDescription")), text(meta.get("ProtocolName")), text(xml_attr(metadata, "measurementInformation", "protocolName"))) if n)
    has_agent = text(meta.get("ContrastBolusAgent")).lower() not in _NO_AGENT
    te = first_float(xml_attr(metadata, "sequenceParameters", "TE"), meta.get("EchoTime"))
    tr = first_float(xml_attr(metadata, "sequenceParameters", "TR"), meta.get("RepetitionTime"))
    ti = first_float(xml_attr(metadata, "sequenceParameters", "TI"), meta.get("InversionTime"))
    prefix = "AURORA requires a post-contrast T1w (T1c) scan" if app_label == "AURORA" else f"Scan selected as {ROLE_LABELS[role]} ({role})"

    if _NON_STRUCT_RE.search(combined):
        raise ValueError(f"{prefix}, but header metadata indicates a non-conventional/non-structural sequence ({label}).")

    has_t1_flair = bool(_T1_FLAIR_RE.search(combined))
    no_t1_flair = _T1_FLAIR_RE.sub(" ", combined)
    has_t2_flair = bool(_T2_FLAIR_RE.search(no_t1_flair))
    no_flair = _T2_FLAIR_RE.sub(" ", no_t1_flair)
    has_t1 = has_t1_flair or bool(_T1_RE.search(no_flair))
    has_conv_t2 = (not has_t2_flair) and bool(_CONV_T2_RE.search(no_flair))
    has_neg = bool(_NEG_RE.search(combined))
    has_explicit_post = has_agent or bool(_EXPLICIT_POST_RE.search(combined))
    has_pos = has_explicit_post or (bool(_CONTRAST_NOUN_RE.search(combined)) and not has_neg)
    flair_timing = ti is not None and tr is not None and te is not None and ti >= 1500.0 and tr >= 4000.0 and te >= 50.0

    warnings: list[str] = []
    if role in ("t1c", "t1n"):
        if (has_t2_flair or flair_timing) and not has_t1:
            raise ValueError(f"{prefix}, but header/timing indicates FLAIR ({label}).")
        if has_conv_t2 and not has_t1:
            raise ValueError(f"{prefix}, but header metadata indicates T2w ({label}).")
        if te is not None and te >= 50.0:
            raise ValueError(f"{prefix}, but TE={te:g} ms indicates T2-weighted/long-TE contrast ({label}).")
        if role == "t1c":
            if has_neg and not has_explicit_post:
                raise ValueError(f"{prefix}, but header metadata indicates a pre-contrast/native scan ({label}).")
            if has_neg and has_explicit_post:
                warnings.append(f"Conflicting pre- and post-contrast indicators for role t1c ({label}); verify scan is contrast-enhanced T1w.")
            elif not (has_t1 and has_pos):
                warnings.append(f"Metadata could not confirm post-contrast T1w for role t1c ({label}); verify scan is contrast-enhanced T1w.")
        else:
            if has_pos and not has_neg:
                raise ValueError(f"{prefix}, but header metadata indicates post-contrast T1c ({label}).")
            if has_neg and has_explicit_post:
                warnings.append(f"Conflicting pre- and post-contrast indicators for role t1n ({label}); verify scan is native T1w.")
            elif not (has_t1 and has_neg):
                warnings.append(f"Metadata could not confirm native pre-contrast T1w for role t1n ({label}); verify scan is native T1w.")
    elif role == "t2f":
        if has_t1_flair:
            raise ValueError(f"{prefix}, but header metadata indicates T1-FLAIR rather than T2-FLAIR ({label}).")
        if has_t1 and not has_t2_flair:
            raise ValueError(f"{prefix}, but header metadata indicates T1w ({label}).")
        if te is not None and 0.0 < te < 30.0 and not has_t2_flair:
            raise ValueError(f"{prefix}, but TE={te:g} ms is too short for T2-FLAIR ({label}).")
        if has_conv_t2 and not has_t2_flair and not flair_timing:
            raise ValueError(f"{prefix}, but header metadata indicates conventional T2w ({label}).")
        if not (has_t2_flair or flair_timing):
            warnings.append(f"Metadata could not confirm T2-FLAIR for role t2f ({label}); verify scan is T2-FLAIR.")
    elif role == "t2w":
        if has_t2_flair or flair_timing:
            raise ValueError(f"{prefix}, but header/timing indicates FLAIR ({label}).")
        if has_t1 and not has_conv_t2:
            raise ValueError(f"{prefix}, but header metadata indicates T1w ({label}).")
        if te is not None and 0.0 < te < 30.0 and not has_conv_t2:
            raise ValueError(f"{prefix}, but TE={te:g} ms is too short for conventional T2w ({label}).")
        if not has_conv_t2:
            warnings.append(f"Metadata could not confirm conventional T2w for role t2w ({label}); verify scan is conventional T2w.")
    return label, warnings


def send_originals(connection: Any, images: list[Any], software_tag: str, webapp_mod: Any, mrd_mod: Any) -> None:
    if not images:
        return
    next_idx = max(int(getattr(im.getHead(), "image_series_index", 0)) for im in images) + 1
    batches: list[list[Any]] = []
    try:
        for view in webapp_mod.multi_input.original_views(images, webapp_mod, mrd_mod):
            batches.append(webapp_mod.build_original_series(view, next_idx, software_tag=software_tag, mrd_mod=mrd_mod))
            next_idx += 1
    except Exception:
        batches = [images]
    for series in batches:
        webapp_mod._send_images(connection, series, "original")


class ReplayConnection:
    """Replays pre-read MRD items and returns originals on close iff nothing was sent."""

    def __init__(self, inner: Any, items: list[Any], originals: list[Any], software_tag: str, webapp_mod: Any, mrd_mod: Any, *, waiting_suffix: str = ""):
        self._inner, self._items, self._originals = inner, items, originals
        self._software_tag, self._webapp, self._mrd, self._waiting_suffix = software_tag, webapp_mod, mrd_mod, waiting_suffix
        self.any_sent = False
        self.transport_failed = False

    def __iter__(self):
        yield from self._items
        yield None

    def send_image(self, batch: Any) -> Any:
        try:
            res = self._inner.send_image(batch)
        except Exception:
            self.transport_failed = True
            raise
        if batch:
            self.any_sent = True
        return res

    def send_logging(self, level: Any, message: Any) -> Any:
        if self._waiting_suffix and isinstance(message, str) and "Waiting for " in message:
            message = f"{message} ({self._waiting_suffix})"
        return self._inner.send_logging(level, message)

    def send_close(self) -> Any:
        if not self.any_sent and not self.transport_failed and self._originals:
            send_originals(self._inner, self._originals, self._software_tag, self._webapp, self._mrd)
            self.any_sent = True
        return self._inner.send_close()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)
