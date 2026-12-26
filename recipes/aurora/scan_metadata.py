#!/usr/bin/env python3
"""Shared MRD/DICOM metadata validation, provenance, PII hashing, and original recovery.

Kept byte-for-byte identical in ``recipes/aurora/scan_metadata.py`` and
``recipes/gliomoda-webapp/scan_metadata.py`` so both OpenRecon adapters share
one validator and one original-recovery proxy without modifying
``macros/openrecon`` or ``macros/openrecon_webapp``.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import secrets
from pathlib import Path
from typing import Any, Callable

import numpy as np

ROLE_LABELS: dict[str, str] = {
    "t1c": "T1c",
    "t2f": "FLAIR",
    "t1n": "T1",
    "t2w": "T2",
}

# 1. Explicit non-structural / separate sequence families (never conventional T1/T2/FLAIR).
_T2STAR_RE = re.compile(
    r"(?:^|[^a-z0-9])(t2\*|t2[-_ ]?star|t2s|t2[-_ ]?gre|gre[-_ ]?t2"
    r"|t2[-_ ]?ffe|t2[-_ ]?fl2d|me2d|mffe|hemo)(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)
_SWI_RE = re.compile(
    r"(?:^|[^a-z0-9])(swi(?:3d|2d)?|susceptib\w*|swan|qsm|venous[-_ ]?bold|minip)(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)
_DWI_RE = re.compile(
    r"(?:^|[^a-z0-9])(dwi(?:3d|2d)?|diff\w*|ep2d[-_ ]?diff|adc|tracew?|b1000|dti|resolve[-_ ]?diff)(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)
_OTHER_FAMILY_RE = re.compile(
    r"(?:^|[^a-z0-9])(tof|angio|mra|localizer|scout|aahead[-_ ]?scout|survey"
    r"|b0map|b1map|bold|fmri|perf\w*|dsc|dce|asl|mrs|spectro\w*|pdw?)(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)

# 2. T1-FLAIR (T1-weighted inversion recovery; NOT T2-FLAIR).
_T1_FLAIR_RE = re.compile(
    r"(?:^|[^a-z0-9])(t1[-_ ]?(?:w[-_ ]?)?(?:ir[-_ ]?)?(?:flair|tirm)|(?:flair|tirm)[-_ ]?t1)(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)

# 3. T2-FLAIR (including one-word T2FLAIR, Siemens da-fl / dark-fluid / tirm).
_T2_FLAIR_RE = re.compile(
    r"(?:^|[^a-z0-9])(t2[-_ ]?(?:w[-_ ]?)?flair|flair|dark[-_ ]?fluid"
    r"|da[-_ ]?fl|tirm|fluid[-_ ]?attenuat\w*)(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)

# 4. Conventional T1 and T2 structural families.
_T1_RE = re.compile(
    r"(?:^|[^a-z0-9])(t1(?:w|c|ce|gd|n)?|mprage|mp2rage|bravo|fspgr|spgr|tfe|vibe|flash)(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)
_CONV_T2_RE = re.compile(
    r"(?:^|[^a-z0-9])(t2(?:w|[-_ ]?(?:tse|fse|space|blade|propeller|haste|cube|vista|frfse|se))?)(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)

# 5. Complete negated / pre-contrast phrases — matched and stripped BEFORE positive tokens!
_NEGATED_CONTRAST_RE = re.compile(
    r"(?:^|[^a-z0-9])("
    r"pre[-_ /.]*(?:contrast|kontrast|km|gd|gad|gado\w*|ce|enhanc\w*)"
    r"|non[-_ /.]*(?:contrast|kontrast|enhanc\w*)"
    r"|unenhanced"
    r"|(?:without|w/o|wo|no)[-_ /.]*(?:contrast|kontrast|enhanc\w*|km|gd|gad|gado\w*|ce|iv)"
    r"|(?:ohne|o(?:\.|[-_ /]))[-_ /.]*(?:km|kontrast\w*|contrast|gd|gad|gado\w*)"
    r"|okm"
    r"|(?:km|kontrast\w*|contrast|gad|gd)[-_ /.]*(?:frei|free|los)"
    r"|sin[-_ /.]*contraste?"
    r"|sans[-_ /.]*(?:contraste?|injection|iv)"
    r"|senza[-_ /.]*contrasto"
    r"|t1n"
    r"|nativ(?:e)?"
    r"|pre"
    r")(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)

# 6. Positive post-contrast tokens (checked AFTER stripping complete negated phrases).
_POST_CONTRAST_RE = re.compile(
    r"(?:(?:^|[^a-z0-9])("
    r"t1c|t1ce|t1gd|t1[-_ ]?c|t1[-_ ]?ce|t1[-_ ]?gd|t1[-_ ]?gad"
    r"|post(?:[-_ /.]*(?:contrast|kontrast|km|gd|gad|gado\w*|ce))?"
    r"|ce|gd|gad|gado\w*|dotarem|magnevist|prohance|clariscan|clariview|elucirem|omniscan|multihance"
    r"|enhanc\w*"
    r"|(?:mit|nach|m|n)\.?[-_ /.]*km|mkm|km"
    r"|(?:avec|con)[-_ /.]*(?:contraste?|injection|gad|gd)"
    r"|contrast|kontrast\w*"
    r")(?:[^a-z0-9]|$))"
    r"|(?:\+[-_ /.]*(?:c|km|gd|gad|ce)(?:[^a-z0-9]|$))"
    r"|(?:(?:^|[^a-z0-9])(?:c|km|gd|gad)\+(?:[^a-z0-9]|$))",
    re.IGNORECASE,
)

_NON_CONTRAST_AGENT_VALUES = frozenset(
    {"", "none", "no", "n/a", "na", "null", "0", "-", "false", "ohne", "native", "nativ"}
)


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
    if isinstance(value, (list, tuple)):
        value = value[0] if value else ""
    return str(value or "").strip()


def first_float(*values: Any) -> float | None:
    for raw in values:
        if isinstance(raw, (list, tuple)):
            raw = raw[0] if raw else None
        if raw is None or raw == "":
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
        if isinstance(node, (list, tuple)):
            node = node[0] if node else None
        if node is None:
            return None
    return node


def format_acq_time(raw: str) -> str:
    val = raw.strip()
    if len(val) >= 6 and val[:6].isdigit():
        return f"{val[0:2]}:{val[2:4]}:{val[4:6]}"
    return val


def content_hash_images(images: list[Any]) -> str:
    """Deterministic SHA-256 digest of a scan's pixel arrays and core headers."""
    hasher = hashlib.sha256()
    ordered = sorted(
        images,
        key=lambda im: (
            int(getattr(im.getHead(), "image_series_index", 0)),
            int(getattr(im.getHead(), "slice", 0)),
            int(getattr(im.getHead(), "image_index", 0)),
        ),
    )
    hasher.update(str(len(ordered)).encode("ascii"))
    for im in ordered:
        head = im.getHead()
        arr = np.ascontiguousarray(np.asarray(im.data))
        hasher.update(str(arr.shape).encode("ascii"))
        hasher.update(arr.dtype.str.encode("ascii"))
        pos = np.asarray(getattr(head, "position", (0.0, 0.0, 0.0)), dtype=np.float64)
        hasher.update(pos.tobytes())
        hasher.update(arr.tobytes())
    return hasher.hexdigest()


def acquisition_identity(images: list[Any], mrd_mod: Any) -> tuple[str, str]:
    """Return ``(acquisition_id, compact_acq_ref)`` for an incoming or stored scan.

    Uses ``SeriesInstanceUID`` when present and consistent across slices,
    otherwise falls back to a deterministic content hash of the images.
    """
    uids = {
        text(meta_dict(im, mrd_mod).get("SeriesInstanceUID"))
        for im in images
    }
    uids.discard("")
    if len(uids) == 1:
        uid = next(iter(uids))
        tail = uid.rsplit(".", 1)[-1][-10:]
        short = hashlib.sha256(uid.encode("utf-8")).hexdigest()[:6]
        return f"uid:{uid}", f"uid:{tail}-{short}"
    digest = content_hash_images(images)
    return f"sha:{digest}", f"sha:{digest[:10]}"


def scan_provenance(
    role: str, images: list[Any], metadata: Any, mrd_mod: Any
) -> dict[str, str]:
    """Build non-PII provenance metadata with a compact unique acquisition ref."""
    meta = meta_dict(images[0], mrd_mod) if images else {}
    head = images[0].getHead() if images else None
    desc = (
        text(meta.get("SeriesDescription"))
        or text(meta.get("SequenceDescription"))
        or text(meta.get("ProtocolName"))
        or text(xml_attr(metadata, "measurementInformation", "protocolName"))
        or role
    )
    series_num = text(meta.get("SeriesNumber"))
    if not series_num and head is not None and getattr(head, "image_series_index", None) is not None:
        series_num = str(int(head.image_series_index))
    acq_time = format_acq_time(text(meta.get("AcquisitionTime")))
    acq_id, acq_ref = acquisition_identity(images, mrd_mod) if images else ("", "")
    details: list[str] = []
    if series_num:
        details.append(f"#{series_num}")
    if acq_time:
        details.append(acq_time)
    if acq_ref:
        details.append(acq_ref)
    label = f"{desc} ({', '.join(details)})" if details else desc
    return {
        "role": role,
        "series_description": desc,
        "series_number": series_num,
        "acquisition_time": acq_time,
        "acquisition_id": acq_id,
        "acq_ref": acq_ref,
        "label": label,
    }


def describe_source_series(images: list[Any], metadata: Any, mrd_mod: Any) -> str:
    """Human-readable single-series provenance label for AURORA QC reports."""
    if not images:
        return "unknown"
    prov = scan_provenance("unnamed series", images, metadata, mrd_mod)
    details: list[str] = []
    if prov["series_number"]:
        details.append(f"series #{prov['series_number']}")
    if prov["acquisition_time"]:
        details.append(prov["acquisition_time"])
    if prov["acq_ref"]:
        details.append(prov["acq_ref"])
    desc = prov["series_description"]
    return f"{desc} ({', '.join(details)})" if details else desc


def load_or_create_store_key(store_root: Path) -> bytes:
    """Load or atomically create a private 32-byte HMAC key inside ``store_root``."""
    if store_root.is_symlink():
        raise RuntimeError(f"Scan store must not be a symlink: {store_root}")
    store_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(store_root, 0o700)
    key_path = store_root / ".gliomoda_hmac.key"
    if key_path.is_symlink():
        raise RuntimeError(f"Store HMAC key must not be a symlink: {key_path}")
    if key_path.is_file():
        data = key_path.read_bytes()
        if len(data) == 32:
            return data
    new_key = secrets.token_bytes(32)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    try:
        fd = os.open(str(key_path), flags, 0o600)
        try:
            os.write(fd, new_key)
        finally:
            os.close(fd)
        os.chmod(key_path, 0o600)
        return new_key
    except FileExistsError:
        data = key_path.read_bytes()
        if len(data) != 32:
            raise RuntimeError("Corrupt store HMAC key") from None
        return data


def _norm_ident(value: str) -> str:
    return re.sub(r"\s+", " ", value.strip()).lower()


def extract_patient_hashes(
    images: list[Any], metadata: Any, key: bytes, mrd_mod: Any
) -> dict[str, str]:
    """Hash patient identifiers across XML AND every image slice using HMAC-SHA256.

    Raises ValueError without interpolating any patient values if slices or XML
    disagree within the same scan.
    """
    field_specs = (
        ("patient_id", "patientID", "PatientID"),
        ("patient_name", "patientName", "PatientName"),
        ("patient_birthdate", "patientBirthdate", "PatientBirthDate"),
    )
    digests: dict[str, str] = {}
    for field_name, xml_key, meta_key in field_specs:
        seen_norms: set[str] = set()
        xml_val = text(xml_attr(metadata, "subjectInformation", xml_key))
        if xml_val:
            seen_norms.add(_norm_ident(xml_val))
        for im in images:
            meta = meta_dict(im, mrd_mod)
            im_val = text(meta.get(meta_key))
            if im_val:
                seen_norms.add(_norm_ident(im_val))
        if len(seen_norms) > 1:
            raise ValueError(
                "Patient details differ across images or header metadata within this scan; "
                "refusing to process."
            )
        if len(seen_norms) == 1:
            norm = next(iter(seen_norms))
            digests[field_name] = hmac.new(
                key, f"{field_name}:{norm}".encode("utf-8"), hashlib.sha256
            ).hexdigest()
    return digests


def check_patient_hashes(stored: dict[str, str], incoming: dict[str, str]) -> None:
    """Compare keyed patient hashes without ever logging or exposing values."""
    for field_name in ("patient_id", "patient_name", "patient_birthdate"):
        a = stored.get(field_name)
        b = incoming.get(field_name)
        if a and b and not hmac.compare_digest(str(a), str(b)):
            raise ValueError(
                "Patient details differ under this study; refusing to mix scans "
                "from different patients."
            )


def _strip_all(pattern: re.Pattern[str], source: str) -> tuple[bool, str]:
    matched = False
    current = source
    while True:
        updated, count = pattern.subn(" ", current)
        if count == 0:
            break
        matched = True
        current = updated
    return matched, current


def validate_role_metadata(
    role: str,
    images: list[Any],
    metadata: Any,
    *,
    mrd_mod: Any = None,
    app_label: str | None = None,
) -> tuple[str, list[str]]:
    """Refuse clear role-vs-header contradictions; return ``(label, warnings)``.

    MRD/DICOM timing values (TE, TR, TI) are interpreted strictly in milliseconds.
    """
    if role not in ROLE_LABELS:
        raise ValueError(f"Unsupported MRI role: {role!r}")

    label = (
        describe_source_series(images, metadata, mrd_mod)
        if app_label == "AURORA"
        else scan_provenance(role, images, metadata, mrd_mod)["label"]
    )
    meta = meta_dict(images[0], mrd_mod) if images and mrd_mod is not None else {}

    names = [
        text(meta.get("SeriesDescription")),
        text(meta.get("SequenceDescription")),
        text(meta.get("ProtocolName")),
        text(xml_attr(metadata, "measurementInformation", "protocolName")),
    ]
    combined = " ".join(n for n in names if n)
    raw_agent = text(meta.get("ContrastBolusAgent"))
    has_contrast_agent = raw_agent.lower() not in _NON_CONTRAST_AGENT_VALUES

    # MRD and DICOM sequence timings are in milliseconds.
    te = first_float(xml_attr(metadata, "sequenceParameters", "TE"), meta.get("EchoTime"))
    tr = first_float(xml_attr(metadata, "sequenceParameters", "TR"), meta.get("RepetitionTime"))
    ti = first_float(xml_attr(metadata, "sequenceParameters", "TI"), meta.get("InversionTime"))

    # 1. Separate non-conventional sequence families first.
    has_t2star, text_no_t2star = _strip_all(_T2STAR_RE, combined)
    has_swi = bool(_SWI_RE.search(combined))
    has_dwi = bool(_DWI_RE.search(combined))
    has_other = bool(_OTHER_FAMILY_RE.search(combined))

    prefix = (
        "AURORA requires a post-contrast T1w (T1c) scan"
        if app_label == "AURORA"
        else f"Scan selected as {ROLE_LABELS[role]} ({role})"
    )

    if has_t2star:
        raise ValueError(
            f"{prefix}, but header metadata indicates a T2*/GRE susceptibility scan ({label})."
        )
    if has_swi:
        raise ValueError(
            f"{prefix}, but header metadata indicates an SWI/susceptibility scan ({label})."
        )
    if has_dwi:
        raise ValueError(
            f"{prefix}, but header metadata indicates a DWI/diffusion scan ({label})."
        )
    if has_other:
        raise ValueError(
            f"{prefix}, but header metadata indicates a non-structural/unsupported sequence ({label})."
        )

    # 2. Structural family parsing: T1-FLAIR before T2-FLAIR before conventional T1/T2.
    has_t1_flair, text_no_t1_flair = _strip_all(_T1_FLAIR_RE, text_no_t2star)
    has_t2_flair, text_no_flair = _strip_all(_T2_FLAIR_RE, text_no_t1_flair)
    has_t1 = has_t1_flair or bool(_T1_RE.search(text_no_flair))
    has_conv_t2 = (not has_t2_flair) and bool(_CONV_T2_RE.search(text_no_flair))

    # 3. Complete negated contrast phrases stripped BEFORE positive post-contrast check.
    has_pre, text_no_negated = _strip_all(_NEGATED_CONTRAST_RE, combined)
    has_post = has_contrast_agent or bool(_POST_CONTRAST_RE.search(text_no_negated))

    # TI/TR alone never proves FLAIR (MP2RAGE has long TI and TR with short TE ~3 ms).
    flair_timing = (
        ti is not None
        and tr is not None
        and te is not None
        and ti >= 1500.0
        and tr >= 4000.0
        and te >= 50.0
    )

    warnings: list[str] = []
    if role == "t1c":
        if has_t2_flair and not has_t1:
            raise ValueError(
                f"{prefix}, but header metadata indicates FLAIR ({label})."
            )
        if flair_timing and not has_t1:
            raise ValueError(
                f"{prefix}, but sequence timing (TE={te:g} ms, TI={ti:g} ms, TR={tr:g} ms) "
                f"indicates FLAIR ({label})."
            )
        if has_conv_t2 and not has_t1:
            raise ValueError(
                f"{prefix}, but header metadata indicates T2w ({label})."
            )
        if te is not None and te >= 50.0:
            raise ValueError(
                f"{prefix}, but TE={te:g} ms indicates a T2-weighted/long-TE scan ({label})."
            )
        if has_pre and not has_post:
            raise ValueError(
                f"{prefix}, but header metadata indicates a pre-contrast/native scan ({label})."
            )
        if has_pre and has_post:
            warnings.append(
                f"Conflicting pre- and post-contrast metadata indicators for role t1c ({label}); "
                "verify this scan is contrast-enhanced T1w."
            )
        elif not has_post:
            warnings.append(
                f"Metadata could not confirm post-contrast T1w for role t1c ({label}); "
                "verify this scan is contrast-enhanced T1w."
            )
    elif role == "t1n":
        if has_t2_flair and not has_t1:
            raise ValueError(
                f"{prefix}, but header metadata indicates FLAIR ({label})."
            )
        if flair_timing and not has_t1:
            raise ValueError(
                f"{prefix}, but sequence timing (TE={te:g} ms, TI={ti:g} ms, TR={tr:g} ms) "
                f"indicates FLAIR ({label})."
            )
        if has_conv_t2 and not has_t1:
            raise ValueError(
                f"{prefix}, but header metadata indicates T2w ({label})."
            )
        if te is not None and te >= 50.0:
            raise ValueError(
                f"{prefix}, but TE={te:g} ms indicates a T2-weighted/long-TE scan ({label})."
            )
        if has_post and not has_pre:
            raise ValueError(
                f"{prefix}, but header metadata indicates post-contrast T1c ({label})."
            )
        if has_pre and has_post:
            warnings.append(
                f"Conflicting pre- and post-contrast metadata indicators for role t1n ({label}); "
                "verify this scan is native T1w."
            )
        elif not has_t1 and not has_pre:
            warnings.append(
                f"Metadata could not confirm pre-contrast T1w for role t1n ({label}); "
                "verify this scan is native T1w."
            )
    elif role == "t2f":
        if has_t1_flair:
            raise ValueError(
                f"{prefix}, but header metadata indicates T1-FLAIR rather than T2-FLAIR ({label})."
            )
        if has_t1 and not has_t2_flair:
            raise ValueError(
                f"{prefix}, but header metadata indicates T1w ({label})."
            )
        if te is not None and 0.0 < te < 30.0 and not has_t2_flair:
            raise ValueError(
                f"{prefix}, but TE={te:g} ms is too short for T2-FLAIR ({label})."
            )
        if has_conv_t2 and not has_t2_flair and not flair_timing:
            raise ValueError(
                f"{prefix}, but header metadata indicates conventional non-FLAIR T2w ({label})."
            )
        if not has_t2_flair and not flair_timing:
            warnings.append(
                f"Metadata could not confirm T2-FLAIR for role t2f ({label}); "
                "verify this scan is T2-FLAIR."
            )
    elif role == "t2w":
        if has_t2_flair or flair_timing:
            raise ValueError(
                f"{prefix}, but header metadata/timing indicates FLAIR ({label})."
            )
        if has_t1 and not has_conv_t2:
            raise ValueError(
                f"{prefix}, but header metadata indicates T1w ({label})."
            )
        if te is not None and 0.0 < te < 30.0 and not has_conv_t2:
            raise ValueError(
                f"{prefix}, but TE={te:g} ms is too short for conventional T2w ({label})."
            )
        if not has_conv_t2:
            warnings.append(
                f"Metadata could not confirm conventional T2w for role t2w ({label}); "
                "verify this scan is conventional T2-weighted."
            )

    return label, warnings


def extract_report_error(argv: list[str]) -> str:
    """Extract a structured error message from ``--report`` JSON after CLI failure."""
    try:
        idx = argv.index("--report")
        report_path = Path(argv[idx + 1])
    except (ValueError, IndexError):
        return ""
    if not report_path.is_file() or report_path.is_symlink():
        return ""
    try:
        data = json.loads(report_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return ""
    if not isinstance(data, dict):
        return ""
    err = data.get("error")
    if isinstance(err, dict):
        return str(err.get("message") or err.get("detail") or "").strip()
    return str(err or "").strip()


class RecoveringConnection:
    """Connection proxy ensuring incoming originals return exactly once on any failure.

    Tracks original vs derived deliveries independently so:
    - When ``sendoriginal=True``, originals already sent by ``process_profile``
      are never duplicated.
    - When ``sendoriginal=False``, normal successful runs honor the flag, while
      every refusal, assembly error, and CLI failure returns the incoming
      originals unchanged exactly once before ``send_close()``.
    """

    def __init__(
        self,
        inner: Any,
        *,
        profile_path: Path,
        webapp_mod: Any,
        mrd_getter: Callable[[], Any],
    ):
        self._inner = inner
        self._profile_path = profile_path
        self._webapp = webapp_mod
        self._mrd_getter = mrd_getter
        self.received_images: list[Any] = []
        self.originals_sent = False
        self.derived_sent = False
        self.had_error = False

    def __iter__(self):
        mrd_mod = self._mrd_getter()
        for item in self._inner:
            if item is not None and (
                (mrd_mod is not None and isinstance(item, mrd_mod.Image))
                or hasattr(item, "getHead")
            ):
                self.received_images.append(item)
            yield item

    def _is_derived_batch(self, batch: list[Any]) -> bool:
        if not batch:
            return False
        mrd_mod = self._mrd_getter()
        meta = meta_dict(batch[0], mrd_mod)
        image_type = text(meta.get("ImageType")).upper()
        return image_type.startswith("DERIVED")

    def send_image(self, batch: Any) -> Any:
        items = list(batch)
        if items:
            if self._is_derived_batch(items):
                self.derived_sent = True
            else:
                self.originals_sent = True
        return self._inner.send_image(items)

    def _recover_originals_if_needed(self) -> None:
        if self.originals_sent or not self.received_images:
            return
        mrd_mod = self._mrd_getter()
        software_tag = "OpenRecon"
        try:
            profile = json.loads(self._profile_path.read_text(encoding="utf-8"))
            software_tag = str(profile.get("software_name") or software_tag)
        except Exception:
            pass
        next_idx = (
            max(
                int(getattr(im.getHead(), "image_series_index", 0))
                for im in self.received_images
            )
            + 1
        )
        try:
            views = self._webapp.multi_input.original_views(
                self.received_images, self._webapp, mrd_mod
            )
            for view in views:
                series = self._webapp.build_original_series(
                    view, next_idx, software_tag=software_tag, mrd_mod=mrd_mod
                )
                self._webapp._send_images(self, series, "original")
                next_idx += 1
        except Exception:
            # Last-resort fallback if incoming headers were too malformed to group.
            self.send_image(self.received_images)
        self.originals_sent = True

    def send_logging(self, level: Any, message: Any) -> Any:
        level_str = str(level).upper()
        if level_str == "ERROR" or level == getattr(
            self._webapp.constants, "MRD_LOGGING_ERROR", "ERROR"
        ):
            self.had_error = True
            self._recover_originals_if_needed()
        return self._inner.send_logging(level, message)

    def send_close(self) -> Any:
        if self.had_error or not self.derived_sent:
            self._recover_originals_if_needed()
        return self._inner.send_close()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)
