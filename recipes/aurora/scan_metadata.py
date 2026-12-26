#!/usr/bin/env python3
"""Shared MRD metadata validator, XML evidence propagation, identity checks, and replay proxy."""

from __future__ import annotations

import copy
import hashlib
import json
import re
from typing import Any

import numpy as np

ROLE_LABELS: dict[str, str] = {"t1c": "T1c", "t2f": "FLAIR", "t1n": "T1", "t2w": "T2"}
EVIDENCE_META_KEY = "GliomodaEvidence"
FIXED_NOTICE = (
    "Only tissue inside the extracted brain is analysed. Tumours at the skull base "
    "or outside the brain, and very small tumours, can be missed. Check the brain "
    "mask. An empty result does not exclude disease. Research use only, not for diagnosis."
)
_CLI_SHORT_NOTICE = FIXED_NOTICE.replace(" Check the brain mask.", "")

_UNICODE_DASH_RE = re.compile(r"[\u2010-\u2015\u2212]")
_KEEP_OR_SEP_RE = re.compile(r"(?<![a-z0-9])(?:w/o|[mno]\.km)(?![a-z0-9])|\d+\.\d+|[./]+", re.IGNORECASE)
_DATE_RE = re.compile(r"^(\d{4})[-/.]?(\d{2})[-/.]?(\d{2})$")
_FAT_SAT_RE = re.compile(
    r"(?<![a-z0-9])("
    r"(?:no|non|ohne|w/o|wo|without)[- ]*(?:fat[- ]*sat[a-z]*|fatsat|fs|spir|spair|stir|water[- ]*ex[a-z]*|dixon)"
    r"|(?:fat[- ]*sat[a-z]*|fatsat|fs)[- ]*off"
    r")(?![a-z0-9])",
    re.IGNORECASE,
)
_NON_STRUCT_RE = re.compile(
    r"(?<![a-z0-9])(t2\*|t2[- ]?star|t2s|t2[- ]?(?:gre|ffe|fl2d)|gre[- ]?t2|me2d|mffe|hemo"
    r"|swi(?:3d|2d)?|susceptib[a-z]*|swan|qsm|venous[- ]?bold|minip"
    r"|dwi(?:3d|2d)?|diff[a-z]*|ep2d[- ]?diff|adc|tracew?|b1000|dti"
    r"|tof|angio|mra|localizer|scout|aahead[- ]?scout|survey|b0map|b1map"
    r"|bold|fmri|perf[a-z]*|dsc|dce|asl|mrs|spectro[a-z]*|pdw?)(?![a-z0-9])",
    re.IGNORECASE,
)
_T1_FLAIR_RE = re.compile(r"(?<![a-z0-9])(t1[- ]?(?:w[- ]?)?(?:ir[- ]?)?(?:flair|tirm)|(?:flair|tirm)[- ]?t1)(?![a-z0-9])", re.IGNORECASE)
_T2_FLAIR_RE = re.compile(r"(?<![a-z0-9])(t2[- ]?(?:w[- ]?)?flair|flair|dark[- ]?fluid|da[- ]?fl|tirm|fluid[- ]?attenuat[a-z]*)(?![a-z0-9])", re.IGNORECASE)
_T1_RE = re.compile(r"(?<![a-z0-9])(t1(?:w|c|ce|gd|n)?|st1w|mp2?[- ]?rage|bravo|fspgr|spgr|tfe|vibe|flash)(?![a-z0-9])", re.IGNORECASE)
_CONV_T2_RE = re.compile(r"(?<![a-z0-9])(t2(?:w|[- ]?(?:tse|fse|space|blade|propeller|haste|cube|vista|frfse|se))?)(?![a-z0-9])", re.IGNORECASE)
_AGENT_BRAND = (
    r"gadolinium|gadobutrol|gadoterate|gadoteridol|gadopiclenol|gadobenate|"
    r"gadodiamide|gadopentetate|gadoxetate|gadoversetamide|gado[a-z]*|"
    r"gadovist|gadavist|dotarem|clariscan|clariview|prohance|elucirem|vueway|"
    r"magnevist|multihance|primovist|eovist|omniscan|optimark|artirem"
)
_CONTRAST_TERM = rf"(?:{_AGENT_BRAND}|contrast|kontrast[a-z]*|contraste|contrasto|enhanc[a-z]*|km|gd|gad|ce)"
_NEG_CONTRAST_PHRASE_RE = re.compile(
    rf"(?:(?<![a-z0-9])("
    rf"(?:pre|vor|ohne|o\.|o |no|non|not|none|w/o|wo|without|kein|keine|sin|sans|senza)[- ]*(?:iv[- ]*)?(?:{_CONTRAST_TERM}|injection|administered|given|iv)"
    rf"|okm"
    rf"|(?:{_CONTRAST_TERM})[- ]*(?:frei|free|los|negativ|negative|none|no|not[- ]*(?:given|administered))"
    rf")(?![a-z0-9]))"
    rf"|(?:(?<![a-z0-9])(?:c|km|gd|gad)-(?:$|\s))"
    rf"|(?:(?:^|\s)-(?:c|km|gd|gad)(?:$|\s))",
    re.IGNORECASE,
)
_STANDALONE_NATIVE_RE = re.compile(
    r"(?<![a-z0-9])(nativ|native|unenhanced|t1n|pre(?![- ]*op(?![a-z0-9])))(?![a-z0-9])",
    re.IGNORECASE,
)
_EXPLICIT_POST_RE = re.compile(
    rf"(?:(?<![a-z0-9])(t1c|t1ce|t1gd|post|mkm|(?:mit|nach|m|n)\.?[- ]*km|{_AGENT_BRAND})(?![a-z0-9]))"
    r"|(?:\+[- ]*(?:c|km|gd|gad|ce)(?![a-z0-9]))|(?:(?<![a-z0-9])(?:c|km|gd|gad)\+(?![a-z0-9]))",
    re.IGNORECASE,
)
_CONTRAST_NOUN_RE = re.compile(rf"(?<![a-z0-9])({_CONTRAST_TERM})(?![a-z0-9])", re.IGNORECASE)
_SUSPICIOUS_MINUS_RE = re.compile(
    r"(?:^|[\s,;(\[])-|-(?:$|[\s,;)\]])|\(\s*-\s*\)|\[\s*-\s*\]"
    r"|-(?:c|km|gd|gad|ce|post|contrast|kontrast[a-z]*)(?![a-z0-9])"
    r"|(?<![a-z0-9])(?:c|km|gd|gad|ce|post|contrast|kontrast[a-z]*)-",
    re.IGNORECASE,
)
_CONTRAST_WORD = rf"(?:{_CONTRAST_TERM}|post|\+c|\+km|\+gd|\+gad|c\+|km\+|gd\+)"
_ZERO_QTY = r"0+(?:[.,]0+)?(?:\s*(?:ml|cc|mmol|mg|g|l))?"
_CONTRAST_ZERO_RE = re.compile(
    rf"(?:(?<![a-z0-9]){_CONTRAST_WORD}[\s(\[-]*{_ZERO_QTY}(?![a-z0-9]|[.,]\d))"
    rf"|(?:(?<![a-z0-9.,]){_ZERO_QTY}[\s)\]-]*{_CONTRAST_WORD}(?![a-z0-9]))",
    re.IGNORECASE,
)
_BARE_ZERO_RE = re.compile(rf"^{_ZERO_QTY}$", re.IGNORECASE)
_BARE_NEG_RE = re.compile(r"^(?:none|no|non|ohne|kein|keine|false|negative|negativ|free|frei|without|w/o|wo|sin|sans|senza)$", re.IGNORECASE)
_NUMERIC_RE = re.compile(r"^(?:\d+(?:\.\d+)?(?:mm|cm|ms|s|t|ch|deg|hz|iso|x\d+)?|[psr]\d+|v\d+)$")
_TOKEN_RE = re.compile(r"(?:\+(?:c|km|gd|gad|ce)|(?:c|km|gd|gad)\+|[mno]\.km|w/o|[a-z0-9]+(?:\.[a-z0-9]+)?)", re.IGNORECASE)
_HARMLESS_SEP_RE = re.compile(r"^[\s.,;()-]*$")

_COMMON_VOCAB = frozenset({
    "ax", "axial", "tra", "trans", "transverse", "sag", "sagittal", "cor", "coronal", "obl", "oblique",
    "iso", "isotropic", "3d", "2d", "mpr", "orig", "nd", "dis2d", "dis3d", "fil", "norm", "fov",
    "brain", "head", "kopf", "schaedel", "neuro", "cerebrum", "skull", "whole", "hirn",
    "ipat", "grappa", "sense", "cs", "caipi", "asset", "arc", "hyper", "smart", "speed", "fast", "hr",
    "mvxd", "blade", "propeller", "cube", "vista", "space", "view", "clear", "opt", "preop", "nav", "neuronav",
    "te", "tr", "ti", "fa", "bw", "fs", "fatsat", "fat", "sat", "spir", "spair", "dixon", "water", "we", "in", "out",
})
_T1_SEQ_VOCAB = frozenset({"t1", "t1w", "t1c", "t1ce", "t1gd", "st1w", "mprage", "mp2rage", "mp", "rage", "bravo", "fspgr", "spgr", "tfe", "vibe", "flash", "se", "tse", "fse", "fl2d", "fl3d", "ir"})
_POST_VOCAB = frozenset({"+c", "+km", "+gd", "+gad", "+ce", "c+", "km+", "gd+", "gad+", "post", "ce", "gd", "gad", "gado", "gadolinium", "gadobutrol", "gadovist", "dotarem", "prohance", "clariscan", "clariview", "elucirem", "magnevist", "multihance", "omniscan", "km", "mkm", "m.km", "n.km", "m", "n", "mit", "nach", "contrast", "kontrast", "kontrastmittel", "enhanced"})
_NATIVE_VOCAB = frozenset({"t1n", "pre", "vor", "ohne", "o", "o.km", "okm", "no", "non", "w/o", "wo", "without", "sin", "sans", "senza", "frei", "free", "kein", "keine", "negativ", "negative", "minus", "nativ", "native", "unenhanced", "contrast", "kontrast", "kontrastmittel", "contraste", "contrasto", "injection", "iv", "c", "km", "gd", "gad", "ce", "enhanced"})
_FLAIR_VOCAB = frozenset({"t2", "t2w", "t2flair", "flair", "tirm", "da", "fl", "dark", "fluid", "attenuated", "ir", "se", "tse", "fse"})
_T2_VOCAB = frozenset({"t2", "t2w", "se", "tse", "fse", "frfse", "haste", "turbo", "spin", "echo"})


def normalize_notices(raw: Any) -> list[str]:
    items = [raw] if isinstance(raw, str) else ([v for v in raw if isinstance(v, str)] if type(raw) in (list, tuple) else [])
    drop = {FIXED_NOTICE, _CLI_SHORT_NOTICE}
    extras: list[str] = []
    for s in items:
        norm = " ".join(s.split())
        if norm and norm not in drop and norm not in extras:
            extras.append(norm)
    return [FIXED_NOTICE, *extras]


def _is_seq(value: Any) -> bool:
    """True only for plain built-in list/tuple containers, never XmlDate or namedtuple subclasses."""
    return type(value) in (list, tuple)


def texts(value: Any) -> list[str]:
    """R1: flatten any metadata/header field into nonempty scalar strings."""
    if value is None:
        return []
    if _is_seq(value):
        out: list[str] = []
        for item in value:
            out.extend(texts(item))
        return out
    s = str(value).strip()
    return [s] if s else []


def text(value: Any) -> str:
    vals = texts(value)
    return vals[0] if vals else ""


def xml_attrs(node: Any, *names: str) -> list[Any]:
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


def all_floats(*values: Any) -> list[float]:
    out: list[float] = []
    for raw in values:
        for s in texts(raw):
            try:
                num = float(s)
            except ValueError:
                continue
            if num == num and abs(num) != float("inf"):
                out.append(num)
    return out


def meta_dict(image: Any, mrd_mod: Any) -> dict[str, Any]:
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


def _norm_id(raw: str) -> str:
    """F5: PatientID is compared exactly after trimming outer spaces."""
    return raw.strip()


def _norm_person_name(raw: str) -> str:
    parts = [re.sub(r"\s+", " ", p).strip() for p in raw.split("^")]
    while parts and not parts[-1]:
        parts.pop()
    return "^".join(parts).lower()


def _norm_date(raw: str) -> str:
    s = re.sub(r"\s+", "", raw)
    m = _DATE_RE.match(s)
    return f"{m.group(1)}{m.group(2)}{m.group(3)}" if m else s.lower()


_PATIENT_SPECS = (
    ("patient_id", "patientID", "PatientID", _norm_id),
    ("patient_name", "patientName", "PatientName", _norm_person_name),
    ("patient_birthdate", "patientBirthdate", "PatientBirthDate", _norm_date),
)


def extract_patient_ids(images: list[Any], metadata: Any, mrd_mod: Any, *, use_evidence: bool = True) -> dict[str, str]:
    ev = _read_embedded_evidence(images, mrd_mod) if use_evidence else {}
    ev_pat = ev.get("patient_ids") if isinstance(ev.get("patient_ids"), dict) else {}
    found: dict[str, str] = {}
    for field, xml_key, meta_key, norm in _PATIENT_SPECS:
        raw_vals = texts([ev_pat.get(field), xml_attrs(metadata, "subjectInformation", xml_key), *(meta_dict(im, mrd_mod).get(meta_key) for im in images)])
        vals = {norm(v) for v in raw_vals if norm(v)}
        if len(vals) > 1:
            raise ValueError("Patient details differ within this scan; refusing to process.")
        if vals:
            found[field] = next(iter(vals))
    return found


def validate_uid_fields(images: list[Any], metadata: Any, mrd_mod: Any) -> None:
    """R2: enforce single-valued StudyInstanceUID and SeriesInstanceUID within one series."""
    study_uids: set[str] = set()
    series_uids: set[str] = set()
    study_uids.update(texts(xml_attrs(metadata, "studyInformation", "studyInstanceUID")))
    for im in images:
        meta = meta_dict(im, mrd_mod)
        raw_study = meta.get("StudyInstanceUID")
        if _is_seq(raw_study):
            has_empty = any(x is None or not str(x).strip() for x in raw_study)
            nonempty = texts(raw_study)
            if has_empty and nonempty:
                raise ValueError("Malformed StudyInstanceUID contains empty elements alongside a UID; refusing to process.")
        study_uids.update(texts(raw_study))
        series_uids.update(texts(meta.get("SeriesInstanceUID")))
    if len(study_uids) > 1:
        raise ValueError("StudyInstanceUID differs within this scan; refusing to process.")
    if len(series_uids) > 1:
        raise ValueError("SeriesInstanceUID differs within this series; refusing to process.")


def compare_all_role_patients(role_ids: dict[str, dict[str, Any]]) -> list[str]:
    roles = list(role_ids)
    for field, _, _, norm in _PATIENT_SPECS:
        present: list[tuple[str, str]] = []
        for r in roles:
            vals = {norm(v) for v in texts(role_ids[r].get(field)) if norm(v)}
            if len(vals) > 1:
                raise ValueError(f"Patient details differ within role {r}; refusing to mix scans from different patients.")
            if vals:
                present.append((r, next(iter(vals))))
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


def _read_embedded_evidence(images: list[Any], mrd_mod: Any) -> dict[str, Any]:
    if not images:
        return {}
    raw = text(meta_dict(images[0], mrd_mod).get(EVIDENCE_META_KEY))
    if not raw:
        return {}
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else {}
    except json.JSONDecodeError:
        return {}


def build_evidence_json(images: list[Any], metadata: Any, mrd_mod: Any) -> str:
    metas = [meta_dict(im, mrd_mod) for im in images]
    ev = {
        "series_description": list(dict.fromkeys(texts([m.get("SeriesDescription") for m in metas]))),
        "sequence_description": list(dict.fromkeys(texts([m.get("SequenceDescription") for m in metas]))),
        "meta_protocol_name": list(dict.fromkeys(texts([m.get("ProtocolName") for m in metas]))),
        "protocol_name": list(dict.fromkeys(texts(xml_attrs(metadata, "measurementInformation", "protocolName")))),
        "contrast_agent": list(dict.fromkeys(texts([m.get("ContrastBolusAgent") for m in metas]))),
        "te": sorted(set(all_floats(xml_attrs(metadata, "sequenceParameters", "TE"), *[m.get("EchoTime") for m in metas]))),
        "tr": sorted(set(all_floats(xml_attrs(metadata, "sequenceParameters", "TR"), *[m.get("RepetitionTime") for m in metas]))),
        "ti": sorted(set(all_floats(xml_attrs(metadata, "sequenceParameters", "TI"), *[m.get("InversionTime") for m in metas]))),
        "patient_ids": extract_patient_ids(images, metadata, mrd_mod, use_evidence=False),
    }
    return json.dumps(ev, separators=(",", ":"), sort_keys=True)


def _clean_text(raw: str) -> str:
    s = _UNICODE_DASH_RE.sub("-", raw)
    s = re.sub(r"(?<![a-z0-9])([mno])\.[_\s]*km(?![a-z0-9])", r"\1.km", s, flags=re.IGNORECASE)
    s = s.replace("_", " ")
    s = _KEEP_OR_SEP_RE.sub(lambda m: " " if m.group(0)[0] in "./" else m.group(0), s)
    s = re.sub(r"\s+", " ", s).strip()
    return re.sub(r"\s+", " ", _FAT_SAT_RE.sub(" ", s)).strip()


def _analyze_contrast_text(raw: str, *, is_agent: bool) -> tuple[bool, bool, bool, bool, bool, str]:
    """F1/F2/F4: per-text contrast extraction.
    Returns (has_contrast, has_native, has_zero, has_minus, bare_neg, remainder).
    1) Remove negated and zero-amount contrast phrases (recording native/zero).
    2) Check what remains for positive contrast words and standalone native words.
    """
    clean = _clean_text(raw)
    if not clean:
        return False, False, False, False, False, ""
    has_native = False
    has_zero = False
    bare_neg = False
    rem = clean

    if _NEG_CONTRAST_PHRASE_RE.search(rem):
        has_native = True
        rem = re.sub(r"\s+", " ", _NEG_CONTRAST_PHRASE_RE.sub(" ", rem)).strip()

    if _CONTRAST_ZERO_RE.search(rem):
        has_zero = True
        if is_agent:
            has_native = True
        rem = re.sub(r"\s+", " ", _CONTRAST_ZERO_RE.sub(" ", rem)).strip()
    elif is_agent and _BARE_ZERO_RE.match(rem):
        has_zero = True
        has_native = True
        rem = ""

    if is_agent and rem and _BARE_NEG_RE.match(rem):
        bare_neg = True
        rem = ""

    has_minus = bool(_SUSPICIOUS_MINUS_RE.search(rem))
    if _STANDALONE_NATIVE_RE.search(rem):
        has_native = True
        rem = re.sub(r"\s+", " ", _STANDALONE_NATIVE_RE.sub(" ", rem)).strip()

    if is_agent:
        has_contrast = bool(rem and not has_minus and (_EXPLICIT_POST_RE.search(rem) or _CONTRAST_NOUN_RE.search(rem)))
    else:
        has_contrast = bool(not has_minus and (_EXPLICIT_POST_RE.search(rem) or _CONTRAST_NOUN_RE.search(rem)))
    return has_contrast, has_native, has_zero, has_minus, bare_neg, rem


def _tokens_known(clean_text: str, allowed: frozenset[str]) -> bool:
    if not _HARMLESS_SEP_RE.match(_TOKEN_RE.sub(" ", clean_text)):
        return False
    tokens = [m.group(0).lower() for m in _TOKEN_RE.finditer(clean_text)]
    return bool(tokens) and all(tok in allowed or bool(_NUMERIC_RE.match(tok)) for tok in tokens)


def _acq_ref(images: list[Any], mrd_mod: Any) -> str:
    uids = set(texts([meta_dict(im, mrd_mod).get("SeriesInstanceUID") for im in images]))
    if len(uids) == 1:
        uid = next(iter(uids))
        return f"uid:{uid.rsplit('.', 1)[-1][-10:]}-{hashlib.sha256(uid.encode()).hexdigest()[:6]}"
    h = hashlib.sha256()
    for im in sorted(images, key=lambda x: (int(x.getHead().slice), int(x.getHead().image_index))):
        h.update(np.ascontiguousarray(np.asarray(im.data)).tobytes())
    return f"sha:{h.hexdigest()[:10]}"


def scan_provenance(role: str, images: list[Any], metadata: Any, mrd_mod: Any, *, use_evidence: bool = True) -> dict[str, str]:
    meta = meta_dict(images[0], mrd_mod) if images else {}
    ev = _read_embedded_evidence(images, mrd_mod) if use_evidence else {}
    head = images[0].getHead() if images else None
    desc = (
        text(meta.get("SeriesDescription")) or text(ev.get("series_description"))
        or text(meta.get("SequenceDescription")) or text(ev.get("sequence_description"))
        or text(meta.get("ProtocolName")) or text(ev.get("meta_protocol_name"))
        or text(xml_attrs(metadata, "measurementInformation", "protocolName")) or text(ev.get("protocol_name"))
        or role
    )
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


def validate_role_metadata(role: str, images: list[Any], metadata: Any, *, mrd_mod: Any = None, app_label: str | None = None, use_evidence: bool = True) -> tuple[str, list[str]]:
    """Evaluate sequence words across all texts (specific over generic) and contrast/native per text."""
    if role not in ROLE_LABELS:
        raise ValueError(f"Unsupported MRI role: {role!r}")
    label = scan_provenance("unnamed series" if app_label == "AURORA" else role, images, metadata, mrd_mod, use_evidence=use_evidence)["label"]
    metas = [meta_dict(im, mrd_mod) for im in images]
    ev = _read_embedded_evidence(images, mrd_mod) if use_evidence else {}
    unique_names = sorted(
        set(
            texts([
                *[m.get("SeriesDescription") for m in metas], ev.get("series_description"),
                *[m.get("SequenceDescription") for m in metas], ev.get("sequence_description"),
                *[m.get("ProtocolName") for m in metas], ev.get("meta_protocol_name"),
                xml_attrs(metadata, "measurementInformation", "protocolName"), ev.get("protocol_name"),
            ])
        )
    )
    unique_agents = sorted(set(texts([*[m.get("ContrastBolusAgent") for m in metas], ev.get("contrast_agent")])))
    clean = " ; ".join(c for c in (_clean_text(n) for n in unique_names) if c)

    # F1/F2/F4: evaluate every distinct text (descriptions, protocols, agents) separately, then take the union.
    has_contrast = False
    has_native = False
    has_zero = False
    has_minus = False
    agent_bare_neg = False
    name_remainders: list[str] = []
    for n in unique_names:
        c, nat, z, mi, _, rem = _analyze_contrast_text(n, is_agent=False)
        has_contrast |= c
        has_native |= nat
        has_zero |= z
        has_minus |= mi
        if rem:
            name_remainders.append(rem)
    for a in unique_agents:
        c, nat, z, mi, bneg, _ = _analyze_contrast_text(a, is_agent=True)
        has_contrast |= c
        has_native |= nat
        has_zero |= z
        has_minus |= mi
        agent_bare_neg |= bneg
    clean_rem = " ; ".join(name_remainders)

    tes = all_floats(xml_attrs(metadata, "sequenceParameters", "TE"), *[m.get("EchoTime") for m in metas], ev.get("te"))
    trs = all_floats(xml_attrs(metadata, "sequenceParameters", "TR"), *[m.get("RepetitionTime") for m in metas], ev.get("tr"))
    tis = all_floats(xml_attrs(metadata, "sequenceParameters", "TI"), *[m.get("InversionTime") for m in metas], ev.get("ti"))
    long_te = next((v for v in tes if v >= 50.0), None)
    short_te = next((v for v in tes if 0.0 < v < 30.0), None)
    flair_timing = any(v >= 1500.0 for v in tis) and any(v >= 4000.0 for v in trs) and long_te is not None
    prefix = "AURORA requires a post-contrast T1w (T1c) scan" if app_label == "AURORA" else f"Scan selected as {ROLE_LABELS[role]} ({role})"

    if _NON_STRUCT_RE.search(clean):
        raise ValueError(f"{prefix}, but header metadata indicates a non-conventional/non-structural sequence ({label}).")
    if has_contrast and (has_native or has_zero or agent_bare_neg):
        raise ValueError(f"{prefix}, but header metadata contains conflicting pre-contrast/post-contrast evidence ({label}).")

    has_t1_flair = bool(_T1_FLAIR_RE.search(clean))
    no_t1_flair = _T1_FLAIR_RE.sub(" ", clean)
    has_t2_flair = bool(_T2_FLAIR_RE.search(no_t1_flair))
    no_flair = _T2_FLAIR_RE.sub(" ", no_t1_flair)
    has_t1 = has_t1_flair or bool(_T1_RE.search(no_flair))
    has_conv_t2 = (not has_t2_flair) and bool(_CONV_T2_RE.search(no_flair))
    has_ambig_sign = has_minus or has_zero

    warnings: list[str] = []
    if role in ("t1c", "t1n"):
        if has_t2_flair or (flair_timing and not has_t1):
            raise ValueError(f"{prefix}, but header/timing indicates FLAIR ({label}).")
        if has_conv_t2:
            raise ValueError(f"{prefix}, but header metadata indicates T2w ({label}).")
        if long_te is not None:
            raise ValueError(f"{prefix}, but TE={long_te:g} ms indicates T2-weighted/long-TE contrast ({label}).")
        if role == "t1c":
            if has_native:
                raise ValueError(f"{prefix}, but header metadata indicates a pre-contrast/native scan ({label}).")
            allowed = _COMMON_VOCAB | _T1_SEQ_VOCAB | _POST_VOCAB | ({"flair", "tirm"} if has_t1_flair else set())
            if not (has_t1 and has_contrast and not agent_bare_neg and not has_ambig_sign and _tokens_known(clean_rem, allowed)):
                warnings.append(f"Metadata could not confirm post-contrast T1w for role t1c ({label}); verify scan is contrast-enhanced T1w.")
        else:
            if has_contrast and not agent_bare_neg and not has_ambig_sign and _tokens_known(clean_rem, _COMMON_VOCAB | _T1_SEQ_VOCAB | _POST_VOCAB | ({"flair", "tirm"} if has_t1_flair else set())):
                raise ValueError(f"{prefix}, but header metadata indicates post-contrast T1c ({label}).")
            allowed = _COMMON_VOCAB | _T1_SEQ_VOCAB | _NATIVE_VOCAB | ({"flair", "tirm"} if has_t1_flair else set())
            if not (has_t1 and has_native and not has_contrast and _tokens_known(clean_rem, allowed)):
                warnings.append(f"Metadata could not confirm native pre-contrast T1w for role t1n ({label}); verify scan is native T1w.")
    elif role == "t2f":
        if has_t1_flair:
            raise ValueError(f"{prefix}, but header metadata indicates T1-FLAIR rather than T2-FLAIR ({label}).")
        if has_t1:
            raise ValueError(f"{prefix}, but header metadata indicates T1w ({label}).")
        if short_te is not None and not has_t2_flair:
            raise ValueError(f"{prefix}, but TE={short_te:g} ms is too short for T2-FLAIR ({label}).")
        if has_conv_t2 and not flair_timing:
            raise ValueError(f"{prefix}, but header metadata indicates conventional T2w ({label}).")
        if not ((has_t2_flair and not has_minus and _tokens_known(clean, _COMMON_VOCAB | _FLAIR_VOCAB)) or (flair_timing and not has_minus)):
            warnings.append(f"Metadata could not confirm T2-FLAIR for role t2f ({label}); verify scan is T2-FLAIR.")
    elif role == "t2w":
        if has_t2_flair or flair_timing:
            raise ValueError(f"{prefix}, but header/timing indicates FLAIR ({label}).")
        if has_t1:
            raise ValueError(f"{prefix}, but header metadata indicates T1w ({label}).")
        if short_te is not None and not has_conv_t2:
            raise ValueError(f"{prefix}, but TE={short_te:g} ms is too short for conventional T2w ({label}).")
        if not (has_conv_t2 and not has_minus and _tokens_known(clean, _COMMON_VOCAB | _T2_VOCAB)):
            warnings.append(f"Metadata could not confirm conventional T2w for role t2w ({label}); verify scan is conventional T2w.")
    return label, warnings


# --- R5: Per-image empty-XML preservation, evidence attach/strip, and replay proxy ---


def _clean_meta_val(value: Any, empty_positions: set[int | None] | None = None) -> Any:
    if isinstance(value, list):
        return ["" if (x is None or (empty_positions and idx in empty_positions and x == "None")) else x for idx, x in enumerate(value)]
    return "" if (value is None or (empty_positions and None in empty_positions and value == "None")) else value


def _image_empty_positions(im: Any, mrd_mod: Any) -> dict[str, set[int | None]]:
    out: dict[str, set[int | None]] = {}
    for k, v in meta_dict(im, mrd_mod).items():
        if isinstance(v, list):
            pos = {idx for idx, elem in enumerate(v) if elem is None}
            if pos:
                out[k] = pos
        elif v is None:
            out[k] = {None}
    return out


def _clone_with_meta(im: Any, meta_obj: Any, mrd_mod: Any) -> Any:
    if mrd_mod is not None and hasattr(mrd_mod.Image, "from_array"):
        try:
            clone = mrd_mod.Image.from_array(np.array(im.data, copy=True), transpose=False)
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


def _copy_meta_items(items: list[Any], mrd_mod: Any, *, evidence_json: str | None = None) -> list[Any]:
    out: list[Any] = []
    for item in items:
        if mrd_mod is not None and isinstance(item, mrd_mod.Image) and (evidence_json is not None or _image_empty_positions(item, mrd_mod)):
            meta = mrd_mod.Meta()
            for k, v in meta_dict(item, mrd_mod).items():
                meta[k] = _clean_meta_val(v)
            if evidence_json is not None:
                meta[EVIDENCE_META_KEY] = evidence_json
            out.append(_clone_with_meta(item, meta, mrd_mod))
        else:
            out.append(item)
    return out


def clean_empty_meta_copies(items: list[Any], mrd_mod: Any) -> list[Any]:
    return _copy_meta_items(items, mrd_mod)


def attach_evidence_copies(items: list[Any], evidence_json: str, mrd_mod: Any) -> list[Any]:
    return _copy_meta_items(items, mrd_mod, evidence_json=evidence_json)


def _slice_coord(im: Any) -> tuple[int, int, int, int]:
    h = im.getHead()
    return (int(getattr(h, "slice", 0)), int(getattr(h, "contrast", 0)), int(getattr(h, "phase", 0)), int(getattr(h, "repetition", 0)))


def _fallback_key(im: Any) -> tuple[Any, ...]:
    h = im.getHead()
    arr = np.ascontiguousarray(np.asarray(im.data))
    return (int(getattr(h, "image_type", 0)), *_slice_coord(im), arr.shape, hashlib.sha256(arr.tobytes()).digest())


def _build_image_maps(images: list[Any], mrd_mod: Any) -> tuple[dict[tuple[Any, ...], Any], dict[tuple[Any, ...], dict[str, set[int | None]]], dict[tuple[int, int, int, int], dict[str, set[int | None]] | None]]:
    fallbacks: dict[tuple[Any, ...], Any] = {}
    empty_by_key: dict[tuple[Any, ...], dict[str, set[int | None]]] = {}
    empty_by_coord: dict[tuple[int, int, int, int], dict[str, set[int | None]] | None] = {}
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


def strip_evidence_batch(
    batch: list[Any],
    mrd_mod: Any,
    *,
    fallbacks: dict[tuple[Any, ...], Any] | None = None,
    direct: dict[int, Any] | None = None,
    empty_by_key: dict[tuple[Any, ...], dict[str, set[int | None]]] | None = None,
    empty_by_coord: dict[tuple[int, int, int, int], dict[str, set[int | None]] | None] | None = None,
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
        needs_fix = has_ev or bool(_image_empty_positions(im, mrd_mod)) or bool(emp and isinstance(direct_meta, dict) and any(k in direct_meta for k in emp))
        if needs_fix:
            stripped = None
            if mrd_mod is not None:
                try:
                    meta = direct_meta if isinstance(direct_meta, dict) else mrd_mod.Meta.deserialize(raw)
                    cleaned = mrd_mod.Meta()
                    for k in meta.keys():
                        if k != EVIDENCE_META_KEY:
                            cleaned[k] = _clean_meta_val(meta[k], emp.get(k) if emp else None)
                    candidate = _clone_with_meta(im, cleaned, mrd_mod)
                    if EVIDENCE_META_KEY not in (getattr(candidate, "attribute_string", "") or ""):
                        stripped = candidate
                except Exception:
                    stripped = None
            if has_ev:
                if stripped is None and direct:
                    stripped = direct.get(id(im))
                if stripped is None and fallbacks:
                    try:
                        stripped = fallbacks.get(_fallback_key(im))
                    except Exception:
                        stripped = None
                if stripped is None or EVIDENCE_META_KEY in (getattr(stripped, "attribute_string", "") or ""):
                    raise RuntimeError(f"Failed to remove private {EVIDENCE_META_KEY} metadata before sending image.")
                im = stripped
            elif stripped is not None:
                im = stripped
        out.append(im)
    return out


def send_originals(connection: Any, images: list[Any], software_tag: str, webapp_mod: Any, mrd_mod: Any) -> None:
    if not images:
        return
    fallbacks, empty_by_key, empty_by_coord = _build_image_maps(images, mrd_mod)
    clean_imgs = clean_empty_meta_copies(images, mrd_mod)
    next_idx = max(int(getattr(im.getHead(), "image_series_index", 0)) for im in clean_imgs) + 1
    batches: list[list[Any]] = []
    try:
        for view in webapp_mod.multi_input.original_views(clean_imgs, webapp_mod, mrd_mod):
            batches.append(webapp_mod.build_original_series(view, next_idx, software_tag=software_tag, mrd_mod=mrd_mod))
            next_idx += 1
    except Exception:
        batches = [clean_imgs]
    for series in batches:
        webapp_mod._send_images(
            connection,
            strip_evidence_batch(series, mrd_mod, fallbacks=fallbacks, empty_by_key=empty_by_key, empty_by_coord=empty_by_coord),
            "original",
        )


class ReplayConnection:
    """Replays pre-read MRD items, strips private evidence on send, recovers originals if nothing sent."""

    def __init__(self, inner: Any, items: list[Any], originals: list[Any], software_tag: str, webapp_mod: Any, mrd_mod: Any, *, waiting_suffix: str = ""):
        self._inner, self._items, self._originals = inner, items, originals
        self._software_tag, self._webapp, self._mrd, self._waiting_suffix = software_tag, webapp_mod, mrd_mod, waiting_suffix
        self._fallbacks, self._empty_by_key, self._empty_by_coord = _build_image_maps(originals, mrd_mod)
        item_imgs = [x for x in items if mrd_mod is not None and isinstance(x, mrd_mod.Image)]
        self._direct = (
            {id(c): o for c, o in zip(item_imgs, originals) if EVIDENCE_META_KEY not in (getattr(o, "attribute_string", "") or "")}
            if len(item_imgs) == len(originals)
            else {}
        )
        self.any_sent = False
        self.transport_failed = False

    def __iter__(self):
        yield from self._items
        yield None

    def send_image(self, batch: Any) -> Any:
        cleaned = strip_evidence_batch(
            list(batch), self._mrd, fallbacks=self._fallbacks, direct=self._direct,
            empty_by_key=self._empty_by_key, empty_by_coord=self._empty_by_coord,
        )
        try:
            res = self._inner.send_image(cleaned)
        except Exception:
            self.transport_failed = True
            raise
        if cleaned:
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
