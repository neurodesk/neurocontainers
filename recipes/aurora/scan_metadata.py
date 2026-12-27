#!/usr/bin/env python3
"""Shared MRD metadata validator, XML evidence propagation, identity checks, and replay proxy."""

from __future__ import annotations

import copy
import hashlib
import json
import re
import unicodedata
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
CONTRAST_WARNING_SHORT = "Contrast not confirmed."
_DASH_TRANS = str.maketrans({c: "-" for c in "\u2010\u2011\u2012\u2013\u2014\u2015\u2212"})
_UMLAUT_TRANS = str.maketrans(
    dict(zip("äöüßÄÖÜẞ", ("ae", "oe", "u" + "e", "ss", "Ae", "Oe", "U" + "e", "SS")))
)

_KEEP_OR_SEP_RE = re.compile(r"(?<![a-z0-9])(?:w/o|[mno]\.km)(?![a-z0-9])|\d+[.,]\d+|[./]+", re.IGNORECASE)
_DATE_RE = re.compile(r"^(\d{4})[-/.]?(\d{2})[-/.]?(\d{2})$")
_OP_RE = re.compile(
    r"[- ]*(?<![a-z0-9])(?:pre|post|prae|pra|nach|vor)[- ]*"
    r"(?:op(?![a-z0-9])|operat(?:iv[a-z]*|ion|ed|ing)?|surg(?:ery|ical)?|resect(?:ion|ed)?|resekt[a-z]*)(?![a-z0-9])[- ]*",
    re.IGNORECASE,
)
_BRANDS = frozenset({
    "gadolinium", "gadobutrol", "gadoterate", "gadoteridol", "gadopiclenol", "gadobenate",
    "gadodiamide", "gadopentetate", "gadoxetate", "gadoversetamide",
    "gadovist", "gadavist", "dotarem", "clariscan", "clariview", "prohance", "elucirem", "vueway",
    "magnevist", "multihance", "primovist", "eovist", "omniscan", "optimark", "artirem",
})
_AGENT_PLACEHOLDERS = frozenset({"", "n/a", "na", "n.a.", "n.a", "-", "--", "none", "unknown", "unbekannt", "keine angabe", "k.a.", "k.a", "null", "not specified", "unspecified"})
_AGENT_COMPOUNDS = frozenset({"gd-dtpa", "gd-dtpa-bma", "gd-dota", "gd-bopta", "gd-hp-do3a", "gd-bt-do3a", "gddtpa", "gddota", "gdbopta"})
# Single unified ASCII contrast-noun set used for standalone, negated/pre, post/mit/with, glued, and agent checks.
_CONTRAST_NOUNS = _BRANDS | _AGENT_COMPOUNDS | frozenset({"km", "gd", "gad", "ce", "contrast", "kontrast", "kontrastmittel", "enhanced", "angereichert"})
_AGENT_TOKENS = (_CONTRAST_NOUNS - {"enhanced", "angereichert"}) | frozenset({"+c", "+km", "+gd", "+gad", "+ce"})
_POS_STANDALONE = frozenset({"t1c", "t1ce", "t1gd", "post", "mkm", "nkm", "m.km", "n.km", "+c", "+km", "+gd", "+gad", "+ce", "c+", "km+", "gd+", "gad+", "ce+"})
_NAT_STANDALONE = frozenset({"nativ", "native", "unenhanced", "t1n", "pre", "prae", "plain", "leer", "okm", "o.km"})
_POS_PREFIXES = frozenset({"post", "mit", "nach", "with", "m", "n"})
_NEG_PREFIXES = frozenset({"pre", "prae", "pra", "vor", "ohne", "o", "no", "non", "not", "w/o", "wo", "without", "kein", "keine", "nicht", "sin", "sans", "senza"})
_NEG_SUFFIXES = frozenset({"frei", "free", "los", "negativ", "negative"})
_GLUED_PREFIXES: tuple[tuple[str, str], ...] = tuple(
    sorted(
        [(p, "NATIVE") for p in ("without", "keine", "nicht", "ohne", "kein", "prae", "pre", "pra", "vor", "non", "no")]
        + [(p, "CONTRAST") for p in ("post", "nach", "with", "mit")],
        key=lambda item: -len(item[0]),
    )
)

_NOUN_ALT = "|".join(re.escape(n) for n in sorted(_CONTRAST_NOUNS, key=len, reverse=True))
_FAT_SAT_TERM = r"(?:fat[- ]*sat(?:uration|urated)?|fett[- ]*sae?ttigung|water[- ]*ex(?:cit(?:ation|ed)?)?|spair|spir|stir|dixon|fs)"
_FAT_SAT_END = rf"(?=(?:{_NOUN_ALT})(?![a-z0-9])|\+|[^a-z0-9]|$)"
_FAT_SAT_RE = re.compile(
    rf"[- ]*(?<![a-z0-9])(?:(?:no|non|ohne|w/o|wo|without)[- ]*{_FAT_SAT_TERM}|{_FAT_SAT_TERM}[- ]*off){_FAT_SAT_END}[- ]*",
    re.IGNORECASE,
)
_FAT_SAT_GLUED_RE = re.compile(
    rf"(?<![a-z0-9])({_FAT_SAT_TERM})(?=(?:{_NOUN_ALT})(?![a-z0-9])|\+)",
    re.IGNORECASE,
)
_NON_STRUCT_RE = re.compile(
    r"(?<![a-z0-9])(t2\*|t2[- ]?star|t2s|t2[- ]?(?:gre|ffe|fl2d)|gre[- ]?t2|me2d|mffe|hemo"
    r"|swi(?:3d|2d)?|susceptib[a-z]*|swan|qsm|venous[- ]?bold|minip|dwi(?:3d|2d)?|diff[a-z]*|ep2d[- ]?diff|adc|tracew?|b1000|dti"
    r"|tof|angio|mra|localizer|scout|aahead[- ]?scout|survey|b0map|b1map|bold|fmri|perf[a-z]*|dsc|dce|asl|mrs|spectro[a-z]*|pdw?)(?![a-z0-9])",
    re.IGNORECASE,
)
_T1_FLAIR_RE = re.compile(r"(?<![a-z0-9])(t1[- ]?(?:w[- ]?)?(?:ir[- ]?)?(?:flair|tirm)|(?:flair|tirm)[- ]?t1)(?![a-z0-9])", re.IGNORECASE)
_T2_FLAIR_RE = re.compile(r"(?<![a-z0-9])(t2[- ]?(?:w[- ]?)?flair|flair|dark[- ]?fluid|da[- ]?fl|tirm|fluid[- ]?attenuat[a-z]*)(?![a-z0-9])", re.IGNORECASE)
_T1_RE = re.compile(r"(?<![a-z0-9])(t1(?:w|c|ce|gd|n)?|st1w|mp2?[- ]?rage|bravo|fspgr|spgr|tfe|vibe|flash)(?![a-z0-9])", re.IGNORECASE)
_CONV_T2_RE = re.compile(r"(?<![a-z0-9])(t2(?:w|[- ]?(?:tse|fse|space|blade|propeller|haste|cube|vista|frfse|se))?)(?![a-z0-9])", re.IGNORECASE)

# C2/B2/r7: Broad ASCII stem check (names) + strict ASCII token sets; agent uses closed-world placeholder/strict/UNCLEAR.
_CONTRAST_STEM_RE = re.compile(
    r"gado|gadavist|gddtpa|gddota|gdbopta|dotarem|clariscan|clariview|prohance|elucirem|vueway|magnevist|multihance|primovist|eovist|omniscan|optimark|artirem"
    r"|kontrast|contrast|enhanc|angereichert|anreicherung|nativ|unenhanc|subtrakt|subtract|(?<![a-z])(?:pre|prae|post)|(?<![a-z])ce[- ]?mr(?![a-z])"
    r"|(?<![a-z])(?:ohne|kein|keine|nicht|mit|nach|vor|no|non|without|with|post|prae|pre|pra)[a-z]*(?:km|gd|gad|ce)(?![a-z])"
    r"|(?<![a-z])(?:km|gd|gad)[0-9]+"
    r"|(?<![a-z0-9])(?:km|mkm|okm|nkm|gd|gad|ce|t1c|t1ce|t1gd|t1n|plain|leer|sub|ohne|kein|keine|no|non|not|none|w/o|wo|without|vor|sin|sans|senza|frei|free|negativ|negative|neg|minus|nein|nicht)(?![a-z0-9])"
    r"|[+-]\s*(?:ce|km|gad|gd|c)(?![a-z0-9])|(?<![a-z0-9])(?:ce|km|gad|gd|c)\s*[+-]",
    re.IGNORECASE,
)
_DOSE_RE = re.compile(r"^(\d+(?:[.,]\d+)?)(?:\s*(?:ml|cc|l|mg|g|mmol)(?:/(?:ml|kg))?)?$", re.IGNORECASE)
_NUMERIC_RE = re.compile(r"^(?:\d+(?:\.\d+)?(?:mm|cm|ms|s|t|ch|deg|hz|iso|x\d+)?|[psr]\d+|v\d+)$")
_NAME_TOK_RE = re.compile(
    r"(?:\+(?:ce|km|gad|gd|c)|(?:ce|km|gad|gd|c)\+|[mno]\.km|w/o|[a-z0-9]+(?:[.,][a-z0-9]+)*)",
    re.IGNORECASE,
)

_COMMON_VOCAB = frozenset({
    "ax", "axial", "tra", "trans", "transverse", "transversal", "sag", "sagittal", "cor", "coronal", "kor", "koronal", "obl", "oblique", "schraeg",
    "iso", "isotropic", "isotrop", "3d", "2d", "mpr", "orig", "nd", "dis2d", "dis3d", "fil", "norm", "fov",
    "brain", "hirn", "gehirn", "head", "kopf", "skull", "schaedel", "neuro", "cerebrum", "whole", "ganz", "gesamt",
    "ipat", "grappa", "sense", "cs", "caipi", "asset", "arc", "hyper", "smart", "speed", "fast", "hr",
    "mvxd", "blade", "propeller", "cube", "vista", "space", "view", "clear", "opt", "nav", "neuronav",
    "te", "tr", "ti", "fa", "bw", "fs", "fatsat", "fatsaturated", "fatsaturation", "fettsaettigung", "fettsattigung",
    "fat", "fett", "sat", "saettigung", "sattigung", "spir", "spair", "stir", "dixon", "water", "wasser", "waterex", "excitation", "we", "in", "out",
})
_T1_SEQ_VOCAB = frozenset({"t1", "t1w", "t1c", "t1ce", "t1gd", "st1w", "mprage", "mp2rage", "mp", "rage", "bravo", "fspgr", "spgr", "tfe", "vibe", "flash", "se", "tse", "fse", "fl2d", "fl3d", "ir"})
_FLAIR_VOCAB = frozenset({"t2", "t2w", "t2flair", "flair", "tirm", "da", "fl", "dark", "fluid", "attenuated", "ir", "se", "tse", "fse"})
_T2_VOCAB = frozenset({"t2", "t2w", "se", "tse", "fse", "frfse", "haste", "turbo", "spin", "echo"})
_SCAN_VOCAB = _COMMON_VOCAB | _T1_SEQ_VOCAB | _FLAIR_VOCAB | _T2_VOCAB
_CONTRAST_ADMIN_WORDS = frozenset({"injection", "inj", "bolus", "dose", "agent", "iv"})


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
        return [s for item in value for s in texts(item)]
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
            if val is not None:
                nxt.extend(x for x in val if x is not None) if _is_seq(val) else nxt.append(val)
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
    study_uids = set(texts(xml_attrs(metadata, "studyInformation", "studyInstanceUID")))
    series_uids: set[str] = set()
    for im in images:
        meta = meta_dict(im, mrd_mod)
        raw_study = meta.get("StudyInstanceUID")
        if _is_seq(raw_study) and any(x is None or not str(x).strip() for x in raw_study) and texts(raw_study):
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
            raise ValueError(f"Patient details differ across roles ({affected}); refusing to mix scans from different patients. Resend {affected} for the same patient.")
    for i, r1 in enumerate(roles):
        for r2 in roles[i + 1 :]:
            if not (set(role_ids[r1]) & set(role_ids[r2])):
                return ["Patient identity could not be compared across all roles (no common identifier present); verify all scans belong to the same patient."]
    return []


def _read_embedded_evidence(images: list[Any], mrd_mod: Any) -> dict[str, Any]:
    raw = text(meta_dict(images[0], mrd_mod).get(EVIDENCE_META_KEY)) if images else ""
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


def _fold_text(raw: str) -> str:
    """Fold Unicode (NFC) German umlauts/eszett and dashes to ASCII once at classification entry."""
    return unicodedata.normalize("NFC", raw).translate(_DASH_TRANS).translate(_UMLAUT_TRANS)


def _clean_text(raw: str) -> str:
    s = _fold_text(raw)
    s = re.sub(r"(?<![a-z0-9])([mno])\.[_\s]*km(?![a-z0-9])", r"\1.km", s, flags=re.IGNORECASE).replace("_", " ")
    s = _KEEP_OR_SEP_RE.sub(lambda m: " " if m.group(0)[0] in "./" else m.group(0), s)
    s = _FAT_SAT_RE.sub(" ", _OP_RE.sub(" ", re.sub(r"\s+", " ", s).strip()))
    s = _FAT_SAT_GLUED_RE.sub(r"\1 ", s)
    return re.sub(r"\s+", " ", s).strip()


def _parse_dose(raw: str) -> float | None:
    m = _DOSE_RE.match(raw.strip())
    return float(m.group(1).replace(",", ".")) if m else None


def _is_frei_compound(tok: str) -> bool:
    return any(tok.endswith(suf) and tok[: -len(suf)] in _CONTRAST_NOUNS for suf in ("frei", "free"))


def _match_contrast_noun(toks: list[str], i: int, extra: frozenset[str] = frozenset()) -> int:
    """Match a single- or hyphen-split multi-token contrast noun from _CONTRAST_NOUNS starting at i."""
    n = len(toks)
    if i >= n:
        return 0
    if i + 2 < n and f"{toks[i]}-{toks[i + 1]}-{toks[i + 2]}" in _CONTRAST_NOUNS:
        return 3
    if i + 1 < n and f"{toks[i]}-{toks[i + 1]}" in _CONTRAST_NOUNS:
        return 2
    return 1 if (toks[i] in _CONTRAST_NOUNS or toks[i] in extra) else 0


def _match_glued_contrast(toks: list[str], i: int) -> tuple[str, int] | None:
    """Match a glued prefix + contrast noun from _CONTRAST_NOUNS starting at i."""
    tok = toks[i]
    for prefix, tag in _GLUED_PREFIXES:
        if tok.startswith(prefix) and len(tok) > len(prefix):
            span = _match_contrast_noun([tok[len(prefix) :], *toks[i + 1 : i + 3]], 0)
            if span:
                return tag, span
    return None


def _classify_agent(raw: str) -> str:
    """B2/r7: closed-world ContrastBolusAgent check: placeholder=NOTHING, strict=CONTRAST/NATIVE, else UNCLEAR."""
    s = re.sub(r"\s+", " ", _fold_text(raw)).strip()
    low = s.lower()
    if low in _AGENT_PLACEHOLDERS:
        return "NOTHING"
    parts = low.split()
    if low in _AGENT_TOKENS:
        return "CONTRAST"
    if len(parts) >= 2 and parts[0] in _AGENT_TOKENS:
        rest = " ".join(parts[1:])
        dose = _parse_dose(rest)
        if dose is not None:
            return "NATIVE" if dose == 0.0 else "CONTRAST"
        if rest.startswith(("(", "[")) and rest.endswith((")", "]")) and _parse_dose(rest[1:-1]) == 0.0:
            return "NATIVE"
    if _parse_dose(low) == 0.0 or low in _NAT_STANDALONE or _is_frei_compound(low):
        return "NATIVE"
    if len(parts) >= 2 and parts[-1] in _AGENT_TOKENS and _parse_dose(" ".join(parts[:-1])) == 0.0:
        return "NATIVE"
    words = re.sub(r"[- ]+", " ", low).split()
    if len(words) == 1 or (len(words) <= 3 and "-" in low):
        glued = _match_glued_contrast(words, 0)
        if glued is not None and glued[1] == len(words):
            return glued[0]
    if len(words) >= 2 and words[0] in (_NEG_PREFIXES | {"none"}):
        idx = 2 if len(words) > 2 and words[1] == "iv" else 1
        noun_span = _match_contrast_noun(words, idx, frozenset({"contraste", "contrasto", "enhancement", "anreicherung", "injection", "administered", "given", "iv"}))
        if noun_span:
            tail = words[idx + noun_span :]
            if not tail or (len(tail) == 1 and tail[0] in {"given", "administered", "agent", "enhanced", "enhancement", "angereichert", "anreicherung"}):
                return "NATIVE"
    noun_span = _match_contrast_noun(words, 0)
    if noun_span and len(words) > noun_span:
        tail = words[noun_span:]
        if (len(tail) == 1 and tail[0] in _NEG_SUFFIXES) or tail in (["not", "given"], ["not", "administered"]):
            return "NATIVE"
    return "UNCLEAR"


def _is_bare_timing(toks: list[str], i: int) -> bool:
    """True when a standalone timing token (pre/prae/post) is not qualifying an unknown treatment word."""
    n = len(toks)
    if i + 1 >= n:
        return True
    nxt = toks[i + 1]
    if nxt in _SCAN_VOCAB or nxt in _CONTRAST_ADMIN_WORDS or _NUMERIC_RE.match(nxt):
        return True
    if (
        nxt in _NAT_STANDALONE
        or nxt in _POS_STANDALONE
        or _match_contrast_noun(toks, i + 1) > 0
        or _match_glued_contrast(toks, i + 1) is not None
        or _is_frei_compound(nxt)
    ):
        return True
    if nxt in _POS_PREFIXES and _match_contrast_noun(toks, i + 2) > 0:
        return True
    if nxt in _NEG_PREFIXES:
        j = i + 3 if i + 2 < n and toks[i + 2] == "iv" else i + 2
        if _match_contrast_noun(toks, j, frozenset({"contraste", "contrasto", "enhancement", "anreicherung"})) > 0:
            return True
    return nxt in {"and", "und"} and i + 2 < n and toks[i + 2] in {"pre", "prae", "post"}


def _classify_name(raw: str) -> tuple[set[str], str]:
    """C2/B1/B2/r6/r7/r8: classify a folded ASCII description/protocol name using the single _CONTRAST_NOUNS set."""
    orig = _fold_text(raw)
    clean = _clean_text(raw)
    if not clean:
        return set(), ""
    sep = re.sub(r"(?<=[a-z0-9])-(?=[a-z0-9+])", " ", clean, flags=re.IGNORECASE)
    # B1: a minus after a blank/underscore directly before a word in the ORIGINAL text gives UNCLEAR.
    if re.search(r"(?:^|[\s_])-[a-z]", orig, re.IGNORECASE):
        return {"UNCLEAR"}, sep
    if not _CONTRAST_STEM_RE.search(sep):
        return set(), sep
    has_stray = bool(re.search(r"[-?!~:=()\[\]]", _NAME_TOK_RE.sub(" ", sep)))
    toks = [m.group(0).lower() for m in _NAME_TOK_RE.finditer(sep)]
    tags: set[str] = set()
    rem: list[str] = []
    has_zero = False
    i, n = 0, len(toks)
    while i < n:
        tok = toks[i]
        # 1. Strict NATIVE phrase/token (prefix + unified noun, noun + suffix, glued, or standalone)
        if tok in _NEG_PREFIXES:
            j = i + 2 if i + 1 < n and toks[i + 1] == "iv" else i + 1
            noun_span = _match_contrast_noun(toks, j, frozenset({"contraste", "contrasto", "enhancement", "anreicherung"}))
            if noun_span:
                tags.add("NATIVE")
                end = j + noun_span
                i = end + 1 if end < n and toks[end] in {"enhancement", "enhanced", "angereichert", "anreicherung"} else end
                continue
        noun_span = _match_contrast_noun(toks, i)
        if noun_span and i + noun_span < n and toks[i + noun_span] in _NEG_SUFFIXES:
            tags.add("NATIVE")
            i += noun_span + 1
            continue
        glued = _match_glued_contrast(toks, i)
        if glued is not None and glued[0] == "NATIVE":
            tags.add("NATIVE")
            i += glued[1]
            continue
        if tok in {"pre", "prae"}:
            tags.add("NATIVE" if _is_bare_timing(toks, i) else "UNCLEAR")
            i += 1
            continue
        if tok == "pra":
            tags.add("UNCLEAR")
            i += 1
            continue
        if tok in _NAT_STANDALONE or _is_frei_compound(tok):
            tags.add("NATIVE")
            i += 1
            continue
        # 2. Strict CONTRAST phrase/token (prefix + unified noun, glued, unified noun, or standalone)
        span = 0
        if tok in _POS_PREFIXES:
            p_span = _match_contrast_noun(toks, i + 1)
            if p_span:
                span = 1 + p_span
        if not span and glued is not None and glued[0] == "CONTRAST":
            span = glued[1]
        if not span and noun_span:
            span = noun_span
        if not span and tok == "post":
            if _is_bare_timing(toks, i):
                span = 1
            else:
                tags.add("UNCLEAR")
                i += 1
                continue
        if not span and tok in _POS_STANDALONE:
            span = 1
        if span:
            if (i > 0 and _parse_dose(toks[i - 1]) == 0.0) or (i + span < n and _parse_dose(toks[i + span]) == 0.0):
                has_zero = True
            tags.add("CONTRAST")
            i += span
            continue
        rem.append(tok)
        i += 1
    rem_text = " ".join(rem)
    if len(tags) > 1:
        return tags, rem_text
    if has_zero or has_stray or _CONTRAST_STEM_RE.search(rem_text) or not tags:
        return {"UNCLEAR"}, rem_text
    return tags, rem_text


def _tokens_known(text_val: str, allowed: frozenset[str], *, allow_empty: bool = False) -> bool:
    norm = re.sub(r"(?<=[a-z0-9])-(?=[a-z0-9])", " ", text_val, flags=re.IGNORECASE)
    if not re.match(r"^[\s.,;()]*$", re.sub(r"[a-z0-9]+(?:\.[a-z0-9]+)?", " ", norm, flags=re.IGNORECASE)):
        return False
    tokens = [t.lower() for t in re.findall(r"[a-z0-9]+(?:\.[a-z0-9]+)?", norm, flags=re.IGNORECASE)]
    return allow_empty if not tokens else all(tok in allowed or bool(_NUMERIC_RE.match(tok)) for tok in tokens)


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
    """Evaluate sequence weightings across all texts and contrast evidence (T1 roles only, C1-C3)."""
    if role not in ROLE_LABELS:
        raise ValueError(f"Unsupported MRI role: {role!r}")
    label = scan_provenance("unnamed series" if app_label == "AURORA" else role, images, metadata, mrd_mod, use_evidence=use_evidence)["label"]
    metas = [meta_dict(im, mrd_mod) for im in images]
    ev = _read_embedded_evidence(images, mrd_mod) if use_evidence else {}
    unique_names = sorted(set(texts([
        *[m.get("SeriesDescription") for m in metas], ev.get("series_description"),
        *[m.get("SequenceDescription") for m in metas], ev.get("sequence_description"),
        *[m.get("ProtocolName") for m in metas], ev.get("meta_protocol_name"),
        xml_attrs(metadata, "measurementInformation", "protocolName"), ev.get("protocol_name"),
    ])))
    clean = " ; ".join(c for c in (_clean_text(n) for n in unique_names) if c)

    tes = all_floats(xml_attrs(metadata, "sequenceParameters", "TE"), *[m.get("EchoTime") for m in metas], ev.get("te"))
    trs = all_floats(xml_attrs(metadata, "sequenceParameters", "TR"), *[m.get("RepetitionTime") for m in metas], ev.get("tr"))
    tis = all_floats(xml_attrs(metadata, "sequenceParameters", "TI"), *[m.get("InversionTime") for m in metas], ev.get("ti"))
    long_te = next((v for v in tes if v >= 50.0), None)
    short_te = next((v for v in tes if 0.0 < v < 30.0), None)
    flair_timing = any(v >= 1500.0 for v in tis) and any(v >= 4000.0 for v in trs) and long_te is not None
    prefix = "AURORA requires a post-contrast T1w (T1c) scan" if app_label == "AURORA" else f"Scan selected as {ROLE_LABELS[role]} ({role})"

    if _NON_STRUCT_RE.search(clean):
        raise ValueError(f"{prefix}, but header metadata indicates a non-conventional/non-structural sequence ({label}).")

    has_t1_flair = bool(_T1_FLAIR_RE.search(clean))
    no_t1_flair = _T1_FLAIR_RE.sub(" ", clean)
    has_t2_flair = bool(_T2_FLAIR_RE.search(no_t1_flair))
    no_flair = _T2_FLAIR_RE.sub(" ", no_t1_flair)
    has_t1 = has_t1_flair or bool(_T1_RE.search(no_flair))
    has_conv_t2 = (not has_t2_flair) and bool(_CONV_T2_RE.search(no_flair))

    warnings: list[str] = []
    if role in ("t1c", "t1n"):
        if has_t2_flair or (flair_timing and not has_t1):
            raise ValueError(f"{prefix}, but header/timing indicates FLAIR ({label}).")
        if has_conv_t2:
            raise ValueError(f"{prefix}, but header metadata indicates T2w ({label}).")
        if long_te is not None:
            raise ValueError(f"{prefix}, but TE={long_te:g} ms indicates T2-weighted/long-TE contrast ({label}).")
        # C1-C3: judge contrast evidence ONLY for T1 roles, per text across all names and agents.
        tags: set[str] = set()
        remainders: list[str] = []
        for n in unique_names:
            ntags, rem = _classify_name(n)
            tags.update(ntags)
            if rem:
                remainders.append(rem)
        for a in sorted(set(texts([*[m.get("ContrastBolusAgent") for m in metas], ev.get("contrast_agent")]))):
            atag = _classify_agent(a)
            if atag != "NOTHING":
                tags.add(atag)
        if "CONTRAST" in tags and "NATIVE" in tags:
            raise ValueError(f"{prefix}, but header metadata contains conflicting pre-contrast/post-contrast evidence ({label}).")
        allowed = _COMMON_VOCAB | _T1_SEQ_VOCAB | ({"flair", "tirm"} if has_t1_flair else set())
        rem_ok = _tokens_known(" ; ".join(remainders), allowed, allow_empty=bool(clean))
        if role == "t1c":
            if "NATIVE" in tags:
                raise ValueError(f"{prefix}, but header metadata indicates a pre-contrast/native scan ({label}).")
            if not (has_t1 and "CONTRAST" in tags and "UNCLEAR" not in tags and rem_ok):
                warnings.append("Metadata could not confirm post-contrast T1w for role t1c; check the scan choice and verify this scan is contrast-enhanced T1w.")
        else:
            if "CONTRAST" in tags:
                raise ValueError(f"{prefix}, but header metadata indicates post-contrast T1c ({label}).")
            if not (has_t1 and "NATIVE" in tags and "UNCLEAR" not in tags and rem_ok):
                warnings.append("Metadata could not confirm native pre-contrast T1w for role t1n; check the scan choice and verify this scan is native T1w without contrast.")
    elif role == "t2f":
        if has_t1_flair:
            raise ValueError(f"{prefix}, but header metadata indicates T1-FLAIR rather than T2-FLAIR ({label}).")
        if has_t1:
            raise ValueError(f"{prefix}, but header metadata indicates T1w ({label}).")
        if short_te is not None and not has_t2_flair:
            raise ValueError(f"{prefix}, but TE={short_te:g} ms is too short for T2-FLAIR ({label}).")
        if has_conv_t2 and not flair_timing:
            raise ValueError(f"{prefix}, but header metadata indicates conventional T2w ({label}).")
        if not ((has_t2_flair and _tokens_known(clean, _COMMON_VOCAB | _FLAIR_VOCAB)) or flair_timing):
            warnings.append("Metadata could not confirm T2-FLAIR for role t2f; check the scan choice and verify this scan is T2-FLAIR.")
    elif role == "t2w":
        if has_t2_flair or flair_timing:
            raise ValueError(f"{prefix}, but header/timing indicates FLAIR ({label}).")
        if has_t1:
            raise ValueError(f"{prefix}, but header metadata indicates T1w ({label}).")
        if short_te is not None and not has_conv_t2:
            raise ValueError(f"{prefix}, but TE={short_te:g} ms is too short for conventional T2w ({label}).")
        if not (has_conv_t2 and _tokens_known(clean, _COMMON_VOCAB | _T2_VOCAB)):
            warnings.append("Metadata could not confirm conventional T2w for role t2w; check the scan choice and verify this scan is conventional T2w.")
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
            key, coord = _fallback_key(im), _slice_coord(im)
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
                emp = empty_by_key[key] if (empty_by_key and key in empty_by_key) else (empty_by_coord.get(_slice_coord(im)) if empty_by_coord else None)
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
    try:
        batches = [webapp_mod.build_original_series(view, next_idx + idx, software_tag=software_tag, mrd_mod=mrd_mod) for idx, view in enumerate(webapp_mod.multi_input.original_views(clean_imgs, webapp_mod, mrd_mod))]
    except Exception:
        batches = [clean_imgs]
    for series in batches:
        webapp_mod._send_images(connection, strip_evidence_batch(series, mrd_mod, fallbacks=fallbacks, empty_by_key=empty_by_key, empty_by_coord=empty_by_coord), "original")


def has_contrast_warning(warnings: list[str]) -> bool:
    return any("could not confirm post-contrast" in w or "could not confirm native pre-contrast" in w for w in warnings)


def _tag_derived_comments(batch: list[Any], research_warning: str, mrd_mod: Any) -> list[Any]:
    """M1/r6: append short contrast warning to derived images created in this run right after the fixed short notice."""
    if not research_warning or mrd_mod is None:
        return batch
    out: list[Any] = []
    for im in batch:
        meta = meta_dict(im, mrd_mod)
        ic = text(meta.get("ImageComments"))
        if ic.startswith(research_warning) and CONTRAST_WARNING_SHORT not in ic:
            tagged = f"{research_warning} {CONTRAST_WARNING_SHORT}{ic[len(research_warning):]}"
            updated = mrd_mod.Meta()
            for k, v in meta.items():
                if k == "ImageComments" or (k == "ImageComment" and text(v) == ic):
                    updated[k] = tagged
                else:
                    updated[k] = v
            im = _clone_with_meta(im, updated, mrd_mod)
        out.append(im)
    return out


class ReplayConnection:
    """Replays pre-read MRD items, strips private evidence on send, recovers originals if nothing sent."""

    def __init__(self, inner: Any, items: list[Any], originals: list[Any], software_tag: str, webapp_mod: Any, mrd_mod: Any, *, waiting_suffix: str = "", research_warning: str = ""):
        self._inner, self._items, self._originals = inner, items, originals
        self._software_tag, self._webapp, self._mrd, self._waiting_suffix = software_tag, webapp_mod, mrd_mod, waiting_suffix
        self._research_warning = research_warning
        self.tag_derived = False
        self._fallbacks, self._empty_by_key, self._empty_by_coord = _build_image_maps(originals, mrd_mod)
        item_imgs = [x for x in items if mrd_mod is not None and isinstance(x, mrd_mod.Image)]
        self._direct = {id(c): o for c, o in zip(item_imgs, originals) if EVIDENCE_META_KEY not in (getattr(o, "attribute_string", "") or "")} if len(item_imgs) == len(originals) else {}
        self.any_sent = False
        self.transport_failed = False

    def __iter__(self):
        yield from self._items
        yield None

    def send_image(self, batch: Any) -> Any:
        cleaned = strip_evidence_batch(list(batch), self._mrd, fallbacks=self._fallbacks, direct=self._direct, empty_by_key=self._empty_by_key, empty_by_coord=self._empty_by_coord)
        if self.tag_derived and self._research_warning:
            cleaned = _tag_derived_comments(cleaned, self._research_warning, self._mrd)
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
