#!/usr/bin/env python3
"""OpenRecon image adapter entrypoint for GlioMODA (neurodesk/webapps CLI).

Enforces explicit per-study scan-set selection, unselected ``scaninput``
rejection, header contrast contradiction checks, patient identity consistency
under one StudyInstanceUID, and detailed per-scan provenance (series
description, series number / acquisition time, replacement notices, and
metadata-ambiguity warnings) in the rendered QC report — without modifying
the shared ``macros/openrecon_webapp`` runtime.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import openrecon_webapp

PROFILE_PATH = Path(__file__).resolve().with_name("openrecon_profile.json")

_CTX = threading.local()

_ALL_ROLES: tuple[str, ...] = ("t1c", "t2f", "t1n", "t2w")
_ROLE_LABELS: dict[str, str] = {
    "t1c": "T1c",
    "t2f": "FLAIR",
    "t1n": "T1",
    "t2w": "T2",
}
_SET_LABELS: dict[str, str] = {
    "t1c": "T1c only",
    "t1c-t2f": "T1c + FLAIR",
    "t1c-t1n": "T1c + T1",
    "t1c-t2w": "T1c + T2",
    "t1c-t1n-t2w": "T1c + T1 + T2",
    "t1c-t2f-t1n-t2w": "All four (T1c + FLAIR + T1 + T2)",
}
SUPPORTED_SETS: dict[str, tuple[str, ...]] = {
    "t1c": ("t1c",),
    "t1c-t2f": ("t1c", "t2f"),
    "t1c-t1n": ("t1c", "t1n"),
    "t1c-t2w": ("t1c", "t2w"),
    "t1c-t1n-t2w": ("t1c", "t1n", "t2w"),
    "t1c-t2f-t1n-t2w": ("t1c", "t2f", "t1n", "t2w"),
}

_FLAIR_RE = re.compile(
    r"(?:^|[^a-z0-9])(flair|dark[-_ ]?fluid|da[-_ ]?fl|tirm|fluid[-_ ]?attenuat)(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)
_T1_RE = re.compile(
    r"(?:^|[^a-z0-9])(t1(?:w|c|ce|gd|n)?|mprage|mp2rage|bravo|fspgr|spgr|tfe|vibe|flash)(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)
_T2_RE = re.compile(
    r"(?:^|[^a-z0-9])(t2(?:w|star|\*|[-_ ]?(?:tse|fse|space|blade|haste|fl2d))?)(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)
_OTHER_NON_STRUCT_RE = re.compile(
    r"(?:^|[^a-z0-9])(swi|dwi|ep2d[-_ ]?diff|diff|adc|tof|localizer|scout|aahead[-_ ]?scout)(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)
_POST_CONTRAST_RE = re.compile(
    r"(?:(?:^|[^a-z0-9])(t1c|t1ce|t1gd|t1[-_ ]?ce|t1[-_ ]?gd|post|ce|gd|gad|gado\w*"
    r"|dotarem|magnevist|prohance|clariscan|clariview|elucirem|enhanc\w*"
    r"|km|mkm|m[-_ ]?km|mit[-_ ]?km|nach[-_ ]?km|n[-_ ]?km)(?:[^a-z0-9]|$))"
    r"|(?:\+[-_ ]?(?:c|km|gd|gad)(?:[^a-z0-9]|$))"
    r"|(?:(?<!non[-_ ])(?<!no[-_ ])(?<!without[-_ ])(?<!ohne[-_ ])(?:contrast|kontrast))",
    re.IGNORECASE,
)
_PRE_CONTRAST_RE = re.compile(
    r"(?:^|[^a-z0-9])(pre[-_ ]?(?:contrast|km|gd|gad|gado|ce)|non[-_ ]?contrast"
    r"|no[-_ ]?contrast|without[-_ ]?contrast|ohne[-_ ]?(?:km|kontrast)"
    r"|t1n|t1[-_ ]?pre|t1[-_ ]?nativ(?:e)?|nativ(?:e)?[-_ ]?t1|nativ(?:e)?|pre)(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)


@dataclass
class _HeldScan(openrecon_webapp.multi_input.MultiInput):
    """Returned to process_profile when a scan waits or is outside the chosen set."""

    custom_message: str = ""

    @property
    def waiting_message(self) -> str:
        return self.custom_message or super().waiting_message


class _TrackingConnection:
    """Proxy connection that tracks whether originals have already been sent."""

    def __init__(self, inner: Any):
        self._inner = inner
        self.images_sent = 0

    def __iter__(self):
        return iter(self._inner)

    def send_image(self, batch: Any) -> Any:
        self.images_sent += len(batch)
        return self._inner.send_image(batch)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def _meta_dict(image: Any, mrd_mod: Any) -> dict[str, Any]:
    raw = getattr(image, "attribute_string", "")
    if not raw:
        return {}
    try:
        meta = mrd_mod.Meta.deserialize(raw)
        return {k: meta[k] for k in meta.keys()}
    except Exception:
        return {}


def _text(value: Any) -> str:
    if isinstance(value, (list, tuple)):
        value = value[0] if value else ""
    return str(value or "").strip()


def _first_float(*values: Any) -> float | None:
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


def _xml_attr(node: Any, *names: str) -> Any:
    for name in names:
        node = getattr(node, name, None)
        if isinstance(node, (list, tuple)):
            node = node[0] if node else None
        if node is None:
            return None
    return node


def _format_acq_time(raw: str) -> str:
    text = raw.strip()
    if len(text) >= 6 and text[:6].isdigit():
        return f"{text[0:2]}:{text[2:4]}:{text[4:6]}"
    return text


def _extract_patient_identity(
    images: list[Any], metadata: Any, mrd_mod: Any
) -> dict[str, str]:
    meta = _meta_dict(images[0], mrd_mod) if images else {}
    fields = {
        "patient_id": (
            _text(_xml_attr(metadata, "subjectInformation", "patientID"))
            or _text(meta.get("PatientID"))
        ),
        "patient_name": (
            _text(_xml_attr(metadata, "subjectInformation", "patientName"))
            or _text(meta.get("PatientName"))
        ),
        "patient_birthdate": (
            _text(_xml_attr(metadata, "subjectInformation", "patientBirthdate"))
            or _text(meta.get("PatientBirthDate"))
        ),
    }
    return {k: v for k, v in fields.items() if v}


def _norm_ident(value: str) -> str:
    return re.sub(r"\s+", " ", value.strip()).lower()


def _check_patient_identity(
    stored: dict[str, str], incoming: dict[str, str], study_uid: str
) -> None:
    for key in ("patient_id", "patient_name", "patient_birthdate"):
        a = stored.get(key)
        b = incoming.get(key)
        if a and b and _norm_ident(a) != _norm_ident(b):
            raise ValueError(
                f"Patient identity mismatch ({key}) under StudyInstanceUID "
                f"{study_uid}: stored {a!r} vs incoming {b!r}; refusing to mix "
                "scans from different patients."
            )


def _scan_provenance(
    role: str, images: list[Any], metadata: Any, mrd_mod: Any
) -> dict[str, str]:
    meta = _meta_dict(images[0], mrd_mod) if images else {}
    head = images[0].getHead() if images else None
    desc = (
        _text(meta.get("SeriesDescription"))
        or _text(meta.get("SequenceDescription"))
        or _text(meta.get("ProtocolName"))
        or _text(_xml_attr(metadata, "measurementInformation", "protocolName"))
        or role
    )
    series_num = _text(meta.get("SeriesNumber"))
    if not series_num and head is not None and getattr(head, "image_series_index", None) is not None:
        series_num = str(int(head.image_series_index))
    acq_time = _format_acq_time(_text(meta.get("AcquisitionTime")))
    series_uid = _text(meta.get("SeriesInstanceUID"))
    details = []
    if series_num:
        details.append(f"#{series_num}")
    if acq_time:
        details.append(acq_time)
    label = f"{desc} ({', '.join(details)})" if details else desc
    return {
        "role": role,
        "series_description": desc,
        "series_number": series_num,
        "acquisition_time": acq_time,
        "series_uid": series_uid,
        "label": label,
    }


def validate_role_metadata(
    role: str, images: list[Any], metadata: Any, *, mrd_mod: Any = None
) -> list[str]:
    """Refuse clear role-vs-header contradictions; return warnings when ambiguous."""
    mrd = mrd_mod or openrecon_webapp.ismrmrd
    prov = _scan_provenance(role, images, metadata, mrd)
    label = prov["label"]
    meta = _meta_dict(images[0], mrd) if images and mrd is not None else {}

    names = [
        _text(meta.get("SeriesDescription")),
        _text(meta.get("SequenceDescription")),
        _text(meta.get("ProtocolName")),
        _text(_xml_attr(metadata, "measurementInformation", "protocolName")),
    ]
    combined = " ".join(n for n in names if n)
    contrast_agent = _text(meta.get("ContrastBolusAgent"))

    te = _first_float(
        _xml_attr(metadata, "sequenceParameters", "TE"), meta.get("EchoTime")
    )
    tr = _first_float(
        _xml_attr(metadata, "sequenceParameters", "TR"), meta.get("RepetitionTime")
    )
    ti = _first_float(
        _xml_attr(metadata, "sequenceParameters", "TI"), meta.get("InversionTime")
    )

    has_t1 = bool(_T1_RE.search(combined))
    has_t2 = bool(_T2_RE.search(combined))
    has_flair = bool(_FLAIR_RE.search(combined))
    has_other = bool(_OTHER_NON_STRUCT_RE.search(combined))
    has_pre = bool(_PRE_CONTRAST_RE.search(combined))
    combined_without_pre = _PRE_CONTRAST_RE.sub(" ", combined)
    has_post = bool(contrast_agent) or bool(_POST_CONTRAST_RE.search(combined_without_pre))
    flair_timing = ti is not None and tr is not None and ti >= 1500.0 and tr >= 4000.0

    if has_other and not (has_t1 or has_t2 or has_flair):
        raise ValueError(
            f"Scan selected as {_ROLE_LABELS[role]} ({role}), but header metadata "
            f"indicates a non-structural/unsupported sequence ({label})."
        )

    warnings: list[str] = []
    if role == "t1c":
        if has_flair and not has_t1:
            raise ValueError(
                f"Scan selected as T1c (t1c), but header metadata indicates FLAIR ({label})."
            )
        if flair_timing:
            raise ValueError(
                f"Scan selected as T1c (t1c), but timing (TI={ti:g} ms, TR={tr:g} ms) "
                f"indicates FLAIR ({label})."
            )
        if has_t2 and not has_t1:
            raise ValueError(
                f"Scan selected as T1c (t1c), but header metadata indicates T2w ({label})."
            )
        if te is not None and te >= 50.0:
            raise ValueError(
                f"Scan selected as T1c (t1c), but TE={te:g} ms indicates T2-weighted/long-TE "
                f"contrast ({label})."
            )
        if has_pre and not has_post:
            raise ValueError(
                f"Scan selected as T1c (t1c), but header metadata indicates a "
                f"pre-contrast/native scan ({label})."
            )
        if not has_post:
            warnings.append(
                f"Metadata could not confirm post-contrast T1w for role t1c ({label}); "
                "verify this scan is contrast-enhanced T1w."
            )
    elif role == "t1n":
        if has_flair and not has_t1:
            raise ValueError(
                f"Scan selected as pre-contrast T1 (t1n), but header metadata indicates FLAIR ({label})."
            )
        if flair_timing:
            raise ValueError(
                f"Scan selected as pre-contrast T1 (t1n), but timing (TI={ti:g} ms, TR={tr:g} ms) "
                f"indicates FLAIR ({label})."
            )
        if has_t2 and not has_t1:
            raise ValueError(
                f"Scan selected as pre-contrast T1 (t1n), but header metadata indicates T2w ({label})."
            )
        if te is not None and te >= 50.0:
            raise ValueError(
                f"Scan selected as pre-contrast T1 (t1n), but TE={te:g} ms indicates "
                f"T2-weighted/long-TE contrast ({label})."
            )
        if has_post and not has_pre:
            raise ValueError(
                f"Scan selected as pre-contrast T1 (t1n), but header metadata indicates "
                f"post-contrast T1c ({label})."
            )
        if not has_t1 and not (te is not None and 0.0 < te < 30.0):
            warnings.append(
                f"Metadata could not confirm pre-contrast T1w for role t1n ({label}); "
                "verify this scan is native T1w."
            )
    elif role == "t2f":
        if has_t1 and not has_flair:
            raise ValueError(
                f"Scan selected as FLAIR (t2f), but header metadata indicates T1w ({label})."
            )
        if te is not None and 0.0 < te < 30.0 and not has_flair:
            raise ValueError(
                f"Scan selected as FLAIR (t2f), but TE={te:g} ms is too short for FLAIR ({label})."
            )
        if has_t2 and not has_flair and not flair_timing:
            raise ValueError(
                f"Scan selected as FLAIR (t2f), but header metadata indicates non-FLAIR T2w ({label})."
            )
        if not has_flair and not flair_timing:
            warnings.append(
                f"Metadata could not confirm T2-FLAIR for role t2f ({label}); "
                "verify this scan is FLAIR."
            )
    elif role == "t2w":
        if has_flair or flair_timing:
            raise ValueError(
                f"Scan selected as T2w (t2w), but header metadata/timing indicates FLAIR ({label})."
            )
        if has_t1 and not has_t2:
            raise ValueError(
                f"Scan selected as T2w (t2w), but header metadata indicates T1w ({label})."
            )
        if te is not None and 0.0 < te < 30.0 and not has_t2:
            raise ValueError(
                f"Scan selected as T2w (t2w), but TE={te:g} ms is too short for T2w ({label})."
            )
        if not has_t2 and not (te is not None and te >= 50.0):
            warnings.append(
                f"Metadata could not confirm T2w for role t2w ({label}); "
                "verify this scan is T2-weighted."
            )
    return warnings


class _StudySidecar:
    """Private per-study JSON sidecar tracking scan-set choice, patient ID, and scan provenance."""

    def __init__(self, input_cfg: dict[str, Any], app: str, study_uid: str):
        cfg = input_cfg["store"]
        self.root = Path(cfg.get("root", openrecon_webapp.multi_input.DEFAULT_STORE_ROOT))
        self.max_age = float(cfg["hours"]) * 3600.0
        digest = hashlib.sha256(f"{app}\n{study_uid}".encode()).hexdigest()
        self.path = self.root / f"{digest[:32]}.gliomoda_state.json"

    def purge(self) -> None:
        if self.root.is_symlink() or not self.root.is_dir():
            return
        oldest = time.time() - self.max_age
        for item in self.root.glob("*.gliomoda_state.json"):
            try:
                if item.lstat().st_mtime < oldest:
                    item.unlink()
            except OSError:
                continue

    def load(self) -> dict[str, Any] | None:
        self.purge()
        if self.path.is_symlink() or not self.path.is_file():
            return None
        if self.path.lstat().st_mtime < time.time() - self.max_age:
            self.path.unlink(missing_ok=True)
            return None
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else None
        except (OSError, json.JSONDecodeError):
            return None

    def save(self, data: dict[str, Any]) -> None:
        if self.root.is_symlink():
            raise RuntimeError(f"Scan store must not be a symlink: {self.root}")
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(self.root, 0o700)
        fd, tmp = tempfile.mkstemp(prefix=".gliomoda_state.", dir=str(self.root))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(f"{json.dumps(data, indent=2)}\n")
            os.chmod(tmp, 0o600)
            os.replace(tmp, self.path)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise


def _ensure_originals_sent(
    images: list[Any], profile: dict[str, Any], engine: Any, mrd_mod: Any
) -> None:
    """Guarantee original images are returned even when sendoriginal=false on refusal."""
    conn = getattr(_CTX, "conn", None)
    if conn is None or conn.images_sent > 0 or not images:
        return
    next_idx = max(int(getattr(im.getHead(), "image_series_index", 0)) for im in images) + 1
    software_tag = profile["software_name"]
    for view in openrecon_webapp.multi_input.original_views(images, engine, mrd_mod):
        engine._send_images(
            conn,
            engine.build_original_series(
                view, next_idx, software_tag=software_tag, mrd_mod=mrd_mod
            ),
            "original",
        )
        next_idx += 1


def _extract_report_error(argv: list[str]) -> str:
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


def _install_gliomoda_hooks() -> None:
    run_cli = openrecon_webapp.run_webapp_cli
    if not getattr(run_cli, "_gliomoda_hooks_installed", False):

        def guarded_run_cli(executable, argv, **kwargs):
            if kwargs.get("app_label") == "gliomoda" and getattr(_CTX, "active", False):
                try:
                    return run_cli(executable, argv, **kwargs)
                except openrecon_webapp.WebappCliError as exc:
                    report_err = _extract_report_error(list(argv))
                    if report_err and report_err not in str(exc):
                        raise openrecon_webapp.WebappCliError(
                            f"{exc} — {report_err}", returncode=exc.returncode
                        ) from exc
                    raise
            return run_cli(executable, argv, **kwargs)

        guarded_run_cli._gliomoda_hooks_installed = True  # type: ignore[attr-defined]
        openrecon_webapp.run_webapp_cli = guarded_run_cli

    assemble = openrecon_webapp.multi_input.assemble
    if not getattr(assemble, "_gliomoda_hooks_installed", False):

        def guarded_assemble(images, metadata, profile, config, options, **kwargs):
            if profile.get("app") != "gliomoda":
                return assemble(images, metadata, profile, config, options, **kwargs)

            engine = kwargs["engine"]
            mrd_mod = kwargs["mrd_mod"]
            input_cfg = profile["input"]
            scan_id = str(
                engine._config_raw_value(config, "scaninput", "unselected", "str")
            ).strip()

            if scan_id == "unselected" or scan_id not in _ROLE_LABELS:
                _ensure_originals_sent(images, profile, engine, mrd_mod)
                raise ValueError(
                    "No scan type was selected in 'This scan contains' (scaninput). "
                    "Choose T1c (t1c), T2-FLAIR (t2f), T1 without contrast (t1n), or "
                    "T2-weighted (t2w). Original images were returned unchanged."
                )

            chosen_seq = str(options.get("sequences", "t1c")).strip()
            if chosen_seq not in SUPPORTED_SETS:
                _ensure_originals_sent(images, profile, engine, mrd_mod)
                raise ValueError(
                    f"Unsupported 'Scans to use' value {chosen_seq!r}; "
                    f"supported sets are {', '.join(SUPPORTED_SETS)}."
                )
            needed = list(SUPPORTED_SETS[chosen_seq])

            # 1. Contrast contradiction check (refuses clear mismatches; warns on ambiguity).
            try:
                role_warnings = validate_role_metadata(
                    scan_id, images, metadata, mrd_mod=mrd_mod
                )
            except ValueError:
                _ensure_originals_sent(images, profile, engine, mrd_mod)
                raise

            # 2. Study sidecar checks: patient identity & conflicting scan-set choice.
            study_uid = openrecon_webapp.multi_input._uid(
                images, metadata, "StudyInstanceUID", "studyInformation", engine, mrd_mod
            )
            incoming_patient = _extract_patient_identity(images, metadata, mrd_mod)
            incoming_prov = _scan_provenance(scan_id, images, metadata, mrd_mod)
            incoming_prov["warnings"] = role_warnings

            sidecar = _StudySidecar(input_cfg, profile["app"], study_uid) if study_uid else None
            state = sidecar.load() if sidecar is not None else None

            if state is not None:
                try:
                    _check_patient_identity(
                        state.get("patient") or {}, incoming_patient, study_uid
                    )
                except ValueError:
                    _ensure_originals_sent(images, profile, engine, mrd_mod)
                    raise
                prev_seq = state.get("sequences")
                if prev_seq and prev_seq != chosen_seq:
                    _ensure_originals_sent(images, profile, engine, mrd_mod)
                    raise ValueError(
                        f"Conflicting 'Scans to use' choice for this study: earlier "
                        f"scan(s) selected '{prev_seq}' ({_SET_LABELS.get(prev_seq, prev_seq)}), "
                        f"but this scan selected '{chosen_seq}' ({_SET_LABELS[chosen_seq]}). "
                        "Use the same choice on every scan of a study; refusing to mix silently."
                    )

            # 3. Scan outside the chosen set: return unchanged, do NOT store, do NOT run CLI.
            if scan_id not in needed:
                msg = (
                    f"Returned original images unchanged. {_ROLE_LABELS[scan_id]} ({scan_id}) "
                    f"is outside the chosen scan set '{_SET_LABELS[chosen_seq]}' ({chosen_seq}) "
                    "and was not stored or used."
                )
                return _HeldScan(
                    waiting_for=["outside_chosen_set"],
                    scan_name=_ROLE_LABELS[scan_id],
                    custom_message=msg,
                )

            # 4. Delegate to shared multi_input.assemble (validates volume & manages _StudyStore).
            result = assemble(images, metadata, profile, config, options, **kwargs)

            # 5. Update study sidecar now that the incoming volume validated cleanly.
            new_state: dict[str, Any] = {
                "sequences": chosen_seq,
                "patient": {**(state.get("patient") if state else {}), **incoming_patient},
                "roles": dict((state.get("roles") if state else {}) or {}),
            }
            prev_entry = new_state["roles"].get(scan_id)
            if prev_entry is not None:
                incoming_prov["replaced_prior"] = prev_entry.get("label", scan_id)
                incoming_prov["replaced_count"] = int(prev_entry.get("replaced_count", 0)) + 1
            else:
                incoming_prov["replaced_prior"] = ""
                incoming_prov["replaced_count"] = 0
            new_state["roles"][scan_id] = incoming_prov
            if sidecar is not None:
                sidecar.save(new_state)

            if result.waiting_for:
                missing_labels = ", ".join(
                    f"{_ROLE_LABELS.get(r, r)} ({r})" for r in result.waiting_for
                )
                replaced_note = (
                    f" Replaced earlier {incoming_prov['replaced_prior']}."
                    if incoming_prov["replaced_prior"]
                    else ""
                )
                msg = (
                    f"Kept this scan ({incoming_prov['label']}) for scan set "
                    f"'{_SET_LABELS[chosen_seq]}' ({chosen_seq}).{replaced_note} "
                    f"Waiting for {missing_labels} from another scan of this study; "
                    "no result yet."
                )
                return _HeldScan(
                    waiting_for=result.waiting_for,
                    scan_name=result.scan_name,
                    custom_message=msg,
                )

            # 6. Defense in depth: guarantee exact chosen set and enrich provenance for report.
            if frozenset(result.roles) != frozenset(needed):
                raise ValueError(
                    f"Assembled roles {sorted(result.roles)} do not match chosen "
                    f"scan set {needed!r}."
                )

            scans_used: list[dict[str, str]] = []
            report_warnings: list[str] = []
            for role in needed:
                entry = new_state["roles"].get(role)
                if entry is None:
                    entry = {
                        "role": role,
                        "series_description": result.roles[role].description,
                        "series_number": "",
                        "acquisition_time": "",
                        "label": result.roles[role].description,
                        "replaced_prior": "",
                        "warnings": [],
                    }
                replaced_prior = entry.get("replaced_prior", "")
                desc_tag = entry["label"]
                if replaced_prior:
                    desc_tag = f"{desc_tag} [replaced {replaced_prior}]"
                    report_warnings.append(
                        f"Stored scan for {_ROLE_LABELS[role]} ({role}) was replaced: "
                        f"{entry['label']} replaced earlier {replaced_prior}."
                    )
                result.roles[role].description = desc_tag
                row: dict[str, str] = {
                    "role": role,
                    "series": entry["series_description"],
                    "series_number": entry["series_number"] or "-",
                    "acq_time": entry["acquisition_time"] or "-",
                    "replaced": f"yes ({replaced_prior})" if replaced_prior else "no",
                }
                scans_used.append(row)
                for w in entry.get("warnings") or []:
                    if w not in report_warnings:
                        report_warnings.append(w)

            _CTX.scans_used = scans_used
            _CTX.chosen_seq = chosen_seq
            _CTX.report_warnings = report_warnings
            return result

        guarded_assemble._gliomoda_hooks_installed = True  # type: ignore[attr-defined]
        openrecon_webapp.multi_input.assemble = guarded_assemble

    resolve = openrecon_webapp.resolve_report_artifacts
    if not getattr(resolve, "_gliomoda_hooks_installed", False):

        def enriched_resolve(*args, **kwargs):
            artifacts, metrics = resolve(*args, **kwargs)
            if (
                kwargs.get("expected_app") == "gliomoda"
                and getattr(_CTX, "active", False)
                and "qc-report" in artifacts
            ):
                qc_path = artifacts["qc-report"]
                payload = json.loads(qc_path.read_text(encoding="utf-8"))
                enriched: dict[str, Any] = {}
                if getattr(_CTX, "chosen_seq", ""):
                    enriched["selected_scan_set"] = _CTX.chosen_seq
                if getattr(_CTX, "scans_used", None):
                    enriched["scans_used"] = _CTX.scans_used
                enriched.update(payload)
                existing_warnings = list(enriched.get("warnings") or [])
                for note in getattr(_CTX, "report_warnings", ()):
                    if note not in existing_warnings:
                        existing_warnings.append(note)
                enriched["warnings"] = existing_warnings
                qc_path.write_text(
                    f"{json.dumps(enriched, indent=2)}\n", encoding="utf-8"
                )
            return artifacts, metrics

        enriched_resolve._gliomoda_hooks_installed = True  # type: ignore[attr-defined]
        openrecon_webapp.resolve_report_artifacts = enriched_resolve


def process(connection, config, metadata):
    _install_gliomoda_hooks()
    proxy = _TrackingConnection(connection)
    _CTX.active = True
    _CTX.conn = proxy
    _CTX.scans_used = []
    _CTX.chosen_seq = ""
    _CTX.report_warnings = []
    try:
        return openrecon_webapp.process_profile(
            proxy,
            config,
            metadata,
            PROFILE_PATH,
            adapter_file=__file__,
        )
    finally:
        _CTX.active = False
