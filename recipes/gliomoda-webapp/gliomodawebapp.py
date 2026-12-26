#!/usr/bin/env python3
"""OpenRecon image adapter entrypoint for GlioMODA (neurodesk/webapps CLI)."""

from __future__ import annotations

import importlib.util
import json
import sys
import threading
from pathlib import Path
from typing import Any

import openrecon_webapp

try:
    import scan_metadata
except ImportError:
    _sm_path = Path(__file__).resolve().with_name("scan_metadata.py")
    _sm_spec = importlib.util.spec_from_file_location("scan_metadata", _sm_path)
    assert _sm_spec is not None and _sm_spec.loader is not None
    scan_metadata = importlib.util.module_from_spec(_sm_spec)
    sys.modules["scan_metadata"] = scan_metadata
    _sm_spec.loader.exec_module(scan_metadata)

PROFILE_PATH = Path(__file__).resolve().with_name("openrecon_profile.json")
_SKULL_STRIP_CHOICES = frozenset({"synthstrip", "bet", "mindgrab", "none"})
_ROLE_LABELS = scan_metadata.ROLE_LABELS
_SET_LABELS: dict[str, str] = {
    "t1c": "T1c only", "t1c-t2f": "T1c + FLAIR", "t1c-t1n": "T1c + T1",
    "t1c-t2w": "T1c + T2", "t1c-t1n-t2w": "T1c + T1 + T2",
    "t1c-t2f-t1n-t2w": "All four (T1c + FLAIR + T1 + T2)",
}
SUPPORTED_SETS: dict[str, tuple[str, ...]] = {
    "t1c": ("t1c",), "t1c-t2f": ("t1c", "t2f"), "t1c-t1n": ("t1c", "t1n"),
    "t1c-t2w": ("t1c", "t2w"), "t1c-t1n-t2w": ("t1c", "t1n", "t2w"),
    "t1c-t2f-t1n-t2w": ("t1c", "t2f", "t1n", "t2w"),
}
_CTX = threading.local()


def validate_role_metadata(role: str, images: list[Any], metadata: Any, *, mrd_mod: Any = None) -> list[str]:
    _, warnings = scan_metadata.validate_role_metadata(role, images, metadata, mrd_mod=mrd_mod or openrecon_webapp.ismrmrd)
    return warnings


def _install_report_hook() -> None:
    resolve = openrecon_webapp.resolve_report_artifacts
    if getattr(resolve, "_gliomoda_report_hook", False):
        return

    def enriched_resolve(*args, **kwargs):
        artifacts, metrics = resolve(*args, **kwargs)
        state = getattr(_CTX, "gliomoda", None)
        if kwargs.get("expected_app") == "gliomoda" and state is not None and "qc-report" in artifacts:
            qc_path = artifacts["qc-report"]
            payload = json.loads(qc_path.read_text(encoding="utf-8"))
            enriched: dict[str, Any] = {"selected_scan_set": state["chosen_seq"], "scans_used": state["scans_used"], **payload}
            warnings = list(enriched.get("warnings") or [])
            for note in state["warnings"]:
                if note not in warnings:
                    warnings.append(note)
            enriched["warnings"] = warnings
            qc_path.write_text(f"{json.dumps(enriched, indent=2)}\n", encoding="utf-8")
        return artifacts, metrics

    enriched_resolve._gliomoda_report_hook = True  # type: ignore[attr-defined]
    openrecon_webapp.resolve_report_artifacts = enriched_resolve


def _read_stored_scans(profile: dict[str, Any], study_uid: str, other_roles: list[str], mrd: Any) -> dict[str, list[Any]]:
    if not study_uid or not other_roles:
        return {}
    store = openrecon_webapp.multi_input._StudyStore(profile["input"], profile["app"], study_uid)
    if not store.study_dir.is_dir() or store.study_dir.is_symlink():
        return {}
    by_role: dict[str, list[Any]] = {}
    for head, imgs in store.load(other_roles, mrd):
        for r in head.get("roles") or []:
            if r in other_roles:
                by_role[r] = imgs
    return by_role


def process(connection, config, metadata):
    _install_report_hook()
    mrd = openrecon_webapp.ismrmrd
    profile = json.loads(PROFILE_PATH.read_text(encoding="utf-8"))
    software_tag = str(profile.get("software_name") or "GlioMODA")

    received: list[Any] = []
    for item in connection:
        if item is None:
            break
        received.append(item)
    selected = [im for im in received if mrd is not None and isinstance(im, mrd.Image)]

    try:
        scan_id = str(openrecon_webapp._config_raw_value(config, "scaninput", "unselected", "str")).strip()
        if scan_id == "unselected" or scan_id not in _ROLE_LABELS:
            raise ValueError("No scan type was selected in 'This scan contains' (scaninput). Choose T1c (t1c), T2-FLAIR (t2f), T1 without contrast (t1n), or T2-weighted (t2w). Original images were returned unchanged.")
        chosen_seq = str(openrecon_webapp._config_raw_value(config, "sequences", "t1c", "str")).strip()
        if chosen_seq not in SUPPORTED_SETS:
            raise ValueError(f"Unsupported 'Scans to use' value {chosen_seq!r}; choose from {', '.join(SUPPORTED_SETS)}.")
        skull = str(openrecon_webapp._config_raw_value(config, "skullstrip", "synthstrip", "str")).strip()
        if skull not in _SKULL_STRIP_CHOICES:
            raise ValueError(f"Unsupported skullstrip option {skull!r}; choose from {sorted(_SKULL_STRIP_CHOICES)}.")
        needed = list(SUPPORTED_SETS[chosen_seq])
        warnings = validate_role_metadata(scan_id, selected, metadata, mrd_mod=mrd) if selected else []

        if scan_id not in needed:
            scan_metadata.send_originals(connection, selected, software_tag, openrecon_webapp, mrd)
            connection.send_logging(
                openrecon_webapp.constants.MRD_LOGGING_INFO,
                f"{software_tag}: Returned original images unchanged. {_ROLE_LABELS[scan_id]} ({scan_id}) "
                f"is outside the chosen scan set '{_SET_LABELS[chosen_seq]}' ({chosen_seq}) and was not stored or used.",
            )
            connection.send_close()
            return

        study_uid = openrecon_webapp.multi_input._uid(selected, metadata, "StudyInstanceUID", "studyInformation", openrecon_webapp, mrd) if selected else ""
        incoming_ids = scan_metadata.extract_patient_ids(selected, metadata, mrd) if selected else {}
        stored_by_role = _read_stored_scans(profile, study_uid, [r for r in needed if r != scan_id], mrd)
        stored_ids = [scan_metadata.extract_patient_ids(imgs, None, mrd) for imgs in stored_by_role.values()]
        warnings.extend(scan_metadata.compare_patient_ids(stored_ids, incoming_ids))
    except ValueError as exc:
        scan_metadata.send_originals(connection, selected, software_tag, openrecon_webapp, mrd)
        connection.send_logging(openrecon_webapp.constants.MRD_LOGGING_ERROR, str(exc))
        connection.send_close()
        return

    scans_used = [
        {k: prov[k] for k in ("role", "series", "series_number", "acq_time", "acq_ref")}
        for role in needed
        for imgs in (selected if role == scan_id else stored_by_role.get(role, []),)
        if imgs
        for prov in (scan_metadata.scan_provenance(role, imgs, metadata if role == scan_id else None, mrd),)
    ]
    replay = scan_metadata.ReplayConnection(
        connection, received, selected, software_tag, openrecon_webapp, mrd,
        waiting_suffix=f"scan set: {_SET_LABELS[chosen_seq]} ({chosen_seq})",
    )
    _CTX.gliomoda = {"chosen_seq": chosen_seq, "scans_used": scans_used, "warnings": warnings}
    try:
        return openrecon_webapp.process_profile(replay, config, metadata, PROFILE_PATH, adapter_file=__file__)
    finally:
        _CTX.gliomoda = None
