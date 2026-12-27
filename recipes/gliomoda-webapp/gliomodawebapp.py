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


def _install_hooks() -> None:
    assemble = openrecon_webapp.multi_input.assemble
    if not getattr(assemble, "_gliomoda_assemble_hook", False):

        def checked_assemble(images, metadata, profile, config, options, **kwargs):
            for attempt in range(2):
                try:
                    result = assemble(images, metadata, profile, config, options, **kwargs)
                    break
                except FileNotFoundError as exc:
                    if attempt == 1 or not (exc.filename and str(exc.filename).endswith(".scan")):
                        raise
            state = getattr(_CTX, "gliomoda", None)
            if profile.get("app") != "gliomoda" or state is None or result.waiting_for:
                return result
            mrd = kwargs.get("mrd_mod") or openrecon_webapp.ismrmrd
            scans_used: list[dict[str, str]] = []
            warnings: list[str] = []
            role_patients: dict[str, dict[str, str]] = {}
            for role in state["needed"]:
                imgs = list(result.roles[role].reference.sources)
                _, role_warnings = scan_metadata.validate_role_metadata(role, imgs, None, mrd_mod=mrd)
                for note in role_warnings:
                    if note not in warnings:
                        warnings.append(note)
                role_patients[role] = scan_metadata.extract_patient_ids(imgs, None, mrd)
                prov = scan_metadata.scan_provenance(role, imgs, None, mrd)
                scans_used.append({k: prov[k] for k in ("role", "series", "series_number", "acq_time", "acq_ref")})
            for note in scan_metadata.compare_all_role_patients(role_patients):
                if note not in warnings:
                    warnings.append(note)
            state["scans_used"] = scans_used
            state["warnings"] = warnings
            # F3: a T1c-only run supersedes an older stored T1c of the same study only when
            # patient identity matches; log the removal immediately so operators know even if the run fails.
            if state["chosen_seq"] == "t1c" and profile.get("input", {}).get("store"):
                study_uid = openrecon_webapp.multi_input._uid(
                    images, metadata, "StudyInstanceUID", "studyInformation", openrecon_webapp, mrd
                )
                if study_uid:
                    store = openrecon_webapp.multi_input._StudyStore(profile["input"], profile["app"], study_uid)
                    if store.study_dir.exists():
                        try:
                            loaded = store.load(["t1c"], mrd)
                        except FileNotFoundError:
                            loaded = []
                        matching = []
                        for (path, gen), (_, stored_imgs) in zip(store.loaded, loaded):
                            try:
                                stored_pat = scan_metadata.extract_patient_ids(stored_imgs, None, mrd)
                                if scan_metadata.compare_all_role_patients({"stored": stored_pat, "new": role_patients["t1c"]}) == []:
                                    matching.append((path, gen))
                            except ValueError:
                                continue
                        if matching:
                            store.loaded = matching
                            try:
                                store.forget_loaded()
                            except FileNotFoundError:
                                pass
                            if any(not p.exists() for p, _ in matching):
                                state["connection"].send_logging(
                                    openrecon_webapp.constants.MRD_LOGGING_INFO,
                                    f"{state['software_tag']}: Removed the previously stored T1c scan for this study because "
                                    "a T1c-only run superseded it. Send a T1c scan again before running a multi-scan set.",
                                )
            return result

        checked_assemble._gliomoda_assemble_hook = True  # type: ignore[attr-defined]
        openrecon_webapp.multi_input.assemble = checked_assemble

    resolve = openrecon_webapp.resolve_report_artifacts
    if not getattr(resolve, "_gliomoda_report_hook", False):

        def enriched_resolve(*args, **kwargs):
            artifacts, metrics = resolve(*args, **kwargs)
            state = getattr(_CTX, "gliomoda", None)
            if kwargs.get("expected_app") == "gliomoda" and state is not None:
                state["connection"].tag_derived = scan_metadata.has_contrast_warning(state["warnings"])
                if "qc-report" in artifacts:
                    qc_path = artifacts["qc-report"]
                    payload = json.loads(qc_path.read_text(encoding="utf-8"))
                    notices = scan_metadata.normalize_notices(payload.get("notices"))
                    body = {k: v for k, v in payload.items() if k != "notices"}
                    enriched: dict[str, Any] = {"notices": notices, "selected_scan_set": state["chosen_seq"], "scans_used": state["scans_used"], **body}
                    warnings = list(enriched.get("warnings") or [])
                    for note in state["warnings"]:
                        if note not in warnings:
                            warnings.append(note)
                    enriched["warnings"] = warnings
                    qc_path.write_text(f"{json.dumps(enriched, indent=2)}\n", encoding="utf-8")
            return artifacts, metrics

        enriched_resolve._gliomoda_report_hook = True  # type: ignore[attr-defined]
        openrecon_webapp.resolve_report_artifacts = enriched_resolve


def _install_report_hook() -> None:
    _install_hooks()


def process(connection, config, metadata):
    _install_hooks()
    mrd = openrecon_webapp.ismrmrd
    profile = json.loads(PROFILE_PATH.read_text(encoding="utf-8"))
    software_tag = str(profile.get("software_name") or "GlioMODA")

    received: list[Any] = []
    for item in connection:
        if item is None:
            break
        received.append(item)
    all_images = [im for im in received if mrd is not None and isinstance(im, mrd.Image)]
    mag_types = openrecon_webapp.multi_input.IMAGE_TYPES["magnitude"]
    selected = [im for im in all_images if int(im.image_type) in mag_types]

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
        if selected:
            scan_metadata.validate_uid_fields(selected, metadata, mrd)
        evidence_json = scan_metadata.build_evidence_json(selected, metadata, mrd) if selected else ""
        if selected:
            scan_metadata.validate_role_metadata(scan_id, selected, metadata, mrd_mod=mrd, use_evidence=False)
        if scan_id not in needed:
            scan_metadata.send_originals(connection, all_images, software_tag, openrecon_webapp, mrd)
            connection.send_logging(
                openrecon_webapp.constants.MRD_LOGGING_INFO,
                f"{software_tag}: Returned original images unchanged. {_ROLE_LABELS[scan_id]} ({scan_id}) "
                f"is outside the chosen scan set '{_SET_LABELS[chosen_seq]}' ({chosen_seq}) and was not stored or used.",
            )
            connection.send_close()
            return
    except ValueError as exc:
        scan_metadata.send_originals(connection, all_images, software_tag, openrecon_webapp, mrd)
        connection.send_logging(openrecon_webapp.constants.MRD_LOGGING_ERROR, str(exc))
        connection.send_close()
        return

    replay_items = scan_metadata.attach_evidence_copies(received, evidence_json, mrd) if evidence_json else received
    replay = scan_metadata.ReplayConnection(
        connection, replay_items, all_images, software_tag, openrecon_webapp, mrd,
        waiting_suffix=f"scan set: {_SET_LABELS[chosen_seq]} ({chosen_seq})",
        research_warning=str(profile.get("runtime", {}).get("research_warning") or ""),
    )
    state: dict[str, Any] = {"chosen_seq": chosen_seq, "needed": needed, "scans_used": [], "warnings": [], "software_tag": software_tag, "connection": replay}
    _CTX.gliomoda = state
    try:
        return openrecon_webapp.process_profile(replay, config, metadata, PROFILE_PATH, adapter_file=__file__)
    finally:
        _CTX.gliomoda = None
        state.clear()
