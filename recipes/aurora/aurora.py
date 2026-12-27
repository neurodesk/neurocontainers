#!/usr/bin/env python3
"""OpenRecon image adapter entrypoint for AURORA (neurodesk/webapps CLI)."""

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
_CTX = threading.local()


def validate_t1c_metadata(
    images: list[Any], metadata: Any, *, mrd_mod: Any = None
) -> tuple[str, list[str]]:
    return scan_metadata.validate_role_metadata(
        "t1c", images, metadata, mrd_mod=mrd_mod or openrecon_webapp.ismrmrd, app_label="AURORA", use_evidence=False
    )


def _install_report_hook() -> None:
    resolve = openrecon_webapp.resolve_report_artifacts
    if getattr(resolve, "_aurora_report_hook", False):
        return

    def enriched_resolve(*args, **kwargs):
        artifacts, metrics = resolve(*args, **kwargs)
        state = getattr(_CTX, "aurora", None)
        if kwargs.get("expected_app") == "aurora" and state is not None:
            state["replay"].tag_derived = scan_metadata.has_contrast_warning(state["warnings"])
            if "qc-report" in artifacts:
                qc_path = artifacts["qc-report"]
                payload = json.loads(qc_path.read_text(encoding="utf-8"))
                notices = scan_metadata.normalize_notices(payload.get("notices"))
                body = {k: v for k, v in payload.items() if k != "notices"}
                enriched: dict[str, Any] = {"notices": notices, "source_series": state["source_series"], **body}
                warnings = list(enriched.get("warnings") or [])
                for note in state["warnings"]:
                    if note not in warnings:
                        warnings.append(note)
                enriched["warnings"] = warnings
                qc_path.write_text(f"{json.dumps(enriched, indent=2)}\n", encoding="utf-8")
        return artifacts, metrics

    enriched_resolve._aurora_report_hook = True  # type: ignore[attr-defined]
    openrecon_webapp.resolve_report_artifacts = enriched_resolve


def _validate_options(config: Any) -> None:
    skull = str(openrecon_webapp._config_raw_value(config, "skullstrip", "synthstrip", "str")).strip()
    if skull not in _SKULL_STRIP_CHOICES:
        raise ValueError(f"Unsupported skullstrip option {skull!r}; choose from {sorted(_SKULL_STRIP_CHOICES)}.")
    raw_thr = openrecon_webapp._config_raw_value(config, "threshold", 0.5, "str")
    try:
        thr = float(raw_thr)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid threshold option {raw_thr!r}; must be between 0.1 and 0.9.") from exc
    if not (0.1 <= thr <= 0.9):
        raise ValueError(f"Threshold {thr:g} out of range [0.1, 0.9].")


def process(connection, config, metadata):
    _install_report_hook()
    mrd = openrecon_webapp.ismrmrd
    profile = json.loads(PROFILE_PATH.read_text(encoding="utf-8"))
    software_tag = str(profile.get("software_name") or "AURORA")

    received: list[Any] = []
    for item in connection:
        if item is None:
            break
        received.append(item)

    all_images = [im for im in received if mrd is not None and isinstance(im, mrd.Image)]
    selected = [im for im in all_images if int(im.image_type) in (int(mrd.IMTYPE_MAGNITUDE), 0)]
    originals = all_images

    try:
        _validate_options(config)
        if selected:
            scan_metadata.validate_uid_fields(selected, metadata, mrd)
            scan_metadata.extract_patient_ids(selected, metadata, mrd, use_evidence=False)
        source_label, warnings = validate_t1c_metadata(selected, metadata, mrd_mod=mrd) if selected else ("unknown", [])
    except ValueError as exc:
        scan_metadata.send_originals(connection, originals, software_tag, openrecon_webapp, mrd)
        connection.send_logging(openrecon_webapp.constants.MRD_LOGGING_ERROR, str(exc))
        connection.send_close()
        return

    replay_items = scan_metadata.clean_empty_meta_copies(received, mrd)
    replay = scan_metadata.ReplayConnection(
        connection,
        replay_items,
        originals,
        software_tag,
        openrecon_webapp,
        mrd,
        research_warning=str(profile.get("runtime", {}).get("research_warning") or ""),
    )
    state: dict[str, Any] = {"source_series": source_label, "warnings": warnings, "replay": replay}
    _CTX.aurora = state
    try:
        return openrecon_webapp.process_profile(replay, config, metadata, PROFILE_PATH, adapter_file=__file__)
    finally:
        _CTX.aurora = None
        state.clear()
