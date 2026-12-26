#!/usr/bin/env python3
"""OpenRecon image adapter entrypoint for AURORA (neurodesk/webapps CLI).

Uses the shared ``scan_metadata`` module to validate incoming MRD/DICOM header
metadata against the post-contrast T1w (``t1c``) requirement, record non-PII
source series provenance (with compact unique acquisition reference) in the
rendered QC report, surface structured CLI alignment errors, and guarantee
incoming originals return unchanged exactly once on any refusal or failure.
"""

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

_CTX = threading.local()


def describe_source_series(images: list[Any], metadata: Any, mrd_mod: Any) -> str:
    return scan_metadata.describe_source_series(images, metadata, mrd_mod)


def validate_t1c_metadata(
    images: list[Any], metadata: Any, *, mrd_mod: Any = None
) -> tuple[str, list[str]]:
    """Refuse clear non-T1c contradictions; warn visibly when metadata is ambiguous."""
    mrd = mrd_mod or openrecon_webapp.ismrmrd
    return scan_metadata.validate_role_metadata(
        "t1c", images, metadata, mrd_mod=mrd, app_label="AURORA"
    )


def _install_aurora_hooks() -> None:
    run_cli = openrecon_webapp.run_webapp_cli
    if not getattr(run_cli, "_aurora_hooks_installed", False):

        def guarded_run_cli(executable, argv, **kwargs):
            if kwargs.get("app_label") == "aurora" and getattr(_CTX, "active", False):
                source_label, warnings = validate_t1c_metadata(
                    _CTX.conn.received_images,
                    _CTX.metadata,
                    mrd_mod=_CTX.mrd_mod,
                )
                _CTX.source_series = source_label
                _CTX.warnings = warnings
                try:
                    return run_cli(executable, argv, **kwargs)
                except openrecon_webapp.WebappCliError as exc:
                    report_err = scan_metadata.extract_report_error(list(argv))
                    if report_err and report_err not in str(exc):
                        raise openrecon_webapp.WebappCliError(
                            f"{exc} — {report_err}", returncode=exc.returncode
                        ) from exc
                    raise
            return run_cli(executable, argv, **kwargs)

        guarded_run_cli._aurora_hooks_installed = True  # type: ignore[attr-defined]
        openrecon_webapp.run_webapp_cli = guarded_run_cli

    resolve = openrecon_webapp.resolve_report_artifacts
    if not getattr(resolve, "_aurora_hooks_installed", False):

        def enriched_resolve(*args, **kwargs):
            artifacts, metrics = resolve(*args, **kwargs)
            if (
                kwargs.get("expected_app") == "aurora"
                and getattr(_CTX, "active", False)
                and "qc-report" in artifacts
            ):
                qc_path = artifacts["qc-report"]
                payload = json.loads(qc_path.read_text(encoding="utf-8"))
                enriched: dict[str, Any] = {"source_series": _CTX.source_series}
                enriched.update(payload)
                existing_warnings = list(enriched.get("warnings") or [])
                for note in _CTX.warnings:
                    if note not in existing_warnings:
                        existing_warnings.append(note)
                enriched["warnings"] = existing_warnings
                qc_path.write_text(
                    f"{json.dumps(enriched, indent=2)}\n", encoding="utf-8"
                )
            return artifacts, metrics

        enriched_resolve._aurora_hooks_installed = True  # type: ignore[attr-defined]
        openrecon_webapp.resolve_report_artifacts = enriched_resolve


def process(connection, config, metadata):
    _install_aurora_hooks()
    proxy = scan_metadata.RecoveringConnection(
        connection,
        profile_path=PROFILE_PATH,
        webapp_mod=openrecon_webapp,
        mrd_getter=lambda: openrecon_webapp.ismrmrd,
    )
    _CTX.active = True
    _CTX.conn = proxy
    _CTX.metadata = metadata
    _CTX.mrd_mod = openrecon_webapp.ismrmrd
    _CTX.source_series = "unknown"
    _CTX.warnings = []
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
