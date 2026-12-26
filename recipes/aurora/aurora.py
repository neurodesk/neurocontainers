#!/usr/bin/env python3
"""OpenRecon image adapter entrypoint for AURORA (neurodesk/webapps CLI).

Validates incoming MRD/DICOM header metadata against the post-contrast T1w
(`t1c`) requirement before invoking the CLI, records source series provenance
in the rendered QC report, and surfaces any metadata ambiguity as a visible
report warning without rejecting ordinary T1c scans that have unusual names.
"""

from __future__ import annotations

import json
import re
import threading
from pathlib import Path
from typing import Any

import openrecon_webapp

PROFILE_PATH = Path(__file__).resolve().with_name("openrecon_profile.json")

_CTX = threading.local()

_FLAIR_RE = re.compile(
    r"(?:^|[^a-z0-9])(flair|dark[-_ ]?fluid|da[-_ ]?fl|tirm|fluid[-_ ]?attenuat)(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)
_T1_RE = re.compile(
    r"(?:^|[^a-z0-9])(t1(?:w|c|ce|gd|n)?|mprage|mp2rage|bravo|fspgr|spgr|tfe|vibe|flash)(?:[^a-z0-9]|$)",
    re.IGNORECASE,
)
_NON_T1_RE = re.compile(
    r"(?:^|[^a-z0-9])(t2(?:w|star|\*|[-_ ]?(?:tse|fse|space|blade|haste|fl2d))?"
    r"|swi|dwi|ep2d[-_ ]?diff|diff|adc|tof|localizer|scout|aahead[-_ ]?scout)(?:[^a-z0-9]|$)",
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


def describe_source_series(images: list[Any], metadata: Any, mrd_mod: Any) -> str:
    """Build a human-readable source series label (description + series number/time)."""
    if not images:
        return "unknown"
    meta = _meta_dict(images[0], mrd_mod)
    head = images[0].getHead()
    desc = (
        _text(meta.get("SeriesDescription"))
        or _text(meta.get("SequenceDescription"))
        or _text(meta.get("ProtocolName"))
        or _text(_xml_attr(metadata, "measurementInformation", "protocolName"))
        or "unnamed series"
    )
    details: list[str] = []
    series_num = _text(meta.get("SeriesNumber"))
    if not series_num and getattr(head, "image_series_index", None) is not None:
        series_num = str(int(head.image_series_index))
    if series_num:
        details.append(f"series #{series_num}")
    acq_time = _format_acq_time(_text(meta.get("AcquisitionTime")))
    if acq_time:
        details.append(acq_time)
    return f"{desc} ({', '.join(details)})" if details else desc


def validate_t1c_metadata(
    images: list[Any], metadata: Any, *, mrd_mod: Any = None
) -> tuple[str, list[str]]:
    """Refuse clear non-T1c contradictions; warn visibly when metadata is ambiguous."""
    mrd = mrd_mod or openrecon_webapp.ismrmrd
    source_label = describe_source_series(images, metadata, mrd) if images else "unknown"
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
    has_flair = bool(_FLAIR_RE.search(combined))
    has_non_t1 = bool(_NON_T1_RE.search(combined))
    has_pre = bool(_PRE_CONTRAST_RE.search(combined))
    combined_without_pre = _PRE_CONTRAST_RE.sub(" ", combined)
    has_post = bool(contrast_agent) or bool(_POST_CONTRAST_RE.search(combined_without_pre))

    if has_flair and not has_t1:
        raise ValueError(
            f"AURORA requires a post-contrast T1w (T1c) scan, but header metadata "
            f"indicates FLAIR ({source_label})."
        )
    if ti is not None and tr is not None and ti >= 1500.0 and tr >= 4000.0:
        raise ValueError(
            f"AURORA requires a post-contrast T1w (T1c) scan, but sequence timing "
            f"(TI={ti:g} ms, TR={tr:g} ms) indicates FLAIR ({source_label})."
        )
    if has_non_t1 and not has_t1:
        raise ValueError(
            f"AURORA requires a post-contrast T1w (T1c) scan, but header metadata "
            f"indicates a non-T1 contrast ({source_label})."
        )
    if te is not None and te >= 50.0:
        raise ValueError(
            f"AURORA requires a post-contrast T1w (T1c) scan, but TE={te:g} ms "
            f"indicates a T2-weighted/long-TE scan ({source_label})."
        )
    if has_pre and not has_post:
        raise ValueError(
            f"AURORA requires a post-contrast T1w (T1c) scan, but header metadata "
            f"indicates a pre-contrast/native scan ({source_label})."
        )

    warnings: list[str] = []
    if not has_post:
        warnings.append(
            f"Input metadata could not confirm post-contrast T1w ({source_label}); "
            "verify this scan is contrast-enhanced T1w."
        )
    return source_label, warnings


class _InspectingConnection:
    """Proxy connection that records incoming MRD images without altering delivery."""

    def __init__(self, inner: Any):
        self._inner = inner
        self.received_images: list[Any] = []

    def __iter__(self):
        for item in self._inner:
            if item is not None and hasattr(item, "getHead"):
                self.received_images.append(item)
            yield item

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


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
                    report_err = _extract_report_error(list(argv))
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
    proxy = _InspectingConnection(connection)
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
