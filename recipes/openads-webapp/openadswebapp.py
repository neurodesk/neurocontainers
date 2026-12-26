#!/usr/bin/env python3
"""OpenRecon adapter for OpenADS (neurodesk/webapps portable CLI).

Version 1 accepts one transaction containing a magnitude diffusion series with
explicit numeric b-values: low-b (<= 50 s/mm2) and high-b (500..2000 s/mm2;
explicit trace or >= 3 distinct non-collinear gradient directions). ADC is
computed in mm2/s from real b-values after applying per-volume rescale
slope/intercept. Inline derived maps and phase images are returned as originals.
"""

from __future__ import annotations

import json
import logging
import re
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import nibabel as nib
import numpy as np

import openrecon_webapp

PROFILE_PATH = Path(__file__).resolve().with_name("openrecon_profile.json")
DERIVED_TOKENS = frozenset({"ADC", "EADC", "EXP", "FA", "COLFA", "TENSOR"})
IMG_TYPE_KEYS = ("ImageType", "DicomImageType", "ImageTypeValue3", "ImageTypeValue4")
TEXT_KEYS = ("ImageComments", "SeriesDescription", "ProtocolName")
EMPTY_MASK_SENTENCE = (
    "Analysis completed. No stroke core was detected. "
    "This does not exclude acute stroke."
)
SEND_HINT = (
    "Send one transaction with a magnitude diffusion series carrying explicit "
    "numeric b-values: low-b (<= 50) and high-b (500..2000 s/mm2; explicit "
    "trace or >= 3 distinct non-collinear directions)."
)
_ID_SPECS = (
    (
        "StudyInstanceUID",
        ("StudyInstanceUID", "studyInstanceUID", "DicomStudyInstanceUID"),
        "studyInformation.studyInstanceUID",
    ),
    (
        "FrameOfReferenceUID",
        ("FrameOfReferenceUID", "frameOfReferenceUID"),
        "measurementInformation.frameOfReferenceUID",
    ),
    ("PatientID", ("PatientID",), "subjectInformation.patientID"),
    ("PatientName", ("PatientName",), "subjectInformation.patientName"),
    ("PatientBirthDate", ("PatientBirthDate",), "subjectInformation.patientBirthDate"),
)


@dataclass(frozen=True)
class _Vol:
    prepared: Any
    scaled: np.ndarray
    bval: float
    is_trace: bool
    direction: np.ndarray | None
    rtype: str
    desc: str


def _vals(meta: Any, key: str) -> tuple[list[str], bool]:
    raw = meta.get(key)
    if raw is None:
        return [], False
    items = list(raw) if type(raw) in (list, tuple) else [raw]
    vals = [s for it in items if it is not None and (s := str(it).strip())]
    return vals, len(vals) < len(items)


def _finite(raw: str, label: str) -> float:
    try:
        val = float(raw)
    except ValueError as exc:
        raise ValueError(f"Invalid numeric {label}: {raw!r}") from exc
    if not np.isfinite(val):
        raise ValueError(f"Non-finite {label}: {raw!r}")
    return val


def _check_identity(frames: list[Any], metadata: Any) -> None:
    for label, keys, xml_path in _ID_SPECS:
        sec, field = xml_path.split(".")
        xval = getattr(getattr(metadata, sec, None), field, None)
        found = {str(xval).strip()} if xval is not None and str(xval).strip() else set()
        for f in frames:
            for key in keys:
                vals, had_empty = _vals(f.meta, key)
                if label.endswith("UID") and vals and had_empty:
                    raise ValueError(f"Mixed empty and non-empty {label}")
                found.update(vals)
        if len(found) > 1:
            raise ValueError(f"More than one {label}: {sorted(found)}")


def _split_tokens(texts: list[str], pattern: str) -> set[str]:
    return {p.upper() for t in texts if t for p in re.split(pattern, t) if p}


def _classify(frame: Any) -> tuple[bool, bool, bool]:
    dwi = openrecon_webapp.dwi
    mh = dwi._minihead_text
    img_texts = [t for k in IMG_TYPE_KEYS for t in _vals(frame.meta, k)[0]]
    img_texts.append(mh(frame.minihead, "ImageType"))
    itoks = _split_tokens(img_texts, r"[\\/\s,]+")
    comp_raw = _vals(frame.meta, "ComplexImageComponent")[0]
    ctoks = {
        t.upper() for t in (*comp_raw, mh(frame.minihead, "ComplexImageComponent")) if t
    }
    ttoks = _split_tokens(
        [t for k in TEXT_KEYS for t in _vals(frame.meta, k)[0]], r"[^A-Za-z0-9]+"
    )
    comp = itoks | ctoks
    imtype = int(getattr(frame.head, "image_type", 0))
    mag = imtype == 1 or bool(comp & {"M", "MAGNITUDE"})
    phase = imtype == 2 or bool(comp & {"P", "PHASE"}) or "PHASE" in ttoks
    other = imtype in (3, 4) or bool(comp & {"REAL", "IMAG", "IMAGINARY"})
    if sum((mag, phase, other)) > 1:
        raise ValueError("Conflicting image component (magnitude vs phase/real/imag)")
    dir_raw = _vals(frame.meta, "DiffusionDirectionality")[0]
    dvals = {
        v.upper()
        for v in (*dir_raw, mh(frame.minihead, "DiffusionDirectionality"))
        if v
    }
    if {"ISOTROPIC", "DIRECTIONAL"} <= dvals:
        raise ValueError("Conflicting DiffusionDirectionality metadata")
    has_trace = bool(itoks & dwi.TRACE_TOKENS)
    if has_trace and "DIRECTIONAL" in dvals:
        raise ValueError("Conflicting diffusion metadata: TRACEW with DIRECTIONAL")
    return (
        (phase or other),
        bool((itoks | ttoks) & DERIVED_TOKENS),
        (has_trace or "ISOTROPIC" in dvals),
    )


def _select_series(frames: list[Any]) -> list[Any]:
    groups: dict[tuple[int, str, int], list[tuple[Any, bool, bool, bool]]] = {}
    for f in frames:
        groups.setdefault(f.series_key, []).append((f, *_classify(f)))
    directional: dict[tuple[int, str, int], list[Any]] = {}
    traces: dict[tuple[int, str, int], list[Any]] = {}
    for key, entries in groups.items():
        if len({e[1] for e in entries}) > 1:
            raise ValueError(f"Series {key} mixes magnitude and phase images")
        if entries[0][1] or any(e[2] for e in entries):
            logging.info("Skipping inline phase/derived series %s", key)
            continue
        target = traces if all(e[3] for e in entries) else directional
        target[key] = [e[0] for e in entries]
    selected = directional or traces
    if not selected:
        raise ValueError(f"No usable magnitude diffusion series found. {SEND_HINT}")
    if len(selected) > 1:
        raise ValueError(
            f"Expected one diffusion series, got {len(selected)}. {SEND_HINT}"
        )
    return next(iter(selected.values()))


def _rescale(frame: Any) -> tuple[float, float, str]:
    dwi = openrecon_webapp.dwi
    out = []
    for key, default, pos in (
        ("RescaleSlope", 1.0, True),
        ("RescaleIntercept", 0.0, False),
    ):
        vals = [_finite(v, key) for v in _vals(frame.meta, key)[0]]
        mh = dwi._minihead_number(frame.minihead, key)
        if mh is not None:
            vals.append(float(mh))
        if pos and any(v <= 0.0 for v in vals):
            raise ValueError(f"Invalid non-positive {key}: {vals}")
        if vals and not np.allclose(vals, vals[0], rtol=1e-5, atol=1e-8):
            raise ValueError(f"Conflicting {key} values: {vals}")
        out.append(vals[0] if vals else default)
    rtypes = set(_vals(frame.meta, "RescaleType")[0])
    if len(rtypes) > 1:
        raise ValueError(f"Conflicting RescaleType values: {sorted(rtypes)}")
    return out[0], out[1], next(iter(rtypes)) if rtypes else ""


def _bvals_and_dirs(frame: Any) -> tuple[list[float], list[np.ndarray]]:
    dwi = openrecon_webapp.dwi
    bvals = [_finite(r, k) for k in dwi.BVALUE_KEYS for r in _vals(frame.meta, k)[0]]
    mh_b = dwi._minihead_number(frame.minihead, "B_value")
    if mh_b is not None:
        bvals.append(float(mh_b))
    if any(not np.isfinite(b) or b < 0.0 for b in bvals):
        raise ValueError(f"Invalid b-value: {bvals}")
    gframes = {v.lower() for v in _vals(frame.meta, "DiffusionGradientFrame")[0]}
    if gframes - {"lps"}:
        raise ValueError(f"Unsupported DiffusionGradientFrame: {sorted(gframes)}")
    vecs = (
        dwi._vector(frame.meta, "DiffusionGradientDirection"),
        dwi._vector(frame.meta, "DiffusionGradientOrientation"),
        dwi._minihead_vector(frame.minihead, "DiffusionGradientDirection"),
    )
    dirs = [
        dwi._unit_rows(v[np.newaxis])[0]
        for v in vecs
        if v is not None and float(np.linalg.norm(v)) > 1e-6
    ]
    return bvals, dirs


def _build_vol(
    members: list[Any],
    idx: int,
    total: int,
    xml: Any,
    engine: Any,
    cfg: tuple[int, bool, Any],
) -> _Vol:
    dwi = openrecon_webapp.dwi
    min_sl, allow_3d, mrd_mod = cfg
    prep = engine.mrd_images_to_volume(
        [f.image for f in members],
        min_slices=min_sl,
        allow_explicit_3d=allow_3d,
        mrd_mod=mrd_mod,
    )
    resc = [_rescale(f) for f in members]
    sl, ic, rt = resc[0]
    for s, i, r in resc[1:]:
        if r != rt or not np.allclose([s, i], [sl, ic], rtol=1e-5, atol=1e-8):
            raise ValueError(f"Volume {idx} has inconsistent Rescale metadata")
    scaled = np.asarray(prep.volume_xyz, dtype=np.float64) * sl + ic

    xrow = None
    if xml.table:
        dim = xml.dimension
        row = (
            members[0].counter(dim)
            if dim in dwi.VOLUME_COUNTERS
            else (idx if len(xml.table) == total else -1)
        )
        xrow = xml.table[row] if 0 <= row < len(xml.table) else None

    per = [_bvals_and_dirs(f) for f in members]
    bl, dl = [p[0] for p in per], [p[1] for p in per]
    if any(bl) and not all(bl):
        raise ValueError(f"Volume {idx} has b-values on only some slices")
    all_b = [b for vs in bl for b in vs] + ([float(xrow[0])] if xrow else [])
    if not all_b:
        raise ValueError(f"Volume {idx} has no explicit numeric b-value. {SEND_HINT}")
    if max(all_b) - min(all_b) > dwi.BVALUE_TOLERANCE:
        raise ValueError(
            f"Conflicting b-values on volume {idx}: {sorted({round(b, 4) for b in all_b})}"
        )

    tflags = [_classify(f)[2] for f in members]
    if len(set(tflags)) > 1:
        raise ValueError(f"Volume {idx} mixes trace and non-trace slices")
    if any(dl) and not all(dl):
        raise ValueError(f"Volume {idx} has gradient directions on only some slices")
    all_d = [v for vs in dl for v in vs]
    if xrow and xrow[1] is not None and float(np.linalg.norm(xrow[1])) > 1e-6:
        all_d.append(dwi._unit_rows(np.asarray(xrow[1], dtype=float)[np.newaxis])[0])
    if all_d and np.any(
        dwi._axis_angles_deg(all_d, [all_d[0]] * len(all_d))
        > dwi.DIRECTION_TOLERANCE_DEG
    ):
        raise ValueError(f"Volume {idx} has conflicting gradient directions")
    desc = dwi._text(members[0].meta, "SeriesDescription") or "diffusion"
    return _Vol(
        prep,
        scaled,
        float(np.mean(all_b)),
        tflags[0],
        all_d[0] if all_d else None,
        rt,
        desc,
    )


def _cluster(vols: list[_Vol], tol: float) -> list[list[_Vol]]:
    out: list[list[_Vol]] = []
    for v in sorted(vols, key=lambda x: x.bval):
        if out and abs(v.bval - float(np.mean([x.bval for x in out[-1]]))) <= tol:
            out[-1].append(v)
        else:
            out.append([v])
    return out


def _combine_high_b(vols: list[_Vol]) -> tuple[np.ndarray, str]:
    dwi = openrecon_webapp.dwi
    if all(v.is_trace for v in vols):
        s = "" if len(vols) == 1 else "s"
        return np.mean(
            [v.scaled for v in vols], axis=0
        ), f"explicit trace ({len(vols)} volume{s})"
    if any(v.is_trace for v in vols):
        raise ValueError("High-b shell mixes explicit trace and directional volumes")
    if any(v.direction is None for v in vols):
        raise ValueError(
            f"High-b volume needs explicit trace or numeric gradients. {SEND_HINT}"
        )
    groups: list[tuple[np.ndarray, list[np.ndarray]]] = []
    for v in vols:
        assert v.direction is not None
        for rep, g in groups:
            if (
                float(dwi._axis_angles_deg([v.direction], [rep])[0])
                <= dwi.DIRECTION_TOLERANCE_DEG
            ):
                g.append(v.scaled)
                break
        else:
            groups.append((v.direction, [v.scaled]))
    if len(groups) < 3:
        raise ValueError(
            f"High-b shell has {len(groups)} distinct direction(s); >= 3 non-collinear required."
        )
    if (
        float(np.linalg.svd(np.stack([r for r, _ in groups]), compute_uv=False)[-1])
        <= 0.1
    ):
        raise ValueError(
            "High-b gradient directions are collinear or coplanar; >= 3 3D directions required."
        )
    stack = np.stack([np.mean(g, axis=0) for _, g in groups], axis=0)
    ok = np.all(stack > 0.0, axis=0) & np.all(np.isfinite(stack), axis=0)
    geom = np.zeros(stack.shape[1:], dtype=np.float64)
    geom[ok] = np.exp(np.mean(np.log(stack[:, ok]), axis=0))
    return geom, f"{len(groups)} distinct directions ({len(vols)} volumes)"


def compute_adc_mm2_s(
    low_b: np.ndarray, high_b: np.ndarray, b_low: float, b_high: float
) -> np.ndarray:
    """Compute ADC = ln(S_low / S_high) / (b_high - b_low) in mm2/s."""
    delta_b = float(b_high) - float(b_low)
    if not np.isfinite(delta_b) or delta_b <= 0.0:
        raise ValueError(f"Invalid b-value pair: {b_low:g}/{b_high:g}")
    s_low, s_high = (
        np.asarray(low_b, dtype=np.float64),
        np.asarray(high_b, dtype=np.float64),
    )
    adc = np.zeros(s_low.shape, dtype=np.float32)
    ok = (s_low > 0.0) & (s_high > 0.0) & np.isfinite(s_low) & np.isfinite(s_high)
    adc[ok] = (np.log(s_low[ok] / s_high[ok]) / delta_b).astype(np.float32)
    return adc


def _assemble(
    images: list[Any],
    metadata: Any,
    profile: dict[str, Any],
    _cfg: Any,
    options: dict[str, Any],
    *,
    descriptor: dict[str, Any],
    engine: Any,
    mrd_mod: Any,
) -> Any:
    del descriptor
    dwi, mi = openrecon_webapp.dwi, openrecon_webapp.multi_input
    frames = [dwi._Frame(img, engine, mrd_mod) for img in images]
    _check_identity(frames, metadata)
    grouped = dwi.split_volumes(_select_series(frames), engine, mrd_mod)
    xml = dwi._parse_xml(metadata)
    cfg = (
        int(profile["input"].get("min_slices", 2)),
        bool(profile["input"].get("allow_explicit_3d", True)),
        mrd_mod,
    )
    vols: list[_Vol] = []
    for idx, members in enumerate(grouped):
        v = _build_vol(members, idx, len(grouped), xml, engine, cfg)
        if vols:
            mi._check_same_grid(vols[0].prepared, v.prepared, f"Volumes 0 and {idx}")
        vols.append(v)
    low_sh = _cluster([v for v in vols if v.bval <= dwi.B0_MAX], 15.0)
    high_sh = _cluster([v for v in vols if 500.0 <= v.bval <= 2000.0], 25.0)
    if not low_sh or not high_sh:
        raise ValueError(
            f"Need low-b (<= 50) and high-b (500..2000 s/mm2). {SEND_HINT}"
        )
    means = [float(np.mean([v.bval for v in sh])) for sh in high_sh]
    best = min(range(len(means)), key=lambda i: (abs(means[i] - 1000.0), means[i]))
    low_v, high_v = low_sh[0], high_sh[best]
    rtypes = {v.rtype for v in (*low_v, *high_v)}
    if len(rtypes - {""}) > 1 or ("" in rtypes and bool(rtypes - {"", "US"})):
        raise ValueError(f"Mismatched RescaleType across volumes: {sorted(rtypes)}")
    b_low = float(np.mean([v.bval for v in low_v]))
    b_high = float(np.mean([v.bval for v in high_v]))
    s_low = np.mean([v.scaled for v in low_v], axis=0)
    s_high, mode = _combine_high_b(high_v)
    if not (np.any(s_low > 0.0) and np.any(s_high > 0.0)):
        raise ValueError("Rescaled diffusion volumes contain no positive signal")
    ref = high_v[0].prepared
    adc = compute_adc_mm2_s(s_low, s_high, b_low, b_high)
    roles = {
        "dwi": mi.RoleInput(ref, s_high.astype(np.float32), high_v[0].desc, 1, [ref]),
        "adc": mi.RoleInput(ref, adc, f"computed_ADC_b{b_low:g}_b{b_high:g}", 1, [ref]),
    }
    state = getattr(_ctx(), "state", None)
    if isinstance(state, dict):
        state.update(b_low=b_low, b_high=b_high, mode=mode, all_high=sorted(means))
    note = f"b={b_low:g}/{b_high:g} s/mm2 ({mode})"
    return mi.MultiInput(ref, roles, dict(options), scan_name=high_v[0].desc, note=note)


def _enrich_report(paths: dict[str, Path], state: dict[str, Any]) -> None:
    qc = paths.get("qc-report")
    if qc is None or not qc.is_file():
        return
    raw = json.loads(qc.read_text("utf-8"))
    if not isinstance(raw, dict):
        return
    empty = raw.get("lesion_native_ml") == 0
    stroke = paths.get("stroke_native")
    if stroke is not None and stroke.is_file():
        simg: Any = nib.load(str(stroke))
        empty = not bool(np.any(np.asarray(simg.dataobj) > 0))
    b_low, b_high = float(state.get("b_low", 0.0)), float(state.get("b_high", 1000.0))
    all_high = list(state.get("all_high") or [])
    vasc = ", ".join(map(str, raw.get("affected_vascular") or [])) or "none predicted"
    asp = ", ".join(map(str, raw.get("affected_aspects") or [])) or "none predicted"
    status = (
        EMPTY_MASK_SENTENCE
        if empty
        else "Analysis completed. Stroke core mask detected (review against DWI and ADC)."
    )
    out: dict[str, Any] = {
        "notice": "Research use only, not for diagnosis.",
        "license": "JHU Non-Profit Research Software License Agreement — non-commercial academic and non-profit research use only.",
        "attribution": "OpenADS / DAGMNet / JHU-ICBM Atlas (Faria Lab, JHU); Liu et al. Commun Med 2021;1:61, Sci Rep 2023;13:3784, Commun Med 2023;3:95, Sci Data 2023;10:74 & 10:548 (full citations in README).",
        "status": status,
        "b_values_used": f"low b = {b_low:g} s/mm2, high b = {b_high:g} s/mm2 ({state.get('mode', '')})",
    }
    if len(all_high) > 1:
        shells = ", ".join(f"{b:g}" for b in all_high)
        out["high_b_shell_selection"] = (
            f"Selected b = {b_high:g} s/mm2 (nearest to 1000) from high-b shells: {shells} s/mm2"
        )
    out.update(
        {
            "ADC_calculation": f"ln(S_low / S_high) / (b_high - b_low) in mm2/s (delta_b = {b_high - b_low:g} s/mm2)",
            "registration_space": raw.get("space", "MNI152 affine"),
            "lesion_native_ml": raw.get("lesion_native_ml"),
            "lesion_mni_ml": raw.get("lesion_mni_ml"),
            "ICV_MNI_space_ml": raw.get("icv_ml"),
            "model_predicted_affected_territories": vasc,
            "model_predicted_affected_ASPECTS_regions": asp,
            "prediction_note": "Affected arterial territories and ASPECTS regions are Random Forest model predictions in MNI152 space, not clinical findings.",
            "elapsed_seconds": raw.get("elapsed_seconds"),
        }
    )
    qc.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")


def _ctx() -> threading.local:
    if (ctx := getattr(openrecon_webapp, "_openads_ctx", None)) is None:
        ctx = threading.local()
        openrecon_webapp._openads_ctx = ctx
    return ctx


def _ensure_hooks() -> None:
    if getattr(openrecon_webapp, "_openads_hooks_installed", False):
        return
    orig_assemble = openrecon_webapp.multi_input.assemble
    orig_resolve = openrecon_webapp.resolve_report_artifacts

    def hooked_assemble(*args: Any, **kwargs: Any) -> Any:
        fn = getattr(_ctx(), "assemble_fn", None)
        return fn(*args, **kwargs) if fn else orig_assemble(*args, **kwargs)

    def hooked_resolve(*args: Any, **kwargs: Any) -> Any:
        paths, metrics = orig_resolve(*args, **kwargs)
        ctx = _ctx()
        if (fn := getattr(ctx, "enrich_fn", None)) and isinstance(ctx.state, dict):
            fn(paths, ctx.state)
        return paths, metrics

    openrecon_webapp.multi_input.assemble = hooked_assemble
    openrecon_webapp.resolve_report_artifacts = hooked_resolve
    openrecon_webapp._openads_hooks_installed = True


def process(connection: Any, config: Any, metadata: Any) -> None:
    _ensure_hooks()
    ctx = _ctx()
    ctx.state, ctx.assemble_fn, ctx.enrich_fn = {}, _assemble, _enrich_report
    try:
        openrecon_webapp.process_profile(
            connection, config, metadata, PROFILE_PATH, adapter_file=__file__
        )
    finally:
        ctx.state = ctx.assemble_fn = ctx.enrich_fn = None
