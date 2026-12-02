"""Deterministic JSON, TSV, NIfTI (mtime=0), and offline HTML report writers."""

from __future__ import annotations

import base64
import csv
import gzip
import html
import io
import json
import struct
import zlib
from pathlib import Path
from typing import Any

import nibabel as nib
import numpy as np

from .engine import QCReport
from .io_loader import get_reference_volume_3d
from .local_qc import _orient_slice_last


def write_deterministic_nifti_gz(data: np.ndarray, affine: np.ndarray, out_path: Path) -> None:
    """Write a .nii.gz with deterministic gzip header (mtime=0, empty filename)."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    arr = np.asarray(data, dtype=np.float32 if np.issubdtype(data.dtype, np.floating) else data.dtype)
    img = nib.Nifti1Image(arr, np.asarray(affine, dtype=np.float64))
    buf = io.BytesIO()
    img.to_file_map({"image": nib.FileHolder(fileobj=buf)})
    raw_bytes = buf.getvalue()
    with out_path.open("wb") as f_raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=f_raw, mtime=0, compresslevel=6) as gz:
            gz.write(raw_bytes)


def _encode_png_rgb(rgb: np.ndarray) -> bytes:
    """Pure-Python deterministic RGB PNG encoder (zero external deps, zero font/home writes)."""
    h, w, c = rgb.shape
    assert c == 3 and rgb.dtype == np.uint8

    def _chunk(tag: bytes, payload: bytes) -> bytes:
        crc = zlib.crc32(tag + payload) & 0xFFFFFFFF
        return struct.pack(">I", len(payload)) + tag + payload + struct.pack(">I", crc)

    raw_rows = b"".join(b"\x00" + rgb[y].tobytes() for y in range(h))
    ihdr = struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0)
    idat = zlib.compress(raw_rows, level=6)
    return (
        b"\x89PNG\r\n\x1a\n"
        + _chunk(b"IHDR", ihdr)
        + _chunk(b"IDAT", idat)
        + _chunk(b"IEND", b"")
    )


def _render_mosaic_png_bytes(report: QCReport, max_tiles: int = 12) -> bytes:
    """Render a deterministic grayscale slice mosaic PNG with flagged-slice red frames and defect overlays."""
    vol_nat, _ = get_reference_volume_3d(report.series)
    vol_sl = _orient_slice_last(vol_nat, report.series.slice_axis)
    nx, ny, nz = vol_sl.shape
    if nz == 0:
        return b""

    # Prioritize valid flagged slices first, then fill remaining slots with evenly spaced context slices
    cap = max_tiles + 4
    flagged = {
        int(z)
        for z in report.payload["summary"].get("flagged_slices", [])
        if isinstance(z, int) and 0 <= z < nz
    }
    even = [int(round(v)) for v in np.linspace(0, nz - 1, min(nz, max_tiles))]
    chosen_set: set[int] = set(sorted(flagged)[:cap])
    for z in even:
        if len(chosen_set) >= cap:
            break
        chosen_set.add(z)
    chosen = sorted(chosen_set)

    # Single scan-wide display scaling
    fin = vol_sl[np.isfinite(vol_sl)]
    lo = float(np.percentile(fin, 1.0)) if fin.size > 0 else 0.0
    hi = float(np.percentile(fin, 99.0)) if fin.size > 0 else 1.0
    span = max(hi - lo, 1e-12)

    # Optional overlay: relative field voids (< 0.55) or noise spikes (> 0.45)
    rel_field_nat = report.native_maps.get("local_relative_field")
    rel_field_sl = _orient_slice_last(rel_field_nat, report.series.slice_axis) if rel_field_nat is not None else None
    noise_nat = report.native_maps.get("local_noise_log_ratio")
    noise_sl = _orient_slice_last(noise_nat, report.series.slice_axis) if noise_nat is not None else None

    cols = min(4, len(chosen))
    rows = (len(chosen) + cols - 1) // cols
    pad = 4
    cell_h, cell_w = nx + 2 * pad, ny + 2 * pad
    canvas = np.full((rows * cell_h, cols * cell_w, 3), 24, dtype=np.uint8)

    for idx, z in enumerate(chosen):
        r = idx // cols
        c = idx % cols
        sl = np.where(np.isfinite(vol_sl[:, :, z]), vol_sl[:, :, z], lo)
        gray = np.clip((sl - lo) / span * 255.0, 0, 255).astype(np.uint8)
        tile_rgb = np.stack([gray, gray, gray], axis=-1)

        if rel_field_sl is not None:
            void_px = (rel_field_sl[:, :, z] > 0) & (rel_field_sl[:, :, z] < 0.55)
            tile_rgb[void_px, 0] = np.clip(tile_rgb[void_px, 0].astype(np.int32) + 120, 0, 255).astype(np.uint8)
            tile_rgb[void_px, 2] = (tile_rgb[void_px, 2] // 2).astype(np.uint8)
        if noise_sl is not None:
            hot_px = noise_sl[:, :, z] > 0.45
            tile_rgb[hot_px, 0] = np.clip(tile_rgb[hot_px, 0].astype(np.int32) + 90, 0, 255).astype(np.uint8)
            tile_rgb[hot_px, 1] = np.clip(tile_rgb[hot_px, 1].astype(np.int32) + 60, 0, 255).astype(np.uint8)

        y0 = r * cell_h
        x0 = c * cell_w
        if z in flagged:
            canvas[y0 : y0 + cell_h, x0 : x0 + cell_w] = np.array([220, 48, 48], dtype=np.uint8)
        canvas[y0 + pad : y0 + pad + nx, x0 + pad : x0 + pad + ny] = tile_rgb

    return _encode_png_rgb(canvas)


def _render_mosaic_png_b64(report: QCReport, max_tiles: int = 12) -> str:
    """Render a deterministic base64-encoded PNG slice mosaic."""
    png_bytes = _render_mosaic_png_bytes(report, max_tiles=max_tiles)
    return base64.b64encode(png_bytes).decode("ascii") if png_bytes else ""


def _svg_line_chart(
    title: str,
    xs: list[int],
    ys: list[float | None],
    flagged: set[int],
    width: int = 640,
    height: int = 160,
) -> str:
    pts = [(x, y) for x, y in zip(xs, ys) if y is not None and np.isfinite(y)]
    if not pts:
        return f"<div class='chart'><h4>{html.escape(title)}</h4><p class='muted'>No data</p></div>"
    x_min, x_max = min(xs), max(xs)
    y_vals = [p[1] for p in pts]
    y_min, y_max = min(y_vals), max(y_vals)
    if y_max - y_min < 1e-9:
        y_min -= 0.5
        y_max += 0.5
    pad_l, pad_r, pad_t, pad_b = 54, 16, 16, 26
    pw = width - pad_l - pad_r
    ph = height - pad_t - pad_b

    def sx(xv: int) -> float:
        return pad_l + (0.0 if x_max == x_min else (xv - x_min) / (x_max - x_min) * pw)

    def sy(yv: float) -> float:
        return pad_t + ph - (yv - y_min) / (y_max - y_min) * ph

    poly = " ".join(f"{sx(x):.1f},{sy(y):.1f}" for x, y in pts)
    flag_marks = "".join(
        f"<line x1='{sx(x):.1f}' y1='{pad_t}' x2='{sx(x):.1f}' y2='{pad_t+ph}' stroke='#dc2626' stroke-dasharray='3,3' stroke-width='1.5'/>"
        for x in sorted(flagged)
        if x_min <= x <= x_max
    )
    return (
        f"<div class='chart'><h4>{html.escape(title)}</h4>"
        f"<svg viewBox='0 0 {width} {height}' width='{width}' height='{height}' xmlns='http://www.w3.org/2000/svg'>"
        f"<rect x='{pad_l}' y='{pad_t}' width='{pw}' height='{ph}' fill='#f8fafc' stroke='#cbd5e1'/>"
        f"{flag_marks}"
        f"<polyline fill='none' stroke='#2563eb' stroke-width='2' points='{poly}'/>"
        f"<text x='{pad_l-6}' y='{pad_t+8}' text-anchor='end' font-size='10' fill='#475569'>{y_max:.3g}</text>"
        f"<text x='{pad_l-6}' y='{pad_t+ph}' text-anchor='end' font-size='10' fill='#475569'>{y_min:.3g}</text>"
        f"<text x='{pad_l}' y='{height-6}' font-size='10' fill='#475569'>slice {x_min}</text>"
        f"<text x='{pad_l+pw}' y='{height-6}' text-anchor='end' font-size='10' fill='#475569'>slice {x_max}</text>"
        f"</svg></div>"
    )


def render_html_report(report: QCReport, *, mosaic_png_bytes: bytes | None = None) -> str:
    """Render a deterministic, single-file offline HTML QC report."""
    p = report.payload
    verdict = p["verdict"]
    badge_color = {"PASS": "#16a34a", "WARN": "#d97706", "FAIL": "#dc2626", "UNAVAILABLE": "#7c3aed"}.get(
        verdict, "#475569"
    )
    flagged = set(p["summary"].get("flagged_slices", []))

    # Checks table rows
    check_rows_html = []
    for chk in p["checks"]:
        st = chk["status"]
        col = {"pass": "#15803d", "warn": "#b45309", "fail": "#b91c1c", "info": "#0284c7", "skipped": "#64748b", "unavailable": "#6d28d9"}.get(st, "#334155")
        findings_json = html.escape(json.dumps(chk.get("findings", []), sort_keys=True)) if chk.get("findings") else "—"
        check_rows_html.append(
            f"<tr><td><code>{html.escape(chk['id'])}</code></td>"
            f"<td style='color:{col};font-weight:700'>{html.escape(st.upper())}</td>"
            f"<td>{html.escape(str(chk.get('value', '')))}</td>"
            f"<td>{html.escape(chk.get('message', ''))}</td>"
            f"<td><details><summary>{len(chk.get('findings', []))} finding(s)</summary><pre>{findings_json}</pre></details></td></tr>"
        )

    # Acquisition conformance table
    acq_rows_html = []
    for r in p["acquisition_conformance"]:
        acq_rows_html.append(
            f"<tr><td><code>{html.escape(r['field'])}</code></td>"
            f"<td>{html.escape(r['status'].upper())}</td>"
            f"<td><code>{html.escape(json.dumps(r['observed']))}</code></td>"
            f"<td><code>{html.escape(json.dumps(r['expected']))}</code></td>"
            f"<td>{html.escape(r['message'])}</td></tr>"
        )

    xs = [int(r["slice"]) for r in report.slice_rows]
    svg_med = _svg_line_chart("Slice Foreground Median Intensity", xs, [r["fg_median"] for r in report.slice_rows], flagged)
    svg_corr = _svg_line_chart("Adjacent Slice Correlation (NCC)", xs, [r["adj_corr_next"] for r in report.slice_rows], flagged)
    svg_pred = _svg_line_chart("Neighbour Prediction Error (NRMSE)", xs, [r["pred_err"] for r in report.slice_rows], flagged)
    if mosaic_png_bytes is None:
        mosaic_b64 = _render_mosaic_png_b64(report)
    else:
        mosaic_b64 = base64.b64encode(mosaic_png_bytes).decode("ascii") if mosaic_png_bytes else ""

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<title>protoqc Report — {html.escape(p['input']['source_label'])}</title>
<style>
  body {{ font-family: system-ui, -apple-system, sans-serif; margin: 24px; color: #0f172a; background: #ffffff; }}
  .banner {{ display:flex; align-items:center; gap:16px; padding:14px 18px; border-radius:8px; background:#f8fafc; border:1px solid #cbd5e1; }}
  .badge {{ padding:6px 14px; border-radius:6px; color:#fff; font-weight:700; background:{badge_color}; }}
  table {{ border-collapse: collapse; width: 100%; margin: 14px 0; font-size: 13px; }}
  th, td {{ border: 1px solid #e2e8f0; padding: 6px 8px; text-align: left; vertical-align: top; }}
  th {{ background: #f1f5f9; }}
  pre {{ white-space: pre-wrap; max-width: 480px; font-size: 11px; margin: 4px 0; }}
  .charts {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(320px, 1fr)); gap: 16px; }}
  .chart {{ border: 1px solid #e2e8f0; border-radius: 6px; padding: 10px; }}
  .muted {{ color: #64748b; }}
  img.mosaic {{ max-width: 100%; image-rendering: pixelated; border: 1px solid #cbd5e1; border-radius: 4px; }}
</style>
</head>
<body>
<div class="banner">
  <span class="badge">{html.escape(verdict)}</span>
  <div>
    <strong>{html.escape(p['input']['source_label'])}</strong>
    <div class="muted">protoqc {html.escape(p['tool_version'])} | profile: {html.escape(p['profile']['name'])} ({html.escape(p['profile']['profile_sha256'][:12])}) | shape: {p['input']['shape']} | voxel: {p['input']['voxel_sizes_mm']} mm</div>
  </div>
</div>

<h2>QC Checks</h2>
<table>
  <thead><tr><th>Check</th><th>Status</th><th>Value</th><th>Message</th><th>Findings</th></tr></thead>
  <tbody>{''.join(check_rows_html)}</tbody>
</table>

<h2>Protocol Acquisition Conformance</h2>
{('<table><thead><tr><th>Field</th><th>Status</th><th>Observed</th><th>Expected</th><th>Message</th></tr></thead><tbody>' + ''.join(acq_rows_html) + '</tbody></table>') if acq_rows_html else '<p class="muted">No acquisition constraints configured.</p>'}

<h2>Slice Profiles (Flagged slices marked in red)</h2>
<div class="charts">
  {svg_med}
  {svg_corr}
  {svg_pred}
</div>

<h2>Slice Mosaic (Red border = flagged slice; warm tint = local void/noise)</h2>
{(f'<img class="mosaic" alt="Slice mosaic" src="data:image/png;base64,{mosaic_b64}"/>') if mosaic_b64 else '<p class="muted">Empty volume.</p>'}
</body>
</html>
"""


KNOWN_MAP_FILENAMES: frozenset[str] = frozenset(
    {
        "local_noise_log_ratio.nii.gz",
        "local_snr.nii.gz",
        "local_blur_drop.nii.gz",
        "local_relative_field.nii.gz",
        "local_rf_spike_energy.nii.gz",
        "local_gibbs_index.nii.gz",
        "foreground_mask.nii.gz",
        "eval_availability_mask.nii.gz",
    }
)


def _safe_float_str(val: Any, fmt: str) -> str | None:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return None
    f = float(val)
    if not np.isfinite(f):
        return None
    return format(f, fmt)


def _format_finding_brief(finding: dict[str, Any]) -> str:
    """Render a compact one-line summary of a finding's location and key details."""
    parts: list[str] = []
    if "field" in finding:
        parts.append(f"field={finding['field']}")
    if "volume" in finding and finding["volume"] is not None:
        parts.append(f"volume={finding['volume']}")
    if "slice" in finding and finding["slice"] is not None:
        parts.append(f"slice={finding['slice']}")
    if "between_slices" in finding and isinstance(finding["between_slices"], (list, tuple)) and len(finding["between_slices"]) == 2:
        s0, s1 = finding["between_slices"]
        parts.append(f"between_slices={s0}->{s1}")
    if "centroid_vox" in finding and isinstance(finding["centroid_vox"], (list, tuple)):
        coord_strs = [_safe_float_str(v, ".1f") for v in finding["centroid_vox"]]
        if coord_strs and all(c is not None for c in coord_strs):
            parts.append(f"centroid_vox=({','.join(c for c in coord_strs if c is not None)})")
    if "kind" in finding and finding["kind"]:
        parts.append(f"kind={finding['kind']}")
    zs = _safe_float_str(finding.get("z_score"), ".2f")
    if zs is not None:
        parts.append(f"z={zs}")
    else:
        dm = _safe_float_str(finding.get("delta_mm"), ".2f")
        if dm is not None:
            parts.append(f"delta_mm={dm}")
    if not parts and finding.get("message"):
        parts.append(str(finding["message"]))
    return ", ".join(parts) if parts else json.dumps(finding, sort_keys=True)


def format_report_summary(payload: dict[str, Any], *, verbose: bool = False, max_findings: int = 5) -> str:
    """Format a deterministic human-readable CLI summary from a report.json payload.

    When `verbose=False` (default for `protoqc run`), emits only input warnings and
    non-pass/non-skipped checks with compact finding locations.
    When `verbose=True` (used by `protoqc show`), emits a full header, all checks in a
    readable table, input warnings, and finding details.
    """
    if not isinstance(payload, dict):
        raise ValueError("Report payload must be a JSON object.")
    inp = payload.get("input")
    prof = payload.get("profile")
    summ = payload.get("summary")
    checks = payload.get("checks")
    verdict = payload.get("verdict")
    if not isinstance(verdict, str) or not isinstance(checks, list):
        raise ValueError("Report payload must contain string 'verdict' and list 'checks'.")
    if inp is None:
        inp = {}
    if prof is None:
        prof = {}
    if summ is None:
        summ = {}
    if not isinstance(inp, dict) or not isinstance(prof, dict) or not isinstance(summ, dict):
        raise ValueError("Report payload fields 'input', 'profile', and 'summary' must be JSON objects.")

    lines: list[str] = []

    if verbose:
        src = inp.get("source_label", "unknown")
        pname = prof.get("name", "unknown")
        psha = str(prof.get("profile_sha256", ""))[:12]
        shape = inp.get("shape")
        vox = inp.get("voxel_sizes_mm")
        sa = inp.get("slice_axis")
        sa_src = inp.get("slice_axis_source")
        sa_str = f"{sa} ({sa_src})" if sa_src else str(sa)
        lines.append(
            f"{src} - verdict={verdict} "
            f"(pass={summ.get('pass', 0)} warn={summ.get('warn', 0)} "
            f"fail={summ.get('fail', 0)} unavailable={summ.get('unavailable', 0)})"
        )
        lines.append(f"  profile: {pname} ({psha}) | shape: {shape} | voxel_mm: {vox} | slice_axis: {sa_str}")
        sc_sources = inp.get("sidecar_sources")
        if isinstance(sc_sources, list) and sc_sources:
            lines.append(f"  sidecars: {', '.join(str(s) for s in sc_sources)}")

    inp_warnings = inp.get("warnings") or []
    if not isinstance(inp_warnings, list):
        raise ValueError("Report payload field 'input.warnings' must be a list.")
    for w in inp_warnings:
        lines.append(f"  input warning: {w}")

    if verbose:
        lines.append("")
        lines.append(f"{'CHECK':26s} {'STATUS':11s} MESSAGE")
        lines.append("-" * 78)
        for chk in checks:
            if not isinstance(chk, dict):
                raise ValueError("Each entry in report 'checks' must be a JSON object.")
            cid = str(chk.get("id", ""))
            st = str(chk.get("status", "")).upper()
            msg = str(chk.get("message", ""))
            lines.append(f"{cid:26s} {st:11s} {msg}")
            if st in ("FAIL", "WARN", "UNAVAILABLE"):
                findings = chk.get("findings") or []
                if isinstance(findings, list):
                    for f in findings[:max_findings]:
                        if isinstance(f, dict):
                            lines.append(f"    - {_format_finding_brief(f)}")
                    if len(findings) > max_findings:
                        lines.append(f"    - ... (+{len(findings) - max_findings} more findings)")
    else:
        for chk in checks:
            if not isinstance(chk, dict):
                raise ValueError("Each entry in report 'checks' must be a JSON object.")
            st = str(chk.get("status", "")).lower()
            if st not in ("fail", "warn", "unavailable"):
                continue
            cid = str(chk.get("id", ""))
            msg = str(chk.get("message", ""))
            lines.append(f"  [{st.upper()}] {cid}: {msg}")
            findings = chk.get("findings") or []
            if isinstance(findings, list):
                for f in findings[:max_findings]:
                    if isinstance(f, dict):
                        lines.append(f"    - {_format_finding_brief(f)}")
                if len(findings) > max_findings:
                    lines.append(f"    - ... (+{len(findings) - max_findings} more findings)")

    return "\n".join(lines)


def write_outputs(
    report: QCReport,
    output_dir: str | Path,
    *,
    write_maps: bool = False,
    write_html: bool = False,
    write_mosaic: bool | None = None,
) -> dict[str, Path]:
    """Write deterministic report artifacts (JSON, TSVs, optional NIfTI maps, mosaic PNG & HTML)."""
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    written: dict[str, Path] = {}

    # 1. JSON report (sorted keys, deterministic)
    json_path = out / "report.json"
    json_path.write_text(
        json.dumps(report.payload, indent=2, sort_keys=True, allow_nan=False) + "\n",
        encoding="utf-8",
    )
    written["report_json"] = json_path

    # 2. slices.tsv
    slices_path = out / "slices.tsv"
    if report.slice_rows:
        fieldnames = list(report.slice_rows[0].keys())
        with slices_path.open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames, delimiter="\t", lineterminator="\n")
            writer.writeheader()
            for row in report.slice_rows:
                writer.writerow({k: ("" if v is None else v) for k, v in row.items()})
        written["slices_tsv"] = slices_path
    elif slices_path.exists():
        slices_path.unlink()

    # 3. tiles.tsv
    tiles_path = out / "tiles.tsv"
    if report.tile_rows:
        all_keys: list[str] = []
        seen: set[str] = set()
        for row in report.tile_rows:
            for k in row.keys():
                if k not in seen:
                    seen.add(k)
                    all_keys.append(k)
        with tiles_path.open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=all_keys, delimiter="\t", lineterminator="\n")
            writer.writeheader()
            for row in report.tile_rows:
                writer.writerow({k: ("" if row.get(k) is None else row.get(k)) for k in all_keys})
        written["tiles_tsv"] = tiles_path
    elif tiles_path.exists():
        tiles_path.unlink()

    # 4. Native-space NIfTI maps (only when grid is geometrically regular; clear ONLY known protoqc maps)
    maps_dir = out / "maps"
    if maps_dir.is_dir():
        for known_name in KNOWN_MAP_FILENAMES:
            old_map = maps_dir / known_name
            if old_map.is_file():
                old_map.unlink()
    if write_maps and report.series.grid_regular:
        maps_dir.mkdir(parents=True, exist_ok=True)
        for name in sorted(report.native_maps.keys()):
            mpath = maps_dir / f"{name}.nii.gz"
            write_deterministic_nifti_gz(report.native_maps[name], report.series.affine, mpath)
            written[f"map_{name}"] = mpath
    elif maps_dir.is_dir():
        try:
            maps_dir.rmdir()
        except OSError:
            pass

    # 5. Standalone deterministic slice mosaic PNG and/or offline HTML report
    do_mosaic = write_html if write_mosaic is None else bool(write_mosaic)
    mosaic_bytes: bytes | None = None
    if write_html or do_mosaic:
        mosaic_bytes = _render_mosaic_png_bytes(report)

    mosaic_path = out / "mosaic.png"
    if do_mosaic and mosaic_bytes:
        mosaic_path.write_bytes(mosaic_bytes)
        written["mosaic_png"] = mosaic_path
    elif mosaic_path.exists() or mosaic_path.is_symlink():
        mosaic_path.unlink()

    html_path = out / "report.html"
    if write_html:
        html_path.write_text(render_html_report(report, mosaic_png_bytes=mosaic_bytes), encoding="utf-8")
        written["report_html"] = html_path
    elif html_path.exists():
        html_path.unlink()

    return written
