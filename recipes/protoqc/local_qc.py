"""Deterministic spatially localised MRI quality assessment."""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
from scipy import ndimage
from scipy.special import ndtri

from .io_loader import LoadedSeries, get_reference_volume_3d
from .missing_slices import _status_for_severity


@dataclass(frozen=True)
class TileSpec:
    """Deterministic native-space tile coordinate record."""

    tile_id: int
    grid_idx: tuple[int, int, int]
    sl_bounds: tuple[int, int, int, int, int, int]  # x0, x1, y0, y1, z0, z1 in slice-last coords
    center_vox_native: tuple[float, float, float]
    center_mm_ras: tuple[float, float, float] | None
    rel_bin: tuple[int, int, int]  # 0..3 in each axis relative to foreground bbox
    fg_fraction: float


def _safe_voxel_mm(val: float, floor: float = 0.1) -> float:
    fval = float(val)
    return max(fval, floor) if (math.isfinite(fval) and fval > 0.0) else 1.0


def _safe_ras_mm(affine: np.ndarray, c_nat: Sequence[float]) -> tuple[float, float, float] | None:
    if not np.all(np.isfinite(affine)):
        return None
    mm_hom = affine @ np.asarray([c_nat[0], c_nat[1], c_nat[2], 1.0], dtype=np.float64)
    if not np.all(np.isfinite(mm_hom[:3])):
        return None
    return (float(mm_hom[0]), float(mm_hom[1]), float(mm_hom[2]))


def _orient_slice_last(arr: np.ndarray, slice_axis: int) -> np.ndarray:
    inplane = [ax for ax in (0, 1, 2) if ax != slice_axis]
    if arr.ndim == 3:
        return np.transpose(arr, (inplane[0], inplane[1], slice_axis))
    return np.transpose(arr, (inplane[0], inplane[1], slice_axis, 3))


def _unorient_slice_last(arr_sl: np.ndarray, slice_axis: int) -> np.ndarray:
    """Invert _orient_slice_last back to native (0, 1, 2) axis order."""
    inplane = [ax for ax in (0, 1, 2) if ax != slice_axis]
    perm = [inplane[0], inplane[1], slice_axis]
    inv = [0, 0, 0]
    for new_ax, orig_ax in enumerate(perm):
        inv[orig_ax] = new_ax
    return np.transpose(arr_sl, tuple(inv))


def _robust_med_sigma(values: np.ndarray, floor: float = 1e-6) -> tuple[float, float]:
    arr = np.asarray(values, dtype=np.float64)
    arr = arr[np.isfinite(arr)]
    if arr.size == 0:
        return 0.0, floor
    med = float(np.median(arr))
    mad = float(np.median(np.abs(arr - med)))
    return med, max(1.4826 * mad, floor)


def _otsu_threshold(values: np.ndarray, n_bins: int = 256) -> float:
    """Deterministic 256-bin Otsu threshold over finite positive values."""
    vals = values[np.isfinite(values) & (values > 0)]
    if vals.size < 16:
        return 0.0
    lo = float(np.percentile(vals, 0.5))
    hi = float(np.percentile(vals, 99.5))
    if hi <= lo:
        return lo
    hist, edges = np.histogram(np.clip(vals, lo, hi), bins=n_bins, range=(lo, hi))
    hist = hist.astype(np.float64)
    centers = 0.5 * (edges[:-1] + edges[1:])
    w1 = np.cumsum(hist)
    w2 = np.cumsum(hist[::-1])[::-1]
    m1 = np.cumsum(hist * centers) / np.maximum(w1, 1e-12)
    m2 = (np.cumsum((hist * centers)[::-1]) / np.maximum(w2[::-1], 1e-12))[::-1]
    between = w1[:-1] * w2[1:] * (m1[:-1] - m2[1:]) ** 2
    idx = int(np.argmax(between))
    return float(centers[idx])


def _detect_defaced_zero_mask(vol: np.ndarray, finite: np.ndarray) -> np.ndarray:
    """Detect exact-zero border-touching defacing cut regions (size >= 64 voxels)."""
    zeros = finite & (vol == 0.0)
    if np.count_nonzero(zeros) < 64:
        return np.zeros_like(zeros, dtype=bool)
    border = np.zeros_like(zeros, dtype=bool)
    border[0, :, :] = True
    border[-1, :, :] = True
    border[:, 0, :] = True
    border[:, -1, :] = True
    border[:, :, 0] = True
    border[:, :, -1] = True
    labeled, n_comp = ndimage.label(zeros)
    if n_comp == 0:
        return np.zeros_like(zeros, dtype=bool)
    out = np.zeros_like(zeros, dtype=bool)
    objs = ndimage.find_objects(labeled)
    for cid, slc in enumerate(objs, start=1):
        if slc is None:
            continue
        sub = labeled[slc] == cid
        if int(np.count_nonzero(sub)) >= 64 and np.any(sub & border[slc]):
            out[slc] |= sub
    return out


def build_masks(
    series: LoadedSeries,
    profile: dict[str, Any],
    external_mask: np.ndarray | None = None,
    *,
    _ref_vol: tuple[np.ndarray, str] | None = None,
) -> dict[str, Any]:
    """Build deterministic foreground mask, closed body hull, evaluation mask, and air background."""
    vol, _ = _ref_vol if _ref_vol is not None else get_reference_volume_3d(series)
    finite = np.isfinite(vol)
    mask_cfg = profile["mask"]
    geom_cfg = profile["geometry"]

    if mask_cfg["method"] == "file" and external_mask is None:
        raise ValueError("mask.method='file' requires mask.file or --mask to be provided.")

    raw_ext_mask: np.ndarray | None = None
    if external_mask is not None:
        if external_mask.shape != vol.shape:
            raise ValueError(f"External mask shape {external_mask.shape} != volume shape {vol.shape}")
        ext_fin = np.isfinite(external_mask)
        raw_ext_mask = ext_fin & (external_mask > 0)
        if np.count_nonzero(raw_ext_mask) == 0:
            raise ValueError(
                "External mask contains zero finite positive voxels."
            )
        fg = raw_ext_mask & finite
    else:
        method = mask_cfg["method"]
        if method == "fov":
            fg = finite.copy()
        elif method == "percentile":
            pos = vol[finite & (vol > 0)]
            thr = float(np.percentile(pos, float(mask_cfg["percentile"]))) if pos.size > 0 else 0.0
            fg = finite & (vol > thr)
        else:
            # otsu_lcc: keep all components >= 5% of the largest so a zeroed interior slice
            # splitting a volume into two halves never erases the second half.
            thr = _otsu_threshold(vol[finite])
            fg = finite & (vol > thr)
            if np.any(fg):
                labeled, n_comp = ndimage.label(fg)
                if n_comp > 1:
                    sizes = np.asarray(ndimage.sum(fg, labeled, index=np.arange(1, n_comp + 1)), dtype=np.float64)
                    keep_ids = np.where(sizes >= 0.05 * float(np.max(sizes)))[0] + 1
                    fg = np.isin(labeled, keep_ids)

    # Build morphologically closed body hull from a sensitive low-signal tissue mask
    # so attenuated coil-dropout regions (~15% signal) remain inside the hull, while
    # stripping thin 1-voxel external rinds (e.g. fat-suppressed scalp around EPI brains).
    closing_mm = float(mask_cfg.get("closing_mm", 4.0))
    fin_pos = vol[finite & (vol > 0)]
    p95_all = float(np.percentile(fin_pos, 95.0)) if fin_pos.size > 0 else 0.0
    bg_rough = finite & (~ndimage.binary_dilation(fg, iterations=3))
    if np.count_nonzero(bg_rough) >= 32:
        bg_r_vals = vol[bg_rough]
        low_thr = max(0.08 * p95_all, float(np.percentile(bg_r_vals, 98.0)) * 1.15)
    else:
        low_thr = 0.08 * p95_all
    ext_low = finite & (vol > low_thr) & (~fg)
    if np.any(ext_low):
        if min(vol.shape) >= 3:
            ext_low = ndimage.binary_opening(ext_low, structure=ndimage.generate_binary_structure(3, 1))
        else:
            cross2 = ndimage.generate_binary_structure(2, 1)
            opened = np.zeros_like(ext_low, dtype=bool)
            for z_i in range(vol.shape[2]):
                if np.any(ext_low[:, :, z_i]):
                    opened[:, :, z_i] = ndimage.binary_opening(ext_low[:, :, z_i], structure=cross2)
            ext_low = opened
    hull_seed = fg | ext_low
    if np.any(hull_seed):
        lbl_h, n_h = ndimage.label(hull_seed)
        if n_h > 1:
            sizes_h = np.asarray(ndimage.sum(hull_seed, lbl_h, index=np.arange(1, n_h + 1)), dtype=np.float64)
            keep_h = np.where(sizes_h >= 0.05 * float(np.max(sizes_h)))[0] + 1
            hull_seed = np.isin(lbl_h, keep_h)

    hull = hull_seed.copy()
    if np.any(hull):
        if closing_mm > 0:
            radii = [min(6, max(1, int(round(closing_mm / _safe_voxel_mm(v, floor=0.25))))) for v in series.voxel_sizes_mm]
            zz, yy, xx = np.ogrid[
                -radii[0] : radii[0] + 1,
                -radii[1] : radii[1] + 1,
                -radii[2] : radii[2] + 1,
            ]
            struct = (
                (zz / max(radii[0], 1)) ** 2
                + (yy / max(radii[1], 1)) ** 2
                + (xx / max(radii[2], 1)) ** 2
            ) <= 1.0
            # Pad with edge reflection/constant before closing and OR with hull_seed so
            # tissue touching FOV or slab borders is never eroded by border_value=0.
            pad_w = [(r, r) for r in radii]
            padded = np.pad(hull, pad_w, mode="edge")
            closed = ndimage.binary_closing(padded, structure=struct)
            hull = closed[
                radii[0] : radii[0] + hull.shape[0],
                radii[1] : radii[1] + hull.shape[1],
                radii[2] : radii[2] + hull.shape[2],
            ] | hull_seed
        hull = ndimage.binary_fill_holes(hull)

    # Background air mask: border-connected exterior air outside dilated hull so interior
    # low-signal brain/ventricles/sinuses are never counted as background air.
    bg_cand = finite & (~ndimage.binary_dilation(hull, iterations=2))
    border_seed = np.zeros_like(bg_cand, dtype=bool)
    border_seed[0, :, :] = True
    border_seed[-1, :, :] = True
    border_seed[:, 0, :] = True
    border_seed[:, -1, :] = True
    border_seed[:, :, 0] = True
    border_seed[:, :, -1] = True
    border_seed &= bg_cand
    bg_ext = ndimage.binary_propagation(border_seed, mask=bg_cand) if np.any(border_seed) else np.zeros_like(bg_cand)
    bg = bg_ext if int(np.count_nonzero(bg_ext)) >= 32 else bg_cand

    # Defaced input handling: exclude exact-zero border-touching cut regions from air & eval masks
    defaced_cut = np.zeros_like(fg, dtype=bool)
    if geom_cfg.get("defaced", False):
        defaced_cut = _detect_defaced_zero_mask(vol, finite)
        if np.any(defaced_cut):
            cut_dil = ndimage.binary_dilation(defaced_cut, iterations=2)
            bg = bg & (~cut_dil)

    bg_frac = float(np.mean(bg))
    min_air = float(mask_cfg.get("min_air_fraction", 0.05))
    bg_mode = geom_cfg.get("background", "auto")
    if bg_mode == "zeroed":
        has_air = False
    else:
        # In explicit 'air' mode, waive only the min_air_fraction floor; still verify
        # that non-zero background air voxels actually exist so zeroed-air scans never
        # masquerade as air-backed and silently skip ghosting/noise checks.
        if (bg_mode != "air" and bg_frac < min_air) or np.count_nonzero(bg) < 32:
            has_air = False
        else:
            bg_vals = vol[bg]
            zero_frac = float(np.mean(bg_vals == 0.0))
            nz_bg = bg_vals[bg_vals != 0.0]
            # Allow Siemens/GE FOV-corner zero-padding up to 85% as long as sufficient non-zero
            # background air voxels remain with non-trivial variance; zeroed-air scans have 100% zeros.
            has_air = bool(zero_frac < 0.85 and nz_bg.size >= 32 and float(np.std(nz_bg)) > 1e-12)

    # Apply exclude_rois and defaced_cut to eval_mask & eval_hull
    eval_mask = fg.copy()
    eval_hull = hull.copy()
    excl_mask = np.zeros_like(fg, dtype=bool)
    if np.any(defaced_cut):
        cut_dil = ndimage.binary_dilation(defaced_cut, iterations=3)
        eval_mask &= ~cut_dil
        eval_hull &= ~cut_dil
        excl_mask |= cut_dil

    # Auto-detect thick 3D border-touching exact-zero defacing cuts (only when background air
    # is non-zero and cut spans >= 4 voxels on every axis, so 1-slice zero planes are never touched)
    # to guard local_blur against artificial zero-cut step edges even when --defaced is omitted.
    auto_zero_cut = np.zeros_like(fg, dtype=bool)
    if has_air and not np.any(defaced_cut) and min(vol.shape) >= 8:
        cand_zero = _detect_defaced_zero_mask(vol, finite)
        nz_cut = int(np.count_nonzero(cand_zero))
        if 512 <= nz_cut < int(0.40 * vol.size):
            lbl_z, n_z = ndimage.label(cand_zero)
            for cid_z, slc_z in enumerate(ndimage.find_objects(lbl_z), start=1):
                if slc_z is None:
                    continue
                if all((s_ax.stop - s_ax.start) >= 4 for s_ax in slc_z):
                    sub_z = lbl_z[slc_z] == cid_z
                    if int(np.count_nonzero(sub_z)) >= 512:
                        auto_zero_cut[slc_z] |= sub_z

    exclude_rois = profile.get("exclude_rois", [])
    if exclude_rois and np.any(hull):
        coords = np.argwhere(hull)
        mins = coords.min(axis=0)
        maxs = coords.max(axis=0) + 1
        spans = np.maximum(maxs - mins, 1)
        for roi in exclude_rois:
            box = roi["box_rel"]
            slices = []
            for ax in range(3):
                lo = int(mins[ax] + math.floor(box[ax][0] * spans[ax]))
                hi = int(mins[ax] + math.ceil(box[ax][1] * spans[ax]))
                slices.append(slice(max(0, lo), min(vol.shape[ax], hi)))
            eval_mask[slices[0], slices[1], slices[2]] = False
            eval_hull[slices[0], slices[1], slices[2]] = False
            excl_mask[slices[0], slices[1], slices[2]] = True

    return {
        "fg_mask": fg,
        "raw_ext_mask": raw_ext_mask,
        "body_hull": hull,
        "eval_mask": eval_mask,
        "eval_hull": eval_hull,
        "excl_mask": excl_mask,
        "auto_zero_cut": auto_zero_cut,
        "bg_mask": bg,
        "has_air_background": has_air,
        "air_fraction": bg_frac,
    }


def _bonferroni_z(base_z: float, n_tiles: int, alpha: float) -> float:
    if n_tiles <= 1:
        return base_z
    p = max(min(alpha / float(n_tiles), 0.25), 1e-12)
    return float(max(base_z, ndtri(1.0 - p)))


def _bonferroni_pair(warn_base: float, fail_base: float, n_tiles: int, alpha: float) -> tuple[float, float]:
    """Scale warn_z and fail_z with Bonferroni correction while preserving the warn-to-fail tier gap."""
    bf_warn = _bonferroni_z(warn_base, n_tiles, alpha)
    gap = max(0.0, float(fail_base) - float(warn_base))
    bf_fail = float(max(fail_base, bf_warn + gap))
    return bf_warn, bf_fail


def _connected_tile_clusters(
    flagged_tiles: list[tuple[TileSpec, float, float]],
    *,
    is_2d: bool,
    min_cluster_tiles: int,
) -> list[dict[str, Any]]:
    """Group flagged tiles into 26-connected (or 8-connected 2D) clusters on the tile grid."""
    if not flagged_tiles:
        return []
    by_grid = {t.grid_idx: (t, z, raw) for t, z, raw in flagged_tiles}
    visited: set[tuple[int, int, int]] = set()
    clusters: list[dict[str, Any]] = []

    for start in sorted(by_grid.keys()):
        if start in visited:
            continue
        stack = [start]
        comp: list[tuple[TileSpec, float, float]] = []
        visited.add(start)
        while stack:
            cur = stack.pop()
            comp.append(by_grid[cur])
            cx, cy, cz = cur
            dz_vals = (0,) if is_2d else (-1, 0, 1)
            for dx in (-1, 0, 1):
                for dy in (-1, 0, 1):
                    for dz in dz_vals:
                        if dx == 0 and dy == 0 and dz == 0:
                            continue
                        nb = (cx + dx, cy + dy, cz + dz)
                        if nb in by_grid and nb not in visited:
                            visited.add(nb)
                            stack.append(nb)
        if len(comp) >= min_cluster_tiles:
            vox_pts = np.asarray([c[0].center_vox_native for c in comp], dtype=np.float64)
            mm_list = [c[0].center_mm_ras for c in comp if c[0].center_mm_ras is not None]
            centroid_mm: list[float] | None = None
            if len(mm_list) == len(comp):
                mm_pts = np.asarray(mm_list, dtype=np.float64)
                mm_mean = mm_pts.mean(axis=0)
                if np.all(np.isfinite(mm_mean)):
                    centroid_mm = [round(float(v), 2) for v in mm_mean]
            peak_item = max(comp, key=lambda c: (abs(c[1]), c[0].tile_id))
            slices = sorted({int(round(c[0].sl_bounds[4] + 0.5 * (c[0].sl_bounds[5] - c[0].sl_bounds[4]))) for c in comp})
            clusters.append(
                {
                    "n_tiles": len(comp),
                    "tile_ids": sorted(c[0].tile_id for c in comp),
                    "peak_z": round(float(peak_item[1]), 3),
                    "peak_value": round(float(peak_item[2]), 5),
                    "centroid_vox": [round(float(v), 2) for v in vox_pts.mean(axis=0)],
                    "centroid_mm": centroid_mm,
                    "slices": slices,
                }
            )
    clusters.sort(key=lambda c: (-abs(c["peak_z"]), c["tile_ids"][0]))
    return clusters


def build_tile_grid(
    series: LoadedSeries,
    eval_mask_sl: np.ndarray,
    profile: dict[str, Any],
) -> tuple[list[TileSpec], bool]:
    """Build deterministic physical-mm overlapping tile grid in slice-last coordinates."""
    tcfg = profile["tiling"]
    nx, ny, nz = eval_mask_sl.shape
    inplane = [ax for ax in (0, 1, 2) if ax != series.slice_axis]
    dx = _safe_voxel_mm(series.voxel_sizes_mm[inplane[0]], floor=0.1)
    dy = _safe_voxel_mm(series.voxel_sizes_mm[inplane[1]], floor=0.1)
    dz = _safe_voxel_mm(series.voxel_sizes_mm[series.slice_axis], floor=0.1)

    is_2d = bool(dz > float(tcfg["anisotropic_ratio"]) * max(dx, dy))
    size_mm = [float(s) for s in tcfg["size_mm"]]
    stride_frac = float(tcfg["stride_frac"])
    min_fg = float(tcfg["min_fg_frac"])

    wx = max(1, min(nx, max(8, int(round(size_mm[0] / dx)))))
    wy = max(1, min(ny, max(8, int(round(size_mm[1] / dy)))))
    wz = 1 if is_2d else max(1, min(nz, max(4, int(round(size_mm[2] / dz)))))

    sx = max(1, min(wx, max(4, int(round(wx * stride_frac)))))
    sy = max(1, min(wy, max(4, int(round(wy * stride_frac)))))
    sz = 1 if is_2d else max(1, min(wz, max(2, int(round(wz * stride_frac)))))

    def _starts(n: int, w: int, s: int) -> list[int]:
        if n <= w:
            return [0]
        span = n - w
        n_steps = max(1, int(round(span / max(s, 1))))
        # Symmetric start positions satisfy (p in pts) <=> (span - p in pts),
        # making tile sampling invariant under flipping any volume axis.
        half = n_steps // 2
        left = [int(round(k * span / n_steps)) for k in range(half + 1)]
        return sorted(set(left + [span - p for p in left]))

    xs = _starts(nx, wx, sx)
    ys = _starts(ny, wy, sy)
    zs = list(range(nz)) if is_2d else _starts(nz, wz, sz)

    if np.any(eval_mask_sl):
        fg_coords = np.argwhere(eval_mask_sl)
        fmin = fg_coords.min(axis=0).astype(np.float64)
        fspan = np.maximum((fg_coords.max(axis=0) - fmin + 1).astype(np.float64), 1.0)
    else:
        fmin = np.zeros(3, dtype=np.float64)
        fspan = np.asarray([nx, ny, nz], dtype=np.float64)

    perm = [inplane[0], inplane[1], series.slice_axis]
    tiles: list[TileSpec] = []
    tid = 0
    for gz, z0 in enumerate(zs):
        z1 = z0 + wz
        for gx, x0 in enumerate(xs):
            x1 = x0 + wx
            for gy, y0 in enumerate(ys):
                y1 = y0 + wy
                sub_m = eval_mask_sl[x0:x1, y0:y1, z0:z1]
                frac = float(np.mean(sub_m))
                if frac < min_fg:
                    continue
                c_sl = np.asarray([0.5 * (x0 + x1 - 1), 0.5 * (y0 + y1 - 1), 0.5 * (z0 + z1 - 1)], dtype=np.float64)
                c_nat = [0.0, 0.0, 0.0]
                for sl_ax, nat_ax in enumerate(perm):
                    c_nat[nat_ax] = float(c_sl[sl_ax])
                center_mm = _safe_ras_mm(series.affine, c_nat)
                rel = np.clip(np.floor(4.0 * (c_sl - fmin) / fspan), 0, 3).astype(int)
                tiles.append(
                    TileSpec(
                        tile_id=tid,
                        grid_idx=(gx, gy, gz),
                        sl_bounds=(x0, x1, y0, y1, z0, z1),
                        center_vox_native=(c_nat[0], c_nat[1], c_nat[2]),
                        center_mm_ras=center_mm,
                        rel_bin=(int(rel[0]), int(rel[1]), int(rel[2])),
                        fg_fraction=frac,
                    )
                )
                tid += 1
    return tiles, is_2d


def _paint_tile_map(
    shape_sl: tuple[int, int, int],
    tiles: list[TileSpec],
    values: dict[int, float],
) -> np.ndarray:
    """Average tile metric values onto native voxel grid deterministically."""
    acc = np.zeros(shape_sl, dtype=np.float64)
    cnt = np.zeros(shape_sl, dtype=np.float64)
    for t in tiles:
        v = values.get(t.tile_id)
        if v is None or not np.isfinite(v):
            continue
        x0, x1, y0, y1, z0, z1 = t.sl_bounds
        acc[x0:x1, y0:y1, z0:z1] += v
        cnt[x0:x1, y0:y1, z0:z1] += 1.0
    out = np.zeros(shape_sl, dtype=np.float64)
    valid = cnt > 0
    out[valid] = acc[valid] / cnt[valid]
    return out


def _edge_rise_width_2d(sl_s: np.ndarray, gx: np.ndarray, gy: np.ndarray, edge_mask: np.ndarray) -> float:
    """Deterministic Marziliano-style edge rise width (voxels) along dominant smoothed gradient axis."""
    ys, xs = np.where(edge_mask)
    if ys.size < 4:
        return np.nan
    h, w = sl_s.shape
    widths: list[float] = []
    step = max(1, ys.size // 400)
    for idx in range(0, ys.size, step):
        r = int(ys[idx])
        c = int(xs[idx])
        if abs(gx[r, c]) >= abs(gy[r, c]):
            sgn = 1 if gx[r, c] >= 0 else -1
            pos = 0
            prev = sl_s[r, c]
            for d in range(1, 9):
                rr = r + d * sgn
                if rr < 0 or rr >= h:
                    break
                cur = sl_s[rr, c]
                if cur <= prev:
                    break
                prev = cur
                pos = d
            neg = 0
            prev = sl_s[r, c]
            for d in range(1, 9):
                rr = r - d * sgn
                if rr < 0 or rr >= h:
                    break
                cur = sl_s[rr, c]
                if cur >= prev:
                    break
                prev = cur
                neg = d
            widths.append(float(max(1, pos + neg)))
        else:
            sgn = 1 if gy[r, c] >= 0 else -1
            pos = 0
            prev = sl_s[r, c]
            for d in range(1, 9):
                cc = c + d * sgn
                if cc < 0 or cc >= w:
                    break
                cur = sl_s[r, cc]
                if cur <= prev:
                    break
                prev = cur
                pos = d
            neg = 0
            prev = sl_s[r, c]
            for d in range(1, 9):
                cc = c - d * sgn
                if cc < 0 or cc >= w:
                    break
                cur = sl_s[r, cc]
                if cur >= prev:
                    break
                prev = cur
                neg = d
            widths.append(float(max(1, pos + neg)))
    return float(np.median(widths)) if widths else np.nan


def _midband_hfer_2d(patch2d: np.ndarray) -> float:
    """Hann-windowed 2D mid-band spectral ratio E(0.15..0.35) / E(0.05..0.35)."""
    h, w = patch2d.shape
    if h < 6 or w < 6:
        return np.nan
    arr = patch2d - float(np.mean(patch2d))
    win = np.outer(np.hanning(h), np.hanning(w))
    spec = np.abs(np.fft.fftshift(np.fft.fft2(arr * win))) ** 2
    fy = np.fft.fftshift(np.fft.fftfreq(h))
    fx = np.fft.fftshift(np.fft.fftfreq(w))
    rr = np.sqrt(fy[:, None] ** 2 + fx[None, :] ** 2)
    denom = float(np.sum(spec[(rr >= 0.05) & (rr <= 0.35)]))
    if denom <= 1e-18:
        return np.nan
    num = float(np.sum(spec[(rr >= 0.15) & (rr <= 0.35)]))
    return float(num / denom)


def _valid_stat_entry(entry: Any, min_count: int) -> tuple[float, float] | None:
    if not isinstance(entry, dict):
        return None
    cnt = entry.get("count", 0)
    if isinstance(cnt, bool) or not isinstance(cnt, int) or cnt < min_count:
        return None
    if "n_scans" in entry and entry["n_scans"] is not None:
        ns = entry["n_scans"]
        if isinstance(ns, bool) or not isinstance(ns, int) or ns < 1 or ns > cnt:
            return None
    med = entry.get("median")
    sig = entry.get("sigma")
    if isinstance(med, bool) or isinstance(sig, bool):
        return None
    try:
        med_f = float(med)
        sig_f = float(sig)
    except (TypeError, ValueError):
        return None
    if not (math.isfinite(med_f) and math.isfinite(sig_f) and sig_f > 0.0):
        return None
    return med_f, sig_f


def _baseline_ref(
    tile: TileSpec | None,
    metric_key: str,
    baseline: dict[str, Any] | None,
) -> tuple[float, float] | None:
    """Return calibrated (median, sigma) from baseline spatial bin or global distribution."""
    if baseline is None:
        return None
    m = baseline.get("metrics", {}).get(metric_key)
    if not isinstance(m, dict):
        return None
    n_ref = baseline.get("n_reference_scans")
    min_bin_scans = min(3, int(n_ref)) if isinstance(n_ref, int) and n_ref > 0 else 1
    if tile is not None:
        bin_key = f"{tile.rel_bin[0]},{tile.rel_bin[1]},{tile.rel_bin[2]}"
        sb = m.get("spatial_bins")
        cand = sb.get(bin_key) if isinstance(sb, dict) else None
        # Subject-aware spatial bin gate: require >=12 tiles (or >=6 when n_ref<3) and
        # >=min(3, n_ref) distinct scans when scan-count metadata is present, else fall back to global.
        if isinstance(cand, dict):
            n_bin_scans = cand.get("n_scans")
            scans_ok = n_bin_scans is None or (isinstance(n_bin_scans, int) and n_bin_scans >= min_bin_scans)
            min_bin_tiles = (12 if min_bin_scans >= 3 else 6) if n_bin_scans is not None else 3
            if scans_ok:
                res = _valid_stat_entry(cand, min_count=min_bin_tiles)
                if res is not None:
                    return res
    return _valid_stat_entry(m.get("global"), min_count=1)


def _use_baseline(mode: str, baseline: dict[str, Any] | None) -> bool:
    if baseline is None:
        return False
    return mode in ("auto", "baseline")


def assess_local_quality(
    series: LoadedSeries,
    masks: dict[str, Any],
    profile: dict[str, Any],
    baseline: dict[str, Any] | None = None,
    *,
    _ref_vol: tuple[np.ndarray, str] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, np.ndarray], dict[str, Any]]:
    """Run all spatially localised deterministic quality checks."""
    data_sl = _orient_slice_last(series.data, series.slice_axis)
    vol_nat, ref_vol_desc = _ref_vol if _ref_vol is not None else get_reference_volume_3d(series)
    vol_sl = _orient_slice_last(vol_nat, series.slice_axis)
    n_vols = int(data_sl.shape[3]) if data_sl.ndim == 4 else 1

    fg_sl = _orient_slice_last(masks["fg_mask"], series.slice_axis).astype(bool)
    hull_sl = _orient_slice_last(masks["body_hull"], series.slice_axis).astype(bool)
    eval_sl = _orient_slice_last(masks["eval_mask"], series.slice_axis).astype(bool)
    eval_hull_sl = _orient_slice_last(masks["eval_hull"], series.slice_axis).astype(bool)
    excl_sl = (
        _orient_slice_last(masks["excl_mask"], series.slice_axis).astype(bool)
        if "excl_mask" in masks
        else np.zeros_like(eval_sl, dtype=bool)
    )
    auto_zero_cut_sl = (
        _orient_slice_last(masks["auto_zero_cut"], series.slice_axis).astype(bool)
        if "auto_zero_cut" in masks
        else np.zeros_like(eval_sl, dtype=bool)
    )
    bg_sl = _orient_slice_last(masks["bg_mask"], series.slice_axis).astype(bool)
    has_air = bool(masks["has_air_background"])

    nx, ny, nz = vol_sl.shape
    inplane = [ax for ax in (0, 1, 2) if ax != series.slice_axis]
    dx = _safe_voxel_mm(series.voxel_sizes_mm[inplane[0]], floor=0.1)
    dy = _safe_voxel_mm(series.voxel_sizes_mm[inplane[1]], floor=0.1)
    dz = _safe_voxel_mm(series.voxel_sizes_mm[series.slice_axis], floor=0.1)
    voxel_vol_mm3 = dx * dy * dz

    # Single scan-wide scale (NEVER rescale per slice/tile!)
    fg_vals = vol_sl[fg_sl & np.isfinite(vol_sl)]
    if fg_vals.size < 16:
        fg_vals = vol_sl[np.isfinite(vol_sl)]
    p05 = float(np.percentile(fg_vals, 5.0)) if fg_vals.size > 0 else 0.0
    p50 = float(np.median(fg_vals)) if fg_vals.size > 0 else 1.0
    p95 = float(np.percentile(fg_vals, 95.0)) if fg_vals.size > 0 else 1.0
    scan_scale = max(p95 - p05, abs(p50), 1e-12)
    vol_norm = np.where(np.isfinite(vol_sl), vol_sl / scan_scale, 0.0)

    tiles, is_2d = build_tile_grid(series, eval_sl, profile)
    alpha = float(profile["tiling"]["bonferroni_alpha"])
    n_tiles = len(tiles)

    # Precompute per-slice Immerkaer noise filter and Sobel gradients (native in-plane coords)
    immerkaer_kernel = np.asarray(
        [[1.0, -2.0, 1.0], [-2.0, 4.0, -2.0], [1.0, -2.0, 1.0]], dtype=np.float64
    ) / 6.0
    imm_abs = np.zeros_like(vol_norm, dtype=np.float64)
    gx_arr = np.zeros_like(vol_norm, dtype=np.float64)
    gy_arr = np.zeros_like(vol_norm, dtype=np.float64)
    gmag_arr = np.zeros_like(vol_norm, dtype=np.float64)
    for z in range(nz):
        sl = vol_norm[:, :, z]
        imm_abs[:, :, z] = np.abs(ndimage.convolve(sl, immerkaer_kernel, mode="reflect"))
        gx = ndimage.sobel(sl, axis=0, mode="reflect") / 8.0
        gy = ndimage.sobel(sl, axis=1, mode="reflect") / 8.0
        gx_arr[:, :, z] = gx
        gy_arr[:, :, z] = gy
        gmag_arr[:, :, z] = np.hypot(gx, gy)

    fg_gmag = gmag_arr[eval_sl]
    gibbs_edge_thr = float(np.percentile(fg_gmag, float(profile["checks"]["local_gibbs"]["edge_percentile"]))) if fg_gmag.size > 0 else 0.0

    # 4D repeat-difference noise: pair repeated volumes within the same lowest-b,
    # shortest-echo shell so diffusion attenuation or T2* decay is never mistaken for thermal noise.
    repeat_diff_noise_global: float | None = None
    if data_sl.ndim == 4 and n_vols >= 2:
        pair_cands = list(range(n_vols))
        if series.bvals is not None and len(series.bvals) == n_vols:
            pair_cands = [t for t in pair_cands if series.bvals[t] <= 50.0]
        if series.echo_times_ms is not None and len(series.echo_times_ms) == n_vols:
            c_tes = [round(float(series.echo_times_ms[t]), 4) for t in pair_cands if math.isfinite(series.echo_times_ms[t])]
            if c_tes:
                min_te = min(c_tes)
                pair_cands = [t for t in pair_cands if round(float(series.echo_times_ms[t]), 4) == min_te]
        elif series.echo_group_ids is not None and len(series.echo_group_ids) == n_vols:
            c_egs = [series.echo_group_ids[t] for t in pair_cands]
            if c_egs:
                min_eg = min(c_egs)
                pair_cands = [t for t in pair_cands if series.echo_group_ids[t] == min_eg]
        pair: tuple[int, int] | None = (pair_cands[0], pair_cands[1]) if len(pair_cands) >= 2 else None
        if pair is not None:
            v0 = data_sl[:, :, :, pair[0]] / scan_scale
            v1 = data_sl[:, :, :, pair[1]] / scan_scale
            diff = (v0 - v1)[eval_sl] / math.sqrt(2.0)
            diff = diff[np.isfinite(diff)]
            if diff.size >= 16:
                _, repeat_diff_noise_global = _robust_med_sigma(diff, floor=1e-9)

    checks_out: list[dict[str, Any]] = []
    maps_sl: dict[str, np.ndarray] = {}
    tile_records: dict[int, dict[str, Any]] = {
        t.tile_id: {
            "tile_id": t.tile_id,
            "gx": t.grid_idx[0],
            "gy": t.grid_idx[1],
            "gz": t.grid_idx[2],
            "rel_bin": f"{t.rel_bin[0]},{t.rel_bin[1]},{t.rel_bin[2]}",
            "cx_vox": round(t.center_vox_native[0], 2),
            "cy_vox": round(t.center_vox_native[1], 2),
            "cz_vox": round(t.center_vox_native[2], 2),
            "cx_mm": round(t.center_mm_ras[0], 2) if t.center_mm_ras is not None else None,
            "cy_mm": round(t.center_mm_ras[1], 2) if t.center_mm_ras is not None else None,
            "cz_mm": round(t.center_mm_ras[2], 2) if t.center_mm_ras is not None else None,
            "fg_fraction": round(t.fg_fraction, 4),
        }
        for t in tiles
    }

    # =========================================================================
    # 1. Localised (and baseline-calibrated global) noise elevation & SNR
    # =========================================================================
    non_mag_comp = series.non_magnitude_component
    cfg_noise = profile["checks"]["local_noise"]
    tile_sigma: dict[int, float] = {}
    tile_snr: dict[int, float] = {}
    tile_noise_log: dict[int, float] = {}
    tile_log_noise_proxy: dict[int, float] = {}
    if cfg_noise["enabled"] and non_mag_comp is not None:
        checks_out.append(
            {
                "id": "local_noise",
                "status": "unavailable",
                "severity": cfg_noise["severity"],
                "message": f"Input series is non-magnitude ({non_mag_comp}); magnitude-domain local_noise check is unavailable.",
                "value": None,
                "extra": {"mode_used": "unavailable", "component": non_mag_comp},
                "findings": [],
            }
        )
    elif cfg_noise["enabled"] and n_tiles > 0:
        use_base = _use_baseline(cfg_noise["mode"], baseline)
        edge_pct = float(cfg_noise["edge_exclude_percentile"])
        # Exclude an outer physical ~3 mm foreground rim (>= 2 voxels, capped at 8) so
        # high-resolution skull-base/nasopharynx interfaces (e.g. 0.43 mm 2D FLAIR) and
        # scalp/bone partial-volume transitions never bias local thermal noise estimates.
        rim_iters = max(2, min(8, int(round(3.0 / max(min(dx, dy), 0.25)))))
        rim_excl_2 = np.zeros_like(eval_sl, dtype=bool)
        rim_excl_1 = np.zeros_like(eval_sl, dtype=bool)
        for z in range(nz):
            m_z = eval_sl[:, :, z]
            rim_excl_2[:, :, z] = m_z & (~ndimage.binary_erosion(m_z, iterations=rim_iters))
            rim_excl_1[:, :, z] = m_z & (~ndimage.binary_erosion(m_z, iterations=1))

        # On 4D data, measure single-volume noise (median of per-volume tile sigma across
        # up to 3 evenly spaced single volumes in the lowest-b, shortest-echo shell) rather than
        # the N-volume temporal median, so noise proxy is invariant to volume count N!
        if data_sl.ndim == 4:
            cand_vols = list(range(n_vols))
            if series.bvals is not None and len(series.bvals) == n_vols:
                min_b = min(series.bvals)
                cand_vols = [t for t in cand_vols if abs(series.bvals[t] - min_b) <= 50.0]
            if series.echo_times_ms is not None and len(series.echo_times_ms) == n_vols:
                cand_tes = [round(float(series.echo_times_ms[t]), 4) for t in cand_vols if math.isfinite(series.echo_times_ms[t])]
                if cand_tes:
                    min_te = min(cand_tes)
                    te_vols = [t for t in cand_vols if round(float(series.echo_times_ms[t]), 4) == min_te]
                    if te_vols:
                        cand_vols = te_vols
            elif series.echo_group_ids is not None and len(series.echo_group_ids) == n_vols:
                cand_egs = [series.echo_group_ids[t] for t in cand_vols]
                if cand_egs:
                    min_eg = min(cand_egs)
                    eg_vols = [t for t in cand_vols if series.echo_group_ids[t] == min_eg]
                    if eg_vols:
                        cand_vols = eg_vols
            if not cand_vols:
                cand_vols = [0]
            if len(cand_vols) <= 3:
                noise_vol_idx = cand_vols
            else:
                noise_vol_idx = [cand_vols[0], cand_vols[len(cand_vols) // 2], cand_vols[-1]]
            imm_stack: list[np.ndarray] = []
            for t_idx in noise_vol_idx:
                vt_norm = np.where(np.isfinite(data_sl[:, :, :, t_idx]), data_sl[:, :, :, t_idx] / scan_scale, 0.0)
                imm_v = np.zeros_like(vol_norm, dtype=np.float64)
                for z in range(nz):
                    imm_v[:, :, z] = np.abs(ndimage.convolve(vt_norm[:, :, z], immerkaer_kernel, mode="reflect"))
                imm_stack.append(imm_v)
            noise_source_desc = f"single_vol_median({noise_vol_idx})"
        else:
            imm_stack = [imm_abs]
            noise_vol_idx = [0]
            noise_source_desc = "vol_0"

        def _trimmed_half_normal_sigma(vals: np.ndarray) -> float:
            # 70%-trimmed mean of |Immerkaer| avoids discrete int16 quantization snapping while
            # retaining a 30% upper breakdown point against anatomical step-edge outliers:
            # E[|Z| | |Z| <= z_0.70] = sqrt(2/pi) * (1 - exp(-z_0.70^2 / 2)) / 0.70 = 0.473667.
            p70 = float(np.percentile(vals, 70.0))
            tr = vals[vals <= p70]
            if tr.size > 0:
                return float(np.mean(tr) / 0.473667)
            return float(np.mean(vals) / 0.7978846)

        def _compute_tile_sigmas(
            rim_mask: np.ndarray,
            *,
            min_interior_frac: float,
            allow_rim_fallback: bool,
        ) -> None:
            for t in tiles:
                x0, x1, y0, y1, z0, z1 = t.sl_bounds
                tvol = (x1 - x0) * (y1 - y0) * (z1 - z0)
                sub_m = eval_sl[x0:x1, y0:y1, z0:z1]
                sub_in = sub_m & (~rim_mask[x0:x1, y0:y1, z0:z1])
                in_n = int(np.count_nonzero(sub_in))
                min_in_req = max(24, int(min_interior_frac * tvol))
                if in_n >= min_in_req:
                    base_m = sub_in
                elif allow_rim_fallback:
                    base_m = sub_in if in_n >= 16 else sub_m
                else:
                    continue
                if np.count_nonzero(base_m) < 8:
                    continue
                sub_gm = gmag_arr[x0:x1, y0:y1, z0:z1]
                thr_t = float(np.percentile(sub_gm[base_m], edge_pct))
                homog = base_m & (sub_gm <= thr_t)
                pick_mask = homog if np.count_nonzero(homog) >= 16 else base_m
                sub_v = vol_norm[x0:x1, y0:y1, z0:z1]
                per_vol_sigs = [_trimmed_half_normal_sigma(imv[x0:x1, y0:y1, z0:z1][pick_mask]) for imv in imm_stack]
                sig = float(np.median(per_vol_sigs))
                med_sig = float(np.median(sub_v[sub_m]))
                tile_sigma[t.tile_id] = sig
                tile_log_noise_proxy[t.tile_id] = math.log(max(sig, 1e-6))
                tile_snr[t.tile_id] = float(med_sig / max(sig, 1e-6))

        # On dense high-resolution volumes (>=200 tiles), prefer interior-dominated tiles
        # (>=50% post-erosion tissue) to exclude half-air scalp/neck boundary tiles; on smaller
        # or coarse volumes keep all interior-eligible tiles so large defects don't inflate MAD.
        if n_tiles >= 200:
            _compute_tile_sigmas(rim_excl_2, min_interior_frac=0.50, allow_rim_fallback=False)
        if len(tile_sigma) < 12:
            tile_sigma.clear()
            tile_log_noise_proxy.clear()
            tile_snr.clear()
            _compute_tile_sigmas(rim_excl_2, min_interior_frac=0.0, allow_rim_fallback=False)
        if len(tile_sigma) < 6:
            tile_sigma.clear()
            tile_log_noise_proxy.clear()
            tile_snr.clear()
            _compute_tile_sigmas(rim_excl_1, min_interior_frac=0.0, allow_rim_fallback=True)

        sig_arr = np.asarray(list(tile_sigma.values()), dtype=np.float64)
        med_sigma = max(float(np.median(sig_arr)) if sig_arr.size > 0 else 1e-6, 1e-6)
        for tid, s in tile_sigma.items():
            lr = math.log(max(s, 1e-6) / med_sigma)
            tile_noise_log[tid] = lr
            tile_records[tid]["noise_proxy"] = round(s, 6)
            tile_records[tid]["log_noise_proxy"] = round(tile_log_noise_proxy[tid], 5)
            tile_records[tid]["local_snr"] = round(tile_snr[tid], 3)
            tile_records[tid]["noise_log_ratio"] = round(lr, 4)

        lr_vals = np.asarray(list(tile_noise_log.values()), dtype=np.float64)
        lr_med, lr_sig = _robust_med_sigma(lr_vals, floor=0.20)

        n_noise_eval = max(len(tile_noise_log), 1)
        warn_z, fail_z = _bonferroni_pair(
            float(cfg_noise["warn_z"]), float(cfg_noise["fail_z"]), n_noise_eval, alpha
        )
        min_lr = float(cfg_noise["min_log_ratio"])
        min_cl = int(cfg_noise["min_cluster_tiles"] if cfg_noise["min_cluster_tiles"] is not None else profile["tiling"]["min_cluster_tiles"])
        # Profile-proportional large-patch gate prevents 15-35% defective patches from masking
        # themselves via MAD inflation, while scaling required cluster size with evaluated tile count
        # (avoiding tiny anatomical clusters on coarse scans or dense high-res human brain scans)
        # and strictly honoring custom warn_z/fail_z.
        large_patch_fail_z = min(fail_z, 0.62 * float(cfg_noise["fail_z"]))
        large_patch_warn_z = min(warn_z, 0.50 * float(cfg_noise["warn_z"]))
        large_patch_min_lr = max(1.75 * min_lr, 1.0) if n_noise_eval >= 400 else 1.75 * min_lr
        large_patch_frac = 0.15 if n_noise_eval >= 400 else 0.045
        large_patch_min_cl = max(min_cl + 2, 5, int(math.ceil(large_patch_frac * n_noise_eval)))

        warn_flagged: list[tuple[TileSpec, float, float]] = []
        fail_flagged: list[tuple[TileSpec, float, float]] = []
        large_patch_fail_flagged: list[tuple[TileSpec, float, float]] = []
        large_patch_warn_flagged: list[tuple[TileSpec, float, float]] = []
        tile_noise_z: dict[int, float] = {}
        baseline_applied = False
        for t in tiles:
            if t.tile_id not in tile_noise_log:
                continue
            ref = _baseline_ref(t, "log_noise_proxy", baseline) if use_base else None
            if ref is not None:
                baseline_applied = True
                ref_med, ref_sig = ref
                delta = tile_log_noise_proxy[t.tile_id] - ref_med
                z = float(delta / ref_sig)
                eff_lr = delta
            else:
                eff_lr = tile_noise_log[t.tile_id]
                z = float((eff_lr - lr_med) / lr_sig)
            tile_noise_z[t.tile_id] = z
            tile_records[t.tile_id]["noise_z"] = round(z, 3)
            if eff_lr >= min_lr and z >= fail_z:
                fail_flagged.append((t, z, eff_lr))
                warn_flagged.append((t, z, eff_lr))
            elif eff_lr >= min_lr * 0.75 and z >= warn_z:
                warn_flagged.append((t, z, eff_lr))
            if ref is None and eff_lr >= large_patch_min_lr:
                if z >= large_patch_fail_z:
                    large_patch_fail_flagged.append((t, z, eff_lr))
                    large_patch_warn_flagged.append((t, z, eff_lr))
                elif z >= large_patch_warn_z:
                    large_patch_warn_flagged.append((t, z, eff_lr))

        fail_clusters = _connected_tile_clusters(fail_flagged, is_2d=is_2d, min_cluster_tiles=min_cl)
        if not fail_clusters and large_patch_fail_flagged:
            fail_clusters = _connected_tile_clusters(
                large_patch_fail_flagged, is_2d=is_2d, min_cluster_tiles=large_patch_min_cl
            )
        warn_clusters = _connected_tile_clusters(warn_flagged, is_2d=is_2d, min_cluster_tiles=min_cl)
        if not warn_clusters and large_patch_warn_flagged:
            warn_clusters = _connected_tile_clusters(
                large_patch_warn_flagged, is_2d=is_2d, min_cluster_tiles=large_patch_min_cl
            )
        noise_threshold_summary = {
            "warn_z": round(warn_z, 3),
            "fail_z": round(fail_z, 3),
            "min_log_ratio": min_lr,
            "large_patch_warn_z": round(large_patch_warn_z, 3),
            "large_patch_fail_z": round(large_patch_fail_z, 3),
            "large_patch_min_log_ratio": round(large_patch_min_lr, 3),
            "large_patch_min_tiles": large_patch_min_cl,
        }
        maps_sl["local_noise_log_ratio"] = _paint_tile_map(vol_sl.shape, tiles, tile_noise_log)
        maps_sl["local_snr"] = _paint_tile_map(vol_sl.shape, tiles, tile_snr)

        air_summary: dict[str, Any] = {
            "has_air_background": has_air,
            "reference_volume": ref_vol_desc,
            "noise_volume_source": noise_source_desc,
            "mode_used": "baseline" if baseline_applied else ("unavailable" if cfg_noise["mode"] == "baseline" else "intra"),
        }
        if has_air:
            air_vol = (
                np.where(np.isfinite(data_sl[:, :, :, noise_vol_idx[0]]), data_sl[:, :, :, noise_vol_idx[0]] / scan_scale, 0.0)
                if data_sl.ndim == 4
                else vol_norm
            )
            bg_nz = bg_sl & np.isfinite(air_vol) & (air_vol != 0.0)
            bg_vals = air_vol[bg_nz] if int(np.count_nonzero(bg_nz)) >= 32 else air_vol[bg_sl]
            air_sigma = float(np.std(bg_vals) / math.sqrt((4.0 - math.pi) / 2.0))
            air_summary["air_sigma_rayleigh"] = round(air_sigma, 6)
            air_summary["global_air_snr"] = round(float(np.median(air_vol[fg_sl]) / max(air_sigma, 1e-6)), 3)
        if repeat_diff_noise_global is not None:
            air_summary["repeat_diff_sigma"] = round(repeat_diff_noise_global, 6)

        if cfg_noise["mode"] == "baseline" and not baseline_applied:
            checks_out.append(
                {
                    "id": "local_noise",
                    "status": "unavailable",
                    "severity": cfg_noise["severity"],
                    "message": "Explicit baseline mode requested for local_noise, but no valid calibrated baseline reference or eligible tiles were available.",
                    "value": None,
                    "threshold": noise_threshold_summary,
                    "extra": air_summary,
                    "findings": [],
                }
            )
        elif not tile_sigma:
            checks_out.append(
                {
                    "id": "local_noise",
                    "status": "unavailable",
                    "severity": cfg_noise["severity"],
                    "message": "No tiles had sufficient foreground voxels (>= 8) for local noise estimation.",
                    "value": None,
                    "extra": air_summary,
                    "findings": [],
                }
            )
        else:
            if fail_clusters:
                status = _status_for_severity(cfg_noise["severity"], "fail")
                clusters = fail_clusters
            elif warn_clusters:
                status = _status_for_severity(cfg_noise["severity"], "warn")
                clusters = warn_clusters
            else:
                status = "pass"
                clusters = []
            peak_z = max((c["peak_z"] for c in clusters), default=round(max(tile_noise_z.values(), default=0.0), 3))
            med_snr = float(np.median(list(tile_snr.values())))
            checks_out.append(
                {
                    "id": "local_noise",
                    "status": status,
                    "severity": cfg_noise["severity"],
                    "message": (
                        f"Localised noise is uniform across {len(tile_sigma)} tiles (median SNR={med_snr:.1f})."
                        if not clusters
                        else f"Detected {len(clusters)} localised noise elevation cluster(s) (peak z={peak_z:.2f})."
                    ),
                    "value": round(float(peak_z), 3),
                    "threshold": noise_threshold_summary,
                    "extra": air_summary,
                    "findings": clusters,
                }
            )
    elif cfg_noise["enabled"]:
        checks_out.append(
            {
                "id": "local_noise",
                "status": "unavailable",
                "severity": cfg_noise["severity"],
                "message": (
                    "Explicit baseline mode requested for local_noise, but no eligible foreground tiles were found."
                    if cfg_noise["mode"] == "baseline"
                    else "No eligible foreground tiles were found for local noise estimation."
                ),
                "value": None,
                "extra": {"mode_used": "unavailable"},
                "findings": [],
            }
        )
    else:
        checks_out.append(
            {"id": "local_noise", "status": "skipped", "severity": cfg_noise["severity"], "message": "Disabled.", "value": None, "findings": []}
        )

    # =========================================================================
    # 2. Localised (and baseline-calibrated global) blur / sharpness / PE motion
    # =========================================================================
    cfg_blur = profile["checks"]["local_blur"]
    tile_tenengrad: dict[int, float] = {}
    tile_edge_width: dict[int, float] = {}
    tile_hfer: dict[int, float] = {}
    tile_pe_aniso: dict[int, float] = {}
    if cfg_blur["enabled"] and non_mag_comp is not None:
        checks_out.append(
            {
                "id": "local_blur",
                "status": "unavailable",
                "severity": cfg_blur["severity"],
                "message": f"Input series is non-magnitude ({non_mag_comp}); magnitude-domain local_blur check is unavailable.",
                "value": None,
                "extra": {"mode_used": "unavailable", "component": non_mag_comp},
                "findings": [],
            }
        )
    elif cfg_blur["enabled"] and n_tiles > 0:
        use_base = _use_baseline(cfg_blur["mode"], baseline)
        min_edge_frac = float(cfg_blur["min_edge_fraction"])
        pe_ax = series.pe_axis

        # Two-scale Parseval sharpness ratio: sum(|grad(G_0.4 * I)|^2) / sum(|grad(G_1.2 * I)|^2)
        # masked to eval_hull_sl so excluded ROIs and distant air never leak into tile sums.
        sl_fine_arr = np.zeros_like(vol_norm, dtype=np.float64)
        gmag_fine = np.zeros_like(vol_norm, dtype=np.float64)
        gmag_coarse = np.zeros_like(vol_norm, dtype=np.float64)
        gxf_arr = np.zeros_like(vol_norm, dtype=np.float64)
        gyf_arr = np.zeros_like(vol_norm, dtype=np.float64)
        gxc_arr = np.zeros_like(vol_norm, dtype=np.float64)
        gyc_arr = np.zeros_like(vol_norm, dtype=np.float64)
        gmag_macro = np.zeros_like(vol_norm, dtype=np.float64)
        for z in range(nz):
            # Fine (sigma=0.4) vs coarse (sigma=1.2) keeps scale ratio tight so thin gyri/sulci
            # do not cancel in the coarse denominator while strictly decreasing with blur sigma -> inf.
            sl_f = ndimage.gaussian_filter(vol_norm[:, :, z], sigma=0.4, mode="reflect")
            sl_fine_arr[:, :, z] = sl_f
            gxf = ndimage.sobel(sl_f, axis=0, mode="reflect") / 8.0
            gyf = ndimage.sobel(sl_f, axis=1, mode="reflect") / 8.0
            gxf_arr[:, :, z] = gxf
            gyf_arr[:, :, z] = gyf
            gmag_fine[:, :, z] = np.hypot(gxf, gyf)

            sl_c = ndimage.gaussian_filter(vol_norm[:, :, z], sigma=1.2, mode="reflect")
            gxc = ndimage.sobel(sl_c, axis=0, mode="reflect") / 8.0
            gyc = ndimage.sobel(sl_c, axis=1, mode="reflect") / 8.0
            gxc_arr[:, :, z] = gxc
            gyc_arr[:, :, z] = gyc
            gmag_coarse[:, :, z] = np.hypot(gxc, gyc)

            # Macro-scale gradient (sigma=4.0) survives severe blur (sigma=5-8) so heavily blurred
            # foreground tiles remain eligible rather than dropping out of evaluation.
            sl_m = ndimage.gaussian_filter(vol_norm[:, :, z], sigma=4.0, mode="reflect")
            gxm = ndimage.sobel(sl_m, axis=0, mode="reflect") / 8.0
            gym = ndimage.sobel(sl_m, axis=1, mode="reflect") / 8.0
            gmag_macro[:, :, z] = np.hypot(gxm, gym)

        # Dilate eval_hull_sl by 2 voxels in-plane (minus excluded ROIs / defaced cuts) so
        # outer-skin fine (sigma=0.4) and coarse (sigma=1.2) gradient peaks are captured symmetrically.
        blur_eval_mask = np.zeros_like(eval_hull_sl, dtype=bool)
        for z in range(nz):
            if np.any(eval_hull_sl[:, :, z]):
                blur_eval_mask[:, :, z] = ndimage.binary_dilation(eval_hull_sl[:, :, z], iterations=2)
        blur_eval_mask &= ~excl_sl
        if np.any(auto_zero_cut_sl):
            cut_blur_excl = ndimage.binary_dilation(auto_zero_cut_sl, iterations=3)
            blur_eval_mask &= ~cut_blur_excl
        fg_gc = gmag_coarse[eval_sl]
        coarse_thr = float(np.percentile(fg_gc, 75.0)) if fg_gc.size > 0 else 0.0
        fg_gm = gmag_macro[eval_sl]
        macro_thr = float(np.percentile(fg_gm, 50.0)) if fg_gm.size > 0 else 0.0

        for t in tiles:
            x0, x1, y0, y1, z0, z1 = t.sl_bounds
            sub_m = eval_sl[x0:x1, y0:y1, z0:z1]
            sub_bm = blur_eval_mask[x0:x1, y0:y1, z0:z1]
            sub_gf = gmag_fine[x0:x1, y0:y1, z0:z1]
            sub_gc = gmag_coarse[x0:x1, y0:y1, z0:z1]
            sub_gm = gmag_macro[x0:x1, y0:y1, z0:z1]

            coarse_edges = sub_m & (sub_gc > coarse_thr) & (sub_gc > 1e-4)
            macro_edges = sub_m & (sub_gm > macro_thr) & (sub_gm > 1e-4)
            fg_n = int(np.count_nonzero(sub_m))
            edge_frac_c = float(np.count_nonzero(coarse_edges) / max(fg_n, 1))
            edge_frac_m = float(np.count_nonzero(macro_edges) / max(fg_n, 1))
            edge_frac = max(edge_frac_c, edge_frac_m)
            tile_records[t.tile_id]["edge_fraction"] = round(edge_frac, 4)
            if edge_frac < min_edge_frac or (
                np.count_nonzero(coarse_edges) < 12 and np.count_nonzero(macro_edges) < 12
            ):
                continue
            denom_gc = float(np.sum(sub_gc[sub_bm] ** 2))
            if denom_gc < 1e-10:
                continue

            sharpness = float(np.sum(sub_gf[sub_bm] ** 2) / denom_gc)
            tile_tenengrad[t.tile_id] = sharpness
            tile_records[t.tile_id]["tenengrad"] = round(sharpness, 6)

            z_mid = (z0 + z1) // 2
            # Use smoothed slice AND matching smoothed gradients (gxf_arr, gyf_arr)
            ew = _edge_rise_width_2d(
                sl_fine_arr[x0:x1, y0:y1, z_mid],
                gxf_arr[x0:x1, y0:y1, z_mid],
                gyf_arr[x0:x1, y0:y1, z_mid],
                coarse_edges[:, :, z_mid - z0],
            )
            if np.isfinite(ew):
                tile_edge_width[t.tile_id] = ew
                tile_records[t.tile_id]["edge_width_vox"] = round(ew, 3)

            hfer = _midband_hfer_2d(vol_norm[x0:x1, y0:y1, z_mid])
            if np.isfinite(hfer):
                tile_hfer[t.tile_id] = hfer
                tile_records[t.tile_id]["hfer"] = round(hfer, 4)

            if pe_ax is not None:
                s0 = float(np.sum(gxf_arr[x0:x1, y0:y1, z0:z1][sub_bm] ** 2)) / max(
                    float(np.sum(gxc_arr[x0:x1, y0:y1, z0:z1][sub_bm] ** 2)), 1e-12
                )
                s1 = float(np.sum(gyf_arr[x0:x1, y0:y1, z0:z1][sub_bm] ** 2)) / max(
                    float(np.sum(gyc_arr[x0:x1, y0:y1, z0:z1][sub_bm] ** 2)), 1e-12
                )
                s_pe, s_ro = (s0, s1) if pe_ax == 0 else (s1, s0)
                aniso = float(math.log(max(s_ro, 1e-12) / max(s_pe, 1e-12)))
                tile_pe_aniso[t.tile_id] = aniso
                tile_records[t.tile_id]["pe_ro_anisotropy"] = round(aniso, 4)

        n_elig = len(tile_tenengrad)
        blur_warn_flagged: list[tuple[TileSpec, float, float]] = []
        blur_fail_flagged: list[tuple[TileSpec, float, float]] = []
        aniso_findings: list[dict[str, Any]] = []
        tile_blur_score: dict[int, float] = {}
        baseline_applied = False

        blur_threshold_summary: dict[str, Any] = {}
        if n_elig >= 3:
            log_ten = {tid: math.log(max(val, 1e-12)) for tid, val in tile_tenengrad.items()}
            med_lt, sig_lt = _robust_med_sigma(
                np.asarray(list(log_ten.values()), dtype=np.float64), floor=0.14
            )
            med_ew = max(float(np.median(list(tile_edge_width.values()))) if tile_edge_width else 1.0, 1.0)

            warn_z, fail_z = _bonferroni_pair(
                float(cfg_blur["warn_z"]), float(cfg_blur["fail_z"]), n_elig, alpha
            )
            min_drop = float(cfg_blur["min_tenengrad_log_drop"])
            min_ew_ratio = float(cfg_blur["min_edge_width_ratio"])
            min_cl = int(cfg_blur["min_cluster_tiles"] if cfg_blur["min_cluster_tiles"] is not None else profile["tiling"]["min_cluster_tiles"])
            # Secondary z-gates scale proportionally with profile warn_z/fail_z so raising
            # profile thresholds (including fail_z alone) is strictly respected.
            corroborated_fail_z = min(fail_z, 0.72 * float(cfg_blur["fail_z"]))
            large_drop_fail_z = min(fail_z, 0.65 * float(cfg_blur["fail_z"]))
            large_drop_warn_z = min(warn_z, 0.65 * float(cfg_blur["warn_z"]))
            blur_threshold_summary = {
                "warn_z": round(warn_z, 3),
                "fail_z": round(fail_z, 3),
                "corroborated_fail_z": round(corroborated_fail_z, 3),
                "large_drop_warn_z": round(large_drop_warn_z, 3),
                "large_drop_fail_z": round(large_drop_fail_z, 3),
                "min_tenengrad_log_drop": min_drop,
            }

            for t in tiles:
                if t.tile_id not in log_ten:
                    continue
                ref = _baseline_ref(t, "log_tenengrad", baseline) if use_base else None
                if ref is not None:
                    baseline_applied = True
                    ref_med, ref_sig = ref
                    # Baseline mode: compare directly against reference sharpness (catches GLOBAL blur!)
                    drop = float(ref_med - log_ten[t.tile_id])
                    z = float(drop / ref_sig)
                else:
                    drop = float(med_lt - log_ten[t.tile_id])
                    z = float(drop / sig_lt)
                ew_ratio = float(tile_edge_width.get(t.tile_id, med_ew) / med_ew)
                tile_blur_score[t.tile_id] = drop
                tile_records[t.tile_id]["blur_log_drop"] = round(drop, 4)
                tile_records[t.tile_id]["blur_z"] = round(z, 3)

                if ref is not None:
                    strong_blur = drop >= 0.75 * min_drop and z >= fail_z
                    mild_blur = drop >= 0.60 * min_drop and z >= warn_z
                else:
                    strong_blur = (
                        (drop >= min_drop and z >= fail_z)
                        or (drop >= min_drop and ew_ratio >= min_ew_ratio and z >= corroborated_fail_z)
                        or (drop >= 1.5 * min_drop and z >= large_drop_fail_z)
                    )
                    mild_blur = (drop >= 0.85 * min_drop and z >= warn_z) or (
                        drop >= 1.3 * min_drop and z >= large_drop_warn_z
                    )
                if strong_blur:
                    blur_fail_flagged.append((t, z, drop))
                    blur_warn_flagged.append((t, z, drop))
                elif mild_blur:
                    blur_warn_flagged.append((t, z, drop))

            fail_clusters = _connected_tile_clusters(blur_fail_flagged, is_2d=is_2d, min_cluster_tiles=min_cl)
            warn_clusters = _connected_tile_clusters(blur_warn_flagged, is_2d=is_2d, min_cluster_tiles=min_cl)
            for cl in fail_clusters + warn_clusters:
                snrs = [tile_snr[tid] for tid in cl["tile_ids"] if tid in tile_snr]
                cl["mean_local_snr"] = round(float(np.mean(snrs)), 3) if snrs else None
                cl["kind"] = "local_sharpness_loss"
        else:
            fail_clusters = []
            warn_clusters = []

        # Directional PE motion anisotropy (calibrated against baseline if available)
        aniso_fail = False
        aniso_warn = False
        if tile_pe_aniso:
            aniso_vals = np.asarray(list(tile_pe_aniso.values()), dtype=np.float64)
            med_aniso = float(np.median(aniso_vals))
            ref_a = _baseline_ref(None, "pe_ro_anisotropy", baseline) if use_base else None
            eff_aniso = (med_aniso - ref_a[0]) if ref_a is not None else med_aniso
            if eff_aniso >= float(cfg_blur["pe_anisotropy_fail"]):
                aniso_fail = True
                aniso_findings.append({"kind": "pe_directional_motion_blur", "median_anisotropy": round(med_aniso, 4), "excess_anisotropy": round(eff_aniso, 4)})
            elif eff_aniso >= float(cfg_blur["pe_anisotropy_warn"]):
                aniso_warn = True
                aniso_findings.append({"kind": "pe_directional_motion_blur", "median_anisotropy": round(med_aniso, 4), "excess_anisotropy": round(eff_aniso, 4)})

        # Whole-volume Entropy Focus Criterion (EFC, normalized to [0, 1], scale-invariant):
        # monotonically rises as global head motion smears energy into dark/background voxels.
        global_efc: float | None = None
        fin_efc = np.isfinite(vol_sl)
        if np.any(fin_efc):
            abs_v = np.abs(vol_sl[fin_efc].astype(np.float64))
            n_efc = int(abs_v.size)
            b_max = float(np.sqrt(np.sum(abs_v * abs_v)))
            if n_efc >= 64 and b_max > 1e-12:
                pos = abs_v > 0.0
                if np.any(pos):
                    p_efc = abs_v[pos] / b_max
                    efc_raw = float(-np.sum(p_efc * np.log(p_efc)))
                    efc_denom = math.sqrt(float(n_efc)) * 0.5 * math.log(float(n_efc))
                    if efc_denom > 1e-12:
                        global_efc = float(efc_raw / efc_denom)

        # Air-background motion energy:
        # (a) Axis-free single-axis head-shadow ratio (works WITHOUT a baseline on non-zero air):
        #     compares mean air inside a single-axis head projection against unshadowed corner air.
        # (b) Calibrated air-background P90 & global EFC when a site baseline is supplied.
        air_motion_p90: float | None = None
        log_air_motion_p90: float | None = None
        air_shadow_ratio: float | None = None
        air_shadow_axis: int | None = None
        air_motion_fail = False
        air_motion_warn = False
        if has_air:
            bg_am = bg_sl & np.isfinite(vol_sl) & (vol_sl != 0.0)
            if np.count_nonzero(bg_am) >= 64:
                air_motion_p90 = float(np.percentile(vol_norm[bg_am], 90.0))
                log_air_motion_p90 = float(math.log(max(air_motion_p90, 1e-6)))

                proj_0 = np.any(hull_sl, axis=0)[None, :, :]
                proj_1 = np.any(hull_sl, axis=1)[:, None, :]
                proj_2 = np.any(hull_sl, axis=2)[:, :, None]
                no_shadow = bg_am & (~proj_0) & (~proj_1) & (~proj_2)
                if int(np.count_nonzero(no_shadow)) >= 64:
                    no_sh_mean = float(np.mean(vol_norm[no_shadow]))
                    if no_sh_mean > 1e-9:
                        ax_means: list[tuple[int, float]] = []
                        for ax_i, (p_self, p_o1, p_o2) in enumerate(
                            ((proj_0, proj_1, proj_2), (proj_1, proj_0, proj_2), (proj_2, proj_0, proj_1))
                        ):
                            only_ax = bg_am & p_self & (~p_o1) & (~p_o2)
                            if int(np.count_nonzero(only_ax)) >= 64:
                                ax_means.append((ax_i, float(np.mean(vol_norm[only_ax]))))
                        if ax_means:
                            best_ax, best_m = max(ax_means, key=lambda kv: kv[1])
                            other_ms = [m for ax_i, m in ax_means if ax_i != best_ax]
                            # Normalize by max(unshadowed corner air, quietest perpendicular shadow)
                            # so smooth static radial/receive-sensitivity fields that elevate all 3
                            # head-adjacent shadows equally cannot masquerade as directional PE motion.
                            ref_air = max(no_sh_mean, min(other_ms)) if other_ms else no_sh_mean
                            air_shadow_ratio = float(best_m / max(ref_air, 1e-9))
                            air_shadow_axis = best_ax
                            as_fail = cfg_blur.get("air_shadow_fail")
                            as_warn = cfg_blur.get("air_shadow_warn")
                            if as_fail is not None and air_shadow_ratio >= float(as_fail):
                                air_motion_fail = True
                                aniso_findings.append(
                                    {
                                        "kind": "air_shadow_motion_artifact",
                                        "air_shadow_ratio": round(air_shadow_ratio, 4),
                                        "axis_sl": air_shadow_axis,
                                        "level": "fail",
                                    }
                                )
                            elif as_warn is not None and air_shadow_ratio >= float(as_warn):
                                air_motion_warn = True
                                aniso_findings.append(
                                    {
                                        "kind": "air_shadow_motion_artifact",
                                        "air_shadow_ratio": round(air_shadow_ratio, 4),
                                        "axis_sl": air_shadow_axis,
                                        "level": "warn",
                                    }
                                )

                ref_am = _baseline_ref(None, "log_air_motion_p90", baseline) if use_base else None
                if ref_am is not None:
                    am_delta = float(log_air_motion_p90 - ref_am[0])
                    am_z = float(am_delta / ref_am[1])
                    if am_delta >= 0.45 and am_z >= float(cfg_blur["fail_z"]):
                        air_motion_fail = True
                        aniso_findings.append(
                            {
                                "kind": "elevated_air_background_signal",
                                "air_motion_p90": round(air_motion_p90, 6),
                                "log_ratio": round(am_delta, 4),
                                "z_score": round(am_z, 3),
                            }
                        )
                    elif am_delta >= 0.30 and am_z >= float(cfg_blur["warn_z"]):
                        air_motion_warn = True
                        aniso_findings.append(
                            {
                                "kind": "elevated_air_background_signal",
                                "air_motion_p90": round(air_motion_p90, 6),
                                "log_ratio": round(am_delta, 4),
                                "z_score": round(am_z, 3),
                            }
                        )

        if global_efc is not None and use_base:
            ref_efc = _baseline_ref(None, "global_efc", baseline)
            if ref_efc is not None:
                efc_delta = float(global_efc - ref_efc[0])
                efc_z = float(efc_delta / ref_efc[1])
                if efc_delta >= 0.04 and efc_z >= float(cfg_blur["fail_z"]):
                    air_motion_fail = True
                    aniso_findings.append(
                        {
                            "kind": "elevated_global_efc",
                            "global_efc": round(global_efc, 5),
                            "delta_efc": round(efc_delta, 5),
                            "z_score": round(efc_z, 3),
                        }
                    )
                elif efc_delta >= 0.025 and efc_z >= float(cfg_blur["warn_z"]):
                    air_motion_warn = True
                    aniso_findings.append(
                        {
                            "kind": "elevated_global_efc",
                            "global_efc": round(global_efc, 5),
                            "delta_efc": round(efc_delta, 5),
                            "z_score": round(efc_z, 3),
                        }
                    )

        maps_sl["local_blur_drop"] = _paint_tile_map(vol_sl.shape, tiles, tile_blur_score)

        if cfg_blur["mode"] == "baseline" and not baseline_applied:
            checks_out.append(
                {
                    "id": "local_blur",
                    "status": "unavailable",
                    "severity": cfg_blur["severity"],
                    "message": "Explicit baseline mode requested for local_blur, but no valid calibrated baseline reference was supplied.",
                    "value": None,
                    "extra": {
                        "eligible_edge_tiles": n_elig,
                        "mode_used": "unavailable",
                        "median_pe_anisotropy": round(float(np.median(list(tile_pe_aniso.values()))), 4) if tile_pe_aniso else None,
                        "air_motion_p90": round(air_motion_p90, 6) if air_motion_p90 is not None else None,
                        "log_air_motion_p90": round(log_air_motion_p90, 5) if log_air_motion_p90 is not None else None,
                        "air_shadow_motion_ratio": round(air_shadow_ratio, 4) if air_shadow_ratio is not None else None,
                        "global_efc": round(global_efc, 5) if global_efc is not None else None,
                    },
                    "findings": [],
                }
            )
        else:
            if fail_clusters or aniso_fail or air_motion_fail:
                status = _status_for_severity(cfg_blur["severity"], "fail")
                findings = fail_clusters + aniso_findings
            elif warn_clusters or aniso_warn or air_motion_warn:
                status = _status_for_severity(cfg_blur["severity"], "warn")
                findings = warn_clusters + aniso_findings
            else:
                status = "pass"
                findings = []

            checks_out.append(
                {
                    "id": "local_blur",
                    "status": status,
                    "severity": cfg_blur["severity"],
                    "message": (
                        f"No localised sharpness loss or PE-directional blur detected ({n_elig} edge-bearing tiles evaluated)."
                        if not findings
                        else f"Detected {len(findings)} localised blur/motion finding(s)."
                    ),
                    "value": round(
                        max(
                            (
                                c.get(
                                    "peak_z",
                                    c.get(
                                        "z_score",
                                        c.get("air_shadow_ratio", c.get("median_anisotropy", 0.0)),
                                    ),
                                )
                                for c in findings
                            ),
                            default=0.0,
                        ),
                        3,
                    ),
                    "threshold": blur_threshold_summary,
                    "extra": {
                        "eligible_edge_tiles": n_elig,
                        "mode_used": "baseline" if baseline_applied else "intra",
                        "median_pe_anisotropy": round(float(np.median(list(tile_pe_aniso.values()))), 4) if tile_pe_aniso else None,
                        "air_motion_p90": round(air_motion_p90, 6) if air_motion_p90 is not None else None,
                        "log_air_motion_p90": round(log_air_motion_p90, 5) if log_air_motion_p90 is not None else None,
                        "air_shadow_motion_ratio": round(air_shadow_ratio, 4) if air_shadow_ratio is not None else None,
                        "global_efc": round(global_efc, 5) if global_efc is not None else None,
                    },
                    "findings": findings,
                }
            )
    elif cfg_blur["enabled"]:
        checks_out.append(
            {
                "id": "local_blur",
                "status": "unavailable",
                "severity": cfg_blur["severity"],
                "message": (
                    "Explicit baseline mode requested for local_blur, but no eligible foreground tiles were found."
                    if cfg_blur["mode"] == "baseline"
                    else "No eligible foreground tiles were found for local blur estimation."
                ),
                "value": None,
                "extra": {"mode_used": "unavailable"},
                "findings": [],
            }
        )
    else:
        checks_out.append(
            {"id": "local_blur", "status": "skipped", "severity": cfg_blur["severity"], "message": "Disabled.", "value": None, "findings": []}
        )

    # =========================================================================
    # 3. Localised signal voids, coil-element dropout & B1 shading
    # =========================================================================
    cfg_void = profile["checks"]["local_signal_void"]
    if cfg_void["enabled"] and non_mag_comp is not None:
        checks_out.append(
            {
                "id": "local_signal_void",
                "status": "unavailable",
                "severity": cfg_void["severity"],
                "message": f"Input series is non-magnitude ({non_mag_comp}); magnitude-domain local_signal_void check is unavailable.",
                "value": None,
                "extra": {"mode_used": "unavailable", "component": non_mag_comp},
                "findings": [],
            }
        )
    elif cfg_void["enabled"] and int(np.count_nonzero(eval_sl)) >= 16:
        use_base = _use_baseline(cfg_void["mode"], baseline)
        sig_mm = float(cfg_void["smooth_sigma_mm"])
        sig_vox = (
            max(sig_mm / dx, 1.0),
            max(sig_mm / dy, 1.0),
            0.0 if is_2d else max(sig_mm / dz, 1.0),
        )
        # Evaluate smooth field over foreground tissue + attenuated tissue inside the eroded
        # head hull (~4.5% of equivalent head radius, capped at 4 mm), stripping the outer
        # scalp/bone/subarachnoid-CSF shell and exterior PE-blur halo. Also bridge concave
        # peripheral dropout notches via O(N) Euclidean closing (22 mm) before eroding so
        # deep peripheral voids carved into the head edge are not eroded away.
        fin_sl = np.isfinite(vol_sl)
        bg_void_vals = vol_sl[bg_sl & fin_sl]
        bg_p98 = float(np.percentile(bg_void_vals, 98.0)) if bg_void_vals.size >= 32 else 0.0
        low_tissue_thr = max(0.10 * abs(p50), 1.25 * bg_p98)
        fg_vol_mm3 = float(np.count_nonzero(eval_sl)) * voxel_vol_mm3
        equiv_r_mm = (3.0 * max(fg_vol_mm3, 1.0) / (4.0 * math.pi)) ** (1.0 / 3.0)
        er_mm = min(4.0, 0.045 * equiv_r_mm)
        cl_r_mm = 22.0
        # Track active FOV-truncation faces (e.g. inferior neck exiting the slab with >= 1%
        # body-hull area): keep a 1-voxel mask so closing cannot bridge outside the cut face,
        # and a contact band matching the exact hull-erosion depth (er_it + 1) so open
        # non-foreground anatomical cavities touching the eroded cut face are excluded
        # without creating a 22 mm blind strip.
        if is_2d:
            er_it_cut = max(1, int(round(er_mm / max(min(dx, dy), 0.25))))
        else:
            er_it_cut = max(1, int(round(er_mm / max(min(dx, dy, dz), 0.25))))
        active_cut_faces = np.zeros_like(eval_sl, dtype=bool)
        cut_contact_sl = np.zeros_like(eval_sl, dtype=bool)
        for ax_f, n_f in ((0, nx), (1, ny), (2, nz)):
            if is_2d and ax_f == 2:
                continue
            k_contact = min(max(2, er_it_cut + 1), max(1, n_f // 6))
            sl_lo = [slice(None)] * 3
            sl_lo[ax_f] = 0
            if float(np.mean(eval_hull_sl[tuple(sl_lo)])) >= 0.01:
                active_cut_faces[tuple(sl_lo)] = True
                sl_cut = [slice(None)] * 3
                sl_cut[ax_f] = slice(0, k_contact)
                cut_contact_sl[tuple(sl_cut)] = True
            sl_hi = [slice(None)] * 3
            sl_hi[ax_f] = n_f - 1
            if float(np.mean(eval_hull_sl[tuple(sl_hi)])) >= 0.01:
                active_cut_faces[tuple(sl_hi)] = True
                sl_cut = [slice(None)] * 3
                sl_cut[ax_f] = slice(n_f - k_contact, n_f)
                cut_contact_sl[tuple(sl_cut)] = True
        if is_2d:
            er_it2 = er_it_cut
            hsl_inner = np.zeros_like(eval_hull_sl, dtype=bool)
            hsl_in_cl = np.zeros_like(eval_hull_sl, dtype=bool)
            px_cl = min(int(math.ceil(cl_r_mm / max(dx, 0.25))) + 1, 36)
            py_cl = min(int(math.ceil(cl_r_mm / max(dy, 0.25))) + 1, 36)
            for z in range(nz):
                hz = eval_hull_sl[:, :, z]
                if np.any(hz):
                    hsl_inner[:, :, z] = ndimage.binary_erosion(hz, iterations=er_it2)
                    hz_p = np.pad(hz, ((px_cl, px_cl), (py_cl, py_cl)), mode="constant", constant_values=False)
                    dil_z = ndimage.distance_transform_edt(~hz_p, sampling=(dx, dy)) <= cl_r_mm
                    cl_z = ndimage.distance_transform_edt(dil_z, sampling=(dx, dy)) > (cl_r_mm + 0.5 * er_mm)
                    hsl_in_cl[:, :, z] = cl_z[px_cl : px_cl + nx, py_cl : py_cl + ny]
        else:
            er_it3 = er_it_cut
            hsl_inner = ndimage.binary_erosion(eval_hull_sl, iterations=er_it3)
            if np.any(eval_hull_sl):
                pad_cl = [min(int(math.ceil(cl_r_mm / max(d_ax, 0.25))) + 1, 36) for d_ax in (dx, dy, dz)]
                hsl_p = np.pad(eval_hull_sl, [(p, p) for p in pad_cl], mode="constant", constant_values=False)
                dil_3d = ndimage.distance_transform_edt(~hsl_p, sampling=(dx, dy, dz)) <= cl_r_mm
                cl_3d = ndimage.distance_transform_edt(dil_3d, sampling=(dx, dy, dz)) > (cl_r_mm + 0.5 * er_mm)
                hsl_in_cl = cl_3d[
                    pad_cl[0] : pad_cl[0] + nx,
                    pad_cl[1] : pad_cl[1] + ny,
                    pad_cl[2] : pad_cl[2] + nz,
                ]
            else:
                hsl_in_cl = np.zeros_like(eval_hull_sl, dtype=bool)
        hsl_in_cl &= (~excl_sl) & (~auto_zero_cut_sl) & (~active_cut_faces)
        void_dom = eval_sl | ((hsl_inner | (hsl_in_cl & (~eval_hull_sl))) & fin_sl & (vol_sl > low_tissue_thr))
        if not np.any(void_dom):
            void_dom = eval_hull_sl

        def _compute_rel_field(domain_mask: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
            dom_f_l = domain_mask.astype(np.float64)
            num_f_l = ndimage.gaussian_filter(vol_norm * dom_f_l, sigma=sig_vox, mode="nearest")
            den_f_l = ndimage.gaussian_filter(dom_f_l, sigma=sig_vox, mode="nearest")
            sf_l = np.where(domain_mask & (den_f_l > 1e-6), num_f_l / np.maximum(den_f_l, 1e-6), 0.0)
            rv_l = sf_l[eval_sl & (sf_l > 0)]
            rm_l = max(float(np.median(rv_l)) if rv_l.size > 0 else 1.0, 1e-6)
            rf_l = np.where(domain_mask, sf_l / rm_l, 0.0)
            return sf_l, rf_l

        smooth_field, rel_field = _compute_rel_field(void_dom)

        # Pass-2 attenuated-halo core recovery: recover dead zeroed/near-zero cores inside
        # bridged peripheral void notches (border < 0.58, >= 65%) and deep interior cavities
        # (border < 0.40 >= 70%, or < 0.55 >= 75% with min border < 0.32), while keeping
        # normal CSF/sinus cavities (border ~0.42-0.55, min >= 0.33) and defaced cuts excluded.
        dark_pockets = (hsl_inner | hsl_in_cl) & (~void_dom) & fin_sl & (~excl_sl) & (~auto_zero_cut_sl)
        if np.any(dark_pockets):
            dp_lbl, dp_n = ndimage.label(dark_pockets)
            recovered_any = False
            if dp_n > 0:
                dp_objs = ndimage.find_objects(dp_lbl)
                pad_s = 1
                for cid_d, slc_d in enumerate(dp_objs, start=1):
                    if slc_d is None:
                        continue
                    s0 = slice(max(0, slc_d[0].start - pad_s), min(nx, slc_d[0].stop + pad_s))
                    s1 = slice(max(0, slc_d[1].start - pad_s), min(ny, slc_d[1].stop + pad_s))
                    s2 = slice(max(0, slc_d[2].start - pad_s), min(nz, slc_d[2].stop + pad_s))
                    comp_d = dp_lbl[s0, s1, s2] == cid_d
                    if int(np.count_nonzero(comp_d)) < 8:
                        continue
                    border_d = ndimage.binary_dilation(comp_d, iterations=1) & (~comp_d) & void_dom[s0, s1, s2]
                    n_b = int(np.count_nonzero(border_d))
                    if n_b >= 8:
                        rf_bd = rel_field[s0, s1, s2][border_d]
                        n_outside_hull = int(np.count_nonzero(comp_d & (~eval_hull_sl[s0, s1, s2])))
                        is_bridged_notch = n_outside_hull >= 8 and float(n_outside_hull / max(int(np.count_nonzero(comp_d)), 1)) >= 0.08
                        if is_bridged_notch:
                            ok_rec = float(np.mean(rf_bd < 0.58)) >= 0.65
                        else:
                            ok_rec = (
                                float(np.mean(rf_bd < 0.40)) >= 0.70
                                or (float(np.mean(rf_bd < 0.55)) >= 0.75 and float(np.min(rf_bd)) < 0.32)
                            )
                        if ok_rec:
                            void_dom[s0, s1, s2] |= comp_d
                            recovered_any = True
            if recovered_any:
                smooth_field, rel_field = _compute_rel_field(void_dom)

        maps_sl["local_relative_field"] = rel_field

        rf_fg = rel_field[eval_sl & (rel_field > 0)]
        bias_ratio = float(np.percentile(rf_fg, 95.0) / max(float(np.percentile(rf_fg, 5.0)), 1e-4)) if rf_fg.size >= 16 else 1.0

        # Populate per-tile mean relative field and optional baseline-calibrated void clusters
        tile_rf: dict[int, float] = {}
        base_void_warn: list[tuple[TileSpec, float, float]] = []
        base_void_fail: list[tuple[TileSpec, float, float]] = []
        baseline_applied = False
        vz_warn, vz_fail = _bonferroni_pair(
            float(cfg_void["warn_z"]), float(cfg_void["fail_z"]), max(n_tiles, 1), alpha
        )
        for t in tiles:
            x0, x1, y0, y1, z0, z1 = t.sl_bounds
            sub_h = void_dom[x0:x1, y0:y1, z0:z1]
            if np.any(sub_h):
                rf_m = float(np.mean(rel_field[x0:x1, y0:y1, z0:z1][sub_h]))
                tile_rf[t.tile_id] = rf_m
                tile_records[t.tile_id]["rel_field_mean"] = round(rf_m, 4)
                if use_base:
                    ref = _baseline_ref(t, "rel_field_mean", baseline)
                    if ref is not None:
                        baseline_applied = True
                        zv = float((ref[0] - rf_m) / ref[1])
                        tile_records[t.tile_id]["rel_field_z"] = round(zv, 3)
                        if (ref[0] - rf_m) >= 0.25 and zv >= vz_fail:
                            base_void_fail.append((t, zv, rf_m))
                            base_void_warn.append((t, zv, rf_m))
                        elif (ref[0] - rf_m) >= 0.18 and zv >= vz_warn:
                            base_void_warn.append((t, zv, rf_m))

        min_cl_v = int(cfg_void["min_cluster_tiles"] if cfg_void["min_cluster_tiles"] is not None else profile["tiling"]["min_cluster_tiles"])
        base_fail_cl = _connected_tile_clusters(base_void_fail, is_2d=is_2d, min_cluster_tiles=min_cl_v)
        base_warn_cl = _connected_tile_clusters(base_void_warn, is_2d=is_2d, min_cluster_tiles=min_cl_v)
        for cl in base_fail_cl + base_warn_cl:
            cl["kind"] = "baseline_relative_signal_drop"

        # 2D in-plane erosion when is_2d=True so interior voids on terminal slices stay interior
        if is_2d:
            hull_boundary = np.zeros_like(void_dom, dtype=bool)
            for z in range(nz):
                if np.any(void_dom[:, :, z]):
                    hull_boundary[:, :, z] = void_dom[:, :, z] & (~ndimage.binary_erosion(void_dom[:, :, z], iterations=2))
        else:
            hull_boundary = void_dom & (~ndimage.binary_erosion(void_dom, iterations=2))

        void_fail_mask = void_dom & (rel_field < float(cfg_void["void_ratio_fail"]))
        void_warn_mask = void_dom & (rel_field < float(cfg_void["void_ratio_warn"]))
        fg_vol_mm3 = float(np.count_nonzero(eval_sl)) * voxel_vol_mm3
        # Single monotonic volume gate for both warn and fail (never min_warn > min_fail)
        min_vol_mm3 = max(float(cfg_void["min_void_volume_mm3"]), min(2200.0, 0.003 * fg_vol_mm3))
        min_thick_mm = (min(dx, dy) if is_2d else min(dx, dy, dz)) * 1.15
        periph_shell_min_rf = min(float(cfg_void["void_ratio_fail"]) - 0.025, 0.285)
        periph_shell_mean_rf = min(float(cfg_void["void_ratio_warn"]) - 0.055, 0.345)
        perm = [inplane[0], inplane[1], series.slice_axis]

        def _extract_voids(vmask: np.ndarray, level: str) -> list[dict[str, Any]]:
            labeled, n_comp = ndimage.label(vmask)
            if n_comp == 0:
                return []
            if is_2d:
                edt_v = np.stack(
                    [ndimage.distance_transform_edt(vmask[:, :, z], sampling=(dx, dy)) for z in range(nz)],
                    axis=2,
                )
            else:
                edt_v = ndimage.distance_transform_edt(vmask, sampling=(dx, dy, dz))
            out: list[dict[str, Any]] = []
            objs = ndimage.find_objects(labeled)
            for cid, slc in enumerate(objs, start=1):
                if slc is None:
                    continue
                comp = labeled[slc] == cid
                nvox = int(np.count_nonzero(comp))
                vol_mm3 = nvox * voxel_vol_mm3
                if vol_mm3 < min_vol_mm3:
                    continue
                max_r_mm = float(np.max(edt_v[slc][comp]))
                # Reject 1-voxel-thick surface/blur rinds (e.g. PE-motion edge halos)
                if max_r_mm <= min_thick_mm:
                    continue
                pts_local = np.argwhere(comp)
                offsets = np.asarray([slc[0].start, slc[1].start, slc[2].start], dtype=np.float64)
                pts = pts_local + offsets
                c_sl = pts.mean(axis=0)
                c_nat = [0.0, 0.0, 0.0]
                for sl_ax, nat_ax in enumerate(perm):
                    c_nat[nat_ax] = float(c_sl[sl_ax])
                void_mm = _safe_ras_mm(series.affine, c_nat)
                touches_periph = bool(np.any(comp & hull_boundary[slc]))
                cut_contact_vox = int(np.count_nonzero(comp & cut_contact_sl[slc]))
                touches_cut_face = cut_contact_vox >= max(8, int(0.005 * nvox))
                fg_overlap = int(np.count_nonzero(comp & eval_sl[slc]))
                n_below_fail = int(np.count_nonzero(comp & void_fail_mask[slc]))
                rf_comp = rel_field[slc][comp]
                min_rf_c = float(np.min(rf_comp))
                mean_rf_c = float(np.mean(rf_comp))
                raw_p10_c = float(np.percentile(vol_sl[slc][comp], 10.0)) / max(abs(p50), 1e-6)
                # Exclude open non-foreground anatomical cavities (e.g. inferior neck/airway)
                # touching the eroded cut face while preserving severe signal voids
                # (smooth min < 0.22 or unsmoothed 10th-percentile core < 0.14 * p50).
                if touches_cut_face and fg_overlap < max(1, int(0.05 * nvox)) and min_rf_c >= 0.22 and raw_p10_c >= 0.14:
                    continue
                # Exclude shallow non-foreground outer skull/CSF caps
                # (fg_overlap < 1.5%, min >= periph_shell_min_rf, mean >= periph_shell_mean_rf)
                # unless the component is a dead-core void (raw_p10 < 0.10 and min < void_ratio_fail + 0.015).
                if (
                    touches_periph
                    and fg_overlap < max(1, int(0.015 * nvox))
                    and min_rf_c >= periph_shell_min_rf
                    and mean_rf_c >= periph_shell_mean_rf
                    and (raw_p10_c >= 0.10 or min_rf_c >= float(cfg_void["void_ratio_fail"]) + 0.015)
                ):
                    continue
                out.append(
                    {
                        "kind": "peripheral_coil_dropout" if touches_periph else "focal_signal_void",
                        "level": level,
                        "voxels": nvox,
                        "fg_overlap_frac": round(float(fg_overlap / max(nvox, 1)), 4),
                        "_n_below_fail": n_below_fail,
                        "_raw_p10": raw_p10_c,
                        "volume_mm3": round(vol_mm3, 1),
                        "min_rel_field": round(min_rf_c, 4),
                        "mean_rel_field": round(mean_rf_c, 4),
                        "centroid_vox": [round(float(v), 2) for v in c_nat],
                        "centroid_mm": [round(v, 2) for v in void_mm] if void_mm is not None else None,
                        "slices": sorted({int(z) for z in pts[:, 2]}),
                    }
                )
            out.sort(key=lambda d: -d["volume_mm3"])
            return out

        fail_voids = _extract_voids(void_fail_mask, "fail") + base_fail_cl

        # Enclosed sharp total-void detection (e.g., susceptibility dropout / metal implant /
        # zero-signal pocket with sharp edges where no attenuated transition rim exists).
        # Uses 3D binary_fill_holes plus physical 3D EDT radius >= 11.5 mm and requires low
        # voxel intensity (<= low_tissue_thr) inside the hole; under an external mask, only
        # dark pockets inside the user's mask are considered so deliberate mask exclusions
        # (e.g. a carved ROI hole over bright tissue) are never misclassified as signal voids.
        raw_ext_nat = masks.get("raw_ext_mask")
        if raw_ext_nat is not None:
            raw_ext_sl = _orient_slice_last(raw_ext_nat, series.slice_axis).astype(bool)
            active_in_ext = eval_sl & fin_sl & (vol_sl > low_tissue_thr)
            enclosed_holes = (
                ndimage.binary_fill_holes(active_in_ext)
                & raw_ext_sl
                & fin_sl
                & (vol_sl <= low_tissue_thr)
                & (~excl_sl)
                & (~auto_zero_cut_sl)
            )
        else:
            enclosed_holes = (
                ndimage.binary_fill_holes(eval_sl)
                & (~eval_sl)
                & fin_sl
                & (vol_sl <= low_tissue_thr)
                & (~excl_sl)
                & (~auto_zero_cut_sl)
            )
        if np.any(enclosed_holes):
            min_total_vol_mm3 = max(4000.0, float(cfg_void["min_void_volume_mm3"]), 0.005 * fg_vol_mm3)
            enc_edt = ndimage.distance_transform_edt(enclosed_holes, sampling=(dx, dy, dz))
            enc_lbl, enc_n = ndimage.label(enclosed_holes)
            if enc_n > 0:
                enc_objs = ndimage.find_objects(enc_lbl)
                for cid_e, slc_e in enumerate(enc_objs, start=1):
                    if slc_e is None:
                        continue
                    comp_e = enc_lbl[slc_e] == cid_e
                    nvox_e = int(np.count_nonzero(comp_e))
                    vol_e_mm3 = nvox_e * voxel_vol_mm3
                    if vol_e_mm3 < min_total_vol_mm3:
                        continue
                    max_r_mm = float(np.max(enc_edt[slc_e][comp_e]))
                    if max_r_mm < 11.5:
                        continue
                    # Avoid duplicating a void already flagged by void_fail_mask
                    if float(np.mean(void_fail_mask[slc_e][comp_e])) >= 0.25:
                        continue
                    pts_e = np.argwhere(comp_e) + np.asarray([slc_e[0].start, slc_e[1].start, slc_e[2].start], dtype=np.float64)
                    c_sl_e = pts_e.mean(axis=0)
                    c_nat_e = [0.0, 0.0, 0.0]
                    for sl_ax, nat_ax in enumerate(perm):
                        c_nat_e[nat_ax] = float(c_sl_e[sl_ax])
                    void_mm_e = _safe_ras_mm(series.affine, c_nat_e)
                    fail_voids.append(
                        {
                            "kind": "focal_total_signal_void",
                            "level": "fail",
                            "voxels": nvox_e,
                            "volume_mm3": round(vol_e_mm3, 1),
                            "max_radius_mm": round(max_r_mm, 2),
                            "min_rel_field": 0.0,
                            "mean_rel_field": 0.0,
                            "centroid_vox": [round(float(v), 2) for v in c_nat_e],
                            "centroid_mm": [round(v, 2) for v in void_mm_e] if void_mm_e is not None else None,
                            "slices": sorted({int(z) for z in pts_e[:, 2]}),
                        }
                    )

        warn_voids_raw = _extract_voids(void_warn_mask, "warn")
        # If a large contiguous void (>= 2x min_vol_mm3) drops deeply below void_ratio_fail
        # (min_rel_field < min(void_ratio_fail, 0.305)) over >= 8 voxels, promote it to fail
        # even when its dead zeroed core eroded outside body_hull (monotone deep voids).
        if not fail_voids and warn_voids_raw:
            promoted: list[dict[str, Any]] = []
            remaining_warn: list[dict[str, Any]] = []
            deep_promote_thr = min(float(cfg_void["void_ratio_fail"]), 0.305)
            for wv in warn_voids_raw:
                is_deep_smooth = (
                    int(wv.get("_n_below_fail", 0)) >= 8
                    and float(wv["min_rel_field"]) < deep_promote_thr
                )
                is_dead_core = (
                    float(wv.get("_raw_p10", 1.0)) < 0.10
                    and float(wv["min_rel_field"]) < float(cfg_void["void_ratio_fail"]) + 0.015
                )
                if float(wv["volume_mm3"]) >= 2.0 * min_vol_mm3 and (is_deep_smooth or is_dead_core):
                    wv_fail = dict(wv)
                    wv_fail["level"] = "fail"
                    promoted.append(wv_fail)
                else:
                    remaining_warn.append(wv)
            if promoted:
                fail_voids.extend(promoted)
                warn_voids_raw = []
            else:
                warn_voids_raw = remaining_warn

        for vf_item in fail_voids:
            vf_item.pop("_n_below_fail", None)
            vf_item.pop("_raw_p10", None)
        for vw_item in warn_voids_raw:
            vw_item.pop("_n_below_fail", None)
            vw_item.pop("_raw_p10", None)
        warn_voids = (warn_voids_raw if not fail_voids else []) + (base_warn_cl if not base_fail_cl else [])
        bias_fail = bias_ratio >= float(cfg_void["bias_ratio_fail"])
        bias_warn = bias_ratio >= float(cfg_void["bias_ratio_warn"])

        if cfg_void["mode"] == "baseline" and not baseline_applied:
            checks_out.append(
                {
                    "id": "local_signal_void",
                    "status": "unavailable",
                    "severity": cfg_void["severity"],
                    "message": "Explicit baseline mode requested for local_signal_void, but no valid calibrated baseline reference was supplied.",
                    "value": round(bias_ratio, 3),
                    "threshold": {
                        "void_ratio_warn": cfg_void["void_ratio_warn"],
                        "void_ratio_fail": cfg_void["void_ratio_fail"],
                        "bias_ratio_warn": cfg_void["bias_ratio_warn"],
                        "bias_ratio_fail": cfg_void["bias_ratio_fail"],
                    },
                    "extra": {"mode_used": "unavailable"},
                    "findings": [],
                }
            )
        else:
            if fail_voids or bias_fail:
                status = _status_for_severity(cfg_void["severity"], "fail")
                findings = fail_voids + ([{"kind": "severe_b1_shading", "bias_ratio_p95_p05": round(bias_ratio, 3)}] if bias_fail else [])
            elif warn_voids or bias_warn:
                status = _status_for_severity(cfg_void["severity"], "warn")
                findings = warn_voids + ([{"kind": "elevated_b1_shading", "bias_ratio_p95_p05": round(bias_ratio, 3)}] if bias_warn else [])
            else:
                status = "pass"
                findings = []

            checks_out.append(
                {
                    "id": "local_signal_void",
                    "status": status,
                    "severity": cfg_void["severity"],
                    "message": (
                        f"No localised signal voids or severe shading (B1 P95/P05={bias_ratio:.2f})."
                        if not findings
                        else f"Detected {len(findings)} localised signal void / shading anomaly(ies) (B1 P95/P05={bias_ratio:.2f})."
                    ),
                    "value": round(bias_ratio, 3),
                    "threshold": {
                        "void_ratio_warn": cfg_void["void_ratio_warn"],
                        "void_ratio_fail": cfg_void["void_ratio_fail"],
                        "bias_ratio_warn": cfg_void["bias_ratio_warn"],
                        "bias_ratio_fail": cfg_void["bias_ratio_fail"],
                    },
                    "extra": {"mode_used": "baseline" if baseline_applied else "intra"},
                    "findings": findings,
                }
            )
    elif cfg_void["enabled"]:
        checks_out.append(
            {
                "id": "local_signal_void",
                "status": "unavailable",
                "severity": cfg_void["severity"],
                "message": (
                    "Explicit baseline mode requested for local_signal_void, but no foreground hull was found."
                    if cfg_void["mode"] == "baseline"
                    else "No foreground hull was found for local signal void estimation."
                ),
                "value": None,
                "extra": {"mode_used": "unavailable"},
                "findings": [],
            }
        )
    else:
        checks_out.append(
            {"id": "local_signal_void", "status": "skipped", "severity": cfg_void["severity"], "message": "Disabled.", "value": None, "findings": []}
        )

    # =========================================================================
    # 4. Localised RF spikes & herringbone (scans ALL volumes in 4D!)
    # =========================================================================
    cfg_spike = profile["checks"]["rf_spike"]
    spike_findings: list[dict[str, Any]] = []
    spike_map_sl = np.zeros_like(vol_norm, dtype=np.float64)
    if cfg_spike["enabled"] and nx >= 16 and ny >= 16:
        dc_frac = float(cfg_spike["dc_exclude_frac"])
        med_k = max(3, int(cfg_spike["median_kernel"]) | 1)
        warn_pr = float(cfg_spike["warn_power_ratio"])
        fail_pr = float(cfg_spike["fail_power_ratio"])
        warn_z = float(cfg_spike["warn_z"])
        fail_z = float(cfg_spike["fail_z"])

        win2d = np.outer(np.hanning(nx), np.hanning(ny))
        fft_norm = 1.0 / math.sqrt(float(nx * ny))
        cy, cx = nx // 2, ny // 2
        yy, xx = np.ogrid[:nx, :ny]
        dist_norm = np.hypot((yy - cy) / max(nx / 2.0, 1.0), (xx - cx) / max(ny / 2.0, 1.0))
        # Exclude DC center, axis crosshairs (|ky|<=1 or |kx|<=1), and 1-pixel Nyquist edges
        # where real-valued FFT boundary wrap creates non-artifact peaks on clinical MRI.
        valid_k = (
            (dist_norm >= dc_frac)
            & (np.abs(yy - cy) > 1)
            & (np.abs(xx - cx) > 1)
            & (yy > 0)
            & (yy < nx - 1)
            & (xx > 0)
            & (xx < ny - 1)
        )
        half_plane = valid_k & ((yy > cy) | ((yy == cy) & (xx > cx)))

        # Separable ring-mean background estimator (outer med_k x med_k minus inner 3x3)
        # gives ~80x speedup over 2D median_filter while preventing the spike and its
        # Hann sidelobes from inflating their own local background.
        outer_k = max(5, med_k)
        inner_k = 3
        outer_area = float(outer_k * outer_k)
        inner_area = float(inner_k * inner_k)
        ring_area = outer_area - inner_area
        slice_fg_means = np.asarray([float(np.mean(fg_sl[:, :, z])) for z in range(nz)], dtype=np.float64)
        max_sl_fg = float(np.max(slice_fg_means)) if nz > 0 else 0.0
        min_spike_sl_fg = max(0.02, 0.05 * max_sl_fg)

        def _ring_mean(arr2d: np.ndarray) -> np.ndarray:
            u_out = ndimage.uniform_filter(arr2d, size=outer_k, mode="reflect")
            u_in = ndimage.uniform_filter(arr2d, size=inner_k, mode="reflect")
            return (outer_area * u_out - inner_area * u_in) / ring_area

        def _masked_q75_1d(arr2d: np.ndarray, mask2d: np.ndarray, axis: int) -> np.ndarray:
            """75th percentile along `axis` over masked entries (matches np.nanpercentile within <=1 ULP, ~20x faster)."""
            work = arr2d if axis == 1 else arr2d.T
            mwork = mask2d if axis == 1 else mask2d.T
            n_rows, _ = work.shape
            counts = np.count_nonzero(mwork, axis=1)
            out = np.full(n_rows, np.nan, dtype=np.float64)
            has = counts > 0
            if not np.any(has):
                return out
            filled = np.where(mwork[has], work[has], np.inf)
            sorted_vals = np.sort(filled, axis=1)
            c_has = counts[has]
            pos = 0.75 * (c_has - 1)
            lo = np.floor(pos).astype(np.intp)
            hi = np.ceil(pos).astype(np.intp)
            frac = pos - lo
            rows_idx = np.arange(c_has.size)
            out[has] = sorted_vals[rows_idx, lo] * (1.0 - frac) + sorted_vals[rows_idx, hi] * frac
            return out

        for t in range(n_vols):
            vt_sl = data_sl[:, :, :, t] if data_sl.ndim == 4 else vol_sl
            for z in range(nz):
                if slice_fg_means[z] < min_spike_sl_fg:
                    continue
                sl_raw = vt_sl[:, :, z]
                if not np.all(np.isfinite(sl_raw)):
                    continue
                sl = sl_raw / scan_scale
                sl_zm = (sl - float(np.mean(sl))) * win2d
                fft_c = np.fft.fftshift(np.fft.fft2(sl_zm)) * fft_norm
                power = np.abs(fft_c) ** 2
                rad = outer_k // 2
                # Separable row/col upper-quartile power profiles across valid_k detect rectangular
                # k-space zero-filling / partial-Fourier cropping to single-pixel precision.
                # Erode ONLY cropped axes inward by `rad` so support borders never false-trigger
                # while keeping full, scale-invariant RF spike sensitivity inside acquired k-space.
                row_q75 = _masked_q75_1d(power, valid_k, axis=1)
                col_q75 = _masked_q75_1d(power, valid_k, axis=0)
                r_band = row_q75[max(1, cy - max(2, nx // 6)) : min(nx - 1, cy + max(2, nx // 6) + 1)]
                c_band = col_q75[max(1, cx - max(2, ny // 6)) : min(ny - 1, cx + max(2, ny // 6) + 1)]
                r_ref = float(np.nanmedian(r_band)) if np.any(np.isfinite(r_band)) else 0.0
                c_ref = float(np.nanmedian(c_band)) if np.any(np.isfinite(c_band)) else 0.0
                live_r = (~np.isfinite(row_q75)) | (row_q75 > max(0.04 * r_ref, 1e-24))
                live_c = (~np.isfinite(col_q75)) | (col_q75 > max(0.04 * c_ref, 1e-24))
                supp_2d = np.ones((nx, ny), dtype=bool)
                if r_ref > 0.0 and not np.all(live_r[2:-2]):
                    supp_2d &= ndimage.binary_erosion(live_r, iterations=rad)[:, None]
                if c_ref > 0.0 and not np.all(live_c[2:-2]):
                    supp_2d &= ndimage.binary_erosion(live_c, iterations=rad)[None, :]
                vk_sl = valid_k & supp_2d
                if int(np.count_nonzero(vk_sl)) < 64:
                    vk_sl = valid_k
                hp_sl = half_plane & vk_sl

                # For exponential k-space speckle power P ~ Exp(lambda),
                # ln(2) * exp(E[ln P] + gamma_euler) == median(P), where ln(2)*exp(gamma)=1.23446.
                log_p = np.log(np.maximum(power, 1e-24))
                med_pow = 1.23446 * np.exp(_ring_mean(log_p))
                power_ratio = power / np.maximum(med_pow, 1e-18)

                mag = np.abs(fft_c)
                mag_floor = max(float(np.median(mag[vk_sl])), 1e-12)
                log_mag = np.log1p(mag / mag_floor)
                resid = log_mag - _ring_mean(log_mag)
                med_r, sig_r = _robust_med_sigma(resid[vk_sl], floor=0.15)
                z_map = (resid - med_r) / sig_r

                cand = hp_sl & (power_ratio >= warn_pr) & (z_map >= warn_z)
                if not np.any(cand):
                    continue

                pts = np.argwhere(cand)
                # Secondary 4-quadrant Q75 support-cliff check guards elliptical/non-rectangular shutters
                verified: list[tuple[int, int, float, float]] = []
                for p in pts:
                    r, c = int(p[0]), int(p[1])
                    r0, r1 = max(0, r - rad), min(nx, r + rad + 1)
                    c0, c1 = max(0, c - rad), min(ny, c + rad + 1)
                    patch = power[r0:r1, c0:c1]
                    rr_p, cc_p = np.ogrid[r0:r1, c0:c1]
                    dr = rr_p - r
                    dc = cc_p - c
                    ring_mask = (np.abs(dr) > 1) | (np.abs(dc) > 1)
                    quad_q75s: list[float] = []
                    for qmask in (
                        ring_mask & (dr < 0) & (dc < 0),
                        ring_mask & (dr < 0) & (dc > 0),
                        ring_mask & (dr > 0) & (dc < 0),
                        ring_mask & (dr > 0) & (dc > 0),
                    ):
                        qvals = patch[qmask]
                        if qvals.size >= 4:
                            quad_q75s.append(float(np.percentile(qvals, 75.0)))
                    if not quad_q75s:
                        continue
                    quad_med_est = max(quad_q75s) / 2.5
                    q_pr = float(power[r, c] / max(quad_med_est, 1e-18))
                    if len(quad_q75s) == 4:
                        q_ratio = max(quad_q75s) / max(min(quad_q75s), 1e-18)
                        # Reject shutter cliffs (q_ratio >= 12) and low-frequency anatomical ridges
                        # whose peak fails to clear the brightest adjacent quadrant (q_pr < warn_pr),
                        # while preserving the unbiased power_ratio across zero-fill factors.
                        if q_ratio >= 12.0 or q_pr < warn_pr:
                            continue
                        eff_pr = float(power_ratio[r, c])
                    else:
                        if q_pr < warn_pr:
                            continue
                        eff_pr = min(float(power_ratio[r, c]), q_pr)
                    if eff_pr < warn_pr:
                        continue
                    verified.append((r, c, eff_pr, float(z_map[r, c])))
                if not verified:
                    continue
                # Explicit deterministic tie-breaker by (ky, kx)
                verified.sort(key=lambda item: (-item[2], item[0], item[1]))
                spike_fft = np.zeros_like(fft_c)
                kept_on_slice = 0
                for ky_idx, kx_idx, pr_val, z_val in verified:
                    dk_y = ky_idx - cy
                    dk_x = kx_idx - cx
                    conj_y = cy - dk_y
                    conj_x = cx - dk_x
                    freq_mm = math.hypot(dk_y / (nx * dx), dk_x / (ny * dy))
                    wavelength_mm = (1.0 / freq_mm) if freq_mm > 1e-9 else float("inf")
                    angle_deg = math.degrees(math.atan2(dk_y, dk_x))
                    spike_fft[ky_idx, kx_idx] = fft_c[ky_idx, kx_idx]
                    if 0 <= conj_y < nx and 0 <= conj_x < ny:
                        spike_fft[conj_y, conj_x] = fft_c[conj_y, conj_x]
                    kept_on_slice += 1
                    if kept_on_slice <= 3:
                        finding: dict[str, Any] = {
                            "slice": z,
                            "ky": dk_y,
                            "kx": dk_x,
                            "power_ratio": round(pr_val, 2),
                            "z_score": round(z_val, 3),
                            "wavelength_mm": round(wavelength_mm, 2) if math.isfinite(wavelength_mm) else None,
                            "angle_deg": round(angle_deg, 1),
                            "level": "fail" if (pr_val >= fail_pr and z_val >= fail_z) else "warn",
                        }
                        if data_sl.ndim == 4:
                            finding["volume"] = t
                        spike_findings.append(finding)
                if kept_on_slice > 0:
                    recon = np.abs(np.fft.ifft2(np.fft.ifftshift(spike_fft))) / fft_norm
                    spike_map_sl[:, :, z] = np.maximum(spike_map_sl[:, :, z], recon)

        maps_sl["local_rf_spike_energy"] = spike_map_sl
        spike_findings.sort(
            key=lambda f: (
                0 if f["level"] == "fail" else 1,
                -f["power_ratio"],
                f.get("volume", 0),
                f["slice"],
                f["ky"],
                f["kx"],
            )
        )
        if any(f["level"] == "fail" for f in spike_findings):
            status = _status_for_severity(cfg_spike["severity"], "fail")
        elif spike_findings:
            status = _status_for_severity(cfg_spike["severity"], "warn")
        else:
            status = "pass"
        checks_out.append(
            {
                "id": "rf_spike",
                "status": status,
                "severity": cfg_spike["severity"],
                "message": (
                    f"No RF/k-space spikes detected across {n_vols} volume(s)."
                    if not spike_findings
                    else f"Detected {len(spike_findings)} RF spike(s) on slice(s) {sorted({f['slice'] for f in spike_findings})}."
                ),
                "value": round(max((f["power_ratio"] for f in spike_findings), default=0.0), 2),
                "threshold": {"warn_power_ratio": warn_pr, "fail_power_ratio": fail_pr, "warn_z": warn_z, "fail_z": fail_z},
                "extra": {"evaluated_volumes": n_vols},
                "findings": spike_findings[:50],
            }
        )
    else:
        checks_out.append(
            {"id": "rf_spike", "status": "skipped", "severity": cfg_spike["severity"], "message": "Disabled or slice too small.", "value": None, "findings": []}
        )

    # =========================================================================
    # 5. Zipper / line artifacts (measured strictly in background air, ALL 4D vols)
    # =========================================================================
    cfg_zip = profile["checks"]["zipper_line"]
    zip_findings: list[dict[str, Any]] = []
    if not cfg_zip["enabled"] or nx < 12 or ny < 12:
        checks_out.append(
            {"id": "zipper_line", "status": "skipped", "severity": cfg_zip["severity"], "message": "Disabled or slice too small.", "value": None, "findings": []}
        )
    elif not has_air:
        checks_out.append(
            {
                "id": "zipper_line",
                "status": "skipped",
                "severity": cfg_zip["severity"],
                "message": "Skipped: background air is zeroed or insufficient for background zipper line detection.",
                "value": None,
                "findings": [],
            }
        )
    else:
        warn_z = float(cfg_zip["warn_z"])
        fail_z = float(cfg_zip["fail_z"])
        min_ratio = float(cfg_zip["min_excess_ratio"])
        min_cov = float(cfg_zip["min_line_coverage"])
        min_air_px = max(14, int(0.15 * min(nx, ny)))

        # Build 2D background-air mask per slice after 3x3 opening of hull_sl (augmented with
        # temporal max foreground on 4D series so subject head motion in later volumes never
        # leaks into air), while a 1-pixel bright zipper line in any volume is stripped by opening.
        bg_zip_sl = np.zeros_like(bg_sl, dtype=bool)
        open_struct = np.ones((3, 3), dtype=bool)
        if data_sl.ndim == 4 and n_vols >= 2:
            any_fin_4d = np.any(np.isfinite(data_sl), axis=3)
            max_4d = np.full(data_sl.shape[:3], np.nan, dtype=np.float64)
            if np.any(any_fin_4d):
                with np.errstate(all="ignore"):
                    max_4d[any_fin_4d] = np.nanmax(data_sl[any_fin_4d], axis=1)
            fg_thr_4d = max(0.20 * p95, 0.25 * abs(p50))
            hull_zip_src = hull_sl | (any_fin_4d & (max_4d > fg_thr_4d))
        else:
            hull_zip_src = hull_sl
        for z in range(nz):
            anat_2d = ndimage.binary_opening(hull_zip_src[:, :, z], structure=open_struct)
            bg_zip_sl[:, :, z] = ~ndimage.binary_dilation(anat_2d, iterations=4)
            # Preserve any defaced zero-cut exclusion encoded in bg_sl
            if profile["geometry"].get("defaced", False):
                bg_zip_sl[:, :, z] &= (vol_sl[:, :, z] != 0.0) | bg_sl[:, :, z]

        def _local_nbr_median(prof: np.ndarray, elig: np.ndarray, idx: int) -> float:
            n_len = prof.shape[0]
            nbrs: list[float] = []
            for off in (-5, -4, -3, -2, 2, 3, 4, 5):
                j = idx + off
                if 0 <= j < n_len and elig[j] and np.isfinite(prof[j]):
                    nbrs.append(float(prof[j]))
            return float(np.median(nbrs)) if len(nbrs) >= 2 else float("nan")

        min_zip_amp = 0.04
        for t in range(n_vols):
            vt_sl = data_sl[:, :, :, t] if data_sl.ndim == 4 else vol_sl
            for z in range(nz):
                bg2 = bg_zip_sl[:, :, z]
                if np.count_nonzero(bg2) < 64:
                    continue
                sl_raw = vt_sl[:, :, z]
                if not np.all(np.isfinite(sl_raw)):
                    continue
                sl = sl_raw / scan_scale
                # Exclude connected exact-zero FOV padding / gradwarp / defacing regions (>= 8 px)
                # AND their 3-pixel border so ragged zero-mask edges cannot trigger false zippers,
                # without wiping out air background when isolated int16 Rician noise pixels round to 0.
                zero_px = sl_raw == 0.0
                if np.any(zero_px):
                    z_lbl, z_n = ndimage.label(zero_px)
                    if z_n > 0:
                        counts = np.bincount(z_lbl.ravel())
                        counts[0] = 0
                        zero_pad = counts[z_lbl] >= 8
                    else:
                        zero_pad = np.zeros_like(zero_px, dtype=bool)
                    nz_safe = ~ndimage.binary_dilation(zero_pad, iterations=3) if np.any(zero_pad) else np.ones_like(zero_px, dtype=bool)
                else:
                    nz_safe = np.ones_like(zero_px, dtype=bool)
                col_zero_frac = np.mean(zero_px, axis=0)
                row_zero_frac = np.mean(zero_px, axis=1)

                # Column zippers evaluated ONLY on non-zero interior air pixels; require a
                # consistent single-sign 1-pixel extremum so smooth slopes and alternating
                # border/reslicing noise never masquerade as narrow RF zippers.
                diff_cl = sl[:, 1:-1] - sl[:, :-2]
                diff_cr = sl[:, 1:-1] - sl[:, 2:]
                d2_col = np.abs(0.5 * (diff_cl + diff_cr))
                pos_peak_col = (diff_cl > 0.0) & (diff_cr > 0.0)
                neg_peak_col = (diff_cl < 0.0) & (diff_cr < 0.0)
                bg_col = (
                    bg2[:, 1:-1]
                    & bg2[:, :-2]
                    & bg2[:, 2:]
                    & nz_safe[:, 1:-1]
                    & nz_safe[:, :-2]
                    & nz_safe[:, 2:]
                )
                if np.count_nonzero(bg_col) >= 64:
                    n_col_air = np.sum(bg_col, axis=0)
                    elig_c = (n_col_air >= min_air_px) & (col_zero_frac[1:-1] <= 0.25)
                    if int(np.count_nonzero(elig_c)) >= 7:
                        base_col_px = max(float(np.median(d2_col[bg_col])), 0.002)
                        strong_c = bg_col & (d2_col > (2.5 * base_col_px))
                        col_pos_cov = np.where(elig_c, np.sum(strong_c & pos_peak_col, axis=0) / np.maximum(n_col_air, 1), 0.0)
                        col_neg_cov = np.where(elig_c, np.sum(strong_c & neg_peak_col, axis=0) / np.maximum(n_col_air, 1), 0.0)
                        col_cov = np.maximum(col_pos_cov, col_neg_cov)
                        if bool(np.any(col_cov >= min_cov)):
                            col_prof = np.full(d2_col.shape[1], np.nan, dtype=np.float64)
                            for c_idx in np.flatnonzero(elig_c):
                                col_prof[c_idx] = float(np.median(d2_col[bg_col[:, c_idx], c_idx]))
                            med_c, sig_c = _robust_med_sigma(
                                col_prof[elig_c], floor=max(0.20 * base_col_px, 0.002)
                            )
                            for c_idx in np.flatnonzero(elig_c & (col_cov >= min_cov)):
                                # Exclude 2-pixel image borders where recon/padding edges sit
                                if c_idx < 1 or c_idx >= d2_col.shape[1] - 1:
                                    continue
                                val_c = float(col_prof[c_idx])
                                if val_c < min_zip_amp:
                                    continue
                                ratio = float(val_c / max(med_c, 0.002))
                                loc_med = _local_nbr_median(col_prof, elig_c, int(c_idx))
                                loc_ratio = float(val_c / max(loc_med, 0.005)) if np.isfinite(loc_med) else ratio
                                eff_sig_c = max(sig_c, base_col_px / math.sqrt(max(float(n_col_air[c_idx]), 4.0)))
                                zv = float((val_c - med_c) / eff_sig_c)
                                cov = float(col_cov[c_idx])
                                if ratio >= min_ratio and loc_ratio >= min_ratio and zv >= warn_z:
                                    f_item: dict[str, Any] = {
                                        "slice": z,
                                        "axis": "col",
                                        "index": int(c_idx + 1),
                                        "z_score": round(zv, 3),
                                        "excess_ratio": round(ratio, 3),
                                        "local_ratio": round(loc_ratio, 3),
                                        "line_coverage": round(cov, 3),
                                        "level": "fail" if zv >= fail_z else "warn",
                                    }
                                    if data_sl.ndim == 4:
                                        f_item["volume"] = t
                                    zip_findings.append(f_item)

                # Row zippers evaluated ONLY on non-zero interior air pixels with consistent single-sign extremum
                diff_ru = sl[1:-1, :] - sl[:-2, :]
                diff_rd = sl[1:-1, :] - sl[2:, :]
                d2_row = np.abs(0.5 * (diff_ru + diff_rd))
                pos_peak_row = (diff_ru > 0.0) & (diff_rd > 0.0)
                neg_peak_row = (diff_ru < 0.0) & (diff_rd < 0.0)
                bg_row = (
                    bg2[1:-1, :]
                    & bg2[:-2, :]
                    & bg2[2:, :]
                    & nz_safe[1:-1, :]
                    & nz_safe[:-2, :]
                    & nz_safe[2:, :]
                )
                if np.count_nonzero(bg_row) >= 64:
                    n_row_air = np.sum(bg_row, axis=1)
                    elig_r = (n_row_air >= min_air_px) & (row_zero_frac[1:-1] <= 0.25)
                    if int(np.count_nonzero(elig_r)) >= 7:
                        base_row_px = max(float(np.median(d2_row[bg_row])), 0.002)
                        strong_r = bg_row & (d2_row > (2.5 * base_row_px))
                        row_pos_cov = np.where(elig_r, np.sum(strong_r & pos_peak_row, axis=1) / np.maximum(n_row_air, 1), 0.0)
                        row_neg_cov = np.where(elig_r, np.sum(strong_r & neg_peak_row, axis=1) / np.maximum(n_row_air, 1), 0.0)
                        row_cov = np.maximum(row_pos_cov, row_neg_cov)
                        if bool(np.any(row_cov >= min_cov)):
                            row_prof = np.full(d2_row.shape[0], np.nan, dtype=np.float64)
                            for r_idx in np.flatnonzero(elig_r):
                                row_prof[r_idx] = float(np.median(d2_row[r_idx, bg_row[r_idx, :]]))
                            med_r, sig_r = _robust_med_sigma(
                                row_prof[elig_r], floor=max(0.20 * base_row_px, 0.002)
                            )
                            for r_idx in np.flatnonzero(elig_r & (row_cov >= min_cov)):
                                if r_idx < 1 or r_idx >= d2_row.shape[0] - 1:
                                    continue
                                val_r = float(row_prof[r_idx])
                                if val_r < min_zip_amp:
                                    continue
                                ratio = float(val_r / max(med_r, 0.002))
                                loc_med = _local_nbr_median(row_prof, elig_r, int(r_idx))
                                loc_ratio = float(val_r / max(loc_med, 0.005)) if np.isfinite(loc_med) else ratio
                                eff_sig_r = max(sig_r, base_row_px / math.sqrt(max(float(n_row_air[r_idx]), 4.0)))
                                zv = float((val_r - med_r) / eff_sig_r)
                                cov = float(row_cov[r_idx])
                                if ratio >= min_ratio and loc_ratio >= min_ratio and zv >= warn_z:
                                    f_item = {
                                        "slice": z,
                                        "axis": "row",
                                        "index": int(r_idx + 1),
                                        "z_score": round(zv, 3),
                                        "excess_ratio": round(ratio, 3),
                                        "local_ratio": round(loc_ratio, 3),
                                        "line_coverage": round(cov, 3),
                                        "level": "fail" if zv >= fail_z else "warn",
                                    }
                                    if data_sl.ndim == 4:
                                        f_item["volume"] = t
                                    zip_findings.append(f_item)

        zip_findings.sort(key=lambda f: (-f["z_score"], f["slice"], f["index"]))
        if any(f["level"] == "fail" for f in zip_findings):
            status = _status_for_severity(cfg_zip["severity"], "fail")
        elif zip_findings:
            status = _status_for_severity(cfg_zip["severity"], "warn")
        else:
            status = "pass"
        checks_out.append(
            {
                "id": "zipper_line",
                "status": status,
                "severity": cfg_zip["severity"],
                "message": (
                    f"No background RF zipper or line artifacts detected across {n_vols} volume(s)."
                    if not zip_findings
                    else f"Detected {len(zip_findings)} zipper/line anomaly(ies) on slice(s) {sorted({f['slice'] for f in zip_findings})}."
                ),
                "value": round(max((f["z_score"] for f in zip_findings), default=0.0), 3),
                "threshold": {"warn_z": warn_z, "fail_z": fail_z, "min_excess_ratio": min_ratio},
                "extra": {"evaluated_volumes": n_vols},
                "findings": zip_findings[:25],
            }
        )

    # =========================================================================
    # 6. Localised PE-aware Nyquist ghosting (with RO null control & RO strips)
    # =========================================================================
    cfg_ghost = profile["checks"]["pe_ghosting"]
    ghost_per_slice: list[float | None] = [None] * nz
    bg_mode_ghost = profile["geometry"].get("background", "auto")
    bg_z_counts = np.count_nonzero(bg_sl, axis=(0, 1))
    air_frac_ok = bg_mode_ghost == "air" or masks["air_fraction"] >= float(profile["mask"]["min_air_fraction"])
    if not has_air and air_frac_ok:
        if data_sl.ndim == 4:
            nz_bg_zt = np.count_nonzero((data_sl != 0.0) & bg_sl[:, :, :, None], axis=(0, 1))
            bg_has_transient_air = bool(
                np.any((bg_z_counts[:, None] >= 48) & (nz_bg_zt >= 0.05 * bg_z_counts[:, None]))
            )
        else:
            nz_bg_z = np.count_nonzero((vol_sl != 0.0) & bg_sl, axis=(0, 1))
            bg_has_transient_air = bool(np.any((bg_z_counts >= 48) & (nz_bg_z >= 0.05 * bg_z_counts)))
    else:
        bg_has_transient_air = False
    if not cfg_ghost["enabled"]:
        checks_out.append(
            {"id": "pe_ghosting", "status": "skipped", "severity": cfg_ghost["severity"], "message": "Disabled.", "value": None, "findings": []}
        )
    elif non_mag_comp is not None:
        checks_out.append(
            {
                "id": "pe_ghosting",
                "status": "unavailable",
                "severity": cfg_ghost["severity"],
                "message": f"Input series is non-magnitude ({non_mag_comp}); magnitude-domain pe_ghosting check is unavailable.",
                "value": None,
                "extra": {"component": non_mag_comp},
                "findings": [],
            }
        )
    elif series.pe_axis is None:
        checks_out.append(
            {
                "id": "pe_ghosting",
                "status": "skipped",
                "severity": cfg_ghost["severity"],
                "message": "Skipped: phase_encode_axis is unknown (set geometry.phase_encode_axis or provide DICOM/BIDS metadata).",
                "value": None,
                "findings": [],
            }
        )
    elif not has_air and not bg_has_transient_air:
        if profile["geometry"].get("background") == "air":
            checks_out.append(
                {
                    "id": "pe_ghosting",
                    "status": "unavailable",
                    "severity": cfg_ghost["severity"],
                    "message": "Unavailable: geometry.background='air' requested, but background air is zeroed or insufficient.",
                    "value": None,
                    "findings": [],
                }
            )
        else:
            checks_out.append(
                {
                    "id": "pe_ghosting",
                    "status": "skipped",
                    "severity": cfg_ghost["severity"],
                    "message": "Skipped: background air is zeroed or insufficient for ghost-to-signal measurement.",
                    "value": None,
                    "findings": [],
                }
            )
    else:
        pe_ax = int(series.pe_axis)
        ro_ax = 1 - pe_ax
        n_strips = max(1, int(cfg_ghost["ro_strip_count"]))
        warn_g = float(cfg_ghost["warn_gsr_diff"])
        fail_g = float(cfg_ghost["fail_gsr_diff"])
        strip_warn_g = max(warn_g * 1.5, warn_g + 0.02)
        strip_fail_g = max(fail_g * 1.5, fail_g + 0.03)

        ghost_findings: list[dict[str, Any]] = []
        max_gsr_diff: float | None = None
        evaluated_slices = 0
        evaluated_vol_indices: set[int] = set()
        min_slice_fg_px = max(64, int(0.02 * nx * ny))
        ro_len = nx if ro_ax == 0 else ny
        strip_bounds = np.linspace(0, ro_len, n_strips + 1, dtype=int)
        for z in range(nz):
            m2 = eval_hull_sl[:, :, z]
            if np.count_nonzero(m2) < min_slice_fg_px:
                continue
            ref_fg_mean = float(np.mean(vol_norm[:, :, z][m2]))
            if abs(ref_fg_mean) <= 1e-6:
                continue
            dil = ndimage.binary_dilation(m2, iterations=3)
            bg_z = bg_sl[:, :, z]
            g_pe_geom = np.roll(m2, shift=(nx if pe_ax == 0 else ny) // 2, axis=pe_ax) & (~dil) & bg_z
            g_ro_geom = np.roll(m2, shift=(nx if ro_ax == 0 else ny) // 2, axis=ro_ax) & (~dil) & bg_z
            g_pe_base = g_pe_geom & (~g_ro_geom)
            g_ro_base = g_ro_geom & (~g_pe_geom)
            b_clean_base = bg_z & (~dil) & (~g_pe_geom) & (~g_ro_geom)
            if int(np.count_nonzero(g_pe_base)) < 24 or int(np.count_nonzero(b_clean_base)) < 24:
                continue

            slice_evaluated = False
            slice_best_diff: float | None = None
            for t in range(n_vols):
                sl_raw = data_sl[:, :, z, t] if data_sl.ndim == 4 else vol_sl[:, :, z]
                if not np.all(np.isfinite(sl_raw)):
                    continue
                sl = sl_raw / scan_scale
                fg_mean = float(np.mean(sl[m2]))
                # Skip high-b diffusion-attenuated volumes (where b > 50 s/mm^2 reduces SNR) and
                # effectively blank volumes (< 2% of reference), while keeping dimmer long-echo
                # volumes eligible for Nyquist ghost detection.
                is_high_b = (
                    data_sl.ndim == 4
                    and series.bvals is not None
                    and len(series.bvals) == n_vols
                    and float(series.bvals[t]) > 50.0
                )
                attenuation_floor = 0.25 * abs(ref_fg_mean) if is_high_b else 0.02 * abs(ref_fg_mean)
                if abs(fg_mean) <= max(1e-6, attenuation_floor):
                    continue
                if has_air:
                    nz_mask = sl_raw != 0.0
                    g_pe = g_pe_base & nz_mask
                    g_ro = g_ro_base & nz_mask
                    b_clean = b_clean_base & nz_mask
                else:
                    # Reference air is zeroed: evaluate only slices/volumes where substantial non-zero
                    # signal enters the PE ghost ROI (catches transient ghosts injected onto zeroed air).
                    if float(np.mean(sl_raw[g_pe_base] != 0.0)) < 0.15:
                        continue
                    g_pe = g_pe_base
                    g_ro = g_ro_base
                    b_clean = b_clean_base
                n_g_pe = int(np.count_nonzero(g_pe))
                if n_g_pe < 24 or int(np.count_nonzero(b_clean)) < 24:
                    continue

                slice_evaluated = True
                evaluated_vol_indices.add(t)
                bg_med = float(np.median(sl[b_clean]))
                gsr_pe = float((np.median(sl[g_pe]) - bg_med) / fg_mean)
                gsr_ro = float((np.median(sl[g_ro]) - bg_med) / fg_mean) if int(np.count_nonzero(g_ro)) >= 16 else 0.0
                ro_ctrl = max(0.0, gsr_ro)
                diff = gsr_pe - ro_ctrl
                if slice_best_diff is None or diff > slice_best_diff:
                    slice_best_diff = diff
                if max_gsr_diff is None or diff > max_gsr_diff:
                    max_gsr_diff = diff

                worst_strip_diff = diff
                worst_strip_idx: int | None = None
                min_strip_px = max(64, int(0.15 * n_g_pe))
                for s_idx in range(n_strips):
                    lo, hi = int(strip_bounds[s_idx]), int(strip_bounds[s_idx + 1])
                    if ro_ax == 0:
                        sg = g_pe[lo:hi, :]
                        ssl = sl[lo:hi, :]
                    else:
                        sg = g_pe[:, lo:hi]
                        ssl = sl[:, lo:hi]
                    if int(np.count_nonzero(sg)) >= min_strip_px:
                        s_gsr = float((np.median(ssl[sg]) - bg_med) / fg_mean) - ro_ctrl
                        if s_gsr > worst_strip_diff:
                            worst_strip_diff = s_gsr
                            worst_strip_idx = s_idx

                # A single RO strip escalates only when supported by warn-level whole-slice PE ghosting
                # so a protruding ear/nose/shoulder in one strip cannot fail a clean non-ghosted slice.
                strip_supported = diff >= warn_g
                is_fail = diff >= fail_g or (strip_supported and worst_strip_diff >= strip_fail_g)
                is_warn = diff >= warn_g or (strip_supported and worst_strip_diff >= strip_warn_g)
                if is_warn:
                    g_item: dict[str, Any] = {
                        "slice": z,
                        "gsr_pe": round(gsr_pe, 5),
                        "gsr_ro_null": round(gsr_ro, 5),
                        "gsr_diff": round(diff, 5),
                        "worst_ro_strip": worst_strip_idx,
                        "worst_ro_strip_diff": round(worst_strip_diff, 5),
                        "level": "fail" if is_fail else "warn",
                    }
                    if data_sl.ndim == 4:
                        g_item["volume"] = t
                    ghost_findings.append(g_item)

            if slice_evaluated:
                evaluated_slices += 1
                if slice_best_diff is not None:
                    ghost_per_slice[z] = round(slice_best_diff, 5)

        if evaluated_slices == 0 or (not has_air and not ghost_findings):
            if not has_air and profile["geometry"].get("background") == "air":
                checks_out.append(
                    {
                        "id": "pe_ghosting",
                        "status": "unavailable",
                        "severity": cfg_ghost["severity"],
                        "message": "Unavailable: geometry.background='air' requested, but background air is zeroed or insufficient.",
                        "value": None,
                        "findings": [],
                    }
                )
            else:
                checks_out.append(
                    {
                        "id": "pe_ghosting",
                        "status": "skipped",
                        "severity": cfg_ghost["severity"],
                        "message": (
                            "Skipped: background air is zeroed or insufficient for ghost-to-signal measurement."
                            if not has_air
                            else "Skipped: no slices had sufficient unoccluded ghost and background ROI pixels."
                        ),
                        "value": None,
                        "findings": [],
                    }
                )
        else:
            ghost_findings.sort(
                key=lambda f: (
                    0 if f["level"] == "fail" else 1,
                    -max(f["gsr_diff"], f["worst_ro_strip_diff"]),
                    f.get("volume", 0),
                    f["slice"],
                )
            )
            if any(f["level"] == "fail" for f in ghost_findings):
                status = _status_for_severity(cfg_ghost["severity"], "fail")
            elif ghost_findings:
                status = _status_for_severity(cfg_ghost["severity"], "warn")
            else:
                status = "pass"
            n_eval_vols = len(evaluated_vol_indices)
            eff_max_diff = max_gsr_diff if max_gsr_diff is not None else 0.0
            checks_out.append(
                {
                    "id": "pe_ghosting",
                    "status": status,
                    "severity": cfg_ghost["severity"],
                    "message": (
                        f"PE Nyquist ghosting within tolerance across {evaluated_slices} slice(s) and {n_eval_vols} volume(s) (max GSR_pe - GSR_ro = {eff_max_diff:.4f})."
                        if not ghost_findings
                        else f"Detected PE ghosting on {len({f['slice'] for f in ghost_findings})} slice(s) ({len(ghost_findings)} finding(s), max diff={max((max(f['gsr_diff'], f['worst_ro_strip_diff']) for f in ghost_findings)):.4f})."
                    ),
                    "value": round(max((max(f["gsr_diff"], f["worst_ro_strip_diff"]) for f in ghost_findings), default=eff_max_diff), 5),
                    "threshold": {"warn_gsr_diff": warn_g, "fail_gsr_diff": fail_g},
                    "extra": {"evaluated_slices": evaluated_slices, "evaluated_volumes": n_eval_vols},
                    "findings": ghost_findings[:50],
                }
            )

    # =========================================================================
    # 7. Localised Gibbs ringing (symmetric normal-profile overshoot/undershoot)
    # =========================================================================
    cfg_gibbs = profile["checks"]["local_gibbs"]
    tile_gibbs: dict[int, float] = {}
    if cfg_gibbs["enabled"] and non_mag_comp is not None:
        checks_out.append(
            {
                "id": "local_gibbs",
                "status": "unavailable",
                "severity": cfg_gibbs["severity"],
                "message": f"Input series is non-magnitude ({non_mag_comp}); magnitude-domain local_gibbs check is unavailable.",
                "value": None,
                "extra": {"mode_used": "unavailable", "component": non_mag_comp},
                "findings": [],
            }
        )
    elif cfg_gibbs["enabled"] and n_tiles > 0:
        use_base = _use_baseline(cfg_gibbs["mode"], baseline)

        def _profile_gibbs(prof: np.ndarray, step_h: float) -> float:
            d1 = np.diff(prof)
            if d1.size < 3:
                return 0.0
            tv = float(np.sum(np.abs(d1)))
            net = abs(float(prof[-1] - prof[0]))
            osc_excess = max(0.0, tv - net)
            if float(np.max(d1)) > 0.0 and float(np.min(d1)) < 0.0:
                return float(osc_excess / (2.0 * step_h))
            return 0.0

        gibbs_vox = np.full(vol_norm.shape, np.nan, dtype=np.float64)
        for z in range(nz):
            sl = vol_norm[:, :, z]
            gx = gx_arr[:, :, z]
            gy = gy_arr[:, :, z]
            m2 = eval_sl[:, :, z]
            e_r = m2 & (np.abs(gx) >= gibbs_edge_thr) & (np.abs(gx) > 2.0 * np.abs(gy))
            rs, cs = np.where(e_r)
            for r, c in zip(rs, cs):
                if r < 7 or r >= nx - 7:
                    continue
                step_h = abs(float(sl[r + 1, c] - sl[r - 1, c]))
                if step_h < 0.08:
                    continue
                side_pos = sl[r + 1 : r + 7, c]
                side_neg = sl[r - 1 : r - 7 : -1, c]
                gibbs_vox[r, c, z] = min(_profile_gibbs(side_pos, step_h), _profile_gibbs(side_neg, step_h))

            e_c = m2 & (np.abs(gy) >= gibbs_edge_thr) & (np.abs(gy) > 2.0 * np.abs(gx))
            rs, cs = np.where(e_c)
            for r, c in zip(rs, cs):
                if c < 7 or c >= ny - 7:
                    continue
                step_h = abs(float(sl[r, c + 1] - sl[r, c - 1]))
                if step_h < 0.08:
                    continue
                side_pos = sl[r, c + 1 : c + 7]
                side_neg = sl[r, c - 1 : c - 7 : -1]
                gibbs_vox[r, c, z] = min(_profile_gibbs(side_pos, step_h), _profile_gibbs(side_neg, step_h))

        for t in tiles:
            x0, x1, y0, y1, z0, z1 = t.sl_bounds
            sub = gibbs_vox[x0:x1, y0:y1, z0:z1]
            fin = sub[np.isfinite(sub)]
            if fin.size >= 8:
                val = float(np.median(fin))
                tile_gibbs[t.tile_id] = val
                tile_records[t.tile_id]["gibbs_index"] = round(val, 5)

        if tile_gibbs:
            g_arr = np.asarray(list(tile_gibbs.values()), dtype=np.float64)
            g_med, g_sig = _robust_med_sigma(g_arr, floor=0.02)
            warn_idx = float(cfg_gibbs["warn_index"])
            fail_idx = float(cfg_gibbs["fail_index"])
            warn_zg, fail_zg = _bonferroni_pair(
                float(cfg_gibbs["warn_z"]), float(cfg_gibbs["fail_z"]), len(tile_gibbs), alpha
            )
            min_cl = int(cfg_gibbs["min_cluster_tiles"] if cfg_gibbs["min_cluster_tiles"] is not None else profile["tiling"]["min_cluster_tiles"])

            g_warn: list[tuple[TileSpec, float, float]] = []
            g_fail: list[tuple[TileSpec, float, float]] = []
            baseline_applied = False
            for t in tiles:
                if t.tile_id not in tile_gibbs:
                    continue
                gv = tile_gibbs[t.tile_id]
                ref = _baseline_ref(t, "gibbs_index", baseline) if use_base else None
                if ref is not None:
                    baseline_applied = True
                    zv = float((gv - ref[0]) / ref[1])
                    tile_records[t.tile_id]["gibbs_z"] = round(zv, 3)
                    is_fail = (gv >= fail_idx and zv >= warn_zg) or (gv >= warn_idx and zv >= fail_zg)
                    is_warn = gv >= warn_idx and zv >= warn_zg
                else:
                    zv = float((gv - g_med) / g_sig)
                    tile_records[t.tile_id]["gibbs_z"] = round(zv, 3)
                    # Require both absolute oscillation amplitude AND intra-scan z-elevation
                    # (with extreme absolute safety caps) so uniform anatomical cortical texture
                    # on clean clinical brain scans does not spam Gibbs warnings.
                    is_fail = (gv >= fail_idx and zv >= fail_zg) or gv >= 0.65
                    is_warn = (gv >= warn_idx and zv >= warn_zg) or gv >= 0.50
                if is_fail:
                    g_fail.append((t, max(zv, gv / max(fail_idx, 1e-6)), gv))
                    g_warn.append((t, max(zv, gv / max(warn_idx, 1e-6)), gv))
                elif is_warn:
                    g_warn.append((t, max(zv, gv / max(warn_idx, 1e-6)), gv))

            fail_cl = _connected_tile_clusters(g_fail, is_2d=is_2d, min_cluster_tiles=min_cl)
            warn_cl = _connected_tile_clusters(g_warn, is_2d=is_2d, min_cluster_tiles=min_cl)
            maps_sl["local_gibbs_index"] = _paint_tile_map(vol_sl.shape, tiles, tile_gibbs)
            max_g = float(np.max(g_arr))
            gibbs_thr_summary = {
                "warn_index": warn_idx,
                "fail_index": fail_idx,
                "warn_z": round(warn_zg, 3),
                "fail_z": round(fail_zg, 3),
            }
            if cfg_gibbs["mode"] == "baseline" and not baseline_applied:
                checks_out.append(
                    {
                        "id": "local_gibbs",
                        "status": "unavailable",
                        "severity": cfg_gibbs["severity"],
                        "message": "Explicit baseline mode requested for local_gibbs, but no valid calibrated baseline reference was supplied.",
                        "value": round(max_g, 5),
                        "threshold": gibbs_thr_summary,
                        "extra": {"mode_used": "unavailable"},
                        "findings": [],
                    }
                )
            else:
                if fail_cl:
                    status = _status_for_severity(cfg_gibbs["severity"], "fail")
                    findings = fail_cl
                elif warn_cl:
                    status = _status_for_severity(cfg_gibbs["severity"], "warn")
                    findings = warn_cl
                else:
                    status = "pass"
                    findings = []
                checks_out.append(
                    {
                        "id": "local_gibbs",
                        "status": status,
                        "severity": cfg_gibbs["severity"],
                        "message": (
                            f"No excessive Gibbs ringing detected (max tile index={max_g:.4f})."
                            if not findings
                            else f"Detected {len(findings)} localised Gibbs ringing cluster(s) (max tile index={max_g:.4f})."
                        ),
                        "value": round(max_g, 5),
                        "threshold": gibbs_thr_summary,
                        "extra": {"mode_used": "baseline" if baseline_applied else "intra"},
                        "findings": findings,
                    }
                )
        elif cfg_gibbs["mode"] == "baseline":
            checks_out.append(
                {
                    "id": "local_gibbs",
                    "status": "unavailable",
                    "severity": cfg_gibbs["severity"],
                    "message": "Explicit baseline mode requested for local_gibbs, but no strong axis-aligned edges were found.",
                    "value": None,
                    "extra": {"mode_used": "unavailable"},
                    "findings": [],
                }
            )
        else:
            checks_out.append(
                {"id": "local_gibbs", "status": "skipped", "severity": cfg_gibbs["severity"], "message": "No strong axis-aligned edges found.", "value": None, "findings": []}
            )
    elif cfg_gibbs["enabled"]:
        checks_out.append(
            {
                "id": "local_gibbs",
                "status": "unavailable",
                "severity": cfg_gibbs["severity"],
                "message": (
                    "Explicit baseline mode requested for local_gibbs, but no eligible foreground tiles were found."
                    if cfg_gibbs["mode"] == "baseline"
                    else "No eligible foreground tiles were found for local Gibbs ringing estimation."
                ),
                "value": None,
                "extra": {"mode_used": "unavailable"},
                "findings": [],
            }
        )
    else:
        checks_out.append(
            {"id": "local_gibbs", "status": "skipped", "severity": cfg_gibbs["severity"], "message": "Disabled.", "value": None, "findings": []}
        )

    native_maps = {name: _unorient_slice_last(arr, series.slice_axis) for name, arr in maps_sl.items()}
    native_maps["foreground_mask"] = masks["fg_mask"].astype(np.uint8)
    native_maps["eval_availability_mask"] = masks["eval_mask"].astype(np.uint8)

    tile_rows = [tile_records[tid] for tid in sorted(tile_records.keys())]
    extra_summary = {
        "n_tiles": n_tiles,
        "tiling_mode": "2d_inplane" if is_2d else "3d_volumetric",
        "has_air_background": has_air,
        "air_fraction": round(float(masks["air_fraction"]), 4),
        "reference_volume": ref_vol_desc,
        "ghost_per_slice": ghost_per_slice,
    }
    return checks_out, tile_rows, native_maps, extra_summary
