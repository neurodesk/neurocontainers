"""Deterministic NIfTI + BIDS JSON and DICOM (classic & Enhanced MR) loader."""

from __future__ import annotations

import hashlib
import json
import math
import os
from collections.abc import Sequence as AbcSequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import nibabel as nib
import numpy as np
import pydicom
from pydicom.uid import (
    DeflatedExplicitVRLittleEndian,
    ExplicitVRBigEndian,
    ExplicitVRLittleEndian,
    ImplicitVRLittleEndian,
)

UNCOMPRESSED_TRANSFER_SYNTAXES = {
    str(ImplicitVRLittleEndian),
    str(ExplicitVRLittleEndian),
    str(DeflatedExplicitVRLittleEndian),
    str(ExplicitVRBigEndian),
}

ENHANCED_MR_SOP_CLASS_UID = "1.2.840.10008.5.1.4.1.1.4.1"


class InputLoadError(RuntimeError):
    """Raised when an MRI input cannot be loaded or is unsupported/ambiguous."""


@dataclass(frozen=True)
class FrameRecord:
    """Per-frame physical geometry and provenance preserved before stacking."""

    group_key: tuple[Any, ...]
    source_file: str
    frame_index: int
    instance_number: int | None
    position_mm: tuple[float, float, float] | None
    row_vec: tuple[float, float, float] | None
    col_vec: tuple[float, float, float] | None
    normal: tuple[float, float, float] | None
    projected_pos_mm: float | None
    slice_thickness_mm: float | None
    spacing_between_slices_mm: float | None
    rows: int
    cols: int
    pixel_spacing_mm: tuple[float, float] | None
    pixel_sha256: str
    has_ipp: bool = True
    has_iop: bool = True
    iop_invalid: bool = False
    component: str = "UNKNOWN"
    source_path: str = ""


@dataclass
class LoadedSeries:
    """Canonical in-memory representation in native acquisition coordinates."""

    data: np.ndarray  # float64, shape (X, Y, Z) or (X, Y, Z, T)
    affine: np.ndarray  # (4, 4) float64, mm in RAS
    voxel_sizes_mm: tuple[float, float, float]
    source_format: str  # "nifti" or "dicom"
    source_label: str
    input_sha256: str
    slice_axis: int  # 0, 1, or 2
    pe_axis: int | None  # 0 or 1 in-plane after transposing slice to axis 2
    pe_axis_native: int | None  # 0, 1, or 2 in native array coordinates
    metadata: dict[str, Any] = field(default_factory=dict)
    frames: list[FrameRecord] = field(default_factory=list)
    bvals: list[float] | None = None
    echo_times_ms: list[float] | None = None
    echo_group_ids: list[int | float] | None = None
    slice_thickness_mm: float | None = None
    slice_spacing_mm: float | None = None
    coverage_mm: float | None = None
    grid_regular: bool = True
    warnings: list[str] = field(default_factory=list)
    image_sha256: str = ""
    spatial_affine_singular: bool = False
    spatial_affine_scale_mismatch: bool = False
    non_magnitude_component: str | None = None
    sidecar_sources: list[str] = field(default_factory=list)


def get_reference_volume_3d(series: LoadedSeries) -> tuple[np.ndarray, str]:
    """Compute canonical 3D reference volume in native orientation (never stale on data mutation)."""
    return select_reference_volume_3d(
        series.data, series.bvals, series.echo_times_ms, series.echo_group_ids
    )


def _compute_image_sha256(prefix: str, data: np.ndarray, affine: np.ndarray) -> str:
    """Hash canonical decoded voxel data and affine.

    For 4D arrays, hashes the sorted multiset of per-volume digests so relabelling
    mutable grouping tags (e.g. swapping DICOM AcquisitionNumber) cannot bypass
    duplicate reference detection during baseline calibration.
    """
    h = hashlib.sha256()
    h.update(f"{prefix}:{data.shape}|".encode("ascii"))
    h.update(np.ascontiguousarray(affine, dtype=np.float64).tobytes())
    if data.ndim == 4:
        vol_hashes: list[str] = []
        for t in range(data.shape[3]):
            vh = hashlib.sha256()
            for z in range(data.shape[2]):
                vh.update(np.ascontiguousarray(data[:, :, z, t], dtype=np.float64).tobytes())
            vol_hashes.append(vh.hexdigest())
        for digest in sorted(vol_hashes):
            h.update(digest.encode("ascii"))
            h.update(b"\n")
    else:
        for z in range(data.shape[-1]):
            h.update(np.ascontiguousarray(data[..., z], dtype=np.float64).tobytes())
    return h.hexdigest()


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _safe_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, str) and not val.strip():
        return None
    if isinstance(val, AbcSequence) and not isinstance(val, (str, bytes)):
        if len(val) == 0:
            return None
        val = val[0]
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _safe_int(val: Any, default: int | None = None) -> int | None:
    if val is None or isinstance(val, bool):
        return default
    if isinstance(val, AbcSequence) and not isinstance(val, (str, bytes)):
        if len(val) == 0:
            return default
        val = val[0]
    if isinstance(val, str):
        s = val.strip()
        if not s:
            return default
        try:
            return int(s)
        except ValueError:
            try:
                f = float(s)
                return int(round(f)) if math.isfinite(f) else default
            except ValueError:
                return default
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


def _parse_vec_n(val: Any, n: int) -> tuple[float, ...] | None:
    if val is None or isinstance(val, (str, bytes)) or not isinstance(val, AbcSequence) or len(val) != n:
        return None
    out: list[float] = []
    for v in val:
        fv = _safe_float(v)
        if fv is None:
            return None
        out.append(fv)
    return tuple(out)


def _is_signed_non_magnitude_volume(vol3d: np.ndarray) -> bool:
    """Return True if a 3D volume has substantial negative values (e.g. phase/B0/real/imag)."""
    fin = vol3d[np.isfinite(vol3d)]
    if fin.size < 16:
        return False
    vmin = float(np.min(fin))
    vmax = float(np.max(fin))
    if vmax <= 0.0:
        return vmin < 0.0
    return vmin < -0.10 * vmax


def select_reference_volume_3d(
    data: np.ndarray,
    bvals: list[float] | None = None,
    echo_times_ms: list[float] | None = None,
    echo_group_ids: list[int | float] | None = None,
) -> tuple[np.ndarray, str]:
    """Select a deterministic 3D structural reference volume from 3D or 4D data.

    For 4D DWI with matching b-values, takes the temporal median across the lowest
    b-value shell (e.g. b=0). For multi-echo 4D inputs (by EchoTime or EchoNumbers),
    restricts to the earliest echo so distinct T2* contrasts are not averaged together.
    Also avoids averaging non-negative magnitude volumes with signed phase/B0 volumes.
    """
    if data.ndim == 3:
        return data, "vol_0"
    n_vols = data.shape[3]
    cand_idxs = list(range(n_vols))
    suffix = ""
    if echo_times_ms is not None and len(echo_times_ms) == n_vols:
        te_keys = [round(float(e), 4) for e in echo_times_ms]
        unique_echoes = sorted(set(te_keys))
        if len(unique_echoes) > 1:
            e0 = unique_echoes[0]
            e_idxs = [i for i, k in enumerate(te_keys) if k == e0]
            if e_idxs:
                cand_idxs = e_idxs
                suffix = f"_te{e0:g}ms"
    elif echo_group_ids is not None and len(echo_group_ids) == n_vols:
        unique_eg = sorted(set(echo_group_ids))
        if len(unique_eg) > 1:
            e0 = unique_eg[0]
            e_idxs = [i for i, g in enumerate(echo_group_ids) if g == e0]
            if e_idxs:
                cand_idxs = e_idxs
                suffix = f"_echo{e0}"
    if bvals is not None and len(bvals) == n_vols:
        min_b = min(bvals[i] for i in cand_idxs)
        low_b_idx = [t for t in cand_idxs if abs(bvals[t] - min_b) <= 50.0]
        if len(low_b_idx) == 1:
            t0 = low_b_idx[0]
            return data[:, :, :, t0], f"vol_{t0}_b{int(round(min_b))}{suffix}"
        if len(low_b_idx) > 1:
            sub = data[:, :, :, low_b_idx]
            any_fin = np.any(np.isfinite(sub), axis=3)
            med = np.zeros(sub.shape[:3], dtype=np.float64)
            if np.any(any_fin):
                with np.errstate(all="ignore"):
                    med[any_fin] = np.nanmedian(sub[any_fin], axis=1)
            return np.where(np.isfinite(med), med, 0.0), f"median_b{int(round(min_b))}_n{len(low_b_idx)}{suffix}"
    mag_idxs = [i for i in cand_idxs if not _is_signed_non_magnitude_volume(data[:, :, :, i])]
    if 0 < len(mag_idxs) < len(cand_idxs):
        cand_idxs = mag_idxs
        suffix += "_magnitude"
    if len(cand_idxs) == 1:
        t0 = cand_idxs[0]
        return data[:, :, :, t0], f"vol_{t0}{suffix}"
    sub_all = data[:, :, :, cand_idxs]
    any_fin_all = np.any(np.isfinite(sub_all), axis=3)
    med = np.zeros(sub_all.shape[:3], dtype=np.float64)
    if np.any(any_fin_all):
        with np.errstate(all="ignore"):
            med[any_fin_all] = np.nanmedian(sub_all[any_fin_all], axis=1)
    return np.where(np.isfinite(med), med, 0.0), f"median_all_n{len(cand_idxs)}{suffix}"


def _parse_axis_spec(spec: str) -> int | None:
    s = str(spec).strip().lower()
    if s == "auto":
        return None
    mapping = {"0": 0, "1": 1, "2": 2, "i": 0, "j": 1, "k": 2}
    if s in mapping:
        return mapping[s]
    raise InputLoadError(f"Invalid axis specification: {spec!r}")


def _parse_bids_axis(direction: Any) -> int | None:
    if not isinstance(direction, str):
        return None
    s = direction.strip().lower()
    if not s:
        return None
    return {"i": 0, "j": 1, "k": 2}.get(s[0])


def _canonical_slice_view_axes(slice_axis: int) -> tuple[int, int, int]:
    """Return native axes (inplane_0, inplane_1, slice_axis) preserving order of in-plane axes."""
    inplane = [ax for ax in (0, 1, 2) if ax != slice_axis]
    return (inplane[0], inplane[1], slice_axis)


def _resolve_pe_axis_inplane(
    pe_spec: str,
    pe_native_detected: int | None,
    slice_axis: int,
) -> tuple[int | None, int | None]:
    """Resolve PE axis both in-plane (0 or 1) and native (0, 1, or 2).

    Follows DICOM InPlanePhaseEncodingDirection convention:
    - "col" / "column": phase steps along columns (array axis 0 / row index)
    - "row": phase steps along rows (array axis 1 / column index)
    """
    in0, in1, _ = _canonical_slice_view_axes(slice_axis)
    spec = str(pe_spec).strip().lower()
    if spec == "auto":
        if pe_native_detected is None or pe_native_detected == slice_axis:
            return None, None
        return (0 if pe_native_detected == in0 else 1), pe_native_detected
    if spec in ("col", "column"):
        return 0, in0
    if spec == "row":
        return 1, in1
    native = _parse_axis_spec(spec)
    if native == slice_axis:
        raise InputLoadError(
            f"Configured phase_encode_axis={pe_spec!r} coincides with slice_axis={slice_axis}"
        )
    return (0 if native == in0 else 1), native


_BIDS_NON_SIDECAR_JSONS = frozenset(
    {
        "dataset_description.json",
        "participants.json",
        "scans.json",
        "sessions.json",
        "samples.json",
        "phenotype.json",
    }
)


def _nifti_stem(name: str) -> str | None:
    if name.endswith(".nii.gz"):
        return name[:-7]
    if name.endswith(".nii"):
        return name[:-4]
    return None


def _parse_bids_stem(stem: str) -> tuple[dict[str, str], str] | None:
    """Parse a BIDS filename stem into (entities, suffix), or None if non-BIDS.

    Examples:
    - 'T1w' -> ({}, 'T1w')
    - 'task-flanker_bold' -> ({'task': 'flanker'}, 'bold')
    - 'sub-01_task-flanker_run-1_bold' -> ({'sub': '01', 'task': 'flanker', 'run': '1'}, 'bold')
    """
    if not stem:
        return None
    parts = stem.split("_")
    suffix = parts[-1]
    if not suffix or "-" in suffix:
        return None
    entities: dict[str, str] = {}
    for tok in parts[:-1]:
        if "-" not in tok:
            return None
        key, val = tok.split("-", 1)
        if not key or not val or key in entities:
            return None
        entities[key] = val
    return entities, suffix


_BIDS_BOUNDARY_DIRS = frozenset({"derivatives", "sourcedata", "code"})


def _find_bids_root(start_dir: Path) -> Path | None:
    """Walk upward along the logical directory chain (without resolving symlinks) for dataset_description.json.

    Stops without crossing a BIDS `derivatives`, `sourcedata`, or `code` boundary so derived
    datasets lacking their own `dataset_description.json` never inherit raw acquisition sidecars.
    """
    cur = Path(os.path.abspath(str(start_dir)))
    while True:
        if (cur / "dataset_description.json").is_file():
            return cur
        if cur.name in _BIDS_BOUNDARY_DIRS:
            return None
        parent = cur.parent
        if parent == cur:
            break
        cur = parent
    return None


def _resolve_nifti_sidecars(
    nifti_path: Path, explicit_sidecar: Path | None
) -> tuple[list[Path], Path | None, list[str]]:
    """Discover applicable BIDS JSON sidecar(s), BIDS root (if any), and discovery warnings.

    When `explicit_sidecar` is provided, it is used directly (replacing auto-discovery).
    Otherwise, if the logical path of `nifti_path` lies inside a BIDS dataset (an ancestor
    directory containing `dataset_description.json`, without crossing a `derivatives`/
    `sourcedata`/`code` boundary), all matching inherited sidecars from the BIDS root down
    to `nifti_path.parent` are returned in BIDS inheritance order (root -> leaf), preserving
    DataLad/symlink logical directory structure. Outside a BIDS dataset, only the same-stem
    sibling `<stem>.json` is returned.
    """
    if explicit_sidecar is not None:
        if not explicit_sidecar.is_file():
            raise InputLoadError(f"Sidecar JSON not found: {explicit_sidecar}")
        return [explicit_sidecar], None, []

    stem = _nifti_stem(nifti_path.name)
    if stem is None:
        return [], None, []

    logical_path = Path(os.path.abspath(str(nifti_path)))
    logical_dir = logical_path.parent
    same_stem = logical_dir / f"{stem}.json"

    bids_root = _find_bids_root(logical_dir)
    if bids_root is None:
        return ([same_stem] if same_stem.is_file() else []), None, []

    parsed = _parse_bids_stem(stem)
    if parsed is None:
        return ([same_stem] if same_stem.is_file() else []), bids_root, []
    nifti_entities, nifti_suffix = parsed

    # Build directory chain from BIDS root down to logical_dir (least -> most specific)
    chain: list[Path] = []
    cur = logical_dir
    while True:
        chain.append(cur)
        if cur == bids_root:
            break
        parent = cur.parent
        if parent == cur:
            break
        cur = parent
    chain.reverse()

    discovered: list[Path] = []
    warnings_out: list[str] = []
    seen: set[str] = set()
    for d in chain:
        try:
            entries = sorted(d.iterdir(), key=lambda p: p.name)
        except OSError:
            continue
        level_matches: list[tuple[int, str, Path]] = []
        for cand in entries:
            if not cand.name.endswith(".json") or cand.name in _BIDS_NON_SIDECAR_JSONS:
                continue
            if not cand.is_file():
                continue
            cand_parsed = _parse_bids_stem(cand.name[:-5])
            if cand_parsed is None:
                continue
            cand_entities, cand_suffix = cand_parsed
            if cand_suffix != nifti_suffix:
                continue
            if all(nifti_entities.get(k) == v for k, v in cand_entities.items()):
                level_matches.append((len(cand_entities), cand.name, cand))
        level_matches.sort(key=lambda item: (item[0], item[1]))
        if len(level_matches) > 1:
            rel_dir = d.relative_to(bids_root).as_posix() if d != bids_root else "."
            names = [m[1] for m in level_matches]
            warnings_out.append(
                f"Ambiguous BIDS sidecars in '{rel_dir}' matching {nifti_path.name}: {names}; "
                "BIDS allows at most one applicable sidecar per directory level (merging in deterministic order)."
            )
        for _, _, cand in level_matches:
            key = str(cand)
            if key not in seen:
                seen.add(key)
                discovered.append(cand)

    if same_stem.is_file() and str(same_stem) not in seen:
        discovered.append(same_stem)
    return discovered, bids_root, warnings_out


def _discover_nifti_sidecars(nifti_path: Path, explicit_sidecar: Path | None) -> list[Path]:
    """Discover applicable BIDS JSON sidecar(s) ordered from least to most specific."""
    sidecars, _, _ = _resolve_nifti_sidecars(nifti_path, explicit_sidecar)
    return sidecars


def _discover_nifti_sidecar(nifti_path: Path, explicit_sidecar: Path | None) -> Path | None:
    """Return the most-specific discovered BIDS JSON sidecar, or None."""
    sidecars = _discover_nifti_sidecars(nifti_path, explicit_sidecar)
    return sidecars[-1] if sidecars else None


def _discover_bval_path(nifti_path: Path, explicit_bval: Path | None) -> Path | None:
    if explicit_bval is not None:
        if not explicit_bval.is_file():
            raise InputLoadError(f"bval file not found: {explicit_bval}")
        return explicit_bval
    name = nifti_path.name
    if name.endswith(".nii.gz"):
        c = nifti_path.with_name(name[:-7] + ".bval")
    elif name.endswith(".nii"):
        c = nifti_path.with_suffix(".bval")
    else:
        return None
    return c if c.is_file() else None


def _nifti_spatial_unit_scale_mm(img: Any) -> float:
    """Return multiplier converting NIfTI header spatial units to millimetres."""
    try:
        xyz_unit, _ = img.header.get_xyzt_units()
    except Exception:
        return 1.0
    if xyz_unit == "meter":
        return 1000.0
    if xyz_unit == "micron":
        return 0.001
    return 1.0


def load_nifti(
    path: Path,
    *,
    slice_axis_spec: str = "auto",
    pe_axis_spec: str = "auto",
    sidecar_path: Path | None = None,
    bval_path: Path | None = None,
) -> LoadedSeries:
    """Load a 3D or 4D NIfTI volume in native voxel coordinates (spatial units normalized to mm)."""
    if not path.is_file():
        raise InputLoadError(f"NIfTI file not found: {path}")
    try:
        img = nib.load(str(path))
        if np.issubdtype(img.get_data_dtype(), np.complexfloating):
            raise InputLoadError(
                f"Complex-valued NIfTI data ({img.get_data_dtype()}) in {path.name} is unsupported for magnitude QC; "
                "convert to a real-valued magnitude volume first."
            )
        raw_arr = np.asanyarray(img.dataobj)
        if np.iscomplexobj(raw_arr):
            raise InputLoadError(
                f"Complex-valued NIfTI data in {path.name} is unsupported for magnitude QC; "
                "convert to a real-valued magnitude volume first."
            )
        data = np.asarray(img.get_fdata(dtype=np.float64), dtype=np.float64)
    except InputLoadError:
        raise
    except Exception as exc:
        raise InputLoadError(f"Failed to load NIfTI {path}: {exc}") from exc

    if data.ndim not in (3, 4):
        raise InputLoadError(f"Expected 3D or 4D NIfTI volume, got shape {data.shape}")

    unit_scale = _nifti_spatial_unit_scale_mm(img)
    affine = np.asarray(img.affine, dtype=np.float64).copy()
    if unit_scale != 1.0:
        affine[:3, :] *= unit_scale
    raw_zooms = tuple(float(z) * unit_scale for z in img.header.get_zooms()[:3])
    warnings_list: list[str] = []
    if unit_scale != 1.0:
        warnings_list.append(f"Normalized NIfTI spatial units to mm (scale factor {unit_scale:g}).")

    metadata: dict[str, Any] = {}
    qform, qcode = img.get_qform(coded=True)
    sform, scode = img.get_sform(coded=True)
    metadata["qform_code"] = int(qcode)
    metadata["sform_code"] = int(scode)
    if qcode > 0 and scode > 0:
        q_arr = np.asarray(qform, dtype=np.float64)
        s_arr = np.asarray(sform, dtype=np.float64)
        if np.all(np.isfinite(q_arr)) and np.all(np.isfinite(s_arr)):
            max_diff = float(np.max(np.abs(q_arr - s_arr))) * unit_scale
            if math.isfinite(max_diff):
                metadata["qform_sform_max_diff"] = max_diff
                if max_diff > 1e-2:
                    warnings_list.append(f"NIfTI qform and sform differ by up to {max_diff:.4f} mm")
            else:
                metadata["qform_sform_max_diff"] = None
                warnings_list.append("NIfTI qform/sform difference overflowed to a non-finite value.")
        else:
            metadata["qform_sform_max_diff"] = None
            warnings_list.append("NIfTI qform or sform contains non-finite values.")

    # Validate non-singular spatial affine and positive finite voxel sizes; reconcile pixdim vs coded affine scales
    lin = affine[:3, :3]
    affine_scales = tuple(float(np.linalg.norm(lin[:, i])) for i in range(3)) if np.all(np.isfinite(lin)) else (float("nan"), float("nan"), float("nan"))
    spatial_affine_singular = (
        (not np.all(np.isfinite(affine)))
        or (abs(float(np.linalg.det(lin))) <= 1e-9)
        or (int(np.linalg.matrix_rank(lin)) < 3)
        or any((not math.isfinite(z)) or z <= 0.0 for z in raw_zooms)
        or any((not math.isfinite(s)) or s <= 0.0 for s in affine_scales)
    )
    spatial_affine_scale_mismatch = False
    zooms = raw_zooms
    if (not spatial_affine_singular) and (scode > 0 or qcode > 0):
        rel_diffs = [abs(a_s - z_s) / max(a_s, z_s, 1e-9) for a_s, z_s in zip(affine_scales, raw_zooms)]
        if max(rel_diffs) > 0.02:
            spatial_affine_scale_mismatch = True
            # Govern physical mm measurements by the coded affine column norms so voxel_sizes_mm,
            # coverage_mm, tiling, and exported map NIfTI coordinates agree.
            zooms = affine_scales
            warnings_list.append(
                f"NIfTI pixdim voxel sizes {[round(v, 4) for v in raw_zooms]} mm disagree with coded affine column norms "
                f"{[round(v, 4) for v in affine_scales]} mm; using affine scales and marking geometry irregular."
            )
    grid_regular = (not spatial_affine_singular) and (not spatial_affine_scale_mismatch)
    if spatial_affine_singular:
        warnings_list.append(
            "NIfTI spatial affine is singular, non-finite, or has non-positive voxel sizes; native map export disabled."
        )

    # Load BIDS JSON sidecar(s) if available (root -> leaf BIDS inheritance order)
    sidecars, bids_root, sc_warnings = _resolve_nifti_sidecars(path, sidecar_path)
    warnings_list.extend(sc_warnings)
    sc_data: dict[str, Any] | None = None
    sidecar_sources: list[str] = []
    if sidecars:
        merged_sc: dict[str, Any] = {}
        for sc_file in sidecars:
            try:
                parsed_sc = json.loads(sc_file.read_text(encoding="utf-8"))
            except Exception as exc:
                raise InputLoadError(f"Failed to parse BIDS sidecar {sc_file}: {exc}") from exc
            if not isinstance(parsed_sc, dict):
                raise InputLoadError(
                    f"BIDS sidecar {sc_file} must decode to a JSON object, got {type(parsed_sc).__name__}"
                )
            merged_sc.update(parsed_sc)
            if bids_root is not None:
                try:
                    rel = Path(os.path.abspath(str(sc_file))).relative_to(bids_root).as_posix()
                except ValueError:
                    rel = sc_file.name
            else:
                rel = sc_file.name
            sidecar_sources.append(rel)
        sc_data = merged_sc
        metadata.update(sc_data)
        for bids_key, ms_key in (
            ("RepetitionTime", "RepetitionTimeMs"),
            ("EchoTime", "EchoTimeMs"),
            ("InversionTime", "InversionTimeMs"),
        ):
            fv = _safe_float(sc_data.get(bids_key))
            if fv is not None:
                metadata[ms_key] = fv * 1000.0

    # Project DICOM orientation vectors through the NIfTI affine when present in BIDS sidecar.
    # dcm2niix reorients sagittal/coronal 3D NIfTIs into RAS while sometimes leaving stale dim_info
    # or omitting PhaseEncodingDirection; projecting ImageOrientationPatientDICOM recovers the exact
    # native slice and phase-encoding axes (>0.9999 alignment on cardinal reorientations).
    dcm_slice_axis: int | None = None
    dcm_pe_axis: int | None = None
    iop_sc = metadata.get("ImageOrientationPatientDICOM")
    if isinstance(iop_sc, (list, tuple)) and len(iop_sc) == 6 and not spatial_affine_singular:
        try:
            iop_vals = [float(x) for x in iop_sc]
        except (TypeError, ValueError):
            iop_vals = []
        if len(iop_vals) == 6 and all(math.isfinite(x) for x in iop_vals):
            r_lps = np.asarray(iop_vals[:3], dtype=np.float64)
            c_lps = np.asarray(iop_vals[3:6], dtype=np.float64)
            nr_lps = float(np.linalg.norm(r_lps))
            nc_lps = float(np.linalg.norm(c_lps))
            if nr_lps > 1e-6 and nc_lps > 1e-6:
                lps_to_ras = np.diag([-1.0, -1.0, 1.0])
                r_ras = lps_to_ras @ (r_lps / nr_lps)
                c_ras = lps_to_ras @ (c_lps / nc_lps)
                n_ras = np.cross(r_ras, c_ras)
                nn_ras = float(np.linalg.norm(n_ras))
                if nn_ras > 0.5:
                    n_ras /= nn_ras
                    lin_aff = affine[:3, :3]
                    col_norms = np.linalg.norm(lin_aff, axis=0)
                    if np.all(col_norms > 1e-9):
                        u_axes = lin_aff / col_norms[None, :]
                        n_dots = np.abs(u_axes.T @ n_ras)
                        r_dots = np.abs(u_axes.T @ r_ras)
                        c_dots = np.abs(u_axes.T @ c_ras)
                        sl_cand = int(np.argmax(n_dots))
                        r_cand = int(np.argmax(r_dots))
                        c_cand = int(np.argmax(c_dots))
                        if float(n_dots[sl_cand]) >= 0.90:
                            dcm_slice_axis = sl_cand
                        pe_dcm_dir = str(metadata.get("InPlanePhaseEncodingDirectionDICOM") or "").strip().upper()
                        if pe_dcm_dir.startswith("ROW") and float(r_dots[r_cand]) >= 0.90:
                            dcm_pe_axis = r_cand
                        elif pe_dcm_dir.startswith("COL") and float(c_dots[c_cand]) >= 0.90:
                            dcm_pe_axis = c_cand

    # Resolve slice axis: profile > BIDS SliceEncodingDirection > DICOM IOP projection > NIfTI dim_info > axis 2
    freq_dim, phase_dim, slice_dim = img.header.get_dim_info()
    acq_type = str(metadata.get("MRAcquisitionType") or "").strip().upper()
    slice_axis = _parse_axis_spec(slice_axis_spec)
    slice_axis_source = "profile" if slice_axis is not None else None
    if slice_axis is None:
        slice_axis = _parse_bids_axis(metadata.get("SliceEncodingDirection"))
        if slice_axis is not None:
            slice_axis_source = "bids_sidecar"
    if slice_axis is None and dcm_slice_axis is not None:
        slice_axis = dcm_slice_axis
        slice_axis_source = "dicom_iop"
        if slice_dim is not None and int(slice_dim) != dcm_slice_axis:
            warnings_list.append(
                f"NIfTI dim_info slice_dim ({int(slice_dim)}) conflicts with ImageOrientationPatientDICOM "
                f"projected through the NIfTI affine (axis {dcm_slice_axis}); using DICOM-projected axis {dcm_slice_axis}."
            )
    if slice_axis is None and slice_dim is not None:
        slice_axis = int(slice_dim)
        slice_axis_source = "nifti_dim_info"
    if slice_axis is None:
        slice_axis = 2
        slice_axis_source = "default"
        warnings_list.append(
            "NIfTI slice_axis not declared in dim_info, BIDS sidecar, or profile; defaulting to axis 2."
        )

    # Resolve PE axis: profile > BIDS PhaseEncodingDirection > DICOM IOP+InPlanePE > NIfTI dim_info
    pe_detected = _parse_bids_axis(metadata.get("PhaseEncodingDirection"))
    pe_axis_source = "bids_sidecar" if pe_detected is not None else None
    if pe_detected is None and dcm_pe_axis is not None and dcm_pe_axis != slice_axis:
        pe_detected = dcm_pe_axis
        pe_axis_source = "dicom_iop"
        if phase_dim is not None and int(phase_dim) != dcm_pe_axis:
            warnings_list.append(
                f"NIfTI dim_info phase_dim ({int(phase_dim)}) conflicts with InPlanePhaseEncodingDirectionDICOM "
                f"projected through the NIfTI affine (axis {dcm_pe_axis}); using DICOM-projected axis {dcm_pe_axis}."
            )
    if pe_detected is None and phase_dim is not None:
        # Distrust stale 3D dim_info if its slice_dim conflicted with DICOM IOP or phase_dim collides with slice_axis
        dim_info_stale_3d = (
            acq_type == "3D"
            and dcm_slice_axis is not None
            and slice_dim is not None
            and int(slice_dim) != dcm_slice_axis
        )
        if not dim_info_stale_3d and int(phase_dim) != slice_axis:
            pe_detected = int(phase_dim)
            pe_axis_source = "nifti_dim_info"
    if str(pe_axis_spec or "auto").strip().lower() != "auto":
        pe_axis_source = "profile"
    pe_inplane, pe_native = _resolve_pe_axis_inplane(pe_axis_spec, pe_detected, slice_axis)
    metadata["SliceAxisSource"] = slice_axis_source
    metadata["PhaseEncodeAxisSource"] = pe_axis_source or "unknown"

    bval_file = _discover_bval_path(path, bval_path)
    bvals: list[float] | None = None
    if bval_file is not None:
        tokens = bval_file.read_text(encoding="utf-8").split()
        try:
            bvals = [float(t) for t in tokens]
        except ValueError as exc:
            raise InputLoadError(f"Invalid numeric values in bval file {bval_file}: {exc}") from exc
        if not bvals or not all(math.isfinite(b) for b in bvals):
            raise InputLoadError(f"Non-finite or empty values in bval file {bval_file}")
        if data.ndim == 4 and len(bvals) != data.shape[3]:
            raise InputLoadError(
                f"bval count ({len(bvals)}) in {bval_file.name} does not match 4th volume dimension ({data.shape[3]})."
            )
        if data.ndim == 3 and len(bvals) != 1:
            raise InputLoadError(
                f"bval count ({len(bvals)}) in {bval_file.name} does not match 3D single-volume input."
            )

    sc_spacing = _safe_float(metadata.get("SpacingBetweenSlices"))
    sc_thickness = _safe_float(metadata.get("SliceThickness"))
    z_slice = zooms[slice_axis]
    z_slice_valid = z_slice if (math.isfinite(z_slice) and z_slice > 0.0) else None
    if spatial_affine_scale_mismatch:
        slice_spacing = z_slice_valid
        if (
            sc_spacing is not None
            and sc_spacing > 0
            and z_slice_valid is not None
            and abs(sc_spacing - z_slice_valid) > 0.02 * z_slice_valid
        ):
            warnings_list.append(
                f"BIDS SpacingBetweenSlices ({sc_spacing:g} mm) disagrees with coded NIfTI affine slice spacing "
                f"({z_slice_valid:g} mm); using affine spacing."
            )
    else:
        slice_spacing = sc_spacing if (sc_spacing is not None and sc_spacing > 0) else z_slice_valid
    slice_thickness = sc_thickness if (sc_thickness is not None and sc_thickness > 0) else z_slice_valid
    n_slices = int(data.shape[slice_axis])
    coverage_mm = (
        (n_slices - 1) * slice_spacing + slice_thickness
        if (n_slices > 0 and slice_spacing is not None and slice_thickness is not None)
        else None
    )

    # Include NIfTI, canonicalized BIDS sidecar, and .bval in deterministic input provenance hash.
    # Compute image_sha256 from decoded canonical voxel/affine bytes so gzip recompression
    # (timestamps / compression levels) and sidecar edits cannot bypass calibration deduplication.
    nifti_sha = _sha256_file(path)
    image_sha = _compute_image_sha256("nifti_voxels", data, affine)

    h = hashlib.sha256()
    h.update(b"nifti:")
    h.update(nifti_sha.encode("ascii"))
    if sidecars:
        h.update(b"|json:")
        if sc_data is not None:
            canon_json = json.dumps(sc_data, sort_keys=True, separators=(",", ":")).encode("utf-8")
            h.update(hashlib.sha256(canon_json).hexdigest().encode("ascii"))
        else:
            raw_h = hashlib.sha256()
            for sc_file in sidecars:
                raw_h.update(_sha256_file(sc_file).encode("ascii"))
            h.update(raw_h.hexdigest().encode("ascii"))
    if bval_file is not None:
        h.update(b"|bval:")
        h.update(_sha256_file(bval_file).encode("ascii"))

    return LoadedSeries(
        data=data,
        affine=affine,
        voxel_sizes_mm=zooms,
        source_format="nifti",
        source_label=path.name,
        input_sha256=h.hexdigest(),
        slice_axis=slice_axis,
        pe_axis=pe_inplane,
        pe_axis_native=pe_native,
        metadata=metadata,
        frames=[],
        bvals=bvals,
        slice_thickness_mm=slice_thickness,
        slice_spacing_mm=slice_spacing,
        coverage_mm=coverage_mm,
        grid_regular=grid_regular,
        warnings=warnings_list,
        image_sha256=image_sha,
        spatial_affine_singular=spatial_affine_singular,
        spatial_affine_scale_mismatch=spatial_affine_scale_mismatch,
        sidecar_sources=sidecar_sources,
    )


def _extract_fg_value(per_frame: Any, shared: Any, seq_name: str, attr_name: str) -> Any:
    for container in (per_frame, shared):
        if container is None:
            continue
        seq = getattr(container, seq_name, None)
        if seq and len(seq) > 0:
            val = getattr(seq[0], attr_name, None)
            if val is not None:
                return val
    return None


def _is_mosaic_dicom(ds: pydicom.Dataset) -> bool:
    img_type = getattr(ds, "ImageType", None)
    if img_type is not None:
        tokens = [str(t).upper() for t in (img_type if isinstance(img_type, (list, tuple)) else [img_type])]
        if any("MOSAIC" in t for t in tokens):
            return True
    # Siemens CSA private tag NumberOfImagesInMosaic (0019, 100a)
    if (0x0019, 0x100A) in ds:
        val = _safe_int(ds[(0x0019, 0x100A)].value, default=1)
        if val is not None and val > 1:
            return True
    return False


def _is_enhanced_mr(ds: pydicom.Dataset) -> bool:
    if str(getattr(ds, "SOPClassUID", "")) == ENHANCED_MR_SOP_CLASS_UID:
        return True
    if getattr(ds, "PerFrameFunctionalGroupsSequence", None) is not None:
        return True
    if getattr(ds, "SharedFunctionalGroupsSequence", None) is not None:
        return True
    return False


def _first_not_none(*vals: Any) -> Any:
    for v in vals:
        if v is not None:
            return v
    return None


def _is_fieldmap_token(tok: str) -> bool:
    return "FIELD_MAP" in tok or tok == "B0" or "B0 MAP" in tok or "B0_MAP" in tok


def _parse_dicom_component(pf: Any, shared: Any, ds: pydicom.Dataset) -> str:
    """Classify a DICOM frame's complex image component from standard DICOM tags.

    Checks per-frame/shared MRImageFrameTypeSequence.ComplexImageComponent and FrameType
    (PS3.3 C.8.13.3), top-level ComplexImageComponent and ImageType, and RescaleType
    (both functional-group and classic top-level).
    Returns one of: 'MAGNITUDE', 'PHASE', 'REAL', 'IMAGINARY', 'FIELD_MAP', or 'UNKNOWN'.
    """
    comp_raw = _extract_fg_value(pf, shared, "MRImageFrameTypeSequence", "ComplexImageComponent")
    if comp_raw is None:
        comp_raw = getattr(ds, "ComplexImageComponent", None)
    if comp_raw is not None:
        c = str(comp_raw).strip().upper()
        if c in ("MAGNITUDE", "PHASE", "REAL", "IMAGINARY"):
            # Even when ComplexImageComponent is REAL (e.g. Philips B0 map), FrameType may specify FIELD_MAP
            ft_raw = _extract_fg_value(pf, shared, "MRImageFrameTypeSequence", "FrameType")
            if ft_raw is not None:
                ft_toks = [
                    str(t).strip().upper()
                    for t in (ft_raw if isinstance(ft_raw, AbcSequence) and not isinstance(ft_raw, (str, bytes)) else [ft_raw])
                ]
                if any(_is_fieldmap_token(t) for t in ft_toks):
                    return "FIELD_MAP"
            return c

    ft_raw = _extract_fg_value(pf, shared, "MRImageFrameTypeSequence", "FrameType")
    toks: list[str] = []
    for raw_t in (ft_raw, getattr(ds, "ImageType", None)):
        if raw_t is None:
            continue
        if isinstance(raw_t, AbcSequence) and not isinstance(raw_t, (str, bytes)):
            toks.extend(str(t).strip().upper() for t in raw_t)
        else:
            toks.append(str(raw_t).strip().upper())

    if any(_is_fieldmap_token(t) for t in toks):
        return "FIELD_MAP"
    if any(t in ("P", "PHASE", "PHASE MAP") for t in toks):
        return "PHASE"
    if any(t in ("R", "REAL") for t in toks):
        return "REAL"
    if any(t in ("I", "IMAGINARY") for t in toks):
        return "IMAGINARY"
    if any(t in ("M", "MAGNITUDE", "M_FFE", "M_SE", "M_IR") for t in toks):
        return "MAGNITUDE"

    rt = _extract_fg_value(pf, shared, "PixelValueTransformationSequence", "RescaleType")
    if rt is None:
        rt = getattr(ds, "RescaleType", None)
    if rt is not None and str(rt).strip().upper() in ("RAD", "MRAD", "RADIANS", "PHASE"):
        return "PHASE"
    return "UNKNOWN"


def _decode_pixel_array(ds: pydicom.Dataset, src: Path) -> np.ndarray:
    tsuid = str(getattr(getattr(ds, "file_meta", None), "TransferSyntaxUID", ""))
    try:
        return np.asarray(ds.pixel_array, dtype=np.float64)
    except Exception as exc:
        if tsuid and tsuid not in UNCOMPRESSED_TRANSFER_SYNTAXES:
            raise InputLoadError(
                f"Unsupported compressed DICOM TransferSyntaxUID {tsuid} in {src.name}: {exc}. "
                "Decompress externally with dcmdjpeg/dcmdrle/gdcmconv or convert to NIfTI+JSON with dcm2niix."
            ) from exc
        raise InputLoadError(f"Failed to decode DICOM PixelData in {src.name}: {exc}") from exc


def _parse_iop(
    iop: Any,
) -> tuple[
    tuple[float, float, float] | None,
    tuple[float, float, float] | None,
    tuple[float, float, float] | None,
    bool,
]:
    """Parse DICOM ImageOrientationPatient (PS3.3 C.7.6.2) enforcing unit orthogonal direction cosines.

    Returns (row_vec, col_vec, normal, iop_invalid). `iop_invalid` is True when a 6-value numeric
    vector was supplied but violates unit length or orthogonality (|r.c| > 1e-2).
    """
    if iop is None or isinstance(iop, (str, bytes)) or not isinstance(iop, AbcSequence) or len(iop) != 6:
        return None, None, None, False
    vals = [_safe_float(v) for v in iop]
    if any(v is None for v in vals):
        return None, None, None, False
    r = np.asarray(vals[:3], dtype=np.float64)
    c = np.asarray(vals[3:], dtype=np.float64)
    rn = float(np.linalg.norm(r))
    cn = float(np.linalg.norm(c))
    if rn <= 0.0 or cn <= 0.0 or abs(rn - 1.0) > 1e-2 or abs(cn - 1.0) > 1e-2:
        return None, None, None, True
    r = r / rn
    c = c / cn
    if abs(float(np.dot(r, c))) > 1e-2:
        return None, None, None, True
    n = np.cross(r, c)
    nn = float(np.linalg.norm(n))
    if nn <= 1e-3:
        return None, None, None, True
    n = n / nn
    return (
        (float(r[0]), float(r[1]), float(r[2])),
        (float(c[0]), float(c[1]), float(c[2])),
        (float(n[0]), float(n[1]), float(n[2])),
        False,
    )


def _collect_dicom_files(input_path: Path) -> list[Path]:
    if input_path.is_file():
        return [input_path]
    if not input_path.is_dir():
        raise InputLoadError(f"Input path not found: {input_path}")
    candidates = sorted(p for p in input_path.rglob("*") if p.is_file() and not p.name.startswith("."))
    dicom_files: list[Path] = []
    for cand in candidates:
        try:
            pydicom.dcmread(str(cand), stop_before_pixels=True, force=False)
            dicom_files.append(cand)
        except Exception:
            continue
    if not dicom_files:
        raise InputLoadError(f"No readable DICOM files found in {input_path}")
    return dicom_files


def _parse_pe_direction_dicom(val: Any) -> int | None:
    if val is None:
        return None
    s = str(val).strip().upper()
    if s in ("COL", "COLUMN"):
        return 0
    if s == "ROW":
        return 1
    return None


def load_dicom(
    path: Path,
    *,
    slice_axis_spec: str = "auto",
    pe_axis_spec: str = "auto",
    series_uid: str | None = None,
    echo_index: int | None = None,
) -> LoadedSeries:
    """Load classic single-frame or Enhanced MR DICOM series preserving raw geometry."""
    if echo_index is not None and (isinstance(echo_index, bool) or not isinstance(echo_index, int) or echo_index < 1):
        raise InputLoadError(f"--echo must be a positive 1-based integer, got {echo_index!r}")
    files = _collect_dicom_files(path)

    # Pass 1: headers only (avoid decoding PixelData for unselected series)
    series_paths: dict[str, list[Path]] = {}
    for fpath in files:
        try:
            hdr = pydicom.dcmread(str(fpath), stop_before_pixels=True, force=False)
        except Exception as exc:
            raise InputLoadError(f"Failed to read DICOM header {fpath}: {exc}") from exc
        if getattr(hdr, "Rows", None) is None or getattr(hdr, "Columns", None) is None:
            continue
        suid = str(getattr(hdr, "SeriesInstanceUID", "UNKNOWN"))
        series_paths.setdefault(suid, []).append(fpath)

    if not series_paths:
        raise InputLoadError(f"No image DICOM objects found in {path}")

    if series_uid is not None:
        if series_uid not in series_paths:
            raise InputLoadError(
                f"Requested SeriesInstanceUID {series_uid!r} not found. Available: {sorted(series_paths.keys())}"
            )
        selected_uid = series_uid
    elif len(series_paths) > 1:
        raise InputLoadError(
            f"Multiple DICOM SeriesInstanceUIDs found ({len(series_paths)}): {sorted(series_paths.keys())}. "
            "Pass --series-uid to select one explicitly."
        )
    else:
        selected_uid = next(iter(series_paths.keys()))

    selected_files = sorted(series_paths[selected_uid], key=lambda p: str(p))

    # Pass 2: read full datasets only for the selected series
    raw_frames: list[tuple[FrameRecord, np.ndarray]] = []
    file_hashes: list[str] = []
    enhanced_meta: dict[str, Any] = {}
    first_ds: pydicom.Dataset | None = None
    group_bvals: dict[tuple[Any, ...], float | None] = {}
    group_echoes: dict[tuple[Any, ...], float | None] = {}
    group_echo_nums: dict[tuple[Any, ...], int | None] = {}
    group_components: dict[tuple[Any, ...], str] = {}

    for fpath in selected_files:
        try:
            ds = pydicom.dcmread(str(fpath), force=False)
        except Exception as exc:
            raise InputLoadError(f"Failed to read DICOM file {fpath}: {exc}") from exc
        if "PixelData" not in ds:
            continue
        if _is_mosaic_dicom(ds):
            raise InputLoadError(
                f"Siemens MOSAIC DICOM detected in {fpath.name}. "
                "Convert mosaic volumes with dcm2niix (preserving JSON sidecar) before running protoqc."
            )
        if first_ds is None:
            first_ds = ds
        file_hashes.append(_sha256_file(fpath))
        pix = _decode_pixel_array(ds, fpath)

        if _is_enhanced_mr(ds):
            n_frames = _safe_int(getattr(ds, "NumberOfFrames", 1), default=1) or 1
            if pix.ndim == 2:
                pix = pix[np.newaxis, :, :]
            if pix.ndim != 3 or pix.shape[0] != n_frames:
                raise InputLoadError(
                    f"Enhanced MR pixel array shape {pix.shape} does not match NumberOfFrames={n_frames} in {fpath.name}"
                )
            shared_seq = getattr(ds, "SharedFunctionalGroupsSequence", None)
            shared = shared_seq[0] if shared_seq and len(shared_seq) > 0 else None
            pffg = getattr(ds, "PerFrameFunctionalGroupsSequence", None)

            # Capture Enhanced MR protocol metadata from shared/first functional group
            pf0 = pffg[0] if pffg is not None and len(pffg) > 0 else None
            if not enhanced_meta:
                tr_fg = _safe_float(_extract_fg_value(pf0, shared, "MRTimingAndRelatedParametersSequence", "RepetitionTime"))
                fa_fg = _safe_float(_extract_fg_value(pf0, shared, "MRTimingAndRelatedParametersSequence", "FlipAngle"))
                te_fg = _safe_float(_extract_fg_value(pf0, shared, "MREchoSequence", "EffectiveEchoTime"))
                ti_fg = _safe_float(_extract_fg_value(pf0, shared, "MRModifierSequence", "InversionTimes"))
                pe_fg = _extract_fg_value(pf0, shared, "MRFOVGeometrySequence", "InPlanePhaseEncodingDirection")
                if tr_fg is not None:
                    enhanced_meta["RepetitionTimeMs"] = tr_fg
                if te_fg is not None:
                    enhanced_meta["EchoTimeMs"] = te_fg
                if ti_fg is not None:
                    enhanced_meta["InversionTimeMs"] = ti_fg
                if fa_fg is not None:
                    enhanced_meta["FlipAngle"] = fa_fg
                if pe_fg is not None:
                    enhanced_meta["InPlanePhaseEncodingDirection"] = str(pe_fg).strip().upper()

            for fidx in range(n_frames):
                pf = pffg[fidx] if pffg is not None and fidx < len(pffg) else None
                arr2d = np.asarray(pix[fidx], dtype=np.float64)
                slope = _safe_float(_extract_fg_value(pf, shared, "PixelValueTransformationSequence", "RescaleSlope"))
                intercept = _safe_float(_extract_fg_value(pf, shared, "PixelValueTransformationSequence", "RescaleIntercept"))
                if slope is not None:
                    arr2d = arr2d * slope
                if intercept is not None:
                    arr2d = arr2d + intercept

                ipp = _extract_fg_value(pf, shared, "PlanePositionSequence", "ImagePositionPatient")
                iop = _extract_fg_value(pf, shared, "PlaneOrientationSequence", "ImageOrientationPatient")
                ps = _extract_fg_value(pf, shared, "PixelMeasuresSequence", "PixelSpacing")
                st = _safe_float(_extract_fg_value(pf, shared, "PixelMeasuresSequence", "SliceThickness"))
                sbs = _safe_float(_extract_fg_value(pf, shared, "PixelMeasuresSequence", "SpacingBetweenSlices"))
                tpos = _safe_int(_extract_fg_value(pf, shared, "FrameContentSequence", "TemporalPositionIndex"), default=1)
                echo_val = _safe_float(_extract_fg_value(pf, shared, "MREchoSequence", "EffectiveEchoTime"))
                echo_num_fg = _safe_int(_extract_fg_value(pf, shared, "MREchoSequence", "EchoNumbers"), default=None)
                bval = _safe_float(_extract_fg_value(pf, shared, "MRDiffusionSequence", "DiffusionBValue"))
                grad_ori = _extract_fg_value(pf, shared, "MRDiffusionSequence", "DiffusionGradientDirectionSequence")
                grad_key: tuple[float, ...] = ()
                if grad_ori and len(grad_ori) > 0:
                    gvec = _parse_vec_n(getattr(grad_ori[0], "DiffusionGradientOrientation", None), 3)
                    if gvec is not None:
                        grad_key = tuple(round(float(v), 4) for v in gvec)

                pos_raw = _parse_vec_n(ipp, 3)
                pos_tuple = (pos_raw[0], pos_raw[1], pos_raw[2]) if pos_raw is not None else None
                row_vec, col_vec, normal_tuple, iop_invalid = _parse_iop(iop)
                proj = (
                    float(np.dot(np.asarray(normal_tuple, dtype=np.float64), np.asarray(pos_tuple, dtype=np.float64)))
                    if (normal_tuple is not None and pos_tuple is not None)
                    else None
                )
                ps_raw = _parse_vec_n(ps, 2)
                ps_tuple = (
                    (ps_raw[0], ps_raw[1])
                    if (ps_raw is not None and ps_raw[0] > 0.0 and ps_raw[1] > 0.0)
                    else None
                )
                px_sha = hashlib.sha256(np.ascontiguousarray(arr2d, dtype=np.float64).tobytes()).hexdigest()
                comp = _parse_dicom_component(pf, shared, ds)
                group_key = (
                    _safe_int(getattr(ds, "AcquisitionNumber", 1), default=1),
                    round(echo_val, 4) if echo_val is not None else 0.0,
                    tpos if tpos is not None else 1,
                    round(bval, 2) if bval is not None else 0.0,
                    grad_key,
                    comp,
                )
                group_bvals[group_key] = bval
                group_echoes[group_key] = echo_val
                group_echo_nums[group_key] = echo_num_fg
                group_components[group_key] = comp
                rec = FrameRecord(
                    group_key=group_key,
                    source_file=fpath.name,
                    frame_index=fidx,
                    instance_number=fidx + 1,
                    position_mm=pos_tuple,
                    row_vec=row_vec,
                    col_vec=col_vec,
                    normal=normal_tuple,
                    projected_pos_mm=proj,
                    slice_thickness_mm=st,
                    spacing_between_slices_mm=sbs,
                    rows=int(arr2d.shape[0]),
                    cols=int(arr2d.shape[1]),
                    pixel_spacing_mm=ps_tuple,
                    pixel_sha256=px_sha,
                    has_ipp=pos_tuple is not None,
                    has_iop=normal_tuple is not None,
                    iop_invalid=iop_invalid,
                    component=comp,
                    source_path=str(fpath),
                )
                raw_frames.append((rec, arr2d))
        else:
            if pix.ndim != 2:
                raise InputLoadError(f"Unsupported DICOM pixel array shape {pix.shape} in {fpath.name}")
            slope = _safe_float(getattr(ds, "RescaleSlope", None))
            intercept = _safe_float(getattr(ds, "RescaleIntercept", None))
            arr2d = pix
            if slope is not None:
                arr2d = arr2d * slope
            if intercept is not None:
                arr2d = arr2d + intercept

            ipp = getattr(ds, "ImagePositionPatient", None)
            iop = getattr(ds, "ImageOrientationPatient", None)
            ps = getattr(ds, "PixelSpacing", None)
            st = _safe_float(getattr(ds, "SliceThickness", None))
            sbs = _safe_float(getattr(ds, "SpacingBetweenSlices", None))
            inst = _safe_int(getattr(ds, "InstanceNumber", None), default=None)
            acq_num = _safe_int(getattr(ds, "AcquisitionNumber", 1), default=1)
            echo_num = _safe_int(getattr(ds, "EchoNumbers", getattr(ds, "EchoNumber", None)), default=None)
            echo_te = _safe_float(getattr(ds, "EchoTime", None))
            tpos = _safe_int(getattr(ds, "TemporalPositionIdentifier", 1), default=1)

            pos_raw = _parse_vec_n(ipp, 3)
            pos_tuple = (pos_raw[0], pos_raw[1], pos_raw[2]) if pos_raw is not None else None
            row_vec, col_vec, normal_tuple, iop_invalid = _parse_iop(iop)
            proj = (
                float(np.dot(np.asarray(normal_tuple, dtype=np.float64), np.asarray(pos_tuple, dtype=np.float64)))
                if (normal_tuple is not None and pos_tuple is not None)
                else None
            )
            ps_raw = _parse_vec_n(ps, 2)
            ps_tuple = (
                (ps_raw[0], ps_raw[1])
                if (ps_raw is not None and ps_raw[0] > 0.0 and ps_raw[1] > 0.0)
                else None
            )
            px_sha = hashlib.sha256(np.ascontiguousarray(arr2d, dtype=np.float64).tobytes()).hexdigest()
            comp = _parse_dicom_component(None, None, ds)
            group_key = (
                acq_num,
                round(echo_te, 4) if echo_te is not None else 0.0,
                echo_num if echo_num is not None else 1,
                tpos,
                0.0,
                (),
                comp,
            )
            group_bvals[group_key] = None
            group_echoes[group_key] = echo_te
            group_echo_nums[group_key] = echo_num
            group_components[group_key] = comp
            rec = FrameRecord(
                group_key=group_key,
                source_file=fpath.name,
                frame_index=0,
                instance_number=inst,
                position_mm=pos_tuple,
                row_vec=row_vec,
                col_vec=col_vec,
                normal=normal_tuple,
                projected_pos_mm=proj,
                slice_thickness_mm=st,
                spacing_between_slices_mm=sbs,
                rows=int(arr2d.shape[0]),
                cols=int(arr2d.shape[1]),
                pixel_spacing_mm=ps_tuple,
                pixel_sha256=px_sha,
                has_ipp=pos_tuple is not None,
                has_iop=normal_tuple is not None,
                iop_invalid=iop_invalid,
                component=comp,
                source_path=str(fpath),
            )
            raw_frames.append((rec, arr2d))

    if not raw_frames or first_ds is None:
        raise InputLoadError(f"No readable image frames found in {path}")

    # Filename- and directory-order-independent acquisition fingerprint
    hash_acc = hashlib.sha256()
    hash_acc.update(b"dicom:")
    for fh in sorted(file_hashes):
        hash_acc.update(fh.encode("ascii"))
        hash_acc.update(b"\n")

    # Group frames; first reconcile occasional frames missing EchoTime (when EchoNumbers
    # uniquely identifies one EchoTime) or missing EchoNumbers (when EchoTime uniquely
    # identifies one EchoNumbers) within the same component.
    warnings_list: list[str] = []
    echo_num_te_map: dict[tuple[int, str], set[float]] = {}
    te_echo_num_map: dict[tuple[float, str], set[int]] = {}
    for rec, _ in raw_frames:
        gk = rec.group_key
        en = group_echo_nums.get(gk)
        te = group_echoes.get(gk)
        comp_k = group_components.get(gk, "UNKNOWN")
        if en is not None and te is not None:
            r_te = round(float(te), 4)
            echo_num_te_map.setdefault((en, comp_k), set()).add(r_te)
            te_echo_num_map.setdefault((r_te, comp_k), set()).add(en)

    reconciled_frames: list[tuple[FrameRecord, np.ndarray]] = []
    merged_missing_te_count = 0
    merged_missing_en_count = 0
    for rec, arr in raw_frames:
        gk = rec.group_key
        en = group_echo_nums.get(gk)
        te = group_echoes.get(gk)
        comp_k = group_components.get(gk, "UNKNOWN")
        if te is None and en is not None:
            cand_tes = echo_num_te_map.get((en, comp_k), set())
            if len(cand_tes) == 1:
                inferred_te = next(iter(cand_tes))
                new_gk = (gk[0], inferred_te, *gk[2:])
                rec = FrameRecord(**{**rec.__dict__, "group_key": new_gk})
                if new_gk not in group_echoes or group_echoes[new_gk] is None:
                    group_echoes[new_gk] = inferred_te
                group_bvals.setdefault(new_gk, group_bvals.get(gk))
                group_echo_nums.setdefault(new_gk, en)
                group_components.setdefault(new_gk, comp_k)
                merged_missing_te_count += 1
        elif en is None and te is not None and len(gk) == 7:
            r_te = round(float(te), 4)
            cand_ens = te_echo_num_map.get((r_te, comp_k), set())
            if len(cand_ens) == 1:
                inferred_en = next(iter(cand_ens))
                new_gk = (gk[0], gk[1], inferred_en, *gk[3:])
                rec = FrameRecord(**{**rec.__dict__, "group_key": new_gk})
                if new_gk not in group_echo_nums or group_echo_nums[new_gk] is None:
                    group_echo_nums[new_gk] = inferred_en
                group_bvals.setdefault(new_gk, group_bvals.get(gk))
                group_echoes.setdefault(new_gk, te)
                group_components.setdefault(new_gk, comp_k)
                merged_missing_en_count += 1
        reconciled_frames.append((rec, arr))
    if merged_missing_te_count > 0:
        warnings_list.append(
            f"Merged {merged_missing_te_count} DICOM frame(s) missing EchoTime into matching EchoNumbers group."
        )
    if merged_missing_en_count > 0:
        warnings_list.append(
            f"Merged {merged_missing_en_count} DICOM frame(s) missing EchoNumbers into matching EchoTime group."
        )

    groups_raw: dict[tuple[Any, ...], list[tuple[FrameRecord, np.ndarray]]] = {}
    for rec, arr in reconciled_frames:
        groups_raw.setdefault(rec.group_key, []).append((rec, arr))

    if len(groups_raw) > 1:
        # Check if groups should merge across AcquisitionNumber (gk[0]):
        # (a) Per-slice AcquisitionNumber = InstanceNumber (every group holds 1 slice):
        #     collapse AcquisitionNumber within EACH non-acq key (gk[1:]) whenever at least one
        #     non-acq bucket spans >=2 distinct slice positions. Works for 3D (clean, missing slice,
        #     duplicate slice), 4D with per-volume TemporalPositionIdentifier, and 4D with constant
        #     TPI (via the k_rep splitter below).
        # (b) Multi-slice interleaved concatenations with strictly disjoint regular spacing.
        all_single_slice = all(len(groups_raw[gk]) == 1 for gk in groups_raw)
        if all_single_slice:
            by_non_acq: dict[tuple[Any, ...], list[tuple[tuple[Any, ...], list[tuple[FrameRecord, np.ndarray]]]]] = {}
            for gk in sorted(groups_raw.keys()):
                by_non_acq.setdefault(gk[1:], []).append((gk, groups_raw[gk]))
            has_multi_slice_bucket = False
            all_have_proj = True
            for non_acq, entries in by_non_acq.items():
                flat_b = [it for _, its in entries for it in its]
                if not all(r.projected_pos_mm is not None and r.position_mm is not None for r, _ in flat_b):
                    all_have_proj = False
                    break
                if len(flat_b) >= 2:
                    first_n_b = next(
                        (np.asarray(r.normal, dtype=np.float64) for r, _ in flat_b if r.normal is not None),
                        None,
                    )
                    if first_n_b is not None:
                        projs_b = [
                            float(np.dot(first_n_b, np.asarray(r.position_mm, dtype=np.float64)))
                            for r, _ in flat_b
                        ]
                        if len({int(round(p * 20.0)) for p in projs_b}) >= 2:
                            has_multi_slice_bucket = True
            if all_have_proj and has_multi_slice_bucket:
                new_groups_raw: dict[tuple[Any, ...], list[tuple[FrameRecord, np.ndarray]]] = {}
                for non_acq, entries in by_non_acq.items():
                    merged_gk = (1, *non_acq)
                    first_old_gk = entries[0][0]
                    merged_items = [
                        (FrameRecord(**{**r.__dict__, "group_key": merged_gk}), a)
                        for _, its in entries
                        for r, a in its
                    ]
                    new_groups_raw[merged_gk] = merged_items
                    group_bvals[merged_gk] = group_bvals.get(first_old_gk)
                    group_echoes[merged_gk] = group_echoes.get(first_old_gk)
                    group_echo_nums[merged_gk] = group_echo_nums.get(first_old_gk)
                    group_components[merged_gk] = group_components.get(first_old_gk, "UNKNOWN")
                groups_raw = new_groups_raw
                warnings_list.append(
                    "Merged per-slice AcquisitionNumber values into stack group(s)."
                )
        else:
            non_acq_keys = {gk[1:] for gk in groups_raw.keys()}
            if len(non_acq_keys) == 1:
                all_items_flat = [it for gk in sorted(groups_raw.keys()) for it in groups_raw[gk]]
                if all(r.projected_pos_mm is not None for r, _ in all_items_flat):
                    first_n = next(
                        (np.asarray(r.normal, dtype=np.float64) for r, _ in all_items_flat if r.normal is not None),
                        None,
                    )
                    if first_n is not None:
                        projs = [
                            float(np.dot(first_n, np.asarray(r.position_mm, dtype=np.float64)))
                            for r, _ in all_items_flat
                        ]
                        projs_sorted = sorted(projs)
                        diffs_all = np.diff(projs_sorted) if len(projs_sorted) >= 2 else np.array([], dtype=np.float64)
                        if diffs_all.size > 0 and float(np.min(diffs_all)) > 0.05:
                            g_counts = [len(groups_raw[gk]) for gk in sorted(groups_raw.keys())]
                            med_step = float(np.median(diffs_all))
                            is_interleaved_concat = bool(
                                med_step > 0 and np.all(np.abs(diffs_all - med_step) <= 0.05 * med_step)
                            )
                            group_min_steps = []
                            for gk in sorted(groups_raw.keys()):
                                gp = sorted(
                                    float(np.dot(first_n, np.asarray(r.position_mm, dtype=np.float64)))
                                    for r, _ in groups_raw[gk]
                                )
                                if len(gp) >= 2:
                                    group_min_steps.append(float(np.min(np.diff(gp))))
                            indiv_sparse = bool(group_min_steps) and all(ms >= 1.8 * med_step for ms in group_min_steps)
                            if is_interleaved_concat and (len(set(g_counts)) > 1 or indiv_sparse):
                                merged_gk = (1, *next(iter(non_acq_keys)))
                                merged_items = [
                                    (FrameRecord(**{**r.__dict__, "group_key": merged_gk}), a)
                                    for r, a in all_items_flat
                                ]
                                groups_raw = {merged_gk: merged_items}
                                first_old_gk = next(iter(group_bvals.keys()))
                                group_bvals[merged_gk] = group_bvals.get(first_old_gk)
                                group_echoes[merged_gk] = group_echoes.get(first_old_gk)
                                group_echo_nums[merged_gk] = group_echo_nums.get(first_old_gk)
                                group_components[merged_gk] = group_components.get(first_old_gk, "UNKNOWN")
                                warnings_list.append(
                                    "Merged AcquisitionNumber concatenations into a single slice stack."
                                )

    # Handle classic multi-volume series where AcquisitionNumber & TemporalPositionIdentifier
    # stayed constant (most/all physical positions repeat k > 1 times with distinct pixels,
    # including 4D stacks with dropped frame(s) so missing_slice_header catches the gap).
    groups: dict[tuple[Any, ...], list[tuple[FrameRecord, np.ndarray]]] = {}
    for gk in sorted(groups_raw.keys()):
        items = groups_raw[gk]
        pos_buckets: dict[int, list[tuple[FrameRecord, np.ndarray]]] = {}
        can_split = all(r.projected_pos_mm is not None for r, _ in items)
        if can_split and len(items) >= 4:
            for item in items:
                key_pos = int(round(float(item[0].projected_pos_mm) * 1000.0))
                pos_buckets.setdefault(key_pos, []).append(item)
            bucket_counts_list = [len(v) for v in pos_buckets.values()]
            max_rep = max(bucket_counts_list) if bucket_counts_list else 0
            n_full = sum(1 for c in bucket_counts_list if c == max_rep)
            is_repeated_4d = (
                len(pos_buckets) >= 2
                and max_rep >= 2
                and (
                    len(set(bucket_counts_list)) == 1
                    or n_full >= max(2, (len(pos_buckets) + 1) // 2)
                )
            )
            if is_repeated_4d:
                has_non_identical = any(
                    len({it[0].pixel_sha256 for it in b}) > 1 for b in pos_buckets.values()
                )
                if has_non_identical:
                    k_rep = max_rep
                    sorted_buckets: dict[int, list[tuple[FrameRecord, np.ndarray]]] = {}
                    dup_inst_in_slice = False
                    missing_inst_in_slice = False
                    for pkey in sorted(pos_buckets.keys()):
                        b_sorted_p = sorted(
                            pos_buckets[pkey],
                            key=lambda it: (
                                it[0].instance_number if it[0].instance_number is not None else 10**9,
                                it[0].source_file,
                                it[0].frame_index,
                            ),
                        )
                        sorted_buckets[pkey] = b_sorted_p
                        if any(it[0].instance_number is None for it in b_sorted_p):
                            missing_inst_in_slice = True
                        insts_p = [it[0].instance_number for it in b_sorted_p if it[0].instance_number is not None]
                        if len(set(insts_p)) < len(insts_p):
                            dup_inst_in_slice = True
                    if dup_inst_in_slice:
                        warnings_list.append(
                            f"Ambiguous temporal volume ordering in DICOM group {gk}: duplicate InstanceNumber(s) "
                            "within the same slice position; tie-broken deterministically by filename."
                        )
                    if missing_inst_in_slice:
                        warnings_list.append(
                            f"Ambiguous temporal volume ordering in DICOM group {gk}: missing InstanceNumber(s) "
                            "within repeated slice position(s); unnumbered frame(s) placed via best-effort alignment."
                        )
                    # Estimate expected per-volume InstanceNumbers from complete slice positions
                    # for both volume-major (vol_i advances by ~n_slices) and slice-major
                    # (vol_i advances by sm_step within each slice across non-overlapping blocks).
                    sorted_pkeys = sorted(sorted_buckets.keys())
                    pkey_rank = {pk: idx for idx, pk in enumerate(sorted_pkeys)}
                    vol_inst_meds: list[float] | None = None
                    vol_lo: list[int] = []
                    vol_hi: list[int] = []
                    vol_intervals_disjoint = False
                    vol_slice_order_consistent = False
                    min_obs_inst: int | None = None
                    vm_slice_slope: float | None = None
                    vm_med_rank: float = 0.0
                    sm_step: int | None = None
                    sm_affine: tuple[int, int] | None = None
                    sm_rank_of_pkey: dict[int, int] = {}
                    sm_all_ranges: list[tuple[int, int, int]] = []
                    sm_inter_gap: float = 0.0
                    full_indexed = [
                        (pk, sorted_buckets[pk])
                        for pk in sorted_pkeys
                        if len(sorted_buckets[pk]) == k_rep
                        and all(it[0].instance_number is not None for it in sorted_buckets[pk])
                    ]
                    if full_indexed:
                        # Test exact slice-major constant-step + non-overlapping-blocks pattern FIRST so
                        # strided (step=3), high-volume (k_rep>=12), and inter-block-gapped slice-major
                        # scans are never misclassified by the volume-major spread heuristic.
                        within_steps = {
                            int(b[vi + 1][0].instance_number - b[vi][0].instance_number)
                            for _, b in full_indexed
                            for vi in range(k_rep - 1)
                        }
                        if len(within_steps) == 1:
                            step_cand = next(iter(within_steps))
                            if step_cand > 0:
                                ranges_sorted = sorted(
                                    (int(b[0][0].instance_number), int(b[-1][0].instance_number))
                                    for _, b in full_indexed
                                )
                                all_inst_buckets = sorted(
                                    (
                                        int(min(it[0].instance_number for it in b if it[0].instance_number is not None)),
                                        int(max(it[0].instance_number for it in b if it[0].instance_number is not None)),
                                        pk,
                                    )
                                    for pk, b in sorted_buckets.items()
                                    if any(it[0].instance_number is not None for it in b)
                                )
                                non_overlapping = all(
                                    all_inst_buckets[j + 1][0] > all_inst_buckets[j][1]
                                    for j in range(len(all_inst_buckets) - 1)
                                )
                                if non_overlapping:
                                    sm_step = step_cand
                                    sm_all_ranges = all_inst_buckets
                                    for r_idx, (_, _, pk_r) in enumerate(all_inst_buckets):
                                        sm_rank_of_pkey[pk_r] = r_idx
                                    # Exact affine block progression across complete blocks:
                                    # r0(rank) == origin + rank * block_stride handles contiguous
                                    # and uniform-gap blocks even when adjacent slices are incomplete.
                                    complete_pts = sorted(
                                        (sm_rank_of_pkey[pk], int(b[0][0].instance_number))
                                        for pk, b in full_indexed
                                        if pk in sm_rank_of_pkey
                                    )
                                    if len(complete_pts) >= 2:
                                        rk0, st0 = complete_pts[0]
                                        rk1, st1 = complete_pts[-1]
                                        if rk1 > rk0 and (st1 - st0) % (rk1 - rk0) == 0:
                                            stride_c = (st1 - st0) // (rk1 - rk0)
                                            origin_c = st0 - rk0 * stride_c
                                            if stride_c > (k_rep - 1) * step_cand and all(
                                                st == origin_c + rk * stride_c
                                                for rk, st in complete_pts
                                            ):
                                                sm_affine = (origin_c, stride_c)
                                    if len(ranges_sorted) >= 2:
                                        gaps_between = [
                                            float(ranges_sorted[j + 1][0] - ranges_sorted[j][1])
                                            for j in range(len(ranges_sorted) - 1)
                                        ]
                                        sm_inter_gap = float(np.median(gaps_between))
                        if sm_step is None:
                            meds = [
                                float(np.median([b[vi][0].instance_number for _, b in full_indexed]))
                                for vi in range(k_rep)
                            ]
                            if meds[-1] - meds[0] >= 0.5 * len(pos_buckets):
                                # Volume-major ordering: track per-volume [min, max] intervals
                                # and linear per-slice rank slope so interior, terminal, and
                                # interleaved slices align by constant within-volume offset.
                                vol_inst_meds = meds
                                vol_lo = [
                                    int(min(b[vi][0].instance_number for _, b in full_indexed))
                                    for vi in range(k_rep)
                                ]
                                vol_hi = [
                                    int(max(b[vi][0].instance_number for _, b in full_indexed))
                                    for vi in range(k_rep)
                                ]
                                vol_intervals_disjoint = k_rep >= 2 and all(
                                    vol_lo[vi + 1] > vol_hi[vi] for vi in range(k_rep - 1)
                                )
                                vol_slice_order_consistent = (
                                    len(full_indexed) >= 2
                                    and all(
                                        len({int(b[vi][0].instance_number) for _, b in full_indexed}) == len(full_indexed)
                                        for vi in range(k_rep)
                                    )
                                    and len({
                                        tuple(
                                            pk
                                            for pk, _ in sorted(
                                                full_indexed, key=lambda item: int(item[1][vi][0].instance_number)
                                            )
                                        )
                                        for vi in range(k_rep)
                                    }) == 1
                                )
                                obs_insts = [
                                    int(it[0].instance_number)
                                    for b in sorted_buckets.values()
                                    for it in b
                                    if it[0].instance_number is not None
                                ]
                                min_obs_inst = min(obs_insts) if obs_insts else None
                                full_ranks = np.asarray([float(pkey_rank[pk]) for pk, _ in full_indexed], dtype=np.float64)
                                vm_med_rank = float(np.median(full_ranks))
                                if full_ranks.size >= 2 and float(np.ptp(full_ranks)) > 0.0:
                                    dr = np.diff(full_ranks)
                                    slopes_vm: list[float] = []
                                    for vi in range(k_rep):
                                        vals_vi = np.asarray(
                                            [float(b[vi][0].instance_number) for _, b in full_indexed],
                                            dtype=np.float64,
                                        )
                                        slopes_vm.append(float(np.median(np.diff(vals_vi) / dr)))
                                    cand_slope = float(np.median(slopes_vm))
                                    # Accept linear slice-offset model if residuals across complete slices <= 1.0
                                    if all(
                                        float(
                                            np.max(
                                                np.abs(
                                                    np.asarray(
                                                        [float(b[vi][0].instance_number) for _, b in full_indexed],
                                                        dtype=np.float64,
                                                    )
                                                    - (meds[vi] + cand_slope * (full_ranks - vm_med_rank))
                                                )
                                            )
                                        )
                                        <= 1.0
                                        for vi in range(k_rep)
                                    ):
                                        vm_slice_slope = cand_slope

                    def _dp_assign(
                        inst_vals: list[float],
                        target_vals: list[float],
                        allowed: list[list[bool]] | None = None,
                    ) -> tuple[list[int], float]:
                        m_len_i = len(inst_vals)
                        k_len_i = len(target_vals)
                        inf_c_i = float("inf")
                        dp_i = [[inf_c_i] * (k_len_i + 1) for _ in range(m_len_i + 1)]
                        choice_i = [[False] * (k_len_i + 1) for _ in range(m_len_i + 1)]
                        for j_i in range(k_len_i + 1):
                            dp_i[0][j_i] = 0.0
                        for i_i in range(1, m_len_i + 1):
                            iv_i = inst_vals[i_i - 1]
                            allow_row = allowed[i_i - 1] if allowed is not None else None
                            for j_i in range(i_i, k_len_i + 1):
                                sc_i = dp_i[i_i][j_i - 1]
                                if allow_row is not None and not allow_row[j_i - 1]:
                                    tc_i = inf_c_i
                                else:
                                    tc_i = dp_i[i_i - 1][j_i - 1] + abs(iv_i - target_vals[j_i - 1])
                                if tc_i < inf_c_i and tc_i <= sc_i:
                                    dp_i[i_i][j_i] = tc_i
                                    choice_i[i_i][j_i] = True
                                else:
                                    dp_i[i_i][j_i] = sc_i
                        slots_i: list[int] = []
                        ci_i, cj_i = m_len_i, k_len_i
                        while ci_i > 0 and cj_i > 0:
                            if choice_i[ci_i][cj_i]:
                                slots_i.append(cj_i - 1)
                                ci_i -= 1
                                cj_i -= 1
                            else:
                                cj_i -= 1
                        slots_i.reverse()
                        return slots_i, dp_i[m_len_i][k_len_i]

                    vm_ambig_warned = False
                    sm_ambig_warned = False
                    fallback_ambig_warned = False
                    vol_items: list[list[tuple[FrameRecord, np.ndarray]]] = [[] for _ in range(k_rep)]
                    for pkey in sorted_pkeys:
                        b_sorted = sorted_buckets[pkey]
                        has_missing_inst = any(it[0].instance_number is None for it in b_sorted)
                        if len(b_sorted) == k_rep and not has_missing_inst:
                            for vol_i in range(k_rep):
                                vol_items[vol_i].append(b_sorted[vol_i])
                        else:
                            b_numbered = [it for it in b_sorted if it[0].instance_number is not None]
                            b_unnumbered = [it for it in b_sorted if it[0].instance_number is None]
                            expected_insts: list[float] | None = None
                            direct_slots: list[int] | None = None
                            if vol_inst_meds is not None and b_numbered:
                                if vol_intervals_disjoint:
                                    b_vals = [float(it[0].instance_number) for it in b_numbered]
                                    # Exact count (capped at 2) of strictly increasing volume assignments
                                    # consistent with disjoint complete-volume intervals [vol_lo, vol_hi]
                                    # with zero assumptions about within-volume slice ordering.
                                    dp_ways = [0] * k_rep
                                    dp_prev: list[list[int]] = [[-1] * k_rep for _ in range(len(b_vals))]
                                    for i_w, xv in enumerate(b_vals):
                                        new_ways = [0] * k_rep
                                        pref = 1 if i_w == 0 else 0
                                        pref_src = -1
                                        for vi in range(k_rep):
                                            if (vi == 0 or xv > float(vol_hi[vi - 1])) and (
                                                vi == k_rep - 1 or xv < float(vol_lo[vi + 1])
                                            ):
                                                if pref > 0:
                                                    new_ways[vi] = min(2, pref)
                                                    dp_prev[i_w][vi] = pref_src
                                            if i_w > 0 and dp_ways[vi] > 0:
                                                pref = min(2, pref + dp_ways[vi])
                                                pref_src = vi
                                        dp_ways = new_ways
                                    n_vol_order_valid = min(2, sum(dp_ways))
                                    if n_vol_order_valid == 1:
                                        end_v = next(vi for vi, w in enumerate(dp_ways) if w > 0)
                                        u_slots = [0] * len(b_vals)
                                        cur_v = end_v
                                        for i_w in range(len(b_vals) - 1, -1, -1):
                                            u_slots[i_w] = cur_v
                                            cur_v = dp_prev[i_w][cur_v]
                                        direct_slots = u_slots
                                    else:
                                        if not vm_ambig_warned:
                                            vm_ambig_warned = True
                                            warnings_list.append(
                                                "Ambiguous volume-major InstanceNumber alignment for incomplete slice(s); "
                                                "dropped-volume attribution is best-effort."
                                            )
                                        # Best-effort assignment: prefer unique slice-order-preserving regime
                                        # when complete slices share a consistent per-volume slice order, else
                                        # ranked constant-offset DP.
                                        valid_regimes: list[list[int]] = []
                                        if vol_slice_order_consistent:
                                            for r_mode in ("before", "inside", "after"):
                                                r_slots: list[int] = []
                                                r_ok = True
                                                for xv in b_vals:
                                                    found_v: int | None = None
                                                    for vi in range(k_rep):
                                                        if r_mode == "before":
                                                            m_ok = xv < float(vol_lo[vi]) and (
                                                                vi == 0 or xv > float(vol_hi[vi - 1])
                                                            )
                                                        elif r_mode == "inside":
                                                            m_ok = float(vol_lo[vi]) <= xv <= float(vol_hi[vi])
                                                        else:
                                                            m_ok = xv > float(vol_hi[vi]) and (
                                                                vi == k_rep - 1 or xv < float(vol_lo[vi + 1])
                                                            )
                                                        if m_ok:
                                                            found_v = vi
                                                            break
                                                    if found_v is None or (r_slots and found_v <= r_slots[-1]):
                                                        r_ok = False
                                                        break
                                                    r_slots.append(found_v)
                                                if r_ok:
                                                    valid_regimes.append(r_slots)
                                        if vol_slice_order_consistent and len(valid_regimes) == 1:
                                            direct_slots = valid_regimes[0]
                                        else:
                                            delta_counts: dict[float, int] = {}
                                            for inst_v in b_vals:
                                                matched_v = False
                                                for vi in range(k_rep):
                                                    if vol_lo[vi] <= inst_v <= vol_hi[vi]:
                                                        d_c = inst_v - float(vol_lo[vi])
                                                        delta_counts[d_c] = delta_counts.get(d_c, 0) + 1
                                                        matched_v = True
                                                        break
                                                if not matched_v:
                                                    if inst_v < vol_lo[0]:
                                                        d_c = inst_v - float(vol_lo[0])
                                                        delta_counts[d_c] = delta_counts.get(d_c, 0) + 1
                                                    elif inst_v > vol_hi[-1]:
                                                        d_c = inst_v - float(vol_lo[-1])
                                                        delta_counts[d_c] = delta_counts.get(d_c, 0) + 1
                                                    else:
                                                        for vi in range(k_rep - 1):
                                                            if vol_hi[vi] < inst_v < vol_lo[vi + 1]:
                                                                d_a = inst_v - float(vol_lo[vi])
                                                                d_b = inst_v - float(vol_lo[vi + 1])
                                                                delta_counts[d_a] = delta_counts.get(d_a, 0) + 1
                                                                delta_counts[d_b] = delta_counts.get(d_b, 0) + 1
                                                                break
                                            cand_deltas = [
                                                d
                                                for d, _ in sorted(
                                                    delta_counts.items(), key=lambda kv: (-kv[1], kv[0])
                                                )[:16]
                                            ]
                                            slope_delta: float | None = None
                                            if vm_slice_slope is not None and pkey in pkey_rank:
                                                slope_delta = float(
                                                    vol_inst_meds[0]
                                                    + vm_slice_slope * (float(pkey_rank[pkey]) - vm_med_rank)
                                                    - float(vol_lo[0])
                                                )
                                                if all(abs(slope_delta - d) > 1e-6 for d in cand_deltas):
                                                    cand_deltas.append(slope_delta)
                                            min_floor = (
                                                1.0
                                                if (min_obs_inst is not None and min_obs_inst >= 1)
                                                else (0.0 if min_obs_inst == 0 else float("-inf"))
                                            )
                                            allowed_vm: list[list[bool]] | None = (
                                                [
                                                    [
                                                        (vi == 0 or xv > float(vol_hi[vi - 1]))
                                                        and (vi == k_rep - 1 or xv < float(vol_lo[vi + 1]))
                                                        for vi in range(k_rep)
                                                    ]
                                                    for xv in b_vals
                                                ]
                                                if n_vol_order_valid > 0
                                                else None
                                            )
                                            best_key: tuple[int, float, int, int, int, float, float, float] | None = None
                                            best_slots: list[int] | None = None
                                            for d_c in cand_deltas:
                                                pred = [float(vol_lo[vi]) + d_c for vi in range(k_rep)]
                                                slots_c, dp_c = _dp_assign(b_vals, pred, allowed=allowed_vm)
                                                pred_viol = sum(
                                                    1
                                                    for vi in range(k_rep)
                                                    if (vi > 0 and pred[vi] <= float(vol_hi[vi - 1]))
                                                    or (vi < k_rep - 1 and pred[vi] >= float(vol_lo[vi + 1]))
                                                )
                                                obs_viol = sum(
                                                    1
                                                    for inst_v, s_i in zip(b_vals, slots_c)
                                                    if (s_i > 0 and inst_v <= float(vol_hi[s_i - 1]))
                                                    or (s_i < k_rep - 1 and inst_v >= float(vol_lo[s_i + 1]))
                                                )
                                                slope_exact = (
                                                    0
                                                    if (slope_delta is not None and abs(d_c - slope_delta) <= 1.0)
                                                    else 1
                                                )
                                                inv_orig = 1 if min(pred) < min_floor else 0
                                                iv_dist = sum(
                                                    max(0.0, float(vol_lo[vi]) - pred[vi], pred[vi] - float(vol_hi[vi]))
                                                    for vi in range(k_rep)
                                                )
                                                s_dist = round(abs(d_c - slope_delta), 6) if slope_delta is not None else 0.0
                                                if min_obs_inst is not None and min_obs_inst >= 1:
                                                    orig_hit = 0 if min(float(min_obs_inst), min(pred)) == 1.0 else 1
                                                elif min_obs_inst == 0:
                                                    orig_hit = 0 if min(float(min_obs_inst), min(pred)) == 0.0 else 1
                                                else:
                                                    orig_hit = 0
                                                key = (
                                                    pred_viol + obs_viol,
                                                    round(dp_c, 6),
                                                    slope_exact,
                                                    inv_orig,
                                                    orig_hit,
                                                    round(iv_dist, 6),
                                                    s_dist,
                                                    abs(d_c),
                                                )
                                                if best_key is None or key < best_key:
                                                    best_key = key
                                                    best_slots = slots_c
                                            assert best_slots is not None
                                            direct_slots = best_slots
                                elif vm_slice_slope is not None and pkey in pkey_rank:
                                    off_vm = vm_slice_slope * (float(pkey_rank[pkey]) - vm_med_rank)
                                    expected_insts = [m_v + off_vm for m_v in vol_inst_meds]
                                else:
                                    expected_insts = vol_inst_meds
                            elif sm_step is not None and b_numbered:
                                b_insts = [int(it[0].instance_number) for it in b_numbered]
                                unique_insts = len(set(b_insts)) == len(b_insts)
                                base_s: int | None = None
                                if unique_insts and sm_affine is not None and pkey in sm_rank_of_pkey:
                                    cand_aff = sm_affine[0] + sm_rank_of_pkey[pkey] * sm_affine[1]
                                    if all(
                                        (inst - cand_aff) % sm_step == 0
                                        and 0 <= (inst - cand_aff) // sm_step < k_rep
                                        for inst in b_insts
                                    ):
                                        base_s = cand_aff
                                if base_s is None:
                                    # Irregular inter-block numbering gaps: fit [cand_lo, cand_lo + full_span]
                                    # between immediate neighboring blocks (complete or incomplete).
                                    total_span = b_insts[-1] - b_insts[0]
                                    full_span = (k_rep - 1) * sm_step
                                    all_step_aligned = all((inst - b_insts[0]) % sm_step == 0 for inst in b_insts)
                                    if total_span == full_span and all_step_aligned and unique_insts:
                                        base_s = b_insts[0]
                                    else:
                                        prev_end = max((r1 for _, r1, pk_r in sm_all_ranges if pk_r != pkey and r1 < b_insts[0]), default=None)
                                        next_start = min((r0 for r0, _, pk_r in sm_all_ranges if pk_r != pkey and r0 > b_insts[-1]), default=None)
                                        max_shift = k_rep - len(b_insts)
                                        best_base = b_insts[0]
                                        best_pen = float("inf")
                                        valid_cands = 0
                                        for sh in range(max_shift + 1):
                                            cand_lo = b_insts[0] - sh * sm_step
                                            cand_hi = cand_lo + full_span
                                            if cand_hi < b_insts[-1]:
                                                continue
                                            if prev_end is not None and cand_lo <= prev_end:
                                                continue
                                            if next_start is not None and cand_hi >= next_start:
                                                continue
                                            valid_cands += 1
                                            pen = 0.0
                                            if prev_end is not None and sm_inter_gap > 0:
                                                pen += abs((cand_lo - prev_end) - sm_inter_gap)
                                            if next_start is not None and sm_inter_gap > 0:
                                                pen += abs((next_start - cand_hi) - sm_inter_gap)
                                            if pen < best_pen:
                                                best_pen = pen
                                                best_base = cand_lo
                                        base_s = best_base
                                        if (valid_cands != 1 or not all_step_aligned or not unique_insts) and not sm_ambig_warned:
                                            sm_ambig_warned = True
                                            warnings_list.append(
                                                "Ambiguous slice-major InstanceNumber alignment across irregular inter-block gaps; "
                                                "dropped-volume attribution for incomplete slice(s) is best-effort."
                                            )
                                expected_insts = [float(base_s + vi * sm_step) for vi in range(k_rep)]
                            if (direct_slots is not None or expected_insts is not None) and b_numbered:
                                # Monotonic minimum-cost assignment of numbered frames to k_rep volumes,
                                # followed by filling remaining empty slots with any unnumbered frame(s).
                                if direct_slots is not None:
                                    slots_best = direct_slots
                                else:
                                    assert expected_insts is not None
                                    slots_best, _ = _dp_assign(
                                        [float(it[0].instance_number) for it in b_numbered],
                                        expected_insts,
                                    )
                                used_vols: set[int] = set()
                                for vol_i, it in zip(slots_best, b_numbered):
                                    vol_items[vol_i].append(it)
                                    used_vols.add(vol_i)
                                if b_unnumbered:
                                    free_vols = [vi for vi in range(k_rep) if vi not in used_vols]
                                    for vol_i, it in zip(free_vols, b_unnumbered):
                                        vol_items[vol_i].append(it)
                            else:
                                if not fallback_ambig_warned:
                                    fallback_ambig_warned = True
                                    warnings_list.append(
                                        "Ambiguous temporal volume alignment for incomplete slice(s) with missing or irregular InstanceNumber; "
                                        "dropped-volume attribution is best-effort."
                                    )
                                for vol_i, it in enumerate(b_sorted):
                                    vol_items[vol_i].append(it)

                    any_align_ambig = vm_ambig_warned or sm_ambig_warned or fallback_ambig_warned
                    if missing_inst_in_slice and any_align_ambig:
                        order_desc = (
                            "ordered by InstanceNumber (with best-effort fallback where InstanceNumber was missing "
                            "and best-effort volume attribution where alignment was ambiguous)"
                        )
                    elif missing_inst_in_slice:
                        order_desc = "ordered by InstanceNumber (with best-effort fallback where InstanceNumber was missing)"
                    elif any_align_ambig:
                        order_desc = "ordered by InstanceNumber (with best-effort volume attribution where alignment was ambiguous)"
                    else:
                        order_desc = "ordered by InstanceNumber"
                    warnings_list.append(
                        f"DICOM group {gk} repeated slice positions up to {k_rep}x with distinct pixel data; "
                        f"split into {k_rep} temporal volumes {order_desc}."
                    )
                    for vol_i in range(k_rep):
                        sub_gk = (*gk, vol_i)
                        sub_items = [
                            (FrameRecord(**{**r_old.__dict__, "group_key": sub_gk}), a_old)
                            for r_old, a_old in vol_items[vol_i]
                        ]
                        groups[sub_gk] = sub_items
                        group_bvals[sub_gk] = group_bvals.get(gk)
                        group_echoes[sub_gk] = group_echoes.get(gk)
                        group_echo_nums[sub_gk] = group_echo_nums.get(gk)
                        group_components[sub_gk] = group_components.get(gk, "UNKNOWN")
                    continue
        groups[gk] = items

    # Step A1: Explicit DICOM component separation BEFORE reference orientation, 2D shape check,
    # and echo selection so discarded PHASE/REAL/FIELD_MAP frames with different orientation or
    # matrix dimensions can never corrupt or reject the MAGNITUDE stack.
    sorted_group_keys = sorted(groups.keys())
    non_mag_labels = {"PHASE", "REAL", "IMAGINARY", "FIELD_MAP"}
    comps_all = [group_components.get(gk, "UNKNOWN") for gk in sorted_group_keys]
    explicit_mag_keys = [gk for gk, c in zip(sorted_group_keys, comps_all) if c == "MAGNITUDE"]
    explicit_non_mag = [c for c in comps_all if c in non_mag_labels]
    if explicit_mag_keys and explicit_non_mag:
        n_dropped = len(sorted_group_keys) - len(explicit_mag_keys)
        warnings_list.append(
            f"Mixed DICOM image components detected ({sorted(set(comps_all))}); "
            f"separated {n_dropped} non-magnitude volume(s) and running magnitude QC on {len(explicit_mag_keys)} MAGNITUDE volume(s)."
        )
        sorted_group_keys = explicit_mag_keys
    elif not explicit_mag_keys and any(c == "UNKNOWN" for c in comps_all) and explicit_non_mag:
        keep_keys = [gk for gk, c in zip(sorted_group_keys, comps_all) if c not in non_mag_labels]
        if keep_keys:
            n_dropped = len(sorted_group_keys) - len(keep_keys)
            warnings_list.append(
                f"Separated {n_dropped} explicitly labeled non-magnitude DICOM volume(s) ({sorted(set(explicit_non_mag))}); "
                f"running magnitude QC on {len(keep_keys)} remaining volume(s)."
            )
            sorted_group_keys = keep_keys

    # Step B: Multi-echo / --echo selection BEFORE reference orientation, 2D shape check, and
    # slice-count checks. Uses exact 4-decimal EchoTime keys when ALL groups carry EchoTime,
    # EchoNumbers when ALL groups carry EchoNumbers, or composite (EchoNumbers, EchoTime) when partial.
    g_te_vals = [group_echoes.get(gk) for gk in sorted_group_keys]
    g_en_vals = [group_echo_nums.get(gk) for gk in sorted_group_keys]
    all_have_te = all(e is not None for e in g_te_vals)
    all_have_en = all(en is not None for en in g_en_vals)
    if all_have_te:
        echo_key_mode = "te"
        group_echo_keys: list[Any] = [round(float(e), 4) for e in g_te_vals]
        distinct_echo_keys = sorted(set(group_echo_keys))
    elif all_have_en:
        echo_key_mode = "en"
        group_echo_keys = [int(en) for en in g_en_vals]
        distinct_echo_keys = sorted(set(group_echo_keys))
    elif any(e is not None or en is not None for e, en in zip(g_te_vals, g_en_vals)):
        echo_key_mode = "composite"
        group_echo_keys = [
            (
                int(en) if en is not None else 10**9,
                round(float(e), 4) if e is not None else float("inf"),
            )
            for e, en in zip(g_te_vals, g_en_vals)
        ]
        distinct_echo_keys = sorted(set(group_echo_keys))
    else:
        echo_key_mode = "none"
        group_echo_keys = []
        distinct_echo_keys = []
    n_distinct_echoes = len(distinct_echo_keys)

    if echo_index is not None:
        if n_distinct_echoes == 0:
            raise InputLoadError(
                f"--echo {echo_index} requested, but DICOM series has no EchoTime or EchoNumbers metadata."
            )
        if echo_index > n_distinct_echoes:
            avail_desc = (
                f"{distinct_echo_keys} ms"
                if echo_key_mode == "te"
                else (f"echo numbers {distinct_echo_keys}" if echo_key_mode == "en" else f"{distinct_echo_keys}")
            )
            raise InputLoadError(
                f"--echo {echo_index} out of range for DICOM series with {n_distinct_echoes} echo(es) ({avail_desc})."
            )
        target_key = distinct_echo_keys[echo_index - 1]
        sorted_group_keys = [
            gk for gk, ek in zip(sorted_group_keys, group_echo_keys) if ek == target_key
        ]
        if echo_key_mode == "te":
            warnings_list.append(
                f"Selected echo {echo_index}/{n_distinct_echoes} (TE={target_key:g} ms, {len(sorted_group_keys)} volume(s))."
            )
        elif echo_key_mode == "en":
            warnings_list.append(
                f"Selected echo {echo_index}/{n_distinct_echoes} (EchoNumbers={target_key}, {len(sorted_group_keys)} volume(s))."
            )
        else:
            warnings_list.append(
                f"Selected echo {echo_index}/{n_distinct_echoes} (key={target_key}, {len(sorted_group_keys)} volume(s))."
            )
    elif n_distinct_echoes > 1:
        avail_desc = (
            f"{distinct_echo_keys} ms"
            if echo_key_mode == "te"
            else (f"echo numbers {distinct_echo_keys}" if echo_key_mode == "en" else f"{distinct_echo_keys}")
        )
        warnings_list.append(
            f"Multi-echo DICOM series detected with {n_distinct_echoes} distinct echoes ({avail_desc}); "
            "evaluating temporal checks separately per echo and using the shortest echo for structural reference "
            "(pass --echo <1..N> to isolate a single echo)."
        )

    # Establish ONE series-wide reference orientation from the earliest oriented frame in SELECTED groups
    series_ref_r: np.ndarray | None = None
    series_ref_c: np.ndarray | None = None
    series_ref_n: np.ndarray | None = None
    for gk in sorted_group_keys:
        for r, _ in groups[gk]:
            if r.has_iop and r.row_vec is not None and r.col_vec is not None and r.normal is not None:
                series_ref_r = np.asarray(r.row_vec, dtype=np.float64)
                series_ref_c = np.asarray(r.col_vec, dtype=np.float64)
                series_ref_n = np.asarray(r.normal, dtype=np.float64)
                break
        if series_ref_n is not None:
            break

    # Re-project selected frames onto the single reference normal and sort deterministically
    for gk in sorted_group_keys:
        reproj_items: list[tuple[FrameRecord, np.ndarray]] = []
        for r, arr in groups[gk]:
            if series_ref_n is not None and r.position_mm is not None:
                p_val = float(np.dot(series_ref_n, np.asarray(r.position_mm, dtype=np.float64)))
                r = FrameRecord(**{**r.__dict__, "projected_pos_mm": p_val})
            reproj_items.append((r, arr))

        reproj_items.sort(
            key=lambda it: (
                it[0].projected_pos_mm if it[0].projected_pos_mm is not None else float("inf"),
                it[0].instance_number if it[0].instance_number is not None else 10**9,
                it[0].source_file,
                it[0].frame_index,
            )
        )
        groups[gk] = reproj_items

    shapes_2d = {(arr.shape[0], arr.shape[1]) for gk in sorted_group_keys for _, arr in groups[gk]}
    if len(shapes_2d) > 1:
        raise InputLoadError(f"Inconsistent 2D frame matrix shapes in DICOM series: {sorted(shapes_2d)}")

    # Step A2: Untagged fallback when no DICOM component tags existed at all
    if not explicit_mag_keys and not explicit_non_mag and len(sorted_group_keys) > 1:
        pre_counts = [len(groups[gk]) for gk in sorted_group_keys]
        if len(set(pre_counts)) == 1:
            mag_keys = [
                gk
                for gk in sorted_group_keys
                if not _is_signed_non_magnitude_volume(np.stack([arr for _, arr in groups[gk]], axis=2))
            ]
            if 0 < len(mag_keys) < len(sorted_group_keys):
                n_dropped = len(sorted_group_keys) - len(mag_keys)
                warnings_list.append(
                    f"Mixed magnitude and signed phase/fieldmap volumes detected in DICOM series; "
                    f"separated {n_dropped} signed non-magnitude volume(s) and running magnitude QC on {len(mag_keys)} magnitude volume(s)."
                )
                sorted_group_keys = mag_keys

    kept_comps = {group_components.get(gk, "UNKNOWN") for gk in sorted_group_keys}
    non_mag_kept = kept_comps & non_mag_labels
    if non_mag_kept and len(non_mag_kept) == len(kept_comps):
        selected_component = sorted(non_mag_kept)[0]
        non_magnitude_component: str | None = selected_component
        warnings_list.append(
            f"DICOM series contains only non-magnitude component ({selected_component}); "
            "magnitude-domain QC checks (local_noise, local_blur, local_signal_void, pe_ghosting, local_gibbs) are unavailable."
        )
    else:
        selected_component = "MAGNITUDE" if ("MAGNITUDE" in kept_comps or kept_comps == {"UNKNOWN"}) else sorted(kept_comps)[0]
        non_magnitude_component = None

    # Collect selected frames for geometry and header checks
    all_records: list[FrameRecord] = [r for gk in sorted_group_keys for r, _ in groups[gk]]
    counts_per_group = [len(groups[gk]) for gk in sorted_group_keys]
    if len(sorted_group_keys) > 1 and len(set(counts_per_group)) > 1:
        ref_gk = max(sorted_group_keys, key=lambda gk: (len(groups[gk]), -sorted_group_keys.index(gk)))
    else:
        ref_gk = sorted_group_keys[0]
    ref_group = groups[ref_gk]
    ref_positions = [r.projected_pos_mm for r, _ in ref_group if r.projected_pos_mm is not None]
    first_rec = ref_group[0][0]

    # Full 3D geometry check: orientation, pixel spacing, within-group collinearity, and cross-group alignment
    geometry_consistent = True
    if not all(r.has_ipp and r.has_iop for r in all_records):
        geometry_consistent = False

    if series_ref_r is not None and series_ref_c is not None:
        for r in all_records:
            if r.row_vec is None or r.col_vec is None:
                geometry_consistent = False
                break
            cos_r = float(np.dot(series_ref_r, np.asarray(r.row_vec, dtype=np.float64)))
            cos_c = float(np.dot(series_ref_c, np.asarray(r.col_vec, dtype=np.float64)))
            if cos_r < 0.999 or cos_c < 0.999:
                geometry_consistent = False
                warnings_list.append("Inconsistent ImageOrientationPatient (row/col vectors) across DICOM frames.")
                break

    series_ps_vals = [r.pixel_spacing_mm for r in all_records if r.pixel_spacing_mm is not None]
    if not series_ps_vals:
        geometry_consistent = False
        warnings_list.append("PixelSpacing is missing on all DICOM frames.")
        ref_ps_tuple: tuple[float, float] = (1.0, 1.0)
    else:
        ref_ps_tuple = series_ps_vals[0]
        ref_ps = np.asarray(ref_ps_tuple, dtype=np.float64)
        for r in all_records:
            if r.pixel_spacing_mm is None or float(np.max(np.abs(np.asarray(r.pixel_spacing_mm) - ref_ps))) > 1e-3:
                geometry_consistent = False
                warnings_list.append("Missing or inconsistent PixelSpacing across DICOM frames.")
                break

    # Check within-group in-plane origin collinearity along series_ref_n
    if series_ref_n is not None:
        for gk in sorted_group_keys:
            g_recs = [r for r, _ in groups[gk] if r.position_mm is not None]
            for i in range(len(g_recs) - 1):
                dp = np.asarray(g_recs[i + 1].position_mm, dtype=np.float64) - np.asarray(
                    g_recs[i].position_mm, dtype=np.float64
                )
                proj_step = float(np.dot(dp, series_ref_n))
                inplane_drift = float(np.linalg.norm(dp - proj_step * series_ref_n))
                if inplane_drift > 0.1:
                    geometry_consistent = False
                    warnings_list.append(
                        f"DICOM group {gk} has in-plane slice origin shift ({inplane_drift:.3f} mm) between consecutive slices."
                    )
                    break

    # Verify full 3D spatial coordinate alignment across equal-length multi-volume groups
    groups_aligned = True
    if len(sorted_group_keys) > 1 and len(set(counts_per_group)) == 1:
        ref_3d = [r.position_mm for r, _ in ref_group]
        for gk in sorted_group_keys[1:]:
            g_recs = [r for r, _ in groups[gk]]
            if any(p is None for p in ref_3d) or any(r.position_mm is None for r in g_recs):
                groups_aligned = False
                continue
            max_3d_err = max(
                float(np.linalg.norm(np.asarray(r.position_mm, dtype=np.float64) - np.asarray(p0, dtype=np.float64)))
                for r, p0 in zip(g_recs, ref_3d)
            )
            if max_3d_err > 0.1:
                groups_aligned = False
                warnings_list.append(
                    f"DICOM group {gk} 3D slice positions diverge from reference group {sorted_group_keys[0]} (max {max_3d_err:.3f} mm)."
                )

    if len(sorted_group_keys) == 1:
        data = np.stack([arr for _, arr in ref_group], axis=2)
    elif len(set(counts_per_group)) == 1:
        vols = [np.stack([arr for _, arr in groups[gk]], axis=2) for gk in sorted_group_keys]
        data = vols[0] if len(vols) == 1 else np.stack(vols, axis=3)
    else:
        warnings_list.append(
            f"Unequal slice counts across DICOM temporal/echo groups {counts_per_group}; "
            f"stacking largest group ({len(ref_group)} slices) for image-level checks while preserving all frames for header checks."
        )
        data = np.stack([arr for _, arr in ref_group], axis=2)

    diffs = np.diff(ref_positions) if len(ref_positions) >= 2 else np.array([], dtype=np.float64)
    pos_diffs = diffs[diffs > 1e-3]
    inferred_spacing = float(np.median(pos_diffs)) if pos_diffs.size > 0 else None

    row_sp, col_sp = ref_ps_tuple
    slice_thickness = first_rec.slice_thickness_mm
    sbs_pos = first_rec.spacing_between_slices_mm if (first_rec.spacing_between_slices_mm is not None and first_rec.spacing_between_slices_mm > 0) else None
    slice_spacing = inferred_spacing or sbs_pos or (slice_thickness if (slice_thickness and slice_thickness > 0) else None) or 1.0

    grid_regular = groups_aligned and geometry_consistent and (len(set(counts_per_group)) == 1)
    if len(ref_positions) != len(ref_group):
        grid_regular = False
    if diffs.size > 0:
        if inferred_spacing is None or inferred_spacing <= 0:
            grid_regular = False
        elif np.any(np.abs(diffs - inferred_spacing) > 0.05 * inferred_spacing):
            grid_regular = False

    # Construct LPS->RAS affine from FrameRecord (works identically for Enhanced MR and classic DICOM!)
    affine = np.eye(4, dtype=np.float64)
    if first_rec.row_vec is not None and first_rec.col_vec is not None and first_rec.position_mm is not None:
        r_vec = np.asarray(first_rec.row_vec, dtype=np.float64)
        c_vec = np.asarray(first_rec.col_vec, dtype=np.float64)
        n_vec = np.asarray(first_rec.normal, dtype=np.float64)
        lps_to_ras = np.diag([-1.0, -1.0, 1.0])
        affine[:3, 0] = lps_to_ras @ (c_vec * row_sp)
        affine[:3, 1] = lps_to_ras @ (r_vec * col_sp)
        affine[:3, 2] = lps_to_ras @ (n_vec * slice_spacing)
        affine[:3, 3] = lps_to_ras @ np.asarray(first_rec.position_mm, dtype=np.float64)
    else:
        affine[0, 0] = row_sp
        affine[1, 1] = col_sp
        affine[2, 2] = slice_spacing

    # Extract DICOM protocol metadata strictly from the SELECTED frame/file (after component
    # separation and --echo selection) so discarded PHASE or unselected-echo frames never leak
    # InPlanePhaseEncodingDirection, EchoTimeMs, or other acquisition tags into QC/conformance.
    sel_fpath = Path(first_rec.source_path) if first_rec.source_path else None
    if sel_fpath is not None:
        try:
            meta_ds = pydicom.dcmread(str(sel_fpath), stop_before_pixels=True, force=False)
        except Exception:
            meta_ds = first_ds
    else:
        meta_ds = first_ds

    sel_enhanced_meta: dict[str, Any] = {}
    if _is_enhanced_mr(meta_ds):
        shared_seq_m = getattr(meta_ds, "SharedFunctionalGroupsSequence", None)
        shared_m = shared_seq_m[0] if shared_seq_m and len(shared_seq_m) > 0 else None
        pffg_m = getattr(meta_ds, "PerFrameFunctionalGroupsSequence", None)
        pf_sel = (
            pffg_m[first_rec.frame_index]
            if pffg_m is not None and 0 <= first_rec.frame_index < len(pffg_m)
            else None
        )
        tr_fg = _safe_float(_extract_fg_value(pf_sel, shared_m, "MRTimingAndRelatedParametersSequence", "RepetitionTime"))
        fa_fg = _safe_float(_extract_fg_value(pf_sel, shared_m, "MRTimingAndRelatedParametersSequence", "FlipAngle"))
        te_fg = _safe_float(_extract_fg_value(pf_sel, shared_m, "MREchoSequence", "EffectiveEchoTime"))
        ti_fg = _safe_float(_extract_fg_value(pf_sel, shared_m, "MRModifierSequence", "InversionTimes"))
        pe_fg = _extract_fg_value(pf_sel, shared_m, "MRFOVGeometrySequence", "InPlanePhaseEncodingDirection")
        if tr_fg is not None:
            sel_enhanced_meta["RepetitionTimeMs"] = tr_fg
        if te_fg is not None:
            sel_enhanced_meta["EchoTimeMs"] = te_fg
        if ti_fg is not None:
            sel_enhanced_meta["InversionTimeMs"] = ti_fg
        if fa_fg is not None:
            sel_enhanced_meta["FlipAngle"] = fa_fg
        if pe_fg is not None:
            sel_enhanced_meta["InPlanePhaseEncodingDirection"] = str(pe_fg).strip().upper()
    elif enhanced_meta and meta_ds is first_ds:
        sel_enhanced_meta = enhanced_meta

    pe_raw = sel_enhanced_meta.get("InPlanePhaseEncodingDirection") or str(
        getattr(meta_ds, "InPlanePhaseEncodingDirection", "")
    ).strip().upper()

    modality_str = str(getattr(meta_ds, "Modality", "")).strip().upper()
    if modality_str and modality_str != "MR":
        warnings_list.append(
            f"Non-MR DICOM Modality={modality_str!r} detected; protoqc checks assume MR magnitude contrast."
        )

    selected_te_ms = group_echoes.get(ref_gk)
    metadata: dict[str, Any] = {
        "SeriesInstanceUID": selected_uid,
        "Modality": modality_str,
        "SeriesDescription": str(getattr(meta_ds, "SeriesDescription", "")),
        "ProtocolName": str(getattr(meta_ds, "ProtocolName", "")),
        "Manufacturer": str(getattr(meta_ds, "Manufacturer", "")),
        "MagneticFieldStrength": _safe_float(getattr(meta_ds, "MagneticFieldStrength", None)),
        "RepetitionTimeMs": _first_not_none(
            sel_enhanced_meta.get("RepetitionTimeMs"),
            _safe_float(getattr(meta_ds, "RepetitionTime", None)),
        ),
        "EchoTimeMs": selected_te_ms,
        "InversionTimeMs": _first_not_none(
            sel_enhanced_meta.get("InversionTimeMs"),
            _safe_float(getattr(meta_ds, "InversionTime", None)),
        ),
        "FlipAngle": _first_not_none(
            sel_enhanced_meta.get("FlipAngle"),
            _safe_float(getattr(meta_ds, "FlipAngle", None)),
        ),
        "SliceThickness": slice_thickness,
        "SpacingBetweenSlices": first_rec.spacing_between_slices_mm,
        "InPlanePhaseEncodingDirection": pe_raw,
        "SelectedComponent": selected_component,
        "NumberOfFramesTotal": len(all_records),
        "NumberOfGroups": len(sorted_group_keys),
    }
    for elem in meta_ds:
        if elem.keyword and elem.keyword not in metadata and elem.keyword != "PixelData" and elem.VR != "SQ":
            val = elem.value
            if isinstance(val, (str, int, float)):
                metadata[elem.keyword] = val
            elif isinstance(val, AbcSequence) and not isinstance(val, (bytes, bytearray)):
                items: list[Any] = []
                ok = True
                for item in val:
                    if isinstance(item, (str, int, float)):
                        items.append(item)
                    elif isinstance(item, (bytes, bytearray)) or hasattr(item, "keys"):
                        ok = False
                        break
                    else:
                        fv = _safe_float(item)
                        items.append(fv if fv is not None else str(item))
                if ok and items:
                    metadata[elem.keyword] = items

    pe_detected = _parse_pe_direction_dicom(pe_raw)
    slice_axis = _parse_axis_spec(slice_axis_spec)
    if slice_axis is None:
        slice_axis = 2
    elif slice_axis != 2:
        raise InputLoadError(
            f"DICOM series slices are stacked along native axis 2; geometry.slice_axis={slice_axis_spec!r} "
            "is incompatible with DICOM input (use 'auto', '2', or 'k')."
        )
    pe_inplane, pe_native = _resolve_pe_axis_inplane(pe_axis_spec, pe_detected, slice_axis)

    coverage_mm: float | None = None
    if len(ref_positions) >= 2:
        coverage_mm = float(max(ref_positions) - min(ref_positions)) + float(slice_thickness or slice_spacing)
    elif len(ref_positions) == 1:
        coverage_mm = float(slice_thickness or slice_spacing)

    # Populate bvals, echo_times_ms (only genuine ms), and echo_group_ids (TE or EchoNumbers)
    bvals_out: list[float] | None = None
    echo_times_out: list[float] | None = None
    echo_group_ids_out: list[int | float] | None = None
    g_echoes_sel = [group_echoes.get(gk) for gk in sorted_group_keys]
    g_en_sel = [group_echo_nums.get(gk) for gk in sorted_group_keys]
    non_null_te = [e for e in g_echoes_sel if e is not None]
    if non_null_te and len(non_null_te) == len(sorted_group_keys) and len({round(float(e), 4) for e in non_null_te}) == 1:
        metadata["EchoTimeMs"] = float(non_null_te[0])
    if data.ndim == 4:
        g_bvals = [group_bvals.get(gk) for gk in sorted_group_keys]
        if all(b is not None for b in g_bvals):
            bvals_out = [float(b) for b in g_bvals]
        if all(e is not None for e in g_echoes_sel) and len({round(float(e), 4) for e in g_echoes_sel}) > 1:
            echo_times_out = [float(e) for e in g_echoes_sel]
            echo_group_ids_out = [round(float(e), 4) for e in g_echoes_sel]
        elif all(en is not None for en in g_en_sel) and len({int(en) for en in g_en_sel}) > 1:
            echo_group_ids_out = [int(en) for en in g_en_sel]
        elif any(e is not None or en is not None for e, en in zip(g_echoes_sel, g_en_sel)):
            comp_keys = [
                (int(en) if en is not None else 10**9, round(float(e), 4) if e is not None else float("inf"))
                for e, en in zip(g_echoes_sel, g_en_sel)
            ]
            uniq_ck = sorted(set(comp_keys))
            if len(uniq_ck) > 1:
                ck_map = {k: idx + 1 for idx, k in enumerate(uniq_ck)}
                echo_group_ids_out = [ck_map[k] for k in comp_keys]

    # Hash ordered QC voxel data and affine independently of mutable DICOM grouping labels
    # (e.g. AcquisitionNumber edits or 4D relabelling cannot bypass duplicate reference detection).
    image_sha = _compute_image_sha256("dicom_voxels", data, affine)

    return LoadedSeries(
        data=data,
        affine=affine,
        voxel_sizes_mm=(float(row_sp), float(col_sp), float(slice_spacing)),
        source_format="dicom",
        source_label=path.name,
        input_sha256=hash_acc.hexdigest(),
        slice_axis=slice_axis,
        pe_axis=pe_inplane,
        pe_axis_native=pe_native,
        metadata=metadata,
        frames=all_records,
        bvals=bvals_out,
        echo_times_ms=echo_times_out,
        echo_group_ids=echo_group_ids_out,
        slice_thickness_mm=slice_thickness,
        slice_spacing_mm=slice_spacing,
        coverage_mm=coverage_mm,
        grid_regular=grid_regular,
        warnings=warnings_list,
        image_sha256=image_sha,
        non_magnitude_component=non_magnitude_component,
    )


def load_series(
    input_path: str | Path,
    *,
    slice_axis_spec: str = "auto",
    pe_axis_spec: str = "auto",
    sidecar_path: str | Path | None = None,
    bval_path: str | Path | None = None,
    series_uid: str | None = None,
    echo_index: int | None = None,
) -> LoadedSeries:
    """Auto-detect NIfTI vs DICOM input and load in native acquisition coordinates."""
    p = Path(input_path)
    if not p.exists():
        raise InputLoadError(f"Input path does not exist: {p}")
    lower = p.name.lower()
    if p.is_file() and (lower.endswith(".nii") or lower.endswith(".nii.gz")):
        if echo_index is not None:
            raise InputLoadError(
                f"--echo {echo_index} is only supported for DICOM series inputs (NIfTI files do not carry per-volume DICOM echo metadata)."
            )
        return load_nifti(
            p,
            slice_axis_spec=slice_axis_spec,
            pe_axis_spec=pe_axis_spec,
            sidecar_path=Path(sidecar_path) if sidecar_path else None,
            bval_path=Path(bval_path) if bval_path else None,
        )
    return load_dicom(
        p,
        slice_axis_spec=slice_axis_spec,
        pe_axis_spec=pe_axis_spec,
        series_uid=series_uid,
        echo_index=echo_index,
    )
