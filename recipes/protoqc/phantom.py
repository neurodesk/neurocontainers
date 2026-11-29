"""Deterministic seeded synthetic MRI phantom generator and defect injectors."""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

import nibabel as nib
import numpy as np
import pydicom
from pydicom.dataset import Dataset, FileDataset, FileMetaDataset
from pydicom.sequence import Sequence
from pydicom.uid import EnhancedMRImageStorage, ExplicitVRLittleEndian, MRImageStorage, generate_uid

from .report import write_deterministic_nifti_gz


def generate_phantom(
    *,
    shape: tuple[int, int, int] = (64, 64, 40),
    voxel_sizes_mm: tuple[float, float, float] = (1.5, 1.5, 1.5),
    contrast: str = "t1w",
    n_volumes: int = 1,
    noise_sigma: float = 0.02,
    bias_strength: float = 0.06,
    seed: int = 42,
    pe_axis: int = 0,
) -> tuple[np.ndarray, np.ndarray, dict[str, Any]]:
    """Generate a deterministic multi-compartment head-like MRI phantom.

    Returns (data_float64, affine, bids_metadata).
    """
    rng = np.random.default_rng(seed)
    nx, ny, nz = shape
    x = np.linspace(-1.0, 1.0, nx, dtype=np.float64)[:, None, None]
    y = np.linspace(-1.0, 1.0, ny, dtype=np.float64)[None, :, None]
    z = np.linspace(-1.0, 1.0, nz, dtype=np.float64)[None, None, :]

    # Nested head ellipsoids with asymmetric anatomical internal compartments
    r_head = (x / 0.62) ** 2 + (y / 0.72) ** 2 + (z / 0.78) ** 2
    r_skull = (x / 0.56) ** 2 + (y / 0.66) ** 2 + (z / 0.72) ** 2
    r_brain = (x / 0.50) ** 2 + (y / 0.60) ** 2 + (z / 0.66) ** 2
    r_wm = (x / 0.36) ** 2 + (y / 0.44) ** 2 + (z / 0.50) ** 2
    # Asymmetric ventricles + focal internal nuclei (sharp realistic internal edges)
    r_vent_l = ((x + 0.10) / 0.07) ** 2 + ((y - 0.02) / 0.18) ** 2 + ((z - 0.05) / 0.14) ** 2
    r_vent_r = ((x - 0.10) / 0.07) ** 2 + ((y - 0.02) / 0.18) ** 2 + ((z - 0.05) / 0.14) ** 2
    r_nuc_l = ((x + 0.22) / 0.10) ** 2 + ((y + 0.08) / 0.14) ** 2 + ((z + 0.02) / 0.16) ** 2
    r_nuc_r = ((x - 0.22) / 0.10) ** 2 + ((y + 0.08) / 0.14) ** 2 + ((z + 0.02) / 0.16) ** 2
    # Subtle cortical ribbon modulation for realistic multi-tile edges
    sulci = 0.04 * np.sin(10.0 * x) * np.cos(10.0 * y) * np.cos(6.0 * z)

    if contrast == "t2w":
        val_skin, val_skull, val_csf, val_gm, val_wm, val_nuc = 0.55, 0.12, 1.00, 0.72, 0.48, 0.60
        tr_s, te_s, fa = 4.0, 0.095, 90.0
    elif contrast == "epi":
        val_skin, val_skull, val_csf, val_gm, val_wm, val_nuc = 0.40, 0.15, 0.90, 0.75, 0.62, 0.68
        tr_s, te_s, fa = 2.0, 0.030, 70.0
    else:
        # t1w
        val_skin, val_skull, val_csf, val_gm, val_wm, val_nuc = 0.55, 0.15, 0.28, 0.68, 0.98, 0.78
        tr_s, te_s, fa = 2.3, 0.00298, 9.0

    signal = np.zeros(shape, dtype=np.float64)
    signal[r_head <= 1.0] = val_skin
    signal[r_skull <= 1.0] = val_skull
    signal[r_brain <= 1.0] = val_gm
    signal[r_wm <= 1.0] = val_wm
    signal[(r_nuc_l <= 1.0) | (r_nuc_r <= 1.0)] = val_nuc
    signal[(r_vent_l <= 1.0) | (r_vent_r <= 1.0)] = val_csf
    signal[r_brain <= 1.0] += sulci[r_brain <= 1.0]
    signal = np.clip(signal, 0.0, None)

    # Gentle smooth B1 bias field
    bias = 1.0 + bias_strength * (0.6 * x + 0.5 * y - 0.4 * z)
    clean_3d = signal * bias * 1000.0
    sigma_abs = noise_sigma * 1000.0

    if n_volumes <= 1 and contrast != "epi":
        n1 = rng.normal(0.0, sigma_abs, size=shape)
        n2 = rng.normal(0.0, sigma_abs, size=shape)
        vol = np.hypot(clean_3d + n1, n2)
    else:
        nv = max(n_volumes, 8 if contrast == "epi" else n_volumes)
        vols = []
        for _ in range(nv):
            n1 = rng.normal(0.0, sigma_abs, size=shape)
            n2 = rng.normal(0.0, sigma_abs, size=shape)
            vols.append(np.hypot(clean_3d + n1, n2))
        vol = np.stack(vols, axis=3)

    dx, dy, dz = voxel_sizes_mm
    affine = np.diag([dx, dy, dz, 1.0]).astype(np.float64)
    affine[:3, 3] = [-0.5 * nx * dx, -0.5 * ny * dy, -0.5 * nz * dz]

    pe_label = "i" if pe_axis == 0 else "j"
    meta: dict[str, Any] = {
        "Modality": "MR",
        "Manufacturer": "ProtoQCSynthetic",
        "SeriesDescription": f"synthetic_{contrast}",
        "MagneticFieldStrength": 3.0,
        "RepetitionTime": tr_s,
        "EchoTime": te_s,
        "FlipAngle": fa,
        "SliceThickness": float(dz),
        "SpacingBetweenSlices": float(dz),
        "SliceEncodingDirection": "k",
        "PhaseEncodingDirection": pe_label,
        "SliceTiming": [round(float(z_i * (tr_s / nz)), 5) for z_i in range(nz)],
    }
    return vol, affine, meta


def apply_injections(
    data: np.ndarray,
    affine: np.ndarray,
    meta: dict[str, Any],
    injections: list[str],
    *,
    seed: int = 123,
    pe_axis: int = 0,
) -> tuple[np.ndarray, np.ndarray, dict[str, Any], dict[str, Any]]:
    """Apply deterministic controlled artifact/defect injections and return ground truth."""
    rng = np.random.default_rng(seed)
    vol = np.array(data, dtype=np.float64, copy=True)
    aff = np.array(affine, dtype=np.float64, copy=True)
    md = dict(meta)
    gt: dict[str, Any] = {"injections": [], "dicom_ops": []}

    def _view3d() -> np.ndarray:
        return vol[:, :, :, 0] if vol.ndim == 4 else vol

    for spec in injections:
        parts = spec.split(":")
        kind = parts[0].strip().lower()
        args = parts[1:]

        if kind == "zero-slice":
            z = int(args[0]) if args else vol.shape[2] // 2
            if vol.ndim == 4:
                vol[:, :, z, 0] = 0.0
            else:
                vol[:, :, z] = 0.0
            gt["injections"].append({"kind": kind, "slice": z})

        elif kind == "corrupt-slice":
            z = int(args[0]) if args else vol.shape[2] // 2
            v3 = _view3d()
            p98 = float(np.percentile(v3, 98))
            fg_vals = v3[v3 > 0.30 * p98]
            med = float(np.median(fg_vals)) if fg_vals.size > 0 else p98 * 0.7
            # Uncorrelated structured corruption preserving foreground intensity so blank check
            # does not mask it and 2-hop skip-correlation disambiguates it as a corrupted slice.
            noise_sl = np.abs(rng.normal(med, 0.35 * med, size=v3[:, :, z].shape))
            mask = v3[:, :, z] > 0.25 * p98
            v3[:, :, z] = np.where(mask, noise_sl, v3[:, :, z])
            gt["injections"].append({"kind": kind, "slice": z})

        elif kind == "delete-slice":
            z = int(args[0]) if args else vol.shape[2] // 2
            # Delete a small slab or single slice from NIfTI
            n_del = int(args[1]) if len(args) > 1 else 2
            keep = [i for i in range(vol.shape[2]) if not (z <= i < z + n_del)]
            vol = vol[:, :, keep, :] if vol.ndim == 4 else vol[:, :, keep]
            gt["injections"].append({"kind": kind, "deleted_slices": list(range(z, z + n_del))})

        elif kind == "drop-file":
            z = int(args[0]) if args else vol.shape[2] // 2
            gt["dicom_ops"].append({"op": "drop_file", "slice": z})
            gt["injections"].append({"kind": kind, "slice": z})

        elif kind == "duplicate-pos":
            z = int(args[0]) if args else vol.shape[2] // 2
            gt["dicom_ops"].append({"op": "duplicate_pos", "slice": z})
            gt["injections"].append({"kind": kind, "slice": z})

        elif kind == "duplicate-slice":
            z = int(args[0]) if args else vol.shape[2] // 2
            if vol.ndim == 4:
                vol[:, :, z + 1, 0] = vol[:, :, z, 0]
            else:
                vol[:, :, z + 1] = vol[:, :, z]
            gt["injections"].append({"kind": kind, "slices": [z, z + 1]})

        elif kind == "interleave-drop":
            factor = float(args[0]) if args else 0.72
            v3 = _view3d()
            v3[:, :, 1::2] *= factor
            gt["injections"].append({"kind": kind, "factor": factor})

        elif kind == "temporal-drop":
            if vol.ndim != 4:
                raise ValueError("temporal-drop requires a 4D volume")
            t = int(args[0]) if len(args) > 0 else 3
            z = int(args[1]) if len(args) > 1 else vol.shape[2] // 2
            factor = float(args[2]) if len(args) > 2 else 0.55
            vol[:, :, z, t] *= factor
            gt["injections"].append({"kind": kind, "volume": t, "slice": z, "factor": factor})

        elif kind == "truncate-top":
            n_crop = int(args[0]) if args else vol.shape[2] // 4
            vol = vol[:, :, :-n_crop, :] if vol.ndim == 4 else vol[:, :, :-n_crop]
            if isinstance(md.get("SliceTiming"), list):
                md["SliceTiming"] = md["SliceTiming"][: vol.shape[2]]
            gt["injections"].append({"kind": kind, "cropped_slices": n_crop})

        elif kind == "local-blur":
            from scipy import ndimage

            sigma = float(args[0]) if args else 3.0
            v3 = _view3d()
            nx, ny, nz = v3.shape
            # Blur an edge-bearing quadrant (upper-left-anterior)
            x0, x1 = int(0.15 * nx), int(0.55 * nx)
            y0, y1 = int(0.15 * ny), int(0.55 * ny)
            z0, z1 = int(0.25 * nz), int(0.75 * nz)
            blurred = ndimage.gaussian_filter(v3, sigma=(sigma, sigma, 0.5))
            v3[x0:x1, y0:y1, z0:z1] = blurred[x0:x1, y0:y1, z0:z1]
            gt["injections"].append(
                {"kind": kind, "sigma": sigma, "bbox_vox": [x0, x1, y0, y1, z0, z1]}
            )

        elif kind == "pe-motion":
            from scipy import ndimage

            sigma = float(args[0]) if args else 3.0
            v3 = _view3d()
            sig_vec = [0.0, 0.0, 0.0]
            sig_vec[pe_axis] = sigma
            v3[:] = ndimage.gaussian_filter(v3, sigma=tuple(sig_vec))
            gt["injections"].append({"kind": kind, "sigma": sigma, "pe_axis": pe_axis})

        elif kind == "signal-void":
            factor = float(args[0]) if args else 0.18
            v3 = _view3d()
            nx, ny, nz = v3.shape
            xx, yy, zz = np.meshgrid(
                np.arange(nx, dtype=np.float64),
                np.arange(ny, dtype=np.float64),
                np.arange(nz, dtype=np.float64),
                indexing="ij",
            )
            cx, cy, cz = 0.30 * nx, 0.30 * ny, 0.50 * nz
            rad2 = ((xx - cx) / (0.18 * nx)) ** 2 + ((yy - cy) / (0.18 * ny)) ** 2 + ((zz - cz) / (0.22 * nz)) ** 2
            atten = 1.0 - (1.0 - factor) * np.exp(-0.5 * rad2)
            v3 *= atten
            gt["injections"].append(
                {"kind": kind, "factor": factor, "center_vox": [round(cx, 1), round(cy, 1), round(cz, 1)]}
            )

        elif kind == "local-noise":
            mult = float(args[0]) if args else 4.5
            v3 = _view3d()
            nx, ny, nz = v3.shape
            x0, x1 = int(0.50 * nx), int(0.85 * nx)
            y0, y1 = int(0.50 * ny), int(0.85 * ny)
            z0, z1 = int(0.25 * nz), int(0.75 * nz)
            scale = float(np.percentile(v3, 95)) * 0.02 * mult
            v3[x0:x1, y0:y1, z0:z1] = np.clip(
                v3[x0:x1, y0:y1, z0:z1] + rng.normal(0.0, scale, size=(x1 - x0, y1 - y0, z1 - z0)),
                0.0,
                None,
            )
            gt["injections"].append(
                {"kind": kind, "mult": mult, "bbox_vox": [x0, x1, y0, y1, z0, z1]}
            )

        elif kind == "zero-air":
            v3 = _view3d()
            thr = float(np.percentile(v3, 95)) * 0.14
            v3[v3 < thr] = 0.0
            gt["injections"].append({"kind": kind})

        elif kind == "rf-spike":
            z = int(args[0]) if args else vol.shape[2] // 2
            amp = float(args[1]) if len(args) > 1 else 0.14
            v3 = _view3d()
            sl = v3[:, :, z]
            nx, ny = sl.shape
            yy, xx = np.meshgrid(np.arange(nx), np.arange(ny), indexing="ij")
            scale = float(np.percentile(v3, 95))
            # Sinusoidal ripple corresponds to a crisp conjugate k-space spike pair at (ky=11, kx=9)
            ky, kx = max(6, nx // 5), max(5, ny // 6)
            stripe = amp * scale * np.cos(2.0 * math.pi * (ky * yy / nx + kx * xx / ny))
            v3[:, :, z] = np.clip(sl + stripe, 0.0, None)
            gt["injections"].append({"kind": kind, "slice": z, "ky": ky, "kx": kx, "amp": amp})

        elif kind == "zipper":
            z = int(args[0]) if args else vol.shape[2] // 2
            col = int(args[1]) if len(args) > 1 else vol.shape[1] // 2
            v3 = _view3d()
            scale = float(np.percentile(v3, 95))
            v3[:, col, z] += 0.45 * scale
            gt["injections"].append({"kind": kind, "slice": z, "axis": "col", "index": col})

        elif kind == "pe-ghost":
            frac = float(args[0]) if args else 0.12
            v3 = _view3d()
            nz = v3.shape[2]
            z0, z1 = max(2, nz // 3), min(nz - 2, (2 * nz) // 3)
            for z in range(z0, z1):
                shifted = np.roll(v3[:, :, z], shift=v3.shape[pe_axis] // 2, axis=pe_axis)
                v3[:, :, z] += frac * shifted
            gt["injections"].append({"kind": kind, "frac": frac, "slices": [z0, z1], "pe_axis": pe_axis})

        elif kind == "gibbs-ringing":
            keep = float(args[0]) if args else 0.45
            v3 = _view3d()
            nx, ny, nz = v3.shape
            # Apply strong k-space truncation to a localized slab/region
            x0, x1 = int(0.15 * nx), int(0.85 * nx)
            y0, y1 = int(0.15 * ny), int(0.85 * ny)
            z0, z1 = int(0.25 * nz), int(0.75 * nz)
            kx_keep = max(4, int(nx * keep / 2.0))
            ky_keep = max(4, int(ny * keep / 2.0))
            cx, cy = nx // 2, ny // 2
            mask_k = np.zeros((nx, ny), dtype=np.float64)
            mask_k[cx - kx_keep : cx + kx_keep, cy - ky_keep : cy + ky_keep] = 1.0
            for z in range(z0, z1):
                f = np.fft.fftshift(np.fft.fft2(v3[:, :, z]))
                recon = np.real(np.fft.ifft2(np.fft.ifftshift(f * mask_k)))
                v3[x0:x1, y0:y1, z] = np.clip(recon[x0:x1, y0:y1], 0.0, None)
            gt["injections"].append({"kind": kind, "keep_frac": keep, "slices": [z0, z1]})

        elif kind == "defaced":
            # Planar zero-cut across anterior-inferior face touching the volume border
            v3 = _view3d()
            nx, ny, nz = v3.shape
            y_cut = int(0.34 * ny)
            z_cut = int(0.45 * nz)
            v3[:, :y_cut, :z_cut] = 0.0
            gt["injections"].append({"kind": kind, "y_cut": y_cut, "z_cut": z_cut})

        elif kind == "protocol-mismatch":
            md["RepetitionTime"] = float(md.get("RepetitionTime", 2.3)) * 1.5
            gt["injections"].append({"kind": kind, "field": "RepetitionTime"})

        else:
            raise ValueError(f"Unknown injection spec: {spec!r}")

    return vol, aff, md, gt


def write_phantom_nifti(
    data: np.ndarray,
    affine: np.ndarray,
    meta: dict[str, Any],
    out_nifti: Path,
) -> tuple[Path, Path]:
    """Write deterministic NIfTI (.nii.gz) + sibling BIDS JSON sidecar."""
    out_nifti = Path(out_nifti)
    write_deterministic_nifti_gz(data, affine, out_nifti)
    name = out_nifti.name
    if name.endswith(".nii.gz"):
        json_path = out_nifti.with_name(name[:-7] + ".json")
    else:
        json_path = out_nifti.with_suffix(".json")
    json_path.write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return out_nifti, json_path


def write_phantom_dicom(
    data: np.ndarray,
    voxel_sizes_mm: tuple[float, float, float],
    meta: dict[str, Any],
    out_dir: Path,
    *,
    oblique: bool = False,
    enhanced: bool = False,
    shuffle_instances: bool = False,
    dicom_ops: list[dict[str, Any]] | None = None,
    seed: int = 7,
) -> Path:
    """Write deterministic classic single-frame or Enhanced MR multi-frame DICOM series."""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    is_4d = data.ndim == 4
    n_vols = int(data.shape[3]) if is_4d else 1
    rows, cols, nz = int(data.shape[0]), int(data.shape[1]), int(data.shape[2])
    row_sp, col_sp, slice_sp = voxel_sizes_mm

    # Orientation vectors (row direction cosine, col direction cosine, normal).
    # oblique=True tilts the slice plane 18 deg around X so the slice normal tilts off Z.
    if oblique:
        ang = math.radians(18.0)
        r_vec = np.asarray([1.0, 0.0, 0.0], dtype=np.float64)
        c_vec = np.asarray([0.0, math.cos(ang), math.sin(ang)], dtype=np.float64)
    else:
        r_vec = np.asarray([1.0, 0.0, 0.0], dtype=np.float64)
        c_vec = np.asarray([0.0, 1.0, 0.0], dtype=np.float64)
    n_vec = np.cross(r_vec, c_vec)
    n_vec = n_vec / np.linalg.norm(n_vec)
    iop = [round(float(v), 6) for v in list(r_vec) + list(c_vec)]

    # Deterministic UIDs derived from seed
    prefix = f"1.2.826.0.1.3680043.10.999.{seed}"
    study_uid = f"{prefix}.1"
    series_uid = f"{prefix}.2"

    # Quantize to uint16 with exact RescaleSlope so floating values round-trip cleanly
    fin_vals = data[np.isfinite(data)]
    vmax = max(float(np.max(fin_vals)) if fin_vals.size > 0 else 1.0, 1.0)
    slope = vmax / 60000.0
    pe_dir = "COL" if meta.get("PhaseEncodingDirection", "i").startswith("i") else "ROW"

    drop_set = {op["slice"] for op in (dicom_ops or []) if op["op"] == "drop_file"}
    dup_set = {op["slice"] for op in (dicom_ops or []) if op["op"] == "duplicate_pos"}

    origin = np.asarray([-0.5 * cols * col_sp, -0.5 * rows * row_sp, -0.5 * nz * slice_sp], dtype=np.float64)

    if enhanced:
        meta_ds = FileMetaDataset()
        meta_ds.MediaStorageSOPClassUID = EnhancedMRImageStorage
        meta_ds.MediaStorageSOPInstanceUID = f"{prefix}.3.1"
        meta_ds.TransferSyntaxUID = ExplicitVRLittleEndian
        ds = FileDataset(str(out_dir / "enhanced_mr.dcm"), {}, file_meta=meta_ds, preamble=b"\0" * 128)
        ds.SOPClassUID = EnhancedMRImageStorage
        ds.SOPInstanceUID = meta_ds.MediaStorageSOPInstanceUID
        ds.StudyInstanceUID = study_uid
        ds.SeriesInstanceUID = series_uid
        ds.Modality = "MR"
        ds.SeriesDescription = str(meta.get("SeriesDescription", "synthetic_enhanced"))
        ds.Manufacturer = str(meta.get("Manufacturer", "ProtoQCSynthetic"))
        ds.MagneticFieldStrength = float(meta.get("MagneticFieldStrength", 3.0))
        ds.Rows = rows
        ds.Columns = cols
        ds.SamplesPerPixel = 1
        ds.PhotometricInterpretation = "MONOCHROME2"
        ds.BitsAllocated = 16
        ds.BitsStored = 16
        ds.HighBit = 15
        ds.PixelRepresentation = 0

        kept_slices = [z for z in range(nz) if z not in drop_set]
        frames_u16 = []
        pffg_list = []

        shared_fg = Dataset()
        pm = Dataset()
        pm.PixelSpacing = [row_sp, col_sp]
        pm.SliceThickness = float(meta.get("SliceThickness", slice_sp))
        pm.SpacingBetweenSlices = float(meta.get("SpacingBetweenSlices", slice_sp))
        shared_fg.PixelMeasuresSequence = Sequence([pm])
        po = Dataset()
        po.ImageOrientationPatient = iop
        shared_fg.PlaneOrientationSequence = Sequence([po])
        pvt = Dataset()
        pvt.RescaleSlope = slope
        pvt.RescaleIntercept = 0.0
        shared_fg.PixelValueTransformationSequence = Sequence([pvt])
        timing = Dataset()
        timing.RepetitionTime = round(float(meta.get("RepetitionTime", 2.3)) * 1000.0, 4)
        timing.FlipAngle = float(meta.get("FlipAngle", 9.0))
        shared_fg.MRTimingAndRelatedParametersSequence = Sequence([timing])
        echo = Dataset()
        echo.EffectiveEchoTime = round(float(meta.get("EchoTime", 0.003)) * 1000.0, 4)
        shared_fg.MREchoSequence = Sequence([echo])
        fov = Dataset()
        fov.InPlanePhaseEncodingDirection = "COLUMN" if pe_dir == "COL" else "ROW"
        shared_fg.MRFOVGeometrySequence = Sequence([fov])
        ds.SharedFunctionalGroupsSequence = Sequence([shared_fg])

        for t in range(n_vols):
            vol_t = data[:, :, :, t] if is_4d else data
            for z in kept_slices:
                copies = [z, z] if z in dup_set else [z]
                for z_cur in copies:
                    arr_u16 = np.clip(np.round(vol_t[:, :, z_cur] / slope), 0, 65535).astype(np.uint16)
                    frames_u16.append(arr_u16)
                    pf = Dataset()
                    pp = Dataset()
                    pos = origin + (z_cur * slice_sp) * n_vec
                    pp.ImagePositionPatient = [round(float(v), 6) for v in pos]
                    pf.PlanePositionSequence = Sequence([pp])
                    if is_4d:
                        fc = Dataset()
                        fc.TemporalPositionIndex = t + 1
                        pf.FrameContentSequence = Sequence([fc])
                    pffg_list.append(pf)

        ds.NumberOfFrames = len(frames_u16)
        ds.PerFrameFunctionalGroupsSequence = Sequence(pffg_list)
        ds.PixelData = np.stack(frames_u16, axis=0).tobytes()
        ds.save_as(str(out_dir / "enhanced_mr.dcm"), enforce_file_format=True)
        return out_dir

    # Classic single-frame DICOM series
    indices = [z for z in range(nz) if z not in drop_set]
    inst_order = list(range(1, len(indices) + 1))
    if shuffle_instances:
        rng = np.random.default_rng(seed + 999)
        rng.shuffle(inst_order)

    file_counter = 0
    for t in range(n_vols):
        vol_t = data[:, :, :, t] if is_4d else data
        for idx_pos, z in enumerate(indices):
            copies = [z, z] if z in dup_set else [z]
            for copy_i, z_cur in enumerate(copies):
                file_counter += 1
                fname = out_dir / f"slice_{file_counter:04d}.dcm"
                meta_ds = FileMetaDataset()
                meta_ds.MediaStorageSOPClassUID = MRImageStorage
                meta_ds.MediaStorageSOPInstanceUID = f"{prefix}.3.{file_counter}"
                meta_ds.TransferSyntaxUID = ExplicitVRLittleEndian

                ds = FileDataset(str(fname), {}, file_meta=meta_ds, preamble=b"\0" * 128)
                ds.SOPClassUID = MRImageStorage
                ds.SOPInstanceUID = meta_ds.MediaStorageSOPInstanceUID
                ds.StudyInstanceUID = study_uid
                ds.SeriesInstanceUID = series_uid
                ds.Modality = "MR"
                ds.SeriesDescription = str(meta.get("SeriesDescription", "synthetic_classic"))
                ds.Manufacturer = str(meta.get("Manufacturer", "ProtoQCSynthetic"))
                ds.MagneticFieldStrength = float(meta.get("MagneticFieldStrength", 3.0))
                ds.RepetitionTime = round(float(meta.get("RepetitionTime", 2.3)) * 1000.0, 4)
                ds.EchoTime = round(float(meta.get("EchoTime", 0.003)) * 1000.0, 4)
                ds.FlipAngle = float(meta.get("FlipAngle", 9.0))
                ds.InPlanePhaseEncodingDirection = pe_dir
                ds.AcquisitionNumber = t + 1
                if is_4d:
                    ds.TemporalPositionIdentifier = t + 1
                ds.EchoNumbers = 1
                ds.InstanceNumber = t * len(indices) + inst_order[idx_pos] + (10000 if copy_i > 0 else 0)
                ds.Rows = rows
                ds.Columns = cols
                ds.PixelSpacing = [row_sp, col_sp]
                ds.SliceThickness = float(meta.get("SliceThickness", slice_sp))
                ds.SpacingBetweenSlices = float(meta.get("SpacingBetweenSlices", slice_sp))
                pos = origin + (z_cur * slice_sp) * n_vec
                ds.ImagePositionPatient = [round(float(v), 6) for v in pos]
                ds.ImageOrientationPatient = iop
                ds.SliceLocation = round(float(z_cur * slice_sp), 6)
                ds.RescaleSlope = slope
                ds.RescaleIntercept = 0.0
                ds.SamplesPerPixel = 1
                ds.PhotometricInterpretation = "MONOCHROME2"
                ds.BitsAllocated = 16
                ds.BitsStored = 16
                ds.HighBit = 15
                ds.PixelRepresentation = 0

                arr_u16 = np.clip(np.round(vol_t[:, :, z_cur] / slope), 0, 65535).astype(np.uint16)
                ds.PixelData = arr_u16.tobytes()
                ds.save_as(str(fname), enforce_file_format=True)

    return out_dir
