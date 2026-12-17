#!/usr/bin/env python3
"""Convert 4D DWI NIfTI + JSON + bval/bvec series to an ISMRMRD HDF5 fixture."""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import ismrmrd
import nibabel as nib
import numpy as np

from dwi_mrd import (
    B0_THRESHOLD,
    LPS_TO_RAS,
    fsl_bvec_to_lps,
    nifti_slice_to_mrd_plane,
)


@dataclass(frozen=True)
class SeriesSpec:
    nifti_path: Path
    series_index: int
    component: str  # "magnitude" or "phase"
    role: str  # "ap" or "pa"
    bval_path: Path | None = None
    bvec_path: Path | None = None
    json_path: Path | None = None
    omit_gradients: bool = False


def _load_bvals(path: Path) -> np.ndarray:
    return np.atleast_1d(np.loadtxt(str(path), dtype=float)).reshape(-1)


def _load_bvecs(path: Path) -> np.ndarray:
    arr = np.loadtxt(str(path), dtype=float)
    if arr.ndim == 1:
        arr = arr.reshape(3, 1)
    elif arr.shape[0] != 3 and arr.shape[1] == 3:
        arr = arr.T
    return arr


def _affine_to_lps_geometry(
    affine_ras: np.ndarray, shape_xyz: tuple[int, int, int]
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Exact inverse of dwi_mrd._reconstruct_series dcm2niix affine."""
    nx, ny, nz = shape_xyz
    cols = np.asarray(affine_ras[:3, :3], dtype=float)
    dx, dy, dz = [float(np.linalg.norm(cols[:, i])) for i in range(3)]
    read_dir_lps = LPS_TO_RAS * (cols[:, 0] / dx)
    phase_dir_lps = LPS_TO_RAS * (-cols[:, 1] / dy)
    slice_dir_lps = LPS_TO_RAS * (cols[:, 2] / dz)
    fov = np.array([dx * nx, dy * ny, dz], dtype=float)
    positions = np.zeros((nz, 3), dtype=float)
    for k in range(nz):
        center_ras = affine_ras @ np.array([(nx - 1) / 2.0, (ny - 1) / 2.0, float(k), 1.0])
        positions[k] = LPS_TO_RAS * center_ras[:3]
    return read_dir_lps, phase_dir_lps, slice_dir_lps, fov, positions


def _build_xml_header(nx: int, ny: int, nz: int, fov: np.ndarray) -> ismrmrd.xsd.ismrmrdHeader:
    espace = ismrmrd.xsd.encodingSpaceType(
        matrixSize=ismrmrd.xsd.matrixSizeType(x=nx, y=ny, z=1),
        fieldOfView_mm=ismrmrd.xsd.fieldOfViewMm(
            x=float(fov[0]), y=float(fov[1]), z=float(fov[2])
        ),
    )
    limits = ismrmrd.xsd.encodingLimitsType(
        slice=ismrmrd.xsd.limitType(minimum=0, maximum=max(0, nz - 1), center=nz // 2)
    )
    enc = ismrmrd.xsd.encodingType(
        encodedSpace=espace,
        reconSpace=espace,
        encodingLimits=limits,
        trajectory=ismrmrd.xsd.trajectoryType.CARTESIAN,
    )
    seq = ismrmrd.xsd.sequenceParametersType(
        diffusionDimension=ismrmrd.xsd.diffusionDimensionType.REPETITION
    )
    return ismrmrd.xsd.ismrmrdHeader(
        experimentalConditions=ismrmrd.xsd.experimentalConditionsType(
            H1resonanceFrequency_Hz=123258961
        ),
        encoding=[enc],
        sequenceParameters=seq,
    )


def _encode_phase_array(
    img: nib.Nifti1Image,
    phase_repr: str,
) -> tuple[np.ndarray, dict[str, Any]]:
    """Encode NIfTI phase data into requested MRD representation without double scaling."""
    scaled = np.asarray(img.get_fdata(dtype=np.float64))
    if phase_repr == "signed":
        arr = np.rint(scaled).astype(np.int16)
        return arr, {"OpenReconPhaseUnits": "signed"}
    if phase_repr == "siemens":
        # Invert signed = 2 * raw - 4096 -> raw = (signed + 4096) / 2
        raw = np.rint((scaled + 4096.0) / 2.0)
        raw = np.clip(raw, 0, 4095).astype(np.uint16)
        return raw, {
            "OpenReconPhaseUnits": "siemens",
            "RescaleSlope": 2.0,
            "RescaleIntercept": -4096.0,
        }
    if phase_repr == "radians":
        rad = (scaled * (np.pi / 4096.0)).astype(np.float32)
        return rad, {"OpenReconPhaseUnits": "radians"}
    raise ValueError(f"Unsupported phase_repr={phase_repr!r}")


def _extract_safe_sidecar_meta(json_path: Path | None) -> dict[str, Any]:
    """Keep only acquisition physics metadata; strip patient/institution/device identifiers."""
    if json_path is None or not json_path.is_file():
        return {}
    raw = json.loads(json_path.read_text(encoding="utf-8"))
    allowed = (
        "SeriesDescription",
        "ProtocolName",
        "ImageType",
        "PhaseEncodingDirection",
        "InPlanePhaseEncodingDirectionDICOM",
        "EffectiveEchoSpacing",
        "TotalReadoutTime",
        "ReconMatrixPE",
        "EchoTime",
        "RepetitionTime",
        "SliceThickness",
    )
    return {k: raw[k] for k in allowed if k in raw}


def convert_series_to_mrd(
    specs: list[SeriesSpec],
    output_path: Path,
    *,
    phase_repr: str = "siemens",
    shuffle_seed: int | None = None,
) -> int:
    """Convert one or more 4D DWI NIfTI series into a single ISMRMRD .h5 file."""
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if output_path.exists():
        output_path.unlink()

    first_img = nib.load(str(specs[0].nifti_path))
    nx, ny, nz = map(int, first_img.shape[:3])
    _, _, _, fov0, _ = _affine_to_lps_geometry(first_img.affine, (nx, ny, nz))

    dset = ismrmrd.Dataset(str(output_path), "dataset", create_if_needed=True)
    dset.write_xml_header(_build_xml_header(nx, ny, nz, fov0).toXML("utf-8"))

    rng = np.random.default_rng(shuffle_seed) if shuffle_seed is not None else None
    total_written = 0

    try:
        for spec in specs:
            nii = nib.load(str(spec.nifti_path))
            if len(nii.shape) != 4:
                raise ValueError(f"Expected 4D NIfTI for {spec.nifti_path}, got {nii.shape}")
            sx, sy, sz, nv = map(int, nii.shape)
            read_dir, phase_dir, slice_dir, fov, positions = _affine_to_lps_geometry(
                nii.affine, (sx, sy, sz)
            )
            sidecar = _extract_safe_sidecar_meta(spec.json_path)

            if spec.component == "phase":
                data_4d, phase_meta = _encode_phase_array(nii, phase_repr)
                imtype = ismrmrd.IMTYPE_PHASE
                cic = "PHASE"
            else:
                # Preserve exact integer magnitude values when integer-valued
                fdata = np.asarray(nii.get_fdata(dtype=np.float64))
                if np.allclose(fdata, np.rint(fdata)) and fdata.min() >= 0 and fdata.max() <= 65535:
                    data_4d = np.rint(fdata).astype(np.uint16)
                else:
                    data_4d = fdata.astype(np.float32)
                phase_meta = {}
                imtype = ismrmrd.IMTYPE_MAGNITUDE
                cic = "MAGNITUDE"

            bvals = None
            bvecs = None
            if not spec.omit_gradients and spec.bval_path and spec.bvec_path:
                bvals = _load_bvals(spec.bval_path)
                bvecs = _load_bvecs(spec.bvec_path)

            pairs = [(v, k) for v in range(nv) for k in range(sz)]
            if rng is not None:
                order = rng.permutation(len(pairs))
                pairs = [pairs[i] for i in order]

            img_idx = 0
            for v, k in pairs:
                img_idx += 1
                plane = nifti_slice_to_mrd_plane(data_4d[:, :, k, v])
                mrd_img = ismrmrd.Image.from_array(np.ascontiguousarray(plane), transpose=False)
                hd = mrd_img.getHead()
                hd.image_type = imtype
                hd.image_series_index = int(spec.series_index)
                hd.image_index = int(img_idx)
                hd.slice = int(k)
                hd.repetition = int(v)
                hd.contrast = 0
                hd.phase = 0
                hd.set = 0
                hd.average = 0
                hd.field_of_view[:] = [float(fov[0]), float(fov[1]), float(fov[2])]
                hd.position[:] = [float(positions[k, 0]), float(positions[k, 1]), float(positions[k, 2])]
                hd.read_dir[:] = [float(c) for c in read_dir]
                hd.phase_dir[:] = [float(c) for c in phase_dir]
                hd.slice_dir[:] = [float(c) for c in slice_dir]
                mrd_img.setHead(hd)

                meta = ismrmrd.Meta()
                meta["DataRole"] = "Image"
                meta["Keep_image_geometry"] = 1
                meta["ComplexImageComponent"] = cic
                meta["OpenReconAcquisitionRole"] = spec.role.upper()
                meta["OpenReconVolumeIndex"] = int(v)

                for key, val in sidecar.items():
                    if isinstance(val, list):
                        meta[key] = [str(x) for x in val]
                    else:
                        meta[key] = val
                if "SeriesDescription" not in sidecar:
                    meta["SeriesDescription"] = f"dwi_{spec.role}_{spec.component}"
                if "ImageType" not in sidecar:
                    meta["ImageType"] = (
                        ["ORIGINAL", "PRIMARY", "P", "NONE", "PHASE"]
                        if spec.component == "phase"
                        else ["ORIGINAL", "PRIMARY", "M", "NONE"]
                    )
                for key, val in phase_meta.items():
                    meta[key] = val

                if bvals is not None and bvecs is not None:
                    bval = float(bvals[v])
                    g_fsl = bvecs[:, v]
                    g_lps = np.zeros(3) if bval <= B0_THRESHOLD else fsl_bvec_to_lps(g_fsl, nii.affine)
                    meta["DiffusionBValue"] = bval
                    meta["BValue"] = bval
                    meta["DiffusionGradientFrame"] = "lps"
                    meta["DiffusionGradientDirection"] = [f"{c:.10g}" for c in g_lps]

                mrd_img.attribute_string = meta.serialize()
                dset.append_image(f"image_{spec.series_index}", mrd_img)
                total_written += 1
    finally:
        dset.close()

    return total_written


def _derive_sidecar(nifti_path: Path, ext: str) -> Path | None:
    name = nifti_path.name
    if name.endswith(".nii.gz"):
        stem = name[:-7]
    elif name.endswith(".nii"):
        stem = name[:-4]
    else:
        stem = nifti_path.stem
    candidate = nifti_path.parent / f"{stem}.{ext}"
    return candidate if candidate.is_file() else None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ap-mag", required=True, help="AP magnitude 4D NIfTI")
    parser.add_argument("--pa-mag", required=True, help="PA reverse-PE magnitude 4D NIfTI")
    parser.add_argument("--ap-phase", default=None, help="Optional AP phase 4D NIfTI")
    parser.add_argument("--pa-phase", default=None, help="Optional PA phase 4D NIfTI")
    parser.add_argument("--ap-bval", default=None)
    parser.add_argument("--ap-bvec", default=None)
    parser.add_argument("--pa-bval", default=None)
    parser.add_argument("--pa-bvec", default=None)
    parser.add_argument("--ap-json", default=None)
    parser.add_argument("--pa-json", default=None)
    parser.add_argument("--ap-phase-json", default=None)
    parser.add_argument("--pa-phase-json", default=None)
    parser.add_argument("--phase-repr", choices=("siemens", "signed", "radians"), default="siemens")
    parser.add_argument("--shuffle-seed", type=int, default=None)
    parser.add_argument("-o", "--output", required=True, help="Output ISMRMRD .h5 path")
    args = parser.parse_args(argv)

    ap_mag = Path(args.ap_mag).resolve()
    pa_mag = Path(args.pa_mag).resolve()
    specs = [
        SeriesSpec(
            nifti_path=ap_mag,
            series_index=53,
            component="magnitude",
            role="ap",
            bval_path=Path(args.ap_bval) if args.ap_bval else _derive_sidecar(ap_mag, "bval"),
            bvec_path=Path(args.ap_bvec) if args.ap_bvec else _derive_sidecar(ap_mag, "bvec"),
            json_path=Path(args.ap_json) if args.ap_json else _derive_sidecar(ap_mag, "json"),
        ),
        SeriesSpec(
            nifti_path=pa_mag,
            series_index=54,
            component="magnitude",
            role="pa",
            bval_path=Path(args.pa_bval) if args.pa_bval else _derive_sidecar(pa_mag, "bval"),
            bvec_path=Path(args.pa_bvec) if args.pa_bvec else _derive_sidecar(pa_mag, "bvec"),
            json_path=Path(args.pa_json) if args.pa_json else _derive_sidecar(pa_mag, "json"),
        ),
    ]
    if args.ap_phase:
        ap_ph = Path(args.ap_phase).resolve()
        specs.append(
            SeriesSpec(
                nifti_path=ap_ph,
                series_index=55,
                component="phase",
                role="ap",
                bval_path=_derive_sidecar(ap_ph, "bval"),
                bvec_path=_derive_sidecar(ap_ph, "bvec"),
                json_path=Path(args.ap_phase_json) if args.ap_phase_json else _derive_sidecar(ap_ph, "json"),
            )
        )
    if args.pa_phase:
        pa_ph = Path(args.pa_phase).resolve()
        specs.append(
            SeriesSpec(
                nifti_path=pa_ph,
                series_index=56,
                component="phase",
                role="pa",
                bval_path=_derive_sidecar(pa_ph, "bval"),
                bvec_path=_derive_sidecar(pa_ph, "bvec"),
                json_path=Path(args.pa_phase_json) if args.pa_phase_json else _derive_sidecar(pa_ph, "json"),
                omit_gradients=True,  # matches supplied dataset where series 56 has no bval/bvec
            )
        )

    count = convert_series_to_mrd(
        specs,
        Path(args.output),
        phase_repr=args.phase_repr,
        shuffle_seed=args.shuffle_seed,
    )
    print(f"Wrote {count} MRD images across {len(specs)} series to {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
