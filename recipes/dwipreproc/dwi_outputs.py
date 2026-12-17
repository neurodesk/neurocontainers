"""Build OpenRecon derived MRD image series from DWI preprocessing outputs."""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import ismrmrd
import nibabel as nib
import numpy as np

LOGGER = logging.getLogger("dwipreproc.outputs")

from dwi_mrd import (
    AssembledDataset,
    fsl_bvec_to_lps,
    get_meta,
    nifti_slice_to_mrd_plane,
)
from dwi_pipeline import PipelineResult

try:
    import openrecon_metadata
except ImportError:  # pragma: no cover - unit tests outside container
    openrecon_metadata = None

try:
    import openreconi2iexample as shared
except ImportError:  # pragma: no cover - unit tests outside container
    shared = None


PREFERRED_SERIES_INDICES = {
    "fa": 100,
    "md": 101,
    "meanb0": 102,
    "mask": 103,
    "dwi": 104,
    "dec_x": 105,
    "dec_y": 106,
    "dec_z": 107,
}

STALE_DIFFUSION_KEYS = (
    "BValue",
    "DiffusionBValue",
    "DiffusionGradientDirection",
    "BVecFSL",
    "BVecLPS",
    "DiffusionGradientFrame",
)


@dataclass(frozen=True)
class QuantizedVolume:
    """Integer-quantized volume with exact linear rescale parameters."""

    array: np.ndarray
    slope: float
    intercept: float
    window_center: float
    window_width: float
    clipped_count: int


def _allocate_series_index(preferred: int, used: set[int]) -> int:
    candidate = int(preferred)
    while candidate in used or candidate < 1 or candidate > 65535:
        candidate = candidate + 1 if candidate < 65535 else 1
    used.add(candidate)
    return candidate


def _new_uid() -> str:
    if openrecon_metadata is not None:
        return openrecon_metadata.new_uid()
    import uuid

    return f"2.25.{uuid.uuid4().int}"


def _clean_volume(arr: np.ndarray, mask: np.ndarray | None, label: str) -> np.ndarray:
    """Replace non-finite voxels outside the brain mask with 0; reject non-finite inside mask."""
    data = np.asarray(arr, dtype=np.float64)
    nonfinite = ~np.isfinite(data)
    if np.any(nonfinite):
        if mask is not None:
            mask_bool = np.asarray(mask > 0.5)
            while mask_bool.ndim < data.ndim:
                mask_bool = mask_bool[..., None]
            in_mask_bad = nonfinite & mask_bool
            if np.any(in_mask_bad):
                raise ValueError(
                    f"Output {label} has {int(np.count_nonzero(in_mask_bad))} non-finite voxels inside mask"
                )
            data = np.where(nonfinite, 0.0, data)
        else:
            raise ValueError(f"Output {label} contains non-finite voxels")
    return data


def quantize_fixed_scale(
    data: np.ndarray,
    *,
    scale: float,
    dtype: Any,
    label: str,
    window_center: float,
    window_width: float,
    clamp_negative_eps: float = 0.0,
) -> QuantizedVolume:
    """Quantize float data using a fixed scale factor, saturating rare outliers and counting clips."""
    arr = np.asarray(data, dtype=np.float64)
    info = np.iinfo(dtype)
    if clamp_negative_eps > 0 and info.min == 0:
        arr = np.where((arr < 0) & (arr >= -clamp_negative_eps), 0.0, arr)
    scaled = np.rint(arr * scale)
    clipped_mask = (scaled < info.min) | (scaled > info.max)
    clipped_count = int(np.count_nonzero(clipped_mask))
    if clipped_count > 0:
        LOGGER.warning(
            "Output %s clipped %d voxel(s) to %s range [%d, %d] (observed scaled [%.3g, %.3g])",
            label,
            clipped_count,
            dtype.__name__,
            info.min,
            info.max,
            float(np.min(scaled)),
            float(np.max(scaled)),
        )
        scaled = np.clip(scaled, info.min, info.max)
    return QuantizedVolume(
        array=scaled.astype(dtype),
        slope=1.0 / float(scale),
        intercept=0.0,
        window_center=int(round(window_center)),
        window_width=max(1, int(round(window_width))),
        clipped_count=clipped_count,
    )


def quantize_dynamic_uint16(data: np.ndarray, *, label: str) -> QuantizedVolume:
    """Quantize a 3D or 4D intensity volume to uint16 using a single series-wide linear rescale."""
    arr = np.asarray(data, dtype=np.float64)
    if not np.isfinite(arr).all():
        raise ValueError(f"Output {label} contains non-finite voxels")
    vmin = float(np.min(arr))
    vmax = float(np.max(arr))
    if vmax <= vmin:
        return QuantizedVolume(
            array=np.zeros(arr.shape, dtype=np.uint16),
            slope=1.0,
            intercept=vmin,
            window_center=1,
            window_width=2,
            clipped_count=0,
        )
    if vmin >= 0.0:
        intercept = 0.0
        slope = vmax / 65535.0
    else:
        intercept = vmin
        slope = (vmax - vmin) / 65535.0
    quantized = np.rint((arr - intercept) / slope)
    quantized = np.clip(quantized, 0, 65535).astype(np.uint16)
    p02, p98 = np.percentile(quantized, [2, 98])
    width = max(1, int(round(float(p98 - p02))))
    center = int(round(float(p02 + width / 2.0)))
    return QuantizedVolume(
        array=quantized,
        slope=slope,
        intercept=intercept,
        window_center=center,
        window_width=width,
        clipped_count=0,
    )


def _source_series_prefix(source_image: Any) -> str:
    if shared is not None:
        return shared._source_series_name(source_image)
    meta = get_meta(source_image)
    for key in ("SeriesDescription", "SequenceDescription", "ProtocolName"):
        val = meta.get(key)
        if val:
            return str(val[0] if isinstance(val, (list, tuple)) else val)
    return "dwipreproc"


def _build_derived_frame(
    pixels_yx: np.ndarray,
    *,
    source_image: Any,
    series_index: int,
    image_index: int,
    slice_index: int,
    repetition_index: int,
    series_uid: str,
    series_name: str,
    product_token: str,
    processing: dict[str, str],
    extra_meta: dict[str, Any],
    keep_diffusion: bool = False,
) -> ismrmrd.Image:
    """Create a single stamped 2D derived ismrmrd.Image preserving source geometry."""
    output = ismrmrd.Image.from_array(np.ascontiguousarray(pixels_yx), transpose=False)
    header = source_image.getHead()
    header.data_type = output.data_type
    header.image_type = ismrmrd.IMTYPE_MAGNITUDE
    header.image_series_index = int(series_index)
    header.image_index = int(image_index)
    header.slice = int(slice_index)
    header.repetition = int(repetition_index)
    header.contrast = 0
    header.phase = 0
    header.set = 0
    header.average = 0
    output.setHead(header)

    source_meta = get_meta(source_image)
    meta = dict(source_meta)
    if not keep_diffusion:
        for key in STALE_DIFFUSION_KEYS:
            meta.pop(key, None)

    if openrecon_metadata is not None:
        openrecon_metadata.stamp_derived(
            meta,
            source_meta,
            product_token,
            series_uid,
            processing,
        )
    else:
        for key in ("IceMiniHead", "ImageTypeValue3", "SOPInstanceUID", "SOPClassUID"):
            meta.pop(key, None)
        meta.update(processing)
        image_type = f"DERIVED\\PRIMARY\\M\\{product_token}"
        meta.update(
            {
                "ImageType": image_type,
                "DicomImageType": image_type,
                "ImageTypeValue4": product_token,
                "ComplexImageComponent": "MAGNITUDE",
                "SeriesInstanceUID": series_uid,
                "OpenReconImageUID": _new_uid(),
                "OpenReconProduct": product_token,
            }
        )

    safe_series_name = series_name[:64]
    meta.update(
        {
            "Keep_image_geometry": 1,
            "DataRole": "Image",
            "SeriesDescription": safe_series_name,
            "SequenceDescription": safe_series_name,
            "SequenceDescriptionAdditional": f"_{product_token}",
            "ImageProcessingHistory": ["FIRE", "DWIPREPROC", product_token],
            "NumberInSeries": int(image_index),
            "SliceNo": int(slice_index) + 1,
        }
    )
    meta.update(extra_meta)

    mrd_meta = ismrmrd.Meta()
    for key, val in meta.items():
        if val is None:
            continue
        if isinstance(val, (list, tuple)):
            mrd_meta[key] = [str(v) for v in val]
        elif isinstance(val, bool):
            mrd_meta[key] = 1 if val else 0
        elif isinstance(val, (int, float)):
            if math.isfinite(val):
                mrd_meta[key] = val
        else:
            mrd_meta[key] = str(val)
    output.attribute_string = mrd_meta.serialize()
    return output


def _build_3d_series(
    qvol: QuantizedVolume,
    *,
    dataset: AssembledDataset,
    series_index: int,
    suffix: str,
    product_token: str,
    units: str,
    processing: dict[str, str],
    common_extra: dict[str, Any],
) -> list[ismrmrd.Image]:
    arr = qvol.array
    if arr.ndim != 3:
        raise ValueError(f"Expected 3D volume for {product_token}, got {arr.shape}")
    nz = arr.shape[2]
    if nz != len(dataset.ap_mag.reference_slices):
        raise ValueError(
            f"Slice count mismatch for {product_token}: {nz} vs {len(dataset.ap_mag.reference_slices)}"
        )
    series_uid = _new_uid()
    prefix = _source_series_prefix(dataset.ap_mag.reference_slices[0])
    series_name = f"{prefix}-{suffix}"
    frames: list[ismrmrd.Image] = []
    for k, src_img in enumerate(dataset.ap_mag.reference_slices):
        plane = nifti_slice_to_mrd_plane(arr[:, :, k])
        extra = {
            **common_extra,
            "RescaleSlope": qvol.slope,
            "RescaleIntercept": qvol.intercept,
            "WindowCenter": qvol.window_center,
            "WindowWidth": qvol.window_width,
            "OpenReconQuantizationSlope": qvol.slope,
            "OpenReconQuantizationIntercept": qvol.intercept,
            "OpenReconUnits": units,
            "OpenReconClippedVoxels": qvol.clipped_count,
        }
        frames.append(
            _build_derived_frame(
                plane,
                source_image=src_img,
                series_index=series_index,
                image_index=k + 1,
                slice_index=k,
                repetition_index=0,
                series_uid=series_uid,
                series_name=series_name,
                product_token=product_token,
                processing=processing,
                extra_meta=extra,
            )
        )
    return frames


def _build_4d_dwi_series(
    qvol: QuantizedVolume,
    *,
    bvals: np.ndarray,
    bvecs_fsl: np.ndarray,
    dataset: AssembledDataset,
    series_index: int,
    processing: dict[str, str],
    common_extra: dict[str, Any],
) -> list[ismrmrd.Image]:
    arr = qvol.array
    if arr.ndim != 4:
        raise ValueError(f"Expected 4D volume for DWI_PREPROC, got {arr.shape}")
    _, _, nz, nv = arr.shape
    series_uid = _new_uid()
    prefix = _source_series_prefix(dataset.ap_mag.reference_slices[0])
    series_name = f"{prefix}-dwi-preproc"
    frames: list[ismrmrd.Image] = []
    img_idx = 0
    for v in range(nv):
        bval = float(bvals[v])
        bvec_fsl = bvecs_fsl[:, v]
        bvec_lps = fsl_bvec_to_lps(bvec_fsl, dataset.ap_mag.affine)
        src_slices = (
            dataset.ap_mag.volume_slices[v]
            if v < len(dataset.ap_mag.volume_slices)
            else dataset.ap_mag.reference_slices
        )
        for k in range(nz):
            img_idx += 1
            plane = nifti_slice_to_mrd_plane(arr[:, :, k, v])
            extra = {
                **common_extra,
                "RescaleSlope": qvol.slope,
                "RescaleIntercept": qvol.intercept,
                "WindowCenter": qvol.window_center,
                "WindowWidth": qvol.window_width,
                "OpenReconQuantizationSlope": qvol.slope,
                "OpenReconQuantizationIntercept": qvol.intercept,
                "OpenReconUnits": "a.u.",
                "OpenReconClippedVoxels": qvol.clipped_count,
                "OpenReconVolumeIndex": v,
                "DiffusionBValue": bval,
                "BValue": bval,
                "DiffusionGradientFrame": "lps",
                "DiffusionGradientDirection": [f"{c:.8g}" for c in bvec_lps],
                "BVecFSL": [f"{c:.8g}" for c in bvec_fsl],
            }
            frames.append(
                _build_derived_frame(
                    plane,
                    source_image=src_slices[k],
                    series_index=series_index,
                    image_index=img_idx,
                    slice_index=k,
                    repetition_index=v,
                    series_uid=series_uid,
                    series_name=series_name,
                    product_token="DWI_PREPROC",
                    processing=processing,
                    extra_meta=extra,
                    keep_diffusion=True,
                )
            )
    return frames


def build_output_batches(
    dataset: AssembledDataset,
    pipeline_result: PipelineResult,
    *,
    adapter_path: str | Path,
    parameters: dict[str, Any],
    send_fa: bool = True,
    send_md: bool = True,
    send_b0: bool = True,
    send_mask: bool = True,
    send_dwi: bool = False,
    send_dec: bool = False,
) -> list[tuple[str, list[ismrmrd.Image]]]:
    """Package requested pipeline products into consecutive per-series MRD image batches."""
    if openrecon_metadata is not None:
        processing = openrecon_metadata.processing_metadata(
            "dwipreproc", str(adapter_path), parameters
        )
    else:
        processing = {
            "OpenReconSoftware": "dwipreproc",
            "OpenReconSoftwareVersion": "0.2.0",
            "OpenReconContainerVersion": "0.2.0",
        }

    common_extra: dict[str, Any] = {
        "OpenReconDenoisingMode": pipeline_result.denoising_mode,
        "OpenReconPEMode": pipeline_result.pe_mode,
        "OpenReconTopupApplied": "true" if pipeline_result.topup_applied else "false",
        "OpenReconPEProfile": pipeline_result.pe_profile,
        "OpenReconAPAcqParams": pipeline_result.ap_pe_row,
        "OpenReconPAAcqParams": pipeline_result.pa_pe_row or "",
        "OpenReconPhaseUnitsResolved": (
            dataset.ap_phase.phase_units_resolved if dataset.ap_phase is not None else "none"
        )
        or "none",
        "OpenReconThreads": pipeline_result.threads,
        "OpenReconEddySeed": (
            "random" if pipeline_result.eddy_seed is None else str(pipeline_result.eddy_seed)
        ),
    }
    if dataset.ap_metadata_pe_row and dataset.ap_metadata_pe_row != pipeline_result.ap_pe_row:
        common_extra["OpenReconMetadataPEDiscrepancy"] = (
            f"used={pipeline_result.ap_pe_row};metadata={dataset.ap_metadata_pe_row}"
        )

    used_series = set(dataset.input_series_indices)
    batches: list[tuple[str, list[ismrmrd.Image]]] = []

    mask_data: np.ndarray | None = None
    if "mask" in pipeline_result.artifacts:
        mask_data = np.asarray(nib.load(str(pipeline_result.artifacts["mask"])).dataobj)

    if send_fa and "fa" in pipeline_result.artifacts:
        fa_arr = _clean_volume(
            np.asarray(nib.load(str(pipeline_result.artifacts["fa"])).dataobj),
            mask_data,
            "FA",
        )
        qvol = quantize_fixed_scale(
            fa_arr,
            scale=10000.0,
            dtype=np.uint16,
            label="FA",
            window_center=5000.0,
            window_width=10000.0,
            clamp_negative_eps=1e-4,
        )
        sidx = _allocate_series_index(PREFERRED_SERIES_INDICES["fa"], used_series)
        batches.append(
            (
                "fa",
                _build_3d_series(
                    qvol,
                    dataset=dataset,
                    series_index=sidx,
                    suffix="fa",
                    product_token="DWI_FA",
                    units="dimensionless",
                    processing=processing,
                    common_extra=common_extra,
                ),
            )
        )

    if send_md and "md" in pipeline_result.artifacts:
        md_arr = _clean_volume(
            np.asarray(nib.load(str(pipeline_result.artifacts["md"])).dataobj),
            mask_data,
            "MD",
        )
        qvol = quantize_fixed_scale(
            md_arr,
            scale=1000000.0,
            dtype=np.int16,
            label="MD",
            window_center=1500.0,
            window_width=3000.0,
        )
        sidx = _allocate_series_index(PREFERRED_SERIES_INDICES["md"], used_series)
        batches.append(
            (
                "md",
                _build_3d_series(
                    qvol,
                    dataset=dataset,
                    series_index=sidx,
                    suffix="md",
                    product_token="DWI_MD",
                    units="mm2/s",
                    processing=processing,
                    common_extra=common_extra,
                ),
            )
        )

    if send_b0 and "meanb0" in pipeline_result.artifacts:
        b0_arr = _clean_volume(
            np.asarray(nib.load(str(pipeline_result.artifacts["meanb0"])).dataobj),
            None,
            "meanb0",
        )
        qvol = quantize_dynamic_uint16(b0_arr, label="meanb0")
        sidx = _allocate_series_index(PREFERRED_SERIES_INDICES["meanb0"], used_series)
        batches.append(
            (
                "meanb0",
                _build_3d_series(
                    qvol,
                    dataset=dataset,
                    series_index=sidx,
                    suffix="meanb0",
                    product_token="DWI_B0",
                    units="a.u.",
                    processing=processing,
                    common_extra=common_extra,
                ),
            )
        )

    if send_mask and mask_data is not None:
        mask_bin = (np.asarray(mask_data, dtype=np.float64) > 0.5).astype(np.uint16)
        qvol = QuantizedVolume(
            array=mask_bin,
            slope=1.0,
            intercept=0.0,
            window_center=1,
            window_width=1,
            clipped_count=0,
        )
        sidx = _allocate_series_index(PREFERRED_SERIES_INDICES["mask"], used_series)
        batches.append(
            (
                "mask",
                _build_3d_series(
                    qvol,
                    dataset=dataset,
                    series_index=sidx,
                    suffix="mask",
                    product_token="DWI_MASK",
                    units="binary",
                    processing=processing,
                    common_extra=common_extra,
                ),
            )
        )

    if send_dwi and "dwi_eddy_ba_nii" in pipeline_result.artifacts:
        dwi_arr = _clean_volume(
            np.asarray(nib.load(str(pipeline_result.artifacts["dwi_eddy_ba_nii"])).dataobj),
            None,
            "dwi_eddy_BA",
        )
        bvals = np.atleast_1d(np.loadtxt(str(pipeline_result.artifacts["dwi_eddy_ba_bval"]), dtype=float))
        bvecs = np.loadtxt(str(pipeline_result.artifacts["dwi_eddy_ba_bvec"]), dtype=float)
        if bvecs.ndim == 1:
            bvecs = bvecs.reshape(3, 1)
        elif bvecs.shape[0] != 3 and bvecs.shape[1] == 3:
            bvecs = bvecs.T
        qvol = quantize_dynamic_uint16(dwi_arr, label="dwi_eddy_BA")
        sidx = _allocate_series_index(PREFERRED_SERIES_INDICES["dwi"], used_series)
        batches.append(
            (
                "dwi",
                _build_4d_dwi_series(
                    qvol,
                    bvals=bvals,
                    bvecs_fsl=bvecs,
                    dataset=dataset,
                    series_index=sidx,
                    processing=processing,
                    common_extra=common_extra,
                ),
            )
        )

    if send_dec and "dec" in pipeline_result.artifacts:
        dec_arr = _clean_volume(
            np.asarray(nib.load(str(pipeline_result.artifacts["dec"])).dataobj),
            mask_data,
            "DEC",
        )
        if dec_arr.ndim != 4 or dec_arr.shape[3] != 3:
            raise ValueError(f"Expected 4D (X,Y,Z,3) DEC volume, got {dec_arr.shape}")
        for axis_idx, (key, suffix, token) in enumerate(
            (
                ("dec_x", "dec-x", "DWI_DEC_X"),
                ("dec_y", "dec-y", "DWI_DEC_Y"),
                ("dec_z", "dec-z", "DWI_DEC_Z"),
            )
        ):
            qvol = quantize_fixed_scale(
                dec_arr[:, :, :, axis_idx],
                scale=10000.0,
                dtype=np.int16,
                label=token,
                window_center=0.0,
                window_width=20000.0,
            )
            sidx = _allocate_series_index(PREFERRED_SERIES_INDICES[key], used_series)
            batches.append(
                (
                    key,
                    _build_3d_series(
                        qvol,
                        dataset=dataset,
                        series_index=sidx,
                        suffix=suffix,
                        product_token=token,
                        units="dimensionless",
                        processing=processing,
                        common_extra=common_extra,
                    ),
                )
            )

    return batches
