"""MRD ingestion, dynamic magnitude/phase classification, geometry, and gradients."""

from __future__ import annotations

import base64
import logging
import re
import xml.etree.ElementTree as ET
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import ismrmrd
import nibabel as nib
import numpy as np

try:
    import openreconi2iexample as shared
except ImportError:  # pragma: no cover - unit tests outside container
    shared = None

LOGGER = logging.getLogger("dwipreproc.mrd")

LPS_TO_RAS = np.array([-1.0, -1.0, 1.0], dtype=float)
B0_THRESHOLD = 50.0
DERIVED_DWI_TOKENS = frozenset({"ADC", "TRACEW", "EXP", "COLFA", "TENSOR", "FA"})
MINIHEAD_DIAG_STRING_KEYS = (
    "ImageType",
    "ComplexImageComponent",
    "InPlanePhaseEncodingDirection",
    "DiffusionDirectionality",
)
MINIHEAD_DIAG_NUMBER_KEYS = (
    "B_value",
    "PhaseEncodingDirectionPositive",
)
MINIHEAD_DIAG_ARRAY_KEYS = (
    "DiffusionGradientDirection",
)
SAFE_DIAG_META_KEYS = (
    "SeriesDescription",
    "SequenceDescription",
    "ProtocolName",
    "ImageType",
    "DicomImageType",
    "ImageTypeValue3",
    "ImageTypeValue4",
    "ComplexImageComponent",
    "PhaseEncodingDirection",
    "InPlanePhaseEncodingDirectionDICOM",
    "InPlanePhaseEncodingDirection",
    "PhaseEncodingDirectionPositive",
    "TotalReadoutTime",
    "EffectiveEchoSpacing",
    "RescaleSlope",
    "RescaleIntercept",
    "WindowCenter",
    "WindowWidth",
    "DiffusionBValue",
    "BValue",
    "DiffusionGradientDirection",
    "DiffusionGradientFrame",
    "OpenReconPhaseUnits",
    "OpenReconAcquisitionRole",
)


@dataclass(frozen=True)
class ReconstructedSeries:
    """A 4D volume reconstructed from single-plane 2D MRD images."""

    role: str  # "ap" or "pa"
    component: str  # "magnitude" or "phase"
    series_index: int
    voxels: np.ndarray  # shape (nx, ny, nz, nv), float32 (or signed Siemens counts for phase)
    affine: np.ndarray  # 4x4 RAS NIfTI affine (dcm2niix convention)
    reference_slices: tuple[Any, ...]  # ordered length nz (from volume 0)
    volume_slices: tuple[tuple[Any, ...], ...]  # length nv, each length nz
    bvals: np.ndarray | None  # shape (nv,)
    bvecs_fsl: np.ndarray | None  # shape (3, nv)
    pe_direction: str | None  # e.g. "j-", "j", "i-", "i"
    total_readout_time: float | None
    phase_units_resolved: str | None = None


@dataclass(frozen=True)
class AssembledDataset:
    """Validated AP (+ optional PA) magnitude (+ optional phase) bundle ready for preprocessing."""

    ap_mag: ReconstructedSeries
    pa_mag: ReconstructedSeries | None
    ap_phase: ReconstructedSeries | None
    pa_phase: ReconstructedSeries | None
    use_phase: bool
    input_series_indices: frozenset[int]
    ap_metadata_pe_row: str | None
    pa_metadata_pe_row: str | None
    pe_mode: str = "dual"  # "dual" or "single"
    warnings: tuple[str, ...] = ()

    @property
    def has_pa(self) -> bool:
        return self.pa_mag is not None

    def write_nifti_inputs(self, input_dir: Path) -> dict[str, Path]:
        """Serialize assembled 4D volumes and FSL gradient tables to disk."""
        input_dir.mkdir(parents=True, exist_ok=True)
        paths: dict[str, Path] = {}

        def _save_nii(name: str, data: np.ndarray, affine: np.ndarray, dtype: Any) -> Path:
            out = input_dir / name
            img = nib.Nifti1Image(np.asarray(data, dtype=dtype), affine)
            img.set_qform(affine, code=1)
            img.set_sform(affine, code=1)
            nib.save(img, str(out))
            return out

        def _save_grad(prefix: str, bvals: np.ndarray, bvecs: np.ndarray) -> tuple[Path, Path]:
            bval_path = input_dir / f"{prefix}.bval"
            bvec_path = input_dir / f"{prefix}.bvec"
            bval_path.write_text(
                " ".join(f"{v:g}" for v in bvals.reshape(-1)) + "\n", encoding="utf-8"
            )
            lines = [" ".join(f"{v:.8g}" for v in bvecs[row]) for row in range(3)]
            bvec_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
            return bval_path, bvec_path

        paths["dmri"] = _save_nii("ap_mag.nii.gz", self.ap_mag.voxels, self.ap_mag.affine, np.float32)
        assert self.ap_mag.bvals is not None and self.ap_mag.bvecs_fsl is not None
        paths["bval"], paths["bvec"] = _save_grad("ap_mag", self.ap_mag.bvals, self.ap_mag.bvecs_fsl)

        if self.pa_mag is not None:
            paths["rgpm"] = _save_nii("pa_mag.nii.gz", self.pa_mag.voxels, self.pa_mag.affine, np.float32)
            assert self.pa_mag.bvals is not None and self.pa_mag.bvecs_fsl is not None
            paths["rgpm_bval"], paths["rgpm_bvec"] = _save_grad(
                "pa_mag", self.pa_mag.bvals, self.pa_mag.bvecs_fsl
            )

        if self.use_phase:
            assert self.ap_phase is not None
            paths["dmri_ph"] = _save_nii(
                "ap_phase_signed.nii.gz", self.ap_phase.voxels, self.ap_phase.affine, np.float32
            )
            if self.pa_mag is not None:
                assert self.pa_phase is not None
                paths["rgpm_ph"] = _save_nii(
                    "pa_phase_signed.nii.gz", self.pa_phase.voxels, self.pa_phase.affine, np.float32
                )

        return paths


def mrd_plane_to_nifti_slice(plane_yx: np.ndarray) -> np.ndarray:
    """Convert a 2D MRD plane (ny, nx) to dcm2niix-compatible slice (nx, ny)."""
    return np.asarray(plane_yx)[::-1, :].T


def nifti_slice_to_mrd_plane(slice_xy: np.ndarray) -> np.ndarray:
    """Inverse of mrd_plane_to_nifti_slice: (nx, ny) -> (ny, nx)."""
    return np.asarray(slice_xy).T[::-1, :]


def lps_bvec_to_fsl(g_lps: np.ndarray, affine_ras: np.ndarray) -> np.ndarray:
    """Convert a physical LPS gradient vector to FSL voxel coordinates (dcm2niix rule)."""
    vec = np.asarray(g_lps, dtype=float).reshape(3)
    norm = float(np.linalg.norm(vec))
    if norm < 1e-8:
        return np.zeros(3, dtype=float)
    vec = vec / norm
    g_ras = LPS_TO_RAS * vec
    cols = np.asarray(affine_ras[:3, :3], dtype=float)
    norms = np.linalg.norm(cols, axis=0)
    if np.any(norms <= 0):
        raise ValueError("Affine matrix has zero-length axis vector")
    rot = cols / norms[None, :]
    g_vox = rot.T @ g_ras
    if float(np.linalg.det(cols)) > 0:
        g_vox[0] = -g_vox[0]
    vox_norm = float(np.linalg.norm(g_vox))
    return g_vox / vox_norm if vox_norm > 0 else np.zeros(3, dtype=float)


def fsl_bvec_to_lps(g_fsl: np.ndarray, affine_ras: np.ndarray) -> np.ndarray:
    """Exact inverse of lps_bvec_to_fsl: FSL voxel bvec -> unit physical LPS vector."""
    vec = np.asarray(g_fsl, dtype=float).reshape(3)
    norm = float(np.linalg.norm(vec))
    if norm < 1e-8:
        return np.zeros(3, dtype=float)
    g_vox = vec / norm
    cols = np.asarray(affine_ras[:3, :3], dtype=float)
    norms = np.linalg.norm(cols, axis=0)
    if np.any(norms <= 0):
        raise ValueError("Affine matrix has zero-length axis vector")
    rot = cols / norms[None, :]
    if float(np.linalg.det(cols)) > 0:
        g_vox = g_vox.copy()
        g_vox[0] = -g_vox[0]
    g_ras = rot @ g_vox
    g_lps = LPS_TO_RAS * g_ras
    lps_norm = float(np.linalg.norm(g_lps))
    return g_lps / lps_norm if lps_norm > 0 else np.zeros(3, dtype=float)


def get_meta(image: Any) -> dict[str, Any]:
    """Extract MRD Meta dictionary safely from an ismrmrd.Image."""
    if shared is not None:
        return dict(shared._meta_from_image(image))
    raw = getattr(image, "attribute_string", "")
    if not raw:
        return {}
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="replace")
    try:
        return dict(ismrmrd.Meta.deserialize(raw))
    except Exception:
        return {}


def _meta_values(meta: dict[str, Any], key: str) -> list[str]:
    val = meta.get(key)
    if val is None:
        return []
    if isinstance(val, (list, tuple)):
        return [str(v).strip() for v in val if str(v).strip()]
    text = str(val).strip()
    return [text] if text else []


def _meta_text(meta: dict[str, Any], key: str) -> str:
    vals = _meta_values(meta, key)
    return vals[0] if vals else ""


def _meta_float(meta: dict[str, Any], key: str) -> float | None:
    text = _meta_text(meta, key)
    if not text:
        return None
    try:
        value = float(text)
    except ValueError:
        return None
    return value if np.isfinite(value) else None


def _meta_vector3(meta: dict[str, Any], key: str) -> np.ndarray | None:
    raw = meta.get(key)
    if raw is None:
        return None
    if isinstance(raw, (list, tuple)):
        parts = [str(x).strip() for x in raw if str(x).strip()]
    else:
        parts = [p for p in re.split(r"[\s,;\\]+", str(raw).strip()) if p]
    if len(parts) != 3:
        return None
    try:
        arr = np.array([float(p) for p in parts], dtype=float)
    except ValueError:
        return None
    return arr if np.isfinite(arr).all() else None


def _decode_minihead(meta: dict[str, Any]) -> str:
    encoded = _meta_text(meta, "IceMiniHead")
    if not encoded:
        return ""
    if shared is not None:
        return shared._decode_ice_minihead(encoded) or ""
    try:
        return base64.b64decode(encoded).decode("utf-8", errors="replace")
    except Exception:
        return ""


def _minihead_string(minihead: str, name: str) -> str:
    if not minihead:
        return ""
    match = re.search(rf'<ParamString\."{re.escape(name)}">\s*\{{\s*"([^"]*)"', minihead)
    return match.group(1).strip() if match else ""


def _extract_balanced_block(text: str, start_brace: int) -> tuple[str, int] | None:
    """Return (inner_content, end_index_exclusive) for a balanced '{ ... }' block."""
    if start_brace < 0 or start_brace >= len(text) or text[start_brace] != "{":
        return None
    depth = 0
    in_quotes = False
    for idx in range(start_brace, len(text)):
        ch = text[idx]
        if ch == '"' and (idx == 0 or text[idx - 1] != "\\"):
            in_quotes = not in_quotes
        elif not in_quotes:
            if ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    return text[start_brace + 1 : idx], idx + 1
    return None


def _strip_minihead_directives(body: str) -> str:
    """Strip Siemens XProtocol metadata directives like <Precision> 6 or <LimitRange> { ... }."""
    cleaned = re.sub(r"<Precision>\s*\d+", " ", body)
    cleaned = re.sub(r"<MaxSize>\s*\d+", " ", cleaned)
    cleaned = re.sub(r"<MinSize>\s*\d+", " ", cleaned)
    cleaned = re.sub(r"<LimitRange>\s*\{[^}]*\}", " ", cleaned)
    cleaned = re.sub(r"<(?:Label|Tooltip|Unit|Visible|Class)>\s*\"[^\"]*\"", " ", cleaned)
    cleaned = re.sub(r"<Default>\s*<Param\w+\.\s*\"[^\"]*\">\s*\{[^}]*\}", " ", cleaned)
    return cleaned


def _minihead_number(minihead: str, name: str) -> float | None:
    if not minihead:
        return None
    match = re.search(rf'<Param(?:Long|Double)\."{re.escape(name)}">\s*\{{', minihead)
    if not match:
        return None
    block = _extract_balanced_block(minihead, match.end() - 1)
    if block is None:
        return None
    body = _strip_minihead_directives(block[0])
    nums = re.findall(r"[-+]?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?", body)
    if not nums:
        return None
    try:
        val = float(nums[-1])
    except ValueError:
        return None
    return val if np.isfinite(val) else None


def _minihead_double_array(minihead: str, name: str) -> np.ndarray | None:
    if not minihead:
        return None
    match = re.search(rf'<ParamArray\."{re.escape(name)}">\s*\{{', minihead)
    if not match:
        return None
    block = _extract_balanced_block(minihead, match.end() - 1)
    if block is None:
        return None
    body = _strip_minihead_directives(block[0])
    # Parse each positional element '{ ... }' inside the ParamArray body.
    # Empty braces '{ }' represent 0.0 in Siemens XProtocol / IceMiniHead.
    values: list[float] = []
    pos = 0
    while pos < len(body):
        brace = body.find("{", pos)
        if brace == -1:
            break
        elem = _extract_balanced_block(body, brace)
        if elem is None:
            break
        elem_body, pos = elem
        elem_clean = _strip_minihead_directives(elem_body)
        nums = re.findall(r"[-+]?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?", elem_clean)
        if not nums:
            values.append(0.0)
        else:
            try:
                values.append(float(nums[0]))
            except ValueError:
                return None
    if len(values) != 3:
        return None
    arr = np.array(values, dtype=float)
    return arr if np.isfinite(arr).all() else None


def validate_single_image(image: Any) -> None:
    """Validate single-channel, single-plane reconstructed MRD image geometry & values."""
    if not isinstance(image, ismrmrd.Image):
        raise ValueError(f"Expected ismrmrd.Image messages, got {type(image).__name__}")
    header = image.getHead()
    data = np.asarray(image.data)
    if np.iscomplexobj(data):
        raise ValueError("Complex-typed MRD images are not supported; send magnitude and phase series")
    nx, ny, nz = map(int, header.matrix_size)
    if int(header.channels) != 1 or nz != 1 or data.shape != (1, 1, ny, nx) or min(nx, ny) < 1:
        raise ValueError(
            f"dwipreproc requires single-channel 2D MRD images matching matrix_size; "
            f"got channels={header.channels}, matrix_size={(nx, ny, nz)}, data.shape={data.shape}"
        )
    if not np.isfinite(data).all():
        raise ValueError("Input MRD image contains non-finite pixel values")
    fov = np.asarray(header.field_of_view, dtype=float)
    pos = np.asarray(header.position, dtype=float)
    axes = np.array([header.read_dir, header.phase_dir, header.slice_dir], dtype=float)
    if not np.isfinite(fov).all() or np.any(fov <= 0) or not np.isfinite(pos).all():
        raise ValueError("Input MRD image has invalid field_of_view or position")
    if not np.isfinite(axes).all() or not np.allclose(axes @ axes.T, np.eye(3), atol=1e-3):
        raise ValueError("Input MRD read_dir, phase_dir, and slice_dir must be orthonormal")
    if not np.allclose(np.cross(axes[0], axes[1]), axes[2], atol=1e-3):
        raise ValueError("Input MRD directions must form a right-handed coordinate system")


def _series_description_text(meta: dict[str, Any]) -> str:
    parts = [
        _meta_text(meta, key)
        for key in ("SeriesDescription", "SequenceDescription", "ProtocolName", "ImageComments")
    ]
    return " ".join(p for p in parts if p)


def _is_derived_dwi_product(meta: dict[str, Any]) -> str | None:
    """Detect Siemens inline derived diffusion maps (ADC, TRACEW, EXP, ColFA, TENSOR, FA)."""
    tokens: list[str] = []
    for key in ("ImageType", "DicomImageType", "ImageTypeText", "ImageTypeValue3", "ImageTypeValue4"):
        for val in _meta_values(meta, key):
            tokens.extend(tok.strip().upper() for tok in re.split(r"[\\/\s,]+", val) if tok.strip())
    minihead = _decode_minihead(meta)
    mh_img_type = _minihead_string(minihead, "ImageType")
    if mh_img_type:
        tokens.extend(tok.strip().upper() for tok in re.split(r"[\\/\s,]+", mh_img_type) if tok.strip())
    for tok in tokens:
        if tok in DERIVED_DWI_TOKENS:
            return tok

    desc = _series_description_text(meta).upper()
    match = re.search(r"(?:^|[_\-\s/])(ADC|TRACEW|EXP|COLFA|TENSOR)(?:$|[_\-\s/])", desc)
    if match:
        return match.group(1)
    return None


def classify_component_detailed(
    image: Any,
    meta: dict[str, Any],
    series_overrides: dict[str, int],
) -> tuple[str, str]:
    """Classify an MRD image as 'magnitude' or 'phase' with a diagnostic reason.

    Matches QSMxT's scanner-tested precedence:
    1. Explicit series overrides win (contradiction with explicit metadata fails).
    2. Explicit MRD IMTYPE_PHASE wins (contradiction with explicit MAGNITUDE meta fails).
    3. Explicit metadata (ComplexImageComponent, ImageType/ImageTypeValue3/4, IceMiniHead,
       or _PHA/_PH/PHASE series name) can identify phase even when a scanner leaves
       header.image_type as IMTYPE_MAGNITUDE (0 or 1).
    4. Fallback to header.image_type == IMTYPE_MAGNITUDE (or 0).
    """
    header = image.getHead()
    series_idx = int(header.image_series_index)
    img_type = int(header.image_type)

    override_comp: str | None = None
    if series_idx >= 0:
        in_phase_ov = series_idx in (
            series_overrides.get("apphaseseries", -1),
            series_overrides.get("paphaseseries", -1),
        )
        in_mag_ov = series_idx in (
            series_overrides.get("apseries", -1),
            series_overrides.get("paseries", -1),
        )
        if in_phase_ov and in_mag_ov:
            raise ValueError(f"Series {series_idx} is configured as both magnitude and phase override")
        if in_phase_ov:
            override_comp = "phase"
        elif in_mag_ov:
            override_comp = "magnitude"

    meta_votes: set[str] = set()
    meta_reasons: list[str] = []

    cic = _meta_text(meta, "ComplexImageComponent").upper()
    if cic in ("PHASE", "P"):
        meta_votes.add("phase")
        meta_reasons.append(f"ComplexImageComponent={cic}")
    elif cic in ("MAGNITUDE", "M"):
        meta_votes.add("magnitude")
        meta_reasons.append(f"ComplexImageComponent={cic}")

    image_type_tokens: list[str] = []
    for key in ("ImageType", "DicomImageType", "ImageTypeText", "ImageTypeValue3", "ImageTypeValue4"):
        for val in _meta_values(meta, key):
            image_type_tokens.extend(tok.strip().upper() for tok in val.split("\\") if tok.strip())
    minihead = _decode_minihead(meta)
    mh_img_type = _minihead_string(minihead, "ImageType")
    if mh_img_type:
        image_type_tokens.extend(tok.strip().upper() for tok in mh_img_type.split("\\") if tok.strip())
    mh_cic = _minihead_string(minihead, "ComplexImageComponent").upper()
    if mh_cic in ("PHASE", "P"):
        meta_votes.add("phase")
        meta_reasons.append(f"IceMiniHead.ComplexImageComponent={mh_cic}")
    elif mh_cic in ("MAGNITUDE", "M"):
        meta_votes.add("magnitude")
        meta_reasons.append(f"IceMiniHead.ComplexImageComponent={mh_cic}")

    if "PHASE" in image_type_tokens or "P" in image_type_tokens:
        meta_votes.add("phase")
        meta_reasons.append("ImageType=P")
    elif "M" in image_type_tokens or "MAGNITUDE" in image_type_tokens:
        meta_votes.add("magnitude")
        meta_reasons.append("ImageType=M")

    # Series name hint (mirrors QSMxT _classify_series for _Pha/_ph/PHASE)
    desc_upper = _series_description_text(meta).upper()
    name_vote: str | None = None
    if re.search(r"(?:^|[_\-\s/\\])(PHASE|PHA|PH)(?:$|[_\-\s/\\])", desc_upper) or desc_upper.endswith("_PHA"):
        name_vote = "phase"

    if len(meta_votes) > 1:
        raise ValueError(
            f"Contradictory magnitude/phase metadata for series {series_idx}: {meta_reasons}"
        )

    explicit_meta = next(iter(meta_votes)) if len(meta_votes) == 1 else None

    if override_comp is not None:
        if explicit_meta is not None and explicit_meta != override_comp:
            raise ValueError(
                f"Contradictory magnitude/phase classification for series {series_idx}: "
                f"override={override_comp}, meta={meta_reasons}"
            )
        if img_type == int(ismrmrd.IMTYPE_PHASE) and override_comp != "phase":
            raise ValueError(
                f"Contradictory magnitude/phase classification for series {series_idx}: "
                f"override={override_comp}, image_type=IMTYPE_PHASE"
            )
        return override_comp, f"override({override_comp})"

    if img_type == int(ismrmrd.IMTYPE_PHASE):
        if explicit_meta == "magnitude":
            raise ValueError(
                f"Contradictory magnitude/phase classification for series {series_idx}: "
                f"image_type=IMTYPE_PHASE, meta={meta_reasons}"
            )
        return "phase", "IMTYPE_PHASE" + (f"+{','.join(meta_reasons)}" if meta_reasons else "")

    if explicit_meta == "phase":
        suffix = " (overriding IMTYPE_MAGNITUDE)" if img_type == int(ismrmrd.IMTYPE_MAGNITUDE) else ""
        return "phase", f"meta({','.join(meta_reasons)}){suffix}"

    if explicit_meta == "magnitude":
        return "magnitude", f"meta({','.join(meta_reasons)})"

    if name_vote == "phase":
        suffix = " (overriding IMTYPE_MAGNITUDE)" if img_type == int(ismrmrd.IMTYPE_MAGNITUDE) else ""
        return "phase", f"series_name{suffix}"

    if img_type in (0, int(ismrmrd.IMTYPE_MAGNITUDE)):
        return "magnitude", "IMTYPE_MAGNITUDE" if img_type == int(ismrmrd.IMTYPE_MAGNITUDE) else "image_type=0"

    raise ValueError(
        f"Unable to classify series {series_idx} as magnitude or phase from MRD image_type={img_type} or metadata"
    )


def classify_component(
    image: Any,
    meta: dict[str, Any],
    series_overrides: dict[str, int],
) -> str:
    """Classify an MRD image as 'magnitude' or 'phase', rejecting contradictions."""
    comp, _ = classify_component_detailed(image, meta, series_overrides)
    return comp


def _summarize_xml_metadata(metadata: Any) -> str:
    """Produce a concise, PHI-free summary of the ISMRMRD XML header."""
    if metadata is None:
        return "xml_metadata=None"
    xml_str = ""
    if isinstance(metadata, (bytes, bytearray)):
        xml_str = metadata.decode("utf-8", errors="replace")
    elif isinstance(metadata, str):
        xml_str = metadata
    elif hasattr(metadata, "toXML"):
        try:
            raw = metadata.toXML("utf-8")
            xml_str = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else str(raw)
        except Exception:
            return f"xml_metadata=unserializable({type(metadata).__name__})"
    if not xml_str.strip():
        return "xml_metadata=empty"
    try:
        root = ET.fromstring(xml_str)
    except ET.ParseError as exc:
        return f"xml_metadata=parse_error({exc})"

    def _local(tag: str) -> str:
        return tag.split("}", 1)[-1]

    protocol = ""
    system_model = ""
    field_strength = ""
    enc_limits: dict[str, str] = {}
    user_param_names: list[str] = []
    for elem in root.iter():
        tag = _local(elem.tag)
        text = (elem.text or "").strip()
        if tag == "protocolName" and text and not protocol:
            protocol = text
        elif tag == "systemModel" and text and not system_model:
            system_model = text
        elif tag == "systemFieldStrength_T" and text and not field_strength:
            field_strength = text
        elif tag == "encodingLimits":
            for child in elem:
                cname = _local(child.tag)
                mx = next(((c.text or "").strip() for c in child if _local(c.tag) == "maximum"), "")
                if mx:
                    enc_limits[cname] = mx
        elif tag in ("userParameterLong", "userParameterDouble", "userParameterString", "userParameterBase64"):
            pname = next(((c.text or "").strip() for c in elem if _local(c.tag) == "name"), "")
            if pname and pname not in user_param_names:
                user_param_names.append(pname)
    return (
        f"xml_metadata protocol={protocol!r} model={system_model!r} field_T={field_strength or '?'} "
        f"limits={enc_limits} user_params={user_param_names[:25]}"
    )


def summarize_mrd_stream(
    images: list[Any],
    metadata: Any = None,
    series_overrides: dict[str, int] | None = None,
) -> list[str]:
    """Generate PHI-free diagnostic lines describing every incoming series, phase stats, and IceMiniHead tags."""
    overrides = {
        k: int(v)
        for k, v in (series_overrides or {}).items()
        if v is not None and int(v) >= 0
    }
    lines = [
        f"mrd_diag total_images={len(images)} {_summarize_xml_metadata(metadata)}"
    ]
    if not images:
        return lines

    by_series: dict[int, list[tuple[Any, dict[str, Any]]]] = defaultdict(list)
    for img in images:
        meta = get_meta(img)
        sidx = int(img.getHead().image_series_index)
        by_series[sidx].append((img, meta))

    lines.append(f"mrd_diag incoming_series_indices={sorted(by_series.keys())}")
    for sidx, pairs in sorted(by_series.items()):
        imgs = [p[0] for p in pairs]
        metas = [p[1] for p in pairs]
        img0, meta0 = imgs[0], metas[0]
        h0 = img0.getHead()

        img_types = sorted({int(im.getHead().image_type) for im in imgs})
        dtypes = sorted({str(np.asarray(im.data).dtype) for im in imgs})
        shapes = sorted({tuple(np.asarray(im.data).shape) for im in imgs})
        counters = {
            attr: len({int(getattr(im.getHead(), attr)) for im in imgs})
            for attr in ("slice", "repetition", "set", "contrast", "average", "phase")
        }

        try:
            comp, comp_reason = classify_component_detailed(img0, meta0, overrides)
        except Exception as exc:
            comp, comp_reason = "error", f"ERROR({exc})"
        derived_tok = _is_derived_dwi_product(meta0)

        # Sample pixel stats across up to 32 evenly spaced frames to stay fast on large scans
        step = max(1, len(imgs) // 32)
        sample = np.concatenate([np.asarray(im.data, dtype=np.float64).ravel() for im in imgs[::step]])
        finite = sample[np.isfinite(sample)]
        if finite.size:
            p01, p50, p99 = np.percentile(finite, [1, 50, 99])
            int_like = bool(np.allclose(finite, np.round(finite), atol=1e-4))
            pix_summary = (
                f"min={float(np.min(finite)):.4g} p1={float(p01):.4g} p50={float(p50):.4g} "
                f"p99={float(p99):.4g} max={float(np.max(finite)):.4g} int_like={int_like}"
            )
        else:
            pix_summary = "no_finite_pixels"

        safe_meta = {
            k: meta0[k]
            for k in SAFE_DIAG_META_KEYS
            if k in meta0 and meta0[k] not in (None, "", [])
        }
        all_keys = sorted(str(k) for k in meta0.keys())

        minihead = _decode_minihead(meta0)
        mh_info: dict[str, Any] = {"present": bool(minihead), "bytes": len(minihead)}
        if minihead:
            for k in MINIHEAD_DIAG_STRING_KEYS:
                val = _minihead_string(minihead, k)
                if val:
                    mh_info[k] = val
            for k in MINIHEAD_DIAG_NUMBER_KEYS:
                val = _minihead_number(minihead, k)
                if val is not None:
                    mh_info[k] = val
            for k in MINIHEAD_DIAG_ARRAY_KEYS:
                arr = _minihead_double_array(minihead, k)
                if arr is not None:
                    mh_info[k] = [round(float(x), 5) for x in arr]
            # Also report distinct B_value values across sampled frames from IceMiniHead
            mh_bvals = sorted(
                {
                    round(val, 1)
                    for m in metas[::step]
                    for val in (_minihead_number(_decode_minihead(m), "B_value"),)
                    if val is not None
                }
            )
            if mh_bvals:
                mh_info["sampled_B_values"] = mh_bvals

        geom = (
            f"matrix={tuple(map(int, h0.matrix_size))} fov={[round(float(x), 2) for x in h0.field_of_view]} "
            f"read={[round(float(x), 4) for x in h0.read_dir]} "
            f"phase={[round(float(x), 4) for x in h0.phase_dir]} "
            f"slice={[round(float(x), 4) for x in h0.slice_dir]} "
            f"pos0={[round(float(x), 2) for x in h0.position]}"
        )
        lines.append(
            f"mrd_diag series={sidx} n={len(imgs)} comp={comp}({comp_reason}) "
            f"derived={derived_tok} img_types={img_types} dtypes={dtypes} shapes={shapes} "
            f"counters={counters} pixels=({pix_summary})"
        )
        lines.append(f"mrd_diag series={sidx} geom=({geom})")
        lines.append(
            f"mrd_diag series={sidx} meta_keys={all_keys} safe_meta={safe_meta} minihead={mh_info}"
        )
    return lines


def _extract_pe_direction(meta: dict[str, Any]) -> str | None:
    for key in ("PhaseEncodingDirection", "OpenReconPEDirection"):
        val = _meta_text(meta, key).lower()
        if val in ("i", "i-", "j", "j-", "k", "k-"):
            return val
    minihead = _decode_minihead(meta)
    inplane = (
        _meta_text(meta, "InPlanePhaseEncodingDirectionDICOM")
        or _meta_text(meta, "InPlanePhaseEncodingDirection")
        or _minihead_string(minihead, "InPlanePhaseEncodingDirection")
    ).upper()
    pos_flag = _meta_text(meta, "PhaseEncodingDirectionPositive")
    if not pos_flag and minihead:
        mh_pos = _minihead_number(minihead, "PhaseEncodingDirectionPositive")
        if mh_pos is not None:
            pos_flag = str(int(round(mh_pos)))
    if inplane in ("COL", "ROW") and pos_flag in ("0", "1"):
        axis = "j" if inplane == "COL" else "i"
        return axis if pos_flag == "1" else f"{axis}-"
    return None


def _extract_total_readout_time(meta: dict[str, Any], header: Any) -> float | None:
    trt = _meta_float(meta, "TotalReadoutTime")
    if trt is not None and trt > 0:
        return trt
    ees = _meta_float(meta, "EffectiveEchoSpacing")
    if ees is not None and ees > 0:
        pe_steps = _meta_float(meta, "ReconMatrixPE") or float(header.matrix_size[1])
        if pe_steps > 1:
            return ees * (pe_steps - 1.0)
    return None


def _role_from_description(meta: dict[str, Any]) -> str | None:
    texts = [
        _meta_text(meta, "SeriesDescription"),
        _meta_text(meta, "ProtocolName"),
        _meta_text(meta, "OpenReconAcquisitionRole"),
    ]
    minihead = _decode_minihead(meta)
    if minihead:
        texts.append(_minihead_string(minihead, "SeriesDescription"))
        texts.append(_minihead_string(minihead, "ProtocolName"))
    combined = " ".join(t for t in texts if t).upper()
    if not combined:
        return None
    has_ap = bool(re.search(r"(?:^|[_\-\s/])(AP|PRIMARY)(?:$|[_\-\s/])", combined))
    has_pa = bool(re.search(r"(?:^|[_\-\s/])(PA|RGPM|REVPE|REVERSE)(?:$|[_\-\s/])", combined))
    if has_ap and has_pa:
        raise ValueError(f"Ambiguous AP/PA series description tokens in {combined!r}")
    if has_ap:
        return "ap"
    if has_pa:
        return "pa"
    return None


def _parse_xml_diffusion_info(metadata: Any) -> tuple[str | None, dict[int, tuple[float, np.ndarray]]]:
    """Parse diffusionDimension and optional XML diffusion table from ISMRMRD header."""
    xml_text = ""
    if isinstance(metadata, str):
        xml_text = metadata
    elif metadata is not None:
        try:
            xml_text = metadata.toXML()
            if isinstance(xml_text, bytes):
                xml_text = xml_text.decode("utf-8", errors="replace")
        except Exception:
            xml_text = ""
    if not xml_text or "<" not in xml_text:
        return None, {}

    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return None, {}

    def _strip_ns(tag: str) -> str:
        return tag.split("}", 1)[-1]

    diff_dim: str | None = None
    table: dict[int, tuple[float, np.ndarray]] = {}
    for elem in root.iter():
        tag = _strip_ns(elem.tag)
        if tag == "diffusionDimension" and elem.text:
            diff_dim = elem.text.strip().lower()
        elif tag == "diffusion":
            # ISMRMRD schema: <diffusion><gradientDirection><rl/><ap/><fh/></gradientDirection><bvalue/></diffusion>
            bval_val: float | None = None
            vec_vals: list[float] | None = None
            for child in elem:
                ctag = _strip_ns(child.tag)
                if ctag == "bvalue" and child.text:
                    try:
                        bval_val = float(child.text.strip())
                    except ValueError:
                        pass
                elif ctag == "gradientDirection":
                    coords = {}
                    for sub in child:
                        if sub.text:
                            try:
                                coords[_strip_ns(sub.tag)] = float(sub.text.strip())
                            except ValueError:
                                pass
                    if all(k in coords for k in ("rl", "ap", "fh")):
                        vec_vals = [coords["rl"], coords["ap"], coords["fh"]]
            if bval_val is not None:
                idx = len(table)
                vec = np.array(vec_vals if vec_vals is not None else [0.0, 0.0, 0.0], dtype=float)
                table[idx] = (bval_val, vec)
    return diff_dim, table


def _extract_volume_index(
    images: list[Any],
    metas: list[dict[str, Any]],
    diff_dim: str | None,
) -> list[int]:
    """Assign a deterministic volume index to every image in a series without relying on arrival order."""
    explicit = [_meta_float(m, "OpenReconVolumeIndex") for m in metas]
    if all(v is not None for v in explicit):
        return [int(round(v)) for v in explicit if v is not None]
    explicit2 = [_meta_float(m, "DiffusionVolumeIndex") for m in metas]
    if all(v is not None for v in explicit2):
        return [int(round(v)) for v in explicit2 if v is not None]

    dim_map = {
        "repetition": "repetition",
        "set": "set",
        "contrast": "contrast",
        "average": "average",
        "phase": "phase",
    }
    candidates: list[str] = []
    if diff_dim in dim_map:
        candidates.append(dim_map[diff_dim])
    for attr in ("repetition", "set", "contrast", "average"):
        if attr not in candidates:
            candidates.append(attr)

    # Check if any single counter cleanly partitions images by slice position
    for attr in candidates:
        vals = [int(getattr(im.getHead(), attr)) for im in images]
        if len(set(vals)) > 1:
            return vals

    # Single volume series (all images belong to volume 0)
    return [0] * len(images)


def normalize_phase_to_signed_counts(
    raw_voxels: np.ndarray,
    metas: list[dict[str, Any]],
    phase_units: str = "auto",
) -> tuple[np.ndarray, str]:
    """Normalize phase voxels into Siemens signed counts [-4096, +4096] without min/max scaling."""
    arr = np.asarray(raw_voxels, dtype=np.float64)
    if not np.isfinite(arr).all():
        raise ValueError("Phase volume contains non-finite values")

    mode = (phase_units or "auto").strip().lower()
    if mode not in ("auto", "siemens", "signed", "radians"):
        raise ValueError(f"Unsupported phaseunits={phase_units!r}")

    meta0 = metas[0] if metas else {}
    explicit_unit = (_meta_text(meta0, "OpenReconPhaseUnits") or _meta_text(meta0, "PhaseUnits")).lower()
    slope = _meta_float(meta0, "RescaleSlope")
    intercept = _meta_float(meta0, "RescaleIntercept")

    vmin = float(np.min(arr))
    vmax = float(np.max(arr))

    if mode == "auto":
        if explicit_unit in ("siemens", "siemens_raw", "raw", "counts"):
            mode = "siemens"
        elif explicit_unit in ("signed", "siemens_signed"):
            mode = "signed"
        elif explicit_unit in ("rad", "radian", "radians"):
            mode = "radians"
        elif (
            slope is not None
            and intercept is not None
            and np.isclose(slope, 2.0, atol=1e-4)
            and np.isclose(intercept, -4096.0, atol=1e-2)
            and vmin >= -1e-3
            and vmax <= 4096.0 + 1e-3
        ):
            mode = "siemens"
        elif vmin >= -np.pi - 1e-3 and vmax <= np.pi + 1e-3 and (vmax - vmin) > 0.1 and not np.allclose(arr, np.round(arr)):
            mode = "radians"
        elif vmin < -2.0 * np.pi and vmin >= -4096.5 and vmax <= 4096.5:
            mode = "signed"
        elif vmin >= -1e-3 and vmax > 2.0 * np.pi and vmax <= 4096.5:
            mode = "siemens"
        else:
            raise ValueError(
                f"Ambiguous phase intensity range [{vmin:.4g}, {vmax:.4g}]; "
                "specify phaseunits ('siemens', 'signed', or 'radians')."
            )

    if mode == "siemens":
        if vmin < -1e-3 or vmax > 4096.5:
            raise ValueError(
                f"Expected raw Siemens phase counts in [0, 4095], got [{vmin:.4g}, {vmax:.4g}]"
            )
        signed = 2.0 * arr - 4096.0
        return signed.astype(np.float32), "siemens"

    if mode == "signed":
        if vmin < -4096.5 or vmax > 4096.5:
            raise ValueError(
                f"Expected signed Siemens phase counts in [-4096, 4096], got [{vmin:.4g}, {vmax:.4g}]"
            )
        return arr.astype(np.float32), "signed"

    # radians
    if vmin < -np.pi - 0.05 or vmax > np.pi + 0.05:
        raise ValueError(
            f"Expected wrapped radians in [-pi, pi], got [{vmin:.4g}, {vmax:.4g}]"
        )
    signed = arr * (4096.0 / np.pi)
    return signed.astype(np.float32), "radians"


def _extract_volume_gradient(
    meta: dict[str, Any],
    affine_ras: np.ndarray,
    xml_table: dict[int, tuple[float, np.ndarray]],
    vol_rank: int,
) -> tuple[float, np.ndarray] | None:
    """Extract (bval, bvec_fsl) for one volume from Meta, IceMiniHead, or XML table."""
    minihead = _decode_minihead(meta)

    bval = _meta_float(meta, "DiffusionBValue")
    if bval is None:
        bval = _meta_float(meta, "BValue")
    if bval is None:
        bval = _minihead_number(minihead, "B_value")

    frame = (_meta_text(meta, "DiffusionGradientFrame") or "").lower()
    vec_fsl = _meta_vector3(meta, "BVecFSL")
    vec_lps = _meta_vector3(meta, "BVecLPS")
    vec_generic = _meta_vector3(meta, "DiffusionGradientDirection")
    if vec_generic is None:
        vec_generic = _minihead_double_array(minihead, "DiffusionGradientDirection")

    if bval is not None:
        if bval <= B0_THRESHOLD:
            return float(bval), np.zeros(3, dtype=float)
        if vec_fsl is not None:
            norm = float(np.linalg.norm(vec_fsl))
            return float(bval), (vec_fsl / norm if norm > 0 else np.zeros(3, dtype=float))
        if vec_lps is not None:
            return float(bval), lps_bvec_to_fsl(vec_lps, affine_ras)
        if vec_generic is not None:
            if frame == "fsl":
                norm = float(np.linalg.norm(vec_generic))
                return float(bval), (vec_generic / norm if norm > 0 else np.zeros(3, dtype=float))
            # Default scanner/DICOM DiffusionGradientDirection is physical LPS.
            return float(bval), lps_bvec_to_fsl(vec_generic, affine_ras)
        raise ValueError(f"Volume {vol_rank} has b={bval} but no diffusion gradient direction")

    if vol_rank in xml_table:
        xbval, xvec = xml_table[vol_rank]
        if xbval <= B0_THRESHOLD:
            return float(xbval), np.zeros(3, dtype=float)
        return float(xbval), lps_bvec_to_fsl(xvec, affine_ras)

    return None


def _reconstruct_series(
    images: list[Any],
    metas: list[dict[str, Any]],
    *,
    role: str,
    component: str,
    series_index: int,
    diff_dim: str | None,
    xml_table: dict[int, tuple[float, np.ndarray]],
    phase_units: str,
) -> ReconstructedSeries:
    """Reconstruct a single 4D series with reversible dcm2niix-compatible geometry."""
    vol_indices = _extract_volume_index(images, metas, diff_dim)
    by_vol: dict[int, list[tuple[Any, dict[str, Any]]]] = defaultdict(list)
    for image, meta, vidx in zip(images, metas, vol_indices):
        by_vol[vidx].append((image, meta))

    sorted_vols = sorted(by_vol.keys())
    if not sorted_vols:
        raise ValueError(f"Empty image series {series_index}")

    first_head = images[0].getHead()
    nx, ny, _ = map(int, first_head.matrix_size)
    read_dir = np.asarray(first_head.read_dir, dtype=float)
    phase_dir = np.asarray(first_head.phase_dir, dtype=float)
    slice_dir = np.asarray(first_head.slice_dir, dtype=float)
    fov = np.asarray(first_head.field_of_view, dtype=float)
    dx = float(fov[0]) / float(nx)
    dy = float(fov[1]) / float(ny)

    pos_conv = (_meta_text(metas[0], "OpenReconPositionConvention") or "center").lower()
    if pos_conv not in ("center", "first_voxel"):
        raise ValueError(f"Unsupported OpenReconPositionConvention={pos_conv!r}")

    volume_arrays: list[np.ndarray] = []
    volume_slices: list[tuple[Any, ...]] = []
    ref_positions: np.ndarray | None = None
    dz: float | None = None
    affine: np.ndarray | None = None
    bvals_list: list[float] = []
    bvecs_list: list[np.ndarray] = []
    has_all_grads = True
    has_any_grad = False

    for vrank, vidx in enumerate(sorted_vols):
        pairs = by_vol[vidx]
        # Validate consistent orientation/matrix/FOV across all slices
        for im, _ in pairs:
            hd = im.getHead()
            for field_name in ("matrix_size", "field_of_view", "read_dir", "phase_dir", "slice_dir"):
                if not np.allclose(
                    getattr(hd, field_name), getattr(first_head, field_name), atol=1e-4, rtol=1e-4
                ):
                    raise ValueError(
                        f"Series {series_index} volume {vidx} has inconsistent header.{field_name}"
                    )

        # Sort slices deterministically by physical projection onto slice_dir
        pairs_sorted = sorted(
            pairs, key=lambda item: float(np.dot(np.asarray(item[0].getHead().position, dtype=float), slice_dir))
        )
        positions = np.array([im.getHead().position for im, _ in pairs_sorted], dtype=float)
        if len(pairs_sorted) > 1:
            diffs = np.diff(positions @ slice_dir)
            if np.any(diffs <= 1e-4):
                raise ValueError(
                    f"Series {series_index} volume {vidx} contains duplicate or non-monotonic slice positions"
                )
            med_dz = float(np.median(diffs))
            expected = positions[0] + np.arange(len(pairs_sorted))[:, None] * slice_dir * med_dz
            if not np.allclose(positions, expected, atol=0.01, rtol=0):
                raise ValueError(
                    f"Series {series_index} volume {vidx} slices have irregular spacing or in-plane drift"
                )
        else:
            med_dz = float(fov[2])

        if ref_positions is None:
            ref_positions = positions
            dz = med_dz
            # Build dcm2niix-compatible RAS affine
            if pos_conv == "center":
                origin_lps = (
                    positions[0]
                    - read_dir * dx * (nx - 1) / 2.0
                    + phase_dir * dy * (ny - 1) / 2.0
                )
            else:
                origin_lps = positions[0] + phase_dir * dy * (ny - 1)
            affine = np.eye(4, dtype=float)
            affine[:3, 0] = LPS_TO_RAS * (read_dir * dx)
            affine[:3, 1] = LPS_TO_RAS * (-phase_dir * dy)
            affine[:3, 2] = LPS_TO_RAS * (slice_dir * dz)
            affine[:3, 3] = LPS_TO_RAS * origin_lps
        else:
            if positions.shape != ref_positions.shape or not np.allclose(
                positions, ref_positions, atol=0.01, rtol=0
            ):
                raise ValueError(
                    f"Series {series_index} volume {vidx} slice positions do not match volume 0"
                )

        vol_3d = np.stack(
            [mrd_plane_to_nifti_slice(np.asarray(im.data[0, 0], dtype=np.float32)) for im, _ in pairs_sorted],
            axis=2,
        )
        volume_arrays.append(vol_3d)
        volume_slices.append(tuple(im for im, _ in pairs_sorted))

        assert affine is not None
        grad = _extract_volume_gradient(pairs_sorted[0][1], affine, xml_table, vrank)
        if grad is None:
            has_all_grads = False
        else:
            has_any_grad = True
            bvals_list.append(grad[0])
            bvecs_list.append(grad[1])

    if has_any_grad and not has_all_grads:
        raise ValueError(f"Series {series_index} has gradients on only a subset of volumes")

    voxels_4d = np.stack(volume_arrays, axis=3).astype(np.float32)
    resolved_phase_units: str | None = None
    if component == "phase":
        voxels_4d, resolved_phase_units = normalize_phase_to_signed_counts(
            voxels_4d, metas, phase_units=phase_units
        )

    pe_dir = None
    trt = None
    for m, im in zip(metas, images):
        if pe_dir is None:
            pe_dir = _extract_pe_direction(m)
        if trt is None:
            trt = _extract_total_readout_time(m, im.getHead())
        if pe_dir is not None and trt is not None:
            break

    assert affine is not None
    return ReconstructedSeries(
        role=role,
        component=component,
        series_index=series_index,
        voxels=voxels_4d,
        affine=affine,
        reference_slices=volume_slices[0],
        volume_slices=tuple(volume_slices),
        bvals=np.array(bvals_list, dtype=float) if has_all_grads else None,
        bvecs_fsl=np.column_stack(bvecs_list) if has_all_grads else None,
        pe_direction=pe_dir,
        total_readout_time=trt,
        phase_units_resolved=resolved_phase_units,
    )


def _pe_direction_to_acqp_row(pe_direction: str | None, total_readout_time: float | None) -> str | None:
    if not pe_direction or total_readout_time is None or total_readout_time <= 0:
        return None
    mapping = {
        "i": (1, 0, 0),
        "i-": (-1, 0, 0),
        "j": (0, 1, 0),
        "j-": (0, -1, 0),
        "k": (0, 0, 1),
        "k-": (0, 0, -1),
    }
    vec = mapping.get(pe_direction.lower())
    if vec is None:
        return None
    return f"{vec[0]} {vec[1]} {vec[2]} {total_readout_time:.7g}"


def _opposite_pe(pe_direction: str) -> str:
    return pe_direction[:-1] if pe_direction.endswith("-") else f"{pe_direction}-"


def _assign_series_roles(
    series_buckets: dict[int, tuple[str, list[Any], list[dict[str, Any]]]],
    series_overrides: dict[str, int],
    *,
    allow_single_pe: bool = True,
) -> dict[tuple[str, str], int]:
    """Assign each incoming series to (role, component) in {ap, pa} x {magnitude, phase}."""
    assigned: dict[tuple[str, str], int] = {}
    unassigned: list[tuple[int, str, str | None, str | None, int]] = []

    override_map = {
        series_overrides.get("apseries", -1): ("ap", "magnitude"),
        series_overrides.get("paseries", -1): ("pa", "magnitude"),
        series_overrides.get("apphaseseries", -1): ("ap", "phase"),
        series_overrides.get("paphaseseries", -1): ("pa", "phase"),
    }
    override_map.pop(-1, None)

    for sidx, (comp, imgs, metas) in sorted(series_buckets.items()):
        if sidx in override_map:
            role, expected_comp = override_map[sidx]
            if expected_comp != comp:
                raise ValueError(
                    f"Series {sidx} override expects {expected_comp}, but MRD headers indicate {comp}"
                )
            key = (role, comp)
            if key in assigned:
                raise ValueError(f"Duplicate assignment for {key}: series {assigned[key]} and {sidx}")
            assigned[key] = sidx
            continue

        pe_dir = None
        desc_role = None
        for m in metas:
            if pe_dir is None:
                pe_dir = _extract_pe_direction(m)
            if desc_role is None:
                desc_role = _role_from_description(m)
            if pe_dir is not None and desc_role is not None:
                break
        unassigned.append((sidx, comp, pe_dir, desc_role, len(imgs)))

    if unassigned:
        # First use opposite PE polarities when present across unassigned series
        pe_groups: dict[str, list[tuple[int, str, str | None, int]]] = defaultdict(list)
        no_pe: list[tuple[int, str, str | None, int]] = []
        for sidx, comp, pe_dir, desc_role, count in unassigned:
            if pe_dir is not None:
                pe_groups[pe_dir].append((sidx, comp, desc_role, count))
            else:
                no_pe.append((sidx, comp, desc_role, count))

        if len(pe_groups) == 2:
            keys = sorted(pe_groups.keys())
            if _opposite_pe(keys[0]) != keys[1]:
                raise ValueError(f"Received non-opposite PE directions: {keys}")
            # Decide which PE polarity is AP vs PA:
            # 1) explicit description roles if unanimous
            # 2) larger magnitude image count (primary DWI has more directions than RGPM)
            # 3) j- as AP, j as PA
            pe_role_map: dict[str, str] = {}
            for pe_key in keys:
                desc_votes = {d for _, _, d, _ in pe_groups[pe_key] if d is not None}
                if len(desc_votes) > 1:
                    raise ValueError(f"Conflicting AP/PA descriptions within PE polarity {pe_key}")
                if len(desc_votes) == 1:
                    pe_role_map[pe_key] = next(iter(desc_votes))
            if len(pe_role_map) == 1:
                known_pe, known_role = next(iter(pe_role_map.items()))
                other_pe = keys[1] if keys[0] == known_pe else keys[0]
                pe_role_map[other_pe] = "pa" if known_role == "ap" else "ap"
            elif len(pe_role_map) == 2:
                if len(set(pe_role_map.values())) != 2:
                    raise ValueError(f"Conflicting AP/PA labels across opposite PE polarities: {pe_role_map}")
            else:
                counts = {
                    pe_key: max((cnt for _, comp, _, cnt in pe_groups[pe_key] if comp == "magnitude"), default=0)
                    for pe_key in keys
                }
                if counts[keys[0]] != counts[keys[1]]:
                    ap_pe = keys[0] if counts[keys[0]] > counts[keys[1]] else keys[1]
                elif "j-" in keys:
                    ap_pe = "j-"
                else:
                    ap_pe = keys[0]
                pa_pe = keys[1] if ap_pe == keys[0] else keys[0]
                pe_role_map = {ap_pe: "ap", pa_pe: "pa"}

            for pe_key, items in pe_groups.items():
                role = pe_role_map[pe_key]
                for sidx, comp, _, _ in items:
                    key = (role, comp)
                    if key in assigned:
                        raise ValueError(
                            f"Multiple series match {key}: series {assigned[key]} and {sidx}"
                        )
                    assigned[key] = sidx
        else:
            # Put single-polarity items back into description/fallback assignment
            for pe_key, items in pe_groups.items():
                for sidx, comp, desc_role, count in items:
                    no_pe.append((sidx, comp, desc_role, count))

        # Assign remaining series via explicit description tokens
        still_left: list[tuple[int, str, int]] = []
        for sidx, comp, desc_role, count in no_pe:
            if desc_role is not None:
                key = (desc_role, comp)
                if key in assigned:
                    raise ValueError(
                        f"Multiple series match {key}: series {assigned[key]} and {sidx}"
                    )
                assigned[key] = sidx
            else:
                still_left.append((sidx, comp, count))

        # Final fallback only if unambiguous by count/remaining slot
        for comp in ("magnitude", "phase"):
            comp_left = [item for item in still_left if item[1] == comp]
            if not comp_left:
                continue
            free_roles = [r for r in ("ap", "pa") if (r, comp) not in assigned]
            if len(comp_left) == 1 and len(free_roles) == 1:
                assigned[(free_roles[0], comp)] = comp_left[0][0]
            elif len(comp_left) == 1 and free_roles == ["ap", "pa"] and allow_single_pe:
                # Single-polarity session: the sole incoming series for this component is primary.
                assigned[("ap", comp)] = comp_left[0][0]
            elif len(comp_left) == 2 and len(free_roles) == 2 and comp_left[0][2] != comp_left[1][2]:
                comp_left.sort(key=lambda x: x[2], reverse=True)
                assigned[("ap", comp)] = comp_left[0][0]
                assigned[("pa", comp)] = comp_left[1][0]
            else:
                raise ValueError(
                    f"Cannot unambiguously assign {comp} series {[x[0] for x in comp_left]} to AP/PA; "
                    "provide PhaseEncodingDirection metadata or apseries/paseries overrides."
                )

    # If only a single polarity arrived and its SeriesDescription happened to contain 'PA',
    # promote it to the primary slot when single-PE fallback is permitted.
    if allow_single_pe and ("ap", "magnitude") not in assigned and ("pa", "magnitude") in assigned:
        assigned[("ap", "magnitude")] = assigned.pop(("pa", "magnitude"))
        if ("pa", "phase") in assigned and ("ap", "phase") not in assigned:
            assigned[("ap", "phase")] = assigned.pop(("pa", "phase"))

    return assigned


def _format_bval_summary(bvals: np.ndarray | None) -> str:
    if bvals is None or bvals.size == 0:
        return "none"
    counts: dict[int, int] = defaultdict(int)
    for b in bvals.reshape(-1):
        counts[int(round(float(b)))] += 1
    return ", ".join(f"b={b}:{n}" for b, n in sorted(counts.items()))


def assemble_mrd_dataset(
    images: list[Any],
    metadata: Any = None,
    *,
    phase_units: str = "auto",
    series_overrides: dict[str, int] | None = None,
    pe_mode: str = "auto",
) -> AssembledDataset:
    """Validate, classify, and assemble incoming MRD images into AP (+ optional PA) mag (+ optional phase)."""
    if not images:
        raise ValueError("No reconstructed MRD images were received")

    mode_pe = (pe_mode or "auto").strip().lower()
    if mode_pe not in ("auto", "dual", "single"):
        raise ValueError(f"Unsupported pe_mode={pe_mode!r}; expected 'auto', 'dual', or 'single'")
    allow_single_pe = mode_pe in ("auto", "single")

    overrides = {
        k: int(v)
        for k, v in (series_overrides or {}).items()
        if v is not None and int(v) >= 0
    }
    if len(set(overrides.values())) != len(overrides):
        raise ValueError(f"Configured series index overrides must be distinct: {overrides}")

    for image in images:
        validate_single_image(image)

    diff_dim, xml_table = _parse_xml_diffusion_info(metadata)

    # Group by (image_series_index, component) so even scanners putting mag & phase
    # on the same series_index are still cleanly separated.
    raw_groups: dict[tuple[int, str], tuple[list[Any], list[dict[str, Any]]]] = defaultdict(
        lambda: ([], [])
    )
    input_series_indices: set[int] = set()
    overridden_series = set(overrides.values())
    skipped_derived: list[tuple[int, str]] = []

    for image in images:
        meta = get_meta(image)
        sidx = int(image.getHead().image_series_index)
        input_series_indices.add(sidx)
        comp = classify_component(image, meta, overrides)
        raw_groups[(sidx, comp)][0].append(image)
        raw_groups[(sidx, comp)][1].append(meta)

    # Filter out Siemens inline derived diffusion maps (ADC, TRACEW, EXP, ColFA, TENSOR, FA)
    # when real source series are present and the series was not explicitly selected by override.
    filtered_groups: dict[tuple[int, str], tuple[list[Any], list[dict[str, Any]]]] = {}
    non_derived_present = any(
        (sidx in overridden_series) or (_is_derived_dwi_product(metas[0]) is None)
        for (sidx, _), (_, metas) in raw_groups.items()
    )
    for (sidx, comp), (imgs, metas) in sorted(raw_groups.items()):
        derived_tok = _is_derived_dwi_product(metas[0]) if metas else None
        if derived_tok is not None and sidx not in overridden_series and non_derived_present:
            skipped_derived.append((sidx, derived_tok))
            LOGGER.info(
                "Skipping inline derived diffusion series %d (token=%s, frames=%d)",
                sidx,
                derived_tok,
                len(imgs),
            )
            continue
        filtered_groups[(sidx, comp)] = (imgs, metas)

    warnings: list[str] = []
    if skipped_derived:
        warnings.append(
            "skipped_derived_series:" + ",".join(f"{s}:{t}" for s, t in skipped_derived)
        )

    # Map each (series_index, component) bucket to a unique key while preserving real series_index.
    buckets_by_key: dict[int, tuple[str, list[Any], list[dict[str, Any]]]] = {}
    synthetic_id = 100000
    bucket_real_series: dict[int, int] = {}
    for (sidx, comp), (imgs, metas) in sorted(filtered_groups.items()):
        bkey = sidx if sidx not in buckets_by_key else synthetic_id
        if bkey == synthetic_id:
            synthetic_id += 1
        buckets_by_key[bkey] = (comp, imgs, metas)
        bucket_real_series[bkey] = sidx

    assigned = _assign_series_roles(buckets_by_key, overrides, allow_single_pe=allow_single_pe)

    if ("ap", "magnitude") not in assigned:
        raise ValueError("Missing primary AP magnitude DWI series")

    if mode_pe == "single" and ("pa", "magnitude") in assigned:
        dropped_pa = bucket_real_series[assigned.pop(("pa", "magnitude"))]
        dropped_pa_ph = (
            bucket_real_series[assigned.pop(("pa", "phase"))]
            if ("pa", "phase") in assigned
            else None
        )
        LOGGER.info(
            "pe_mode='single' requested: ignoring reverse-PE series pa_mag=%d pa_phase=%s",
            dropped_pa,
            dropped_pa_ph,
        )
        warnings.append(f"ignored_pa_due_to_single_pe_mode:{dropped_pa}")

    has_pa = ("pa", "magnitude") in assigned
    if not has_pa and mode_pe == "dual":
        raise ValueError(
            "Missing reverse phase-encoding (PA/RGPM) magnitude series; "
            "pe_mode='dual' requires both AP and PA acquisitions."
        )

    has_ap_ph = ("ap", "phase") in assigned
    has_pa_ph = ("pa", "phase") in assigned
    if has_pa:
        if has_ap_ph != has_pa_ph:
            present = "AP" if has_ap_ph else "PA"
            missing = "PA" if has_ap_ph else "AP"
            raise ValueError(
                f"Incomplete phase data received: found {present} phase series without matching {missing} phase series. "
                "Provide phase for both AP and PA for complex denoising, or magnitude only for both."
            )
        use_phase = has_ap_ph and has_pa_ph
        effective_pe_mode = "dual"
    else:
        if has_pa_ph:
            raise ValueError(
                "Received reverse-PE phase series without matching reverse-PE magnitude series."
            )
        use_phase = has_ap_ph
        effective_pe_mode = "single"
        warnings.append("single_pe_fallback_no_pa_series")
        LOGGER.info(
            "Only one phase-encoding polarity received; activating single-PE fallback "
            "(TOPUP will be skipped; EDDY will run without --topup)."
        )

    def _build(role: str, comp: str) -> ReconstructedSeries:
        bkey = assigned[(role, comp)]
        _, imgs, metas = buckets_by_key[bkey]
        # Only pass XML diffusion table to primary AP series if no per-image gradients exist
        table = xml_table if role == "ap" else {}
        return _reconstruct_series(
            imgs,
            metas,
            role=role,
            component=comp,
            series_index=bucket_real_series[bkey],
            diff_dim=diff_dim,
            xml_table=table,
            phase_units=phase_units,
        )

    ap_mag = _build("ap", "magnitude")
    pa_mag = _build("pa", "magnitude") if has_pa else None
    ap_phase = _build("ap", "phase") if use_phase else None
    pa_phase = _build("pa", "phase") if (use_phase and has_pa) else None

    if ap_mag.bvals is None or ap_mag.bvecs_fsl is None:
        raise ValueError("Missing diffusion b-values/b-vectors on primary DWI magnitude series")

    if pa_mag is not None:
        # Validate spatial alignment between AP and PA
        if ap_mag.voxels.shape[:3] != pa_mag.voxels.shape[:3]:
            raise ValueError(
                f"AP spatial shape {ap_mag.voxels.shape[:3]} does not match PA shape {pa_mag.voxels.shape[:3]}"
            )
        aff_diff = float(np.max(np.abs(ap_mag.affine - pa_mag.affine)))
        if not np.allclose(ap_mag.affine, pa_mag.affine, atol=0.01, rtol=0):
            raise ValueError(
                f"AP and PA spatial geometries do not match within 0.01 mm (max affine diff={aff_diff:.5f})"
            )
        if pa_mag.bvals is None or pa_mag.bvecs_fsl is None:
            raise ValueError("Missing diffusion b-values/b-vectors on PA magnitude series")
        LOGGER.info(
            "Assembled dual-PE dataset: ap_series=%d(%s, %s) pa_series=%d(%s, %s) affine_max_diff=%.6g",
            ap_mag.series_index,
            ap_mag.voxels.shape,
            _format_bval_summary(ap_mag.bvals),
            pa_mag.series_index,
            pa_mag.voxels.shape,
            _format_bval_summary(pa_mag.bvals),
            aff_diff,
        )
    else:
        LOGGER.info(
            "Assembled single-PE dataset: ap_series=%d(%s, %s) pe_dir=%s readout_s=%s",
            ap_mag.series_index,
            ap_mag.voxels.shape,
            _format_bval_summary(ap_mag.bvals),
            ap_mag.pe_direction,
            ap_mag.total_readout_time,
        )

    if use_phase:
        assert ap_phase is not None
        pairs_to_check: list[tuple[str, ReconstructedSeries, ReconstructedSeries]] = [
            ("AP", ap_mag, ap_phase)
        ]
        if pa_mag is not None:
            assert pa_phase is not None
            pairs_to_check.append(("PA", pa_mag, pa_phase))
        for label, mag_s, ph_s in pairs_to_check:
            if mag_s.voxels.shape != ph_s.voxels.shape:
                raise ValueError(
                    f"{label} magnitude shape {mag_s.voxels.shape} does not match phase shape {ph_s.voxels.shape}"
                )
            if not np.allclose(mag_s.affine, ph_s.affine, atol=0.01, rtol=0):
                raise ValueError(f"{label} magnitude and phase geometries do not match within 0.01 mm")
            if ph_s.bvals is not None and not np.allclose(mag_s.bvals, ph_s.bvals, atol=1.0):
                raise ValueError(f"{label} magnitude and phase b-values do not match")
            LOGGER.info(
                "Verified %s phase series=%d resolved_units=%s signed_range=[%.2f, %.2f]",
                label,
                ph_s.series_index,
                ph_s.phase_units_resolved,
                float(np.min(ph_s.voxels)),
                float(np.max(ph_s.voxels)),
            )

    ap_meta_row = _pe_direction_to_acqp_row(ap_mag.pe_direction, ap_mag.total_readout_time)
    pa_meta_row = (
        _pe_direction_to_acqp_row(pa_mag.pe_direction, pa_mag.total_readout_time)
        if pa_mag is not None
        else None
    )

    return AssembledDataset(
        ap_mag=ap_mag,
        pa_mag=pa_mag,
        ap_phase=ap_phase,
        pa_phase=pa_phase,
        use_phase=use_phase,
        input_series_indices=frozenset(input_series_indices),
        ap_metadata_pe_row=ap_meta_row,
        pa_metadata_pe_row=pa_meta_row,
        pe_mode=effective_pe_mode,
        warnings=tuple(warnings),
    )
