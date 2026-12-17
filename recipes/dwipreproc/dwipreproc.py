"""OpenRecon DWI preprocessing server module and standalone NIfTI CLI.

Dynamically detects magnitude-only vs magnitude+phase DWI inputs and runs:
- Magnitude-only MP-PCA denoising when only magnitude data are received
- Complex (magnitude + phase) MP-PCA denoising when matching phase data are also received
followed by Gibbs ringing removal, FSL TOPUP + EDDY (+ QC), ANTs N4 bias-field
correction, DTI fitting (FA, MD, DEC), and SSST-CSD estimation.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import sys
import tempfile
import traceback
from pathlib import Path
from typing import Any

import ismrmrd

try:
    import constants
except ImportError:  # pragma: no cover - unit tests outside python-ismrmrd-server
    class _FallbackConstants:
        MRD_LOGGING_INFO = "INFO"
        MRD_LOGGING_WARNING = "WARNING"
        MRD_LOGGING_ERROR = "ERROR"

    constants = _FallbackConstants()

from dwi_mrd import (
    _format_bval_summary,
    assemble_mrd_dataset,
    get_meta,
    summarize_mrd_stream,
)
from dwi_outputs import build_output_batches
from dwi_pipeline import (
    DEFAULT_B0_CNF,
    PipelineConfig,
    VALID_STOPS,
    cpu_budget,
    run_pipeline,
)

LOGGER = logging.getLogger("dwipreproc")
VERSION = os.environ.get("OPENRECON_SOFTWARE_VERSION", "0.2.0")


def _parse_bool(value: Any, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in ("1", "true", "yes", "on"):
        return True
    if text in ("0", "false", "no", "off"):
        return False
    return default


def _parse_int(value: Any, default: int) -> int:
    if value is None or value == "":
        return default
    return int(value)


def _parse_settings(config: Any) -> dict[str, Any]:
    if config in (None, "", "dwipreproc"):
        raw: dict[str, Any] = {}
    elif isinstance(config, str):
        stripped = config.strip()
        if stripped.startswith("{"):
            raw = json.loads(stripped)
        else:
            raw = {}
    elif isinstance(config, dict):
        raw = config
    else:
        raw = {}

    if isinstance(raw.get("parameters"), dict):
        params = dict(raw["parameters"])
    else:
        params = dict(raw)

    eddy_seed_raw = params.get("eddyseed", os.environ.get("DWIPREPROC_EDDY_SEED", "1"))
    if eddy_seed_raw in (None, "", "none", "random"):
        eddy_seed: int | None = None
    else:
        eddy_seed = int(eddy_seed_raw)

    raw_peprofile = str(params.get("peprofile", "reference")).strip().lower()
    inferred_pemode = "auto"
    if raw_peprofile == "reference_single":
        peprofile = "reference"
        inferred_pemode = "single"
    elif raw_peprofile == "metadata_single":
        peprofile = "metadata"
        inferred_pemode = "single"
    elif raw_peprofile == "reference_dual":
        peprofile = "reference"
        inferred_pemode = "dual"
    elif raw_peprofile == "metadata_dual":
        peprofile = "metadata"
        inferred_pemode = "dual"
    else:
        peprofile = raw_peprofile

    explicit_pemode = params.get("pemode", os.environ.get("DWIPREPROC_PE_MODE"))
    pemode = (
        str(explicit_pemode).strip().lower()
        if explicit_pemode not in (None, "")
        else inferred_pemode
    )

    return {
        "phaseunits": str(params.get("phaseunits", "auto")).strip().lower(),
        "peprofile": peprofile,
        "peprofile_raw": raw_peprofile,
        "pemode": pemode,
        "apseries": _parse_int(params.get("apseries"), -1),
        "paseries": _parse_int(params.get("paseries"), -1),
        "apphaseseries": _parse_int(params.get("apphaseseries"), -1),
        "paphaseseries": _parse_int(params.get("paphaseseries"), -1),
        "threads": max(1, _parse_int(params.get("threads", os.environ.get("DWIPREPROC_THREADS")), 4)),
        "sendfa": _parse_bool(params.get("sendfa"), True),
        "sendmd": _parse_bool(params.get("sendmd"), True),
        "sendb0": _parse_bool(params.get("sendb0"), True),
        "sendmask": _parse_bool(params.get("sendmask"), True),
        "senddwi": _parse_bool(params.get("senddwi", os.environ.get("DWIPREPROC_SEND_DWI")), False),
        "senddec": _parse_bool(params.get("senddec", os.environ.get("DWIPREPROC_SEND_DEC")), False),
        "eddyseed": eddy_seed,
        "retainworkdir": str(
            params.get("retainworkdir") or os.environ.get("DWIPREPROC_RETAIN_WORKDIR") or ""
        ).strip(),
    }


def _send_log(connection: Any, level: Any, message: str) -> None:
    if level == constants.MRD_LOGGING_ERROR:
        LOGGER.error(message)
    elif level == constants.MRD_LOGGING_WARNING:
        LOGGER.warning(message)
    else:
        LOGGER.info(message)
    if hasattr(connection, "send_logging"):
        connection.send_logging(level, message)


def process(connection: Any, config: Any, metadata: Any) -> None:
    """OpenRecon MRD server entrypoint."""
    temp_dir: Path | None = None
    retain_path: Path | None = None
    try:
        settings = _parse_settings(config)
        public_params = {
            k: v for k, v in settings.items() if k not in ("retainworkdir",)
        }
        _send_log(
            connection,
            constants.MRD_LOGGING_INFO,
            f"dwipreproc runtime version={VERSION} config_type={type(config).__name__} "
            f"settings={json.dumps(public_params, sort_keys=True)}",
        )

        images: list[Any] = []
        for item in connection:
            if item is None:
                break
            if not isinstance(item, ismrmrd.Image):
                raise ValueError(
                    f"dwipreproc expects reconstructed MRD images, received {type(item).__name__}"
                )
            images.append(item)

        series_overrides = {
            "apseries": settings["apseries"],
            "paseries": settings["paseries"],
            "apphaseseries": settings["apphaseseries"],
            "paphaseseries": settings["paphaseseries"],
        }

        # Log complete PHI-free incoming MRD stream inventory BEFORE assembly/validation
        # so scanner integration logs always capture series IDs, phase ranges, counters,
        # geometry, and IceMiniHead diffusion tags even if an acquisition fails validation.
        for diag_line in summarize_mrd_stream(images, metadata, series_overrides):
            _send_log(connection, constants.MRD_LOGGING_INFO, diag_line)

        dataset = assemble_mrd_dataset(
            images,
            metadata,
            phase_units=settings["phaseunits"],
            series_overrides=series_overrides,
            pe_mode=settings["pemode"],
        )
        mode = "complex" if dataset.use_phase else "magnitude"
        pa_shape_str = str(dataset.pa_mag.voxels.shape) if dataset.pa_mag is not None else "None"
        ap_bvecs_sample = (
            [[round(float(x), 4) for x in dataset.ap_mag.bvecs_fsl[:, i]] for i in range(min(3, dataset.ap_mag.bvecs_fsl.shape[1]))]
            if dataset.ap_mag.bvecs_fsl is not None
            else []
        )
        _send_log(
            connection,
            constants.MRD_LOGGING_INFO,
            f"dwipreproc assembled mode={mode} pe_mode={dataset.pe_mode} "
            f"ap_series={dataset.ap_mag.series_index} ap_shape={dataset.ap_mag.voxels.shape} "
            f"ap_bvals=({_format_bval_summary(dataset.ap_mag.bvals)}) ap_bvecs_first3={ap_bvecs_sample} "
            f"pa_series={dataset.pa_mag.series_index if dataset.pa_mag is not None else None} pa_shape={pa_shape_str} "
            f"phase_units_resolved={dataset.ap_phase.phase_units_resolved if dataset.ap_phase is not None else 'none'} "
            f"ap_meta_pe={dataset.ap_metadata_pe_row} pa_meta_pe={dataset.pa_metadata_pe_row} "
            f"warnings={list(dataset.warnings)} input_series={sorted(dataset.input_series_indices)}",
        )

        if settings["retainworkdir"]:
            retain_path = Path(settings["retainworkdir"]).resolve()
            retain_path.mkdir(parents=True, exist_ok=True)
            work_root = retain_path
        else:
            temp_dir = Path(tempfile.mkdtemp(prefix="dwipreproc_"))
            work_root = temp_dir

        inputs_dir = work_root / "inputs"
        output_dir = work_root / "output"
        input_paths = dataset.write_nifti_inputs(inputs_dir)

        ap_pe_row = None
        pa_pe_row = None
        if settings["peprofile"] == "reference":
            pe_checks = [("AP", dataset.ap_mag.pe_direction)]
            if dataset.pa_mag is not None:
                pe_checks.append(("PA", dataset.pa_mag.pe_direction))
            for label, pe_dir in pe_checks:
                if pe_dir is not None and not pe_dir.lower().startswith("j"):
                    raise ValueError(
                        f"peprofile='reference' assumes column (j/j-) phase encoding, but {label} "
                        f"metadata reports PhaseEncodingDirection={pe_dir!r}. "
                        "Use peprofile='metadata' for non-j phase-encoding axes."
                    )
        elif settings["peprofile"] == "metadata":
            if not dataset.ap_metadata_pe_row:
                raise ValueError(
                    "peprofile='metadata' requires PhaseEncodingDirection and TotalReadoutTime "
                    "on the primary DWI acquisition."
                )
            if dataset.pa_mag is not None and not dataset.pa_metadata_pe_row:
                raise ValueError(
                    "peprofile='metadata' requires PhaseEncodingDirection and TotalReadoutTime "
                    "on both AP and PA acquisitions."
                )
            ap_pe_row = dataset.ap_metadata_pe_row
            pa_pe_row = dataset.pa_metadata_pe_row
        else:
            raise ValueError(f"Unsupported peprofile={settings['peprofile']!r}")

        pipe_cfg = PipelineConfig(
            dmri_path=input_paths["dmri"],
            bval_path=input_paths["bval"],
            bvec_path=input_paths["bvec"],
            rgpm_path=input_paths.get("rgpm"),
            rgpm_bval_path=input_paths.get("rgpm_bval"),
            rgpm_bvec_path=input_paths.get("rgpm_bvec"),
            dmri_ph_path=input_paths.get("dmri_ph"),
            rgpm_ph_path=input_paths.get("rgpm_ph"),
            out_dir=output_dir,
            b0_cnf_path=DEFAULT_B0_CNF,
            pe_profile=settings["peprofile"],
            pe_mode=dataset.pe_mode,
            ap_pe_row=ap_pe_row,
            pa_pe_row=pa_pe_row,
            threads=cpu_budget(settings["threads"]),
            eddy_seed=settings["eddyseed"],
        )

        result = run_pipeline(
            pipe_cfg,
            progress=(
                lambda msg: connection.send_logging(constants.MRD_LOGGING_INFO, msg)
                if hasattr(connection, "send_logging")
                else None
            ),
        )

        batches = build_output_batches(
            dataset,
            result,
            adapter_path=Path(__file__).resolve(),
            parameters=public_params,
            send_fa=settings["sendfa"],
            send_md=settings["sendmd"],
            send_b0=settings["sendb0"],
            send_mask=settings["sendmask"],
            send_dwi=settings["senddwi"],
            send_dec=settings["senddec"],
        )
        for product_name, frames in batches:
            f0 = frames[0]
            m0 = get_meta(f0)
            vmin = min(int(frame.data.min()) for frame in frames)
            vmax = max(int(frame.data.max()) for frame in frames)
            _send_log(
                connection,
                constants.MRD_LOGGING_INFO,
                f"dwipreproc sending product={product_name} frames={len(frames)} "
                f"series_index={f0.getHead().image_series_index} dtype={f0.data.dtype} "
                f"stored_range=[{vmin},{vmax}] slope={m0.get('RescaleSlope')} "
                f"intercept={m0.get('RescaleIntercept')} window=({m0.get('WindowCenter')},{m0.get('WindowWidth')}) "
                f"clipped={m0.get('OpenReconClippedVoxels')}",
            )
            connection.send_image(frames)

        _send_log(
            connection,
            constants.MRD_LOGGING_INFO,
            f"dwipreproc complete mode={result.denoising_mode} pe_mode={result.pe_mode} "
            f"topup_applied={result.topup_applied} warnings={result.warnings} "
            f"timings={result.stage_timings}",
        )
    except Exception:
        message = traceback.format_exc()
        _send_log(connection, constants.MRD_LOGGING_ERROR, message)
    finally:
        if temp_dir is not None and temp_dir.exists():
            shutil.rmtree(temp_dir, ignore_errors=True)
        connection.send_close()


def _derive_sidecar(nifti_path: Path, ext: str) -> Path:
    name = nifti_path.name
    if name.endswith(".nii.gz"):
        stem = name[:-7]
    elif name.endswith(".nii"):
        stem = name[:-4]
    else:
        stem = nifti_path.stem
    return nifti_path.parent / f"{stem}.{ext}"


def _normalize_legacy_flags(argv: list[str]) -> list[str]:
    """Allow single-dash flags matching the original dMRI_preproc_OpenRecon.sh CLI."""
    legacy_map = {
        "-dmri": "--dmri",
        "-dmri_ph": "--dmri-ph",
        "-rgpm": "--rgpm",
        "-rgpm_ph": "--rgpm-ph",
        "-bval": "--bval",
        "-bvec": "--bvec",
        "-rgpm_bval": "--rgpm-bval",
        "-rgpm_bvec": "--rgpm-bvec",
        "-b0_cnf": "--b0-cnf",
    }
    # Original script `-stop X` stopped before topup/eddy/dti (and after bias).
    legacy_stop_map = {
        "topup": "denoise",
        "eddy": "topup",
        "bias": "bias",
        "dti": "mask",
    }
    normalized: list[str] = []
    i = 0
    while i < len(argv):
        tok = argv[i]
        if tok == "-stop" and i + 1 < len(argv):
            normalized.extend(["--stop-after", legacy_stop_map.get(argv[i + 1], argv[i + 1])])
            i += 2
            continue
        normalized.append(legacy_map.get(tok, tok))
        i += 1
    return normalized


def main(argv: list[str] | None = None) -> int:
    """Standalone NIfTI CLI entrypoint sharing the OpenRecon processing engine."""
    parser = argparse.ArgumentParser(
        prog="dwipreproc",
        description="OpenRecon DWI preprocessing CLI (dynamic magnitude or complex denoising).",
    )
    parser.add_argument("--version", action="version", version=f"dwipreproc {VERSION}")
    parser.add_argument("--dmri", required=True, help="Input AP DWI magnitude NIfTI (.nii/.nii.gz)")
    parser.add_argument("--dmri-ph", default=None, help="Optional AP DWI phase NIfTI (.nii/.nii.gz)")
    parser.add_argument("--rgpm", default=None, help="Reverse phase-encoding (PA) magnitude NIfTI")
    parser.add_argument("--rgpm-ph", default=None, help="Optional reverse phase-encoding (PA) phase NIfTI")
    parser.add_argument("--bval", default=None, help="AP .bval file (default: derived from --dmri)")
    parser.add_argument("--bvec", default=None, help="AP .bvec file (default: derived from --dmri)")
    parser.add_argument("--rgpm-bval", default=None, help="PA .bval file (default: derived from --rgpm)")
    parser.add_argument("--rgpm-bvec", default=None, help="PA .bvec file (default: derived from --rgpm)")
    parser.add_argument("--b0-cnf", default=str(DEFAULT_B0_CNF), help="TOPUP config file (.cnf)")
    parser.add_argument("-o", "--output", default=None, help="Output directory")
    parser.add_argument(
        "--pe-profile",
        choices=("reference", "metadata"),
        default="reference",
        help="Acquisition parameter profile (default: reference)",
    )
    parser.add_argument(
        "--pe-mode",
        choices=("auto", "dual", "single"),
        default="auto",
        help="Phase-encoding mode: auto (dual with single-PE fallback), dual (require -rgpm), or single (skip TOPUP)",
    )
    parser.add_argument("--ap-pe-row", default=None, help="Explicit AP acqparams row (e.g. '0 -1 0 0.0393245')")
    parser.add_argument("--pa-pe-row", default=None, help="Explicit PA acqparams row (e.g. '0 1 0 0.0393245')")
    parser.add_argument("--threads", type=int, default=4, help="Maximum processing threads (default: 4)")
    parser.add_argument(
        "--eddy-seed",
        default="1",
        help="EDDY --initrand seed (integer, or 'random' to omit --initrand)",
    )
    parser.add_argument(
        "--stop-after",
        choices=[s for s in VALID_STOPS if s is not None],
        default=None,
        help="Stop after the specified stage",
    )
    parser.add_argument("--no-qc", action="store_true", help="Skip eddy_quad QC report generation")
    parser.add_argument("--no-csd", action="store_true", help="Skip SSST-CSD response/FOD estimation")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable verbose logging")

    raw_argv = sys.argv[1:] if argv is None else argv
    args = parser.parse_args(_normalize_legacy_flags(raw_argv))
    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    dmri_path = Path(args.dmri).resolve()
    bval_path = Path(args.bval).resolve() if args.bval else _derive_sidecar(dmri_path, "bval")
    bvec_path = Path(args.bvec).resolve() if args.bvec else _derive_sidecar(dmri_path, "bvec")
    rgpm_path = Path(args.rgpm).resolve() if args.rgpm else None
    rgpm_bval_path = (
        Path(args.rgpm_bval).resolve()
        if args.rgpm_bval
        else (_derive_sidecar(rgpm_path, "bval") if rgpm_path else None)
    )
    rgpm_bvec_path = (
        Path(args.rgpm_bvec).resolve()
        if args.rgpm_bvec
        else (_derive_sidecar(rgpm_path, "bvec") if rgpm_path else None)
    )
    out_dir = Path(args.output).resolve() if args.output else dmri_path.parent
    eddy_seed = None if str(args.eddy_seed).strip().lower() in ("none", "random") else int(args.eddy_seed)

    cfg = PipelineConfig(
        dmri_path=dmri_path,
        bval_path=bval_path,
        bvec_path=bvec_path,
        rgpm_path=rgpm_path,
        rgpm_bval_path=rgpm_bval_path,
        rgpm_bvec_path=rgpm_bvec_path,
        dmri_ph_path=Path(args.dmri_ph).resolve() if args.dmri_ph else None,
        rgpm_ph_path=Path(args.rgpm_ph).resolve() if args.rgpm_ph else None,
        out_dir=out_dir,
        b0_cnf_path=Path(args.b0_cnf).resolve(),
        pe_profile=args.pe_profile,
        pe_mode=args.pe_mode,
        ap_pe_row=args.ap_pe_row,
        pa_pe_row=args.pa_pe_row,
        threads=args.threads,
        eddy_seed=eddy_seed,
        stop_after=args.stop_after,
        run_qc=not args.no_qc,
        run_csd=not args.no_csd,
    )
    res = run_pipeline(cfg, progress=lambda msg: print(msg, flush=True))
    print(
        json.dumps(
            {
                "denoising_mode": res.denoising_mode,
                "pe_mode": res.pe_mode,
                "topup_applied": res.topup_applied,
                "pe_profile": res.pe_profile,
                "threads": res.threads,
                "eddy_seed": res.eddy_seed,
                "out_dir": str(res.out_dir),
                "warnings": res.warnings,
                "stage_timings": res.stage_timings,
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
