"""Command-line interface for DeepCor fMRI denoising."""

from __future__ import annotations

import argparse
import contextlib
from importlib import metadata
import math
import os
import re
import subprocess
import sys


_CUDA_INDEX_RE = re.compile(r"^cuda:(\d+)$")


def _package_version() -> str:
    try:
        return metadata.version("deepcor")
    except metadata.PackageNotFoundError:
        import deepcor

        return getattr(deepcor, "__version__", "unknown")


def _positive_int(value: str) -> int:
    parsed = int(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError(f"must be a positive integer, got {value!r}")
    return parsed


def _non_negative_int(value: str) -> int:
    parsed = int(value)
    if parsed < 0:
        raise argparse.ArgumentTypeError(
            f"must be a non-negative integer, got {value!r}"
        )
    return parsed


def _positive_float(value: str) -> float:
    parsed = float(value)
    if not math.isfinite(parsed) or parsed <= 0:
        raise argparse.ArgumentTypeError(
            f"must be a finite number > 0, got {value!r}"
        )
    return parsed


def _non_negative_float(value: str) -> float:
    parsed = float(value)
    if not math.isfinite(parsed) or parsed < 0:
        raise argparse.ArgumentTypeError(
            f"must be a finite number >= 0, got {value!r}"
        )
    return parsed


def _seed_int(value: str) -> int:
    parsed = int(value)
    if parsed < 0 or parsed >= 2**32:
        raise argparse.ArgumentTypeError(
            f"seed must be in [0, {2**32 - 1}], got {value!r}"
        )
    return parsed


def _parse_device_spec(spec: str) -> tuple[str, int | None]:
    """Validate --device before importing torch.

    Returns (kind, gpu_index) where kind is 'auto', 'cpu', or 'cuda'.
    """
    if spec == "auto":
        return ("auto", None)
    if spec == "cpu":
        return ("cpu", None)
    if spec == "cuda":
        return ("cuda", 0)
    match = _CUDA_INDEX_RE.match(spec)
    if match:
        return ("cuda", int(match.group(1)))
    raise ValueError(
        f"Unsupported --device {spec!r}; expected 'auto', 'cpu', 'cuda', or 'cuda:N'."
    )


_GPU_UUID_RE = re.compile(r"^(?:GPU|MIG)-")
_NONNEG_INT_RE = re.compile(r"^\d+$")


def _effective_cuda_visible_devices(raw: str) -> list[str]:
    """Return the effective device tokens exposed by CUDA_VISIBLE_DEVICES.

    Per NVIDIA CUDA visibility rules, parsing stops at the first empty,
    negative, or unrecognized entry (for example '0,2,-1,1' exposes only
    ['0', '2']).
    """
    visible: list[str] = []
    for raw_token in raw.split(","):
        token = raw_token.strip()
        if not token:
            break
        if _NONNEG_INT_RE.match(token) or _GPU_UUID_RE.match(token):
            visible.append(token)
        else:
            break
    return visible


def _probe_visible_cuda_count() -> int:
    """Query CUDA device count in a subprocess with the unmodified environment.

    Checking in a child process avoids initializing CUDA in this process before
    CUDA_VISIBLE_DEVICES is narrowed for a non-zero GPU index, while honoring
    exact NVIDIA cutoff rules (including out-of-range positive indices or
    duplicate device entries).
    """
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            "import torch; torch.cuda.init(); print(torch.cuda.device_count())",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        return 0
    lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    if not lines or not lines[-1].isdigit():
        return 0
    return int(lines[-1])


def _configure_cuda_visibility(kind: str, gpu_index: int | None) -> None:
    """Constrain CUDA_VISIBLE_DEVICES before importing torch.

    Upstream DeepCor modules (base.py, dashboard.py, trainer.py) independently
    select 'cuda:0' whenever torch.cuda.is_available() is True. Pinning
    CUDA_VISIBLE_DEVICES before importing torch guarantees every upstream
    component uses the exact requested CPU or GPU device.
    """
    if kind == "cpu":
        os.environ["CUDA_VISIBLE_DEVICES"] = ""
        return
    if kind != "cuda" or gpu_index is None:
        return

    existing = os.environ.get("CUDA_VISIBLE_DEVICES")
    entries: list[str] | None = None
    if existing is not None:
        entries = _effective_cuda_visible_devices(existing)
        if not entries or gpu_index >= len(entries):
            raise ValueError(
                f"Requested CUDA device 'cuda:{gpu_index}' is out of range "
                f"for CUDA_VISIBLE_DEVICES={existing!r}."
            )

    # For cuda / cuda:0, leave CUDA_VISIBLE_DEVICES untouched so upstream's
    # cuda:0 uses CUDA's exact first visible device without rewriting the mask.
    if gpu_index == 0:
        return

    # For cuda:N (N > 0), verify N against CUDA's actual visible device count
    # under the unmodified environment so an earlier out-of-range index (e.g.
    # CUDA_VISIBLE_DEVICES=0,99,1) cannot be bypassed by rewriting the mask.
    visible_count = _probe_visible_cuda_count()
    if gpu_index >= visible_count:
        raise ValueError(
            f"Requested CUDA device 'cuda:{gpu_index}' is out of range "
            f"({visible_count} CUDA device(s) visible)."
        )

    os.environ["CUDA_VISIBLE_DEVICES"] = (
        entries[gpu_index] if entries is not None else str(gpu_index)
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="deepcor",
        description=(
            "Denoise 4D fMRI NIfTI volumes using DeepCor Contrastive "
            "Variational Autoencoders (CVAEs)."
        ),
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {_package_version()}",
    )

    io_group = parser.add_argument_group("input / output")
    io_group.add_argument(
        "--epi",
        required=True,
        help="Path to the input 4D fMRI NIfTI volume (.nii or .nii.gz).",
    )
    io_group.add_argument(
        "--gm-mask",
        required=True,
        help="Path to the 3D binary gray-matter (ROI) mask NIfTI on the EPI grid.",
    )
    io_group.add_argument(
        "--cf-mask",
        required=True,
        help=(
            "Path to the 3D binary non-gray-matter / WM+CSF (RONI) mask NIfTI "
            "on the EPI grid, disjoint from --gm-mask."
        ),
    )
    io_group.add_argument(
        "--confounds",
        default=None,
        help=(
            "Path to an fMRIPrep confounds TSV file. Required for "
            "--model-version v2/latest; must be omitted for v1."
        ),
    )
    io_group.add_argument(
        "-o",
        "--output-dir",
        required=True,
        help=(
            "Directory where denoised outputs, checkpoints, and tracks are "
            "written. Use a fresh directory per run because upstream "
            "checkpoint/signal filenames do not include subject/run labels."
        ),
    )
    io_group.add_argument(
        "--subject-idx",
        type=_non_negative_int,
        default=0,
        help="Numeric subject label used in output filenames (default: 0).",
    )
    io_group.add_argument(
        "--run-idx",
        type=_non_negative_int,
        default=0,
        help="Numeric run label used in output filenames (default: 0).",
    )

    model_group = parser.add_argument_group("model")
    model_group.add_argument(
        "--model-version",
        choices=("latest", "v2", "v1", "cvae"),
        default="latest",
        help="DeepCor CVAE model version (default: latest, currently v2).",
    )
    model_group.add_argument(
        "--latent-dims",
        type=_positive_int,
        nargs="+",
        default=[8, 8],
        metavar="DIM",
        help=(
            "Latent dimensions as 'SIGNAL_DIM NOISE_DIM' (default: 8 8; "
            "v1 accepts 1 integer or uses the first value)."
        ),
    )
    model_group.add_argument(
        "--beta",
        type=_non_negative_float,
        default=None,
        help="KL divergence weight beta (defaults to DeepCor ModelConfig default).",
    )

    train_group = parser.add_argument_group("training")
    train_group.add_argument(
        "--n-epochs",
        type=_positive_int,
        default=100,
        help="Training epochs per ensemble repetition (default: 100).",
    )
    train_group.add_argument(
        "--batch-size",
        type=_positive_int,
        default=1024,
        help=(
            "Mini-batch size (default: 1024; must not exceed the number of "
            "active gray-matter voxels)."
        ),
    )
    train_group.add_argument(
        "--learning-rate",
        type=_positive_float,
        default=0.001,
        help="Optimizer learning rate (default: 0.001).",
    )
    train_group.add_argument(
        "--n-repetitions",
        type=_positive_int,
        default=20,
        help="Number of CVAE models to train and average (default: 20).",
    )
    train_group.add_argument(
        "--allow-partial",
        action="store_true",
        help=(
            "Allow exiting 0 if some ensemble repetitions fail and at least "
            "one succeeds (default: fail non-zero on partial ensembles)."
        ),
    )
    train_group.add_argument(
        "--n-dummy-scans",
        type=_non_negative_int,
        default=0,
        help="Number of initial EPI volumes (and confound rows) to trim before denoising (default: 0).",
    )
    train_group.add_argument(
        "--confound-columns",
        nargs="+",
        default=None,
        metavar="COL",
        help="Explicit confounds TSV column names for v2 (default: auto-detect motion columns).",
    )
    train_group.add_argument(
        "--device",
        default="auto",
        help="PyTorch device ('auto', 'cpu', 'cuda', or 'cuda:N'; default: auto).",
    )
    train_group.add_argument(
        "--dashboard",
        choices=("save", "none"),
        default="save",
        help=(
            "Save per-epoch training dashboard PNGs ('save', upstream default) "
            "or disable ('none', recommended for faster non-interactive batch runs)."
        ),
    )
    train_group.add_argument(
        "--seed",
        type=_seed_int,
        default=None,
        help="Optional random seed in [0, 2^32 - 1] for numpy and PyTorch.",
    )
    train_group.add_argument(
        "-q",
        "--quiet",
        action="store_true",
        help="Suppress progress output on stdout and print only the denoised output path.",
    )

    return parser


def _load_raw_array_for_finite_check(path: str, fallback_arr=None):
    """Read raw voxel values preserving NaNs/Infs.

    antspyx image_read silently sanitizes NaNs to zero on some NIfTI files,
    so prefer nibabel for NIfTI inputs/outputs when available. Only falls back
    to reading via antspyx when nibabel cannot load the format.
    """
    import nibabel as nib
    import numpy as np

    try:
        img = nib.load(path)
        return np.asanyarray(img.dataobj)
    except Exception:
        if fallback_arr is not None:
            return fallback_arr
        import ants

        return ants.image_read(path).numpy()


def _validate_grid_and_masks(
    epi_path: str,
    gm_path: str,
    cf_path: str,
    epi_img,
    gm_img,
    cf_img,
    n_dummy: int,
    batch_size: int,
):
    import numpy as np

    if epi_img.dimension != 4:
        raise ValueError(f"--epi must be a 4D image, got {epi_img.dimension}D.")
    if gm_img.dimension != 3:
        raise ValueError(f"--gm-mask must be a 3D image, got {gm_img.dimension}D.")
    if cf_img.dimension != 3:
        raise ValueError(f"--cf-mask must be a 3D image, got {cf_img.dimension}D.")

    epi_shape = epi_img.shape
    if gm_img.shape != epi_shape[:3]:
        raise ValueError(
            f"--gm-mask shape {gm_img.shape} does not match --epi spatial shape {epi_shape[:3]}."
        )
    if cf_img.shape != epi_shape[:3]:
        raise ValueError(
            f"--cf-mask shape {cf_img.shape} does not match --epi spatial shape {epi_shape[:3]}."
        )

    for label, mask_img in (("--gm-mask", gm_img), ("--cf-mask", cf_img)):
        if not np.allclose(mask_img.origin, epi_img.origin[:3], atol=1e-4):
            raise ValueError(
                f"{label} origin {mask_img.origin} does not match --epi origin {epi_img.origin[:3]}."
            )
        if not np.allclose(mask_img.spacing, epi_img.spacing[:3], atol=1e-4):
            raise ValueError(
                f"{label} spacing {mask_img.spacing} does not match --epi spacing {epi_img.spacing[:3]}."
            )
        if not np.allclose(mask_img.direction, epi_img.direction[:3, :3], atol=1e-4):
            raise ValueError(
                f"{label} direction matrix does not match --epi 3D direction matrix."
            )

    n_tr = epi_shape[-1]
    if n_dummy >= n_tr:
        raise ValueError(
            f"--n-dummy-scans ({n_dummy}) must be smaller than EPI timepoints ({n_tr})."
        )
    kept_tr = n_tr - n_dummy
    if kept_tr < 16:
        raise ValueError(
            f"EPI has only {kept_tr} volume(s) after trimming {n_dummy} dummy scans; "
            "at least 16 timepoints are required for the 4-layer CVAE."
        )

    epi_arr = epi_img.numpy()
    raw_epi = _load_raw_array_for_finite_check(epi_path, epi_arr)
    if not np.isfinite(raw_epi).all():
        raise ValueError("--epi contains NaN or infinite values.")

    gm_arr = gm_img.numpy()
    cf_arr = cf_img.numpy()
    for label, path, arr in (
        ("--gm-mask", gm_path, gm_arr),
        ("--cf-mask", cf_path, cf_arr),
    ):
        raw_mask = _load_raw_array_for_finite_check(path, arr)
        if not np.isfinite(raw_mask).all():
            raise ValueError(f"{label} contains NaN or infinite values.")
        if not np.all((arr == 0) | (arr == 1)):
            raise ValueError(f"{label} must be strictly binary (values 0 and 1).")

    gm_bool = gm_arr == 1
    cf_bool = cf_arr == 1
    if not gm_bool.any():
        raise ValueError("--gm-mask is empty (contains no voxels equal to 1).")
    if not cf_bool.any():
        raise ValueError("--cf-mask is empty (contains no voxels equal to 1).")
    overlap = int((gm_bool & cf_bool).sum())
    if overlap > 0:
        raise ValueError(
            f"--gm-mask and --cf-mask overlap on {overlap} voxel(s); masks must be disjoint."
        )

    kept_epi_arr = epi_arr[..., n_dummy:] if n_dummy > 0 else epi_arr
    nonzero_std = kept_epi_arr.std(axis=-1) > 1e-3
    active_gm = int((gm_bool & nonzero_std).sum())
    active_cf = int((cf_bool & nonzero_std).sum())
    if active_gm == 0:
        raise ValueError(
            "--gm-mask contains no active voxels (temporal std > 1e-3)."
        )
    if active_cf < 5:
        raise ValueError(
            f"--cf-mask contains only {active_cf} active voxel(s) (temporal std > 1e-3); "
            "at least 5 active non-gray-matter voxels are required for 5-component CompCor."
        )
    if batch_size > active_gm:
        raise ValueError(
            f"--batch-size ({batch_size}) exceeds the number of active gray-matter "
            f"voxels ({active_gm}); lower --batch-size to <= {active_gm}."
        )
    return kept_epi_arr


def _load_and_validate_confounds(
    confounds_path: str,
    columns: list[str] | None,
    expected_tr: int,
    n_dummy: int,
):
    import numpy as np
    from deepcor.data.loaders import get_confounds

    conf = get_confounds(confounds_path, columns=columns, norm=False)
    if conf.ndim != 2 or conf.shape[1] != expected_tr:
        raise ValueError(
            f"--confounds has {conf.shape[1] if conf.ndim == 2 else conf.shape} "
            f"row(s), expected {expected_tr} matching --epi timepoints."
        )
    if not np.isfinite(conf).all():
        raise ValueError("--confounds contains NaN or infinite values.")

    if n_dummy > 0:
        conf = conf[:, n_dummy:]

    mean = conf.mean(axis=-1, keepdims=True)
    std = conf.std(axis=-1, keepdims=True)
    std[std == 0] = 1.0
    return (conf - mean) / std


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    is_v1 = args.model_version == "v1"
    if is_v1:
        if args.confounds is not None:
            parser.error(
                "--confounds is only used by v2/latest; omit --confounds when using --model-version v1."
            )
        if args.confound_columns is not None:
            parser.error(
                "--confound-columns is only used by v2/latest; omit it when using --model-version v1."
            )
    elif not args.confounds:
        parser.error(
            f"--confounds is required for --model-version {args.model_version!r} "
            "(pass an fMRIPrep confounds TSV or use --model-version v1)."
        )

    if is_v1:
        if len(args.latent_dims) not in (1, 2):
            parser.error("--latent-dims expects 1 or 2 integers for v1.")
        # _build_v1_model uses latent[0] as the latent dimension.
        latent_dims = (args.latent_dims[0], args.latent_dims[0])
    else:
        if len(args.latent_dims) != 2:
            parser.error(
                "--latent-dims expects exactly 2 integers (SIGNAL_DIM NOISE_DIM) "
                f"for --model-version {args.model_version!r}."
            )
        # Upstream CVAE v2 assigns latent_dim[0] -> z (noise) and latent_dim[1] -> s (signal).
        signal_dim, noise_dim = args.latent_dims
        latent_dims = (noise_dim, signal_dim)

    try:
        device_kind, gpu_index = _parse_device_spec(args.device)
        _configure_cuda_visibility(device_kind, gpu_index)
    except ValueError as exc:
        parser.error(str(exc))

    for label, path in (
        ("--epi", args.epi),
        ("--gm-mask", args.gm_mask),
        ("--cf-mask", args.cf_mask),
    ):
        if not os.path.isfile(path):
            parser.error(f"{label} file not found: {path}")
    if args.confounds and not os.path.isfile(args.confounds):
        parser.error(f"--confounds file not found: {args.confounds}")

    import ants
    import numpy as np
    import torch
    from deepcor import DeepCorConfig, DeepCorDenoiser

    if device_kind == "cuda":
        if not torch.cuda.is_available():
            parser.error(f"Requested CUDA device {args.device!r} is not available.")
        device = torch.device("cuda:0")
    elif device_kind == "cpu":
        device = torch.device("cpu")
    else:
        device = None

    if args.seed is not None:
        np.random.seed(args.seed)
        torch.manual_seed(args.seed)
        if torch.cuda.is_available():
            torch.cuda.manual_seed_all(args.seed)

    try:
        epi_img = ants.image_read(args.epi)
        gm_img = ants.image_read(args.gm_mask)
        cf_img = ants.image_read(args.cf_mask)
        kept_epi_arr = _validate_grid_and_masks(
            args.epi,
            args.gm_mask,
            args.cf_mask,
            epi_img,
            gm_img,
            cf_img,
            args.n_dummy_scans,
            args.batch_size,
        )
        conf_arr = None
        if not is_v1:
            conf_arr = _load_and_validate_confounds(
                args.confounds,
                args.confound_columns,
                epi_img.shape[-1],
                args.n_dummy_scans,
            )
    except (ValueError, AssertionError, OSError) as exc:
        print(f"deepcor: error: {exc}", file=sys.stderr)
        return 2

    # Trim dummy scans on the EPI image directly (keeping config.data.n_dummy_scans=0)
    # because upstream save_brain_signals allocates epi.shape[-1] rather than the sliced nTR.
    if args.n_dummy_scans > 0:
        epi_for_run = ants.from_numpy(
            np.ascontiguousarray(kept_epi_arr),
            origin=epi_img.origin,
            spacing=epi_img.spacing,
            direction=epi_img.direction,
        )
    else:
        epi_for_run = epi_img
    del kept_epi_arr

    config = DeepCorConfig()
    config.model.latent_dims = latent_dims
    if args.beta is not None:
        config.model.beta = args.beta

    config.training.n_epochs = args.n_epochs
    config.training.batch_size = args.batch_size
    config.training.learning_rate = args.learning_rate
    config.training.n_repetitions = args.n_repetitions

    config.data.n_dummy_scans = 0
    config.data.subject_idx = args.subject_idx
    config.data.run_idx = args.run_idx

    verbose = not args.quiet
    dashboard = None if args.dashboard == "none" else args.dashboard

    run_ctx = (
        contextlib.redirect_stdout(sys.stderr)
        if args.quiet
        else contextlib.nullcontext()
    )
    try:
        with run_ctx:
            denoiser = DeepCorDenoiser(
                model_version=args.model_version,
                config=config,
                device=device,
                verbose=verbose,
            )
            denoiser.fit(
                epi=epi_for_run,
                gm_mask=gm_img,
                cf_mask=cf_img,
                confounds=conf_arr,
                output_dir=args.output_dir,
                dashboard=dashboard,
                subject_idx=args.subject_idx,
                run_idx=args.run_idx,
                verbose=verbose,
            )

            # Filter per-repetition signal NIfTIs before ensemble averaging:
            # antspyx image_read can sanitize NaNs to 0, which would otherwise
            # bias upstream average_signal_ensemble toward zero.
            valid_signals: list[str] = []
            for sig_path in denoiser.signal_files:
                if os.path.isfile(sig_path):
                    sig_arr = _load_raw_array_for_finite_check(sig_path)
                    if np.isfinite(sig_arr).all():
                        valid_signals.append(sig_path)

            usable = len(valid_signals)
            if usable == 0:
                print(
                    f"deepcor: error: produced no usable finite ensemble outputs "
                    f"(0/{args.n_repetitions} valid repetitions).",
                    file=sys.stderr,
                )
                return 1

            if usable < args.n_repetitions:
                print(
                    f"deepcor: completed only {usable}/{args.n_repetitions} valid "
                    "ensemble repetitions.",
                    file=sys.stderr,
                )
                if not args.allow_partial:
                    return 1

            denoiser.signal_files = valid_signals
            result = denoiser.denoise(
                output_dir=args.output_dir,
                verbose=verbose,
            )
    except RuntimeError as exc:
        print(f"deepcor: error: {exc}", file=sys.stderr)
        return 1

    denoised_ok = False
    if result.denoised_path and os.path.isfile(result.denoised_path):
        denoised_arr = _load_raw_array_for_finite_check(result.denoised_path)
        denoised_ok = bool(np.isfinite(denoised_arr).all())

    if not denoised_ok:
        print(
            "deepcor: error: averaged denoised output is missing or contains "
            "non-finite values.",
            file=sys.stderr,
        )
        return 1

    if args.quiet:
        print(result.denoised_path)
    else:
        print(f"denoised: {result.denoised_path}")
        print(f"preproc:  {result.preproc_path}")
        print(f"compcor:  {result.compcor_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
