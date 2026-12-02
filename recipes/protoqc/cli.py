"""Command-line interface for protoqc."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Sequence

import yaml

from .calibrate import calibrate_protocol, load_baseline
from .engine import METRIC_CATALOG, TOOL_VERSION, assess, assess_path, exit_code_for_report
from .io_loader import InputLoadError, load_series
from .phantom import apply_injections, generate_phantom, write_phantom_dicom, write_phantom_nifti
from .profile import (
    PRESET_NAMES,
    ProfileValidationError,
    get_preset,
    init_profile_from_series,
    load_profile,
)
from .report import format_report_summary, write_outputs


def _default_out_dir(input_path: str | Path) -> Path:
    """Return a clean default output directory under ./protoqc_out/<input-stem>."""
    p = Path(input_path)
    name = p.name
    if name.endswith(".nii.gz"):
        stem = name[:-7]
    elif name.endswith(".nii"):
        stem = name[:-4]
    else:
        stem = p.stem if p.is_file() else name
    stem = stem.strip().strip(".") or "scan"
    return Path("protoqc_out") / stem


class _ProtoQCArgumentParser(argparse.ArgumentParser):
    """ArgumentParser that exits 3 on CLI usage errors (avoiding exit 2 reserved for strict evidence)."""

    def error(self, message: str) -> None:
        self.print_usage(sys.stderr)
        self.exit(3, f"{self.prog}: error: {message}\n")


def _guard_default_out_dir(out_dir: Path, input_sha256: str) -> None:
    """Prevent an implicit default --out directory from silently overwriting another scan's report."""
    existing_report = out_dir / "report.json"
    if not (existing_report.exists() or existing_report.is_symlink()):
        return
    existing_sha: str | None = None
    try:
        prev = json.loads(existing_report.read_text(encoding="utf-8"))
        if isinstance(prev, dict) and isinstance(prev.get("input"), dict):
            val = prev["input"].get("input_sha256")
            if isinstance(val, str):
                existing_sha = val
    except Exception:
        existing_sha = None
    if existing_sha != input_sha256:
        raise ValueError(
            f"Default output directory '{out_dir}' already contains a report for a different input; "
            "pass --out <dir> to choose an explicit output directory."
        )


def _cmd_run(args: argparse.Namespace) -> int:
    try:
        baseline = load_baseline(args.baseline) if args.baseline else None
        out_dir = Path(args.out) if args.out else _default_out_dir(args.input)
        report = assess_path(
            args.input,
            profile_path=args.profile,
            preset=args.preset,
            baseline=baseline,
            sidecar_path=args.sidecar,
            bval_path=args.bval,
            mask_path=args.mask,
            series_uid=args.series_uid,
            echo_index=args.echo,
        )
        if args.out is None:
            _guard_default_out_dir(out_dir, report.series.input_sha256)
        written = write_outputs(
            report,
            out_dir,
            write_maps=args.write_maps,
            write_html=args.html,
            write_mosaic=bool(args.write_mosaic or args.html),
        )
    except (ProfileValidationError, InputLoadError, ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 3

    if args.write_maps and not report.series.grid_regular:
        print(
            "warning: native-space NIfTI maps were omitted because input geometry is irregular (grid_regular=false).",
            file=sys.stderr,
        )

    verdict = report.payload["verdict"]
    summ = report.payload["summary"]
    print(
        f"verdict={verdict} pass={summ['pass']} warn={summ['warn']} "
        f"fail={summ['fail']} unavailable={summ['unavailable']} "
        f"report={written['report_json']}"
    )
    if not args.quiet:
        if "report_html" in written:
            print(f"  html: {written['report_html']}")
        if "mosaic_png" in written:
            print(f"  mosaic: {written['mosaic_png']}")
        details = format_report_summary(report.payload, verbose=False)
        if details:
            print(details)
    return exit_code_for_report(
        report,
        fail_on_warn=args.fail_on_warn,
        strict_evidence=args.strict_evidence,
    )


def _cmd_show(args: argparse.Namespace) -> int:
    try:
        target = Path(args.path)
        if target.is_dir():
            target = target / "report.json"
        if not target.is_file():
            raise FileNotFoundError(f"Report not found: {target}")
        payload = json.loads(target.read_text(encoding="utf-8"))
        summary = format_report_summary(payload, verbose=True)
    except (ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 3
    print(summary)
    return 0


def _cmd_calibrate(args: argparse.Namespace) -> int:
    try:
        profile = load_profile(profile_path=args.profile, preset=args.preset)
        baseline = calibrate_protocol(
            args.inputs,
            profile,
            min_scans=args.min_scans,
            mask_path=args.mask,
            sidecar_path=args.sidecar,
            allow_failing_references=args.allow_failing_references,
            series_uid=args.series_uid,
            echo_index=args.echo,
        )
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(baseline, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    except (ProfileValidationError, InputLoadError, ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 3
    print(
        f"Calibrated baseline from {baseline['n_reference_scans']} scans "
        f"(leave_one_out_fpr={baseline['leave_one_out_fpr']}, "
        f"leave_one_out_warn_or_fail_rate={baseline['leave_one_out_warn_or_fail_rate']}, "
        f"profile_sha256={baseline['profile_sha256'][:12]}) -> {out}"
    )
    for w in baseline.get("warnings", []):
        print(f"warning: {w}", file=sys.stderr)
    return 0


def _cmd_validate_profile(args: argparse.Namespace) -> int:
    try:
        prof = load_profile(profile_path=args.profile)
    except (ProfileValidationError, OSError) as exc:
        print(f"invalid profile: {exc}", file=sys.stderr)
        return 3
    print(f"valid profile: name={prof['name']} version={prof['profile_version']}")
    return 0


def _cmd_init_profile(args: argparse.Namespace) -> int:
    try:
        series = load_series(
            args.input,
            slice_axis_spec=args.slice_axis or "auto",
            sidecar_path=args.sidecar,
            series_uid=args.series_uid,
            echo_index=args.echo,
        )
        prof = init_profile_from_series(
            series,
            name=args.name,
            preset=args.preset,
            compact=not args.full,
            defaced=args.defaced,
        )
        text = yaml.safe_dump(prof, sort_keys=False)
        if args.out:
            out = Path(args.out)
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(text, encoding="utf-8")
            print(f"Wrote drafted profile to {out}")
        else:
            sys.stdout.write(text)
    except (ProfileValidationError, InputLoadError, ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 3
    if series.metadata.get("SliceAxisSource") == "default":
        print(
            "warning: slice axis could not be inferred from NIfTI header or BIDS sidecar; "
            "omitted geometry.slice_axis and acquisition.num_slices from the draft. "
            "Re-run with --slice-axis <0|1|2> to lock them.",
            file=sys.stderr,
        )
    return 0


def _cmd_list_metrics(args: argparse.Namespace) -> int:
    if args.json:
        print(json.dumps(METRIC_CATALOG, indent=2, sort_keys=True))
    else:
        for m in METRIC_CATALOG:
            print(f"{m['id']:26s} [{m['category']:17s}] {m['description']}")
    return 0


def _cmd_list_presets(_args: argparse.Namespace) -> int:
    for name in PRESET_NAMES:
        prof = get_preset(name)
        print(f"{name:14s} {prof['description']}")
    return 0


def _cmd_dump_preset(args: argparse.Namespace) -> int:
    try:
        prof = get_preset(args.preset)
        text = yaml.safe_dump(prof, sort_keys=False)
        if args.out:
            out = Path(args.out)
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(text, encoding="utf-8")
            print(f"Wrote preset {args.preset} to {out}")
        else:
            sys.stdout.write(text)
    except (ProfileValidationError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 3
    return 0


def _cmd_phantom(args: argparse.Namespace) -> int:
    try:
        shape = tuple(int(x) for x in args.shape.split(","))
        voxel = tuple(float(x) for x in args.voxel.split(","))
        if len(shape) != 3 or len(voxel) != 3:
            raise ValueError("--shape and --voxel must each have 3 comma-separated values")
        vol, aff, meta = generate_phantom(
            shape=shape,
            voxel_sizes_mm=voxel,
            contrast=args.contrast,
            n_volumes=args.volumes,
            seed=args.seed,
            pe_axis=args.pe_axis,
        )
        vol, aff, meta, gt = apply_injections(
            vol, aff, meta, args.inject or [], seed=args.seed + 100, pe_axis=args.pe_axis
        )
        out = Path(args.out)
        if args.dicom or args.enhanced_dicom:
            write_phantom_dicom(
                vol,
                voxel,
                meta,
                out,
                oblique=args.oblique,
                enhanced=args.enhanced_dicom,
                shuffle_instances=args.shuffle_instances,
                dicom_ops=gt["dicom_ops"],
                seed=args.seed,
            )
            gt_path = out / "ground_truth.json"
        else:
            write_phantom_nifti(vol, aff, meta, out)
            gt_path = out.with_suffix(".ground_truth.json")
        gt_path.write_text(json.dumps(gt, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(f"Generated phantom -> {out}")
        return 0
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 3


def _cmd_selftest(_args: argparse.Namespace) -> int:
    """Run fast deterministic end-to-end self-checks in a temporary directory."""
    with tempfile.TemporaryDirectory(prefix="protoqc-selftest-") as td:
        tmp = Path(td)

        # 1. Clean baseline must PASS
        vol, aff, meta = generate_phantom(shape=(64, 64, 36), voxel_sizes_mm=(2.0, 2.0, 2.0), seed=42)
        clean_nii, _ = write_phantom_nifti(vol, aff, meta, tmp / "clean.nii.gz")
        r_clean = assess_path(clean_nii, preset="t1w-3d")
        if r_clean.payload["verdict"] != "PASS":
            print(f"selftest failed: clean baseline verdict={r_clean.payload['verdict']}", file=sys.stderr)
            return 1

        # 2. Zeroed slice must FAIL blank_slice at slice 18
        vol_z, aff_z, meta_z, _ = apply_injections(vol, aff, meta, ["zero-slice:18"])
        z_nii, _ = write_phantom_nifti(vol_z, aff_z, meta_z, tmp / "zero.nii.gz")
        r_z = assess_path(z_nii, preset="t1w-3d")
        blank_chk = next(c for c in r_z.payload["checks"] if c["id"] == "blank_slice")
        if r_z.payload["verdict"] != "FAIL" or not any(f["slice"] == 18 for f in blank_chk["findings"]):
            print(f"selftest failed: zero-slice not caught: {blank_chk}", file=sys.stderr)
            return 1

        # 3. DICOM missing file must FAIL missing_slice_header
        vol_d, aff_d, meta_d, gt_d = apply_injections(vol, aff, meta, ["drop-file:15"])
        dcm_dir = write_phantom_dicom(
            vol_d, (2.0, 2.0, 2.0), meta_d, tmp / "dcm_gap", oblique=True, dicom_ops=gt_d["dicom_ops"], seed=42
        )
        r_dcm = assess_path(dcm_dir, preset="t1w-3d")
        hdr_chk = next(c for c in r_dcm.payload["checks"] if c["id"] == "missing_slice_header")
        if hdr_chk["status"] != "fail" or hdr_chk["value"]["missing_estimated"] != 1:
            print(f"selftest failed: DICOM gap not caught: {hdr_chk}", file=sys.stderr)
            return 1

        # 4. Localised signal void must FAIL local_signal_void
        vol_v, aff_v, meta_v, _ = apply_injections(vol, aff, meta, ["signal-void:0.15"])
        v_nii, _ = write_phantom_nifti(vol_v, aff_v, meta_v, tmp / "void.nii.gz")
        r_v = assess_path(v_nii, preset="t1w-3d")
        void_chk = next(c for c in r_v.payload["checks"] if c["id"] == "local_signal_void")
        if void_chk["status"] != "fail":
            print(f"selftest failed: signal void not caught: {void_chk}", file=sys.stderr)
            return 1

        # 5. Output writers (JSON, TSV, NIfTI maps, HTML) must succeed and be byte-identical
        out1 = tmp / "out1"
        out2 = tmp / "out2"
        write_outputs(r_v, out1, write_maps=True, write_html=True)
        write_outputs(r_v, out2, write_maps=True, write_html=True)
        for rel in ("report.json", "slices.tsv", "tiles.tsv", "report.html", "mosaic.png", "maps/local_relative_field.nii.gz"):
            if (out1 / rel).read_bytes() != (out2 / rel).read_bytes():
                print(f"selftest failed: non-deterministic output in {rel}", file=sys.stderr)
                return 1

    print("selftest passed")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = _ProtoQCArgumentParser(
        prog="protoqc",
        description="Deterministic, protocol-customisable MRI QC for missing slices and localised quality effects.",
    )
    p.add_argument("--version", action="version", version=f"protoqc {TOOL_VERSION}")
    sub = p.add_subparsers(dest="command", required=True)

    # run
    pr = sub.add_parser("run", help="Run deterministic QC on a NIfTI file or DICOM directory.")
    pr.add_argument("input", help="Path to .nii/.nii.gz file or DICOM directory/file.")
    pr.add_argument("--profile", help="Path to YAML/JSON protocol profile.")
    pr.add_argument("--preset", choices=PRESET_NAMES, help="Built-in protocol preset name.")
    pr.add_argument("--baseline", help="Path to calibrated baseline.json.")
    pr.add_argument("--sidecar", help="Optional BIDS JSON sidecar for NIfTI input.")
    pr.add_argument("--bval", help="Optional .bval file for 4D DWI NIfTI input.")
    pr.add_argument("--mask", help="Optional external foreground mask NIfTI.")
    pr.add_argument("--series-uid", help="Explicit DICOM SeriesInstanceUID when directory has multiple series.")
    pr.add_argument("--echo", type=int, help="1-based echo index to select from a multi-echo DICOM series.")
    pr.add_argument("--out", default=None, help="Output directory for report artifacts (default: ./protoqc_out/<input-stem>).")
    pr.add_argument("--write-maps", action="store_true", help="Write native-space 3D NIfTI QC heatmaps.")
    pr.add_argument("--write-mosaic", action="store_true", help="Write standalone deterministic slice mosaic PNG (mosaic.png).")
    pr.add_argument("--html", action="store_true", help="Write self-contained offline report.html (and mosaic.png).")
    pr.add_argument("-q", "--quiet", action="store_true", help="Emit only the single-line machine-parseable verdict summary.")
    pr.add_argument("--fail-on-warn", action="store_true", help="Exit 1 on WARN verdicts as well as FAIL.")
    pr.add_argument("--strict-evidence", action="store_true", help="Exit 2 when required evidence is unavailable.")
    pr.set_defaults(func=_cmd_run)

    # show
    psh = sub.add_parser("show", help="Print a human-readable summary table from an existing protoqc report.")
    psh.add_argument("path", help="Path to a protoqc output directory or report.json file.")
    psh.set_defaults(func=_cmd_show)

    # calibrate
    pc = sub.add_parser("calibrate", help="Fit a deterministic baseline from verified good reference scans.")
    pc.add_argument("inputs", nargs="+", help="Reference NIfTI files or DICOM directories.")
    pc.add_argument("--profile", help="Path to YAML/JSON protocol profile.")
    pc.add_argument("--preset", choices=PRESET_NAMES, help="Built-in protocol preset name.")
    pc.add_argument("--sidecar", help="Optional shared BIDS JSON sidecar for non-BIDS NIfTI reference inputs.")
    pc.add_argument("--mask", help="Optional external foreground mask NIfTI.")
    pc.add_argument("--series-uid", help="Explicit DICOM SeriesInstanceUID when inputs contain multiple series.")
    pc.add_argument("--echo", type=int, help="1-based echo index to select from multi-echo DICOM reference series.")
    pc.add_argument("--min-scans", type=int, default=3, help="Minimum number of reference scans (default: 3).")
    pc.add_argument(
        "--allow-failing-references",
        action="store_true",
        help="Allow calibrating even if one or more reference scans fail QC.",
    )
    pc.add_argument("--out", required=True, help="Output path for baseline.json.")
    pc.set_defaults(func=_cmd_calibrate)

    # validate-profile
    pv = sub.add_parser("validate-profile", help="Strictly validate a YAML/JSON protocol profile.")
    pv.add_argument("profile", help="Path to protocol profile.")
    pv.set_defaults(func=_cmd_validate_profile)

    # init-profile
    pi = sub.add_parser("init-profile", help="Draft a compact extends-based protocol profile from a reference DICOM or NIfTI scan.")
    pi.add_argument("input", help="Reference NIfTI file or DICOM directory.")
    pi.add_argument("--sidecar", help="Optional BIDS JSON sidecar.")
    pi.add_argument("--series-uid", help="Optional DICOM SeriesInstanceUID.")
    pi.add_argument("--echo", type=int, help="1-based echo index to select from a multi-echo DICOM series.")
    pi.add_argument("--preset", default="generic-3d", choices=PRESET_NAMES, help="Base preset to inherit from.")
    pi.add_argument("--slice-axis", choices=("0", "1", "2"), help="Explicit acquisition slice axis when header/sidecar omits it.")
    pi.add_argument("--defaced", action="store_true", help="Mark the study protocol as defaced (geometry.defaced: true).")
    pi.add_argument("--full", action="store_true", help="Emit the full expanded preset instead of a compact extends-based profile.")
    pi.add_argument("--name", help="Protocol name for the drafted profile.")
    pi.add_argument("--out", help="Output YAML file (stdout if omitted).")
    pi.set_defaults(func=_cmd_init_profile)

    # list-metrics
    plm = sub.add_parser("list-metrics", help="List all deterministic QC metrics and checks.")
    plm.add_argument("--json", action="store_true", help="Emit JSON catalog.")
    plm.set_defaults(func=_cmd_list_metrics)

    # list-presets
    plp = sub.add_parser("list-presets", help="List built-in MRI protocol presets.")
    plp.set_defaults(func=_cmd_list_presets)

    # dump-preset
    pd = sub.add_parser("dump-preset", help="Dump a built-in protocol preset to YAML for customization.")
    pd.add_argument("preset", choices=PRESET_NAMES, help="Preset name.")
    pd.add_argument("--out", help="Output YAML file (stdout if omitted).")
    pd.set_defaults(func=_cmd_dump_preset)

    # phantom
    pph = sub.add_parser("phantom", help="Generate a deterministic synthetic MRI phantom with optional defect injections.")
    pph.add_argument("--contrast", default="t1w", choices=("t1w", "t2w", "epi"))
    pph.add_argument("--shape", default="64,64,40", help="Volume shape nx,ny,nz.")
    pph.add_argument("--voxel", default="1.5,1.5,1.5", help="Voxel size dx,dy,dz in mm.")
    pph.add_argument("--volumes", type=int, default=1, help="Number of 4D volumes (default 1).")
    pph.add_argument("--pe-axis", type=int, default=0, choices=(0, 1), help="In-plane phase-encode axis (0 or 1).")
    pph.add_argument("--seed", type=int, default=42)
    pph.add_argument("--dicom", action="store_true", help="Write classic single-frame DICOM directory.")
    pph.add_argument("--enhanced-dicom", action="store_true", help="Write Enhanced MR multi-frame DICOM.")
    pph.add_argument("--oblique", action="store_true", help="Use oblique slice orientation for DICOM.")
    pph.add_argument("--shuffle-instances", action="store_true", help="Shuffle DICOM InstanceNumbers.")
    pph.add_argument("--inject", action="append", default=[], help="Defect injection spec (repeatable).")
    pph.add_argument("--out", required=True, help="Output .nii.gz path or DICOM directory.")
    pph.set_defaults(func=_cmd_phantom)

    # selftest
    ps = sub.add_parser("selftest", help="Run built-in deterministic self-test.")
    ps.set_defaults(func=_cmd_selftest)

    return p


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except Exception as exc:
        print(f"internal error: {exc}", file=sys.stderr)
        return 3
