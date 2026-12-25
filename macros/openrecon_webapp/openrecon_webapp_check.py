#!/usr/bin/env python3
"""Replay a NIfTI acquisition through the MRD server and check what comes back.

Runs inside an OpenRecon webapp container. The NIfTI file is sent as scanner
images with ``client.py`` to ``main.py``, and the returned maps are compared with
a direct run of the command line on the same pixels with the timing given as
options. The two must agree, so the check covers the frame order, the acquisition
parameters the adapter read, the pixel scaling and the slice geometry.

Example:

    python3 openrecon_webapp_check.py echoes.nii.gz --work /tmp/check \\
        --echo-times 12.9,25.8,38.7 --cli times=12.9,25.8,38.7 \\
        --expect t2=88.8:2
"""

from __future__ import annotations

import argparse
import json
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import ismrmrd
import nibabel as nib
import numpy as np
import openrecon_webapp
import qmr

SERVER_DIR = Path(__file__).resolve().parent
LPS = np.diag([-1.0, -1.0, 1.0])
SERIES_UID = "1.2.826.0.1.3680043.8.498.1"

XML_HEADER = """<?xml version="1.0" encoding="UTF-8"?>
<ismrmrdHeader xmlns="http://www.ismrm.org/ISMRMRD">
  <acquisitionSystemInformation>
    <systemVendor>SIEMENS</systemVendor>
    <systemFieldStrength_T>{field}</systemFieldStrength_T>
  </acquisitionSystemInformation>
  <experimentalConditions>
    <H1resonanceFrequency_Hz>{frequency}</H1resonanceFrequency_Hz>
  </experimentalConditions>
  <encoding>
    <encodedSpace><matrixSize><x>{nx}</x><y>{ny}</y><z>1</z></matrixSize>
      <fieldOfView_mm><x>{fx}</x><y>{fy}</y><z>{fz}</z></fieldOfView_mm></encodedSpace>
    <reconSpace><matrixSize><x>{nx}</x><y>{ny}</y><z>1</z></matrixSize>
      <fieldOfView_mm><x>{fx}</x><y>{fy}</y><z>{fz}</z></fieldOfView_mm></reconSpace>
    <encodingLimits/>
    <trajectory>cartesian</trajectory>
  </encoding>
  <sequenceParameters>{sequence}</sequenceParameters>
</ismrmrdHeader>
"""


def number_list(text: str) -> list[float]:
    return [float(value) for value in text.split(",")]


def scanner_pixels(image: Any) -> np.ndarray:
    """The volume as unsigned 16-bit frames, which is what a scanner sends."""
    data = np.nan_to_num(np.asarray(image.dataobj, dtype=np.float64))
    if data.ndim == 3:
        data = data[..., np.newaxis]
    data = np.clip(data, 0.0, None)
    integral = np.array_equal(data, np.rint(data))
    if not integral or data.max() > 65535:
        data *= 32767.0 / data.max()
    return np.rint(data).astype(np.uint16)


def write_mrd(path: Path, data: np.ndarray, affine: np.ndarray, args) -> list[Any]:
    nx, ny, nz, frames = data.shape
    matrix = LPS @ affine[:3, :3]
    spacing = np.linalg.norm(matrix, axis=0)
    directions = matrix / spacing
    fov = (nx * spacing[0], ny * spacing[1], spacing[2])
    sequence = "".join(
        f"<{field}>{value:g}</{field}>"
        for field, values in (
            ("TR", [args.tr] if args.tr else []),
            ("TE", args.echo_times or []),
            ("TI", args.inversion_times or []),
            ("flipAngle_deg", args.flip_angles or []),
        )
        for value in values
    )
    images = []
    for frame in range(frames):
        for index in range(nz):
            plane = np.ascontiguousarray(data[:, :, index, frame].T)
            image = ismrmrd.Image.from_array(plane[None, None], transpose=False)
            head = image.getHead()
            head.matrix_size[:] = (nx, ny, 1)
            head.field_of_view[:] = fov
            head.position[:] = LPS @ affine[:3, 3] + matrix @ np.array(
                [(nx - 1) / 2, (ny - 1) / 2, index]
            )
            head.read_dir[:] = directions[:, 0]
            head.phase_dir[:] = directions[:, 1]
            head.slice_dir[:] = directions[:, 2]
            head.image_type = ismrmrd.IMTYPE_MAGNITUDE
            head.measurement_uid = 7
            head.image_series_index = 1
            head.image_index = frame * nz + index + 1
            head.slice = index
            setattr(head, args.frames, frame)
            start = args.frame_times[frame] if args.frame_times else 0.0
            # An acquisition at 10:00, in Siemens ticks after midnight.
            head.acquisition_time_stamp = round(
                (36000 + start) / qmr.SIEMENS_TICK_SECONDS
            )
            image.setHead(head)
            meta = ismrmrd.Meta()
            meta["SeriesDescription"] = "replay"
            meta["SeriesInstanceUID"] = SERIES_UID
            meta["SOPInstanceUID"] = f"{SERIES_UID}.{head.image_index}"
            meta["ImageType"] = "ORIGINAL\\PRIMARY\\M\\ND"
            image.attribute_string = meta.serialize()
            images.append(image)
    with ismrmrd.Dataset(str(path), "dataset", create_if_needed=True) as dataset:
        dataset.write_xml_header(
            XML_HEADER.format(
                field=args.field,
                frequency=round(args.field * qmr.GYROMAGNETIC_RATIO_MHZ_PER_T * 1e6),
                nx=nx,
                ny=ny,
                fx=fov[0],
                fy=fov[1],
                fz=fov[2],
                sequence=sequence,
            )
        )
        # Images do not have to arrive in frame or slice order.
        for index in np.random.default_rng(0).permutation(len(images)):
            dataset.append_image("image_0", images[index])
    return images


def replay(work: Path, mrd_path: Path, config: dict[str, Any], name: str) -> Path:
    output = work / "output.h5"
    # The client reads the scanner's parameter values from <config>.json.
    (work / f"{name}.json").write_text(json.dumps(config), encoding="utf-8")
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    log_path = work / "server.log"
    with log_path.open("w") as log:
        server = subprocess.Popen(
            [sys.executable, str(SERVER_DIR / "main.py"), "-H", "127.0.0.1"]
            + ["-p", str(port), "-d", name],
            cwd=SERVER_DIR,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            deadline = time.monotonic() + 60
            while True:
                try:
                    socket.create_connection(("127.0.0.1", port), timeout=1).close()
                    break
                except OSError:
                    if server.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError("The MRD server did not start") from None
                    time.sleep(0.2)
            subprocess.run(
                [sys.executable, str(SERVER_DIR / "client.py"), str(mrd_path)]
                + ["-a", "127.0.0.1", "-p", str(port), "-c", name]
                + ["-o", str(output), "-G", "dataset"],
                cwd=work,
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        finally:
            server.terminate()
            server.wait(timeout=30)
    return output


def read_series(path: Path) -> list[list[Any]]:
    """Returned images by series, in the order of their series numbers."""
    series: dict[int, list[Any]] = {}
    with ismrmrd.Dataset(str(path), "dataset", create_if_needed=False) as dataset:
        for name in dataset.list():
            if name.startswith("image"):
                for index in range(dataset.number_of_images(name)):
                    image = dataset.read_image(name, index)
                    series.setdefault(int(image.image_series_index), []).append(image)
    return [
        sorted(series[key], key=lambda image: int(image.image_index))
        for key in sorted(series)
    ]


def run_cli(work: Path, profile, descriptor, data, affine, options) -> dict[str, Path]:
    input_path = work / "direct" / "input.nii.gz"
    output_dir = work / "direct" / "output"
    report = work / "direct" / "report.json"
    output_dir.mkdir(parents=True)
    pixels = data if data.shape[3] > 1 else data[..., 0]
    image = nib.Nifti1Image(pixels.astype(np.float32), affine)
    image.header.set_xyzt_units(xyz="mm")
    image.set_qform(affine, code=1)
    image.set_sform(affine, code=1)
    nib.save(image, input_path)
    executable = Path(profile["install_dir"]) / descriptor["executable"]
    arguments = openrecon_webapp.expand_scanner_command(
        descriptor,
        inputs={profile["input"]["role"]: str(input_path)},
        output_dir=str(output_dir),
        report_path=str(report),
        options=options,
    )
    subprocess.run([str(executable), *arguments], check=True, stdout=subprocess.DEVNULL)
    roles = [out["role"] for out in profile["outputs"]]
    artifacts, _ = openrecon_webapp.resolve_report_artifacts(
        report,
        output_dir,
        expected_app=profile["app"],
        expected_operation=profile["operation"],
        requested_roles=roles,
        optional_roles=frozenset(roles),
    )
    return artifacts


def cli_options(profile, descriptor, scanner: dict, entries: list[str]) -> dict:
    """Options for the direct run: the profile's, then those given with --cli."""
    _, options = openrecon_webapp.resolve_runtime_options(
        profile, descriptor, {"parameters": scanner}
    )
    types = {option["name"]: option["type"] for option in descriptor["options"]}
    for entry in entries:
        name, _, value = entry.partition("=")
        convert = {"number": float, "integer": int}.get(types[name], str)
        options[name] = convert(value)
    return options


def check_series(images, sources, expected, output) -> dict[str, Any]:
    role = output["role"]
    if len(images) != len(sources):
        raise AssertionError(f"{role}: {len(images)} images for {len(sources)} slices")
    for image, source in zip(images, sources):
        for field in ("position", "read_dir", "phase_dir", "slice_dir"):
            np.testing.assert_allclose(
                getattr(image.getHead(), field)[:],
                getattr(source.getHead(), field)[:],
                atol=1e-3,
                err_msg=f"{role}: {field}",
            )
    meta = ismrmrd.Meta.deserialize(images[0].attribute_string)
    stored = np.stack([np.asarray(image.data)[0, 0].T for image in images], axis=2)
    slope = float(meta.get("RescaleSlope", 1.0))
    values = stored * slope + float(meta.get("RescaleIntercept", 0.0))
    if output["delivery"] == "source-quantitative":
        if stored.dtype != np.uint16 or stored.max() > qmr.QUANTITATIVE_MAX_CODE:
            raise AssertionError(f"{role}: pixels are not unsigned 12-bit")
        expected = np.nan_to_num(expected, nan=0.0, posinf=0.0, neginf=0.0)
        if "valid_range" in output:
            expected = np.clip(expected, *output["valid_range"])
        tolerance = 0.5001 * slope + 1e-6
    else:
        tolerance = 0.5001
    difference = float(np.max(np.abs(values - expected)))
    if difference > tolerance:
        raise AssertionError(
            f"{role}: differs from the command line by {difference:g} > {tolerance:g}"
        )
    shown = values[values != 0.0]
    return {
        "voxels": int(shown.size),
        "median": round(float(np.median(shown)), 4) if shown.size else 0.0,
        "p5_p95": [round(float(v), 4) for v in np.percentile(shown, [5, 95])]
        if shown.size
        else [],
        "slope": slope,
        "unit": str(meta.get("RescaleType", "")),
        "clipped": int(meta.get("OpenReconClippedVoxels", 0)),
        "series_uid": str(meta["SeriesInstanceUID"]),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("nifti")
    parser.add_argument("--work", required=True, help="new directory for all files")
    parser.add_argument(
        "--frames", default="contrast", choices=("contrast", "repetition", "set")
    )
    parser.add_argument("--echo-times", type=number_list, help="MRD header TE (ms)")
    parser.add_argument(
        "--inversion-times", type=number_list, help="MRD header TI (ms)"
    )
    parser.add_argument("--flip-angles", type=number_list, help="MRD header angles")
    parser.add_argument("--tr", type=float, help="MRD header TR (ms)")
    parser.add_argument("--frame-times", type=number_list, help="frame starts (s)")
    parser.add_argument("--field", type=float, default=2.894, help="field strength (T)")
    parser.add_argument(
        "--scanner", action="append", default=[], help="OpenRecon parameter, ID=VALUE"
    )
    parser.add_argument(
        "--cli", action="append", default=[], help="direct run option, NAME=VALUE"
    )
    parser.add_argument(
        "--expect",
        action="append",
        default=[],
        help="median of the nonzero voxels of an output, ROLE=VALUE:TOLERANCE",
    )
    args = parser.parse_args()

    work = Path(args.work).resolve()
    work.mkdir(parents=True)
    profile = json.loads((SERVER_DIR / "openrecon_profile.json").read_text())
    descriptor = openrecon_webapp.load_and_verify_descriptor(
        Path(profile["install_dir"]) / "scanner.json",
        expected_sha256=openrecon_webapp.resolve_expected_descriptor_sha256(profile),
    )
    source = nib.load(args.nifti)
    data = scanner_pixels(source)
    images = write_mrd(work / "input.h5", data, source.affine, args)
    scanner = dict(entry.split("=", 1) for entry in args.scanner)
    name = profile["config_id"]
    output = replay(
        work, work / "input.h5", {"parameters": {"config": name, **scanner}}, name
    )
    try:
        series = read_series(output)
        original, derived = series[0], series[1:]
        if len(original) != len(images) or not all(
            np.array_equal(a.data, b.data) for a, b in zip(original, images)
        ):
            raise AssertionError("The first series is not the original images")
        artifacts = run_cli(
            work,
            profile,
            descriptor,
            data,
            source.affine,
            cli_options(profile, descriptor, scanner, args.cli),
        )
        outputs = [out for out in profile["outputs"] if out["role"] in artifacts]
        if len(derived) != len(outputs):
            raise AssertionError(
                f"Received {len(derived)} derived series for {len(outputs)} outputs"
            )
        results = {}
        for out, returned in zip(outputs, derived):
            expected = np.asarray(nib.load(artifacts[out["role"]]).dataobj, dtype=float)
            results[out["role"]] = check_series(
                returned, images[: data.shape[2]], expected, out
            )
        uids = {result.pop("series_uid") for result in results.values()}
        uids.add(
            str(
                ismrmrd.Meta.deserialize(original[0].attribute_string)[
                    "SeriesInstanceUID"
                ]
            )
        )
        if len(uids) != len(series) or SERIES_UID in uids:
            raise AssertionError("Returned series do not have their own series UIDs")
        print(json.dumps(results, indent=2))
        for entry in args.expect:
            role, _, limits = entry.partition("=")
            value, _, tolerance = limits.partition(":")
            median = results[role]["median"]
            if abs(median - float(value)) > float(tolerance):
                raise AssertionError(
                    f"{role}: median {median} is not {value}±{tolerance}"
                )
    except Exception:
        print((work / "server.log").read_text()[-6000:], file=sys.stderr)
        raise
    print(f"{profile['app']} replay matches the command line: {len(outputs)} maps")


if __name__ == "__main__":
    main()
