#!/usr/bin/env python3
"""Replay the scans of a study through the MRD server and check the result.

Runs inside an OpenRecon webapp container whose profile uses the "multi-role"
input. Every scan goes through ``client.py`` and a fresh ``main.py``. All scans but
the last must return only their own images; the last one must also return what a
direct run of the command line gives for the same inputs. The inputs that the engine
builds are first compared with the NIfTI files. The direct run then uses the engine's
own input files, because a registration changes visibly when the geometry of an image
changes by as little as 1e-6 mm.

The plan is a JSON file next to the NIfTI files it names:

    {"scans": [{"parameters": {"scaninput": "m0"},
                "series": [{"nifti": "asl.nii.gz", "frames": [0, 10]}]},
               {"parameters": {"scaninput": "lc"},
                "series": [{"nifti": "asl.nii.gz", "frames": [10, null]}]}],
     "inputs": {"m0": {"nifti": "asl.nii.gz", "frames": [0, 10], "mean": true}},
     "options": {"delay": 1500},
     "expect": {"cbf": [42.0, 1.0]}}

``frames`` is a Python slice. A series may set ``kind`` (magnitude or phase) and
``counter`` (the MRD counter that numbers its frames, default repetition), and ``meta``
(more MRD metadata of its images, one value or one per frame). A scan may
set ``header`` with TR, TE, TI and flipAngle_deg. ``full_scale`` is the value, such as
the VENC, that signed data reaches at the ends of the unsigned 12-bit phase range.
``shift`` moves the images by [x, y, z] mm. ``options`` are the command line's.
``expect`` is the median of an output's nonzero voxels and its tolerance.
``aligned`` says what a registration output should look like, with the lowest accepted
``correlation``: the ``nifti`` file that a ``shift`` moved away from its true position,
or, for scans of the same contrast, the ``reference`` role (``moving`` is the other one).
``agreement`` says that a correction makes two images alike: ``inputs`` and ``outputs``
name both roles, and ``correlation`` is the lowest accepted value inside the head.
``error`` is what the last scan must report instead of returning a result.
"""

from __future__ import annotations

import argparse
import json
import uuid
from pathlib import Path
from typing import Any

import ismrmrd
import nibabel as nib
import numpy as np
import openrecon_webapp
import openrecon_webapp_check as check
from scipy.ndimage import affine_transform

multi_input = openrecon_webapp.multi_input

# A new study each time, so scans that an earlier run stored are not picked up.
STUDY_UID = f"2.25.{uuid.uuid4().int}"


def load(folder: Path, spec: dict[str, Any]) -> tuple[np.ndarray, np.ndarray]:
    """The frames of one NIfTI file as scanner pixels, and the file's affine."""
    image = nib.load(folder / spec["nifti"])
    if "full_scale" in spec:
        values = np.asarray(image.dataobj, dtype=np.float64)
        if values.ndim == 3:
            values = values[..., np.newaxis]
        codes = 2048.0 * (1.0 + values / spec["full_scale"])
        pixels = np.clip(np.rint(codes), 0.0, 4095.0).astype(np.uint16)
    elif spec.get("kind") == "phase":
        pixels = check.scanner_phase(image)
    else:
        pixels = check.scanner_pixels(image)
    affine = image.affine.copy()
    affine[:3, 3] += spec.get("shift", [0.0, 0.0, 0.0])
    return pixels[..., slice(*spec.get("frames", [None]))], affine


def series_images(pixels, affine, spec, number: int, scan: int) -> list[Any]:
    """One MRD series, volume by volume."""
    nx, ny, nz, frames = pixels.shape
    matrix = check.LPS @ affine[:3, :3]
    spacing = np.linalg.norm(matrix, axis=0)
    directions = matrix / spacing
    phase = spec.get("kind") == "phase"
    uid = f"{check.SERIES_UID}.{scan}.{number}"
    images = []
    for frame in range(frames):
        for index in range(nz):
            plane = np.ascontiguousarray(pixels[:, :, index, frame].T)
            image = ismrmrd.Image.from_array(plane[None, None], transpose=False)
            head = image.getHead()
            head.matrix_size[:] = (nx, ny, 1)
            head.field_of_view[:] = (nx * spacing[0], ny * spacing[1], spacing[2])
            head.position[:] = check.LPS @ affine[:3, 3] + matrix @ np.array(
                [(nx - 1) / 2, (ny - 1) / 2, index]
            )
            head.read_dir[:] = directions[:, 0]
            head.phase_dir[:] = directions[:, 1]
            head.slice_dir[:] = directions[:, 2]
            head.image_type = (
                ismrmrd.IMTYPE_PHASE if phase else ismrmrd.IMTYPE_MAGNITUDE
            )
            head.measurement_uid = scan
            head.image_series_index = number
            head.image_index = frame * nz + index + 1
            head.slice = index
            setattr(head, spec.get("counter", "repetition"), frame)
            image.setHead(head)
            meta = ismrmrd.Meta()
            meta["SeriesDescription"] = f"scan{scan}"
            meta["SeriesInstanceUID"] = uid
            meta["SOPInstanceUID"] = f"{uid}.{head.image_index}"
            for key, value in spec.get("meta", {}).items():
                meta[key] = value[frame] if isinstance(value, list) else value
            meta["ImageType"] = f"ORIGINAL\\PRIMARY\\{'P' if phase else 'M'}\\ND"
            image.attribute_string = meta.serialize()
            images.append(image)
    return images


def write_scan(path: Path, series: list[list[Any]], header: dict[str, Any]) -> None:
    head = series[0][0].getHead()
    fov = head.field_of_view
    sequence = "".join(
        f"<{name}>{value:g}</{name}>"
        for name in ("TR", "TE", "TI", "flipAngle_deg")
        for value in header.get(name, [])
    )
    text = check.XML_HEADER.format(
        field=2.894,
        frequency=123_200_000,
        nx=head.matrix_size[0],
        ny=head.matrix_size[1],
        fx=fov[0],
        fy=fov[1],
        fz=fov[2],
        sequence=sequence,
    ).replace(
        "<acquisitionSystemInformation>",
        f"<studyInformation><studyInstanceUID>{STUDY_UID}</studyInstanceUID>"
        "</studyInformation>\n  <acquisitionSystemInformation>",
        1,
    )
    everything = [image for images in series for image in images]
    with ismrmrd.Dataset(str(path), "dataset", create_if_needed=True) as dataset:
        dataset.write_xml_header(text)
        # Images do not have to arrive in frame or slice order.
        for index in np.random.default_rng(0).permutation(len(everything)):
            dataset.append_image("image_0", everything[index])


def check_originals(returned, sent, scan: int) -> None:
    if len(returned) < len(sent):
        raise AssertionError(f"Scan {scan}: got {len(returned)} of {len(sent)} series")
    for got, want in zip(returned, sent):
        if len(got) != len(want) or not all(
            np.array_equal(a.data, b.data)
            and a.getHead().image_type == b.getHead().image_type
            and np.allclose(a.getHead().position[:], b.getHead().position[:], atol=1e-3)
            for a, b in zip(got, want)
        ):
            raise AssertionError(f"Scan {scan}: the first series are not its originals")


def engine_inputs(profile, descriptor, scans, sent_scans) -> dict[str, Any]:
    """The inputs the engine builds from the images of all scans, by role."""
    roles: dict[str, Any] = {}
    input_cfg = profile["input"]
    for item, series in zip(scans, sent_scans):
        config = {"parameters": item.get("parameters", {})}
        _, options = openrecon_webapp.resolve_runtime_options(
            profile, descriptor, config
        )
        scan = multi_input._chosen_scan(input_cfg, config, options, openrecon_webapp)
        groups = multi_input._volume_groups(
            [image for images in series for image in images], openrecon_webapp, ismrmrd
        )
        for role, spec in scan["roles"].items():
            roles[role] = multi_input.build_role(
                role,
                spec,
                groups,
                engine=openrecon_webapp,
                min_slices=int(input_cfg.get("min_slices", 2)),
                allow_explicit_3d=False,
                mrd_mod=ismrmrd,
            )
    return roles


def check_inputs(roles: dict[str, Any], folder: Path, plan: dict[str, Any]) -> None:
    """Compare the engine's inputs with the NIfTI files the scans were made from."""
    if set(roles) != set(plan["inputs"]):
        raise AssertionError(f"inputs {sorted(roles)}, not {sorted(plan['inputs'])}")
    for role, spec in plan["inputs"].items():
        pixels, affine = load(folder, spec)
        pixels = pixels.astype(np.float64)
        if spec.get("mean"):
            pixels = pixels.mean(axis=3, keepdims=True)
        data = np.asarray(roles[role].data_xyzt, dtype=np.float64)
        expected = pixels if data.ndim == 4 else pixels[..., 0]
        np.testing.assert_allclose(
            roles[role].reference.affine, affine, atol=1e-3, err_msg=f"{role}: geometry"
        )
        np.testing.assert_allclose(data, expected, atol=1e-2, err_msg=f"{role}: pixels")


def check_alignment(
    role: str, path: Path, folder: Path, spec: dict[str, Any], paths: dict[str, str]
) -> None:
    """Check that a registration improved the match with what it should look like."""
    output = nib.load(path)
    registered = np.asarray(output.dataobj, dtype=np.float32).ravel()

    def on_grid(image, shift=(0.0, 0.0, 0.0)) -> np.ndarray:
        affine = image.affine.copy()
        affine[:3, 3] += shift
        return affine_transform(
            np.asarray(image.dataobj, dtype=np.float32),
            np.linalg.inv(affine) @ output.affine,
            output_shape=output.shape,
            order=1,
        ).ravel()

    if "reference" in spec:
        target = on_grid(nib.load(paths[spec["reference"]]))
        unregistered = on_grid(nib.load(paths[spec["moving"]]))
    else:
        source = nib.load(folder / spec["nifti"])
        target = on_grid(source)
        unregistered = on_grid(source, spec["shift"])
    before = float(np.corrcoef(unregistered, target)[0, 1])
    after = float(np.corrcoef(registered, target)[0, 1])
    print(f"{role}: correlation {after:.4f}, {before:.4f} without registration")
    if after < spec["correlation"] or after <= before:
        raise AssertionError(f"{role} is not aligned with the reference")


def check_agreement(images: dict[str, list[Any]], roles, spec: dict[str, Any]) -> None:
    """Two opposite scans have to look alike after the correction, at the same scale."""
    before = [np.asarray(roles[r].data_xyzt, dtype=float) for r in spec["inputs"]]
    after = [
        np.stack([np.asarray(im.data, dtype=float)[0, 0].T for im in images[r]], axis=2)
        for r in spec["outputs"]
    ]
    total = before[0] + before[1]
    head = total > 0.2 * np.quantile(total, 0.98)
    if head.sum() < 1000 or any(np.ptp(image[head]) == 0 for image in after):
        raise AssertionError("There is no image content to compare")
    if np.array_equal(*after):
        raise AssertionError("Both outputs are the same image")
    old, new = (float(np.corrcoef(a[head], b[head])[0, 1]) for a, b in (before, after))
    scales = [float(a[head].mean() / b[head].mean()) for a, b in zip(after, before)]
    print(
        f"agreement of {spec['outputs']}: {new:.4f}, {old:.4f} before the correction; "
        f"mean intensity x{scales[0]:.3f} and x{scales[1]:.3f}"
    )
    if not (new >= spec["correlation"] and new > old):
        raise AssertionError("The correction did not make the two images alike")
    if not all(abs(scale - 1.0) <= 0.1 for scale in scales):
        raise AssertionError("The corrected images are not at the scale of the scans")


def check_grid(images, path: Path, out: dict[str, Any]) -> dict[str, Any]:
    """Compare a series on its own grid with the NIfTI file, point by point.

    Every returned pixel is located through its image header and looked up in the
    file, so a wrong position, direction, spacing or order shows up as a difference.
    """
    role = out["role"]
    nifti = nib.load(path)
    expected = np.asarray(nifti.dataobj, dtype=np.float64)
    to_voxel = np.linalg.inv(nifti.affine)
    worst = 0.0
    voxels = 0
    shown = []
    for image in images:
        head = image.getHead()
        nx, ny, nz = (int(v) for v in head.matrix_size[:])
        spacing = np.array(head.field_of_view[:]) / (nx, ny, nz)
        axes = np.array([head.read_dir[:], head.phase_dir[:], head.slice_dir[:]])
        steps = [np.arange(n) - (n - 1) / 2 for n in (nx, ny, nz)]
        offsets = np.stack(np.meshgrid(*steps, indexing="ij"), axis=-1) * spacing
        points = (offsets @ axes + np.array(head.position[:])) @ check.LPS.T
        index = points @ to_voxel[:3, :3].T + to_voxel[:3, 3]
        voxel = np.rint(index).astype(int)
        if np.abs(index - voxel).max() > 0.02:
            raise AssertionError(f"{role}: pixels are not on the voxels of the file")
        if (voxel < 0).any() or (voxel >= expected.shape[:3]).any():
            raise AssertionError(f"{role}: pixels lie outside the file's grid")
        meta = ismrmrd.Meta.deserialize(image.attribute_string)
        scale = float(meta.get("OpenReconStoredScale", 1.0))
        got = np.asarray(image.data, dtype=np.float64)[0].transpose(2, 1, 0)
        want = expected[voxel[..., 0], voxel[..., 1], voxel[..., 2]] * scale
        worst = max(worst, float(np.abs(got - want).max()))
        voxels += got.size
        shown.append(got[got != 0.0] / scale)
    if voxels != expected.size:
        raise AssertionError(f"{role}: {voxels} pixels for {expected.size} voxels")
    if worst > 0.5001:
        raise AssertionError(f"{role}: differs from the command line by {worst:g}")
    values = np.concatenate(shown)
    return {
        "voxels": int(values.size),
        "median": round(float(np.median(values)), 4) if values.size else 0.0,
        "series_uid": str(meta["SeriesInstanceUID"]),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("plan", help="JSON file that describes the scans")
    parser.add_argument("--work", required=True, help="new directory for all files")
    args = parser.parse_args()

    folder = Path(args.plan).resolve().parent
    plan = json.loads(Path(args.plan).read_text(encoding="utf-8"))
    work = Path(args.work).resolve()
    work.mkdir(parents=True)
    profile = json.loads((check.SERVER_DIR / "openrecon_profile.json").read_text())
    descriptor = openrecon_webapp.load_and_verify_descriptor(
        Path(profile["install_dir"]) / "scanner.json",
        expected_sha256=openrecon_webapp.resolve_expected_descriptor_sha256(profile),
    )
    name = profile["config_id"]

    returned: list[list[Any]] = []
    sent: list[list[Any]] = []
    sent_scans: list[list[list[Any]]] = []
    parameters: dict[str, Any] = {}
    for scan, item in enumerate(plan["scans"], start=1):
        sent = [
            series_images(*load(folder, spec), spec, number, scan)
            for number, spec in enumerate(item["series"], start=1)
        ]
        sent_scans.append(sent)
        here = work / f"scan{scan}"
        here.mkdir()
        write_scan(here / "input.h5", sent, item.get("header", {}))
        parameters = item.get("parameters", {})
        config = {"parameters": {"config": name, **parameters}}
        output = check.replay(here, here / "input.h5", config, name)
        log = (here / "server.log").read_text(errors="replace")
        returned = check.read_series(output)
        try:
            check_originals(returned, sent, scan)
            extra = len(returned) - len(sent)
            if scan < len(plan["scans"]) and extra:
                raise AssertionError(f"Scan {scan} returned {extra} series too early")
            if scan == len(plan["scans"]) and "error" in plan:
                if extra or plan["error"] not in log:
                    raise AssertionError(f"Expected the error {plan['error']!r}")
            elif scan == len(plan["scans"]) and not extra:
                raise AssertionError("The last scan returned no result")
        except AssertionError:
            print(log[-4000:])
            raise
        print(f"scan {scan}: {len(sent)} original and {extra} derived series")
    if "error" in plan:
        print(f"{profile['app']} refused the scans: {plan['error']}")
        return

    roles = engine_inputs(profile, descriptor, plan["scans"], sent_scans)
    check_inputs(roles, folder, plan)
    (work / "direct").mkdir()
    paths = multi_input.MultiInput(roles=roles).write_inputs(work / "direct", nib)
    _, options = openrecon_webapp.resolve_runtime_options(
        profile, descriptor, {"parameters": parameters}
    )
    options.update(plan.get("options", {}))
    artifacts = check.run_command(work, profile, descriptor, paths, options)
    outputs = [out for out in profile["outputs"] if out["role"] in artifacts]
    derived = returned[len(sent) :]
    if len(derived) != len(outputs):
        raise AssertionError(f"{len(derived)} derived series, {len(outputs)} outputs")
    results = {}
    for out, images in zip(outputs, derived):
        if out["delivery"].startswith("grid-"):
            results[out["role"]] = check_grid(images, artifacts[out["role"]], out)
            continue
        source = out.get("input_role", profile["input"]["role"])
        pixels, affine = load(folder, plan["inputs"][source])
        grid = series_images(pixels[..., :1], affine, {}, 1, 1)
        expected = np.asarray(nib.load(artifacts[out["role"]]).dataobj, dtype=float)
        if "input_range" in out:
            expected = multi_input.restore_range(
                expected,
                roles,
                out["input_range"],
                engine=openrecon_webapp,
                mrd_mod=ismrmrd,
            )
        title = ismrmrd.Meta.deserialize(images[0].attribute_string)[
            "SeriesDescription"
        ]
        if not title.startswith(roles[source].description):
            raise AssertionError(
                f"{out['role']}: made from {source}, but named {title}"
            )
        results[out["role"]] = check.check_series(images, grid, expected, out)
    uids = [result.pop("series_uid") for result in results.values()]
    if len(set(uids)) != len(uids) or any(check.SERIES_UID in uid for uid in uids):
        raise AssertionError("Returned series do not have their own series UIDs")
    print(json.dumps(results, indent=2))
    for role, (value, tolerance) in plan.get("expect", {}).items():
        if abs(results[role]["median"] - value) > tolerance:
            raise AssertionError(
                f"{role}: median {results[role]['median']}, not {value} +/- {tolerance}"
            )
    for role, spec in plan.get("aligned", {}).items():
        check_alignment(role, artifacts[role], folder, spec, paths)
    if "agreement" in plan:
        by_role = {out["role"]: images for out, images in zip(outputs, derived)}
        check_agreement(by_role, roles, plan["agreement"])
    print(f"{profile['app']} study replay matches the command line: {len(outputs)}")


if __name__ == "__main__":
    main()
