#!/usr/bin/env python3
"""OpenRecon image adapter entrypoint for Deface (neurodesk/webapps CLI).

The command line also ends without an error when the template lands on the wrong part
of the head, and then the face is left. So every result is checked before it is sent.

``niimath -deface`` does not report its registration, but it takes any mask and always
finds the same registration. A few masks therefore bring a code for each voxel of the
template to the scan: its intensity class and its region. Then

* the classes must explain the intensities of the scan, in the whole head and in the
  block around the eyes, and
* the result must not keep the eyes or the rest of the face.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import nibabel as nib
import numpy as np
import openrecon_webapp

PROFILE_PATH = Path(__file__).resolve().with_name("openrecon_profile.json")
INSTALL_DIR = Path("/opt/deface")
TEMPLATE = INSTALL_DIR / "models/tpl-MNI152NLin2009cAsym_res-01_T1w.nii.gz"
PROBE_SCRIPT = INSTALL_DIR / "deface_probe.mjs"

# Regions of the template in its millimetres: x to the right, y to the front, z up.
EYES = ((-33.0, 60.0, -38.0), (33.0, 60.0, -38.0))
EYE_RADIUS = 12.0
FACE, FIRST_EYE, SECOND_EYE = 1, 2, 3
CODE_BITS = 5

# Mutual information (nats) between the scan and the four intensity classes.
# Whole head: 23 real T1w, T2w and PD heads gave 0.13 to 0.34, and the upper 45 % of 14
# of them 0.17 to 0.39. Turned or mirrored in 84 runs, they gave at most 0.10.
MIN_HEAD_ALIGNMENT = 0.115
# Block around the eyes: 0.28 to 0.51. With only the slices of the eyes turned, 11 of 12
# heads gave at most 0.24.
MIN_FACE_ALIGNMENT = 0.25
# mindgrab8 kept at most 0.12 of an eye and 0.06 of the tissue of the face.
MAX_EYE_LEFT = 0.25
MAX_FACE_LEFT = 0.1


def template_code(values: np.ndarray, origin, kept: np.ndarray) -> np.ndarray:
    """Code of each template voxel: intensity class, region and what is kept.

    Bits 0 and 1 are the class in Gray code, so that neighbouring classes differ in one
    bit, bits 2 and 3 the region, and bit 4 is set where the face mask keeps the voxel.
    """
    x, y, z = np.ogrid[tuple(slice(size) for size in values.shape)]
    x, y, z = x + origin[0], y + origin[1], z + origin[2]
    region = np.where((abs(x) < 62) & (y > 25) & (z > -58) & (z < 5), FACE, 0)
    for number, (cx, cy, cz) in zip((FIRST_EYE, SECOND_EYE), EYES):
        eye = (x - cx) ** 2 + (y - cy) ** 2 + (z - cz) ** 2 < EYE_RADIUS**2
        region[eye] = number
    levels = np.percentile(values[values > 0.1 * values.max()], (25, 50, 75))
    classes = np.digitize(values, levels)
    return (classes ^ (classes >> 1)) | region << 2 | kept.astype(int) << 4


def alignment(scan: np.ndarray, classes: np.ndarray) -> float:
    """Mutual information between intensities and template classes, in nats."""
    if scan.size < 1000:
        return 0.0
    low, high = np.percentile(scan, (1, 99))
    bins = np.clip((scan - low) / max(high - low, 1e-6) * 32, 0, 31).astype(int)
    joint = np.bincount(bins * 4 + classes, minlength=128).reshape(32, 4) / scan.size
    expected = joint.sum(1, keepdims=True) * joint.sum(0, keepdims=True)
    seen = joint > 0
    return float(np.sum(joint[seen] * np.log(joint[seen] / expected[seen])))


def check_face(scan: np.ndarray, result: np.ndarray, code: np.ndarray) -> None:
    """Raise if it is not certain that ``result`` has no face.

    ``code`` is the ``template_code`` of each voxel of the scan. It is 0 where the scan
    has its lowest value, because that is also the value of removed voxels.
    """
    gray = code & 3
    classes = gray ^ (gray >> 1)
    region = code >> 2 & 3
    kept = code >> 4 > 0
    inside = scan > scan.min()
    left = inside & (result == scan)
    tissue = scan > 0.1 * np.percentile(scan, 99)

    def part_left(where: np.ndarray) -> float:
        return np.count_nonzero(left & where) / max(np.count_nonzero(where), 1)

    head = alignment(scan[kept & inside].astype(np.float32), classes[kept & inside])
    block = inside & (region > 0)
    face = alignment(scan[block].astype(np.float32), classes[block])
    eyes = [inside & (region == number) for number in (FIRST_EYE, SECOND_EYE)]
    eyes_left = [part_left(eye) for eye in eyes]
    face_left = part_left(tissue & (region > 0) & ~kept)
    summary = (
        f"template alignment {head:.3f} in the head (at least {MIN_HEAD_ALIGNMENT}) "
        f"and {face:.3f} around the eyes (at least {MIN_FACE_ALIGNMENT}); left of the "
        f"eyes {eyes_left[0]:.0%} and {eyes_left[1]:.0%} (at most {MAX_EYE_LEFT:.0%}), "
        f"of the face {face_left:.0%} (at most {MAX_FACE_LEFT:.0%})"
    )
    openrecon_webapp.logging.info("Face check: %s", summary)
    if head < MIN_HEAD_ALIGNMENT:
        raise ValueError(f"Not defaced: the template does not fit this scan: {summary}")
    # A scan of the upper head has no eyes that could be left.
    if any(eye.any() for eye in eyes) and face < MIN_FACE_ALIGNMENT:
        raise ValueError(f"Not defaced: the template does not fit the face: {summary}")
    if max(eyes_left) > MAX_EYE_LEFT or face_left > MAX_FACE_LEFT:
        raise ValueError(f"Not defaced: a part of the face is left: {summary}")


def parallel_probes(voxels: int) -> int:
    """How many probes fit into 4 GB; one takes 0.35 GB and 24 bytes per voxel."""
    return max(1, min(CODE_BITS, int(4e9 / (0.35e9 + 24 * voxels))))


def scan_code(scan: np.ndarray, image: str, run_dir: Path) -> np.ndarray:
    """Bring the ``template_code`` to the scan with the registration of ``-deface``."""
    directory = run_dir / "check"
    directory.mkdir(mode=0o700)

    def run_probe(*arguments: Path | str) -> None:
        openrecon_webapp.run_webapp_cli(
            INSTALL_DIR / "runtime/node",
            [str(argument) for argument in (PROBE_SCRIPT, *arguments)],
            run_dir=run_dir,
            timeout_seconds=600,
            threads=1,
            app_label="deface check",
        )

    run_probe(directory / "face.nii")
    template = nib.load(TEMPLATE)
    code = template_code(
        np.asarray(template.dataobj, dtype=np.float32),
        template.affine[:3, 3],
        np.asarray(nib.load(directory / "face.nii").dataobj) > 0,
    )

    def bit_in_scan(bit: int) -> np.ndarray:
        mask = nib.Nifti1Image(
            (code >> bit & 1).astype(np.uint8), template.affine, template.header
        )
        mask.set_data_dtype(np.uint8)
        nib.save(mask, directory / f"mask{bit}.nii")
        output = directory / f"masked{bit}.nii"
        run_probe(output, image, TEMPLATE, directory / f"mask{bit}.nii")
        masked = np.asarray(nib.load(output).dataobj)
        output.unlink()
        return ((masked == scan) & (scan > scan.min())).astype(np.uint8) << bit

    with ThreadPoolExecutor(parallel_probes(scan.size)) as pool:
        return sum(pool.map(bit_in_scan, range(CODE_BITS)))


def check_output(inputs, artifacts, options, run_dir) -> None:
    """Check the defaced image of the command line, see the module description."""
    scan, result = (
        np.asarray(nib.load(str(files["image"])).dataobj)
        for files in (inputs, artifacts)
    )
    check_face(scan, result, scan_code(scan, str(inputs["image"]), Path(run_dir)))


def process(connection, config, metadata):
    return openrecon_webapp.process_profile(
        connection,
        config,
        metadata,
        PROFILE_PATH,
        adapter_file=__file__,
        check_output=check_output,
    )
