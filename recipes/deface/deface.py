#!/usr/bin/env python3
"""OpenRecon image adapter entrypoint for Deface (neurodesk/webapps CLI).

The command line also ends without an error when the template lands on the wrong part
of the head, and then the face is left. So every result is checked before it is sent.

``niimath -deface`` does not report its registration, but it takes any mask and always
finds the same registration. A few masks therefore bring a code for each voxel of the
template to the scan: its intensity class and its region. Then

* the scan must reach below the eyes, because the registration of a scan that ends at the
  eyes can be wrong by some centimetres,
* the classes must explain the intensities of the scan, in the whole head and in the
  block around the eyes, and clearly better than those of a template that faces backwards,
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
# Columns under the centre of each eye, from 18 mm below it to the end of the template.
BELOW_EYES = 18.0
CODE_BITS = 8

# Mutual information (nats) between the scan and the four intensity classes, measured on 22
# real T1w, T2w and PD heads, whole or cut off, half of them with a background of 0.
# Whole head: scans that reach far enough below the eyes gave 0.13 to 0.37.
MIN_HEAD_ALIGNMENT = 0.115
# How much better the template fits than one that faces backwards: these scans gave at least
# 1.7. Turned heads that pass the limit above gave at most 1.3.
MIN_TURNED_RATIO = 1.5
# Block around the eyes: 0.30 to 0.54.
MIN_FACE_ALIGNMENT = 0.25
# mindgrab8 kept at most 0.12 of an eye and 0.06 of the tissue of the face.
MAX_EYE_LEFT = 0.25
MAX_FACE_LEFT = 0.1


def template_code(values: np.ndarray, origin, kept: np.ndarray) -> np.ndarray:
    """Code of each template voxel: intensity classes, region and what is kept.

    Bits 0 and 1 are the class in Gray code, so that neighbouring classes differ in one
    bit, bits 2 and 3 the region, and bit 4 is set where the face mask keeps the voxel.
    Bit 5 marks the columns below the eyes, which have the region of their eye. Bits 6 and
    7 are the class in a template that faces backwards.
    """
    x, y, z = np.ogrid[tuple(slice(size) for size in values.shape)]
    x, y, z = x + origin[0], y + origin[1], z + origin[2]
    region = np.where((abs(x) < 62) & (y > 25) & (z > -58) & (z < 5), FACE, 0)
    for number, (cx, cy, cz) in zip((FIRST_EYE, SECOND_EYE), EYES):
        eye = (x - cx) ** 2 + (y - cy) ** 2 + (z - cz) ** 2 < EYE_RADIUS**2
        region[eye] = number
    below = np.zeros_like(kept, dtype=bool)
    for number, (cx, cy, cz) in zip((FIRST_EYE, SECOND_EYE), EYES):
        column = (abs(x - cx) < 5) & (abs(y - cy) < 5) & (z < cz - BELOW_EYES)
        region[column] = number
        below |= column
    tissue = values > 0.1 * values.max()
    classes = np.digitize(values, np.percentile(values[tissue], (25, 50, 75)))
    gray = classes ^ (classes >> 1)
    # Turn the head around the middle of its tissue.
    rows = np.arange(values.shape[1])
    turned_rows = np.rint(2 * np.nonzero(tissue)[1].mean() - rows).astype(int)
    turned = np.zeros_like(gray)
    exists = (turned_rows >= 0) & (turned_rows < rows.size)
    turned[:, exists] = gray[:, turned_rows[exists]]
    return gray | region << 2 | kept.astype(int) << 4 | below << 5 | turned << 6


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

    ``code`` is the ``template_code`` of each voxel of the scan. The background counts for
    the alignment, also where the scanner has set it to 0.
    """
    gray, turned_gray = code & 3, code >> 6 & 3
    classes, turned = gray ^ (gray >> 1), turned_gray ^ (turned_gray >> 1)
    below = code >> 5 & 1 > 0
    region = np.where(below, 0, code >> 2 & 3)
    kept = code >> 4 & 1 > 0
    lowest = scan.min()
    # Removed voxels get the lowest value of the scan or 0, so these say nothing.
    inside = (scan > lowest) & (scan != 0)
    left = inside & (result == scan)
    tissue = inside & (scan - lowest > 0.1 * (np.percentile(scan, 99) - lowest))

    def part_left(where: np.ndarray) -> float:
        return np.count_nonzero(left & where) / max(np.count_nonzero(where), 1)

    head = alignment(scan[kept], classes[kept])
    ratio = head / max(alignment(scan[kept], turned[kept]), 1e-6)
    face = alignment(scan[region > 0], classes[region > 0])
    eyes_left = [part_left(inside & (region == n)) for n in (FIRST_EYE, SECOND_EYE)]
    in_view = all((below & (code >> 2 & 3 == n)).any() for n in (FIRST_EYE, SECOND_EYE))
    face_left = part_left(tissue & (region > 0) & ~kept)
    summary = (
        f"template alignment {head:.3f} in the head (at least {MIN_HEAD_ALIGNMENT}), "
        f"{ratio:.2f} times that of a turned one (at least {MIN_TURNED_RATIO}), "
        f"and {face:.3f} around the eyes (at least {MIN_FACE_ALIGNMENT}); left of the "
        f"eyes {eyes_left[0]:.0%} and {eyes_left[1]:.0%} (at most {MAX_EYE_LEFT:.0%}), "
        f"of the face {face_left:.0%} (at most {MAX_FACE_LEFT:.0%})"
    )
    openrecon_webapp.logging.info("Face check: %s", summary)
    if head < MIN_HEAD_ALIGNMENT or ratio < MIN_TURNED_RATIO:
        raise ValueError(f"Not defaced: the template does not fit this scan: {summary}")
    if not in_view:
        raise ValueError(
            "Not defaced: the scan has to reach at least 2 cm below both eyes, otherwise "
            f"the face cannot be found reliably: {summary}"
        )
    if face < MIN_FACE_ALIGNMENT:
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
    # Removed voxels get the lowest value. One voxel just below all others makes that value
    # unique, so that the code is also known in a background of 0. A larger step would
    # change the registration.
    marked = scan.astype(np.float32)
    marked.flat[0] = np.nextafter(marked.min(), np.float32(-np.inf))
    source = nib.load(image)
    marked_image = nib.Nifti1Image(marked, source.affine, source.header)
    marked_image.set_data_dtype(np.float32)
    nib.save(marked_image, directory / "scan.nii")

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
        run_probe(
            output, directory / "scan.nii", TEMPLATE, directory / f"mask{bit}.nii"
        )
        masked = np.asarray(nib.load(output).dataobj)
        output.unlink()
        return (masked == scan).astype(np.uint8) << bit

    with ThreadPoolExecutor(parallel_probes(scan.size)) as pool:
        return sum(pool.map(bit_in_scan, range(CODE_BITS)))


def check_output(inputs, artifacts, options, run_dir) -> None:
    """Check the defaced image of the command line, see the module description."""
    # niimath computes in 32 bit, so an image of 64 bit comes back rounded.
    scan, result = (
        np.asarray(nib.load(str(files["image"])).dataobj, dtype=np.float32)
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
