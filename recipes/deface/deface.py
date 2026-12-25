#!/usr/bin/env python3
"""OpenRecon image adapter entrypoint for Deface (neurodesk/webapps CLI).

The command line also ends without an error when the template lands on the wrong part
of the head, and then the face is left. So every result is checked before it is sent:

* ``-deface`` has no report of its registration, but takes any mask and always finds the
  same registration. Masks cut from the template at three intensities show where the
  template landed. Its tissues must explain the intensities of the scan.
* The result must not keep what the face mask of the template removes.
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

# Mutual information (nats) between the scan and the four tissue classes of the template.
# 23 real T1w, T2w and PD heads gave 0.13 to 0.34, and the upper 45 % of 14 of them
# 0.17 to 0.39. Turned or mirrored in 84 runs, they gave at most 0.10.
MIN_ALIGNMENT = 0.115
# mindgrab8 kept 0.01 to 0.06 of the tissue that the face mask removes.
MAX_FACE_LEFT = 0.1


def write_probes(directory: Path) -> list[Path]:
    """Masks of the template above three intensities, which split it into four classes."""
    template = nib.load(TEMPLATE)
    values = np.asarray(template.dataobj, dtype=np.float32)
    paths = []
    for level in np.percentile(values[values > 0.1 * values.max()], (25, 50, 75)):
        mask = nib.Nifti1Image(
            (values > level).astype(np.uint8), template.affine, template.header
        )
        mask.set_data_dtype(np.uint8)
        paths.append(directory / f"probe{len(paths)}.nii")
        nib.save(mask, paths[-1])
    return paths


def alignment(scan: np.ndarray, classes: np.ndarray) -> float:
    """Mutual information between intensities and template classes, in nats."""
    low, high = np.percentile(scan, (1, 99))
    bins = np.clip((scan - low) / max(high - low, 1e-6) * 32, 0, 31).astype(int)
    joint = np.bincount(bins * 4 + classes, minlength=128).reshape(32, 4) / scan.size
    expected = joint.sum(1, keepdims=True) * joint.sum(0, keepdims=True)
    seen = joint > 0
    return float(np.sum(joint[seen] * np.log(joint[seen] / expected[seen])))


def check_face(scan, result, registered, probes) -> None:
    """Raise if it is not certain that ``result`` has no face.

    ``registered`` is the scan under the face mask of the template and ``probes`` are
    the scans under the masks of ``write_probes``.
    """
    kept = registered != 0
    if np.count_nonzero(kept) < 1000:
        raise ValueError("Not defaced: the template does not overlap the head")
    classes = sum((probe[kept] != 0).astype(int) for probe in probes)
    score = alignment(scan[kept].astype(np.float32), classes)
    tissue = scan > 0.1 * np.percentile(scan, 99)
    face = tissue & ~kept
    left = np.count_nonzero(result[face]) / max(np.count_nonzero(face), 1)
    openrecon_webapp.logging.info(
        "Face check: template alignment %.3f (at least %.3f), %.1f %% of the masked "
        "tissue left (at most %.0f %%)",
        score,
        MIN_ALIGNMENT,
        100 * left,
        100 * MAX_FACE_LEFT,
    )
    if score < MIN_ALIGNMENT:
        raise ValueError(
            f"Not defaced: the template does not fit this scan (alignment {score:.3f}, "
            f"at least {MIN_ALIGNMENT} is needed), so the face may be left"
        )
    if not face.any():
        raise ValueError("Not defaced: the face mask lies outside the head")
    if left > MAX_FACE_LEFT:
        raise ValueError(
            f"Not defaced: {left:.0%} of the tissue under the face mask is left"
        )


def check_output(inputs, artifacts, options, run_dir) -> None:
    """Check the defaced image of the command line, see the module description."""
    directory = Path(run_dir) / "check"
    directory.mkdir(mode=0o700)
    masks = [None, *write_probes(directory)]

    def deface_with(index: int) -> np.ndarray:
        output = directory / f"masked{index}.nii"
        arguments = [str(PROBE_SCRIPT), str(inputs["image"]), str(TEMPLATE)]
        arguments += [str(output)] + ([str(masks[index])] if masks[index] else [])
        openrecon_webapp.run_webapp_cli(
            INSTALL_DIR / "runtime/node",
            arguments,
            run_dir=Path(run_dir),
            timeout_seconds=600,
            threads=1,
            app_label="deface check",
        )
        return np.asarray(nib.load(output).dataobj)

    with ThreadPoolExecutor(len(masks)) as pool:
        registered, *probes = pool.map(deface_with, range(len(masks)))
    scan, result = (
        np.asarray(nib.load(str(files["image"])).dataobj)
        for files in (inputs, artifacts)
    )
    check_face(scan, result, registered, probes)


def process(connection, config, metadata):
    return openrecon_webapp.process_profile(
        connection,
        config,
        metadata,
        PROFILE_PATH,
        adapter_file=__file__,
        check_output=check_output,
    )
