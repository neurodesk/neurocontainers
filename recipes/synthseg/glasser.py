"""Approximate native-volume Glasser parcels from the ICBM2009a atlas."""

import argparse
import logging
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

import nibabel as nib
import numpy as np
from scipy import ndimage

# FreeSurfer / SynthSeg 2.0 grey-matter and white-matter tissue label IDs used
# to construct a contrast-agnostic subject tissue volume matching ICBM2009a's
# 2*GM + 3*WM probability map.
SYNTHSEG_GM_LABELS = (
    3, 42, 8, 47, 10, 11, 12, 17, 18, 26, 49, 50, 51, 53, 54, 58,
)
SYNTHSEG_WM_LABELS = (
    2, 41, 7, 46, 16, 13, 52, 28, 60,
)
TISSUE_SMOOTH_SIGMA_MM = 1.0
MAX_FILL_MM = 5.0
MIN_MASK_DICE = 0.85
MIN_RAW_CORTEX_COVERAGE = 0.55


def _volume(path: str | Path) -> tuple[nib.Nifti1Image, np.ndarray]:
    image = nib.load(str(path))
    data = np.asarray(image.dataobj)
    if data.ndim != 3 or not np.isfinite(data).all():
        raise ValueError(f"Expected a finite 3D volume: {path}")
    if (
        not np.isfinite(image.affine).all()
        or abs(np.linalg.det(image.affine[:3, :3])) < 1e-8
    ):
        raise ValueError(f"Invalid physical geometry: {path}")
    return image, data


def _same_grid(first: nib.Nifti1Image, second: nib.Nifti1Image) -> bool:
    return first.shape == second.shape and np.allclose(
        first.affine, second.affine, atol=1e-5, rtol=0,
    )


def _labels(data: np.ndarray, maximum: int) -> None:
    if (
        np.any(data < 0) or np.any(data > maximum)
        or not np.allclose(data, np.rint(data), atol=1e-4, rtol=0)
    ):
        raise ValueError(f"Expected integral atlas labels in 0..{maximum}")
    if not np.any(data):
        raise ValueError("Atlas contains no foreground labels")


def _save_labels(data: np.ndarray, source: nib.Nifti1Image, output: str | Path) -> None:
    result = nib.Nifti1Image(data.astype(np.int16), source.affine, source.header.copy())
    result.set_data_dtype(np.int16)
    result.header.set_slope_inter(1, 0)
    result.set_qform(source.get_qform(), int(source.header['qform_code']))
    result.set_sform(source.get_sform(), int(source.header['sform_code']))
    nib.save(result, str(output))


def _save_float_volume(data: np.ndarray, source: nib.Nifti1Image, output: str | Path) -> None:
    result = nib.Nifti1Image(data.astype(np.float32), source.affine, source.header.copy())
    result.set_data_dtype(np.float32)
    result.header.set_slope_inter(1, 0)
    result.set_qform(source.get_qform(), int(source.header['qform_code']))
    result.set_sform(source.get_sform(), int(source.header['sform_code']))
    nib.save(result, str(output))


def hemisphere_cortex_masks(tissue: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Return boolean (left_cortex, right_cortex) masks from SynthSeg labels."""
    left = (tissue == 3) | ((tissue >= 1000) & (tissue <= 1035))
    right = (tissue == 42) | ((tissue >= 2000) & (tissue <= 2035))
    return left, right


def build_subject_tissue_map(
    tissue: np.ndarray,
    zooms: tuple[float, float, float] | np.ndarray,
    *,
    sigma_mm: float = TISSUE_SMOOTH_SIGMA_MM,
) -> np.ndarray:
    """Build a contrast-agnostic 2*GM + 3*WM volume from SynthSeg labels."""
    left_cortex, right_cortex = hemisphere_cortex_masks(tissue)
    gm_mask = left_cortex | right_cortex | np.isin(tissue, SYNTHSEG_GM_LABELS)
    wm_mask = np.isin(tissue, SYNTHSEG_WM_LABELS)
    volume = (2.0 * gm_mask + 3.0 * wm_mask).astype(np.float32)
    if sigma_mm > 0:
        sigmas = [float(sigma_mm) / max(float(z), 1e-3) for z in zooms[:3]]
        volume = ndimage.gaussian_filter(volume, sigma=sigmas).astype(np.float32)
    return volume


def complete_cortex(
    warped_labels: np.ndarray,
    tissue: np.ndarray,
    zooms: tuple[float, float, float] | np.ndarray,
    *,
    max_fill_mm: float | None = MAX_FILL_MM,
) -> tuple[np.ndarray, dict[str, float]]:
    """Clip warped Glasser labels to hemisphere-matched cortex and fill small gaps.

    Left cortical voxels receive only left parcel IDs (1..180) and right
    cortical voxels receive only right parcel IDs (181..360). Uncovered
    cortical voxels take the nearest same-hemisphere warped parcel within
    ``max_fill_mm`` physical millimetres (or unbounded if ``None``).
    """
    if warped_labels.shape != tissue.shape:
        raise ValueError("Warped atlas and segmentation shapes disagree")
    spacing = tuple(float(z) for z in zooms[:3])
    if any(not np.isfinite(z) or z <= 0 for z in spacing):
        raise ValueError(f"Invalid voxel spacing: {spacing}")

    left_cortex, right_cortex = hemisphere_cortex_masks(tissue)
    total_cortex = int(np.count_nonzero(left_cortex) + np.count_nonzero(right_cortex))
    if total_cortex == 0:
        raise ValueError("Segmentation contains no cortical foreground")

    warped_int = np.rint(warped_labels).astype(np.int16)
    out = np.zeros(warped_int.shape, dtype=np.int16)
    raw_hits = 0
    per_side_raw: dict[str, float] = {}
    fill_distances: list[np.ndarray] = []

    for side, cortex, low, high in (
        ("left", left_cortex, 1, 180),
        ("right", right_cortex, 181, 360),
    ):
        cortex_count = int(np.count_nonzero(cortex))
        if cortex_count == 0:
            per_side_raw[side] = 0.0
            continue
        source = (warped_int >= low) & (warped_int <= high)
        if not np.any(source):
            raise ValueError(f"Registered Glasser atlas has no {side}-hemisphere parcels")
        direct = cortex & source
        direct_count = int(np.count_nonzero(direct))
        raw_hits += direct_count
        per_side_raw[side] = direct_count / cortex_count

        distance, index = ndimage.distance_transform_edt(
            ~source, sampling=spacing, return_indices=True,
        )
        nearest = warped_int[tuple(index)]
        take = cortex if max_fill_mm is None else cortex & (distance <= float(max_fill_mm))
        out[take] = nearest[take]
        gap_mask = cortex & ~direct & take
        if np.any(gap_mask):
            fill_distances.append(distance[gap_mask])

    filled_hits = int(np.count_nonzero(out))
    filled_distances = (
        np.concatenate(fill_distances) if fill_distances else np.array([0.0], dtype=np.float64)
    )
    stats = {
        "raw_coverage": raw_hits / total_cortex,
        "left_raw_coverage": per_side_raw["left"],
        "right_raw_coverage": per_side_raw["right"],
        "filled_coverage": filled_hits / total_cortex,
        "fill_median_mm": float(np.median(filled_distances)),
        "fill_p95_mm": float(np.percentile(filled_distances, 95)),
    }
    return out, stats


def prepare(
    atlas: str | Path,
    names: str | Path,
    gm: str | Path,
    wm: str | Path,
    mask: str | Path,
    destination: str | Path,
) -> None:
    """Split shared IDs by physical RAS x and build ICBM2009a tissue reference."""
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)
    image, labels = _volume(atlas)
    gm_image, gm_data = _volume(gm)
    wm_image, wm_data = _volume(wm)
    brain, foreground = _volume(mask)
    _labels(labels, 180)
    if (
        not _same_grid(image, gm_image)
        or not _same_grid(image, wm_image)
        or not _same_grid(image, brain)
    ):
        raise ValueError("Atlas, ICBM2009a GM/WM maps and mask must share their physical grid")
    if not np.any(foreground):
        raise ValueError("Template brain mask is empty")
    coordinates = np.indices(labels.shape, dtype=np.float32)
    physical_x = sum(
        image.affine[0, axis] * coordinates[axis] for axis in range(3)
    ) + image.affine[0, 3]
    split = np.rint(labels).astype(np.int16)
    split[(labels > 0) & (physical_x > 0)] += 180
    _save_labels(split, image, destination / 'atlas.nii.gz')
    entries = [line.split() for line in Path(names).read_text().splitlines() if line.strip()]
    if (
        [int(entry[0]) for entry in entries] != list(range(1, 181))
        or any(not entry[1].startswith('L_') for entry in entries)
    ):
        raise ValueError("Expected the published 180 left parcel names")
    table = ['0 Background']
    table += [f'{index} {name}' for index, name in entries]
    table += [f'{int(index) + 180} R_{name[2:]}' for index, name in entries]
    (destination / 'labels.txt').write_text('\n'.join(table) + '\n')

    tissue_template = (
        (2.0 * gm_data.astype(np.float32) + 3.0 * wm_data.astype(np.float32))
        * (foreground > 0).astype(np.float32)
    )
    if not np.any(tissue_template > 0):
        raise ValueError("Template tissue map is empty")
    _save_float_volume(tissue_template, gm_image, destination / 'tissue.nii.gz')
    nib.save(brain, str(destination / 'mask.nii.gz'))


def register_glasser(
    scan: str | Path, segmentation: str | Path, output: str | Path,
    *, threads: int, assets_dir: str | Path = '/opt/glasser',
) -> None:
    """Write labels 0..360 on the exact source grid, or raise without an output.

    A child process isolates ITK's thread environment from the scanner server.
    """
    if not isinstance(threads, int) or threads < 1:
        raise ValueError("Registration threads must be a positive integer")
    environment = os.environ.copy()
    environment['ITK_GLOBAL_DEFAULT_NUMBER_OF_THREADS'] = str(threads)
    environment['OMP_NUM_THREADS'] = str(threads)
    environment['ANTS_RANDOM_SEED'] = '1729'
    subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), 'register', str(scan),
         str(segmentation), str(output), '--assets-dir', str(assets_dir)],
        env=environment, check=True,
    )


def _mask_dice(first: np.ndarray, second: np.ndarray) -> float:
    a = first > 0
    b = second > 0
    denom = int(np.count_nonzero(a) + np.count_nonzero(b))
    if denom == 0:
        return 0.0
    return 2.0 * int(np.count_nonzero(a & b)) / denom


def _register(
    scan: str | Path,
    segmentation: str | Path,
    output: str | Path,
    assets_dir: str | Path,
    *,
    min_mask_dice: float = MIN_MASK_DICE,
    min_raw_coverage: float = MIN_RAW_CORTEX_COVERAGE,
    max_fill_mm: float | None = MAX_FILL_MM,
) -> None:
    import ants

    t_start = time.monotonic()
    ants.config.set_ants_deterministic(on=False, seed_value=1729)

    source, _intensity = _volume(scan)
    segmented, tissue = _volume(segmentation)
    if not _same_grid(source, segmented):
        raise ValueError("SynthSeg segmentation must share the exact scan grid")
    if np.any(tissue < 0) or not np.array_equal(tissue, np.rint(tissue)):
        raise ValueError("SynthSeg labels must be nonnegative integers")
    left_cortex, right_cortex = hemisphere_cortex_masks(tissue)
    cortex = left_cortex | right_cortex
    if not np.any(cortex):
        raise ValueError("Scan needs cortical foreground in SynthSeg segmentation")

    assets = Path(assets_dir)
    atlas_image, atlas_data = _volume(assets / 'atlas.nii.gz')
    tissue_image, tissue_template_data = _volume(assets / 'tissue.nii.gz')
    mask_image, mask_data = _volume(assets / 'mask.nii.gz')
    _labels(atlas_data, 360)
    if (
        not _same_grid(atlas_image, tissue_image)
        or not _same_grid(tissue_image, mask_image)
        or not np.any(mask_data)
        or not np.any(tissue_template_data > 0)
    ):
        raise ValueError("Packaged atlas, tissue template and brain mask geometry disagree")

    zooms = tuple(float(np.linalg.norm(source.affine[:3, axis])) for axis in range(3))
    subject_tissue = build_subject_tissue_map(tissue, zooms)
    if not np.any(subject_tissue > 0):
        raise ValueError("SynthSeg segmentation contains no GM/WM foreground")

    with tempfile.TemporaryDirectory(prefix='glasser-') as workspace:
        # ITK prefers qform while nibabel prefers sform. Use the authoritative
        # nibabel affine for working files and retain both original forms below.
        fixed_path = Path(workspace) / 'fixed_tissue.nii.gz'
        working = nib.Nifti1Image(subject_tissue, source.affine)
        working.set_qform(source.affine, 1)
        working.set_sform(source.affine, 1)
        nib.save(working, fixed_path)

        fixed = ants.image_read(str(fixed_path))
        moving = ants.image_read(str(assets / 'tissue.nii.gz'))
        moving_mask = ants.image_read(str(assets / 'mask.nii.gz'))

        # Do not pass ANTs registration masks onto already-masked volumes:
        # restricting metric sampling to the mask overlap removes the boundary
        # penalty when the subject brain extends beyond the template.
        aff_schedule = dict(
            aff_metric='meansquares',
            aff_iterations=(100, 60, 20, 0),
            aff_shrink_factors=(8, 4, 2, 1),
            aff_smoothing_sigmas=(3, 2, 1, 0),
        )
        rigid = ants.registration(
            fixed=fixed, moving=moving,
            type_of_transform='Rigid',
            outprefix=str(Path(workspace) / 'rigid'),
            **aff_schedule,
        )
        affine = ants.registration(
            fixed=fixed, moving=moving,
            type_of_transform='Affine',
            initial_transform=rigid['fwdtransforms'],
            outprefix=str(Path(workspace) / 'affine'),
            **aff_schedule,
        )
        registration = ants.registration(
            fixed=fixed, moving=moving,
            type_of_transform='SyNOnly',
            initial_transform=affine['fwdtransforms'],
            syn_metric='mattes',
            reg_iterations=(40, 20, 0),
            outprefix=str(Path(workspace) / 'deformable'),
        )
        transforms = registration['fwdtransforms']

        warped_mask = ants.apply_transforms(
            fixed=fixed, moving=moving_mask,
            transformlist=transforms, interpolator='nearestNeighbor',
        ).numpy()
        mask_dice = _mask_dice(warped_mask, tissue > 0)

        warped = ants.apply_transforms(
            fixed=fixed, moving=ants.image_read(str(assets / 'atlas.nii.gz')),
            transformlist=transforms, interpolator='nearestNeighbor',
        )
        raw_labels = warped.numpy()
        if raw_labels.shape != source.shape:
            raise ValueError("Registered atlas does not match source dimensions")
        _labels(raw_labels, 360)
        if not set(np.unique(raw_labels)).issubset(set(np.unique(atlas_data)) | {0}):
            raise ValueError("Registration introduced unknown parcel IDs")

        labels, stats = complete_cortex(
            raw_labels, tissue, zooms, max_fill_mm=max_fill_mm,
        )
        parcels = int(len(np.unique(labels)) - (1 if np.any(labels == 0) else 0))
        elapsed = time.monotonic() - t_start
        qc_summary = (
            f"Glasser registration QC: mask_dice={mask_dice:.3f} "
            f"raw_coverage={stats['raw_coverage']:.3f} "
            f"(L={stats['left_raw_coverage']:.3f}, R={stats['right_raw_coverage']:.3f}) "
            f"filled_coverage={stats['filled_coverage']:.3f} "
            f"fill_p95_mm={stats['fill_p95_mm']:.2f} "
            f"parcels={parcels}/360 elapsed_s={elapsed:.1f}"
        )
        logging.info(qc_summary)
        print(qc_summary, flush=True)

        if mask_dice < float(min_mask_dice):
            raise ValueError(
                f"Glasser registration failed brain mask QC: dice={mask_dice:.3f} < {min_mask_dice:.2f}"
            )
        if stats["raw_coverage"] < float(min_raw_coverage):
            raise ValueError(
                f"Glasser registration failed cortical coverage QC: "
                f"raw_coverage={stats['raw_coverage']:.3f} < {min_raw_coverage:.2f}"
            )
        _labels(labels, 360)

        staged = Path(workspace) / 'labels.nii.gz'
        _save_labels(labels, source, staged)
        check, _ = _volume(staged)
        if not _same_grid(source, check):
            raise ValueError("Saved atlas geometry differs from the scan")
        Path(output).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(staged, output)


def _main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    preparation = commands.add_parser('prepare')
    for name in ('atlas', 'names', 'gm', 'wm', 'mask', 'destination'):
        preparation.add_argument(name)
    registration = commands.add_parser('register')
    for name in ('scan', 'segmentation', 'output'):
        registration.add_argument(name)
    registration.add_argument('--assets-dir', default='/opt/glasser')
    args = parser.parse_args()
    if args.command == 'prepare':
        prepare(args.atlas, args.names, args.gm, args.wm, args.mask, args.destination)
    else:
        _register(args.scan, args.segmentation, args.output, args.assets_dir)


if __name__ == '__main__':
    _main()
