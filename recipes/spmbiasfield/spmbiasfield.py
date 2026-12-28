"""OpenRecon image-to-image SPM bias field correction (SPM unified segmentation).

Receives reconstructed magnitude images, stacks every source volume, runs the
compiled SPM standalone (MATLAB Runtime, no MATLAB licence needed) and returns
the bias field corrected volume, optionally the original images and the SPM
tissue probability maps c1-c5 (scaled 0-1000), each in the source geometry.
"""
import argparse
import logging
import os
import shutil
import subprocess
import tempfile
import time
import traceback

import ismrmrd
import nibabel as nib
import numpy as np

import constants
import openreconi2iexample as shared
from openrecon_metadata import new_uid

SPM_COMMAND = os.environ.get("SPMBIASFIELD_SPM", "/opt/spm/run_spm26.sh")
MCR_ROOT = os.environ.get("SPMBIASFIELD_MCR", "/opt/spmbiasfield-runtime")
BICO_SERIES_INDEX = 200
TISSUE_SERIES_INDEX_START = 201
GROUP_SERIES_STRIDE = 10
TISSUES = (
    ("C1_GM", "grey matter"),
    ("C2_WM", "white matter"),
    ("C3_CSF", "cerebrospinal fluid"),
    ("C4_BONE", "bone"),
    ("C5_SOFT", "soft tissue"),
)
PROBABILITY_SCALE = 1000
DEFAULT_BIASREG = 0.001
DEFAULT_BIASFWHM = 60.0

# Same unified segmentation settings as the bias field batch the protocol was tuned
# with (Bias_field_script_job.m); tissue settings are the SPM defaults.
JOB_TEMPLATE = """\
spm('defaults', 'FMRI');
spm_jobman('initcfg');
matlabbatch{{1}}.spm.spatial.preproc.channel.vols = {{'{nii},1'}};
matlabbatch{{1}}.spm.spatial.preproc.channel.biasreg = {biasreg:g};
matlabbatch{{1}}.spm.spatial.preproc.channel.biasfwhm = {biasfwhm:g};
matlabbatch{{1}}.spm.spatial.preproc.channel.write = [0 1];
tpm = fullfile(spm('Dir'), 'tpm', 'TPM.nii');
ngaus = [1 1 2 3 4 2];
for k = 1:6
    matlabbatch{{1}}.spm.spatial.preproc.tissue(k).tpm = {{sprintf('%s,%d', tpm, k)}};
    matlabbatch{{1}}.spm.spatial.preproc.tissue(k).ngaus = ngaus(k);
    matlabbatch{{1}}.spm.spatial.preproc.tissue(k).native = [{native} * (k <= 5), 0];
    matlabbatch{{1}}.spm.spatial.preproc.tissue(k).warped = [0 0];
end
matlabbatch{{1}}.spm.spatial.preproc.warp.mrf = 1;
matlabbatch{{1}}.spm.spatial.preproc.warp.cleanup = 0;
matlabbatch{{1}}.spm.spatial.preproc.warp.reg = [0 0.001 0.5 0.05 0.2];
matlabbatch{{1}}.spm.spatial.preproc.warp.affreg = 'mni';
matlabbatch{{1}}.spm.spatial.preproc.warp.fwhm = 0;
matlabbatch{{1}}.spm.spatial.preproc.warp.samp = 3;
matlabbatch{{1}}.spm.spatial.preproc.warp.write = [0 0];
spm_jobman('run', matlabbatch);
"""


def run_spm(nii, biasreg=DEFAULT_BIASREG, biasfwhm=DEFAULT_BIASFWHM, tissues=False):
    """Run SPM unified segmentation on a NIfTI file; returns the output file paths."""
    nii = os.path.abspath(nii)
    folder, name = os.path.split(nii)
    job = os.path.join(folder, "spmbiasfield_job.m")
    with open(job, "w") as handle:
        handle.write(JOB_TEMPLATE.format(nii=nii, biasreg=biasreg, biasfwhm=biasfwhm, native=int(tissues)))
    start = time.monotonic()
    result = subprocess.run(
        [SPM_COMMAND, MCR_ROOT, "script", job],
        cwd=folder, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    logging.info("SPM finished in %.0f s with exit code %d", time.monotonic() - start, result.returncode)
    outputs = {"bico": os.path.join(folder, "m" + name)}
    if tissues:
        outputs.update({f"c{k}": os.path.join(folder, f"c{k}{name}") for k in range(1, 6)})
    missing = [path for path in outputs.values() if not os.path.exists(path)]
    if result.returncode != 0 or missing:
        raise RuntimeError(f"SPM failed (exit code {result.returncode}, missing {missing}):\n{result.stdout[-4000:]}")
    return outputs


def _validate_bias_parameters(biasreg: float, biasfwhm: float) -> None:
    if not np.isfinite(biasreg) or biasreg < 0 or not np.isfinite(biasfwhm) or biasfwhm <= 0:
        raise ValueError("biasreg must be finite and >= 0 and biasfwhm must be finite and > 0")


def _settings(config):
    biasreg = float(shared._config_value_any(config, ("biasreg",), DEFAULT_BIASREG))
    biasfwhm = float(shared._config_value_any(config, ("biasfwhm",), DEFAULT_BIASFWHM))
    _validate_bias_parameters(biasreg, biasfwhm)
    return {
        "sendoriginal": shared._config_bool(config, "sendoriginal", default=True),
        "sendsegmentation": shared._config_bool(config, "sendsegmentation", default=False),
        "biasreg": biasreg,
        "biasfwhm": biasfwhm,
    }


def source_volume(images):
    """Stack 2D MRD images to (read, phase, slice) voxels with a NIfTI (RAS) affine."""
    for image in images:
        header = image.getHead()
        data = np.asarray(image.data)
        if np.iscomplexobj(data) or data.shape[:2] != (1, 1) or int(header.matrix_size[2]) != 1:
            raise ValueError("SPM bias field correction needs single-channel 2D magnitude images")
    items, axis = shared._ordered_source_geometry_items(
        [(image, np.asarray(image.data)[0, 0]) for image in images], "spmbiasfield"
    )
    first = items[0][0].getHead()
    for image, _ in items:
        header = image.getHead()
        for field in ("matrix_size", "field_of_view", "read_dir", "phase_dir"):
            if not np.allclose(getattr(header, field), getattr(first, field), atol=1e-4):
                raise ValueError(f"source slices have inconsistent {field}")
    nx, ny = int(first.matrix_size[0]), int(first.matrix_size[1])
    read = np.asarray(first.read_dir, dtype=float)
    phase = np.asarray(first.phase_dir, dtype=float)
    spacing = np.asarray(first.field_of_view, dtype=float)[:2] / [nx, ny]
    positions = np.array([image.getHead().position for image, _ in items], dtype=float)
    dz = float(np.median(np.diff(positions @ axis))) if len(items) > 1 else float(first.field_of_view[2])
    if len(items) > 1 and not np.allclose(positions, positions[0] + np.outer(np.arange(len(items)), axis * dz), atol=0.01):
        raise ValueError("source slices must form a regular volume without gaps or in-plane shifts")
    meta = shared._meta_from_image(items[0][0])
    convention = (shared._meta_text(meta, "OpenReconPositionConvention") or "center").lower()
    origin = positions[0]
    if convention == "center":
        origin = origin - read * spacing[0] * (nx - 1) / 2 - phase * spacing[1] * (ny - 1) / 2
    elif convention != "first_voxel":
        raise ValueError(f"unsupported OpenReconPositionConvention {convention!r}")
    affine = np.eye(4)
    affine[:3, 0] = read * spacing[0]
    affine[:3, 1] = phase * spacing[1]
    affine[:3, 2] = axis * dz
    affine[:3, 3] = origin
    affine[:2, :] *= -1  # DICOM LPS -> NIfTI RAS
    voxels = np.stack([plane.T for _, plane in items], axis=2).astype(np.float32)
    return [image for image, _ in items], voxels, affine


def _derived_images(sources, volume, series_index, suffix, history, window):
    identity = shared._build_output_series_identity(sources[0], series_index, suffix, "spmbiasfield")
    identity["series_uid"] = new_uid()
    partition_count = shared._source_partition_count_hint(sources)
    outputs = []
    for index, source in enumerate(sources):
        output = ismrmrd.Image.from_array(volume[:, :, index].T.copy(), transpose=False)
        header = source.getHead()
        header.data_type = output.data_type
        output.setHead(header)
        shared._stamp_output_image(
            output, source, series_index, index, identity["series_name"], "Image", suffix, history,
            {"Keep_image_geometry": 1, "WindowCenter": str(window[0]), "WindowWidth": str(window[1])},
            series_identity=identity,
        )
        if partition_count and partition_count > 1:
            # The generic 2D output stamp uses partition zero. In a 3D stack
            # the sorted slice number is also the scanner partition number.
            partition = shared._expected_partition_storage_index(index, partition_count)
            fields = shared._output_position_storage_fields(index)
            fields.update(Actual3DImagePartNumber=partition, AnatomicalPartitionNo=partition)
            meta = shared._meta_from_image(output)
            for key, value in fields.items():
                shared._set_meta_scalar(meta, key, value)
            minihead = shared._image_minihead(output)
            if minihead:
                patched, _ = shared._patch_minihead_storage_fields(minihead, fields)
                meta["IceMiniHead"] = shared._encode_ice_minihead(patched)
            output.attribute_string = meta.serialize()
        outputs.append(output)
    return outputs


def correct_group(sources, settings, series_offset):
    sources, voxels, affine = source_volume(sources)
    reference = np.asarray(sources[0].data)
    with tempfile.TemporaryDirectory(prefix="spmbiasfield_") as work:
        nii = os.path.join(work, "uncorr.nii")
        nib.save(nib.Nifti1Image(voxels, affine), nii)
        logging.info("Running SPM on %s volume (%d images)", voxels.shape, len(sources))
        files = run_spm(nii, settings["biasreg"], settings["biasfwhm"], settings["sendsegmentation"])
        loaded = {key: np.asarray(nib.load(path).get_fdata(dtype=np.float32)) for key, path in files.items()}
    bico = shared._cast_like(np.nan_to_num(loaded["bico"]), reference)
    low, high = np.percentile(bico[bico > 0], [1, 99.5]) if np.any(bico > 0) else (0, 1)
    outputs = _derived_images(
        sources, bico, BICO_SERIES_INDEX + series_offset, "SPM_BICO", ["SPM", "BIAS_FIELD_CORRECTED"],
        ((low + high) / 2, max(high - low, 1)),
    )
    if settings["sendsegmentation"]:
        for k, (suffix, _name) in enumerate(TISSUES, start=1):
            probability = np.rint(np.clip(np.nan_to_num(loaded[f"c{k}"]), 0, 1) * PROBABILITY_SCALE).astype(np.uint16)
            outputs += _derived_images(
                sources, probability, TISSUE_SERIES_INDEX_START + k - 1 + series_offset, "SPM_" + suffix,
                ["SPM", "TISSUE_PROBABILITY"], (PROBABILITY_SCALE / 2, PROBABILITY_SCALE),
            )
    return outputs


def source_groups(images: list[ismrmrd.Image]) -> list[list[ismrmrd.Image]]:
    """Keep series and volume counters distinct even without DICOM UIDs."""
    groups = {}
    for image in images:
        key = (image.image_series_index, image.image_type, shared._source_volume_group_key(image))
        groups.setdefault(key, []).append(image)
    return list(groups.values())


def send_originals(connection, groups: list[list[ismrmrd.Image]]) -> None:
    # Reserve 200+10*n through 205+10*n for the corrected volume and maps.
    # The first original is 100. Subsequent originals use the free slot 206+10*n.
    for i, group in enumerate(groups):
        series = 100 if i == 0 else TISSUE_SERIES_INDEX_START + len(TISSUES) + (i - 1) * GROUP_SERIES_STRIDE
        identity = shared._build_output_series_identity(group[0], series, "original", "spmbiasfield")
        identity["series_uid"] = new_uid()
        # Validate each volume as a single original series. The helper uses
        # the series number to distinguish originals from derived images.
        shared._validate_original_source_geometry(group)
        originals = []
        for index, source in enumerate(group):
            output = ismrmrd.Image.from_array(source.data.copy(), transpose=False)
            output.setHead(source.getHead())
            shared._stamp_original_image(
                output, source, shared.ORIGINAL_SERIES_INDEX, index,
                identity["series_name"], series_identity=identity,
            )
            meta = shared._meta_from_image(output)
            meta["SeriesDescription"] = identity["series_name"]
            output.attribute_string = meta.serialize()
            originals.append(output)
        shared._validate_output_images(originals, group)
        # The identity already includes the final number. Assign it on the
        # outgoing stream so subsequent volumes have distinct MRD series.
        for output in originals:
            output.image_series_index = series
        connection.send_image(originals)


def process(connection, config, metadata):
    logging.info("spmbiasfield config: %s", config)
    try:
        images = []
        for item in connection:
            if item is None:
                break
            if isinstance(item, ismrmrd.Image):
                images.append(item)
        groups = source_groups(images)
        magnitude = [group for group in groups if group[0].image_type in (ismrmrd.IMTYPE_MAGNITUDE, 0)]
        if not magnitude:
            raise ValueError("no magnitude images received")
        settings = _settings(config)
        logging.info("spmbiasfield settings: %s", settings)
        # MRD image_series_index is an unsigned 16-bit field.
        if BICO_SERIES_INDEX + (len(groups) - 1) * GROUP_SERIES_STRIDE + len(TISSUES) > 65535:
            raise ValueError("too many source volumes for MRD series numbering")
        if settings["sendoriginal"]:
            send_originals(connection, groups)
        for group_index, group in enumerate(magnitude):
            outputs = correct_group(group, settings, GROUP_SERIES_STRIDE * group_index)
            shared._validate_output_images(outputs, group)
            logging.info("Sending %d SPM output image(s) for volume %d/%d", len(outputs), group_index + 1, len(magnitude))
            connection.send_image(outputs)
    except Exception:
        message = traceback.format_exc()
        logging.error(message)
        connection.send_logging(constants.MRD_LOGGING_ERROR, message)
    finally:
        connection.send_close()


def main():
    parser = argparse.ArgumentParser(description="SPM bias field correction of a NIfTI image (writes m* and c1-c5 files).")
    parser.add_argument("input", help="one 3D NIfTI volume")
    parser.add_argument("output_dir", help="folder for the SPM outputs (created if needed)")
    parser.add_argument("--tissues", action="store_true", help="also write tissue probability maps c1-c5")
    parser.add_argument("--biasreg", type=float, default=DEFAULT_BIASREG)
    parser.add_argument("--biasfwhm", type=float, default=DEFAULT_BIASFWHM)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        _validate_bias_parameters(args.biasreg, args.biasfwhm)
    except ValueError as exc:
        parser.error(str(exc))
    image = nib.load(args.input)
    if image.ndim != 3:
        parser.error(f"expected one 3D NIfTI volume, got shape {image.shape}. Split multi-volume inputs first.")
    os.makedirs(args.output_dir, exist_ok=True)
    name = os.path.basename(args.input).removesuffix(".gz").removesuffix(".nii") + ".nii"
    with tempfile.TemporaryDirectory(prefix="spmbiasfield_") as work:
        nii = os.path.join(work, "input.nii")
        nib.save(image, nii)
        for key, path in run_spm(nii, args.biasreg, args.biasfwhm, args.tissues).items():
            destination = os.path.join(args.output_dir, ("m" if key == "bico" else key) + name)
            shutil.move(path, destination)
            print(destination)


if __name__ == "__main__":
    main()
