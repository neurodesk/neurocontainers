import importlib
import logging
from pathlib import Path
import sys
import types

import ismrmrd
import numpy as np
import pytest


RECIPE_DIR = Path(__file__).resolve().parent


class ReferenceHead:
    read_dir = (-1.0, 0.0, 0.0)
    phase_dir = (0.0, 1.0, 0.0)
    slice_dir = (0.0, 0.0, 1.0)
    position = (10.0, 20.0, 30.0)


class MeasurementInformation:
    protocolName = "dzne_ep3d"
    patientPosition = "HFS"


class MatrixSize:
    x = 2
    y = 3
    z = 2


class FieldOfViewMm:
    x = 20.0
    y = 30.0
    z = 40.0


class ReconSpace:
    matrixSize = MatrixSize()
    fieldOfView_mm = FieldOfViewMm()


class EncodedSpace:
    matrixSize = MatrixSize()
    fieldOfView_mm = FieldOfViewMm()


class Encoding:
    reconSpace = ReconSpace()
    encodedSpace = EncodedSpace()
    trajectory = "cartesian"


class Metadata:
    measurementInformation = MeasurementInformation()
    encoding = [Encoding()]


def _import_epirecon_with_runtime_stubs(monkeypatch):
    constants = types.ModuleType("constants")
    constants.MRD_LOGGING_INFO = 1
    constants.MRD_LOGGING_ERROR = 2
    mrdhelper = types.ModuleType("mrdhelper")

    def update_img_header_from_raw(image_header, reference_head):
        del reference_head
        return image_header

    def get_json_config_param(config, key, default=None, type=None):
        del type
        if isinstance(config, dict):
            return config.get(key, default)
        return default

    mrdhelper.update_img_header_from_raw = update_img_header_from_raw
    mrdhelper.get_json_config_param = get_json_config_param

    monkeypatch.syspath_prepend(str(RECIPE_DIR))
    monkeypatch.setitem(sys.modules, "constants", constants)
    monkeypatch.setitem(sys.modules, "mrdhelper", mrdhelper)
    monkeypatch.delitem(sys.modules, "epirecon", raising=False)
    return importlib.import_module("epirecon")


def test_build_output_images_emits_one_explicit_volume(monkeypatch):
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)
    volume = np.ones((2, 3, 4), dtype=np.float32)

    images = epirecon._build_output_images(
        volume,
        ReferenceHead(),
        Metadata(),
        output_fov_mm=(80.0, 80.0, 80.0),
    )

    assert len(images) == 1

    first = images[0]
    first_head = first.getHead()
    assert first.data.shape == (1, 2, 3, 4)
    assert first.data.dtype == np.uint16
    assert int(first.data.min()) == 0
    assert int(first.data.max()) == 0
    assert [int(value) for value in first_head.matrix_size] == [4, 3, 2]
    assert first_head.image_type == ismrmrd.IMTYPE_MAGNITUDE
    assert first_head.image_series_index == 1
    assert first.image_series_index == 1
    assert first_head.image_index == 1
    assert first_head.slice == 0
    assert [float(value) for value in first_head.position] == [10.0, 20.0, 30.0]
    assert [float(value) for value in first_head.field_of_view] == [80.0, 80.0, 80.0]
    # Canonicalized into the DICOM display frame: columns toward L, rows toward
    # P, slices toward H.
    assert [float(value) for value in first_head.read_dir] == [1.0, 0.0, 0.0]
    assert [float(value) for value in first_head.phase_dir] == [0.0, 1.0, 0.0]
    assert [float(value) for value in first_head.slice_dir] == [0.0, 0.0, 1.0]

    meta = ismrmrd.Meta.deserialize(first.attribute_string)
    assert meta["SeriesDescription"] == "dzne_ep3d_epirecon"
    assert meta["SequenceDescription"] == meta["SeriesDescription"]
    assert meta["ProtocolName"] == meta["SeriesDescription"]
    assert meta["SeriesNumberRangeNameUID"] == "dzne_ep3d_epirecon_1"
    assert meta["SeriesInstanceUID"].startswith("2.25.")
    assert meta["SOPInstanceUID"].startswith("2.25.")
    assert meta["ImageType"] == "DERIVED\\PRIMARY\\M\\epirecon"
    assert meta["DicomImageType"] == "DERIVED\\PRIMARY\\M\\epirecon"
    assert meta["ImageTypeValue4"] == "epirecon"
    assert meta["ImageProcessingHistory"] == ["PYTHON", "FFT", "CARTESIAN"]
    assert meta["ComplexImageComponent"] == "MAGNITUDE"
    assert meta["Keep_image_geometry"] == "1"
    assert meta["partition_count"] == "1"
    assert meta["slice_count"] == "2"
    assert meta["NumberOfSlices"] == "2"
    assert meta["ImagesInAcquisition"] == "2"
    assert meta["NumberInSeries"] == "1"
    assert meta["SliceNo"] == "0"
    assert meta["IsmrmrdSliceNo"] == "0"
    assert meta["AnatomicalSliceNo"] == "0"
    assert meta["ChronSliceNo"] == "0"
    assert meta["ProtocolSliceNumber"] == "0"
    assert meta["Actual3DImagePartNumber"] == "0"
    assert meta["Actual3DImaPartNumber"] == "0"
    assert meta["AnatomicalPartitionNo"] == "0"
    assert meta["epireconDisplayScale"] == "1"
    assert meta["epireconDisplayInputMin"] == "1"
    assert meta["epireconDisplayInputMax"] == "1"
    assert meta["epireconDisplayMin"] == "0"
    assert meta["epireconDisplayMax"] == "0"
    assert meta["epireconDisplayFormula"] == "value = display + 1"
    assert meta["ImageComment"] == (
        "Cartesian 3D EPI FFT reconstruction; scanner display uint16 0-4096; "
        "value = display + 1"
    )
    assert meta["ImageComments"] == meta["ImageComment"]
    assert meta["epireconOrientationFlipSlice"] == "0"

    assert meta["ImageRowDir"] == [
        "1.000000000000000000",
        "-0.000000000000000000",
        "-0.000000000000000000",
    ]
    assert meta["ImageColumnDir"] == [
        "0.000000000000000000",
        "1.000000000000000000",
        "0.000000000000000000",
    ]


def test_output_volume_data_preserves_slice_order(monkeypatch):
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)
    volume = np.broadcast_to(
        np.arange(4, dtype=np.float32)[:, np.newaxis, np.newaxis],
        (4, 2, 3),
    ).copy()

    images = epirecon._build_output_images(
        volume,
        ReferenceHead(),
        Metadata(),
        output_fov_mm=(80.0, 80.0, 80.0),
    )

    slice_values = [
        int(np.asarray(images[0].data)[0, index].mean())
        for index in range(4)
    ]

    # ReferenceHead's slice_dir already points toward the head, which is the
    # display frame's slice target, so stage 1 preserves the slice order. Stage
    # 2 then reverses it to compensate for how ICE stacks the frames.
    assert slice_values == [4096, 2731, 1365, 0]

    # The header still describes the acquisition. Reversing the vector too would
    # cancel the compensation, because ICE positions frames from that vector.
    assert [float(value) for value in images[0].getHead().slice_dir] == [0.0, 0.0, 1.0]


def test_emitted_vectors_are_a_signed_permutation_of_the_acquisition(monkeypatch):
    """The emitted geometry must be a rigid relabelling of the acquisition's.

    No direction vector may be invented, no voxel resampled, and the declared
    matrix size must describe the data. The one deliberate exception is the
    frame-stacking compensation, which reverses the frame order without its
    vector to compensate for ICE; that is a reordering too, so every assertion
    here still holds, and its effect on header-driven consumers is pinned by
    ``test_emitted_mrd_is_mirrored_for_a_consumer_that_ignores_the_flag``.
    """
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)
    volume = np.arange(1, 25, dtype=np.float32).reshape(2, 3, 4)
    display_volume, _ = epirecon._scale_volume_to_display_range(volume)
    acquisition_axes = [
        np.asarray(vector, dtype=float)
        for vector in (
            ReferenceHead.read_dir,
            ReferenceHead.phase_dir,
            ReferenceHead.slice_dir,
        )
    ]

    images = epirecon._build_output_images(
        volume,
        ReferenceHead(),
        Metadata(),
        output_fov_mm=(80.0, 80.0, 80.0),
    )
    head = images[0].getHead()
    data = np.asarray(images[0].data)[0]

    for emitted in (head.read_dir, head.phase_dir, head.slice_dir):
        emitted_vector = np.asarray([float(value) for value in emitted])
        assert any(
            np.allclose(emitted_vector, axis) or np.allclose(emitted_vector, -axis)
            for axis in acquisition_axes
        )

    # matrix_size is (columns, rows, slices) and must describe the data.
    assert [int(value) for value in head.matrix_size] == list(data.shape[::-1])
    assert data.shape[0] == int(
        ismrmrd.Meta.deserialize(images[0].attribute_string)["slice_count"]
    )

    # Only axis order changes: no resampling, no value loss.
    np.testing.assert_array_equal(
        np.sort(data, axis=None),
        np.sort(display_volume, axis=None),
    )


def test_flip_slice_reverses_the_partition_axis_before_canonicalization(monkeypatch):
    """``flip_slice`` is the only manual orientation escape hatch left.

    Cartesian k-space indices already map directly onto (slice, phase, read),
    so there is no per-sequence axis table to configure; the sole remaining
    ambiguity is whether the partition (slice) order needs reversing.
    """
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)

    class NoRotationHead:
        # Already in the display frame, so canonicalization is the identity
        # and the flip is directly observable.
        read_dir = (1.0, 0.0, 0.0)
        phase_dir = (0.0, 1.0, 0.0)
        slice_dir = (0.0, 0.0, 1.0)
        position = (0.0, 0.0, 0.0)

    volume = np.arange(24, dtype=np.float32).reshape(2, 3, 4)
    display_volume, _ = epirecon._scale_volume_to_display_range(volume)

    kept = epirecon._build_output_images(
        volume,
        NoRotationHead(),
        Metadata(),
        output_fov_mm=(80.0, 80.0, 80.0),
    )
    flipped = epirecon._build_output_images(
        volume,
        NoRotationHead(),
        Metadata(),
        output_fov_mm=(80.0, 80.0, 80.0),
        flip_slice=True,
    )

    # Canonicalization is the identity for this head, so the only difference
    # between the two is the frame-stacking compensation (always applied) and
    # the requested flip.
    np.testing.assert_array_equal(
        np.asarray(kept[0].data), display_volume[np.newaxis, ::-1, :, :]
    )
    np.testing.assert_array_equal(
        np.asarray(flipped[0].data), display_volume[np.newaxis, :, :, :]
    )

    meta_kept = ismrmrd.Meta.deserialize(kept[0].attribute_string)
    meta_flipped = ismrmrd.Meta.deserialize(flipped[0].attribute_string)
    assert meta_kept["epireconOrientationFlipSlice"] == "0"
    assert meta_flipped["epireconOrientationFlipSlice"] == "1"


def test_build_kspace_array_orders_partitions_lines_samples(monkeypatch):
    """The k-space array must place each readout at its own encode indices."""
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)

    class FakeIdx:
        def __init__(self, line, partition):
            self.kspace_encode_step_1 = line
            self.kspace_encode_step_2 = partition

    class FakeAcquisition:
        def __init__(self, data, line, partition, reverse=False):
            self.data = data
            self.idx = FakeIdx(line, partition)
            self._reverse = reverse

        def is_flag_set(self, flag):
            return self._reverse and flag == ismrmrd.ACQ_IS_REVERSE

    num_coils, num_partitions, num_lines, num_samples = 2, 2, 3, 4

    class Limits1:
        minimum = 0
        maximum = num_lines - 1

    class Limits2:
        minimum = 0
        maximum = num_partitions - 1

    class EncodingLimits:
        kspace_encoding_step_1 = Limits1()
        kspace_encoding_step_2 = Limits2()

    class FakeEncoding:
        encodingLimits = EncodingLimits()

    rng = np.random.default_rng(0)
    true_kspace = rng.normal(size=(num_coils, num_partitions, num_lines, num_samples)).astype(
        np.complex64
    )

    acquisitions = []
    for partition in range(num_partitions):
        for line in range(num_lines):
            readout = true_kspace[:, partition, line, :]
            # Every other readout is physically acquired back to front, as EPI
            # does, and marked with ACQ_IS_REVERSE.
            reverse = (line % 2) == 1
            stored = readout[:, ::-1] if reverse else readout
            acquisitions.append(FakeAcquisition(stored, line, partition, reverse=reverse))

    kspace = epirecon._build_kspace_array(acquisitions, FakeEncoding())
    np.testing.assert_array_equal(kspace, true_kspace)


def test_build_kspace_array_rejects_incomplete_sampling(monkeypatch):
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)

    class FakeIdx:
        def __init__(self, line, partition):
            self.kspace_encode_step_1 = line
            self.kspace_encode_step_2 = partition

    class FakeAcquisition:
        def __init__(self, data, line, partition):
            self.data = data
            self.idx = FakeIdx(line, partition)

        def is_flag_set(self, flag):
            del flag
            return False

    class Limits1:
        minimum = 0
        maximum = 1

    class Limits2:
        minimum = 0
        maximum = 0

    class EncodingLimits:
        kspace_encoding_step_1 = Limits1()
        kspace_encoding_step_2 = Limits2()

    class FakeEncoding:
        encodingLimits = EncodingLimits()

    # Only line 0 acquired; line 1 is missing.
    acquisitions = [FakeAcquisition(np.zeros((1, 4), dtype=np.complex64), 0, 0)]

    with pytest.raises(ValueError, match="not fully sampled"):
        epirecon._build_kspace_array(acquisitions, FakeEncoding())


def test_reconstruct_coil_images_recovers_a_point_source(monkeypatch):
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)

    partitions, lines, samples = 2, 6, 8
    target = (1, 3, 5)
    point_volume = np.zeros((partitions, lines, samples), dtype=np.complex64)
    point_volume[target] = 1.0

    # The exact inverse of reconstruct_coil_images's ifftshift -> ifftn ->
    # fftshift chain.
    axes = (0, 1, 2)
    kspace = np.fft.fftshift(
        np.fft.fftn(np.fft.ifftshift(point_volume, axes=axes), axes=axes), axes=axes
    )
    kspace = kspace[np.newaxis, ...].astype(np.complex64)

    coil_images = epirecon.reconstruct_coil_images(kspace)
    volume = epirecon.combine_coils_sos(coil_images)

    peak = np.unravel_index(np.argmax(volume), volume.shape)
    assert peak == target
    np.testing.assert_allclose(volume, np.abs(point_volume), atol=1e-5)


def test_crop_readout_oversampling_crops_the_centre(monkeypatch):
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)
    coil_images = np.arange(16, dtype=np.complex64).reshape(1, 1, 1, 16)

    cropped = epirecon.crop_readout_oversampling(coil_images, 8)
    assert cropped.shape[-1] == 8
    np.testing.assert_array_equal(cropped[0, 0, 0], np.arange(4, 12))

    # A non-positive or oversized target leaves the data untouched.
    np.testing.assert_array_equal(
        epirecon.crop_readout_oversampling(coil_images, 0), coil_images
    )
    np.testing.assert_array_equal(
        epirecon.crop_readout_oversampling(coil_images, 32), coil_images
    )


def test_combine_coils_sos_is_root_sum_of_squares(monkeypatch):
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)
    coil_images = np.array(
        [[[[3.0 + 4.0j]]], [[[0.0 + 0.0j]]]], dtype=np.complex64
    )
    combined = epirecon.combine_coils_sos(coil_images)
    np.testing.assert_allclose(combined, [[[5.0]]])


def test_resolve_recon_matrix_x_falls_back_to_fov_ratio(monkeypatch):
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)

    class MatrixSizeZero:
        x = 0

    class ReconFovMm:
        x = 22.0

    class EncodedFovMm:
        x = 44.0

    class ReconSpaceZero:
        matrixSize = MatrixSizeZero()
        fieldOfView_mm = ReconFovMm()

    class EncodedSpaceHalfFov:
        fieldOfView_mm = EncodedFovMm()

    class EncodingWithZeroMatrix:
        reconSpace = ReconSpaceZero()
        encodedSpace = EncodedSpaceHalfFov()

    # Oversampled by 2x (44mm encoded FOV, 22mm target), so half the samples
    # are real anatomy.
    assert epirecon._resolve_recon_matrix_x(EncodingWithZeroMatrix(), 128) == 64


def test_process_raw_reconstructs_streamed_cartesian_acquisitions(monkeypatch, tmp_path):
    """End-to-end: fake acquisitions in, a correctly reconstructed image out."""
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)

    monkeypatch.setattr(epirecon, "debugFolder", str(tmp_path))

    class FakeHead:
        read_dir = ReferenceHead.read_dir
        phase_dir = ReferenceHead.phase_dir
        slice_dir = ReferenceHead.slice_dir
        position = ReferenceHead.position
        patient_table_position = (0.0, 0.0, 0.0)

    class FakeIdx:
        def __init__(self, line, partition):
            self.kspace_encode_step_1 = line
            self.kspace_encode_step_2 = partition

    class FakeAcquisition:
        def __init__(self, data, line, partition):
            self.data = data
            self.idx = FakeIdx(line, partition)

        def is_flag_set(self, flag):
            del flag
            return False

        def getHead(self):
            return FakeHead()

    num_coils, num_partitions, num_lines, num_samples = 2, 2, 4, 8
    rng = np.random.default_rng(1)
    shape = (num_coils, num_partitions, num_lines, num_samples)
    coils = (rng.normal(size=shape) + 1j * rng.normal(size=shape)).astype(np.complex64)
    axes = (1, 2, 3)
    kspace_true = np.fft.fftshift(
        np.fft.fftn(np.fft.ifftshift(coils, axes=axes), axes=axes), axes=axes
    )

    acquisitions = [
        FakeAcquisition(kspace_true[:, partition, line, :], line, partition)
        for partition in range(num_partitions)
        for line in range(num_lines)
    ]

    class Limits1:
        minimum = 0
        maximum = num_lines - 1

    class Limits2:
        minimum = 0
        maximum = num_partitions - 1

    class EncodingLimits:
        kspace_encoding_step_1 = Limits1()
        kspace_encoding_step_2 = Limits2()

    class Space:
        class matrixSize:
            x = num_samples
            y = num_lines
            z = num_partitions

        class fieldOfView_mm:
            x = 220.0
            y = 210.0
            z = 100.0

    class FakeEncoding:
        encodingLimits = EncodingLimits()
        reconSpace = Space()
        encodedSpace = Space()
        trajectory = "cartesian"

    class FakeMetadata:
        encoding = [FakeEncoding()]
        measurementInformation = MeasurementInformation()

    class FakeConnection:
        def __init__(self):
            self.logs = []

        def send_logging(self, level, message):
            self.logs.append((level, message))

    images = epirecon.process_raw(
        acquisitions, FakeConnection(), {"orientationflipslice": False}, FakeMetadata()
    )

    assert len(images) == 1
    header = images[0].getHead()
    assert [int(value) for value in header.matrix_size] == [
        num_samples,
        num_lines,
        num_partitions,
    ]
    # Undo scanner scaling using only the metadata available to a consumer.
    # The negative read direction and ICE frame stacking reverse x and z.
    meta = ismrmrd.Meta.deserialize(images[0].attribute_string)
    scale = float(meta["epireconDisplayScale"])
    offset = float(meta["epireconDisplayInputMin"])
    pixels = images[0].data[0].astype(float)
    assert (pixels.min(), pixels.max()) == (0, 4096)
    expected = np.hypot(np.abs(coils[0]), np.abs(coils[1]))
    np.testing.assert_allclose(
        pixels / scale + offset,
        expected[::-1, :, ::-1],
        atol=0.5 / scale,
        rtol=1e-5,  # Printed metadata has six significant digits.
    )


def _import_mrd2nifti():
    spec = importlib.util.spec_from_file_location(
        "mrd2nifti", RECIPE_DIR / "mrd2nifti.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_mrd2nifti_transposes_cubic_volumes_to_read_phase_slice():
    """A cubic matrix must not skip the (z, y, x) -> (x, y, z) transpose.

    MRD image data is always (channels, z, y, x). When the matrix is cubic a
    shape-based check matches both the header order and its reverse, so an
    untransposed volume passes silently and the affine then maps read_dir onto
    the slice axis.
    """
    mrd2nifti = _import_mrd2nifti()

    for shape in ((2, 3, 4), (4, 4, 4)):
        volume_zyx = np.arange(np.prod(shape), dtype=np.uint16).reshape(shape)
        image = ismrmrd.Image.from_array(volume_zyx, transpose=False)

        canonical = mrd2nifti._to_canonical_volume(image, "magnitude")

        np.testing.assert_array_equal(canonical, volume_zyx.transpose(2, 1, 0))
        assert canonical.shape == tuple(
            int(value) for value in image.getHead().matrix_size
        )


def test_output_is_canonicalized_to_the_dicom_display_frame(monkeypatch):
    """The emitted volume must land in the native reconstruction's display view.

    The scanner disables NormOrientation, so nothing downstream rotates our
    images into the DICOM standard view that the native reconstruction uses.
    """
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)

    # A single bright voxel at the first slice, first row, first column of the
    # acquisition frame, so the applied transform is directly observable.
    volume = np.zeros((8, 8, 8), dtype=np.float32)
    volume[0, 0, 0] = 1.0

    images = epirecon._build_output_images(
        volume,
        ReferenceHead(),
        Metadata(),
        output_fov_mm=(220.0, 220.0, 220.0),
    )
    head = images[0].getHead()
    data = np.asarray(images[0].data)[0]

    # ReferenceHead's read_dir points toward R, so only the column axis is
    # reversed; phase_dir already points toward P and slice_dir toward H.
    assert epirecon._direction_label(head.read_dir) == "R->L"
    assert epirecon._direction_label(head.phase_dir) == "A->P"
    assert epirecon._direction_label(head.slice_dir) == "F->H"

    # The pixels move with the metadata: canonicalization puts the marker voxel
    # in the last column and leaves its row alone, then the frame-stacking
    # compensation reverses the frames and moves it to the last slice.
    marker = tuple(int(value) for value in np.argwhere(data == data.max())[0])
    assert marker == (7, 0, 7)

    # The emitted frame must be right-handed under the DICOM rule, like the
    # native reconstruction. The incoming acquisition frame is a separate
    # matter: it is DICOM-left-handed by the Siemens PRS convention, which is
    # expected rather than a defect.
    handedness = float(
        np.dot(np.cross(head.read_dir, head.phase_dir), head.slice_dir)
    )
    assert handedness > 0.0


def test_display_frame_canonicalization_handles_an_oblique_acquisition(monkeypatch):
    """The transform derives the globally best mapping for an oblique scan."""
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)

    class ObliqueHead:
        # A valid orthonormal rotation where greedy target-by-target matching
        # picks the wrong assignment. Axes are deliberately far from cardinal.
        slice_dir = (-0.74455325, 0.66169736, 0.08830099)
        phase_dir = (-0.41733090, -0.35813228, -0.83521027)
        read_dir = (-0.52103300, -0.65870924, 0.54279531)
        position = (0.0, 0.0, 0.0)

    volume = np.zeros((2, 3, 4), dtype=np.float32)
    volume[0, 0, 0] = 1.0

    images = epirecon._build_output_images(
        volume,
        ObliqueHead(),
        Metadata(),
        output_fov_mm=(220.0, 220.0, 220.0),
    )
    head = images[0].getHead()
    data = np.asarray(images[0].data)[0]

    assert epirecon._direction_label(head.read_dir) == "R->L"
    assert epirecon._direction_label(head.phase_dir) == "A->P"
    assert epirecon._direction_label(head.slice_dir) == "F->H"
    assert data.shape == (3, 4, 2)
    marker = tuple(int(value) for value in np.argwhere(data == data.max())[0])
    assert marker == (0, 3, 1)

    handedness = float(
        np.dot(np.cross(head.read_dir, head.phase_dir), head.slice_dir)
    )
    assert handedness > 0.0


def test_anisotropic_fov_is_permuted_together_with_the_geometry(monkeypatch):
    """A non-cubic FOV must follow the same axis permutation as the pixels.

    epirecon's Cartesian acquisitions need not be isotropic, so the emitted
    field_of_view per axis has to track whatever permutation canonicalization
    applies to the direction vectors -- derived independently here rather than
    reusing the function under test.
    """
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)

    class ObliqueHead:
        slice_dir = (-0.74455325, 0.66169736, 0.08830099)
        phase_dir = (-0.41733090, -0.35813228, -0.83521027)
        read_dir = (-0.52103300, -0.65870924, 0.54279531)
        position = (0.0, 0.0, 0.0)

    slice_fov, phase_fov, read_fov = 100.0, 210.0, 220.0
    volume = np.ones((2, 3, 4), dtype=np.float32)

    _, _, permutation, _ = epirecon._canonicalize_to_display_frame(
        volume,
        (ObliqueHead.slice_dir, ObliqueHead.phase_dir, ObliqueHead.read_dir),
    )
    expected_fov = tuple(
        (slice_fov, phase_fov, read_fov)[permutation[axis]] for axis in range(3)
    )

    images = epirecon._build_output_images(
        volume,
        ObliqueHead(),
        Metadata(),
        output_fov_mm=(slice_fov, phase_fov, read_fov),
    )
    head = images[0].getHead()

    # field_of_view is stored (read, phase, slice) to match read_dir/phase_dir/
    # slice_dir, i.e. the canonical triple reversed.
    assert [float(value) for value in head.field_of_view] == list(
        reversed(expected_fov)
    )


def test_display_frame_targets_are_right_handed(monkeypatch):
    """A left-handed target set reverses one axis too many."""
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)

    slices, rows, columns = (
        np.asarray(target, dtype=float)
        for target in epirecon.DISPLAY_FRAME_TARGETS
    )
    assert float(np.dot(np.cross(columns, rows), slices)) > 0.0

    with pytest.raises(ValueError):
        epirecon._validate_display_frame_targets(
            ((0.0, 0.0, -1.0), (0.0, 1.0, 0.0), (1.0, 0.0, 0.0))
        )


def test_reference_and_oblique_heads_stay_right_handed(monkeypatch):
    """No supported head/flip_slice combination may mirror the volume.

    If one emitted a left-handed frame, the display would be fixed while
    silently mirroring the anatomy.
    """
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)
    volume = np.arange(1, 25, dtype=np.float32).reshape(2, 3, 4)

    class ObliqueHead:
        slice_dir = (-0.74455325, 0.66169736, 0.08830099)
        phase_dir = (-0.41733090, -0.35813228, -0.83521027)
        read_dir = (-0.52103300, -0.65870924, 0.54279531)
        position = (0.0, 0.0, 0.0)

    for head in (ReferenceHead(), ObliqueHead()):
        for flip_slice in (False, True):
            images = epirecon._build_output_images(
                volume,
                head,
                Metadata(),
                output_fov_mm=(220.0, 220.0, 220.0),
                flip_slice=flip_slice,
            )
            head_out = images[0].getHead()
            handedness = float(
                np.dot(
                    np.cross(head_out.read_dir, head_out.phase_dir),
                    head_out.slice_dir,
                )
            )
            assert handedness > 0.0


def test_ice_frame_stacking_compensation_moves_pixels_without_the_vector(monkeypatch):
    """The compensation must reverse the frames alone.

    ICE positions the frames of an emitted 3D volume against slice_dir, so the
    pixels have to be reversed to land on the right patient coordinates.
    Reversing slice_dir along with them would be a change of storage convention
    and would cancel: ICE would derive its positions from the negated vector and
    the anatomy would not move by a single slice.
    """
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)
    volume = np.arange(24, dtype=np.float32).reshape(2, 3, 4)
    slice_dir = np.array([0.0, 0.0, 1.0])

    compensated, content_dir, reversed_frames = (
        epirecon._compensate_ice_frame_stacking(volume, slice_dir)
    )

    assert epirecon.ICE_STACKS_FRAMES_AGAINST_SLICE_DIR is True
    assert reversed_frames is True
    np.testing.assert_array_equal(compensated, volume[::-1])
    # The reported content direction is reversed so the logging stays truthful,
    # but the header vector handed to the scanner is not.
    np.testing.assert_allclose(content_dir, [0.0, 0.0, -1.0])

    monkeypatch.setattr(
        epirecon, "ICE_STACKS_FRAMES_AGAINST_SLICE_DIR", False
    )
    untouched, unchanged_dir, untouched_flag = (
        epirecon._compensate_ice_frame_stacking(volume, slice_dir)
    )
    np.testing.assert_array_equal(untouched, volume)
    np.testing.assert_allclose(unchanged_dir, slice_dir)
    assert untouched_flag is False


def _emitted_volume_and_header(epirecon, head, volume, fov_mm):
    images = epirecon._build_output_images(
        volume, head, Metadata(), output_fov_mm=fov_mm
    )
    image = images[0]
    return image, np.asarray(image.data)[0], image.getHead()


def _centroid_position_from_header(data, header, fov_mm):
    """Locate the signal the way a header-driven consumer would.

    Deliberately independent of epirecon's own helpers: this is the
    calculation an outside reader of the emitted MRD performs, so it must not
    reuse the code under test.
    """
    counts = np.asarray(data, dtype=float)
    axes_directions = (header.slice_dir, header.phase_dir, header.read_dir)
    position = np.asarray([float(value) for value in header.position])
    for axis, direction in enumerate(axes_directions):
        profile = counts.sum(axis=tuple(o for o in range(3) if o != axis))
        length = profile.size
        spacing = fov_mm / length
        index = float((profile * np.arange(length)).sum() / profile.sum())
        position = position + (index - (length - 1) / 2.0) * spacing * np.asarray(
            [float(value) for value in direction]
        )
    return position


def test_emitted_mrd_is_mirrored_for_a_consumer_that_ignores_the_flag(monkeypatch):
    """Pin the cost of the scanner workaround.

    The frame-stacking compensation makes the emitted pixels disagree with the
    emitted slice_dir on purpose, so a reader that builds geometry from the
    header alone places the volume mirrored through-plane. That is a real
    limitation of the emitted MRD, not a detail, and it must fail loudly here
    if anyone assumes otherwise.
    """
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)

    class MeasuredHead:
        read_dir = (-1.0, 0.0, 0.0)
        phase_dir = (0.0, 1.0, 0.0)
        slice_dir = (0.0, 0.0, 1.0)
        position = (0.0, 0.0, 0.0)

    # Bulk on acquisition slices 32..52 of 128, which is the feet side.
    volume = np.zeros((128, 8, 8), dtype=np.float32)
    volume[32:52] = 1.0

    image, data, header = _emitted_volume_and_header(
        epirecon, MeasuredHead(), volume, (220.0, 220.0, 220.0)
    )

    meta = ismrmrd.Meta.deserialize(image.attribute_string)
    assert meta[epirecon.OUTPUT_FRAME_ORDER_REVERSED_ATTRIBUTE] == "1"

    naive = _centroid_position_from_header(data, header, 220.0)
    # Toward the head: the wrong side, because the flag was ignored.
    assert naive[2] > 0.0

    # Honouring the flag restores the feet side the reconstruction found.
    corrected = _centroid_position_from_header(data[::-1], header, 220.0)
    assert corrected[2] < 0.0
    np.testing.assert_allclose(corrected[2], -naive[2], atol=1e-6)


def test_mrd2nifti_undoes_the_frame_reversal(monkeypatch, tmp_path):
    """The bundled converter must export patient geometry, not display order.

    This exercises the real emitted image through the real converter, so it
    fails if either side of the contract is dropped.
    """
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)
    mrd2nifti = _import_mrd2nifti()

    class MeasuredHead:
        read_dir = (-1.0, 0.0, 0.0)
        phase_dir = (0.0, 1.0, 0.0)
        slice_dir = (0.0, 0.0, 1.0)
        position = (0.0, 0.0, 0.0)

    volume = np.zeros((32, 8, 8), dtype=np.float32)
    volume[4:10] = 1.0          # bulk on the feet side of the acquisition

    images = epirecon._build_output_images(
        volume, MeasuredHead(), Metadata(), output_fov_mm=(220.0, 220.0, 220.0)
    )

    mrd_path = tmp_path / "emitted.h5"
    dataset = ismrmrd.Dataset(str(mrd_path), "dataset", create_if_needed=True)
    dataset.append_image("image_0", images[0])
    dataset.close()

    nifti_path = tmp_path / "emitted.nii.gz"
    mrd2nifti.convert_mrd_to_nifti(
        input_path=mrd_path, output_path=nifti_path, image_series="image_0"
    )

    nib = pytest.importorskip("nibabel")
    exported = nib.load(str(nifti_path))
    data = np.asarray(exported.dataobj)
    affine = exported.affine

    # Centre of mass in voxels, mapped to patient space through the affine the
    # converter wrote. The bulk must land toward the feet, matching the
    # reconstruction, not toward the head.
    total = data.sum()
    indices = [
        float((data.sum(axis=tuple(o for o in range(3) if o != axis))
               * np.arange(data.shape[axis])).sum() / total)
        for axis in range(3)
    ]
    patient = affine[:3, :3] @ np.asarray(indices) + affine[:3, 3]
    assert patient[2] < 0.0, patient


def test_emitted_content_lands_where_expected_in_patient_space(monkeypatch, caplog):
    """A phantom bulk placed toward the feet must be reported on that side."""
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)

    class MeasuredHead:
        read_dir = (-1.0, 0.0, 0.0)
        phase_dir = (0.0, 1.0, 0.0)
        slice_dir = (0.0, 0.0, 1.0)
        position = (0.0, 0.0, 0.0)

    # A bulk centred on acquisition slice 42 of 128, which is F37 for a 220 mm
    # volume at isocenter.
    volume = np.zeros((128, 8, 8), dtype=np.float32)
    volume[32:52] = 1.0

    with caplog.at_level(logging.INFO):
        images = epirecon._build_output_images(
            volume,
            MeasuredHead(),
            Metadata(),
            output_fov_mm=(220.0, 220.0, 220.0),
        )

    assert "intensity centroid at" in caplog.text
    centroid_line = next(
        line for line in caplog.text.splitlines() if "intensity centroid at" in line
    )
    # Toward the feet, matching where the signal was placed, not toward the
    # head.
    assert " F3" in centroid_line, centroid_line

    # The bulk must sit in the second half of the emitted frames, because ICE
    # numbers them from the head end.
    data = np.asarray(images[0].data)[0]
    bulk = np.flatnonzero(data.mean(axis=(1, 2)) > 0)
    assert bulk.min() > 128 // 2


def test_predicted_frame_position_matches_a_centred_isotropic_volume(monkeypatch):
    """Reproduce the SP value the scanner would show for a known geometry.

    A 128-slice, 220 mm volume centred at isocenter places frame 48 at
    SP F28.4 -- the single number that distinguishes a correct slice direction
    from an inverted one.
    """
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)

    position = epirecon._frame_position(
        center_position=(0.0, 0.0, 0.0),
        slice_dir=(0.0, 0.0, 1.0),
        frame_index=47,
        slice_count=128,
        slice_spacing_mm=220.0 / 128.0,
    )

    assert epirecon._slice_position_label(position) == "F28.4"

    reversed_position = epirecon._frame_position(
        center_position=(0.0, 0.0, 0.0),
        slice_dir=(0.0, 0.0, -1.0),
        frame_index=47,
        slice_count=128,
        slice_spacing_mm=220.0 / 128.0,
    )

    # An inverted slice_dir would predict the opposite edge of the volume.
    assert epirecon._slice_position_label(reversed_position) == "H28.4"


def test_emitted_geometry_logging_predicts_the_scanner_display(monkeypatch, caplog):
    """The log alone must be enough to tell a wrong header from an ignored one."""
    epirecon = _import_epirecon_with_runtime_stubs(monkeypatch)
    volume = np.zeros((128, 4, 4), dtype=np.float32)
    volume[40] = 1.0

    class CenteredHead:
        read_dir = (-1.0, 0.0, 0.0)
        phase_dir = (0.0, 1.0, 0.0)
        slice_dir = (0.0, 0.0, 1.0)
        position = (0.0, 0.0, 0.0)

    with caplog.at_level(logging.INFO):
        epirecon._build_output_images(
            volume,
            CenteredHead(),
            Metadata(),
            output_fov_mm=(220.0, 220.0, 220.0),
        )

    # The edge letters the native transversal reconstruction shows.
    assert "left edge 'R'" in caplog.text
    assert "top edge 'A'" in caplog.text
    assert "viewed from 'F'" in caplog.text
    # A frame position that can be read straight off the scanner.
    assert "Predicted frame 1/128" in caplog.text
    assert "Predicted frame 128/128" in caplog.text
    # Where the signal actually sits, in patient coordinates rather than voxels.
    assert "intensity centroid at" in caplog.text
    assert "right-handed" in caplog.text
