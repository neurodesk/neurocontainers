"""OpenRecon transport test using real ISMRMRD image objects and mock surfaces."""

from __future__ import annotations

import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest import mock

import constants
import ismrmrd
import nibabel as nib
import numpy as np
import topofit
from topofit_core import run_topofit_workflow


class RecordingConnection:
    def __init__(self, items):
        self.items = list(items) + [None]
        self.image_batches = []
        self.logs = []
        self.closed = False

    def __iter__(self):
        return iter(self.items)

    def send_image(self, images):
        self.image_batches.append(list(images))

    def send_logging(self, level, message):
        self.logs.append((level, message))

    def send_close(self):
        self.closed = True


def _mrd_volume(
    shape=(24, 20, 8),
    *,
    series_description="MPRAGE_TEST",
    protocol_name="MPRAGE_TEST",
    series_index=7,
):
    x_size, y_size, z_size = shape
    grid_y, grid_x = np.indices((y_size, x_size), dtype=np.float32)
    images = []
    for slice_index in range(z_size):
        radius = 5.0 + min(slice_index, z_size - 1 - slice_index)
        plane = np.where(
            ((grid_x - (x_size - 1) / 2) ** 2) + ((grid_y - (y_size - 1) / 2) ** 2)
            <= radius**2,
            900,
            20,
        ).astype(np.int16)
        image = ismrmrd.Image.from_array(
            plane[np.newaxis, np.newaxis, :, :], transpose=False
        )
        header = image.getHead()
        for index, value in enumerate((x_size, y_size, 1)):
            header.matrix_size[index] = value
        for index, value in enumerate((x_size, y_size, 1.0)):
            header.field_of_view[index] = float(value)
        for index, value in enumerate((0.0, 0.0, float(slice_index))):
            header.position[index] = value
        for field, values in (
            (header.read_dir, (1.0, 0.0, 0.0)),
            (header.phase_dir, (0.0, 1.0, 0.0)),
            (header.slice_dir, (0.0, 0.0, 1.0)),
        ):
            for index, value in enumerate(values):
                field[index] = value
        header.image_type = ismrmrd.IMTYPE_MAGNITUDE
        header.image_series_index = series_index
        header.image_index = slice_index + 1
        header.slice = slice_index
        image.setHead(header)
        meta = ismrmrd.Meta()
        meta["SeriesDescription"] = series_description
        meta["ProtocolName"] = protocol_name
        meta["FrameOfReferenceUID"] = "1.2.826.0.1.3680043.10.999"
        meta["ImageRowDir"] = ["0.0", "1.0", "0.0"]
        meta["ImageColumnDir"] = ["-1.0", "0.0", "0.0"]
        meta["ImageSliceNormDir"] = ["0.0", "0.0", "1.0"]
        image.attribute_string = meta.serialize()
        images.append(image)
    return images


def _run_mock_workflow(input_path, run_dir, options):
    return run_topofit_workflow(
        input_path,
        run_dir,
        replace(options, mock=True, patch_count=1, patch_radius_mm=5, patch_min_area_fraction=0.1),
    )


class TopoFitOpenReconTests(unittest.TestCase):
    def test_patch_table_paginates_all_rows_with_canonical_geometry(self):
        from PIL import ImageDraw
        from topofit_core import FlatPatch

        patches = {}
        for hemisphere in ("LH", "RH"):
            for number in range(1, 101):
                patch_id = f"{hemisphere}{number:02d}"
                patches[patch_id] = FlatPatch(
                    surface=f"{hemisphere.lower()}.mid", patch_id=patch_id,
                    center_ras_mm=(12, -34, 56), normal_ras=(0.36, -0.48, 0.8),
                    radius_mm=2, area_mm2=8, rms_distance_mm=0.1, vertex_count=12,
                )
        sources = _mrd_volume()
        source_head = sources[0].getHead()
        source_head.flags = 123
        source_head.phase = 2
        source_head.repetition = 3
        source_head.patient_table_position[:] = (10.0, 20.0, 30.0)
        sources[0].setHead(source_head)
        source_meta = ismrmrd.Meta.deserialize(sources[0].attribute_string)
        source_meta["IceMiniHead"] = "source geometry must not leak into table"
        source_meta["SOPInstanceUID"] = "1.2.3"
        source_meta["DicomJson"] = '{"PatientPosition":"HFP"}'
        source_meta["DicomEngineDimString"] = "SLC:42"
        source_meta["MFInstanceNumber"] = "7"
        source_meta["ImageTypeValue3"] = "M"
        source_meta["PatientPosition"] = "HFP"
        source_meta["ReferencedGSPS0"] = "1.2.3.4"
        source_meta["PixelPaddingValue"] = "0"
        source_meta["PixelPaddingRangeLimit"] = "100"
        source_meta["Actual3DImaPartNumber"] = "9"
        source_meta["SliceNo"] = "42"
        sources[0].attribute_string = source_meta.serialize()
        original_text = ImageDraw.ImageDraw.text
        drawn = []

        def record_text(draw, xy, text, *args, **kwargs):
            drawn.append(text)
            return original_text(draw, xy, text, *args, **kwargs)

        with mock.patch.object(ImageDraw.ImageDraw, "text", record_text):
            outputs = topofit._patch_report_mrd_images(patches, sources, 10)
        self.assertEqual(len(outputs), 1)
        output = outputs[0]
        self.assertEqual(output.data.shape, (1, 20, 900, 1200))
        self.assertEqual(output.image_series_index, 10)
        self.assertEqual(output.channels, 1)
        self.assertEqual(output.flags, 0)
        self.assertEqual(output.phase, 0)
        self.assertEqual(output.repetition, 0)
        np.testing.assert_allclose(output.patient_table_position, (0, 0, 0))
        np.testing.assert_allclose(output.field_of_view, (1200, 900, 20))
        np.testing.assert_allclose(output.position, (0, 0, 0))
        np.testing.assert_allclose(output.read_dir, (1, 0, 0))
        np.testing.assert_allclose(output.phase_dir, (0, 1, 0))
        for patch_id in patches:
            self.assertEqual(drawn.count(patch_id), 2)
        for value in ("-12.00", "34.00", "56.00"):
            self.assertEqual(drawn.count(value), 200)
        from topofit_geometry import SIEMENS_PLANE_ORDERS, siemens_plane_orientation
        orientation = siemens_plane_orientation(next(iter(patches.values())).normal_lph)
        self.assertEqual(drawn.count(orientation.primary_text), 200)
        for pair in orientation.variants:
            self.assertEqual(drawn.count(pair.degree_pair_text), 200)
        for order in SIEMENS_PLANE_ORDERS:
            self.assertEqual(drawn.count(">".join(order)), 10)
        self.assertTrue(any("In-plane rotation: unknown" in text for text in drawn))
        self.assertEqual(drawn.count(topofit.RESEARCH_WARNING), 20)
        meta = ismrmrd.Meta.deserialize(output.attribute_string)
        self.assertEqual(meta["DataRole"], "Segmentation")
        self.assertEqual(meta["SeriesDescription"], "TopoFit_table")
        self.assertEqual(meta["SequenceDescription"], "TopoFit_table")
        self.assertEqual(meta["ProtocolName"], "TopoFit_table")
        self.assertEqual(meta["SequenceDescriptionAdditional"], "TopoFit_table")
        self.assertEqual(meta["ImageTypeValue4"], "TOPOFIT_TABLE")
        self.assertEqual(meta["TopoFitPatchCount"], "200")
        self.assertEqual(meta["NumberOfSlices"], "20")
        self.assertEqual(meta["NumberInSeries"], "1")
        self.assertEqual(meta["SliceNo"], "0")
        self.assertEqual(meta["Actual3DImaPartNumber"], "0")
        self.assertEqual(meta["Keep_image_geometry"], "0")
        self.assertEqual(meta["TopoFitCoordinateSystem"], "LPH")
        self.assertEqual(meta["BurnedInAnnotation"], "YES")
        for leaked in (
            "IceMiniHead",
            "SOPInstanceUID",
            "DicomJson",
            "DicomEngineDimString",
            "MFInstanceNumber",
            "ImageTypeValue3",
            "PixelPaddingValue",
            "PixelPaddingRangeLimit",
            "PatientPosition",
            "ReferencedGSPS0",
        ):
            self.assertNotIn(leaked, meta)
        np.testing.assert_allclose(np.asarray(meta["ImageRowDir"], float), (1, 0, 0))
        self.assertTrue(all(np.any(page) for page in output.data[0]))
        # Pre-rotated 180 degrees for Siemens scanner display (matching OpenMSK,
        # MuscleMap, SynthSeg, QSMxT, and WhiteMatterLesions): rotating back by
        # 180 degrees places the title block in the top-left quadrant.
        upright_page = np.rot90(output.data[0, 0], 2)
        self.assertGreater(int(np.count_nonzero(upright_page[:200, :600])), 0)
        self.assertEqual(int(np.count_nonzero(upright_page[-24:, :])), 0)
        self.assertGreater(
            int(np.count_nonzero(upright_page[:200, :400])),
            int(np.count_nonzero(upright_page[-200:, -400:])),
        )
        comments = topofit._format_flat_patch_comment(patches)
        self.assertLess(len(comments), 9000)
        self.assertIn("See TopoFit_table", comments)
        self.assertIn(orientation.primary_text, comments)
        self.assertIn("in_plane_rotation=unknown", comments)

    def test_report_angle_cells_fit_and_explain_singularities(self):
        from PIL import ImageDraw, ImageFont
        from topofit_core import FlatPatch
        from topofit_geometry import siemens_plane_orientation

        normals = ((0, 0, 1), (1, -1, 1), (-1, 1, 1), (1, 1, -1))
        patches = {
            f"LH{index:02d}": FlatPatch(
                surface="lh.mid", patch_id=f"LH{index:02d}",
                center_ras_mm=(12, -34, 56), normal_ras=normal,
                radius_mm=2, area_mm2=8, rms_distance_mm=0.1, vertex_count=12,
            )
            for index, normal in enumerate(normals, start=1)
        }
        original_text = ImageDraw.ImageDraw.text
        drawn = []

        def record_text(draw, xy, text, *args, **kwargs):
            box = draw.textbbox(xy, text, font=kwargs["font"])
            drawn.append((xy, text, box))
            return original_text(draw, xy, text, *args, **kwargs)

        with mock.patch.object(ImageDraw.ImageDraw, "text", record_text):
            output = topofit._patch_report_mrd_images(patches, _mrd_volume(), 10)[0]
        self.assertEqual(output.data.shape, (1, 2, 900, 1200))
        self.assertTrue(all(box[2] <= 1176 and box[3] < 900 for _, _, box in drawn))
        self.assertTrue(any("undef* = first angle undefined" in text for _, text, _ in drawn))
        self.assertTrue(any("undef*" in text and "+" not in text and ", -90.0" in text
                            for _, text, _ in drawn))
        font = ImageFont.load_default(size=18)
        for patch in patches.values():
            orientation = siemens_plane_orientation(patch.normal_lph)
            self.assertLess(font.getlength(orientation.primary_text), 385 - 8)
            for pair in orientation.variants:
                self.assertLess(font.getlength(pair.degree_pair_text), 178 - 8)

    def test_empty_patch_table_reports_no_accepted_patches(self):
        images = topofit._patch_report_mrd_images({}, _mrd_volume(), 10)
        self.assertEqual(images[0].data.shape, (1, 1, 900, 1200))
        meta = ismrmrd.Meta.deserialize(images[0].attribute_string)
        self.assertEqual(meta["TopoFitPatchCount"], "0")

    def test_scanner_label_defaults_and_patch_controls_reach_core_options(self):
        from topofit_core import TopoFitOptions
        label = json.loads(Path(__file__).with_name("OpenReconLabel.json").read_text())
        parameters = {p["id"]: p["default"] for p in label["parameters"]}
        self.assertEqual(topofit._options_from_config({"parameters": parameters}), TopoFitOptions())
        parameters.update(tfflatpatches=True, tfpatchcount=100, tfpatchradius=2.0,
                          tfpatchmaxrms=0.3, tfpatchminarea=0.4,
                          tfpatchhemisphere="lh", tfpatchregion="roi",
                          tfpatchroi="/data/roi.nii.gz")
        options = topofit._options_from_config({"parameters": parameters})
        self.assertEqual(options.patch_count, 100)
        self.assertEqual(options.patch_radius_mm, 2.0)
        self.assertEqual(options.patch_max_rms_mm, 0.3)
        self.assertEqual(options.patch_min_area_fraction, 0.4)
        self.assertEqual(options.patch_hemisphere, "lh")
        self.assertEqual(options.patch_roi, "/data/roi.nii.gz")
        parameters["tfpatchregion"] = "cortex"
        self.assertIsNone(topofit._options_from_config({"parameters": parameters}).patch_roi)
        parameters["tfpatchregion"] = "wang2015:V1"
        options = topofit._options_from_config({"parameters": parameters})
        self.assertEqual(options.patch_search_region, "wang2015:V1")
        self.assertIsNone(options.patch_roi)

    def test_scanner_region_choices_are_the_named_regions(self):
        from topofit_regions import REGIONS
        label = json.loads(Path(__file__).with_name("OpenReconLabel.json").read_text())
        region = next(p for p in label["parameters"] if p["id"] == "tfpatchregion")
        self.assertEqual([value["id"] for value in region["values"]], ["cortex", "roi", *REGIONS])

    def test_openrecon_config_cannot_enable_mock_surfaces(self):
        options = topofit._options_from_config(
            {"parameters": {"tfdebugmock": True}}
        )

        self.assertFalse(options.mock)

    def test_mprage_and_gre_inputs_are_not_filtered(self):
        images = (
            _mrd_volume(
                series_description="MPRAGE_T1W",
                protocol_name="MPRAGE",
                series_index=5,
            )
            + _mrd_volume(
                series_description="GRE_T1W",
                protocol_name="GRE",
                series_index=6,
            )
        )

        self.assertEqual(topofit._select_anatomical_input_images(images), images)

    def test_mp2rage_processes_only_uni_den_contrast(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            topofit.WORKSPACE = Path(temporary_directory)
            images = (
                _mrd_volume(
                    series_description="T1_MP2RAGE_INV1",
                    protocol_name="T1_MP2RAGE",
                    series_index=5,
                )
                + _mrd_volume(
                    series_description="T1_MP2RAGE_UNI_DEN",
                    protocol_name="T1_MP2RAGE",
                    series_index=6,
                )
                + _mrd_volume(
                    series_description="T1_MP2RAGE_INV2",
                    protocol_name="T1_MP2RAGE",
                    series_index=7,
                )
            )
            connection = RecordingConnection(images)
            config = {
                "parameters": {
                    "sendoriginal": False,
                    "tfdevice": "cpu",
                    "tfmodel": "t1w_1mm",
                    "tfconform": True,
                }
            }

            with mock.patch.object(
                topofit,
                "run_topofit_workflow",
                side_effect=_run_mock_workflow,
            ):
                topofit.process(connection, config, metadata=None)

            errors = [
                message
                for level, message in connection.logs
                if level == constants.MRD_LOGGING_ERROR
            ]
            self.assertEqual(errors, [])
            outputs = [image for batch in connection.image_batches for image in batch]
            self.assertEqual(len(outputs), 8)
            self.assertEqual({int(image.image_series_index) for image in outputs}, {8})
            output_meta = ismrmrd.Meta.deserialize(outputs[0].attribute_string)
            self.assertEqual(
                output_meta["SeriesDescription"],
                "T1_MP2RAGE_UNI_DEN_topofit_surf",
            )
            self.assertEqual(
                output_meta["SequenceDescription"],
                "T1_MP2RAGE_UNI_DEN_topofit_surf",
            )
            self.assertEqual(
                output_meta["SequenceDescriptionAdditional"],
                "TopoFit_surf",
            )
            self.assertEqual(output_meta["ImageTypeValue4"], "TOPOFIT_SURF")
            manifests = list(Path(temporary_directory).glob("*/topofit_manifest.json"))
            self.assertEqual(len(manifests), 1)

    def test_mp2rage_sendoriginal_returns_all_contrasts_before_topofit_runs(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            topofit.WORKSPACE = Path(temporary_directory)
            images = (
                _mrd_volume(
                    series_description="T1_MP2RAGE_INV1",
                    protocol_name="T1_MP2RAGE",
                    series_index=5,
                )
                + _mrd_volume(
                    series_description="T1_MP2RAGE_INV2",
                    protocol_name="T1_MP2RAGE",
                    series_index=6,
                )
                + _mrd_volume(
                    series_description="T1_MP2RAGE_UNI",
                    protocol_name="T1_MP2RAGE",
                    series_index=7,
                )
                + _mrd_volume(
                    series_description="T1_MP2RAGE_UNI_DEN",
                    protocol_name="T1_MP2RAGE",
                    series_index=8,
                )
            )
            connection = RecordingConnection(images)
            config = {
                "parameters": {
                    "sendoriginal": True,
                    "tfdevice": "cpu",
                    "tfmodel": "t1w_1mm",
                    "tfconform": True,
                }
            }
            sent_before_run = []
            run_count = 0

            def spy_workflow(input_path, run_dir, options):
                nonlocal run_count
                run_count += 1
                sent_before_run.extend(
                    ismrmrd.Meta.deserialize(batch[0].attribute_string)["SeriesDescription"]
                    for batch in connection.image_batches
                )
                return _run_mock_workflow(input_path, run_dir, options)

            with mock.patch.object(
                topofit,
                "run_topofit_workflow",
                side_effect=spy_workflow,
            ):
                topofit.process(connection, config, metadata=None)

            errors = [
                message
                for level, message in connection.logs
                if level == constants.MRD_LOGGING_ERROR
            ]
            self.assertEqual(errors, [])
            self.assertEqual(run_count, 1)
            self.assertEqual(
                sent_before_run,
                [
                    "T1_MP2RAGE_INV1_original",
                    "T1_MP2RAGE_INV2_original",
                    "T1_MP2RAGE_UNI_original",
                    "T1_MP2RAGE_UNI_DEN_original",
                ],
            )
            outputs = [image for batch in connection.image_batches for image in batch]
            by_series = {}
            for image in outputs:
                by_series.setdefault(int(image.image_series_index), []).append(image)
            self.assertEqual(len(by_series), 5)
            metas = [
                ismrmrd.Meta.deserialize(by_series[idx][0].attribute_string)
                for idx in sorted(by_series)
            ]
            self.assertEqual(
                [meta["SeriesDescription"] for meta in metas],
                [
                    "T1_MP2RAGE_INV1_original",
                    "T1_MP2RAGE_INV2_original",
                    "T1_MP2RAGE_UNI_original",
                    "T1_MP2RAGE_UNI_DEN_original",
                    "T1_MP2RAGE_UNI_DEN_topofit_surf",
                ],
            )
            self.assertEqual(len({meta["SeriesInstanceUID"] for meta in metas}), 5)
            self.assertEqual(len({meta["SeriesNumberRangeNameUID"] for meta in metas}), 5)
            for orig_meta in metas[:4]:
                self.assertNotIn("SequenceDescriptionAdditional", orig_meta)
            self.assertEqual(metas[4]["SequenceDescriptionAdditional"], "TopoFit_surf")

    def test_mp2rage_without_uni_den_fails_closed(self):
        connection = RecordingConnection(
            _mrd_volume(
                series_description="T1_MP2RAGE_INV2",
                protocol_name="T1_MP2RAGE",
            )
        )

        topofit.process(connection, {}, metadata=None)

        self.assertTrue(connection.closed)
        self.assertEqual(connection.image_batches, [])
        errors = [
            message
            for level, message in connection.logs
            if level == constants.MRD_LOGGING_ERROR
        ]
        self.assertEqual(len(errors), 1)
        self.assertIn("no UNI-DEN contrast", errors[0])

    def test_originals_are_sent_before_topofit_runs_and_survive_its_failure(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            topofit.WORKSPACE = Path(temporary_directory)
            connection = RecordingConnection(_mrd_volume())
            sent_before_run = []

            def failing_workflow(*args, **kwargs):
                sent_before_run.extend(
                    int(image.image_series_index)
                    for batch in connection.image_batches
                    for image in batch
                )
                raise RuntimeError("TopoFit failed")

            with mock.patch.object(
                topofit, "run_topofit_workflow", side_effect=failing_workflow
            ):
                topofit.process(connection, {}, metadata=None)

        self.assertTrue(connection.closed)
        self.assertEqual(set(sent_before_run), {8})
        outputs = [image for batch in connection.image_batches for image in batch]
        self.assertEqual(len(outputs), 8)
        self.assertEqual({int(image.image_series_index) for image in outputs}, {8})
        orig_meta = ismrmrd.Meta.deserialize(outputs[0].attribute_string)
        description = orig_meta["SeriesDescription"]
        self.assertTrue(description.endswith("_original"), description)
        self.assertNotIn("SequenceDescriptionAdditional", orig_meta)
        self.assertIn("TopoFit failed", connection.logs[-1][1])

    def test_without_sendoriginal_a_failure_returns_nothing(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            topofit.WORKSPACE = Path(temporary_directory)
            connection = RecordingConnection(_mrd_volume())
            with mock.patch.object(
                topofit, "run_topofit_workflow", side_effect=RuntimeError("TopoFit failed")
            ):
                topofit.process(connection, {"parameters": {"sendoriginal": False}}, metadata=None)

        self.assertEqual(connection.image_batches, [])
        self.assertIn("TopoFit failed", connection.logs[-1][1])

    def test_mrd_series_returns_source_grid_qc_and_manifest(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            topofit.WORKSPACE = Path(temporary_directory)
            connection = RecordingConnection(_mrd_volume(shape=(32, 32, 32)))
            config = {
                "parameters": {
                    "sendoriginal": False,
                    "tfdevice": "cpu",
                    "tfmodel": "t1w_1mm",
                    "tfconform": True,
                    "tfflatpatches": True,
                    "tfsulcalmiddepth": True,
                    "tfsulcalthreshold": 100.0,
                    "tfoverlaythickness": 0,
                }
            }

            with mock.patch.object(
                topofit,
                "run_topofit_workflow",
                side_effect=_run_mock_workflow,
            ):
                topofit.process(connection, config, metadata=None)

            self.assertTrue(connection.closed)
            errors = [
                message
                for level, message in connection.logs
                if level == constants.MRD_LOGGING_ERROR
            ]
            self.assertEqual(errors, [])
            outputs = [image for batch in connection.image_batches for image in batch]
            self.assertEqual(len(outputs), 65)
            self.assertEqual(
                {int(image.image_series_index) for image in outputs},
                {8, 9, 10},
            )
            self.assertTrue(
                all(image.data.shape == (1, 1, 32, 32) for image in outputs if int(image.image_series_index) != 10)
            )
            self.assertEqual(max(int(np.max(image.data)) for image in outputs), 4095)

            surface_outputs = [
                image for image in outputs if int(image.image_series_index) == 8
            ]
            patch_outputs = [
                image for image in outputs if int(image.image_series_index) == 9
            ]
            report = next(image for image in outputs if int(image.image_series_index) == 10)
            report_meta = ismrmrd.Meta.deserialize(report.attribute_string)
            self.assertEqual(report_meta["SeriesDescription"], "TopoFit_table")
            self.assertEqual(report_meta["SequenceDescriptionAdditional"], "TopoFit_table")
            self.assertEqual(report_meta["TopoFitPatchCount"], "2")
            self.assertNotEqual(
                report_meta["SeriesInstanceUID"],
                ismrmrd.Meta.deserialize(patch_outputs[0].attribute_string)["SeriesInstanceUID"],
            )
            output_meta = ismrmrd.Meta.deserialize(
                surface_outputs[0].attribute_string
            )
            self.assertEqual(
                output_meta["FrameOfReferenceUID"],
                "1.2.826.0.1.3680043.10.999",
            )
            self.assertEqual(
                output_meta["TopoFitStatus"], "SURFACE_READY_RESEARCH_ONLY"
            )
            self.assertEqual(output_meta["TopoFitPrescriptionStatus"], "WITHHELD")
            self.assertEqual(output_meta["ImageComment"], output_meta["ImageComments"])
            self.assertIn(
                "TopoFit patch LH01 lh.mid LPH_mm", output_meta["ImageComments"]
            )
            self.assertIn(
                "TopoFit patch RH01 rh.mid LPH_mm", output_meta["ImageComments"]
            )
            self.assertIn("plane=", output_meta["ImageComments"])
            self.assertIn("in_plane_rotation=unknown", output_meta["ImageComments"])
            self.assertIn(
                "TopoFit sulcal mid-depth research voxels: lh=0, rh=0",
                output_meta["ImageComments"],
            )
            patch_meta = ismrmrd.Meta.deserialize(
                patch_outputs[0].attribute_string
            )
            self.assertEqual(
                patch_meta["SeriesDescription"],
                "MPRAGE_TEST_topofit_patches",
            )
            self.assertEqual(
                patch_meta["SequenceDescriptionAdditional"],
                "TopoFit_patches",
            )
            self.assertEqual(patch_meta["ImageTypeValue4"], "TOPOFIT_PATCHES")
            self.assertEqual(patch_meta["BurnedInAnnotation"], "YES")
            self.assertIn("dot=increasing slice position", patch_meta["ImageComments"])
            patch_values = np.unique(
                np.stack([np.squeeze(image.data) for image in patch_outputs])
            )
            self.assertIn(3000, patch_values)
            self.assertIn(4095, patch_values)

            manifests = list(Path(temporary_directory).glob("*/topofit_manifest.json"))
            self.assertEqual(len(manifests), 1)
            manifest = json.loads(manifests[0].read_text(encoding="utf-8"))
            self.assertIsNone(manifest["prescription_coordinates"])
            self.assertEqual(len(manifest["surfaces"]), 6)
            self.assertEqual(set(manifest["flat_patches"]), {"LH01", "RH01"})
            self.assertEqual(manifest["options"]["overlay_thickness"], 0)
            self.assertEqual(
                manifest["options"]["sulcal_curvature_threshold_mm_inv"], 100.0
            )
            self.assertEqual(
                manifest["sulcal_middepth_status"],
                "VOXELS_REPORTED_RESEARCH_ONLY",
            )
            for patch in manifest["flat_patches"].values():
                center_lps = np.asarray(patch["center_ras_mm"]) * (-1.0, -1.0, 1.0)
                normal_lps = np.asarray(patch["normal_ras"]) * (-1.0, -1.0, 1.0)
                np.testing.assert_allclose(patch["center_lph_mm"], center_lps)
                np.testing.assert_allclose(patch["normal_lph"], normal_lps)
                center_text = ",".join(f"{value:.2f}" for value in center_lps)
                from topofit_geometry import siemens_plane_orientation
                orientation = siemens_plane_orientation(normal_lps)
                self.assertEqual(patch["siemens_plane_orientation"]["primary"], orientation.primary_text)
                self.assertIsNone(patch["siemens_plane_orientation"]["in_plane_rotation_deg"])
                self.assertIn(
                    f"center=({center_text}) plane={orientation.primary_text}",
                    output_meta["ImageComments"],
                )

    def test_named_region_returns_region_qc_series(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            topofit.WORKSPACE = Path(temporary_directory)
            connection = RecordingConnection(_mrd_volume(shape=(32, 32, 32)))
            config = {"parameters": {
                "sendoriginal": False, "tfdevice": "cpu", "tfflatpatches": True,
                "tfpatchregion": "wang2015:visual",
            }}
            with mock.patch.object(topofit, "run_topofit_workflow", side_effect=_run_mock_workflow):
                topofit.process(connection, config, metadata=None)

            errors = [message for level, message in connection.logs if level == constants.MRD_LOGGING_ERROR]
            self.assertEqual(errors, [])
            outputs = [image for batch in connection.image_batches for image in batch]
            region_outputs = [
                image for image in outputs
                if ismrmrd.Meta.deserialize(image.attribute_string)["SeriesDescription"]
                == "MPRAGE_TEST_topofit_ROI_visual"
            ]
            self.assertEqual(len(region_outputs), 32)
            meta = ismrmrd.Meta.deserialize(region_outputs[0].attribute_string)
            self.assertEqual(meta["SequenceDescription"], "MPRAGE_TEST_topofit_ROI_visual")
            self.assertEqual(meta["SequenceDescriptionAdditional"], "TopoFit_ROI_visual")
            self.assertEqual(meta["ImageTypeValue4"], "TOPOFIT_ROI")
            self.assertIn("TopoFit search region wang2015:visual", meta["ImageComments"])
            self.assertEqual(len({int(image.image_series_index) for image in region_outputs}), 1)
            values = np.unique(np.stack([np.squeeze(image.data) for image in region_outputs]))
            self.assertIn(3000, values)

    def test_derived_series_names_patch_minihead_and_preserve_suffix_on_long_names(self):
        import base64

        long_name = "t1_mp2rage_sag_p2_iso_0p75mm_long_protocol_description_UNI_DEN"
        source_sop_uid = "1.3.12.2.1107.5.2.0.99"
        # Include wrapped XProtocol/ParamMap, empty SequenceDescriptionAdditional,
        # ParamArray entries, stale counters/UIDs, and a Latin-1 byte (0xb5 = 'µ').
        minihead_text = (
            "<XProtocol>\n"
            "{\n"
            '  <ParamMap."">\n'
            "  {\n"
            f'    <ParamString."SequenceDescription">  {{ "{long_name}" }}\n'
            '    <ParamString."SequenceDescriptionAdditional">  { }\n'
            f'    <ParamString."SeriesNumberRangeNameUID">  {{ "{long_name}" }}\n'
            '    <ParamString."SeriesInstanceUID">  { "1.3.12.2.1107.5.2.0.1" }\n'
            f'    <ParamString."SOPInstanceUID">  {{ "{source_sop_uid}" }}\n'
            '    <ParamString."ProtocolComment">  { "750 \u00b5m iso" }\n'
            '    <ParamLong."NumberInSeries">  { 999 }\n'
            '    <ParamLong."ChronSliceNo">  { 998 }\n'
            '    <ParamLong."SliceNo">  { 997 }\n'
            '    <ParamArray."ImageType">\n'
            "    {\n"
            "      <DefaultSize> 4\n"
            "      <MaxSize> 2147483647\n"
            '      <Default> <ParamString."">{ }\n'
            '      { "ORIGINAL" }\n'
            '      { "PRIMARY" }\n'
            '      { "M" }\n'
            '      { "UNI_DEN" }\n'
            "    }\n"
            '    <ParamArray."ImageTypeValue4">\n'
            "    {\n"
            "      <DefaultSize> 1\n"
            "      <MaxSize> 2147483647\n"
            '      <Default> <ParamString."">{ }\n'
            '      { "UNI_DEN" }\n'
            "    }\n"
            "  }\n"
            "}\n"
        )
        sources = _mrd_volume(shape=(32, 32, 32), series_description=long_name)
        encoded_minihead = base64.b64encode(minihead_text.encode("latin-1")).decode("ascii")
        for image in sources:
            meta = ismrmrd.Meta.deserialize(image.attribute_string)
            meta["IceMiniHead"] = encoded_minihead
            meta["NumberInSeries"] = "999"
            image.attribute_string = meta.serialize()

        with tempfile.TemporaryDirectory() as temporary_directory:
            topofit.WORKSPACE = Path(temporary_directory)
            connection = RecordingConnection(sources)
            config = {"parameters": {
                "sendoriginal": True, "tfdevice": "cpu", "tfflatpatches": True,
                "tfpatchregion": "wang2015:visual",
            }}
            with mock.patch.object(topofit, "run_topofit_workflow", side_effect=_run_mock_workflow):
                topofit.process(connection, config, metadata=None)

        outputs = [image for batch in connection.image_batches for image in batch]
        by_series = {}
        for image in outputs:
            by_series.setdefault(int(image.image_series_index), []).append(image)
        self.assertEqual(len(by_series), 5)

        ordered_metas = [
            ismrmrd.Meta.deserialize(by_series[idx][0].attribute_string)
            for idx in sorted(by_series)
        ]
        orig_meta, surf_meta, patch_meta, roi_meta, table_meta = ordered_metas
        self.assertTrue(orig_meta["SeriesDescription"].endswith("_original"))
        self.assertLessEqual(len(orig_meta["SeriesDescription"]), 64)
        self.assertNotIn("SequenceDescriptionAdditional", orig_meta)
        orig_minihead = base64.b64decode(orig_meta["IceMiniHead"]).decode("latin-1")
        self.assertIn("750 \u00b5m iso", orig_minihead)
        self.assertNotIn("\ufffd", orig_minihead)
        self.assertTrue(orig_minihead.rstrip().endswith("}"))
        self.assertIn(f'"{orig_meta["SOPInstanceUID"]}"', orig_minihead)
        self.assertNotIn(source_sop_uid, orig_minihead)
        self.assertEqual(orig_meta["NumberInSeries"], "1")
        self.assertIn('<ParamLong."NumberInSeries">  { 1 }', orig_minihead)

        expected = (
            (surf_meta, "_topofit_surf", "TopoFit_surf", "TOPOFIT_SURF"),
            (patch_meta, "_topofit_patches", "TopoFit_patches", "TOPOFIT_PATCHES"),
            (roi_meta, "_topofit_ROI_visual", "TopoFit_ROI_visual", "TOPOFIT_ROI"),
        )
        slice0_sop_uids = {orig_meta["SOPInstanceUID"]}
        for meta, suffix, additional, token in expected:
            self.assertTrue(meta["SeriesDescription"].endswith(suffix), meta["SeriesDescription"])
            self.assertLessEqual(len(meta["SeriesDescription"]), 64)
            self.assertEqual(meta["SequenceDescription"], meta["SeriesDescription"])
            self.assertEqual(meta["SequenceDescriptionAdditional"], additional)
            self.assertEqual(meta["ImageTypeValue3"], "M")
            self.assertEqual(meta["ImageTypeValue4"], token)
            self.assertEqual(meta["NumberInSeries"], "1")
            slice0_sop_uids.add(meta["SOPInstanceUID"])
            decoded = base64.b64decode(meta["IceMiniHead"]).decode("latin-1")
            # Appended fields stay strictly inside the root XProtocol closing brace.
            self.assertTrue(decoded.rstrip().endswith("}"), decoded[-80:])
            # Empty SequenceDescriptionAdditional replaced in place without duplication.
            self.assertEqual(decoded.count('<ParamString."SequenceDescriptionAdditional">'), 1)
            self.assertIn("750 \u00b5m iso", decoded)
            self.assertIn(f'"{meta["SeriesDescription"]}"', decoded)
            self.assertIn(f'"{additional}"', decoded)
            self.assertIn(f'"{meta["SeriesInstanceUID"]}"', decoded)
            self.assertIn(f'"{meta["SOPInstanceUID"]}"', decoded)
            self.assertNotIn(source_sop_uid, decoded)
            self.assertIn(f'"{meta["SeriesNumberRangeNameUID"]}"', decoded)
            self.assertIn(f'{{ "{token}" }}', decoded)
            self.assertIn('<ParamLong."NumberInSeries">  { 1 }', decoded)
            self.assertIn('<ParamLong."SliceNo">  { 0 }', decoded)
        # All 4 source-grid outputs of slice 0 must have distinct SOPInstanceUIDs.
        self.assertEqual(len(slice0_sop_uids), 4)
        self.assertNotIn(source_sop_uid, slice0_sop_uids)

        self.assertEqual(table_meta["SeriesDescription"], "TopoFit_table")
        self.assertEqual(table_meta["SequenceDescriptionAdditional"], "TopoFit_table")
        self.assertNotIn("IceMiniHead", table_meta)
        self.assertEqual(
            len({meta["SeriesNumberRangeNameUID"] for meta in ordered_metas}),
            5,
        )
        self.assertEqual(topofit._region_series_label("wang2015:V1"), "ROI_V1")
        self.assertEqual(topofit._region_series_label("aparc:caudalanteriorcingulate"), "ROI")
        self.assertEqual(topofit._region_series_label("aparc:lobe-occipital"), "ROI_occipital")

    def test_mp2rage_protocol_name_with_uni_den_cannot_bypass_fail_closed(self):
        images = (
            _mrd_volume(
                series_description="T1_MP2RAGE_INV1",
                protocol_name="T1_MP2RAGE_UNI_DEN",
                series_index=5,
            )
            + _mrd_volume(
                series_description="T1_MP2RAGE_INV2",
                protocol_name="T1_MP2RAGE_UNI_DEN",
                series_index=6,
            )
            + _mrd_volume(
                series_description="T1_MP2RAGE_UNI",
                protocol_name="T1_MP2RAGE_UNI_DEN",
                series_index=7,
            )
        )
        connection = RecordingConnection(images)
        topofit.process(connection, {"parameters": {"sendoriginal": True}}, metadata=None)

        self.assertTrue(connection.closed)
        self.assertEqual(connection.image_batches, [])
        errors = [
            message
            for level, message in connection.logs
            if level == constants.MRD_LOGGING_ERROR
        ]
        self.assertEqual(len(errors), 1)
        self.assertIn("no UNI-DEN contrast", errors[0])

    def test_mp2rage_ignores_free_text_comments_and_reads_minihead_paramarray(self):
        import base64

        # 1) INV1 with free-text ImageComments mentioning UNI-DEN must fail closed.
        inv1_with_comment = _mrd_volume(
            series_description="T1_MP2RAGE",
            protocol_name="T1_MP2RAGE",
            series_index=5,
        )
        for image in inv1_with_comment:
            meta = ismrmrd.Meta.deserialize(image.attribute_string)
            meta["ImageTypeValue4"] = "INV1"
            meta["ImageComments"] = "Export UNI-DEN for offline processing"
            image.attribute_string = meta.serialize()
        connection = RecordingConnection(inv1_with_comment)
        topofit.process(connection, {"parameters": {"sendoriginal": True}}, metadata=None)
        self.assertEqual(connection.image_batches, [])
        self.assertIn("no UNI-DEN contrast", connection.logs[-1][1])

        # 2) Valid UNI-DEN whose contrast is present only in embedded ParamArray."ImageTypeValue4".
        minihead_uniden = (
            "<XProtocol>\r\n"
            '<ParamMap."DICOM">\r\n'
            "{\r\n"
            '  <ParamArray."ImageTypeValue4">\r\n'
            "  {\r\n"
            "    <DefaultSize> 1\r\n"
            '    { "UNI_DEN" }\r\n'
            "  }\r\n"
            "}\r\n"
            "</XProtocol>\r\n"
        )
        encoded = base64.b64encode(minihead_uniden.encode("utf-8")).decode("ascii")
        valid_uniden = _mrd_volume(
            series_description="T1_MP2RAGE",
            protocol_name="T1_MP2RAGE",
            series_index=6,
        )
        for image in valid_uniden:
            meta = ismrmrd.Meta.deserialize(image.attribute_string)
            meta["IceMiniHead"] = encoded
            image.attribute_string = meta.serialize()
        selected = topofit._select_anatomical_input_images(inv1_with_comment + valid_uniden)
        self.assertEqual(len(selected), len(valid_uniden))
        self.assertEqual({int(img.image_series_index) for img in selected}, {6})

    def test_minihead_dicom_parammap_crlf_arrays_mixed_encoding_and_slice_counters(self):
        import base64

        minihead_crlf = (
            "<XProtocol>\r\n"
            '<ParamMap."DICOM">\r\n'
            "{\r\n"
            '  <ParamString."SequenceDescription"> { "src {a} ""quoted""" }\r\n'
            '  <ParamString."ProtocolComment"> { "750 \u00b5m iso" }\r\n'
            '  <ParamArray."ImageTypeValue3">\r\n'
            "  {\r\n"
            "    <DefaultSize> 1\r\n"
            '    { "M" }\r\n'
            "  }\r\n"
            '  <ParamArray."ImageTypeValue4">\r\n'
            "  {\r\n"
            "    <DefaultSize> 2\r\n"
            '    { "NORM" }\r\n'
            '    { "UNI_DEN" }\r\n'
            "  }\r\n"
            "}\r\n"
            "</XProtocol>\r\n"
        )
        sources = _mrd_volume(shape=(16, 16, 2), series_description="MP2RAGE_\u03b1_UNI_DEN")
        encoded = base64.b64encode(minihead_crlf.encode("latin-1")).decode("ascii")
        for idx, image in enumerate(sources):
            head = image.getHead()
            head.slice = 42 + idx
            image.setHead(head)
            meta = ismrmrd.Meta.deserialize(image.attribute_string)
            meta["IceMiniHead"] = encoded
            meta["IsmrmrdSliceNo"] = str(42 + idx)
            meta["SliceNo"] = str(42 + idx)
            image.attribute_string = meta.serialize()

        # Restamped original keeps slice header and all slice counters synchronized.
        originals = topofit._clone_original_series(sources, series_index=20)
        orig_meta0 = ismrmrd.Meta.deserialize(originals[0].attribute_string)
        self.assertEqual(originals[0].slice, 0)
        self.assertEqual(originals[0].image_index, 1)
        self.assertEqual(orig_meta0["SliceNo"], "0")
        self.assertEqual(orig_meta0["IsmrmrdSliceNo"], "0")
        self.assertEqual(orig_meta0["NumberInSeries"], "1")
        orig_mh = base64.b64decode(orig_meta0["IceMiniHead"]).decode("latin-1")
        self.assertIn("750 \u00b5m iso", orig_mh)
        # Inserted tags must land inside <ParamMap."DICOM">, before </XProtocol>.
        self.assertLess(orig_mh.index('<ParamLong."IsmrmrdSliceNo">'), orig_mh.index("</XProtocol>"))
        self.assertTrue(orig_mh.rstrip().endswith("</XProtocol>"))

        # Derived stamping replaces CRLF ParamArray tokens cleanly and handles non-Latin-1 Meta.
        derived = ismrmrd.Image.from_array(np.array(sources[0].data, copy=True), transpose=False)
        topofit._stamp_output(
            derived,
            sources[0],
            21,
            0,
            topofit._new_series_uid(),
            "MP2RAGE_\u03b1_UNI_DEN_topofit_surf",
            ["PYTHON", "BRAINNET", "TOPOFIT", "SURFACE_QC"],
            topofit.RESEARCH_WARNING,
            sequence_description_additional="TopoFit_surf",
            product_token="TOPOFIT_SURF",
            update_sequence_identity=True,
        )
        derived_meta = ismrmrd.Meta.deserialize(derived.attribute_string)
        derived_mh = base64.b64decode(derived_meta["IceMiniHead"]).decode("latin-1")
        self.assertIn("750 \u00b5m iso", derived_mh)
        self.assertNotIn('{ "UNI_DEN" }', derived_mh)
        self.assertNotIn('{ "NORM" }', derived_mh)
        self.assertIn('{ "TOPOFIT_SURF" }', derived_mh)
        self.assertIn("<DefaultSize> 1", derived_mh)
        # Quoted string containing '}' and '""' was replaced cleanly without leaving '}b' corruption.
        self.assertNotIn("quoted", derived_mh)
        # Existing ParamArray."ImageTypeValue3" was updated in place without adding a ParamString duplicate,
        # and CRLF line endings were preserved throughout (zero bare LF).
        self.assertNotIn('<ParamString."ImageTypeValue3">', derived_mh)
        self.assertNotIn("\n", derived_mh.replace("\r\n", ""))
        self.assertLess(derived_mh.index('<ParamString."SequenceDescriptionAdditional">'), derived_mh.index("</XProtocol>"))
        self.assertTrue(derived_mh.rstrip().endswith("</XProtocol>"))

    def test_mp2rage_sendoriginal_survives_topofit_failure(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            topofit.WORKSPACE = Path(temporary_directory)
            images = (
                _mrd_volume(series_description="T1_MP2RAGE_INV1", protocol_name="T1_MP2RAGE", series_index=5)
                + _mrd_volume(series_description="T1_MP2RAGE_INV2", protocol_name="T1_MP2RAGE", series_index=6)
                + _mrd_volume(series_description="T1_MP2RAGE_UNI", protocol_name="T1_MP2RAGE", series_index=7)
                + _mrd_volume(series_description="T1_MP2RAGE_UNI_DEN", protocol_name="T1_MP2RAGE", series_index=8)
            )
            connection = RecordingConnection(images)
            with mock.patch.object(
                topofit, "run_topofit_workflow", side_effect=RuntimeError("TopoFit failed")
            ):
                topofit.process(connection, {"parameters": {"sendoriginal": True}}, metadata=None)

        self.assertTrue(connection.closed)
        outputs = [image for batch in connection.image_batches for image in batch]
        by_series = {}
        for image in outputs:
            by_series.setdefault(int(image.image_series_index), []).append(image)
        self.assertEqual(len(by_series), 4)
        descriptions = [
            ismrmrd.Meta.deserialize(by_series[idx][0].attribute_string)["SeriesDescription"]
            for idx in sorted(by_series)
        ]
        self.assertEqual(
            descriptions,
            [
                "T1_MP2RAGE_INV1_original",
                "T1_MP2RAGE_INV2_original",
                "T1_MP2RAGE_UNI_original",
                "T1_MP2RAGE_UNI_DEN_original",
            ],
        )

    def test_uid_grouping_separates_reused_indices_merges_concatenations_and_preserves_phase(self):
        # 1) Two distinct INV1/INV2 series reusing the SAME image_series_index=5
        #    and identical description/token, differing only by SeriesInstanceUID.
        dup_a = _mrd_volume(series_description="T1_MP2RAGE_INV1", protocol_name="T1_MP2RAGE", series_index=5)
        dup_b = _mrd_volume(series_description="T1_MP2RAGE_INV1", protocol_name="T1_MP2RAGE", series_index=5)
        for image in dup_a:
            m = ismrmrd.Meta.deserialize(image.attribute_string)
            m["SeriesInstanceUID"] = "1.2.3.100"
            image.attribute_string = m.serialize()
        for image in dup_b:
            m = ismrmrd.Meta.deserialize(image.attribute_string)
            m["SeriesInstanceUID"] = "1.2.3.200"
            image.attribute_string = m.serialize()

        # 2) One UNI-DEN volume split across two Siemens concatenations (series 6 & 7)
        #    sharing one SeriesInstanceUID, where only the first half carries optional
        #    ImageTypeValue4 and SeriesDescription (second half falls back to SequenceDescription).
        uni_den = _mrd_volume(series_description="T1_MP2RAGE_UNI_DEN", protocol_name="T1_MP2RAGE", series_index=6)
        for idx, image in enumerate(uni_den):
            head = image.getHead()
            head.image_series_index = 6 if idx < 4 else 7
            image.setHead(head)
            m = ismrmrd.Meta.deserialize(image.attribute_string)
            m["SeriesInstanceUID"] = "1.2.3.300"
            m["SequenceDescription"] = "tfl3d1_16ns_UNI_DEN"
            if idx < 4:
                m["ImageTypeValue4"] = "UNI_DEN"
            else:
                del m["SeriesDescription"]
            image.attribute_string = m.serialize()

        # 3) Non-magnitude (phase) companion series.
        phase = _mrd_volume(series_description="T1_MP2RAGE_PHASE", protocol_name="T1_MP2RAGE", series_index=8)
        phase_pixels = [np.array(image.data, copy=True) for image in phase]
        for image in phase:
            head = image.getHead()
            head.image_type = ismrmrd.IMTYPE_PHASE
            image.setHead(head)
            m = ismrmrd.Meta.deserialize(image.attribute_string)
            m["SeriesInstanceUID"] = "1.2.3.400"
            image.attribute_string = m.serialize()

        run_shapes = []

        def spy_workflow(input_path, run_dir, options):
            run_shapes.append(nib.load(str(input_path)).shape)
            return _run_mock_workflow(input_path, run_dir, options)

        with tempfile.TemporaryDirectory() as temporary_directory:
            topofit.WORKSPACE = Path(temporary_directory)
            connection = RecordingConnection(dup_a + dup_b + uni_den + phase)
            with mock.patch.object(topofit, "run_topofit_workflow", side_effect=spy_workflow):
                topofit.process(
                    connection,
                    {"parameters": {"sendoriginal": True, "tfdevice": "cpu"}},
                    metadata=None,
                )

        errors = [
            message for level, message in connection.logs if level == constants.MRD_LOGGING_ERROR
        ]
        self.assertEqual(errors, [])
        # Concatenated UNI-DEN merged into ONE 8-slice volume for TopoFit; phase not processed.
        self.assertEqual(run_shapes, [(24, 20, 8)])

        outputs = [image for batch in connection.image_batches for image in batch]
        by_series = {}
        for image in outputs:
            by_series.setdefault(int(image.image_series_index), []).append(image)
        # 4 original series (dup_a, dup_b, merged uni_den, phase) + 1 derived surf series = 5.
        self.assertEqual(len(by_series), 5)
        metas = [
            ismrmrd.Meta.deserialize(by_series[idx][0].attribute_string)
            for idx in sorted(by_series)
        ]
        self.assertEqual(len({meta["SeriesInstanceUID"] for meta in metas}), 5)
        self.assertEqual(len({meta["SeriesNumberRangeNameUID"] for meta in metas}), 5)
        # Verify the phase companion kept IMTYPE_PHASE, geometry, and exact pixels.
        phase_series = next(
            imgs for imgs in by_series.values()
            if ismrmrd.Meta.deserialize(imgs[0].attribute_string)["SeriesDescription"]
            == "T1_MP2RAGE_PHASE_original"
        )
        self.assertEqual(len(phase_series), 8)
        for index, (returned, expected_pixels) in enumerate(zip(phase_series, phase_pixels)):
            self.assertEqual(returned.image_type, ismrmrd.IMTYPE_PHASE)
            self.assertEqual(returned.image_index, index + 1)
            np.testing.assert_array_equal(returned.data, expected_pixels)

    def test_mrd_affine_uses_image_center_and_reconstructed_pixel_directions(self):
        images = _mrd_volume()
        _, _, affine = topofit._mrd_series_to_nifti(images)

        np.testing.assert_allclose(affine[:3, 0], (0.0, -1.0, 0.0))
        np.testing.assert_allclose(affine[:3, 1], (1.0, 0.0, 0.0))
        np.testing.assert_allclose(
            nib.affines.apply_affine(affine, (11.5, 9.5, 0.0)),
            (0.0, 0.0, 0.0),
        )

    def test_mrd_series_rejects_duplicate_slice_positions(self):
        images = _mrd_volume()
        for image in images:
            header = image.getHead()
            header.position[:] = (0.0, 0.0, 0.0)
            image.setHead(header)

        with self.assertRaisesRegex(ValueError, "duplicate or unresolved"):
            topofit._mrd_series_to_nifti(images)


if __name__ == "__main__":
    unittest.main()
