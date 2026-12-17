import ast
import base64
import copy
import json
import re
from pathlib import Path

import numpy as np


RECIPE_DIR = Path(__file__).resolve().parent
WRAPPER_PATH = RECIPE_DIR / "musclemap.py"
OPENRECON_LABEL_PATH = RECIPE_DIR / "OpenReconLabel.json"


def _load_runtime_helpers_for_test(function_names=None, assignments=()):
    tree = ast.parse(WRAPPER_PATH.read_text())
    helper_nodes = [
        node
        for node in tree.body
        if isinstance(node, (ast.Assign, ast.FunctionDef, ast.ClassDef))
    ]

    class FakeMrdHelper:
        @staticmethod
        def extract_minihead_string_param(minihead_text, name):
            return '{ "mrdhelper_artifact'

        @staticmethod
        def get_json_config_param(config, key, default=None, type=None):
            if isinstance(config, str):
                try:
                    config = json.loads(config)
                except Exception:
                    return default
            if not isinstance(config, dict):
                return default
            params = config.get("parameters")
            source = params if isinstance(params, dict) else config
            return source.get(key, default)

        @staticmethod
        def get_meta_value(meta, key):
            return meta.get(key)

        @staticmethod
        def extract_minihead_bool_param(minihead_text, name):
            return False

    class FakeMeta(dict):
        def serialize(self):
            return json.dumps(dict(self))

        @staticmethod
        def deserialize(value):
            if isinstance(value, FakeMeta):
                return FakeMeta(value)
            if isinstance(value, dict):
                return FakeMeta(value)
            return FakeMeta(json.loads(value or "{}"))

    class FakeHead:
        def __init__(self, image_series_index=1, image_index=9, slice=8):
            self.image_series_index = image_series_index
            self.image_index = image_index
            self.slice = slice
            self.matrix_size = [8, 8, 1]
            self.field_of_view = [8.0, 8.0, 1.0]
            self.position = [3.0, 4.0, 5.0]
            self.read_dir = [0.0, 1.0, 0.0]
            self.phase_dir = [1.0, 0.0, 0.0]
            self.slice_dir = [0.0, 0.0, -1.0]
            self.average = 3
            self.contrast = 0
            self.phase = 4
            self.repetition = 5
            self.set = 6
            self.image_type = 1
            self.measurement_uid = 1
            self.acquisition_time_stamp = 0

    class FakeImage:
        def __init__(self, data):
            self.data = np.array(data, copy=True)
            self.data_type = 2
            self._head = FakeHead()
            self.image_series_index = self._head.image_series_index
            self.image_type = self._head.image_type
            self.average = self._head.average
            self.contrast = self._head.contrast
            self.phase = self._head.phase
            self.repetition = self._head.repetition
            self.set = self._head.set
            self.attribute_string = "{}"

        @staticmethod
        def from_array(data, transpose=False):
            return FakeImage(data)

        def setHead(self, head):
            self._head = copy.deepcopy(head)
            self.image_series_index = self._head.image_series_index
            self.image_type = self._head.image_type
            self.average = self._head.average
            self.contrast = self._head.contrast
            self.phase = self._head.phase
            self.repetition = self._head.repetition
            self.set = self._head.set

        def getHead(self):
            return self._head

    class FakeAcquisition:
        pass

    class FakeWaveform:
        pass

    class FakeIsmrmrd:
        Image = FakeImage
        Meta = FakeMeta
        Acquisition = FakeAcquisition
        Waveform = FakeWaveform
        DATATYPE_USHORT = 1
        DATATYPE_SHORT = 2
        DATATYPE_FLOAT = 5
        DATATYPE_CXFLOAT = 7
        DATATYPE_CXDOUBLE = 8
        IMTYPE_COMPLEX = 2
        IMTYPE_MAGNITUDE = 1

    class FakeConstants:
        MRD_LOGGING_ERROR = "ERROR"

    namespace = {
        "base64": base64,
        "constants": FakeConstants,
        "copy": copy,
        "csv": __import__("csv"),
        "glob": __import__("glob"),
        "ismrmrd": FakeIsmrmrd,
        "json": json,
        "logging": type(
            "Logger",
            (),
            {
                "INFO": 20,
                "debug": staticmethod(lambda *args, **kwargs: None),
                "error": staticmethod(lambda *args, **kwargs: None),
                "info": staticmethod(lambda *args, **kwargs: None),
                "log": staticmethod(lambda *args, **kwargs: None),
                "warning": staticmethod(lambda *args, **kwargs: None),
            },
        ),
        "mrdhelper": FakeMrdHelper,
        "np": np,
        "os": __import__("os"),
        "re": re,
        "shutil": __import__("shutil"),
        "subprocess": __import__("subprocess"),
        "traceback": __import__("traceback"),
        "uuid": __import__("uuid"),
    }
    ast.fix_missing_locations(ast.Module(body=helper_nodes, type_ignores=[]))
    exec(
        compile(ast.Module(body=helper_nodes, type_ignores=[]), str(WRAPPER_PATH), "exec"),
        namespace,
    )
    namespace["FakeHead"] = FakeHead
    namespace["FakeImage"] = FakeImage
    namespace["FakeMeta"] = FakeMeta
    return namespace


def _encoded_minihead(
    series_name="source_W",
    series_uid="1.2.3",
    series_group="source_group",
    image_type_value4="WATER",
):
    minihead = f"""
<ParamMap."DICOM">
{{
  <ParamString."SeriesDescription"> {{ "{series_name}" }}
  <ParamString."SequenceDescription"> {{ "{series_name}" }}
  <ParamString."ProtocolName"> {{ "{series_name}" }}
  <ParamString."SeriesNumberRangeNameUID"> {{ "{series_group}" }}
  <ParamString."SeriesInstanceUID"> {{ "{series_uid}" }}
  <ParamString."SOPInstanceUID"> {{ "{series_uid}.5.8" }}
  <ParamString."ImageType"> {{ "ORIGINAL\\PRIMARY\\DIXON\\{image_type_value4}" }}
  <ParamString."ImageTypeValue3"> {{ "DIXON" }}
  <ParamArray."ImageTypeValue4">
  {{
    {{ "{image_type_value4}" }}
  }}
  <ParamLong."Actual3DImagePartNumber"> {{ 8 }}
  <ParamLong."AnatomicalPartitionNo"> {{ 8 }}
  <ParamLong."AnatomicalSliceNo"> {{ 8 }}
  <ParamLong."ChronSliceNo"> {{ 8 }}
  <ParamLong."NumberInSeries"> {{ 9 }}
  <ParamLong."ProtocolSliceNumber"> {{ 8 }}
  <ParamLong."SliceNo"> {{ 8 }}
}}
</ParamMap>
"""
    return base64.b64encode(minihead.encode("utf-8")).decode("ascii")


def test_openrecon_label_exposes_dixon_segmentation_checkboxes_with_opposed_default():
    label = json.loads(OPENRECON_LABEL_PATH.read_text())
    parameters = {parameter["id"]: parameter for parameter in label["parameters"]}

    # The Siemens OpenRecon UI accepts at most 14 parameter entries.
    assert len(label["parameters"]) <= 14

    expected_defaults = {
        "segmentwater": False,
        "segmentinphase": False,
        "segmentopposedphase": True,
        "segmentfat": False,
    }

    for parameter_id, default in expected_defaults.items():
        assert parameters[parameter_id]["type"] == "boolean"
        assert parameters[parameter_id]["default"] is default

    assert "metricsregion" not in parameters
    assert "segmentationcolormap" not in parameters
    assert [value["id"] for value in parameters["bodyregion"]["values"]] == [
        "wholebody",
        "abdomen",
        "forearm",
        "pelvis",
        "thigh",
        "leg",
    ]
    assert (
        label["general"]["regulatory_information"]["udi"]
        == "(01)00860000171212(21)VERSION_WILL_BE_REPLACED_BY_SCRIPT"
    )


def test_openrecon_label_collapses_metrics_outputs_into_one_choice():
    label = json.loads(OPENRECON_LABEL_PATH.read_text())
    parameters = {parameter["id"]: parameter for parameter in label["parameters"]}

    assert "computemetrics" not in parameters
    assert "metricsburnseries" not in parameters
    assert "metricsincomments" not in parameters
    assert "metricsinminihead" not in parameters

    metrics_output = parameters["metricsoutput"]
    assert metrics_output["type"] == "choice"
    assert metrics_output["default"] == "all"
    assert [value["id"] for value in metrics_output["values"]] == [
        "all",
        "dicom",
        "comments",
        "minihead",
        "metadata",
        "none",
    ]


def test_metrics_output_choice_maps_to_runtime_outputs_and_preserves_legacy_configs():
    helpers = _load_runtime_helpers_for_test(
        [
            "_as_config_bool",
            "_config_parameters",
            "_first_non_empty_text",
            "_get_config_bool",
            "_normalize_metrics_output_mode",
            "_resolve_metrics_output_config",
        ],
        assignments=[
            "metricsOutputModeAliases",
            "metricsOutputModeDefault",
            "metricsOutputModeFlags",
        ],
    )

    all_outputs = helpers["_resolve_metrics_output_config"](
        {"parameters": {"metricsoutput": "all"}}
    )
    assert all_outputs["compute_metrics"] is True
    assert all_outputs["metrics_burn_series"] is True
    assert all_outputs["metrics_in_comments"] is True
    assert all_outputs["metrics_in_minihead"] is True

    metadata_only = helpers["_resolve_metrics_output_config"](
        {"parameters": {"metricsoutput": "metadata"}}
    )
    assert metadata_only["compute_metrics"] is True
    assert metadata_only["metrics_burn_series"] is False
    assert metadata_only["metrics_in_comments"] is True
    assert metadata_only["metrics_in_minihead"] is True

    no_outputs = helpers["_resolve_metrics_output_config"](
        {"parameters": {"metricsoutput": "none"}}
    )
    assert no_outputs["compute_metrics"] is False
    assert no_outputs["metrics_burn_series"] is False
    assert no_outputs["metrics_in_comments"] is False
    assert no_outputs["metrics_in_minihead"] is False

    legacy_outputs = helpers["_resolve_metrics_output_config"](
        {
            "parameters": {
                "computemetrics": False,
                "metricsburnseries": False,
                "metricsincomments": True,
                "metricsinminihead": False,
            }
        }
    )
    assert legacy_outputs["mode"] == "legacy"
    assert legacy_outputs["compute_metrics"] is True
    assert legacy_outputs["metrics_burn_series"] is False
    assert legacy_outputs["metrics_in_comments"] is True
    assert legacy_outputs["metrics_in_minihead"] is False


def test_metrics_label_transform_restores_original_ids_for_anatomy_lookup():
    helpers = _load_runtime_helpers_for_test(
        [
            "_metrics_label_scale_name",
            "_metrics_segmentation_labels_for_lookup",
            "_restore_musclemap_label_values",
            "_transform_musclemap_label_values",
        ],
    )

    original_labels = np.array(
        [
            [0, 1101, 1102],
            [1120, 1121, 1122],
        ],
        dtype=np.int64,
    )

    transformed_labels = helpers["_transform_musclemap_label_values"](original_labels)
    np.testing.assert_array_equal(
        transformed_labels,
        np.array(
            [
                [0, 331, 332],
                [336, 337, 338],
            ],
            dtype=np.int64,
        ),
    )

    np.testing.assert_array_equal(
        helpers["_restore_musclemap_label_values"](transformed_labels),
        original_labels,
    )
    np.testing.assert_array_equal(
        helpers["_metrics_segmentation_labels_for_lookup"](transformed_labels, True),
        original_labels,
    )
    np.testing.assert_array_equal(
        helpers["_metrics_segmentation_labels_for_lookup"](original_labels, False),
        original_labels,
    )
    assert helpers["_metrics_label_scale_name"](True) == "original"
    assert helpers["_metrics_label_scale_name"](False) == "native"


def test_model_version_selection_uses_baked_wholebody_and_regional_versions(monkeypatch):
    helpers = _load_runtime_helpers_for_test(
        ["_resolve_musclemap_model_version"],
        assignments=[
            "muscleMapWholebodyModelVersionEnv",
        ],
    )
    monkeypatch.setenv("MUSCLEMAP_WHOLEBODY_MODEL_VERSION", "1.4")
    monkeypatch.setenv("MUSCLEMAP_ABDOMEN_MODEL_VERSION", "0.0")
    monkeypatch.setenv("MUSCLEMAP_LEG_MODEL_VERSION", "0.0")

    assert helpers["_resolve_musclemap_model_version"]("wholebody") == "1.4"
    assert helpers["_resolve_musclemap_model_version"]("abdomen") == "0.0"
    assert helpers["_resolve_musclemap_model_version"]("leg") == "0.0"


def test_musclemap_commands_pass_an_explicit_baked_model_version(monkeypatch):
    helpers = _load_runtime_helpers_for_test(
        [
            "_build_mm_extract_metrics_command",
            "_build_mm_segment_command",
            "_resolve_musclemap_model_version",
        ],
        assignments=[
            "mmSegmentInputPath",
            "muscleMapWholebodyModelVersionEnv",
        ],
    )
    monkeypatch.setenv("MUSCLEMAP_WHOLEBODY_MODEL_VERSION", "1.4")
    monkeypatch.setenv("MUSCLEMAP_ABDOMEN_MODEL_VERSION", "0.0")
    helpers["_mm_segment_supports_option"] = lambda *names: True

    segment_command = helpers["_build_mm_segment_command"]("wholebody", "auto", 50)
    assert segment_command[segment_command.index("--model_version") + 1] == "1.4"

    metrics_command = helpers["_build_mm_extract_metrics_command"](
        method="average",
        region="abdomen",
        components=None,
        segmentation_path="/opt/input_dseg.nii.gz",
        input_image_path="/opt/input.nii.gz",
        output_dir="/tmp/musclemap_metrics",
    )
    assert metrics_command[metrics_command.index("--model_version") + 1] == "0.0"


def test_label_transform_is_limited_to_wholebody_model_labels():
    helpers = _load_runtime_helpers_for_test(
        ["_resolve_label_transform"],
    )

    assert helpers["_resolve_label_transform"]("wholebody", True) is True
    assert helpers["_resolve_label_transform"]("wholebody", False) is False
    assert helpers["_resolve_label_transform"]("abdomen", True) is False
    assert helpers["_resolve_label_transform"]("leg", True) is False


def test_dixon_segmentation_selection_defaults_to_opposed_phase_and_supports_multi_select():
    helpers = _load_runtime_helpers_for_test(
        [
            "_as_config_bool",
            "_config_parameters",
            "_first_non_empty_text",
            "_format_selected_dixon_image_types",
            "_get_config_bool",
            "_resolve_selected_dixon_image_types",
        ],
        assignments=[
            "dixonImageTypeDefaultSelections",
            "dixonImageTypeDisplayOrder",
            "dixonImageTypeParameterIds",
        ],
    )

    assert helpers["_resolve_selected_dixon_image_types"]({}) == {"OPPOSED_PHASE"}
    assert helpers["_format_selected_dixon_image_types"]({"OPPOSED_PHASE"}) == "OPPOSED_PHASE"

    selected = helpers["_resolve_selected_dixon_image_types"](
        {
            "parameters": {
                "segmentwater": True,
                "segmentinphase": False,
                "segmentopposedphase": True,
                "segmentfat": True,
            }
        }
    )

    assert selected == {"WATER", "OPPOSED_PHASE", "FAT"}


def test_dixon_image_type_resolution_handles_siemens_opposed_phase_aliases():
    helpers = _load_runtime_helpers_for_test(
        [
            "_canonical_dixon_image_type",
            "_decode_ice_minihead",
            "_extract_dicom_image_type_values",
            "_extract_minihead_array_tokens",
            "_first_non_empty_text",
            "_get_dicom_image_type_value",
            "_get_meta_text",
            "_is_dixon_scan",
            "_meta_text_values",
            "_resolve_dixon_image_type",
        ],
        assignments=[
            "dixonImageTypeAliases",
        ],
    )

    for raw_value in ("OUT_PHASE", "OPP_PHASE", "Opposed Phase", "opposed-phase"):
        assert helpers["_canonical_dixon_image_type"](raw_value) == "OPPOSED_PHASE"
    assert helpers["_canonical_dixon_image_type"](["NORM", "DIS2D", "OUT_PHASE"]) == "OPPOSED_PHASE"

    meta = helpers["FakeMeta"](
        {
            "ImageTypeValue3": "DIXON",
            "ImageTypeValue4": "OUT_PHASE",
        }
    )

    assert helpers["_resolve_dixon_image_type"](meta) == "OPPOSED_PHASE"
    assert helpers["_is_dixon_scan"]("DIXON", "OPPOSED_PHASE") is True


def test_segmentation_display_label_uses_source_dixon_contrast_from_minihead():
    helpers = _load_runtime_helpers_for_test(
        [
            "_build_segmentation_image_label",
            "_canonical_dixon_image_type",
            "_decode_ice_minihead",
            "_extract_dicom_image_type_values",
            "_extract_minihead_array_tokens",
            "_first_non_empty_text",
            "_format_dixon_image_label",
            "_get_dicom_image_type_value",
            "_get_meta_text",
            "_meta_text_values",
            "_resolve_dixon_image_type",
            "_resolve_source_dixon_image_type_token",
        ],
        assignments=[
            "dixonImageTypeAliases",
            "muscleMapDisplayLabel",
        ],
    )

    water_meta = helpers["FakeMeta"](
        {
            "IceMiniHead": _encoded_minihead(image_type_value4="WATER"),
        }
    )
    opposed_meta = helpers["FakeMeta"](
        {
            "IceMiniHead": _encoded_minihead(
                series_name="source_OPP",
                series_group="source_group",
                image_type_value4="OUT_PHASE",
            ),
        }
    )

    water_token = helpers["_resolve_source_dixon_image_type_token"](water_meta)
    opposed_token = helpers["_resolve_source_dixon_image_type_token"](opposed_meta)

    assert water_token == "WATER"
    assert helpers["_format_dixon_image_label"](water_token) == "Water"
    assert helpers["_build_segmentation_image_label"](water_token) == "Musclemap_Water"
    assert opposed_token == "OUT_PHASE"
    assert helpers["_format_dixon_image_label"](opposed_token) == "Opposed_Phase"
    assert (
        helpers["_build_segmentation_image_label"](opposed_token)
        == "Musclemap_Opposed_Phase"
    )


def test_segmentation_input_decision_uses_selected_dixon_checkboxes():
    helpers = _load_runtime_helpers_for_test(
        [
            "_canonical_dixon_image_type",
            "_decode_ice_minihead",
            "_extract_dicom_image_type_values",
            "_extract_minihead_array_tokens",
            "_first_non_empty_text",
            "_get_dicom_image_type_value",
            "_get_meta_text",
            "_is_dixon_scan",
            "_is_magnitude_image",
            "_meta_text_values",
            "_resolve_dixon_image_type",
            "_resolve_segmentation_input_decision",
        ],
        assignments=[
            "dixonImageTypeAliases",
        ],
    )

    image = helpers["FakeImage"](np.zeros((1, 2, 2), dtype=np.int16))
    image.image_type = helpers["ismrmrd"].IMTYPE_MAGNITUDE

    water_meta = helpers["FakeMeta"](
        {
            "DicomImageType": "ORIGINAL\\PRIMARY\\DIXON\\WATER",
            "ImageTypeValue3": "DIXON",
            "ImageTypeValue4": "WATER",
        }
    )
    opposed_meta = helpers["FakeMeta"](
        {
            "DicomImageType": "ORIGINAL\\PRIMARY\\DIXON\\OUT_PHASE",
            "ImageTypeValue3": "DIXON",
            "ImageTypeValue4": "OUT_PHASE",
        }
    )

    default_selection = {"OPPOSED_PHASE"}
    water_decision = helpers["_resolve_segmentation_input_decision"](
        image,
        water_meta,
        default_selection,
    )
    opposed_decision = helpers["_resolve_segmentation_input_decision"](
        image,
        opposed_meta,
        default_selection,
    )

    assert water_decision["dixon_image_type"] == "WATER"
    assert water_decision["should_process"] is False
    assert opposed_decision["dixon_image_type"] == "OPPOSED_PHASE"
    assert opposed_decision["should_process"] is True

    water_selected_decision = helpers["_resolve_segmentation_input_decision"](
        image,
        water_meta,
        {"WATER"},
    )

    assert water_selected_decision["should_process"] is True


def test_minihead_string_parser_prefers_literal_value_over_mrdhelper_artifact():
    helpers = _load_runtime_helpers_for_test(
        [
            "_extract_minihead_string_value",
            "_first_non_empty_text",
        ],
    )
    minihead_text = '<ParamString."ProtocolName">\t{ "Musclemap" }\n'

    assert helpers["_extract_minihead_string_value"](minihead_text, "ProtocolName") == "Musclemap"


def test_patched_minihead_protocol_name_round_trips_for_output_contract():
    helpers = _load_runtime_helpers_for_test(
        [
            "_extract_minihead_array_tokens",
            "_extract_minihead_string_value",
            "_first_non_empty_text",
            "_patch_ice_minihead",
            "_replace_minihead_array_token",
            "_replace_or_append_minihead_array_token",
            "_replace_or_append_minihead_string_param",
            "_sanitize_minihead_param_value",
            "_validate_output_series_contract",
        ],
        assignments=[
            "muscleMapImageTypeToken",
            "reservedScannerSeriesIndices",
            "segmentSourceGeometryImageTypeValue4",
        ],
    )
    minihead_text = """
<XProtocol>
<ParamMap."DICOM">
{
  <ParamString."SequenceDescription"> { "source_W" }
  <ParamString."SeriesNumberRangeNameUID"> { "source_W" }
  <ParamString."SeriesInstanceUID"> { "1.2.3" }
  <ParamString."ImageType"> { "DERIVED\\PRIMARY\\DIXON\\WATER" }
  <ParamArray."ImageTypeValue4">
  {
    { "NORM" }
    { "WATER" }
    { "DIS3D" }
    { "DIS2D" }
  }
}
</XProtocol>
"""

    patched_musclemap, changed_musclemap = helpers["_patch_ice_minihead"](
        minihead_text,
        parent_sequence="Musclemap",
        parent_grouping="source_Musclemap",
        series_instance_uid="2.25.1",
        source_type_token="WATER",
        target_type_token="MUSCLEMAP",
        target_display_token="MUSCLEMAP",
        target_image_type_value3="M",
    )
    patched_metrics, changed_metrics = helpers["_patch_ice_minihead"](
        minihead_text,
        parent_sequence="Musclemap_Metrics",
        parent_grouping="source_Musclemap_Metrics",
        series_instance_uid="2.25.2",
        source_type_token="WATER",
        target_type_token="METRICS",
        target_display_token="METRICS",
        target_image_type_value3="M",
    )

    assert changed_musclemap
    assert changed_metrics
    assert helpers["_extract_minihead_string_value"](patched_musclemap, "ProtocolName") == "Musclemap"
    assert helpers["_extract_minihead_string_value"](patched_metrics, "ProtocolName") == "Musclemap_Metrics"
    assert helpers["_extract_minihead_string_value"](
        patched_musclemap, "SeriesNumberRangeNameUID"
    ) == "source_Musclemap"
    assert helpers["_extract_minihead_string_value"](
        patched_metrics, "SeriesNumberRangeNameUID"
    ) == "source_Musclemap_Metrics"
    assert helpers["_extract_minihead_string_value"](patched_musclemap, "SeriesInstanceUID") == "2.25.1"
    assert helpers["_extract_minihead_string_value"](patched_metrics, "SeriesInstanceUID") == "2.25.2"
    assert helpers["_extract_minihead_string_value"](
        patched_musclemap,
        "ImageType",
    ) == "DERIVED\\PRIMARY\\M\\MUSCLEMAP"

    input_summary = [
        {
            "role": "WATER",
            "image_series_index": 1,
            "series_instance_uid": "1.2.3",
        }
    ]
    output_summary = [
        {
            "role": "MUSCLEMAP",
            "image_series_index": 2,
            "series_instance_uid": "2.25.1",
            "meta_series_instance_uid": "2.25.1",
            "minihead_series_instance_uid": helpers["_extract_minihead_string_value"](
                patched_musclemap, "SeriesInstanceUID"
            ),
            "series_grouping": "source_Musclemap",
            "meta_series_grouping": "source_Musclemap",
            "minihead_series_grouping": helpers["_extract_minihead_string_value"](
                patched_musclemap, "SeriesNumberRangeNameUID"
            ),
            "meta_protocol_name": "Musclemap",
            "minihead_protocol_name": helpers["_extract_minihead_string_value"](
                patched_musclemap, "ProtocolName"
            ),
        },
        {
            "role": "METRICS",
            "image_series_index": 3,
            "series_instance_uid": "2.25.2",
            "meta_series_instance_uid": "2.25.2",
            "minihead_series_instance_uid": helpers["_extract_minihead_string_value"](
                patched_metrics, "SeriesInstanceUID"
            ),
            "series_grouping": "source_Musclemap_Metrics",
            "meta_series_grouping": "source_Musclemap_Metrics",
            "minihead_series_grouping": helpers["_extract_minihead_string_value"](
                patched_metrics, "SeriesNumberRangeNameUID"
            ),
            "meta_protocol_name": "Musclemap_Metrics",
            "minihead_protocol_name": helpers["_extract_minihead_string_value"](
                patched_metrics, "ProtocolName"
            ),
        },
    ]

    helpers["_validate_output_series_contract"](output_summary, input_summary)


def test_original_restamp_preserves_source_native_geometry_and_processing_identity():
    helpers = _load_runtime_helpers_for_test(
        [
            "_as_image_list",
            "_build_derived_series_instance_uid",
            "_build_derived_sop_instance_uid",
            "_build_image_volume_key",
            "_build_passthrough_output_identity",
            "_clone_mrd_image",
            "_copy_meta",
            "_decode_ice_minihead",
            "_encode_ice_minihead",
            "_extract_dicom_image_type_values",
            "_extract_minihead_array_tokens",
            "_extract_minihead_long_value",
            "_extract_minihead_string_value",
            "_first_non_empty_text",
            "_get_dicom_image_type_value",
            "_get_first_meta_int",
            "_get_meta_text",
            "_ensure_minihead_long_param",
            "_ensure_original_storage_meta",
            "_meta_text_values",
            "_normalize_original_meta_image_type_value3",
            "_normalize_original_minihead_image_type_value3",
            "_original_passthrough_meta",
            "_original_storage_fields",
            "_patch_ice_minihead",
            "_patch_original_ice_minihead",
            "_patch_output_minihead_storage",
            "_output_meta",
            "_replace_minihead_array_token",
            "_replace_or_append_minihead_array_token",
            "_replace_or_append_minihead_long_param",
            "_replace_or_append_minihead_string_param",
            "_resolve_source_series_identity",
            "_restamp_passthrough_images",
            "_sanitize_minihead_param_value",
            "_set_meta_scalar",
            "_set_output_storage_meta",
            "_stamp_original_image",
            "_stamp_output_header",
            "_stamp_output_image",
            "_strip_dixon_series_suffix",
            "_strip_source_parent_refs",
        ],
        assignments=[
            "originalImageTypeValue3",
            "scannerPartitionIndex",
            "singlePartitionScannerFields",
            "sourceParentReferenceMetaKeys",
            "sourceParentReferenceMetaPrefixes",
        ],
    )

    image = helpers["FakeImage"](np.zeros((1, 2, 2), dtype=np.int16))
    image.getHead().image_series_index = 1
    image.getHead().image_index = 9
    image.getHead().slice = 8
    image.attribute_string = helpers["FakeMeta"](
        {
            "SeriesDescription": "source_W",
            "SequenceDescription": "source_W",
            "ProtocolName": "source_W",
            "SeriesInstanceUID": "1.2.3",
            "SOPInstanceUID": "1.2.3.5.8",
            "SeriesNumberRangeNameUID": "source_group",
            "ImageTypeValue4": "WATER",
            "SequenceDescriptionAdditional": "source_extra",
            "PSSeriesInstanceUID": "source-parent",
            "ReferencedImageSequence.Item.SOPInstanceUID": "referenced-source",
            "IceMiniHead": _encoded_minihead(),
        }
    ).serialize()

    restamped = helpers["_restamp_passthrough_images"]([image], "ORIGINAL", 2)

    assert image.getHead().image_series_index == 1
    assert len(restamped) == 1
    output = restamped[0]
    output_meta = helpers["FakeMeta"].deserialize(output.attribute_string)
    minihead = helpers["_decode_ice_minihead"](output_meta)

    assert output.getHead().image_series_index == 2
    assert output.image_series_index == 2
    assert output.getHead().image_index == 9
    assert output.getHead().slice == 8
    assert output.getHead().contrast == 0
    assert output_meta["SeriesDescription"] == "source_W"
    assert output_meta["SequenceDescription"] == "source_W"
    assert output_meta["ProtocolName"] == "source_W"
    assert output_meta["SeriesNumberRangeNameUID"] == "source_group_original_Water"
    assert output_meta["SeriesInstanceUID"].startswith("2.25.")
    assert output_meta["SeriesInstanceUID"] != "1.2.3"
    assert output_meta["SOPInstanceUID"].startswith("2.25.")
    assert output_meta["SOPInstanceUID"] != "1.2.3.5.8"
    assert "ImageType" not in output_meta
    assert output_meta["ImageTypeValue3"] == "M"
    assert output_meta["ImageTypeValue4"] == "WATER"
    assert "DicomImageType" not in output_meta
    assert output_meta["SequenceDescriptionAdditional"] == "source_extra"
    assert output_meta["Keep_image_geometry"] == 1
    assert output_meta["Actual3DImagePartNumber"] == "0"
    assert output_meta["AnatomicalPartitionNo"] == "0"
    assert output_meta["AnatomicalSliceNo"] == "8"
    assert output_meta["ChronSliceNo"] == "8"
    assert output_meta["NumberInSeries"] == "9"
    assert output_meta["ProtocolSliceNumber"] == "8"
    assert output_meta["SliceNo"] == "8"
    assert output_meta["IsmrmrdSliceNo"] == "8"
    assert "PSSeriesInstanceUID" not in output_meta
    assert "ReferencedImageSequence.Item.SOPInstanceUID" not in output_meta
    assert helpers["_extract_minihead_string_value"](minihead, "SeriesDescription") == "source_W"
    assert helpers["_extract_minihead_string_value"](minihead, "SequenceDescription") == "source_W"
    assert helpers["_extract_minihead_string_value"](minihead, "ProtocolName") == "source_W"
    assert helpers["_extract_minihead_string_value"](
        minihead,
        "SeriesNumberRangeNameUID",
    ) == "source_group_original_Water"
    assert helpers["_extract_minihead_string_value"](
        minihead,
        "SeriesInstanceUID",
    ) == output_meta["SeriesInstanceUID"]
    assert helpers["_extract_minihead_string_value"](
        minihead,
        "SOPInstanceUID",
    ) == output_meta["SOPInstanceUID"]
    assert helpers["_extract_minihead_string_value"](
        minihead,
        "ImageType",
    ) == "ORIGINAL\\PRIMARY\\DIXON\\WATER"
    assert helpers["_extract_minihead_string_value"](minihead, "ImageTypeValue3") == "M"
    assert helpers["_extract_minihead_array_tokens"](minihead, "ImageTypeValue4") == ["WATER"]
    assert helpers["_extract_minihead_long_value"](minihead, "Actual3DImagePartNumber") == 0
    assert helpers["_extract_minihead_long_value"](minihead, "AnatomicalPartitionNo") == 0
    assert helpers["_extract_minihead_long_value"](minihead, "SliceNo") == 8
    assert helpers["_extract_minihead_long_value"](minihead, "NumberInSeries") == 9


def test_segmentation_stamp_uses_2d_source_geometry_identity():
    helpers = _load_runtime_helpers_for_test(
        [
            "_build_derived_sop_instance_uid",
            "_copy_meta",
            "_decode_ice_minihead",
            "_encode_ice_minihead",
            "_extract_dicom_image_type_values",
            "_extract_minihead_array_tokens",
            "_extract_minihead_long_value",
            "_extract_minihead_string_value",
            "_first_non_empty_text",
            "_format_exam_data_role_sequential_number",
            "_get_dicom_image_type_value",
            "_get_meta_text",
            "_meta_text_values",
            "_minihead_string_literal",
            "_normalise_identity_tokens",
            "_patch_ice_minihead",
            "_patch_output_minihead_storage",
            "_patch_segment_postprocessing_ice_minihead",
            "_remove_minihead_array_param",
            "_remove_minihead_string_param",
            "_replace_minihead_array_token",
            "_replace_or_append_minihead_array_token",
            "_replace_or_append_minihead_array_tokens",
            "_replace_or_append_minihead_long_param",
            "_replace_or_append_minihead_raw_string_param",
            "_replace_or_append_minihead_string_param",
            "_sanitize_minihead_param_value",
            "_segment_postprocessing_child_role",
            "_set_meta_scalar",
            "_set_output_storage_meta",
            "_stamp_output_header",
            "_stamp_output_image",
            "_strip_scanner_write_unsafe_meta",
            "_strip_scanner_write_unsafe_minihead",
            "_strip_source_parent_refs",
            "_output_meta",
        ],
        assignments=[
            "muscleMapImageTypeToken",
            "scannerPartitionIndex",
            "scannerWriteUnsafeMetaKeys",
            "segmentPostProcessingChildRoleMetaKey",
            "segmentPostProcessingMetaKey",
            "segmentSourceGeometryImageType",
            "segmentSourceGeometryImageTypeValue4",
            "segmentSourceGeometryMetaKey",
            "sourceGroupHeaderFields",
            "sourceParentReferenceMetaKeys",
            "sourceParentReferenceMetaPrefixes",
        ],
    )

    output = helpers["FakeImage"](np.ones((1, 2, 2), dtype=np.int16))
    output_header = output.getHead()
    output_header.image_series_index = 1
    output_header.image_index = 9
    output_header.slice = 8
    output_header.average = 3
    output_header.contrast = 4
    output_header.phase = 5
    output_header.repetition = 6
    output_header.set = 7
    source_meta = helpers["FakeMeta"](
        {
            "SeriesDescription": "source_W",
            "SequenceDescription": "source_W",
            "ProtocolName": "source_W",
            "SeriesInstanceUID": "1.2.3",
            "SOPInstanceUID": "1.2.3.5.8",
            "SeriesNumberRangeNameUID": "source_group",
            "ImageType": "ORIGINAL\\PRIMARY\\DIXON\\WATER",
            "ImageTypeValue3": "DIXON",
            "ImageTypeValue4": "WATER",
            "DicomImageType": "ORIGINAL\\PRIMARY\\DIXON\\WATER",
            "IceMiniHead": _encoded_minihead(),
        }
    )
    output_identity = {
        "series_description": "Musclemap",
        "sequence_description": "Musclemap",
        "sequence_description_additional": "Water",
        "grouping": "source_group_Musclemap_Water",
        "series_instance_uid": "2.25.42",
    }

    helpers["_stamp_output_image"](
        output,
        output_header,
        source_meta,
        output_identity,
        2,
        0,
        helpers["muscleMapImageTypeToken"],
        ["OPENRECON", "MUSCLEMAP", "SEGMENT_SOURCE_GEOMETRY"],
        image_comment="Musclemap_Water",
        source_type_token="WATER",
        extra_meta={"Keep_image_geometry": "1"},
        source_geometry_segment=True,
    )

    meta = helpers["FakeMeta"].deserialize(output.attribute_string)
    minihead = helpers["_decode_ice_minihead"](meta)

    assert output.getHead().image_series_index == 2
    assert output.image_series_index == 2
    assert output.getHead().image_index == 1
    assert output.getHead().slice == 0
    assert output.getHead().average == 0
    assert output.getHead().contrast == 0
    assert output.getHead().phase == 0
    assert output.getHead().repetition == 0
    assert output.getHead().set == 0
    assert meta["DataRole"] == "Segmentation"
    assert meta["SeriesDescription"] == "Musclemap"
    assert meta["SequenceDescription"] == "Musclemap"
    assert meta["SequenceDescriptionAdditional"] == "Water"
    assert meta["SeriesNumberRangeNameUID"] == "source_group_Musclemap_Water"
    assert meta["ImageType"] == helpers["segmentSourceGeometryImageType"]
    assert meta["DicomImageType"] == helpers["segmentSourceGeometryImageType"]
    assert "ImageTypeValue3" not in meta
    assert meta["ImageTypeValue4"] == helpers["segmentSourceGeometryImageTypeValue4"]
    assert meta["Keep_image_geometry"] == "1"
    assert meta[helpers["segmentSourceGeometryMetaKey"]] == "1"
    assert meta[helpers["segmentOutputGeometryMetaKey"]] == "2d"
    assert helpers["segmentPostProcessingMetaKey"] not in meta
    assert helpers["segmentPostProcessingChildRoleMetaKey"] not in meta
    assert "ExamDataRole" not in meta
    assert "LUTFileName" not in meta
    assert "DIXON" not in meta["ImageType"]
    assert "WATER" not in meta["ImageType"]
    assert helpers["_extract_minihead_string_value"](
        minihead,
        "ImageType",
    ) == helpers["segmentSourceGeometryImageType"]
    assert helpers["_extract_minihead_string_value"](
        minihead,
        "SequenceDescriptionAdditional",
    ) == "Water"
    assert helpers["_extract_minihead_string_value"](
        minihead,
        "SeriesNumberRangeNameUID",
    ) == "source_group_Musclemap_Water"
    assert '<ParamString."ImageTypeValue3">' not in minihead
    assert helpers["_extract_minihead_array_tokens"](minihead, "ImageTypeValue3") == []
    assert helpers["_extract_minihead_array_tokens"](
        minihead,
        "ImageTypeValue4",
    ) == [helpers["segmentSourceGeometryImageTypeValue4"]]
    assert "ExamDataRole" not in minihead
    assert helpers["_extract_minihead_long_value"](minihead, "Actual3DImagePartNumber") == 0
    assert helpers["_extract_minihead_long_value"](minihead, "AnatomicalPartitionNo") == 0
    assert helpers["_extract_minihead_long_value"](minihead, "SliceNo") == 0
    assert helpers["_extract_minihead_long_value"](minihead, "NumberInSeries") == 1


def test_metrics_report_image_matches_openreconi2iexample_explicit_volume_contract():
    helpers = _load_runtime_helpers_for_test(
        [
            "_as_image_list",
            "_build_derived_series_identity",
            "_build_derived_series_instance_uid",
            "_build_derived_sop_instance_uid",
            "_build_metrics_column_groups",
            "_build_metrics_report_images",
            "_chunk_list",
            "_copy_meta",
            "_decode_ice_minihead",
            "_explicit_header_geometry_meta",
            "_extract_dicom_image_type_values",
            "_extract_minihead_array_tokens",
            "_extract_minihead_long_value",
            "_extract_minihead_string_value",
            "_find_metrics_label_field",
            "_first_non_empty_text",
            "_format_meta_vector",
            "_format_metric_value",
            "_get_dicom_image_type_value",
            "_get_first_meta_int",
            "_get_meta_text",
            "_header_geometry_meta",
            "_header_vector",
            "_meta_text_values",
            "_metrics_fieldnames",
            "_metrics_rows",
            "_orient_metrics_report_page",
            "_output_meta",
            "_pil_text_size",
            "_render_metrics_report_pages",
            "_set_header_sequence_field",
            "_set_meta_scalar",
            "_set_output_storage_meta",
            "_stamp_output_header",
            "_stamp_output_image",
            "_strip_scanner_write_unsafe_meta",
            "_strip_source_parent_refs",
            "_truncate_text_to_width",
            "_validate_output_series_contract",
            "_validate_output_storage_contract",
        ],
        assignments=[
            "mmMetricsMethod",
            "muscleMapImageTypeToken",
            "reservedScannerSeriesIndices",
            "scannerPartitionIndex",
            "scannerWriteUnsafeMetaKeys",
            "segmentSourceGeometryImageTypeValue4",
            "singlePartitionScannerFields",
            "sourceGroupHeaderFields",
            "sourceParentReferenceMetaKeys",
            "sourceParentReferenceMetaPrefixes",
        ],
    )
    source_header = helpers["FakeHead"]()
    source_meta = helpers["FakeMeta"](
        {
            "SeriesDescription": "source_W",
            "SequenceDescription": "source_W",
            "ProtocolName": "source_W",
            "SeriesNumberRangeNameUID": "source_group",
            "SeriesInstanceUID": "1.2.3",
            "SOPInstanceUID": "1.2.3.4",
            "ImageType": "ORIGINAL\\PRIMARY\\DIXON\\WATER",
            "ImageTypeValue4": "WATER",
            "IceMiniHead": _encoded_minihead(),
        }
    )
    metrics_result = {
        "fieldnames": ["label", "mean", "volume_ml"],
        "rows": [
            {"label": "muscle", "mean": "42.0", "volume_ml": "1.25"},
        ],
        "method": "average",
        "region": "wholebody",
        "csv_path": "/tmp/metrics.csv",
    }

    report_images = helpers["_build_metrics_report_images"](
        metrics_result=metrics_result,
        source_headers=[source_header],
        source_meta=[source_meta],
        metrics_series_index=7,
        source_series_identity={
            "series_description": "source_W",
            "parent_grouping": "source_group",
            "series_instance_uid": "1.2.3",
        },
        source_type_token="WATER",
        metrics_comment="MuscleMap metrics summary",
        metrics_minihead_text="minihead metrics should not be copied",
        include_minihead_metrics=True,
        report_spacing=2.5,
    )

    assert len(report_images) == 1
    report_image = report_images[0]
    report_header = report_image.getHead()
    report_meta = helpers["FakeMeta"].deserialize(report_image.attribute_string)

    assert report_image.image_series_index == 7
    assert report_header.image_series_index == 7
    assert report_header.image_index == 1
    assert report_header.slice == 0
    assert list(report_header.matrix_size) == [768, 768, 1]
    assert list(report_header.field_of_view) == [768.0, 768.0, 1.0]
    assert list(report_header.position) == [0.0, 0.0, 0.0]
    assert list(report_header.read_dir) == [1.0, 0.0, 0.0]
    assert list(report_header.phase_dir) == [0.0, 1.0, 0.0]
    assert list(report_header.slice_dir) == [0.0, 0.0, 1.0]
    assert report_meta["DataRole"] == "Segmentation"
    assert report_meta["ImageProcessingHistory"] == ["PYTHON", "OPENRECON_METRICS"]
    assert report_meta["SeriesDescription"] == "source_W_Musclemap_Water_Metrics"
    assert report_meta["SequenceDescription"] == "source_W_Musclemap_Water_Metrics"
    assert report_meta["ProtocolName"] == "source_W_Musclemap_Water_Metrics"
    assert report_meta["SeriesNumberRangeNameUID"] == "source_group_Musclemap_Water_Metrics"
    assert report_meta["SequenceDescriptionAdditional"] == "openrecon"
    assert report_meta["MetricsContrast"] == "Water"
    assert report_meta["ImageType"] == "DERIVED\\PRIMARY\\M\\METRICS"
    assert report_meta["ImageTypeValue4"] == "METRICS"
    assert report_meta["Keep_image_geometry"] == "0"
    assert report_meta["partition_count"] == "1"
    assert report_meta["slice_count"] == "1"
    assert report_meta["NumberOfSlices"] == "1"
    assert report_meta["ImagesInAcquisition"] == "1"
    assert report_meta["MetricsRows"] == "1"
    assert report_meta["ImageRowDir"] == [
        "1.000000000000000000",
        "0.000000000000000000",
        "0.000000000000000000",
    ]
    assert report_meta["ImageColumnDir"] == [
        "0.000000000000000000",
        "1.000000000000000000",
        "0.000000000000000000",
    ]
    assert report_meta["ImageSliceNormDir"] == [
        "0.000000000000000000",
        "0.000000000000000000",
        "1.000000000000000000",
    ]
    assert report_meta["SlicePosLightMarker"] == [
        "0.000000000000000000",
        "0.000000000000000000",
        "0.000000000000000000",
    ]
    assert "IceMiniHead" not in report_meta
    assert int(np.max(np.asarray(report_image.data))) > 0
    orientation_probe = np.zeros((4, 5), dtype=np.uint16)
    orientation_probe[0, 0] = 1
    orientation_probe[1, 4] = 2
    oriented_probe = helpers["_orient_metrics_report_page"](orientation_probe)
    assert oriented_probe[-1, -1] == 1
    assert oriented_probe[-2, 0] == 2

    helpers["_validate_output_series_contract"](
        [
            {
                "role": "METRICS",
                "image_series_index": 7,
                "series_instance_uid": report_meta["SeriesInstanceUID"],
                "meta_series_instance_uid": report_meta["SeriesInstanceUID"],
                "minihead_series_instance_uid": "N/A",
                "series_grouping": report_meta["SeriesNumberRangeNameUID"],
                "meta_series_grouping": report_meta["SeriesNumberRangeNameUID"],
                "minihead_series_grouping": "N/A",
                "meta_protocol_name": report_meta["ProtocolName"],
                "minihead_protocol_name": "N/A",
            }
        ],
        [
            {
                "role": "WATER",
                "image_series_index": 1,
                "series_instance_uid": "1.2.3",
            }
        ],
    )
    helpers["_validate_output_storage_contract"]([report_image])


def test_metrics_series_allocator_prefers_openreconi2iexample_index_when_available():
    helpers = _load_runtime_helpers_for_test(
        [
            "ConnectionSeriesAllocator",
            "_first_non_empty_text",
            "_json_log_default",
            "_log_json_event",
        ],
        assignments=[
            "metricsSeriesIndex",
        ],
    )

    allocator = helpers["ConnectionSeriesAllocator"](
        observed_indices={1},
        reserved_indices={99},
    )
    assert allocator.allocate("MUSCLEMAP") == 2
    assert allocator.allocate(
        "METRICS",
        preferred_index=helpers["metricsSeriesIndex"],
    ) == helpers["metricsSeriesIndex"]
    assert allocator.allocate(
        "METRICS",
        preferred_index=helpers["metricsSeriesIndex"],
    ) == helpers["metricsSeriesIndex"] + 1

    collision_allocator = helpers["ConnectionSeriesAllocator"](
        observed_indices={helpers["metricsSeriesIndex"]},
        reserved_indices={99},
    )
    assert collision_allocator.allocate(
        "METRICS",
        preferred_index=helpers["metricsSeriesIndex"],
    ) == helpers["metricsSeriesIndex"] + 1


def test_output_series_contract_rejects_restamped_role_input_index_reuse():
    helpers = _load_runtime_helpers_for_test(
        [
            "_first_non_empty_text",
            "_validate_output_series_contract",
        ],
        assignments=[
            "muscleMapImageTypeToken",
            "reservedScannerSeriesIndices",
            "segmentSourceGeometryImageTypeValue4",
        ],
    )
    input_summary = [
        {
            "role": "WATER",
            "image_series_index": 1,
            "series_instance_uid": "1.2.3",
        }
    ]
    output_summary = [
        {
            "role": "WATER",
            "image_series_index": 1,
            "series_instance_uid": "2.25.4",
            "meta_series_instance_uid": "2.25.4",
            "minihead_series_instance_uid": "2.25.4",
            "meta_series_grouping": "source_original",
            "minihead_series_grouping": "source_original",
            "meta_protocol_name": "source_original",
            "minihead_protocol_name": "source_original",
        }
    ]

    try:
        helpers["_validate_output_series_contract"](output_summary, input_summary)
    except ValueError as exc:
        assert "output role WATER reuses input image_series_index 1" in str(exc)
    else:
        raise AssertionError("Expected validator to reject input image_series_index reuse")


def test_output_storage_contract_rejects_duplicate_scanner_storage_key():
    helpers = _load_runtime_helpers_for_test(
        [
            "_as_image_list",
            "_decode_ice_minihead",
            "_extract_minihead_long_value",
            "_extract_minihead_string_value",
            "_first_non_empty_text",
            "_get_first_meta_int",
            "_get_meta_text",
            "_validate_output_storage_contract",
        ],
        assignments=[
            "scannerPartitionIndex",
            "singlePartitionScannerFields",
        ],
    )
    images = [
        helpers["FakeImage"](np.zeros((1, 2, 2), dtype=np.int16)),
        helpers["FakeImage"](np.ones((1, 2, 2), dtype=np.int16)),
    ]
    for image in images:
        image.attribute_string = helpers["FakeMeta"](
            {
                "SeriesInstanceUID": "2.25.4",
                "SOPInstanceUID": "2.25.4.1",
                "Actual3DImagePartNumber": "0",
                "AnatomicalPartitionNo": "0",
                "SliceNo": "8",
                "ChronSliceNo": "8",
                "NumberInSeries": "9",
            }
        ).serialize()

    try:
        helpers["_validate_output_storage_contract"](images)
    except ValueError as exc:
        assert "duplicates scanner storage key" in str(exc)
    else:
        raise AssertionError("Expected validator to reject duplicate scanner storage key")


def test_output_storage_contract_rejects_nonzero_partition_counters():
    helpers = _load_runtime_helpers_for_test(
        [
            "_as_image_list",
            "_decode_ice_minihead",
            "_extract_minihead_long_value",
            "_extract_minihead_string_value",
            "_first_non_empty_text",
            "_get_first_meta_int",
            "_get_meta_text",
            "_validate_output_storage_contract",
        ],
        assignments=[
            "scannerPartitionIndex",
            "singlePartitionScannerFields",
        ],
    )
    image = helpers["FakeImage"](np.zeros((1, 2, 2), dtype=np.int16))
    image.attribute_string = helpers["FakeMeta"](
        {
            "SeriesInstanceUID": "2.25.4",
            "SOPInstanceUID": "2.25.4.1",
            "Actual3DImagePartNumber": "8",
            "AnatomicalPartitionNo": "8",
            "SliceNo": "8",
            "ChronSliceNo": "8",
            "NumberInSeries": "9",
            "IceMiniHead": _encoded_minihead(),
        }
    ).serialize()

    try:
        helpers["_validate_output_storage_contract"]([image])
    except ValueError as exc:
        message = str(exc)
        assert "scanner partition Meta Actual3DImagePartNumber=8, expected 0" in message
        assert "scanner partition IceMiniHead Actual3DImagePartNumber=8, expected 0" in message
    else:
        raise AssertionError("Expected validator to reject nonzero scanner partition counters")


def test_openrecon_label_exposes_compose_segmentation_checkbox_defaulting_off():
    label = json.loads(OPENRECON_LABEL_PATH.read_text())
    parameters = {parameter["id"]: parameter for parameter in label["parameters"]}

    assert "composesegmentationnativeff" not in parameters
    compose = parameters["composesegmentation"]
    assert compose["type"] == "boolean"
    assert compose["default"] is False
    assert "values" not in compose


def test_resolve_compose_segmentation_mode_reads_checkbox_config():
    helpers = _load_runtime_helpers_for_test(
        [
            "_resolve_compose_segmentation_mode",
            "_get_config_bool",
            "_config_parameters",
            "_as_config_bool",
        ],
        assignments=[
            "composeSegmentationParameterId",
            "composeSegmentationNativeFfParameterId",
            "composeSegmentationModeAliases",
        ],
    )

    resolve = helpers["_resolve_compose_segmentation_mode"]
    assert resolve({}) == "off"
    assert resolve({"composesegmentation": False}) == "off"
    assert resolve({"composesegmentation": "false"}) == "off"
    assert resolve({"composesegmentation": "off"}) == "off"
    assert resolve({"composesegmentation": True}) == "native"
    assert resolve({"composesegmentation": "true"}) == "native"
    assert resolve({"composesegmentation": "native"}) == "native"
    assert resolve({"parameters": {"composesegmentation": "reuse_fat_fraction"}}) == "native"
    assert resolve({"composesegmentation": "restamp"}) == "off"
    # Unknown values degrade to off rather than raising.
    assert resolve({"composesegmentation": "banana"}) == "off"


def test_compose_target_detection_matches_only_fat_fraction():
    helpers = _load_runtime_helpers_for_test(
        [
            "_is_compose_fat_fraction_image",
            "_normalize_dixon_token_text",
            "_decode_ice_minihead",
            "_extract_dicom_image_type_values",
            "_extract_minihead_array_tokens",
            "_get_dicom_image_type_value",
            "_get_meta_text",
            "_first_non_empty_text",
            "_meta_text_values",
        ],
        assignments=["composeFatFractionTokenAliases"],
    )

    fat_fraction = helpers["FakeMeta"](
        {
            "ImageType": "DERIVED\\PRIMARY\\DIXON\\FAT_FRAC",
            "DicomImageType": "DERIVED\\PRIMARY\\DIXON\\FAT_FRAC",
            "IceMiniHead": _encoded_minihead(
                series_name="ff", image_type_value4="FAT_FRAC"
            ),
        }
    )
    water = helpers["FakeMeta"](
        {
            "ImageType": "DERIVED\\PRIMARY\\DIXON\\WATER",
            "DicomImageType": "DERIVED\\PRIMARY\\DIXON\\WATER",
            "IceMiniHead": _encoded_minihead(image_type_value4="WATER"),
        }
    )
    fat = helpers["FakeMeta"](
        {
            "ImageType": "DERIVED\\PRIMARY\\DIXON\\FAT",
            "DicomImageType": "DERIVED\\PRIMARY\\DIXON\\FAT",
            "IceMiniHead": _encoded_minihead(image_type_value4="FAT"),
        }
    )

    # Meta-only multi-value ImageTypeValue4 list, no ImageType/minihead: every
    # token must be inspected, not just the first ("NORM").
    meta_only_multivalue = helpers["FakeMeta"](
        {"ImageTypeValue4": ["NORM", "FAT_FRAC", "DIS3D"]}
    )

    assert helpers["_is_compose_fat_fraction_image"](None, meta_obj=fat_fraction) is True
    assert helpers["_is_compose_fat_fraction_image"](None, meta_obj=meta_only_multivalue) is True
    assert helpers["_is_compose_fat_fraction_image"](None, meta_obj=water) is False
    # The real Fat contrast must not be mistaken for Fat-Fraction.
    assert helpers["_is_compose_fat_fraction_image"](None, meta_obj=fat) is False


def test_compose_stamp_uses_fat_fraction_identity_without_postprocessing_child():
    helpers = _load_runtime_helpers_for_test(
        [
            "_build_derived_sop_instance_uid",
            "_copy_meta",
            "_decode_ice_minihead",
            "_encode_ice_minihead",
            "_extract_dicom_image_type_values",
            "_extract_minihead_array_tokens",
            "_extract_minihead_long_value",
            "_extract_minihead_string_value",
            "_first_non_empty_text",
            "_format_exam_data_role_sequential_number",
            "_get_dicom_image_type_value",
            "_get_meta_text",
            "_meta_text_values",
            "_minihead_string_literal",
            "_normalise_identity_tokens",
            "_patch_ice_minihead",
            "_patch_output_minihead_storage",
            "_patch_segment_postprocessing_ice_minihead",
            "_remove_minihead_array_param",
            "_remove_minihead_string_param",
            "_replace_minihead_array_token",
            "_replace_or_append_minihead_array_token",
            "_replace_or_append_minihead_array_tokens",
            "_replace_or_append_minihead_long_param",
            "_replace_or_append_minihead_raw_string_param",
            "_replace_or_append_minihead_string_param",
            "_sanitize_minihead_param_value",
            "_segment_postprocessing_child_role",
            "_set_meta_scalar",
            "_set_output_storage_meta",
            "_stamp_output_header",
            "_stamp_output_image",
            "_strip_scanner_write_unsafe_meta",
            "_strip_scanner_write_unsafe_minihead",
            "_strip_source_parent_refs",
            "_output_meta",
        ],
        assignments=[
            "composeFatFractionImageType",
            "composeFatFractionTargetImageTypeValue3",
            "composeFatFractionTypeToken",
            "scannerPartitionIndex",
            "scannerWriteUnsafeMetaKeys",
            "segmentPostProcessingChildRoleMetaKey",
            "segmentPostProcessingMetaKey",
            "segmentSourceGeometryMetaKey",
            "sourceGroupHeaderFields",
            "sourceParentReferenceMetaKeys",
            "sourceParentReferenceMetaPrefixes",
        ],
    )

    output = helpers["FakeImage"](np.ones((1, 2, 2), dtype=np.int16))
    output_header = output.getHead()
    output_header.image_series_index = 1
    source_meta = helpers["FakeMeta"](
        {
            "SeriesDescription": "source_W",
            "SequenceDescription": "source_W",
            "ProtocolName": "source_W",
            "SeriesInstanceUID": "1.2.3",
            "SOPInstanceUID": "1.2.3.5.8",
            "SeriesNumberRangeNameUID": "source_group",
            "ImageType": "DERIVED\\PRIMARY\\DIXON\\WATER",
            "ImageTypeValue3": "DIXON",
            "ImageTypeValue4": "WATER",
            "DicomImageType": "DERIVED\\PRIMARY\\DIXON\\WATER",
            "IceMiniHead": _encoded_minihead(),
        }
    )
    compose_identity = {
        "series_description": "Musclemap_FatFraction",
        "sequence_description": "source_W",
        "sequence_description_additional": "Water",
        "grouping": "source_group_FAT_FRAC",
        "series_instance_uid": "2.25.99",
    }

    helpers["_stamp_output_image"](
        output,
        output_header,
        source_meta,
        compose_identity,
        2,
        0,
        helpers["composeFatFractionTypeToken"],
        ["OPENRECON", "MUSCLEMAP", "COMPOSE_AS_FAT_FRACTION"],
        image_comment="Musclemap_Water",
        source_type_token="WATER",
        extra_meta={"Keep_image_geometry": "1"},
        target_image_type_value3=helpers["composeFatFractionTargetImageTypeValue3"],
    )

    meta = helpers["FakeMeta"].deserialize(output.attribute_string)
    minihead = helpers["_decode_ice_minihead"](meta)

    # Routed to the Fat-Fraction Dixon compose channel...
    assert meta["ImageType"] == helpers["composeFatFractionImageType"]
    assert meta["DicomImageType"] == helpers["composeFatFractionImageType"]
    assert meta["ImageTypeValue3"] == "DIXON"
    assert meta["ComplexImageComponent"] == "MAGNITUDE"
    assert meta["DataRole"] == "Image"
    assert meta["SeriesNumberRangeNameUID"] == "source_group_FAT_FRAC"
    assert (
        helpers["_extract_minihead_string_value"](minihead, "ImageType")
        == helpers["composeFatFractionImageType"]
    )
    assert "FAT_FRAC" in helpers["_extract_minihead_array_tokens"](minihead, "ImageTypeValue4")

    # ...and crucially NOT tagged as a post-processing child, which is what
    # excludes the default MuscleMap segmentation from the inline composer.
    assert "ExamDataRole" not in meta
    assert helpers["segmentSourceGeometryMetaKey"] not in meta
    assert helpers["segmentPostProcessingMetaKey"] not in meta
    assert helpers["segmentPostProcessingChildRoleMetaKey"] not in meta
    assert "WATER" not in meta["ImageType"]

    # Scanner storage identity must still be populated for the output contract.
    assert meta["SeriesInstanceUID"] == "2.25.99"
    assert (
        helpers["_extract_minihead_string_value"](minihead, "SeriesInstanceUID")
        == "2.25.99"
    )
    assert helpers["_extract_minihead_long_value"](minihead, "SliceNo") == 0
    assert helpers["_extract_minihead_long_value"](minihead, "NumberInSeries") == 1


def test_resolve_compose_mode_legacy_native_flag_still_enables_native():
    helpers = _load_runtime_helpers_for_test(
        [
            "_resolve_compose_segmentation_mode",
            "_get_config_bool",
            "_config_parameters",
            "_as_config_bool",
        ],
        assignments=[
            "composeSegmentationParameterId",
            "composeSegmentationNativeFfParameterId",
        ],
    )

    resolve = helpers["_resolve_compose_segmentation_mode"]
    assert resolve({}) == "off"
    assert resolve({"composesegmentation": True}) == "native"
    assert resolve({"composesegmentationnativeff": True}) == "native"
    assert resolve(
        {"composesegmentation": True, "composesegmentationnativeff": True}
    ) == "native"


def test_match_ff_carriers_pairs_by_nearest_position_uniquely():
    helpers = _load_runtime_helpers_for_test(
        [
            "_match_ff_carriers_to_segmentation",
            "_project_position_along_axis",
            "_header_vector",
        ],
    )

    def carrier_at(z):
        image = helpers["FakeImage"](np.zeros((1, 1, 2, 2), dtype=np.int16))
        image.getHead().position = [0.0, 0.0, float(z)]
        return image

    carriers = [carrier_at(0.0), carrier_at(10.0), carrier_at(20.0)]
    # Request positions out of order; each must map to its nearest unused carrier.
    matched = helpers["_match_ff_carriers_to_segmentation"](
        [19.6, 0.2, 9.9],
        carriers,
        [0.0, 0.0, 1.0],
    )
    assert matched[0] is carriers[2]
    assert matched[1] is carriers[0]
    assert matched[2] is carriers[1]


def test_build_native_ff_compose_images_reuses_carrier_identity_and_swaps_pixels():
    helpers = _load_runtime_helpers_for_test(
        [
            "_build_native_ff_compose_images",
            "_patch_native_ff_compose_display_identity",
            "_match_ff_carriers_to_segmentation",
            "_project_position_along_axis",
            "_header_vector",
            "_copy_meta",
            "_set_meta_scalar",
            "_get_first_meta_int",
            "_is_native_ff_compose_image",
            "_decode_ice_minihead",
            "_encode_ice_minihead",
            "_extract_minihead_string_value",
            "_replace_or_append_minihead_string_param",
            "_sanitize_minihead_param_value",
            "_first_non_empty_text",
        ],
        assignments=["composeNativeFfMarkerMetaKey", "muscleMapDisplayLabel"],
    )

    def carrier_at(z):
        image = helpers["FakeImage"](np.zeros((1, 1, 2, 2), dtype=np.int16))
        head = image.getHead()
        head.position = [0.0, 0.0, float(z)]
        head.image_series_index = 3
        image.attribute_string = helpers["FakeMeta"](
            {
                "ImageType": "DERIVED\\PRIMARY\\DIXON\\FAT_FRAC",
                "SeriesInstanceUID": f"1.2.840.ff.{int(z)}",
                "SeriesNumberRangeNameUID": "wb_2ptFF",
                "IceMiniHead": _encoded_minihead(
                    series_name="wb_2ptFF",
                    series_uid=f"1.2.840.ff.{int(z)}",
                    series_group="wb_2ptFF",
                    image_type_value4="FAT_FRAC",
                ),
            }
        ).serialize()
        return image

    carriers = [carrier_at(0.0), carrier_at(1.0)]
    # label_data shape [y, x, 1, 1, n]; slice 0 all 7, slice 1 all 9.
    label_data = np.zeros((2, 2, 1, 1, 2), dtype=np.int16)
    label_data[..., 0] = 7
    label_data[..., 1] = 9
    output_slice_records = [
        {"projected_position": 0.0},
        {"projected_position": 1.0},
    ]

    images = helpers["_build_native_ff_compose_images"](
        label_data,
        [carrier.getHead() for carrier in carriers],
        output_slice_records,
        [0.0, 0.0, 1.0],
        carriers,
        "Musclemap_Water",
        display_identity={
            "series_description": "Musclemap",
            "sequence_description": "Musclemap",
            "sequence_description_additional": "Opposed_Phase",
            "grouping": "wb_Musclemap_Opposed_Phase",
        },
    )

    assert images is not None and len(images) == 2

    meta0 = helpers["FakeMeta"].deserialize(images[0].attribute_string)
    # Routing-critical Fat-Fraction identity preserved.
    assert meta0["ImageType"] == "DERIVED\\PRIMARY\\DIXON\\FAT_FRAC"
    assert meta0["SeriesInstanceUID"] == "1.2.840.ff.0"
    # Scanner-visible display naming is MuscleMap, not the reused 2ptFF carrier.
    assert meta0["SeriesDescription"] == "Musclemap"
    assert meta0["SequenceDescription"] == "Musclemap"
    assert meta0["ProtocolName"] == "Musclemap"
    assert meta0["SeriesNumberRangeNameUID"] == "wb_Musclemap_Opposed_Phase"
    assert meta0["SequenceDescriptionAdditional"] == "Opposed_Phase"
    minihead0 = helpers["_decode_ice_minihead"](meta0)
    assert helpers["_extract_minihead_string_value"](minihead0, "SeriesDescription") == "Musclemap"
    assert helpers["_extract_minihead_string_value"](minihead0, "SequenceDescription") == "Musclemap"
    assert helpers["_extract_minihead_string_value"](minihead0, "ProtocolName") == "Musclemap"
    assert helpers["_extract_minihead_string_value"](
        minihead0,
        "SeriesNumberRangeNameUID",
    ) == "wb_Musclemap_Opposed_Phase"
    assert helpers["_extract_minihead_string_value"](minihead0, "SeriesInstanceUID") == "1.2.840.ff.0"
    # Marked + exempt from the derived-output contract checks.
    assert helpers["_get_first_meta_int"](meta0, [helpers["composeNativeFfMarkerMetaKey"]]) == 1
    assert helpers["_is_native_ff_compose_image"](images[0]) is True
    assert meta0["ImageComment"] == "Musclemap_Water"
    # Pixel data was swapped for the segmentation labels.
    assert np.all(np.asarray(images[0].data) == 7)
    assert np.all(np.asarray(images[1].data) == 9)


def test_build_native_ff_compose_images_falls_back_when_no_carrier_for_each_slice():
    helpers = _load_runtime_helpers_for_test(
        [
            "_build_native_ff_compose_images",
            "_match_ff_carriers_to_segmentation",
            "_project_position_along_axis",
            "_header_vector",
            "_copy_meta",
            "_set_meta_scalar",
            "_get_first_meta_int",
            "_first_non_empty_text",
        ],
        assignments=["composeNativeFfMarkerMetaKey"],
    )

    # Two segmentation slices but only one carrier -> cannot build a full series.
    only_carrier = helpers["FakeImage"](np.zeros((1, 1, 2, 2), dtype=np.int16))
    only_carrier.getHead().position = [0.0, 0.0, 0.0]
    label_data = np.zeros((2, 2, 1, 1, 2), dtype=np.int16)
    output_slice_records = [
        {"projected_position": 0.0},
        {"projected_position": 1.0},
    ]

    result = helpers["_build_native_ff_compose_images"](
        label_data,
        [only_carrier.getHead()],
        output_slice_records,
        [0.0, 0.0, 1.0],
        [only_carrier],
        "Musclemap_Water",
    )
    assert result is None

    # No carriers at all -> also a clean fallback.
    assert helpers["_build_native_ff_compose_images"](
        label_data,
        [],
        output_slice_records,
        [0.0, 0.0, 1.0],
        [],
        "Musclemap_Water",
    ) is None


def _encoded_3d_dixon_minihead(
    series_name,
    series_uid,
    series_group,
    image_type_value4,
    partition_index,
    number_in_series,
    *,
    protocol_name=None,
    include_exam_data_role=False,
):
    protocol_name = protocol_name or series_name
    exam_role_line = (
        '  <ParamString."ExamDataRole"> { "<DataRole Version=""DR2.0""><Categories><Category Name=""SequentialNumber""><CategoryEntry>99</CategoryEntry></Category></Categories></DataRole>" }\n'
        if include_exam_data_role
        else ""
    )
    minihead = (
        "<XProtocol>\n"
        '<ParamMap."DICOM">\n'
        "{\n"
        f'  <ParamString."SequenceDescription"> {{ "{series_name}" }}\n'
        f'  <ParamString."ProtocolName"> {{ "{protocol_name}" }}\n'
        f'  <ParamString."SeriesNumberRangeNameUID"> {{ "{series_group}" }}\n'
        f'  <ParamString."SeriesInstanceUID"> {{ "{series_uid}" }}\n'
        f'  <ParamString."SOPInstanceUID"> {{ "{series_uid}.{number_in_series}" }}\n'
        f'  <ParamString."ImageType"> {{ "DERIVED\\\\PRIMARY\\\\DIXON\\\\{image_type_value4}" }}\n'
        '  <ParamString."ImageTypeValue3"> { "DIXON" }\n'
        '  <ParamArray."ImageTypeValue4">\n'
        "  {\n"
        f'    {{ "{image_type_value4}" }}\n'
        "  }\n"
        f"{exam_role_line}"
        f'  <ParamLong."Actual3DImagePartNumber"> {{ {partition_index} }}\n'
        f'  <ParamLong."Actual3DImaPartNumber"> {{ {partition_index} }}\n'
        '  <ParamLong."SliceNo"> { 0 }\n'
        '  <ParamLong."ProtocolSliceNumber"> { 0 }\n'
        f'  <ParamLong."NumberInSeries"> {{ {number_in_series} }}\n'
        "}\n"
        '<ParamMap."CONTROL">\n'
        "{\n"
        f'  <ParamLong."AnatomicalPartitionNo"> {{ {partition_index} }}\n'
        '  <ParamLong."AnatomicalSliceNo"> { 0 }\n'
        f'  <ParamLong."ChronSliceNo"> {{ {partition_index} }}\n'
        "}\n"
        "</XProtocol>\n"
    )
    return base64.b64encode(minihead.encode("utf-8")).decode("ascii")


def test_derived_outputs_strip_lut_filename_and_storage_contract_rejects_it():
    helpers = _load_runtime_helpers_for_test()
    output = helpers["FakeImage"](np.ones((1, 1, 2, 2), dtype=np.int16))
    source_meta = helpers["FakeMeta"](
        {
            "SeriesDescription": "t1_vibe_dixon_tra_bh_opp",
            "SequenceDescription": "t1_vibe_dixon_tra_bh_opp",
            "ProtocolName": "t1_vibe_dixon_tra_bh",
            "SeriesInstanceUID": "1.2.3",
            "SOPInstanceUID": "1.2.3.1",
            "SeriesNumberRangeNameUID": "t1_vibe_dixon_tra_bh_opp",
            "ImageType": "ORIGINAL\\PRIMARY\\M\\OPP_PHASE",
            "ImageTypeValue4": "OPP_PHASE",
            "LUTFileName": "MicroDeltaHotMetal.pal",
            "SegmentPostProcessing": "1",
            "ExamDataRole": helpers["_format_exam_data_role_sequential_number"](1),
            "IceMiniHead": _encoded_3d_dixon_minihead(
                "t1_vibe_dixon_tra_bh_opp",
                "1.2.3",
                "t1_vibe_dixon_tra_bh_opp",
                "OPP_PHASE",
                0,
                1,
                include_exam_data_role=True,
            ),
        }
    )
    output_identity = {
        "series_description": "Musclemap",
        "sequence_description": "Musclemap",
        "sequence_description_additional": "Opposed_Phase",
        "grouping": "t1_vibe_dixon_tra_bh_Musclemap_Opposed_Phase",
        "series_instance_uid": "2.25.777",
    }

    helpers["_stamp_output_image"](
        output,
        copy.deepcopy(output.getHead()),
        source_meta,
        output_identity,
        5,
        0,
        "MUSCLEMAP",
        ["OPENRECON", "MUSCLEMAP", "SEGMENT_SOURCE_GEOMETRY"],
        image_comment="Musclemap_Opposed_Phase",
        source_type_token="OPP_PHASE",
        extra_meta={"LUTFileName": "MicroDeltaHotMetal.pal", "Keep_image_geometry": "1"},
        source_geometry_segment=True,
        scanner_postprocessing=False,
    )

    meta = helpers["FakeMeta"].deserialize(output.attribute_string)
    minihead = helpers["_decode_ice_minihead"](meta)
    assert "LUTFileName" not in meta
    assert "ExamDataRole" not in meta
    assert "ExamDataRole" not in minihead
    assert "SegmentPostProcessing" not in meta
    assert "SegmentPostProcessingChildRole" not in meta
    # Added minihead params must stay inside <XProtocol>, never appended after </XProtocol>.
    assert minihead.rstrip().endswith("</XProtocol>")
    assert '<ParamString."SeriesDescription">' in helpers["_minihead_param_map_text"](minihead, "DICOM")
    assert '<ParamString."SequenceDescriptionAdditional">' in helpers["_minihead_param_map_text"](minihead, "DICOM")

    # Storage contract must reject any image that still carries LUTFileName.
    meta["LUTFileName"] = "MicroDeltaHotMetal.pal"
    output.attribute_string = meta.serialize()
    try:
        helpers["_validate_output_storage_contract"]([output])
    except ValueError as exc:
        assert "disallowed scanner LUTFileName" in str(exc)
    else:
        raise AssertionError("Expected storage contract to reject LUTFileName")


def test_3d_multipartition_dixon_preserves_partitions_and_unique_passthrough_groupings():
    helpers = _load_runtime_helpers_for_test()
    contrasts = [
        (1, "t1_vibe_dixon_tra_bh_opp", "1.2.840.1", "OPP_PHASE"),
        (2, "t1_vibe_dixon_tra_bh_in", "1.2.840.2", "IN_PHASE"),
        (3, "t1_vibe_dixon_tra_bh_F", "1.2.840.3", "FAT"),
        (4, "t1_vibe_dixon_tra_bh_W", "1.2.840.4", "WATER"),
    ]
    input_images = []
    for series_idx, desc, uid, token in contrasts:
        for part in range(4):
            img = helpers["FakeImage"](np.full((1, 1, 4, 4), part + 1, dtype=np.int16))
            head = img.getHead()
            head.image_series_index = series_idx
            head.image_index = part + 1
            head.slice = 0
            head.position = [0.0, 0.0, float(part * 3.0)]
            img.setHead(head)
            img.attribute_string = helpers["FakeMeta"](
                {
                    "SeriesDescription": desc,
                    "SequenceDescription": desc,
                    "ProtocolName": "t1_vibe_dixon_tra_bh",
                    "SeriesNumberRangeNameUID": desc,
                    "SeriesInstanceUID": uid,
                    "SOPInstanceUID": f"{uid}.{part + 1}",
                    "ImageType": f"DERIVED\\PRIMARY\\DIXON\\{token}",
                    "ImageTypeValue3": "DIXON",
                    "ImageTypeValue4": token,
                    "partition_count": "4",
                    "Actual3DImagePartNumber": str(part),
                    "AnatomicalPartitionNo": str(part),
                    "SliceNo": "0",
                    "AnatomicalSliceNo": "0",
                    "ProtocolSliceNumber": "0",
                    "ChronSliceNo": str(part),
                    "NumberInSeries": str(part + 1),
                    "IceMiniHead": _encoded_3d_dixon_minihead(
                        desc,
                        uid,
                        desc,
                        token,
                        part,
                        part + 1,
                        protocol_name="t1_vibe_dixon_tra_bh",
                    ),
                }
            ).serialize()
            input_images.append(img)

    allocator = helpers["_build_connection_series_allocator"](input_images)
    restamped = helpers["_restamp_passthrough_groups"](input_images, "ORIGINAL", allocator)
    assert len(restamped) == 16

    groupings_by_series = {}
    partitions_by_series = {}
    for out in restamped:
        meta = helpers["FakeMeta"].deserialize(out.attribute_string)
        minihead = helpers["_decode_ice_minihead"](meta)
        series_idx = out.getHead().image_series_index
        groupings_by_series.setdefault(series_idx, set()).add(meta["SeriesNumberRangeNameUID"])
        part_num = int(meta["Actual3DImagePartNumber"])
        partitions_by_series.setdefault(series_idx, []).append(part_num)
        assert int(meta["AnatomicalPartitionNo"]) == part_num
        assert helpers["_extract_minihead_long_value"](minihead, "Actual3DImagePartNumber") == part_num
        assert helpers["_extract_minihead_long_value"](minihead, "Actual3DImaPartNumber") == part_num
        assert helpers["_extract_minihead_long_value"](minihead, "AnatomicalPartitionNo") == part_num
        assert int(meta["SliceNo"]) == 0
        assert minihead.rstrip().endswith("</XProtocol>")

    # Each of the 4 Dixon contrasts must have a unique SeriesNumberRangeNameUID and preserve partitions 0..3.
    assert len(groupings_by_series) == 4
    all_groupings = {next(iter(g)) for g in groupings_by_series.values()}
    assert len(all_groupings) == 4
    for parts in partitions_by_series.values():
        assert parts == [0, 1, 2, 3]

    # Validate the entire 3D multi-partition original batch passes contract checks.
    helpers["_log_and_validate_output_series_contract"](
        restamped,
        input_images,
        context="test_3d_dixon_originals",
    )


def test_metrics_report_disambiguates_dixon_contrasts_when_series_description_is_empty():
    helpers = _load_runtime_helpers_for_test()
    source_header = helpers["FakeHead"]()
    metrics_result = {
        "fieldnames": ["label", "mean", "volume_ml"],
        "rows": [{"label": "psoas_major_left", "mean": "123.4", "volume_ml": "50.2"}],
        "method": "average",
        "region": "abdomen",
        "csv_path": "/tmp/input_dseg_results.csv",
    }

    series_descriptions = []
    groupings = []
    rendered_arrays = []
    for index, token in enumerate(("WATER", "FAT", "IN_PHASE", "OPP_PHASE"), start=120):
        source_meta = helpers["FakeMeta"](
            {
                "SequenceDescription": f"t1_vibe_dixon_{token}",
                "ProtocolName": "t1_vibe_dixon",
                "SeriesNumberRangeNameUID": "t1_vibe_dixon",
                "SeriesInstanceUID": f"1.2.3.{index}",
                "SOPInstanceUID": f"1.2.3.{index}.1",
                "ImageType": f"DERIVED\\PRIMARY\\DIXON\\{token}",
                "ImageTypeValue4": token,
                "LUTFileName": "MicroDeltaHotMetal.pal",
            }
        )
        # On Siemens XA60, source SeriesDescription in MRD Meta is often empty.
        reports = helpers["_build_metrics_report_images"](
            metrics_result=metrics_result,
            source_headers=[source_header],
            source_meta=[source_meta],
            metrics_series_index=index,
            source_series_identity={
                "series_description": "",
                "parent_grouping": "t1_vibe_dixon",
                "series_instance_uid": f"1.2.3.{index}",
            },
            source_type_token=token,
            metrics_comment="summary",
            metrics_minihead_text="",
            include_minihead_metrics=False,
            report_spacing=1.0,
        )
        assert len(reports) == 1
        meta = helpers["FakeMeta"].deserialize(reports[0].attribute_string)
        assert "LUTFileName" not in meta
        series_descriptions.append(meta["SeriesDescription"])
        groupings.append(meta["SeriesNumberRangeNameUID"])
        rendered_arrays.append(np.asarray(reports[0].data))

    assert series_descriptions == [
        "Musclemap_Water_Metrics",
        "Musclemap_Fat_Metrics",
        "Musclemap_In_Phase_Metrics",
        "Musclemap_Opposed_Phase_Metrics",
    ]
    assert groupings == [
        "t1_vibe_dixon_Musclemap_Water_Metrics",
        "t1_vibe_dixon_Musclemap_Fat_Metrics",
        "t1_vibe_dixon_Musclemap_In_Phase_Metrics",
        "t1_vibe_dixon_Musclemap_Opposed_Phase_Metrics",
    ]
    # Rendered report pages differ because the contrast label is drawn in the title block.
    assert not np.array_equal(rendered_arrays[0], rendered_arrays[1])
    assert not np.array_equal(rendered_arrays[2], rendered_arrays[3])


def test_dixon_input_typing_handles_multivalue_lists_5_part_imagetype_and_derived_maps():
    helpers = _load_runtime_helpers_for_test()
    image = helpers["FakeImage"](np.zeros((1, 2, 2), dtype=np.int16))
    image.image_type = helpers["ismrmrd"].IMTYPE_MAGNITUDE

    # Multi-value list in ImageTypeValue4 without IceMiniHead.
    list_meta = helpers["FakeMeta"](
        {"ImageTypeValue4": ["NORM", "OPP_PHASE", "DIS3D"]}
    )
    list_decision = helpers["_resolve_segmentation_input_decision"](
        image, list_meta, {"OPPOSED_PHASE"}
    )
    assert list_decision["dixon_image_type"] == "OPPOSED_PHASE"
    assert list_decision["should_process"] is True

    # 5-component DICOM ImageType where contrast token is at index 4.
    five_part_meta = helpers["FakeMeta"](
        {"DicomImageType": "ORIGINAL\\PRIMARY\\M\\ND\\OPP_PHASE"}
    )
    five_part_decision = helpers["_resolve_segmentation_input_decision"](
        image, five_part_meta, {"OPPOSED_PHASE"}
    )
    assert five_part_decision["dixon_image_type"] == "OPPOSED_PHASE"
    assert five_part_decision["should_process"] is True

    # Derived Dixon fraction maps (FAT_FRAC, EFF_FF, WATER_FRAC) with Value3=M or Value3=FAT_FRAC must not be segmented.
    for derived_token in ("FAT_FRAC", "EFF_FF", "WATER_FRAC"):
        derived_meta = helpers["FakeMeta"](
            {"DicomImageType": f"DERIVED\\PRIMARY\\M\\{derived_token}", "ImageTypeValue4": derived_token}
        )
        decision = helpers["_resolve_segmentation_input_decision"](
            image, derived_meta, {"OPPOSED_PHASE"}
        )
        assert decision["is_dixon"] is True
        assert decision["should_process"] is False

    value3_ff_meta = helpers["FakeMeta"](
        {"DicomImageType": "DERIVED\\PRIMARY\\FAT_FRAC\\NORM"}
    )
    value3_ff_decision = helpers["_resolve_segmentation_input_decision"](
        image, value3_ff_meta, {"OPPOSED_PHASE"}
    )
    assert value3_ff_decision["is_dixon"] is True
    assert value3_ff_decision["should_process"] is False

    # Non-Dixon magnitude scans (e.g. T2STAR / R2STAR / B0) should not be blocked as Dixon.
    non_dixon_meta = helpers["FakeMeta"](
        {"DicomImageType": "ORIGINAL\\PRIMARY\\M\\NORM", "ImageTypeValue4": "T2STAR"}
    )
    non_dixon_decision = helpers["_resolve_segmentation_input_decision"](
        image, non_dixon_meta, {"OPPOSED_PHASE"}
    )
    assert non_dixon_decision["is_dixon"] is False
    assert non_dixon_decision["should_process"] is True


def test_process_streams_originals_before_segmentation_fails():
    helpers = _load_runtime_helpers_for_test()
    img = helpers["FakeImage"](np.ones((1, 1, 4, 4), dtype=np.int16))
    head = img.getHead()
    head.image_series_index = 1
    head.image_index = 1
    head.slice = 0
    img.setHead(head)
    img.attribute_string = helpers["FakeMeta"](
        {
            "SeriesDescription": "t1_vibe_dixon_opp",
            "SequenceDescription": "t1_vibe_dixon_opp",
            "ProtocolName": "t1_vibe_dixon",
            "SeriesNumberRangeNameUID": "t1_vibe_dixon_opp",
            "SeriesInstanceUID": "1.2.840.99",
            "SOPInstanceUID": "1.2.840.99.1",
            "ImageType": "DERIVED\\PRIMARY\\DIXON\\OPP_PHASE",
            "ImageTypeValue3": "DIXON",
            "ImageTypeValue4": "OPP_PHASE",
            "IceMiniHead": _encoded_3d_dixon_minihead(
                "t1_vibe_dixon_opp",
                "1.2.840.99",
                "t1_vibe_dixon_opp",
                "OPP_PHASE",
                0,
                1,
                protocol_name="t1_vibe_dixon",
            ),
        }
    ).serialize()

    class FakeConnection:
        def __init__(self, items):
            self._items = list(items)
            self.sent_batches = []
            self.errors = []
            self.closed = False

        def __iter__(self):
            return iter(self._items)

        def send_image(self, batch):
            self.sent_batches.append(list(batch))

        def send_logging(self, level, message):
            self.errors.append((level, message))

        def send_close(self):
            self.closed = True

    def failing_process_image(*args, **kwargs):
        raise RuntimeError("simulated segmentation failure")

    helpers["process_image"] = failing_process_image
    conn = FakeConnection([img])
    helpers["process"](conn, {"parameters": {"sendoriginal": True, "segmentopposedphase": True}}, None)

    assert conn.closed is True
    assert len(conn.errors) == 1
    assert "simulated segmentation failure" in conn.errors[0][1]
    # Originals must already have been sent before process_image failed.
    assert len(conn.sent_batches) == 1
    assert len(conn.sent_batches[0]) == 1
    sent_meta = helpers["FakeMeta"].deserialize(conn.sent_batches[0][0].attribute_string)
    assert sent_meta["SeriesInstanceUID"] != "1.2.840.99"


def test_3d_inferred_partition_count_without_partition_count_meta_passes_validation():
    helpers = _load_runtime_helpers_for_test()
    input_images = []
    for part in range(4):
        img = helpers["FakeImage"](np.full((1, 1, 4, 4), part + 1, dtype=np.int16))
        head = img.getHead()
        head.image_series_index = 1
        head.image_index = part + 1
        head.slice = 0
        head.position = [0.0, 0.0, float(part * 3.0)]
        img.setHead(head)
        # Deliberately omit partition_count from Meta and IceMiniHead so
        # partition count must be inferred from observed partition indices.
        img.attribute_string = helpers["FakeMeta"](
            {
                "SeriesDescription": "t1_vibe_dixon_tra_bh_opp",
                "SequenceDescription": "t1_vibe_dixon_tra_bh_opp",
                "ProtocolName": "t1_vibe_dixon_tra_bh",
                "SeriesNumberRangeNameUID": "t1_vibe_dixon_tra_bh_opp",
                "SeriesInstanceUID": "1.2.840.55",
                "SOPInstanceUID": f"1.2.840.55.{part + 1}",
                "ImageType": "DERIVED\\PRIMARY\\DIXON\\OPP_PHASE",
                "ImageTypeValue3": "DIXON",
                "ImageTypeValue4": "OPP_PHASE",
                "Actual3DImagePartNumber": str(part),
                "AnatomicalPartitionNo": str(part),
                "SliceNo": "0",
                "AnatomicalSliceNo": "0",
                "ProtocolSliceNumber": "0",
                "ChronSliceNo": str(part),
                "NumberInSeries": str(part + 1),
                "IceMiniHead": _encoded_3d_dixon_minihead(
                    "t1_vibe_dixon_tra_bh_opp",
                    "1.2.840.55",
                    "t1_vibe_dixon_tra_bh_opp",
                    "OPP_PHASE",
                    part,
                    part + 1,
                    protocol_name="t1_vibe_dixon_tra_bh",
                ),
            }
        ).serialize()
        input_images.append(img)

    allocator = helpers["_build_connection_series_allocator"](input_images)
    restamped = helpers["_restamp_passthrough_groups"](input_images, "ORIGINAL", allocator)
    assert [
        int(helpers["FakeMeta"].deserialize(img.attribute_string)["Actual3DImagePartNumber"])
        for img in restamped
    ] == [0, 1, 2, 3]

    # Build a matching 3D multi-partition segmentation series and validate both together.
    seg_series_index = allocator.allocate("MUSCLEMAP")
    seg_identity = helpers["_build_derived_series_identity"](
        helpers["_resolve_source_series_identity"](
            helpers["FakeMeta"].deserialize(input_images[0].attribute_string),
            helpers["_decode_ice_minihead"](
                helpers["FakeMeta"].deserialize(input_images[0].attribute_string)
            ),
        ),
        series_description="Musclemap",
        sequence_description="Musclemap",
        sequence_description_additional="Opposed_Phase",
        grouping_suffix="Musclemap_Opposed_Phase",
        derived_series_index=seg_series_index,
        derived_kind="segmentation",
    )
    seg_images = []
    source_partition_count = helpers["_source_partition_count_hint"](input_images)
    assert source_partition_count == 4
    for i, src_img in enumerate(input_images):
        seg_img = helpers["FakeImage"](np.ones((1, 1, 4, 4), dtype=np.int16))
        seg_head = copy.deepcopy(src_img.getHead())
        seg_storage = helpers["_original_storage_fields"](
            src_img, i, partition_count=source_partition_count
        )
        seg_storage["ChronSliceNo"] = i
        seg_storage["NumberInSeries"] = i + 1
        helpers["_stamp_output_image"](
            seg_img,
            seg_head,
            helpers["FakeMeta"].deserialize(src_img.attribute_string),
            seg_identity,
            seg_series_index,
            i,
            "MUSCLEMAP",
            ["OPENRECON", "MUSCLEMAP", "SEGMENT_SOURCE_GEOMETRY"],
            source_geometry_segment=True,
            scanner_postprocessing=False,
            slice_index=src_img.getHead().slice,
            storage_fields=seg_storage,
            extra_meta={"Keep_image_geometry": "1", "partition_count": str(source_partition_count)},
        )
        assert seg_img.getHead().slice == 0
        seg_images.append(seg_img)

    helpers["_log_and_validate_output_series_contract"](
        restamped + seg_images,
        input_images,
        context="test_3d_inferred_originals_and_seg",
    )


def test_lut_allowed_on_original_passthrough_and_stripped_from_derived_minihead():
    helpers = _load_runtime_helpers_for_test()
    minihead_with_lut = (
        "<XProtocol>\n{\n"
        '  <ParamMap."DICOM">\n  {\n'
        '    <ParamString."SequenceDescription"> { "t1_vibe_dixon_opp" }\n'
        '    <ParamString."ProtocolName"> { "t1_vibe_dixon" }\n'
        '    <ParamString."SeriesNumberRangeNameUID"> { "t1_vibe_dixon_opp" }\n'
        '    <ParamString."SeriesInstanceUID"> { "1.2.840.77" }\n'
        '    <ParamString."SOPInstanceUID"> { "1.2.840.77.1" }\n'
        '    <ParamString."LUTFileName"> { "MicroDeltaHotMetal.pal" }\n'
        '    <ParamArray."InlineBraceArray">\t{\n'
        '      { "FOO" }\n'
        "    }\n"
        '    <ParamLong."Actual3DImagePartNumber"> { 0 }\n'
        '    <ParamLong."SliceNo"> { 0 }\n'
        '    <ParamLong."NumberInSeries"> { 1 }\n'
        "  }\n"
        "}\n"
    )
    encoded_mh = base64.b64encode(minihead_with_lut.encode("utf-8")).decode("ascii")
    orig_img = helpers["FakeImage"](np.ones((1, 1, 4, 4), dtype=np.int16))
    orig_head = orig_img.getHead()
    orig_head.image_series_index = 1
    orig_head.image_index = 1
    orig_head.slice = 0
    orig_img.setHead(orig_head)
    orig_img.attribute_string = helpers["FakeMeta"](
        {
            "SeriesDescription": "t1_vibe_dixon_opp",
            "SequenceDescription": "t1_vibe_dixon_opp",
            "ProtocolName": "t1_vibe_dixon",
            "SeriesNumberRangeNameUID": "t1_vibe_dixon_opp",
            "SeriesInstanceUID": "1.2.840.77",
            "SOPInstanceUID": "1.2.840.77.1",
            "ImageType": "DERIVED\\PRIMARY\\DIXON\\OPP_PHASE",
            "ImageTypeValue4": "OPP_PHASE",
            "LUTFileName": "MicroDeltaHotMetal.pal",
            "IceMiniHead": encoded_mh,
        }
    ).serialize()

    allocator = helpers["_build_connection_series_allocator"]([orig_img])
    restamped = helpers["_restamp_passthrough_groups"]([orig_img], "ORIGINAL", allocator)
    # Originals carrying a source LUTFileName must NOT abort the send.
    helpers["_log_and_validate_output_series_contract"](
        restamped, [orig_img], context="test_original_with_lut"
    )

    # Derived segmentation from the same source (no ImageTypeValue4 array, inline
    # brace array, no CONTROL map, no </XProtocol> closing tag, LUT in minihead)
    # must strip LUTFileName from both Meta and IceMiniHead AND place storage
    # ParamLongs inside <ParamMap."DICOM">, NOT inside <ParamArray."ImageTypeValue4">.
    seg_img = helpers["FakeImage"](np.ones((1, 1, 4, 4), dtype=np.int16))
    seg_series_index = allocator.allocate("MUSCLEMAP")
    helpers["_stamp_output_image"](
        seg_img,
        copy.deepcopy(orig_head),
        helpers["FakeMeta"].deserialize(orig_img.attribute_string),
        {
            "series_description": "Musclemap",
            "sequence_description": "Musclemap",
            "sequence_description_additional": "Opposed_Phase",
            "grouping": "t1_vibe_dixon_Musclemap_Opposed_Phase",
            "series_instance_uid": "2.25.888",
        },
        seg_series_index,
        0,
        "MUSCLEMAP",
        ["OPENRECON", "MUSCLEMAP", "SEGMENT_SOURCE_GEOMETRY"],
        source_geometry_segment=True,
        scanner_postprocessing=False,
    )
    seg_meta = helpers["FakeMeta"].deserialize(seg_img.attribute_string)
    seg_mh = helpers["_decode_ice_minihead"](seg_meta)
    assert "LUTFileName" not in seg_meta
    assert "LUTFileName" not in seg_mh
    # ImageTypeValue4 array must NOT contain any ParamLong storage fields!
    array_match = re.search(
        r'<ParamArray\."ImageTypeValue4">\s*\{.*?\n\s*\}',
        seg_mh,
        flags=re.DOTALL,
    )
    assert array_match is not None
    assert "ParamLong" not in array_match.group(0)
    assert helpers["_extract_minihead_array_tokens"](seg_mh, "ImageTypeValue4") == ["MUSCLEMAP"]
    dicom_map = helpers["_minihead_param_map_text"](seg_mh, "DICOM")
    assert '<ParamLong."Actual3DImaPartNumber">' in dicom_map
    assert '<ParamLong."AnatomicalPartitionNo">' in dicom_map
    helpers["_log_and_validate_output_series_contract"](
        restamped + [seg_img], [orig_img], context="test_original_and_seg_no_lut"
    )

    # Injecting LUTFileName into derived IceMiniHead must be caught by validator.
    seg_meta["IceMiniHead"] = base64.b64encode(
        (seg_mh + '\n<ParamString."LUTFileName"> { "MicroDeltaHotMetal.pal" }\n').encode("utf-8")
    ).decode("ascii")
    seg_img.attribute_string = seg_meta.serialize()
    try:
        helpers["_validate_output_storage_contract"]([seg_img])
    except ValueError as exc:
        assert "IceMiniHead LUTFileName" in str(exc)
    else:
        raise AssertionError("Expected storage contract to reject derived IceMiniHead LUTFileName")


def test_short_dixon_tokens_format_to_full_contrast_names_for_metrics_and_seg():
    helpers = _load_runtime_helpers_for_test()
    assert helpers["_format_dixon_image_label"]("W") == "Water"
    assert helpers["_format_dixon_image_label"]("F") == "Fat"
    assert helpers["_format_dixon_image_label"]("IN") == "In_Phase"
    assert helpers["_format_dixon_image_label"]("OPP") == "Opposed_Phase"
    assert helpers["_format_dixon_image_label"]("OUT") == "Opposed_Phase"
    assert helpers["_format_dixon_image_label"]("NONE") == ""
    assert helpers["_format_dixon_image_label"]("") == ""


def test_empty_lut_string_and_oneline_lut_array_in_minihead_do_not_corrupt_or_abort():
    helpers = _load_runtime_helpers_for_test()
    minihead = (
        "<XProtocol>\n{\n"
        '  <ParamMap."DICOM">\n  {\n'
        '    <ParamString."SequenceDescription"> { "t1_vibe_dixon_opp" }\n'
        '    <ParamString."ProtocolName"> { "t1_vibe_dixon" }\n'
        '    <ParamString."SeriesNumberRangeNameUID"> { "t1_vibe_dixon_opp" }\n'
        '    <ParamString."SeriesInstanceUID"> { "1.2.840.78" }\n'
        '    <ParamString."SOPInstanceUID"> { "1.2.840.78.1" }\n'
        '    <ParamString."LUTFileName">  { }\n'
        '    <ParamArray."LUTFileName"> { { "MicroDeltaHotMetal.pal" } }\n'
        '    <ParamLong."Actual3DImagePartNumber"> { 0 }\n'
        '    <ParamLong."Actual3DImaPartNumber"> { 0 }\n'
        '    <ParamLong."SliceNo"> { 0 }\n'
        '    <ParamLong."NumberInSeries"> { 1 }\n'
        "  }\n"
        "}\n"
    )
    cleaned, changed = helpers["_strip_derived_lut_minihead"](minihead)
    assert changed is True
    assert "LUTFileName" not in cleaned
    # Adjacent fields and closing braces must remain intact.
    assert helpers["_extract_minihead_long_value"](cleaned, "Actual3DImaPartNumber") == 0
    assert helpers["_extract_minihead_long_value"](cleaned, "NumberInSeries") == 1
    assert cleaned.count("{") == cleaned.count("}")

    # Even if an empty <ParamString."LUTFileName"> { } remains in a derived
    # minihead, the validator only rejects a non-empty LUT value.
    seg_img = helpers["FakeImage"](np.ones((1, 1, 4, 4), dtype=np.int16))
    seg_img.attribute_string = helpers["FakeMeta"](
        {
            "SeriesInstanceUID": "2.25.901",
            "SOPInstanceUID": "2.25.901.1",
            "ImageTypeValue4": "MUSCLEMAP",
            "Actual3DImagePartNumber": "0",
            "AnatomicalPartitionNo": "0",
            "SliceNo": "0",
            "ChronSliceNo": "0",
            "NumberInSeries": "1",
            "IceMiniHead": base64.b64encode(
                (
                    "<XProtocol>\n{\n"
                    '  <ParamMap."DICOM">\n  {\n'
                    '    <ParamString."LUTFileName">  { }\n'
                    '    <ParamLong."Actual3DImagePartNumber"> { 0 }\n'
                    '    <ParamLong."AnatomicalPartitionNo"> { 0 }\n'
                    "  }\n}\n"
                ).encode("utf-8")
            ).decode("ascii"),
        }
    ).serialize()
    helpers["_validate_output_storage_contract"]([seg_img])
