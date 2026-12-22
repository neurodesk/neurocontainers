import ast
import copy
import ctypes
import itertools
import json
import re
import uuid
from pathlib import Path

import numpy as np
import pytest


RECIPE_DIR = Path(__file__).resolve().parent
WRAPPER_PATH = RECIPE_DIR / "synthseg.py"
LABEL_PATH = RECIPE_DIR / "OpenReconLabel.json"
# ImageType values are uppercase DICOM CS (at most 16 characters), so products use short tokens.
SHORT_PRODUCT = {"synthseg": "SYNTHSEG", "desikan": "DESIKAN", "glasser_approx": "GLASSER"}


def _load_runtime_helpers_for_test(function_names, assignments=()):
    tree = ast.parse(WRAPPER_PATH.read_text())
    helper_nodes = []
    wanted = set(function_names)
    wanted_assignments = set(assignments)
    for node in tree.body:
        if isinstance(node, ast.Assign):
            names = {
                target.id
                for target in node.targets
                if isinstance(target, ast.Name)
            }
            if names & wanted_assignments:
                helper_nodes.append(node)
        elif isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in wanted:
            helper_nodes.append(node)

    class FakeMrdHelper:
        @staticmethod
        def extract_minihead_string_param(_minihead_text, _name):
            return ""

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
        def __init__(self):
            self.data_type = 2
            self.image_type = 1
            self.image_series_index = 1
            self.image_index = 1
            self.slice = 0
            self.contrast = 0
            self.matrix_size = [2, 2, 1]
            self.field_of_view = [2.0, 2.0, 1.0]
            self.position = [0.0, 0.0, 0.0]
            self.read_dir = [1.0, 0.0, 0.0]
            self.phase_dir = [0.0, 1.0, 0.0]
            self.slice_dir = [0.0, 0.0, 1.0]
            self.measurement_uid = 42
            self.patient_table_position = [0.0, 0.0, 0.0]
            self.acquisition_time_stamp = 0
            self.physiology_time_stamp = [0, 0, 0]
            self.user_int = [0] * 8
            self.user_float = [0.0] * 8

    class FakeImage:
        def __init__(self, data):
            self.data = np.array(data, copy=True)
            self.data_type = 2
            self._head = FakeHead()
            if self.data.ndim >= 2:
                rows, cols = self.data.shape[-2:]
                self._head.matrix_size = [int(cols), int(rows), 1]
                self._head.field_of_view = [float(cols), float(rows), 1.0]
            self.image_series_index = self._head.image_series_index
            self.attribute_string = "{}"

        @staticmethod
        def from_array(data, transpose=False):
            return FakeImage(data)

        def setHead(self, head):
            self._head = copy.deepcopy(head)
            self.image_series_index = self._head.image_series_index

        def getHead(self):
            return copy.deepcopy(self._head)

    class FakeIsmrmrd:
        Image = FakeImage
        Meta = FakeMeta
        DATATYPE_CXFLOAT = 7
        DATATYPE_CXDOUBLE = 8
        IMTYPE_COMPLEX = 2
        IMTYPE_MAGNITUDE = 1

    namespace = {
        "base64": __import__("base64"),
        "copy": copy,
        "ctypes": ctypes,
        "ismrmrd": FakeIsmrmrd,
        "json": json,
        "logging": type(
            "Logger",
            (),
            {
                "info": staticmethod(lambda *args, **kwargs: None),
                "warning": staticmethod(lambda *args, **kwargs: None),
            },
        ),
        "mrdhelper": FakeMrdHelper,
        "np": np,
        "os": __import__("os"),
        "Path": Path,
        "re": re,
        "itertools": itertools,
        "uuid": uuid,
    }
    exec(
        compile(
            ast.Module(body=helper_nodes, type_ignores=[]),
            str(WRAPPER_PATH),
            "exec",
        ),
        namespace,
    )
    namespace["FakeImage"] = FakeImage
    namespace["FakeMeta"] = FakeMeta
    return namespace


def _helpers():
    return _load_runtime_helpers_for_test(
        [
            "_copy_meta",
            "_decode_ice_minihead",
            "_derived_synthseg_instance_uid",
            "_derived_synthseg_series_uid",
            "_encode_ice_minihead",
            "_extract_minihead_string_value",
            "_first_non_empty_text",
            "_format_exam_data_role_sequential_number",
            "_format_vector",
            "_get_meta_text",
            "_meta_from_image",
            "_segment_image_type_value4",
            "_set_meta_scalar",
            "_set_output_position_meta",
            "_stamp_synthseg_output_image",
            "_strip_scanner_write_unsafe_meta",
            "_strip_source_parent_refs",
        ],
        assignments=[
            "OPENRECON_SEGMENT_SOURCE_GEOMETRY_SERIES_SUFFIX",
            "OPENRECON_SERIES_SUFFIX",
            "LABEL_PRODUCTS",
            "SCANNER_PARTITION_INDEX",
            "SCANNER_WRITE_UNSAFE_META_KEYS",
            "SOURCE_PARENT_REFERENCE_META_KEYS",
            "SOURCE_PARENT_REFERENCE_META_PREFIXES",
            "SYNTHSEG_OUTPUT_GEOMETRY_2D",
            "SYNTHSEG_SEGMENT_OUTPUT_GEOMETRY_META_KEY",
            "SYNTHSEG_SEGMENT_POSTPROCESSING_CHILD_ROLE_META_KEY",
            "SYNTHSEG_SEGMENT_POSTPROCESSING_META_KEY",
            "SYNTHSEG_SEGMENT_SOURCE_GEOMETRY_META_KEY",
            "SYNTHSEG_SEGMENT_SOURCE_IMAGE_HEADER_META_KEY",
            "SYNTHSEG_SEGMENTATION_LABEL",
            "SYNTHSEG_SEGMENTATION_TYPE_TOKEN",
            "SEGMENT_IMAGE_TYPE_PRODUCT_TOKENS",
        ],
    )


def _source_image(helpers):
    image = helpers["FakeImage"](np.zeros((1, 1, 2, 2), dtype=np.int16))
    head = image.getHead()
    head.image_series_index = 1
    head.image_index = 1
    head.slice = 0
    image.setHead(head)
    image.attribute_string = helpers["FakeMeta"](
        {
            "SeriesDescription": "source_t1w",
            "SequenceDescription": "source_t1w",
            "ProtocolName": "source_t1w",
            "SeriesNumberRangeNameUID": "source_group",
            "SeriesInstanceUID": "1.2.3",
            "SOPInstanceUID": "1.2.3.4",
            "ImageType": "ORIGINAL\\PRIMARY\\M\\ND",
            "DicomImageType": "ORIGINAL\\PRIMARY\\M\\ND",
            "ImageTypeValue3": "M",
            "ImageTypeValue4": "ND",
            "Keep_image_geometry": "1",
        }
    ).serialize()
    return image


@pytest.mark.parametrize("defect", ["count", "collapsed_position", "swapped", "orientation", "fov", "shape"])
def test_validate_output_contract_rejects_non_source_geometry_claimed_as_source_geometry(
    process_runtime, defect
):
    import ismrmrd

    helpers, sources, maps = process_runtime
    config = {"parameters": dict(helpers["OPENRECON_DEFAULTS"], sendoriginal=False)}
    outputs = helpers["process_image"](sources, None, config, None)
    assert len(outputs) == len(sources) == 2

    if defect == "count":
        extra = ismrmrd.Image.from_array(outputs[0].data.copy(), transpose=False)
        head = outputs[0].getHead()
        head.slice = 2
        head.image_index = 3
        extra.setHead(head)
        meta = ismrmrd.Meta.deserialize(outputs[0].attribute_string)
        meta["SOPInstanceUID"] = "2.25.999999"
        for key, value in (
            ("AnatomicalSliceNo", "2"),
            ("ChronSliceNo", "2"),
            ("NumberInSeries", "3"),
            ("ProtocolSliceNumber", "2"),
            ("SliceNo", "2"),
            ("IsmrmrdSliceNo", "2"),
        ):
            meta[key] = value
        extra.attribute_string = meta.serialize()
        outputs.append(extra)
    elif defect == "collapsed_position":
        head = outputs[1].getHead()
        head.position = outputs[0].getHead().position
        outputs[1].setHead(head)
    elif defect == "swapped":
        head0 = outputs[0].getHead()
        head1 = outputs[1].getHead()
        head0.position, head1.position = tuple(head1.position), tuple(head0.position)
        outputs[0].setHead(head0)
        outputs[1].setHead(head1)
    elif defect == "orientation":
        head = outputs[1].getHead()
        head.read_dir = (0.0, 1.0, 0.0)
        head.phase_dir = (0.0, 0.0, 1.0)
        head.slice_dir = (1.0, 0.0, 0.0)
        outputs[1].setHead(head)
    elif defect == "fov":
        head = outputs[1].getHead()
        head.field_of_view = (8.0, 4.0, 1.0)
        outputs[1].setHead(head)
    elif defect == "shape":
        resized = ismrmrd.Image.from_array(np.zeros((1, 1, 2, 6), dtype=np.int16), transpose=False)
        head = outputs[1].getHead()
        head.matrix_size = (6, 2, 1)
        resized.setHead(head)
        resized.attribute_string = outputs[1].attribute_string
        outputs[1] = resized

    source_identity = {"series_description": "t1w", "parent_grouping": "t1w_group", "series_uid": "1.2.3"}
    with pytest.raises(ValueError, match="source-geometry output"):
        helpers["_validate_synthseg_output_contract"](
            outputs, {1}, source_identity, "defect check", source_images=sources
        )


def _openrecon_helpers():
    return _load_runtime_helpers_for_test(
        [
            "_openrecon_run_name",
            "_resolve_openrecon_parcellation",
            "_resolve_openrecon_choice",
            "_parse_model_list",
            "_safe_path_component",
            "iter_openrecon_parameter_combinations",
        ],
        assignments=[
            "OPENRECON_DEFAULTS",
            "OPENRECON_PARCELLATIONS",
            "OPENRECON_VOLUME_OUTPUTS",
            "OPENRECON_CHOICES",
            "OPENRECON_COMBINATION_PARAMETER_VALUES",
            "OPENRECON_MODEL_DEFAULT",
            "OPENRECON_MODEL_VALUES",
            "OPENRECON_OUTPUT_NAME_PARAM",
            "SYNTHSEG_MODEL_FILES",
        ],
    )


def _synthseg_command_helpers():
    return _load_runtime_helpers_for_test(
        [
            "_build_synthseg_command",
            "_resolve_synthseg_crop_options",
        ],
        assignments=[
            "SYNTHSEG_COMMAND",
            "SYNTHSEG_CROP_MULTIPLE",
        ],
    )


def _mp2rage_selection_helpers():
    return _load_runtime_helpers_for_test(
        [
            "_image_identity_values",
            "_meta_from_image",
            "_normalized_identity_text",
            "_select_anatomical_input_images",
        ],
        assignments=["MP2RAGE_IDENTITY_META_KEYS"],
    )


def _selection_image(
    helpers,
    description,
    protocol="T1_MP2RAGE",
    series_index=1,
):
    image = helpers["FakeImage"](np.zeros((1, 1, 2, 2), dtype=np.int16))
    head = image.getHead()
    head.image_series_index = series_index
    image.setHead(head)
    image.attribute_string = helpers["FakeMeta"](
        {
            "SeriesDescription": description,
            "ProtocolName": protocol,
        }
    ).serialize()
    return image


def test_mp2rage_selection_keeps_only_uni_den_images():
    helpers = _mp2rage_selection_helpers()
    images = [
        _selection_image(helpers, "T1_MP2RAGE_INV1"),
        _selection_image(helpers, "T1_MP2RAGE_UNI-DEN"),
        _selection_image(helpers, "T1_MP2RAGE_UNI_DEN"),
        _selection_image(helpers, "T1_MP2RAGE_INV2"),
    ]

    selected = helpers["_select_anatomical_input_images"](images)

    assert selected == images[1:3]


def test_mp2rage_selection_uses_first_series_without_uni_den():
    helpers = _mp2rage_selection_helpers()
    images = [
        _selection_image(helpers, "T1_MP2RAGE_INV1", series_index=4),
        _selection_image(helpers, "T1_MP2RAGE_INV1", series_index=4),
        _selection_image(helpers, "T1_MP2RAGE_UNI", series_index=5),
    ]

    selected = helpers["_select_anatomical_input_images"](images)

    assert selected == images[:2]


def test_non_mp2rage_selection_preserves_all_magnitude_images():
    helpers = _mp2rage_selection_helpers()
    images = [
        _selection_image(helpers, "MPRAGE_T1W", protocol="MPRAGE"),
        _selection_image(helpers, "GRE_T1W", protocol="GRE"),
    ]

    assert helpers["_select_anatomical_input_images"](images) == images


def test_synthseg_crop_options_are_mutually_exclusive_and_aligned():
    helpers = _synthseg_command_helpers()
    resolve = helpers["_resolve_synthseg_crop_options"]

    assert resolve(-1) == (False, 0)
    assert resolve(0) == (True, 0)
    assert resolve(192) == (False, 192)
    assert resolve(193) == (False, 224)
    assert resolve(-2) == (False, 0)


def test_synthseg_command_uses_autocrop_or_manual_crop():
    helpers = _synthseg_command_helpers()
    build_command = helpers["_build_synthseg_command"]
    common = {
        "model": "synthseg",
        "fast": True,
        "parcellation": True,
        "use_gpu": False,
        "threads": 8,
    }

    automatic = build_command(
        Path("input.nii.gz"),
        Path("output.nii.gz"),
        autocrop=True,
        crop_size=0,
        **common,
    )
    assert "--autocrop" in automatic
    assert "--crop" not in automatic
    assert "--cpu" in automatic

    manual = build_command(
        Path("input.nii.gz"),
        Path("output.nii.gz"),
        autocrop=False,
        crop_size=192,
        **common,
    )
    assert "--autocrop" not in manual
    crop_index = manual.index("--crop")
    assert manual[crop_index + 1] == "192"


def test_openrecon_defaults_match_the_scanner_label():
    """The wrapper reads every scanner parameter by id, so the two must agree.

    A parameter present in only one of the two files is silently ignored at the
    scanner: the GUI would offer a control the wrapper never reads, or the
    wrapper would fall back to a default the operator cannot change.
    """
    helpers = _openrecon_helpers()
    label = json.loads(LABEL_PATH.read_text())

    label_ids = [parameter["id"] for parameter in label["parameters"]]
    assert len(label_ids) == len(set(label_ids)), "duplicate parameter ids in label"
    assert set(label_ids) == set(helpers["OPENRECON_DEFAULTS"])
    # The Siemens OpenRecon UI accepts at most 14 parameter entries.
    assert len(label_ids) <= 14

    for parameter in label["parameters"]:
        default = helpers["OPENRECON_DEFAULTS"][parameter["id"]]
        if parameter["type"] == "boolean":
            assert isinstance(default, bool)
            assert default == parameter["default"]
        elif parameter["type"] == "int":
            assert isinstance(default, int) and not isinstance(default, bool)
            assert default == parameter["default"]
            assert parameter["minimum"] <= default <= parameter["maximum"]
        elif parameter["type"] == "choice":
            assert default == parameter["default"]
            assert default in {value["id"] for value in parameter["values"]}


def test_label_model_choices_have_installed_weights():
    helpers = _openrecon_helpers()
    label = json.loads(LABEL_PATH.read_text())
    ssmodel = next(p for p in label["parameters"] if p["id"] == "ssmodel")

    choice_ids = {value["id"] for value in ssmodel["values"]}
    assert choice_ids == set(helpers["SYNTHSEG_MODEL_FILES"])
    assert choice_ids == set(helpers["OPENRECON_MODEL_VALUES"])
    assert helpers["OPENRECON_MODEL_DEFAULT"] in choice_ids


@pytest.mark.parametrize("choice, expected", [
    ("none", (False, False)),
    ("desikan", (True, False)),
    ("glasser", (False, True)),
    ("both", (True, True)),
    (False, (False, False)),
    (True, (True, False)),
    ("false", (False, False)),
    ("true", (True, False)),
])
def test_parcellation_choice_resolves_scanner_and_saved_configs(choice, expected):
    resolve = _openrecon_helpers()["_resolve_openrecon_parcellation"]
    assert resolve(choice) == expected


@pytest.mark.parametrize("choice", ["unknown", "", None, 1, [], {}])
def test_parcellation_choice_rejects_invalid_configs(choice):
    resolve = _openrecon_helpers()["_resolve_openrecon_parcellation"]
    with pytest.raises(ValueError, match="Invalid ssparc choice"):
        resolve(choice)


def test_parameter_matrix_only_emits_runnable_combinations():
    """SynthSeg-robust forces fast mode, so the matrix must not claim otherwise."""
    helpers = _openrecon_helpers()
    combinations = list(helpers["iter_openrecon_parameter_combinations"]())

    assert combinations
    choices = {"none", "desikan", "glasser", "both"}
    assert {config["parameters"]["ssparc"] for _, config in combinations} == choices
    for name, config in combinations:
        parameters = config["parameters"]
        assert parameters["ssoutputname"] == name
        assert f"_parc-{parameters['ssparc']}_" in name
        assert parameters["ssmodel"] in helpers["OPENRECON_MODEL_VALUES"]
        if parameters["ssmodel"] == "robust":
            assert parameters["ssfast"] is True

    assert {config["parameters"]["ssvolumes"] for _, config in combinations} == set(
        helpers["OPENRECON_VOLUME_OUTPUTS"]
    )

    robust_names = {
        name
        for name, config in combinations
        if config["parameters"]["ssmodel"] == "robust"
    }
    assert all("_fast1" in name for name in robust_names)


@pytest.mark.parametrize("parameter, choice, expected", [
    ("ssvolumes", "none", (False, None)),
    ("ssvolumes", "log", (True, None)),
    ("ssvolumes", "report", (True, "header")),
    ("ssvolumes", "Report_Female", (True, "female")),
    ("ssvolumes", "report_male", (True, "male")),
    ("ssvolumes", True, (True, None)),
    ("ssvolumes", "false", (False, None)),
])
def test_shared_choices_resolve_scanner_and_saved_configs(parameter, choice, expected):
    resolve = _openrecon_helpers()["_resolve_openrecon_choice"]
    assert resolve(parameter, choice) == expected


@pytest.mark.parametrize("parameter", ["ssvolumes"])
def test_shared_choices_reject_unknown_values(parameter):
    resolve = _openrecon_helpers()["_resolve_openrecon_choice"]
    with pytest.raises(ValueError, match=f"Invalid {parameter} choice"):
        resolve(parameter, "report_other")


def _inference_helpers():
    import logging
    import shutil
    import subprocess
    from time import perf_counter

    helpers = _load_runtime_helpers_for_test(
        ["_run_synthseg_command", "_log_synthseg_resources", "_log_directory_contents"]
    )
    helpers.update(
        logging=logging, shutil=shutil, subprocess=subprocess, perf_counter=perf_counter
    )
    return helpers


def test_gpu_failure_retries_cpu_without_partial_outputs(tmp_path, caplog):
    import logging
    import sys

    helpers = _inference_helpers()
    helpers["_log_synthseg_resources"] = lambda *args: None
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    program = tmp_path / "inference.py"
    program.write_text('''
import json, os, sys
from pathlib import Path
out = Path(sys.argv[1])
with (out.parent / "attempts.jsonl").open("a") as log:
    log.write(json.dumps(sys.argv[2:]) + "\\n")
if "--cpu" not in sys.argv:
    (out / "partial.csv").write_text("incomplete")
    (out / "base.nii.gz").write_text("incomplete")
    (out / "desikan.nii.gz").write_text("incomplete")
    print("ResourceExhaustedError: GPU OOM", file=sys.stderr)
    sys.exit(1)
assert os.environ["CUDA_VISIBLE_DEVICES"] == "-1"
assert not any(out.iterdir())
(out / "seg.nii.gz").write_text("completed on CPU")
''')
    command = [sys.executable, str(program), str(output_dir), "--fast", "--parc", "--qc", "--base-output", str(output_dir / "base.nii.gz")]
    with caplog.at_level(logging.INFO):
        helpers["_run_synthseg_command"](command, output_dir)
    attempts = [json.loads(line) for line in (tmp_path / "attempts.jsonl").read_text().splitlines()]
    assert attempts == [command[3:], command[3:] + ["--cpu"]]
    assert (output_dir / "seg.nii.gz").read_text() == "completed on CPU"
    assert "GPU OOM" in (tmp_path / "synthseg_gpu.stderr.log").read_text()
    assert (tmp_path / "synthseg_cpu.stdout.log").exists()
    assert "retrying once on CPU" in caplog.text
    assert "device=cpu finished" in caplog.text


def test_inference_attempt_counts_and_final_error(tmp_path):
    import subprocess
    import sys

    import pytest

    helpers = _inference_helpers()
    helpers["_log_synthseg_resources"] = lambda *args: None
    for cpu, exitcode, expected_attempts in [(False, 0, 1), (True, 0, 1), (False, 3, 2), (True, 3, 1)]:
        work = tmp_path / f"{cpu}-{exitcode}"
        out = work / "output"
        out.mkdir(parents=True)
        program = (
            "import sys; from pathlib import Path; "
            f"p=Path({str(work / 'attempts')!r}); "
            "p.open('a').write('attempt\\n'); "
            "print('failure detail', file=sys.stderr); "
            f"sys.exit({exitcode})"
        )
        command = [sys.executable, "-c", program] + (["--cpu"] if cpu else [])
        if exitcode:
            with pytest.raises(subprocess.CalledProcessError) as error:
                helpers["_run_synthseg_command"](command, out)
            assert error.value.returncode == exitcode
            assert "--cpu" in error.value.cmd
            assert "failure detail" in error.value.stderr
        else:
            helpers["_run_synthseg_command"](command, out)
        assert len((work / "attempts").read_text().splitlines()) == expected_attempts


def test_gpu_telemetry_is_best_effort(monkeypatch, caplog):
    import logging
    import os
    import subprocess

    helpers = _inference_helpers()
    for failure in [FileNotFoundError("no nvidia-smi"), subprocess.TimeoutExpired("nvidia-smi", 2)]:
        def fail(*args, **kwargs):
            raise failure
        monkeypatch.setattr(subprocess, "run", fail)
        with caplog.at_level(logging.INFO):
            helpers["_log_synthseg_resources"](os.getpid(), True)
        assert "GPU telemetry unavailable" in caplog.text
        assert "VmRSS:" in caplog.text


def _output_helpers(additional=()):
    tree = ast.parse(WRAPPER_PATH.read_text())
    definitions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
    assignments = {
        target.id: node for node in tree.body if isinstance(node, ast.Assign)
        for target in node.targets if isinstance(target, ast.Name)
    }
    wanted = {'_build_openrecon_output_identity', '_build_synthseg_segmentation_images',
              '_build_synthseg_original_images', '_validate_synthseg_output_contract'}
    wanted.update(additional)
    constants = set()
    while True:
        referenced = {
            node.id for name in wanted | constants
            for node in ast.walk((definitions | assignments)[name])
            if isinstance(node, ast.Name)
        }
        next_functions = wanted | (referenced & definitions.keys())
        next_constants = constants | (referenced & assignments.keys())
        if (next_functions, next_constants) == (wanted, constants):
            break
        wanted, constants = next_functions, next_constants
    return _load_runtime_helpers_for_test(wanted, constants)


@pytest.mark.parametrize("segmentation_header", [False, True])
def test_label_products_keep_pixels_geometry_and_distinct_scanner_identity(segmentation_header):
    helpers = _output_helpers()
    source = _source_image(helpers)
    head = source.getHead()
    head.position = [12.0, -7.0, 34.0]
    head.read_dir = [0.0, 1.0, 0.0]
    head.phase_dir = [-1.0, 0.0, 0.0]
    source.setHead(head)
    source_meta = helpers['FakeMeta'].deserialize(source.attribute_string)
    source_meta['LUTFileName'] = 'MicroDeltaHotMetal.pal'
    source_meta['SegmentPostProcessing'] = '1'
    source.attribute_string = source_meta.serialize()
    source_identity = {'series_description': 'source_t1w', 'parent_grouping': 'source_group',
                       'series_uid': '1.2.3', 'sop_uid': '1.2.3.4', 'source_type_token': 'ND'}
    labels = np.array([0, 7, 189, 360], dtype=np.int16).reshape(2, 2, 1)
    outputs = []
    for series, product in [(3, 'synthseg'), (4, 'desikan'), (5, 'glasser_approx')]:
        identity = helpers['_build_openrecon_output_identity'](
            source_identity, series_index=series, product=product,
        )
        images = helpers['_build_synthseg_segmentation_images'](
            labels, [source], source_identity, identity, series, 360,
            segmentation_header=segmentation_header,
        )
        outputs.extend(images)
        image = images[0]
        meta = helpers['FakeMeta'].deserialize(image.attribute_string)
        np.testing.assert_array_equal(image.data[0, 0], labels[:, :, 0])
        np.testing.assert_array_equal(image.getHead().position, source.getHead().position)
        assert 'LUTFileName' not in meta
        assert all(len(value) <= 16 for value in meta['ImageType'].split('\\'))
        assert meta['SeriesDescription'] == f'source_t1w_{product}'
        assert meta['SeriesNumberRangeNameUID'] == f'source_group_{product}'
        if segmentation_header:
            assert meta['ImageType'] == f'DERIVED\\PRIMARY\\SEGMENTATION\\{SHORT_PRODUCT[product]}_SEG'
            assert meta['ImageTypeValue4'] == f'{SHORT_PRODUCT[product]}_SEG'
        else:
            assert meta['ImageType'] == 'ORIGINAL\\PRIMARY\\M\\ND'
            assert meta['ImageTypeValue4'] == ['ND']
        assert meta['LabelProduct'] == product
        assert meta['ImageProcessingHistory'][1] == product.upper()
    metas = [helpers['FakeMeta'].deserialize(image.attribute_string) for image in outputs]
    assert metas[0]['SeriesInstanceUID'] != metas[1]['SeriesInstanceUID']
    assert metas[0]['SOPInstanceUID'] != metas[1]['SOPInstanceUID']
    helpers['_validate_synthseg_output_contract'](outputs, {1}, source_identity, 'test products')
    clean_source = _source_image(helpers)
    originals = helpers['_build_synthseg_original_images']([clean_source], [clean_source], source_identity, 2)
    assert 'LUTFileName' not in helpers['FakeMeta'].deserialize(originals[0].attribute_string)


@pytest.fixture
def process_runtime(monkeypatch, tmp_path):
    import logging
    import shutil
    import sys
    import traceback
    import types
    import ismrmrd
    import nibabel as nib

    helpers = _output_helpers({'process_image', '_build_original_output_images'})
    helpers.update(ismrmrd=ismrmrd, nib=nib, logging=logging,
                   shutil=shutil, traceback=traceback, debugFolder=str(tmp_path))
    helpers['mrdhelper'] = types.SimpleNamespace(
        get_json_config_param=lambda config, key, default=None, **kwargs: config['parameters'].get(key, default),
        extract_minihead_string_param=lambda *args: '',
    )
    helpers['_resolve_synthseg_models'] = lambda *args: []
    base = np.array([0, 2, 3, 42, 17, 53, 3, 42] * 4, dtype=np.int16).reshape(4, 4, 2)
    # The parcellation network can disagree with the segmentation hemisphere.
    desikan = np.array([0, 2, 2001, 1001, 17, 53, 1002, 2002] * 4, dtype=np.int16).reshape(4, 4, 2)
    glasser = np.where(base == 3, 7, np.where(base == 42, 189, 0)).astype(np.int16)
    maps = dict(synthseg=base, desikan=desikan, glasser_approx=glasser)

    import brainquant
    from test_brainquant import SAMPLE_VOLUMES_MM3, _fixture_norms, _write_vol_csv

    norms_dir = tmp_path / 'norms'
    norms_dir.mkdir()
    for (cohort, fast), name in brainquant.NORMS_FILES.items():
        norms = _fixture_norms()
        norms['reference'].update(cohort={'ixi': 'IXI', 'ahead': 'AHEAD'}[cohort])
        (norms_dir / name).write_text(json.dumps(norms))
    monkeypatch.setattr(brainquant, 'NORMS_DIR', norms_dir)
    commands = []

    def inference(command, output_dir):
        commands.append(command)
        if '--vol' in command:
            _write_vol_csv(Path(command[command.index('--vol') + 1]), SAMPLE_VOLUMES_MM3, '--parc' in command)
        affine = nib.load(command[command.index('--i') + 1]).affine
        labels = desikan if '--parc' in command else base
        nib.save(nib.Nifti1Image(labels, affine), command[command.index('--o') + 1])
        if '--base-output' in command:
            nib.save(nib.Nifti1Image(base, affine), command[command.index('--base-output') + 1])

    def register(input_path, segmentation, output_path, **kwargs):
        segmentation_image = nib.load(segmentation)
        np.testing.assert_array_equal(segmentation_image.dataobj, base)
        nib.save(nib.Nifti1Image(glasser, segmentation_image.affine), output_path)

    helpers['_run_synthseg_command'] = inference
    monkeypatch.setitem(sys.modules, 'glasser', types.SimpleNamespace(register_glasser=register))
    images = []
    for index in range(2):
        image = ismrmrd.Image.from_array(np.ones((1, 1, 4, 4), dtype=np.int16), transpose=False)
        head = image.getHead()
        head.field_of_view = (4., 4., 1.)
        head.position = (0., 0., float(index))
        head.read_dir, head.phase_dir, head.slice_dir = (1., 0., 0.), (0., 1., 0.), (0., 0., 1.)
        head.image_series_index, head.image_index, head.slice = 1, index + 1, index
        image.setHead(head)
        meta = ismrmrd.Meta()
        meta['SeriesDescription'], meta['SeriesNumberRangeNameUID'] = 't1w', 't1w_group'
        meta['SeriesInstanceUID'] = '1.2.3'
        meta['ImageType'], meta['ImageTypeValue4'] = 'ORIGINAL\\PRIMARY\\M\\ND', 'ND'
        image.attribute_string = meta.serialize()
        images.append(image)
    helpers['inference_commands'] = commands
    return helpers, images, maps


def _session_outputs(helpers, sources, config, metadata):
    """What one series returns: the originals sent up front, then the processed outputs."""
    originals = helpers['_build_original_output_images'](sources, config)
    return originals + helpers['process_image'](sources, None, config, metadata)


@pytest.mark.parametrize('choice,products', [
    ('none', ['synthseg']), ('desikan', ['synthseg', 'desikan']),
    ('glasser', ['synthseg', 'glasser_approx']),
    ('both', ['synthseg', 'desikan', 'glasser_approx']),
])
@pytest.mark.parametrize('segment_header', [False, True])
@pytest.mark.parametrize('extras', [False, True])
def test_process_image_returns_base_and_selected_products(process_runtime, choice, products, segment_header, extras):
    import ismrmrd
    helpers, sources, maps = process_runtime
    config = {'parameters': dict(helpers['OPENRECON_DEFAULTS'], ssparc=choice,
                                 sendoriginal=extras, sssegmentheader=segment_header)}
    outputs = _session_outputs(helpers, sources, config, None)
    series = {}
    for image in outputs:
        series.setdefault(image.getHead().image_series_index, []).append(image)
    metas = [ismrmrd.Meta.deserialize(images[0].attribute_string) for images in series.values()]
    native = [(images, meta) for images, meta in zip(series.values(), metas)
              if meta.get('LabelProduct')]
    assert [meta['LabelProduct'] for _, meta in native] == products
    for meta in metas:
        assert 'LUTFileName' not in meta
        assert all(len(value) <= 16 for value in meta['ImageType'].split('\\'))
    for images, meta in native:
        product = meta['LabelProduct']
        np.testing.assert_array_equal(np.stack([image.data[0, 0].T for image in images], axis=-1), maps[product])
        assert meta['SeriesDescription'] == f't1w_{product}'
        assert meta['SeriesNumberRangeNameUID'] == f't1w_{product}'
        if product == 'glasser_approx':
            assert meta['WindowWidth'] == '361'
        expected_type = f'DERIVED\\PRIMARY\\SEGMENTATION\\{SHORT_PRODUCT[product]}_SEG' if segment_header else 'ORIGINAL\\PRIMARY\\M\\ND'
        assert meta['ImageType'] == expected_type
        for source, image in zip(sources, images):
            assert tuple(image.getHead().position) == tuple(source.getHead().position)
    assert len({meta['SeriesInstanceUID'] for meta in metas}) == len(series)
    assert len({ismrmrd.Meta.deserialize(image.attribute_string)['SOPInstanceUID'] for image in outputs}) == len(outputs)
    assert list(series) == list(range(2, 2 + len(series)))
    assert len(series) == len(products) + int(extras)
    if extras:
        assert metas[0].get('LabelProduct') is None
        for source, image in zip(sources, next(iter(series.values()))):
            np.testing.assert_array_equal(source.data, image.data)


def test_legacy_reformat_flags_warn_and_emit_only_native_series(process_runtime, caplog):
    import logging
    helpers, sources, _ = process_runtime
    config = {'parameters': dict(
        helpers['OPENRECON_DEFAULTS'], ssparc='desikan', sendoriginal=True,
        ssreslicesagittal=True, ssreslicecoronal=True,
    )}
    with caplog.at_level(logging.WARNING):
        outputs = _session_outputs(helpers, sources, config, None)
    series = _series_by_index(outputs)
    assert [meta['SeriesDescription'] for _, meta in series.values()] == [
        't1w_original', 't1w_synthseg', 't1w_desikan',
    ]
    assert 'ssreslicesagittal, ssreslicecoronal' in caplog.text
    assert 'scanner MPR' in caplog.text


@pytest.mark.parametrize('missing_name', ['input_synthseg.nii.gz', 'input_desikan.nii.gz'])
def test_process_image_rejects_missing_required_product(process_runtime, missing_name):
    helpers, sources, _ = process_runtime
    inference = helpers['_run_synthseg_command']

    def incomplete_inference(command, output_dir):
        inference(command, output_dir)
        (output_dir / missing_name).unlink()

    helpers['_run_synthseg_command'] = incomplete_inference
    config = {'parameters': dict(helpers['OPENRECON_DEFAULTS'], ssparc='desikan')}
    with pytest.raises(FileNotFoundError, match=missing_name):
        _session_outputs(helpers, sources, config, None)


@pytest.mark.parametrize('invalid', ['shape', 'fractional', 'overflow'])
def test_process_image_rejects_invalid_label_product(process_runtime, invalid):
    import nibabel as nib
    helpers, sources, _ = process_runtime
    inference = helpers['_run_synthseg_command']

    def invalid_inference(command, output_dir):
        inference(command, output_dir)
        path = output_dir / 'input_synthseg.nii.gz'
        image = nib.load(path)
        labels = np.asarray(image.dataobj).astype(np.float32)
        if invalid == 'shape':
            labels = labels[:2]
        else:
            labels[0, 0, 0] = 0.5 if invalid == 'fractional' else 32768
        nib.save(nib.Nifti1Image(labels, image.affine), path)

    helpers['_run_synthseg_command'] = invalid_inference
    config = {'parameters': dict(helpers['OPENRECON_DEFAULTS'], ssparc='desikan')}
    with pytest.raises(ValueError, match='Label product'):
        _session_outputs(helpers, sources, config, None)


def test_missing_source_type_uses_each_product_identity(process_runtime):
    import ismrmrd
    helpers, sources, _ = process_runtime
    for source in sources:
        meta = ismrmrd.Meta.deserialize(source.attribute_string)
        del meta['ImageType']
        del meta['ImageTypeValue4']
        source.attribute_string = meta.serialize()
    config = {'parameters': dict(helpers['OPENRECON_DEFAULTS'], ssparc='both', sendoriginal=False,
                                 sssegmentheader=False)}
    outputs = _session_outputs(helpers, sources, config, None)
    for image in outputs:
        meta = ismrmrd.Meta.deserialize(image.attribute_string)
        product = meta['LabelProduct']
        assert meta['ImageType'] == f'DERIVED\\PRIMARY\\SEGMENTATION\\{SHORT_PRODUCT[product]}_HDR'
        assert meta['ImageTypeValue4'] == f'{SHORT_PRODUCT[product]}_HDR'


def _series_by_index(outputs):
    import ismrmrd
    series = {}
    for image in outputs:
        series.setdefault(image.getHead().image_series_index, []).append(image)
    return {index: (images, ismrmrd.Meta.deserialize(images[0].attribute_string))
            for index, images in series.items()}


def _mrd_header(birth='1961-03-02', gender='F', study='2025-03-01', field_strength=None):
    from types import SimpleNamespace
    return SimpleNamespace(
        subjectInformation=SimpleNamespace(patientBirthdate=birth, patientGender=gender),
        studyInformation=SimpleNamespace(studyDate=study),
        acquisitionSystemInformation=SimpleNamespace(systemFieldStrength_T=field_strength),
    )


@pytest.mark.parametrize('field_strength, model, fast, norms_file, reason', [
    (6.98, 'synthseg', True, 'brainquant_norms_7t.json', 'the scanner field strength is 6.98 T and SynthSeg ran in fast mode'),
    (6.98, 'synthseg', False, 'brainquant_norms_7t_normal.json', 'the scanner field strength is 6.98 T and SynthSeg ran in normal mode'),
    (2.89, 'synthseg', True, 'brainquant_norms.json', 'the scanner field strength is 2.89 T and SynthSeg ran in fast mode'),
    (2.89, 'synthseg', False, 'brainquant_norms_normal.json', 'the scanner field strength is 2.89 T and SynthSeg ran in normal mode'),
    (None, 'synthseg', False, 'brainquant_norms_normal.json', 'the scanner field strength is not in the header and SynthSeg ran in normal mode'),
    # mri_synthseg forces fast mode for SynthSeg-robust, so ssfast=False still gets the fast norms.
    (2.89, 'robust', False, 'brainquant_norms.json', 'the scanner field strength is 2.89 T and SynthSeg ran in fast mode'),
])
def test_brainquant_reference_follows_field_strength_and_mode(
        process_runtime, caplog, field_strength, model, fast, norms_file, reason):
    import logging
    helpers, sources, _ = process_runtime
    config = {'parameters': dict(helpers['OPENRECON_DEFAULTS'], ssvolumes='report', ssmodel=model, ssfast=fast)}
    with caplog.at_level(logging.INFO):
        outputs = _session_outputs(helpers, sources, config, _mrd_header(field_strength=field_strength))
    assert _series_by_index(outputs)[max(_series_by_index(outputs))][1]['SeriesDescription'] == 't1w_brainquant'
    assert f'({norms_file}), chosen because {reason}' in caplog.text
    command = helpers['inference_commands'][-1]
    assert ('--fast' in command or '--robust' in command) == ('_normal' not in norms_file)


@pytest.mark.parametrize('extras', [False, True])
def test_brainquant_report_is_the_last_distinct_series(process_runtime, caplog, extras):
    import logging
    helpers, sources, _ = process_runtime
    config = {'parameters': dict(helpers['OPENRECON_DEFAULTS'], ssvolumes='report', ssparc='desikan',
                                 sendoriginal=extras)}
    with caplog.at_level(logging.INFO):
        outputs = _session_outputs(helpers, sources, config, _mrd_header())
    series = _series_by_index(outputs)
    last_index = max(series)
    images, meta = series[last_index]
    assert list(series) == list(range(2, last_index + 1))
    assert meta['SeriesDescription'] == 't1w_brainquant'
    assert meta['SeriesNumberRangeNameUID'] == 't1w_brainquant'
    assert meta['ImageTypeValue4'] == 'BRAINQUANT'
    assert 'LUTFileName' not in meta and 'LabelProduct' not in meta
    assert meta['Keep_image_geometry'] == '0'
    assert len({m['SeriesInstanceUID'] for _, m in series.values()}) == len(series)
    assert [m.get('LabelProduct') for _, m in series.values() if m.get('LabelProduct')] == ['synthseg', 'desikan']
    assert len(images) == 1
    pages = images[0].data[0]
    assert pages.shape[0] == 2 and pages.shape[1] >= 1024 and pages.shape[2] >= 1024
    for page in pages:
        assert page.max() <= 4095
        assert 0.005 < float(np.mean(page < 2048)) < 0.5
    helpers['_validate_synthseg_output_contract'](outputs, {1}, {'series_description': 't1w'}, 'test')
    assert '--vol' in helpers['inference_commands'][-1]
    subject_lines = [r.getMessage() for r in caplog.records if 'report subject' in r.getMessage()]
    assert subject_lines == ['SynthSeg brain volume report subject: age source=header sex source=header']
    structures = re.findall(r'SYNTHSEG_BRAINQUANT structure=(\S+) volume_ml=', caplog.text)
    assert structures[0] == 'hippocampus_left' and len(structures) == 10
    assert 'structure=hippocampus_left volume_ml=3.900 ' in caplog.text


def test_brainquant_off_leaves_outputs_and_command_unchanged(process_runtime):
    helpers, sources, _ = process_runtime
    config = {'parameters': dict(helpers['OPENRECON_DEFAULTS'], ssquantage=40)}
    outputs = _session_outputs(helpers, sources, config, _mrd_header())
    series = _series_by_index(outputs)
    assert [meta['SeriesDescription'] for _, meta in series.values()] == ['t1w_original', 't1w_synthseg']
    assert '--vol' not in helpers['inference_commands'][-1]


def test_brainquant_is_skipped_with_synthseg_v1(process_runtime, caplog):
    import logging
    helpers, sources, _ = process_runtime
    config = {'parameters': dict(helpers['OPENRECON_DEFAULTS'], ssvolumes='report', ssmodel='v1')}
    with caplog.at_level(logging.WARNING):
        outputs = _session_outputs(helpers, sources, config, None)
    series = _series_by_index(outputs)
    assert [meta['SeriesDescription'] for _, meta in series.values()] == ['t1w_original', 't1w_synthseg']
    assert 'brain volume report is skipped' in caplog.text


def test_brainquant_report_rejected_by_output_contract_keeps_other_outputs(process_runtime, caplog):
    import logging
    helpers, sources, _ = process_runtime
    build_report = helpers['_build_brainquant_report_image']

    def report_reusing_source_series(pages, source_image, source_identity, series_index):
        report = build_report(pages, source_image, source_identity, series_index)
        head = report.getHead()
        head.image_series_index = source_image.getHead().image_series_index
        report.setHead(head)
        return report

    helpers['_build_brainquant_report_image'] = report_reusing_source_series
    config = {'parameters': dict(helpers['OPENRECON_DEFAULTS'], ssvolumes='report')}
    with caplog.at_level(logging.ERROR):
        outputs = _session_outputs(helpers, sources, config, _mrd_header())
    series = _series_by_index(outputs)
    assert [meta['SeriesDescription'] for _, meta in series.values()] == ['t1w_original', 't1w_synthseg']
    assert 'omitting the report series' in caplog.text


def test_brainquant_failure_omits_only_the_report(process_runtime, tmp_path, caplog):
    import logging
    import brainquant
    helpers, sources, _ = process_runtime
    brainquant.NORMS_DIR = tmp_path / 'missing_norms'
    config = {'parameters': dict(helpers['OPENRECON_DEFAULTS'], ssvolumes='report')}
    with caplog.at_level(logging.ERROR):
        outputs = _session_outputs(helpers, sources, config, None)
    series = _series_by_index(outputs)
    assert [meta['SeriesDescription'] for _, meta in series.values()] == ['t1w_original', 't1w_synthseg']
    assert 'omitting the report series' in caplog.text


def _import_synthseg(monkeypatch):
    """Import the adapter, standing in for the MRD server modules outside its image."""
    import importlib
    import sys
    import types

    stubs = {
        "constants": types.SimpleNamespace(MRD_LOGGING_INFO=1, MRD_LOGGING_ERROR=4),
        "mrdhelper": types.SimpleNamespace(
            get_json_config_param=lambda config, key, default=None, **kwargs: (
                config["parameters"].get(key, default)
            ),
        ),
    }
    for name, stub in stubs.items():
        try:
            importlib.import_module(name)
        except ImportError:
            monkeypatch.setitem(sys.modules, name, stub)
    monkeypatch.delitem(sys.modules, "synthseg", raising=False)
    monkeypatch.syspath_prepend(str(RECIPE_DIR))
    return importlib.import_module("synthseg")


def _mrd_series(series_index, description, slices=2):
    import ismrmrd

    images = []
    for index in range(slices):
        image = ismrmrd.Image.from_array(np.ones((1, 1, 4, 4), dtype=np.int16), transpose=False)
        head = image.getHead()
        head.field_of_view = (4.0, 4.0, 1.0)
        head.position = (0.0, 0.0, float(index))
        head.read_dir, head.phase_dir, head.slice_dir = (1.0, 0.0, 0.0), (0.0, 1.0, 0.0), (0.0, 0.0, 1.0)
        head.image_series_index, head.image_index, head.slice = series_index, index + 1, index
        image.setHead(head)
        meta = ismrmrd.Meta()
        meta["SeriesDescription"] = description
        meta["SeriesNumberRangeNameUID"] = f"{description}_group"
        meta["SeriesInstanceUID"] = f"1.2.3.{series_index}"
        meta["ImageType"], meta["ImageTypeValue4"] = "ORIGINAL\\PRIMARY\\M\\ND", "ND"
        image.attribute_string = meta.serialize()
        images.append(image)
    return images


class _RecordingConnection:
    def __init__(self, images):
        self.images = images
        self.sent = []
        self.logs = []
        self.closed = False

    def __iter__(self):
        yield from self.images
        yield None

    def send_image(self, images):
        self.sent.append(list(images))

    def send_logging(self, level, text):
        self.logs.append((level, text))

    def send_close(self):
        self.closed = True


def _sent_series(connection):
    import ismrmrd

    return {
        int(batch[0].getHead().image_series_index): ismrmrd.Meta.deserialize(
            batch[0].attribute_string
        )["SeriesDescription"]
        for batch in connection.sent
    }


@pytest.mark.parametrize("send_original", [False, True])
@pytest.mark.parametrize("extras", [False, True])
def test_session_keeps_output_series_unique_across_inputs(
    process_runtime, monkeypatch, tmp_path, send_original, extras,
):
    import ismrmrd

    helpers, _, _ = process_runtime
    adapter = _import_synthseg(monkeypatch)
    monkeypatch.setattr(adapter, "debugFolder", str(tmp_path))
    for name in ("_run_synthseg_command", "_resolve_synthseg_models"):
        monkeypatch.setattr(adapter, name, helpers[name])
    descriptions = ("MP2RAGE_UNI-DEN_ND", "MP2RAGE_UNI-DEN")
    connection = _RecordingConnection(
        _mrd_series(4, descriptions[0]) + _mrd_series(7, descriptions[1]),
    )
    config = {"parameters": dict(
        adapter.OPENRECON_DEFAULTS, ssparc="both", sendoriginal=send_original,
        ssvolumes="report" if extras else "none", ssquantage=40,
    )}

    adapter.process(connection, config, None)

    assert connection.closed
    assert connection.logs == []
    series = {}
    for batch in connection.sent:
        for image in batch:
            series.setdefault(int(image.getHead().image_series_index), []).append(image)
    for index, images in series.items():
        metas = [ismrmrd.Meta.deserialize(image.attribute_string) for image in images]
        names = {meta["SeriesDescription"] for meta in metas}
        assert len(names) == 1, f"Output series {index} merged distinct products: {names}"
        assert len({meta["SeriesInstanceUID"] for meta in metas}) == 1
    assert min(series) > 7
    suffixes = ["synthseg", "desikan", "glasser_approx"]
    if send_original:
        suffixes.append("original")
    if extras:
        suffixes.append("brainquant")
    assert set(_sent_series(connection).values()) == {
        f"{description}_{suffix}" for description in descriptions for suffix in suffixes
    }
    assert len(series) == len(descriptions) * len(suffixes)


def test_originals_of_every_series_are_sent_before_synthseg_and_survive_its_failure(monkeypatch):
    adapter = _import_synthseg(monkeypatch)
    connection = _RecordingConnection(_mrd_series(1, "first") + _mrd_series(5, "second"))
    sent_before_run = []

    def failing_process_image(images, connection_, config, metadata, **kwargs):
        sent_before_run.append(_sent_series(connection))
        raise RuntimeError("SynthSeg failed")

    monkeypatch.setattr(adapter, "process_image", failing_process_image)
    adapter.process(connection, {"parameters": {}}, None)

    assert connection.closed
    assert sent_before_run == [{6: "first_original", 7: "second_original"}]
    assert _sent_series(connection) == {6: "first_original", 7: "second_original"}
    assert [len(batch) for batch in connection.sent] == [2, 2]
    assert "SynthSeg failed" in connection.logs[-1][1]


def test_without_sendoriginal_a_synthseg_failure_returns_nothing(monkeypatch):
    adapter = _import_synthseg(monkeypatch)
    connection = _RecordingConnection(_mrd_series(1, "first"))
    monkeypatch.setattr(
        adapter, "process_image", lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("SynthSeg failed")),
    )
    adapter.process(connection, {"parameters": {"sendoriginal": False}}, None)

    assert connection.closed
    assert connection.sent == []
    assert "SynthSeg failed" in connection.logs[-1][1]


def test_source_geometry_minihead_stays_inside_xprotocol_and_updates_array_size():
    helpers = _output_helpers()
    minihead = (
        "<XProtocol>\r\n"
        "{\r\n"
        '  <ParamMap."DICOM">\r\n'
        "  {\r\n"
        '    <ParamString."SeriesDescription">  { "t1_mprage" }\r\n'
        '    <ParamString."ImageTypeValue3">  { "M" }\r\n'
        '    <ParamString."LUTFileName">  { "MicroDeltaHotMetal.pal" }\r\n'
        '    <ParamArray."ImageTypeValue4">\r\n'
        "    {\r\n"
        "      <DefaultSize> 2\r\n"
        "      <MaxSize> 2147483647\r\n"
        '      <Default> <ParamString."">{ }\r\n'
        '      { "NORM" }\r\n'
        '      { "DIS2D" }\r\n'
        "    }\r\n"
        '    <ParamLong."SliceNo">  { <Precision> 1  4 }\r\n'
        "  }\r\n"
        '  <ParamMap."CONTROL">\r\n'
        "  {\r\n"
        '    <ParamLong."AnatomicalSliceNo">  { 4 }\r\n'
        "  }\r\n"
        "}\r\n"
    )
    patched, changed = helpers["_patch_source_image_header_ice_minihead"](
        minihead,
        series_description="t1_mprage_synthseg",
        series_grouping="t1_mprage_synthseg",
        series_uid="2.25.100",
        sop_uid="2.25.101",
        image_type="DERIVED\\PRIMARY\\SEGMENTATION\\SYNTHSEG_SEG",
        image_type_value4_tokens=["SYNTHSEG_SEG"],
        exam_data_role=helpers["_format_exam_data_role_sequential_number"](9),
        slice_index=7,
        image_index=8,
        sequence_description_additional="openrecon",
    )
    assert changed
    # Nothing appended after the closing XProtocol brace.
    assert patched.rstrip().endswith("}")
    dicom_map = helpers["_minihead_param_map_text"](patched, "DICOM")
    control_map = helpers["_minihead_param_map_text"](patched, "CONTROL")
    assert '<ParamString."ImageType">\t{ "DERIVED\\PRIMARY\\SEGMENTATION\\SYNTHSEG_SEG" }' in dicom_map
    assert '<ParamString."SequenceDescriptionAdditional">\t{ "openrecon" }' in dicom_map
    assert '<ParamString."ImageTypeValue3">' not in patched
    assert '<ParamString."LUTFileName">' not in patched
    assert "<DefaultSize> 1" in dicom_map
    assert "<DefaultSize> 2" not in dicom_map
    assert helpers["_extract_minihead_array_tokens"](patched, "ImageTypeValue4") == ["SYNTHSEG_SEG"]
    assert '<ParamLong."SliceNo">  { <Precision> 1 7 }' in dicom_map
    assert helpers["_extract_minihead_long_value"](patched, "SliceNo") == 7
    assert '<ParamLong."ChronSliceNo">\t{ 7 }' in control_map
    assert '<ParamLong."NumberInSeries">\t{ 8 }' in dicom_map

