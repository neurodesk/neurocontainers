import base64
import importlib.util
import json
import os
import sys
import types
from pathlib import Path

import ismrmrd
import nibabel as nib
import numpy as np
import pydicom
import yaml


def _install_openrecon_stubs():
    sys.modules.setdefault(
        "constants",
        types.SimpleNamespace(MRD_LOGGING_INFO=1, MRD_LOGGING_ERROR=3),
    )

    def get_json_config_param(config, key, default=None, type=None):
        if isinstance(config, str):
            try:
                config = json.loads(config)
            except json.JSONDecodeError:
                return default
        if not isinstance(config, dict):
            return default
        if key in config:
            return config[key]
        parameters = config.get("parameters")
        if isinstance(parameters, dict) and key in parameters:
            return parameters[key]
        return default

    sys.modules.setdefault(
        "mrdhelper",
        types.SimpleNamespace(get_json_config_param=get_json_config_param),
    )


_install_openrecon_stubs()
import openmsk  # noqa: E402


def first(meta, key):
    value = meta.get(key)
    if isinstance(value, (list, tuple)):
        return value[0] if value else None
    return value


def make_image():
    image = ismrmrd.Image.from_array(np.ones((4, 4), dtype=np.uint16), transpose=False)
    header = image.getHead()
    header.image_type = ismrmrd.IMTYPE_MAGNITUDE
    header.image_series_index = 1
    header.image_index = 1
    header.slice = 0
    header.field_of_view[:] = [4.0, 4.0, 1.0]
    header.matrix_size[:] = [4, 4, 1]
    image.setHead(header)
    return image


def make_series_image(series_index, slice_index, position_z, series_name, *, echo_time=None):
    image = make_image()
    header = image.getHead()
    header.image_series_index = series_index
    header.image_index = slice_index + 1
    header.slice = slice_index
    header.position[:] = [0.0, 0.0, float(position_z)]
    image.setHead(header)

    meta = ismrmrd.Meta()
    meta["SeriesDescription"] = series_name
    meta["SequenceDescription"] = series_name
    meta["ProtocolName"] = series_name
    if echo_time is not None:
        meta["EchoTime"] = str(echo_time)
    image.attribute_string = meta.serialize()
    return image


def make_set_separated_qdess_images(slice_count=80):
    images = []
    for slice_index in range(slice_count):
        for set_index in (0, 1):
            image = make_series_image(
                1,
                slice_index,
                float(slice_index),
                "knee_qDESS_0.36x0.36x1_omsk_0.1.4",
                echo_time=5.05,
            )
            header = image.getHead()
            header.set = set_index
            header.image_index = slice_index * 2 + set_index + 1
            image.setHead(header)
            images.append(image)
    return images


def make_source_image_with_minihead():
    image = make_image()
    minihead = """<ParamString."SeriesDescription">\t{ "source_series" }
<ParamString."SequenceDescription">\t{ "source_series" }
<ParamString."ProtocolName">\t{ "source_series" }
<ParamString."SeriesNumberRangeNameUID">\t{ "source_group" }
<ParamString."SeriesInstanceUID">\t{ "1.2.3" }
<ParamString."SOPInstanceUID">\t{ "1.2.3.4" }
<ParamString."ImageType">\t{ "ORIGINAL\\PRIMARY\\M\\NONE" }
<ParamString."ImageTypeValue3">\t{ "M" }
<ParamArray."ImageTypeValue3">
{
    <DefaultSize> 1
    <MaxSize> 2147483647
    <Default> <ParamString."">{ }
    { "M" }
}
<ParamArray."ImageTypeValue4">
{
    <DefaultSize> 1
    <MaxSize> 2147483647
    <Default> <ParamString."">{ }
    { "NONE" }
}
<ParamLong."SliceNo">\t{ 99 }
"""
    meta = ismrmrd.Meta()
    meta["SeriesDescription"] = "source_series"
    meta["SequenceDescription"] = "source_sequence"
    meta["ProtocolName"] = "source_protocol"
    meta["SeriesNumberRangeNameUID"] = "source_group"
    meta["SOPInstanceUID"] = "1.2.3.4"
    meta["DicomImageType"] = "ORIGINAL\\PRIMARY\\M\\NONE"
    meta["ImageType"] = "NONE"
    meta["ImageTypeValue3"] = "M"
    meta["ImageTypeValue4"] = "NONE"
    meta["IceMiniHead"] = base64.b64encode(minihead.encode("utf-8")).decode("ascii")
    image.attribute_string = meta.serialize()
    return image


def decoded_minihead(meta):
    return base64.b64decode(first(meta, "IceMiniHead")).decode("utf-8")


def exam_role_number(value):
    return f"<CategoryEntry>{int(value)}</CategoryEntry>"


def test_segment_meta_patches_scanner_visible_minihead_identity():
    source = make_source_image_with_minihead()

    meta = openmsk._derived_meta(
        source,
        openmsk.SEGMENT_SERIES_NAME,
        "2.25.123",
        openmsk.SEGMENT_SERIES_INDEX,
        2,
        openmsk.SEGMENT_IMAGE_TYPE,
        "Segmentation",
        "OpenMSK segmentation",
        7,
        source_geometry_segment=True,
        slice_count=80,
    )
    minihead = decoded_minihead(meta)

    assert first(meta, "DataRole") == "Segmentation"
    assert first(meta, "SeriesDescription") == openmsk.SEGMENT_SERIES_NAME
    assert first(meta, "SeriesNumberRangeNameUID") == "openmsk_segmentation_101"
    assert first(meta, "SOPInstanceUID") != "1.2.3.4"
    assert first(meta, "ImageTypeValue3") is None
    assert first(meta, "ImageTypeValue4") == openmsk.SEGMENT_IMAGE_TYPE_VALUE4
    assert first(meta, "LUTFileName") is None
    assert first(meta, "SegmentSourceGeometry") == "1"
    assert first(meta, "SegmentOutputGeometry") == "2d"
    assert first(meta, "SegmentPostProcessingChildRole") == str(openmsk.SEGMENT_SERIES_INDEX)
    assert exam_role_number(openmsk.SEGMENT_SERIES_INDEX) in first(meta, "ExamDataRole")
    assert first(meta, "NumberInSeries") == "3"
    assert first(meta, "SliceNo") == "2"
    assert '<ParamString."SeriesDescription">\t{ "openmsk_segmentation" }' in minihead
    assert '<ParamString."SeriesNumberRangeNameUID">\t{ "openmsk_segmentation_101" }' in minihead
    assert '<ParamString."SOPInstanceUID">\t{ "1.2.3.4" }' not in minihead
    assert "ImageTypeValue3" not in minihead
    assert "LUTFileName" not in minihead
    assert '<ParamString."ExamDataRole">' in minihead
    assert exam_role_number(openmsk.SEGMENT_SERIES_INDEX) in minihead
    assert '<Default> <ParamString."">{ }' in minihead
    assert f'    {{ "{openmsk.SEGMENT_IMAGE_TYPE_VALUE4}" }}' in minihead
    assert f'    "{openmsk.SEGMENT_IMAGE_TYPE_VALUE4}"' not in minihead
    assert '<ParamLong."SliceNo">\t{ 2 }' in minihead


def test_derived_segment_and_subregion_drop_palette_and_keep_cs_image_type(tmp_path):
    source = make_source_image_with_minihead()
    source_meta = ismrmrd.Meta.deserialize(source.attribute_string)
    source_meta["LUTFileName"] = "MicroDeltaHotMetal.pal"
    minihead = decoded_minihead(source_meta) + '<ParamString."LUTFileName">\t{ "MicroDeltaHotMetal.pal" }\n'
    source_meta["IceMiniHead"] = base64.b64encode(minihead.encode("utf-8")).decode("ascii")
    source.attribute_string = source_meta.serialize()

    label_xyz = np.array(
        [
            [0, 1, 2, 3],
            [4, 5, 6, 7],
            [8, 9, 0, 0],
            [0, 0, 0, 0],
        ],
        dtype=np.int16,
    )[:, :, None]
    label_path = tmp_path / "openmsk_rss_all-labels.nii.gz"
    nib.save(nib.Nifti1Image(label_xyz, np.eye(4)), label_path)

    for series_index, series_name, image_type, value4 in (
        (
            openmsk.SEGMENT_SERIES_INDEX,
            openmsk.SEGMENT_SERIES_NAME,
            openmsk.SEGMENT_IMAGE_TYPE,
            openmsk.SEGMENT_IMAGE_TYPE_VALUE4,
        ),
        (
            openmsk.SUBREGION_SERIES_INDEX,
            openmsk.SUBREGION_SERIES_NAME,
            openmsk.SUBREGION_IMAGE_TYPE,
            openmsk.SUBREGION_IMAGE_TYPE_VALUE4,
        ),
    ):
        outputs = openmsk._nifti_to_mrd_images(
            label_path,
            [source],
            series_index,
            series_name,
            image_type,
            data_role="Segmentation",
            dtype=np.int16,
            comment="OpenMSK labels",
            source_geometry_segment=True,
        )
        meta = ismrmrd.Meta.deserialize(outputs[0].attribute_string)
        patched_minihead = decoded_minihead(meta)

        assert "LUTFileName" not in meta
        assert "LUTFileName" not in patched_minihead
        assert "ImageTypeValue3" not in meta
        assert "ImageTypeValue3" not in patched_minihead
        assert first(meta, "ImageType") == image_type
        assert first(meta, "ImageTypeValue4") == value4
        parts = first(meta, "ImageType").split("\\")
        assert len(parts) == 4
        for part in parts:
            assert 1 <= len(part) <= 16
            assert part == part.upper()

    for image_type in (
        openmsk.SEGMENT_IMAGE_TYPE,
        openmsk.SUBREGION_IMAGE_TYPE,
        openmsk.T2MAP_IMAGE_TYPE,
        openmsk.METRICS_REPORT_IMAGE_TYPE,
    ):
        parts = image_type.split("\\")
        assert len(parts) == 4
        assert all(1 <= len(part) <= 16 and part == part.upper() for part in parts)


def test_xprotocol_minihead_inserts_exam_data_role_inside_dicom_param_map():
    source = make_image()
    xprotocol_minihead = (
        "<XProtocol>\r\n"
        "{\r\n"
        '  <ParamMap."DICOM">\r\n'
        "  {\r\n"
        '    <ParamLong."NumberInSeries">{ <Precision> 1 8 }\r\n'
        '    <ParamLong."SliceNo">{  }\r\n'
        '    <ParamString."SeriesDescription">{  }\r\n'
        '    <ParamString."ExamDataRole">{  }\r\n'
        '    <ParamString."ImageTypeValue3">{ "M" }\r\n'
        '    <ParamString."LUTFileName">{ "MicroDeltaHotMetal.pal" }\r\n'
        '    <ParamString."SOPInstanceUID">{ "1.2.826.0.1.99" }\r\n'
        '    <ParamArray."ImageTypeValue4">\r\n'
        "    {\r\n"
        "      <DefaultSize> 2\r\n"
        "      <MaxSize> 2147483647\r\n"
        '      <Default> <ParamString."">{ }\r\n'
        '      { "NORM" }\r\n'
        '      { "DIS2D" }\r\n'
        "    }\r\n"
        "  }\r\n"
        '  <ParamMap."CONTROL">\r\n'
        "  {\r\n"
        '    <ParamString."SeriesInstanceUID">{ "1.2.826.0.1.1" }\r\n'
        "  }\r\n"
        "}\r\n"
    )
    meta_in = ismrmrd.Meta()
    meta_in["IceMiniHead"] = base64.b64encode(xprotocol_minihead.encode("utf-8")).decode("ascii")
    source.attribute_string = meta_in.serialize()

    meta_out = openmsk._derived_meta(
        source,
        openmsk.SEGMENT_SERIES_NAME,
        "2.25.999",
        openmsk.SEGMENT_SERIES_INDEX,
        0,
        openmsk.SEGMENT_IMAGE_TYPE,
        "Segmentation",
        "OpenMSK segmentation",
        9,
        source_geometry_segment=True,
        slice_count=80,
    )
    patched = decoded_minihead(meta_out)
    assert patched.rstrip().endswith("}")
    dicom_start = patched.index('<ParamMap."DICOM">')
    control_start = patched.index('<ParamMap."CONTROL">')
    dicom_block = patched[dicom_start:control_start]
    control_block = patched[control_start:]

    assert '<ParamString."ExamDataRole">' in dicom_block
    assert patched.count('<ParamString."ExamDataRole">') == 1
    assert exam_role_number(openmsk.SEGMENT_SERIES_INDEX) in dicom_block
    assert '<ParamString."SeriesDescription">{ "openmsk_segmentation" }' in dicom_block
    assert '<ParamString."SequenceDescriptionAdditional">\t{ "openrecon" }' in dicom_block
    assert '<ParamLong."NumberInSeries">{ <Precision> 1 1 }' in dicom_block
    assert patched.count('<ParamLong."NumberInSeries">') == 1
    assert '<ParamLong."SliceNo">{ 0 }' in dicom_block
    assert patched.count('<ParamLong."SliceNo">') == 1
    assert "<DefaultSize> 1\r\n" in dicom_block
    assert dicom_block.count(f'{{ "{openmsk.SEGMENT_IMAGE_TYPE_VALUE4}" }}\r\n') == 1
    assert '"NORM"' not in dicom_block and '"DIS2D"' not in dicom_block
    for control_field in (
        "AnatomicalPartitionNo",
        "AnatomicalSliceNo",
        "ChronSliceNo",
        "IsmrmrdSliceNo",
    ):
        assert f'<ParamLong."{control_field}">' in control_block
        assert f'<ParamLong."{control_field}">' not in dicom_block
    assert "ImageTypeValue3" not in patched
    assert "LUTFileName" not in patched


def test_t2map_sanitizes_nonfinite_voxels_and_preserves_magnitude_value3(tmp_path):
    source = make_source_image_with_minihead()
    t2_xyz = np.array(
        [
            [35.0, np.nan, np.inf, -np.inf],
            [40.0, 0.0, 25.0, 50.0],
            [0.0, 0.0, 0.0, 0.0],
            [0.0, 0.0, 0.0, 0.0],
        ],
        dtype=np.float32,
    )[:, :, None]
    t2_path = tmp_path / "openmsk_rss_t2map.nii.gz"
    nib.save(nib.Nifti1Image(t2_xyz, np.eye(4)), t2_path)

    outputs = openmsk._nifti_to_mrd_images(
        t2_path,
        [source],
        openmsk.T2MAP_SERIES_INDEX,
        openmsk.T2MAP_SERIES_NAME,
        openmsk.T2MAP_IMAGE_TYPE,
        data_role="Image",
        dtype=np.float32,
        comment="OpenMSK T2 map",
        source_geometry_segment=False,
    )
    pixels = np.asarray(outputs[0].data)
    meta = ismrmrd.Meta.deserialize(outputs[0].attribute_string)
    assert np.all(np.isfinite(pixels))
    assert float(np.max(pixels)) == 50.0
    assert "LUTFileName" not in meta
    assert first(meta, "ImageTypeValue3") == "M"
    assert first(meta, "ImageTypeValue4") == openmsk.T2MAP_IMAGE_TYPE_VALUE4


def test_derived_and_passthrough_series_mint_unique_uids_per_run(tmp_path):
    source = make_image()
    label_path = tmp_path / "openmsk_rss_all-labels.nii.gz"
    nib.save(nib.Nifti1Image(np.ones((4, 4, 1), dtype=np.int16), np.eye(4)), label_path)

    run1 = openmsk._nifti_to_mrd_images(
        label_path,
        [source],
        openmsk.SEGMENT_SERIES_INDEX,
        openmsk.SEGMENT_SERIES_NAME,
        openmsk.SEGMENT_IMAGE_TYPE,
        data_role="Segmentation",
        dtype=np.int16,
        comment="OpenMSK segmentation",
        source_geometry_segment=True,
    )
    run2 = openmsk._nifti_to_mrd_images(
        label_path,
        [source],
        openmsk.SEGMENT_SERIES_INDEX,
        openmsk.SEGMENT_SERIES_NAME,
        openmsk.SEGMENT_IMAGE_TYPE,
        data_role="Segmentation",
        dtype=np.int16,
        comment="OpenMSK segmentation",
        source_geometry_segment=True,
    )
    meta1 = ismrmrd.Meta.deserialize(run1[0].attribute_string)
    meta2 = ismrmrd.Meta.deserialize(run2[0].attribute_string)
    assert first(meta1, "SeriesInstanceUID") != first(meta2, "SeriesInstanceUID")
    assert first(meta1, "SOPInstanceUID") != first(meta2, "SOPInstanceUID")

    pass1 = openmsk._restamp_images(
        [source], openmsk.ORIGINAL_SERIES_INDEX, "openmsk_original", "ORIGINAL", "OpenMSK original"
    )
    pass2 = openmsk._restamp_images(
        [source], openmsk.ORIGINAL_SERIES_INDEX, "openmsk_original", "ORIGINAL", "OpenMSK original"
    )
    pmeta1 = ismrmrd.Meta.deserialize(pass1[0].attribute_string)
    pmeta2 = ismrmrd.Meta.deserialize(pass2[0].attribute_string)
    assert first(pmeta1, "SeriesInstanceUID") != first(pmeta2, "SeriesInstanceUID")
    assert first(pmeta1, "SOPInstanceUID") != first(pmeta2, "SOPInstanceUID")


def test_original_passthrough_preserves_source_identity_and_valid_paramarray():
    source = make_source_image_with_minihead()

    restamped = openmsk._restamp_images(
        [source],
        openmsk.ORIGINAL_SERIES_INDEX,
        "openmsk_original",
        "ORIGINAL",
        "OpenMSK original",
    )

    meta = ismrmrd.Meta.deserialize(restamped[0].attribute_string)
    minihead = decoded_minihead(meta)

    assert first(meta, "SeriesDescription") == "source_series"
    assert first(meta, "SequenceDescription") == "source_sequence"
    assert first(meta, "ProtocolName") == "source_protocol"
    assert first(meta, "SeriesNumberRangeNameUID") == "openmsk_original_100"
    assert first(meta, "SOPInstanceUID") != "1.2.3.4"
    assert first(meta, "DicomImageType") == "ORIGINAL\\PRIMARY\\M\\NONE"
    assert first(meta, "ImageType") == "NONE"
    assert first(meta, "ImageTypeValue3") is None
    assert first(meta, "ImageTypeValue4") == "NONE"
    assert '<ParamString."SeriesDescription">\t{ "source_series" }' in minihead
    assert '<ParamString."SequenceDescription">\t{ "source_series" }' in minihead
    assert '<ParamString."ProtocolName">\t{ "source_series" }' in minihead
    assert '<ParamString."SeriesNumberRangeNameUID">\t{ "openmsk_original_100" }' in minihead
    assert '<ParamString."SOPInstanceUID">\t{ "1.2.3.4" }' not in minihead
    assert "ImageTypeValue3" not in minihead
    assert '<ParamArray."ImageTypeValue4">' in minihead
    assert '<DefaultSize> 1' in minihead
    assert '<MaxSize> 2147483647' in minihead
    assert '<Default> <ParamString."">{ }' in minihead
    assert '    { "NONE" }' in minihead
    assert '    "NONE"' not in minihead


def test_original_passthrough_splits_three_source_volumes_into_labeled_subseries():
    source_series = (
        (10, "sequenceName"),
        (11, "sequenceName_fid"),
        (12, "sequenceName_SE"),
    )
    images = [
        make_series_image(series_index, slice_index, float(slice_index), series_name)
        for series_index, series_name in source_series
        for slice_index in range(80)
    ]

    restamped = openmsk._restamp_images(
        images,
        openmsk.ORIGINAL_SERIES_INDEX,
        "openmsk_original",
        "ORIGINAL",
        "OpenMSK original",
    )

    groups = {}
    for image in restamped:
        groups.setdefault(int(image.image_series_index), []).append(image)

    assert list(groups) == [
        openmsk.ORIGINAL_SERIES_INDEX,
        openmsk.EXTRA_ORIGINAL_SERIES_INDEX_START,
        openmsk.EXTRA_ORIGINAL_SERIES_INDEX_START + 1,
    ]
    assert [len(group) for group in groups.values()] == [80, 80, 80]
    for (output_series_index, group), (_source_series_index, expected_name) in zip(
        groups.items(), source_series
    ):
        metas = [ismrmrd.Meta.deserialize(image.attribute_string) for image in group]
        assert {first(meta, "SeriesDescription") for meta in metas} == {expected_name}
        assert {first(meta, "SequenceDescription") for meta in metas} == {expected_name}
        assert {first(meta, "ProtocolName") for meta in metas} == {expected_name}
        assert {first(meta, "SeriesInstanceUID") for meta in metas} == {
            first(metas[0], "SeriesInstanceUID")
        }
        assert {first(meta, "SeriesNumberRangeNameUID") for meta in metas} == {
            f"openmsk_original_{output_series_index}"
        }
        assert [int(image.image_index) for image in group] == list(range(1, 81))

    sent_batches = []
    logviewer_messages = []
    openmsk._send_images(
        types.SimpleNamespace(
            send_image=lambda batch: sent_batches.append(batch),
            send_logging=lambda _level, message: logviewer_messages.append(message),
        ),
        restamped,
        "original_passthrough",
    )
    assert [int(batch[0].image_series_index) for batch in sent_batches] == [
        openmsk.ORIGINAL_SERIES_INDEX,
        openmsk.EXTRA_ORIGINAL_SERIES_INDEX_START,
        openmsk.EXTRA_ORIGINAL_SERIES_INDEX_START + 1,
    ]
    assert [len(batch) for batch in sent_batches] == [80, 80, 80]
    assert logviewer_messages == [
        "Returning OpenMSK source subseries: "
        f"series={series_index} name={series_name!r} images=80"
        for series_index, series_name in (
            (openmsk.ORIGINAL_SERIES_INDEX, "sequenceName"),
            (openmsk.EXTRA_ORIGINAL_SERIES_INDEX_START, "sequenceName_fid"),
            (openmsk.EXTRA_ORIGINAL_SERIES_INDEX_START + 1, "sequenceName_SE"),
        )
    ]


def test_recipe_uses_system_cuda_and_minimal_pymskt_dependencies():
    recipe = yaml.safe_load(Path("build.yaml").read_text())
    files = {entry["name"]: entry for entry in recipe["files"]}
    packaged_config = json.loads(files["openmsk_config"]["contents"])
    reference = files["pymskt_right_knee_reference"]
    reference_url = recipe["variables"]["pymskt_right_knee_reference_url"]

    assert "dosma_model_url" not in recipe["variables"]
    assert "dosma_qdess_model" not in files
    assert packaged_config["default_seg_model"] == "goyal_sagittal"
    assert (
        packaged_config["models"]["acl_qdess_bone_july_2024"]
        == packaged_config["models"]["goyal_sagittal"]
    )
    assert reference["url"] == "{{ context.pymskt_right_knee_reference_url }}"
    assert "/gattia/pymskt/" in reference_url
    assert "/main/" not in reference_url
    run_commands = [
        command
        for directive in recipe["build"]["directives"]
        for command in directive.get("run", [])
    ]
    assert any(
        '{{ get_file("pymskt_right_knee_reference") }}' in command
        and "right_knee_example.nrrd" in command
        for command in run_commands
    )
    reference_install = next(
        command
        for command in run_commands
        if "pymskt_reference_path=" in command
    )
    assert 'find_spec("pymskt")' in reference_install
    assert "import pymskt" not in reference_install
    assert "sha256sum -c -" in reference_install
    torch_install = next(
        command for command in run_commands if "torch==2.2.2+cu118" in command
    )
    assert "--no-deps" in torch_install
    assert "nvidia-nccl-cu11==2.19.3" in "\n".join(run_commands)
    assert not any("import torch, torchvision" in command for command in run_commands)

    nsm_requirement_filter = next(
        command
        for command in run_commands
        if "requirements.txt" in command and "sed -i" in command
    )
    assert "mskt" in nsm_requirement_filter

    mskt_install = next(
        command for command in run_commands if "mskt==0.1.20" in command
    )
    assert "--no-deps" in mskt_install
    assert "nnunetv2==2.4.2" in mskt_install
    assert "acvl-utils==0.2.6" in mskt_install
    assert "dynamic-network-architectures==0.3.1" in mskt_install
    dependency_commands = "\n".join(run_commands)
    for dependency in (
        "point-cloud-utils==0.34.0",
        "pyacvd==0.4.0",
        "pyvista==0.48.4",
        "vtk==9.6.2",
        "param==2.4.1",
        "cycpd==0.28",
        "batchgenerators==0.25.3",
        "connected-components-3d==4.0.0",
    ):
        assert dependency in dependency_commands
    for omitted_dependency in (
        "itkwidgets",
        "itk-core",
        "jupyter",
        "notebook",
        "traittypes",
        "pyfocusr",
    ):
        assert omitted_dependency not in dependency_commands


class FakeConnection:
    def __init__(self, items):
        self.items = list(items)
        self.closed = False
        self.logs = []

    def __iter__(self):
        return iter(self.items + [None])

    def send_logging(self, level, message):
        self.logs.append((level, message))

    def send_close(self):
        self.closed = True


def test_process_default_sends_segmentation_before_optional_postprocessing(monkeypatch):
    events = []
    source = make_image()
    source.attribute_string = ismrmrd.Meta().serialize()

    def fake_write_run_config(tmpdir, *_args):
        path = Path(tmpdir) / "openmsk_config.json"
        path.write_text("{}")
        return path

    monkeypatch.setattr(openmsk, "_write_source_nifti", lambda images, *_args: (images, (4, 4, 1)))
    monkeypatch.setattr(openmsk, "_write_run_config", fake_write_run_config)
    monkeypatch.setattr(openmsk, "_run_kneepipeline_segmentation", lambda *_args: True)
    monkeypatch.setattr(
        openmsk,
        "_find_single_output",
        lambda _output_dir, pattern: Path("openmsk_echo1_all-labels.nii.gz")
        if pattern == "*_all-labels.nii.gz"
        else None,
    )
    monkeypatch.setattr(openmsk, "_nifti_to_mrd_images", lambda *_args, **_kwargs: [make_image()])
    monkeypatch.setattr(openmsk, "_run_kneepipeline_postprocessing", lambda *_args: events.append("postprocessing") or True)
    monkeypatch.setattr(openmsk, "_send_images", lambda _connection, _images, context: events.append(context))

    connection = FakeConnection([source])
    openmsk.process(connection, {}, metadata=types.SimpleNamespace(encoding=[]))

    assert events == ["original_passthrough", "openmsk_segmentation"]
    assert connection.closed
    assert connection.logs == []


def test_process_runs_t2_postprocessing_for_qdess_segmentation_result(monkeypatch):
    events = []
    postprocessing_args = []
    source = make_image()
    source.attribute_string = ismrmrd.Meta().serialize()

    def fake_write_run_config(tmpdir, *_args):
        path = Path(tmpdir) / "openmsk_config.json"
        path.write_text("{}")
        return path

    def fake_postprocessing(_output_dir, _config_path, compute_thickness, compute_t2):
        postprocessing_args.append((compute_thickness, compute_t2))
        return True

    monkeypatch.setattr(openmsk, "_write_source_nifti", lambda images, *_args: (images, (4, 4, 1)))
    monkeypatch.setattr(openmsk, "_write_run_config", fake_write_run_config)
    monkeypatch.setattr(
        openmsk,
        "_run_kneepipeline_segmentation",
        lambda *_args: {"ok": True, "segmentation": {"is_qdess": True, "skip_steps": []}},
    )
    monkeypatch.setattr(
        openmsk,
        "_find_single_output",
        lambda _output_dir, pattern: Path("openmsk_echo1_all-labels.nii.gz")
        if pattern == "*_all-labels.nii.gz"
        else None,
    )
    monkeypatch.setattr(openmsk, "_nifti_to_mrd_images", lambda *_args, **_kwargs: [make_image()])
    monkeypatch.setattr(openmsk, "_run_kneepipeline_postprocessing", fake_postprocessing)
    monkeypatch.setattr(openmsk, "_send_images", lambda _connection, _images, context: events.append(context))

    connection = FakeConnection([source])
    openmsk.process(connection, {}, metadata=types.SimpleNamespace(encoding=[]))

    assert events == ["original_passthrough", "openmsk_segmentation"]
    assert postprocessing_args == [(False, True)]
    assert connection.closed
    assert connection.logs == []


def test_process_segments_rss_and_stages_two_echoes_for_fitting(monkeypatch):
    events = []
    segmentation_inputs = []
    writer_echo_counts = []
    echo1 = make_image()
    echo2 = make_image()
    echo1.image_index = 100
    echo2.image_index = 200
    echo1.attribute_string = ismrmrd.Meta().serialize()
    echo2.attribute_string = ismrmrd.Meta().serialize()

    def fake_write_run_config(tmpdir, *_args):
        path = Path(tmpdir) / "openmsk_config.json"
        path.write_text("{}")
        return path

    def fake_writer(echo_groups, output_dir, *_args):
        writer_echo_counts.append(sorted(len(images) for images in echo_groups.values()))
        output_dir.mkdir()
        return output_dir

    def fake_segmentation(input_path, output_dir, *_args):
        segmentation_inputs.append(Path(input_path))
        Path(output_dir, "openmsk_qdess_dicom_all-labels.nii.gz").write_text("labels")
        return {"ok": True, "segmentation": {"is_qdess": True, "skip_steps": []}}

    monkeypatch.setattr(openmsk, "_write_source_nifti", lambda images, *_args: (images, (4, 4, 1)))
    monkeypatch.setattr(openmsk, "_write_run_config", fake_write_run_config)
    monkeypatch.setattr(openmsk, "_write_synthetic_qdess_dicom_input", fake_writer)
    monkeypatch.setattr(openmsk, "_run_kneepipeline_segmentation", fake_segmentation)
    monkeypatch.setattr(openmsk, "_run_kneepipeline_postprocessing", lambda *_args: True)
    monkeypatch.setattr(openmsk, "_nifti_to_mrd_images", lambda *_args, **_kwargs: [make_image()])
    monkeypatch.setattr(openmsk, "_send_images", lambda _connection, _images, context: events.append(context))

    connection = FakeConnection([echo1, echo2])
    openmsk.process(
        connection,
        {"parameters": {"qdess_gl_area": 3132.0, "qdess_tg_us": 1560.0}},
        metadata=types.SimpleNamespace(encoding=[]),
    )

    assert writer_echo_counts == [[1, 1]]
    assert segmentation_inputs[0].name == "openmsk_rss.nii.gz"
    assert events == ["original_passthrough", "openmsk_segmentation"]
    assert connection.closed
    messages = [message for _level, message in connection.logs]
    assert any("grouping=duplicate slice position" in message for message in messages)
    assert any("computed as 2 * TR - TE1" in message for message in messages)


def test_select_primary_source_keeps_qdess_echo_series_together():
    images = [
        make_series_image(11, 0, 0.0, "wip_dess_fastwater_goyal_sag_FID"),
        make_series_image(11, 1, 1.0, "wip_dess_fastwater_goyal_sag_FID"),
        make_series_image(12, 0, 0.0, "wip_dess_fastwater_goyal_sag_SE"),
        make_series_image(12, 1, 1.0, "wip_dess_fastwater_goyal_sag_SE"),
    ]

    selection = openmsk._select_primary_source(images)

    assert set(selection["echo_groups"]) == {"FID", "SE"}
    assert [len(group) for group in selection["echo_groups"].values()] == [2, 2]
    assert len(selection["primary"]) == 2


def test_select_primary_source_combines_set_separated_echoes_from_scanner_log():
    selection = openmsk._select_primary_source(make_set_separated_qdess_images())

    assert selection["echo_grouping_method"] == "set"
    assert list(selection["echo_groups"]) == [0, 1]
    assert [len(group) for group in selection["echo_groups"].values()] == [80, 80]
    assert len(selection["primary"]) == 80
    assert {int(image.set) for image in selection["primary"]} == {0}


def test_split_echo_groups_prefers_named_dess_fid_se_over_base_series():
    images = [
        make_series_image(10, 0, 0.0, "wip_dess_fastwater_goyal_sag"),
        make_series_image(10, 1, 1.0, "wip_dess_fastwater_goyal_sag"),
        make_series_image(11, 0, 0.0, "wip_dess_fastwater_goyal_sag_FID"),
        make_series_image(11, 1, 1.0, "wip_dess_fastwater_goyal_sag_FID"),
        make_series_image(12, 0, 0.0, "wip_dess_fastwater_goyal_sag_SE"),
        make_series_image(12, 1, 1.0, "wip_dess_fastwater_goyal_sag_SE"),
    ]

    groups = openmsk._split_echo_groups(images)

    assert list(groups) == ["FID", "SE"]
    assert [int(image.image_series_index) for image in groups["FID"]] == [11, 11]
    assert [int(image.image_series_index) for image in groups["SE"]] == [12, 12]


def test_process_routes_named_fid_and_se_to_rss_and_logs_detection(monkeypatch):
    events = []
    segmentation_inputs = []
    segmentation_sources = {}
    fitting_sources = {}
    staged_fit_inputs = []
    images = [
        make_series_image(10, 0, 0.0, "sequenceName", echo_time=5.05),
        make_series_image(11, 0, 0.0, "sequenceName_fid", echo_time=5.05),
        make_series_image(12, 0, 0.0, "sequenceName_SE", echo_time=5.05),
    ]
    metadata = types.SimpleNamespace(
        encoding=[],
        sequenceParameters=types.SimpleNamespace(
            TR=[25.0],
            TE=[5.05, 5.05],
            flipAngle_deg=[30.0],
        ),
    )

    def fake_write_source_nifti(echo_groups, *_args):
        segmentation_sources.update(
            {
                key: [openmsk._source_series_name(image) for image in group]
                for key, group in echo_groups.items()
            }
        )
        return echo_groups["FID"], (4, 4, 1)

    def fake_writer(echo_groups, output_dir, *_args):
        fitting_sources.update(
            {
                key: [openmsk._source_series_name(image) for image in group]
                for key, group in echo_groups.items()
            }
        )
        output_dir.mkdir()
        Path(output_dir, "fit_marker.dcm").write_text("dicom")
        return output_dir

    def fake_write_run_config(tmpdir, *_args):
        path = Path(tmpdir) / "openmsk_config.json"
        path.write_text("{}")
        return path

    def fake_segmentation(input_path, output_dir, *_args):
        segmentation_inputs.append(Path(input_path))
        Path(output_dir, "openmsk_rss_all-labels.nii.gz").write_text("labels")
        return {
            "ok": True,
            "segmentation": {"is_qdess": False, "skip_steps": ["t2_mapping"]},
        }

    def fake_postprocessing(output_dir, _config_path, _compute_thickness, compute_t2):
        staged_fit_inputs.append(
            (
                any(
                    child.is_dir() and (child / "fit_marker.dcm").exists()
                    for child in Path(output_dir).iterdir()
                ),
                compute_t2,
            )
        )
        return True

    monkeypatch.setattr(openmsk, "_write_source_nifti", fake_write_source_nifti)
    monkeypatch.setattr(openmsk, "_write_synthetic_qdess_dicom_input", fake_writer)
    monkeypatch.setattr(openmsk, "_write_run_config", fake_write_run_config)
    monkeypatch.setattr(openmsk, "_run_kneepipeline_segmentation", fake_segmentation)
    monkeypatch.setattr(
        openmsk,
        "_run_kneepipeline_postprocessing",
        fake_postprocessing,
    )
    monkeypatch.setattr(
        openmsk,
        "_nifti_to_mrd_images",
        lambda *_args, **_kwargs: [make_image()],
    )
    monkeypatch.setattr(
        openmsk,
        "_send_images",
        lambda _connection, _images, context: events.append(context),
    )

    connection = FakeConnection(images)
    openmsk.process(connection, {}, metadata)

    assert segmentation_sources == {
        "FID": ["sequenceName_fid"],
        "SE": ["sequenceName_SE"],
    }
    assert [path.name for path in segmentation_inputs] == ["openmsk_rss.nii.gz"]
    assert fitting_sources == {
        "FID": ["sequenceName_fid"],
        "SE": ["sequenceName_SE"],
    }
    assert staged_fit_inputs == [(True, True)]
    assert events == ["original_passthrough", "openmsk_segmentation"]
    messages = [message for _level, message in connection.logs]
    assert any(
        "sequenceName'" in message and "role=base/other" in message
        for message in messages
    )
    assert any(
        "segmentation=RSS(FID, SE)" in message and "fitting echoes=[FID" in message
        for message in messages
    )
    assert any(
        "received TE labels=[5.05, 5.05] ms" in message
        and "TR=25.0 ms" in message
        and "TE1(FID)=5.05 ms" in message
        and "TE2(SE)=44.95 ms (computed as 2 * TR - TE1)" in message
        and "flip=30.0 deg (mrd.sequenceParameters.flipAngle_deg)" in message
        and "GL area=3132.0 (default.qdess_gl_area)" in message
        and "TG=1560.0 us (default.qdess_tg_us)" in message
        for message in messages
    )
    assert connection.closed


def test_process_routes_set_separated_echoes_to_rss_and_logs_computed_te2(monkeypatch):
    segmentation_sets = {}
    fitting_sets = {}
    images = make_set_separated_qdess_images()
    metadata = types.SimpleNamespace(
        encoding=[],
        sequenceParameters=types.SimpleNamespace(
            TR=[14.93],
            TE=[5.05],
            flipAngle_deg=[25.0],
        ),
    )

    def fake_write_source_nifti(echo_groups, *_args):
        segmentation_sets.update(
            {
                key: [int(image.set) for image in group]
                for key, group in echo_groups.items()
            }
        )
        return echo_groups[0], (4, 4, len(echo_groups[0]))

    def fake_writer(echo_groups, output_dir, *_args):
        fitting_sets.update(
            {
                key: [int(image.set) for image in group]
                for key, group in echo_groups.items()
            }
        )
        output_dir.mkdir()
        Path(output_dir, "fit_marker.dcm").write_text("dicom")
        return output_dir

    def fake_write_run_config(tmpdir, *_args):
        path = Path(tmpdir) / "openmsk_config.json"
        path.write_text("{}")
        return path

    def fake_segmentation(_input_path, output_dir, *_args):
        Path(output_dir, "openmsk_rss_all-labels.nii.gz").write_text("labels")
        return {"ok": True, "segmentation": {"is_qdess": False, "skip_steps": []}}

    monkeypatch.setattr(openmsk, "_write_source_nifti", fake_write_source_nifti)
    monkeypatch.setattr(openmsk, "_write_synthetic_qdess_dicom_input", fake_writer)
    monkeypatch.setattr(openmsk, "_write_run_config", fake_write_run_config)
    monkeypatch.setattr(openmsk, "_run_kneepipeline_segmentation", fake_segmentation)
    monkeypatch.setattr(openmsk, "_run_kneepipeline_postprocessing", lambda *_args: True)
    monkeypatch.setattr(
        openmsk,
        "_nifti_to_mrd_images",
        lambda *_args, **_kwargs: [make_image()],
    )
    monkeypatch.setattr(openmsk, "_send_images", lambda *_args: None)

    connection = FakeConnection(images)
    openmsk.process(
        connection,
        {"parameters": {"qdess_gl_area": 3132.0, "qdess_tg_us": 1560.0}},
        metadata,
    )

    assert {key: (len(values), set(values)) for key, values in segmentation_sets.items()} == {
        0: (80, {0}),
        1: (80, {1}),
    }
    assert {key: (len(values), set(values)) for key, values in fitting_sets.items()} == {
        0: (80, {0}),
        1: (80, {1}),
    }
    messages = [message for _level, message in connection.logs]
    assert any(
        "160 magnitude images" in message
        and "set=0" in message
        and "set=1" in message
        and "images=80" in message
        for message in messages
    )
    assert any(
        "grouping=set" in message
        and "segmentation=RSS(set=0, set=1)" in message
        and "fitting echoes=[set=0" in message
        and "set=1" in message
        for message in messages
    )
    assert any(
        "received TE labels=[5.05, 5.05] ms" in message
        and "TR=14.93 ms" in message
        and "TE1(set=0)=5.05 ms" in message
        and "TE2(set=1)=24.81 ms (computed as 2 * TR - TE1)" in message
        for message in messages
    )
    assert connection.closed


def test_process_does_not_fallback_from_requested_model_failure(monkeypatch):
    events = []
    model_calls = []
    source = make_image()
    source.attribute_string = ismrmrd.Meta().serialize()

    def fake_write_run_config(tmpdir, seg_model, *_args):
        path = Path(tmpdir) / f"{seg_model}.json"
        path.write_text(json.dumps({"default_seg_model": seg_model}))
        return path

    def fake_segmentation(_input_path, output_dir, seg_model, _config_path):
        model_calls.append(seg_model)
        return {"ok": False, "segmentation": {"is_qdess": False, "skip_steps": ["t2_mapping"]}}

    monkeypatch.setattr(openmsk, "_write_source_nifti", lambda images, *_args: (images, (4, 4, 1)))
    monkeypatch.setattr(openmsk, "_write_run_config", fake_write_run_config)
    monkeypatch.setattr(openmsk, "_run_kneepipeline_segmentation", fake_segmentation)
    monkeypatch.setattr(openmsk, "_send_images", lambda _connection, _images, context: events.append(context))

    connection = FakeConnection([source])
    openmsk.process(
        connection,
        {"parameters": {"segmodel": "nnunet_knee", "computethickness": True}},
        metadata=types.SimpleNamespace(encoding=[]),
    )

    assert model_calls == ["nnunet_knee"]
    assert events == ["original_passthrough"]
    assert len(connection.logs) == 1
    assert "did not write *_all-labels.nii.gz" in connection.logs[0][1]
    assert connection.closed


def test_process_reports_missing_labels_without_traceback(monkeypatch):
    events = []
    source = make_image()
    source.attribute_string = ismrmrd.Meta().serialize()

    def fake_write_run_config(tmpdir, seg_model, *_args):
        path = Path(tmpdir) / f"{seg_model}.json"
        path.write_text(json.dumps({"default_seg_model": seg_model}))
        return path

    monkeypatch.setattr(openmsk, "_write_source_nifti", lambda images, *_args: (images, (4, 4, 1)))
    monkeypatch.setattr(openmsk, "_write_run_config", fake_write_run_config)
    monkeypatch.setattr(
        openmsk,
        "_run_kneepipeline_segmentation",
        lambda *_args: {"ok": False, "segmentation": {"is_qdess": False, "skip_steps": ["t2_mapping"]}},
    )
    monkeypatch.setattr(openmsk, "_send_images", lambda _connection, _images, context: events.append(context))

    connection = FakeConnection([source])
    openmsk.process(connection, {}, metadata=types.SimpleNamespace(encoding=[]))

    assert events == ["original_passthrough"]
    assert len(connection.logs) == 1
    assert "did not write *_all-labels.nii.gz" in connection.logs[0][1]
    assert "Traceback" not in connection.logs[0][1]
    assert connection.closed


def test_nnunet_worker_patch_adds_scanner_safe_predict_flags(tmp_path):
    patch_path = Path("openmsk_nnunet_worker_patch.py")
    spec = importlib.util.spec_from_file_location("openmsk_nnunet_worker_patch", patch_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    command_block = """                    '--disable_tta',
                    '-device', 'cuda'
"""
    inference_path = tmp_path / "inference.py"
    inference_path.write_text(command_block * 3)

    assert module.patch_inference_file(inference_path) is True
    patched = inference_path.read_text()
    assert patched.count("OPENMSK_NNUNET_NUM_PROCESSES_PREPROCESSING") == 3
    assert patched.count("OPENMSK_NNUNET_NUM_PROCESSES_EXPORT") == 3
    assert "'-npp', os.environ.get('OPENMSK_NNUNET_NUM_PROCESSES_PREPROCESSING', '1')" in patched
    assert "'-nps', os.environ.get('OPENMSK_NNUNET_NUM_PROCESSES_EXPORT', '1')" in patched
    assert "--disable_progress_bar" in patched
    assert module.patch_inference_file(inference_path) is False


def test_process_can_skip_originals_when_requested(monkeypatch):
    events = []
    source = make_image()
    source.attribute_string = ismrmrd.Meta().serialize()

    def fake_write_run_config(tmpdir, *_args):
        path = Path(tmpdir) / "openmsk_config.json"
        path.write_text("{}")
        return path

    monkeypatch.setattr(openmsk, "_write_source_nifti", lambda images, *_args: (images, (4, 4, 1)))
    monkeypatch.setattr(openmsk, "_write_run_config", fake_write_run_config)
    monkeypatch.setattr(openmsk, "_run_kneepipeline_segmentation", lambda *_args: True)
    monkeypatch.setattr(
        openmsk,
        "_find_single_output",
        lambda _output_dir, pattern: Path("openmsk_echo1_all-labels.nii.gz")
        if pattern == "*_all-labels.nii.gz"
        else None,
    )
    monkeypatch.setattr(openmsk, "_nifti_to_mrd_images", lambda *_args, **_kwargs: [make_image()])
    monkeypatch.setattr(openmsk, "_send_images", lambda _connection, _images, context: events.append(context))

    connection = FakeConnection([source])
    openmsk.process(
        connection,
        {"parameters": {"sendoriginal": False}},
        metadata=types.SimpleNamespace(encoding=[]),
    )

    assert events == ["openmsk_segmentation"]
    assert connection.closed
    assert connection.logs == []


def test_process_sends_subregions_and_metrics_report_when_outputs_exist(monkeypatch):
    events = []
    label_maps = {}
    source = make_image()
    source.attribute_string = ismrmrd.Meta().serialize()

    def fake_write_run_config(tmpdir, *_args):
        path = Path(tmpdir) / "openmsk_config.json"
        path.write_text("{}")
        return path

    def fake_segmentation(_input_path, output_dir, *_args):
        Path(output_dir, "openmsk_echo1_all-labels.nii.gz").write_text("labels")
        return True

    def fake_postprocessing(output_dir, *_args):
        Path(output_dir, "openmsk_echo1_subregions-labels.nii.gz").write_text("subregions")
        Path(output_dir, "openmsk_echo1_thickness_results.json").write_text(
            json.dumps({"fem_cart_mm_mean": 1.2345})
        )
        Path(output_dir, "openmsk_echo1_thickness_results.csv").write_text(
            "fem_cart_mm_mean\n1.2345\n"
        )
        return True

    monkeypatch.setattr(openmsk, "_write_source_nifti", lambda images, *_args: (images, (4, 4, 1)))
    monkeypatch.setattr(openmsk, "_write_run_config", fake_write_run_config)
    monkeypatch.setattr(openmsk, "_run_kneepipeline_segmentation", fake_segmentation)
    monkeypatch.setattr(openmsk, "_run_kneepipeline_postprocessing", fake_postprocessing)

    def fake_nifti_to_mrd(_path, _sources, series_index, *_args, **kwargs):
        label_maps[series_index] = kwargs.get("label_map")
        return [make_image()]

    monkeypatch.setattr(openmsk, "_nifti_to_mrd_images", fake_nifti_to_mrd)
    monkeypatch.setattr(openmsk, "_build_metrics_report_images", lambda *_args, **_kwargs: [make_image()])
    monkeypatch.setattr(openmsk, "_send_images", lambda _connection, _images, context: events.append(context))

    connection = FakeConnection([source])
    openmsk.process(
        connection,
        {"parameters": {"computethickness": True}},
        metadata=types.SimpleNamespace(encoding=[]),
    )

    assert events == [
        "original_passthrough",
        "openmsk_segmentation",
        "openmsk_subregions",
        "openmsk_metrics_report",
    ]
    assert label_maps[openmsk.SEGMENT_SERIES_INDEX] is None
    assert label_maps[openmsk.SUBREGION_SERIES_INDEX] == openmsk.CANONICAL_TO_UPSTREAM_LABELS
    assert connection.closed
    assert connection.logs == []


def test_write_run_config_preserves_requested_segmentation_model(tmp_path, monkeypatch):
    source_config = {
        "default_seg_model": "goyal_sagittal",
        "models": {
            "acl_qdess_bone_july_2024": "/opt/DOSMA_WEIGHTS/sagittal_best_model.h5",
            "goyal_sagittal": "/opt/DOSMA_WEIGHTS/sagittal_best_model.h5",
        },
    }
    config_path = tmp_path / "config.json"
    config_path.write_text(json.dumps(source_config))
    monkeypatch.setattr(openmsk, "KNEEPIPELINE_CONFIG", config_path)

    run_config_path = openmsk._write_run_config(
        tmp_path,
        "goyal_sagittal",
        run_nsm=False,
        run_bscore=False,
    )
    run_config = json.loads(run_config_path.read_text())

    assert run_config["default_seg_model"] == "goyal_sagittal"


def test_openrecon_label_has_minimal_dess_controls_and_packaged_model_choices():
    label = json.loads(Path("OpenReconLabel.json").read_text())
    params = {param["id"]: param for param in label["parameters"]}

    assert set(params) == {
        "config",
        "sendoriginal",
        "segmodel",
        "computethickness",
    }
    assert params["config"]["label"]["en"] == "Analysis"
    assert params["config"]["values"][0]["name"]["en"] == "DESS"
    assert params["sendoriginal"]["default"] is True
    assert [value["id"] for value in params["segmodel"]["values"]] == [
        "goyal_sagittal",
        "goyal_coronal",
        "goyal_axial",
        "nnunet_knee",
    ]
    assert params["segmodel"]["default"] == "goyal_sagittal"
    model_names = {
        value["id"]: value["name"]["en"]
        for value in params["segmodel"]["values"]
    }
    assert model_names == {
        "goyal_sagittal": "Goyal sagittal",
        "goyal_coronal": "Goyal coronal",
        "goyal_axial": "Goyal axial",
        "nnunet_knee": "nnU-Net knee",
    }
    assert "acl_qdess_bone_july_2024" not in json.dumps(label)
    assert "qDESS" not in json.dumps(label)


def test_kneepipeline_subprocess_env_prepends_numpy_compat_path(monkeypatch):
    monkeypatch.setattr(openmsk, "NNUNET_NUMPY_COMPAT_PATH", "/opt/openmsk_compat")
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join(["/opt/openmsk_compat", "/already"]))

    env = openmsk._kneepipeline_subprocess_env()

    assert env["PYTHONPATH"].split(os.pathsep) == ["/opt/openmsk_compat", "/already"]


def test_run_kneepipeline_segmentation_returns_step_summary(tmp_path, monkeypatch):
    input_path = tmp_path / "openmsk_echo1.nii.gz"
    config_path = tmp_path / "config.json"
    output_dir = tmp_path / "out"
    output_dir.mkdir()
    input_path.write_text("image")
    config_path.write_text("{}")

    invoked_scripts = []

    def fake_run(cmd, **_kwargs):
        invoked_scripts.append(cmd[2])
        summary_path = Path(cmd[4]) / openmsk.OPENMSK_SEGMENTATION_SUMMARY
        summary_path.write_text(
            json.dumps(
                {
                    "segmentation": {
                        "is_qdess": True,
                        "skip_steps": [],
                        "model_name": "goyal_sagittal",
                    }
                }
            )
        )
        return types.SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(openmsk.subprocess, "run", fake_run)

    result = openmsk._run_kneepipeline_segmentation(
        input_path,
        output_dir,
        "goyal_sagittal",
        config_path,
    )

    assert result["ok"] is True
    assert result["returncode"] == 0
    assert openmsk._segmentation_is_qdess(result)
    assert not openmsk._segmentation_skips_step(result, "t2_mapping")
    assert "steps.label_remap" not in invoked_scripts[0]
    assert "_get_remap_table" not in invoked_scripts[0]


def test_postprocessing_converts_complete_upstream_contract_to_canonical(tmp_path, monkeypatch):
    config_path = tmp_path / "config.json"
    output_dir = tmp_path / "out"
    output_dir.mkdir()
    config_path.write_text("{}")
    invoked_commands = []

    def fake_run(cmd, **_kwargs):
        invoked_commands.append(cmd)
        summary_path = output_dir / openmsk.OPENMSK_POSTPROCESSING_SUMMARY
        summary_path.write_text(json.dumps({"label_remap": {"remapped": True}}))
        return types.SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(openmsk.subprocess, "run", fake_run)

    result = openmsk._run_kneepipeline_postprocessing(
        output_dir,
        config_path,
        compute_thickness=True,
        compute_t2=True,
    )

    command = invoked_commands[0]
    assert json.loads(command[-1]) == {
        str(source): target
        for source, target in openmsk.UPSTREAM_TO_CANONICAL_LABELS.items()
    }
    assert command[2].index("summary[\"label_remap\"] = label_remap") < command[2].index(
        "summary[\"generate_meshes\"] = generate_meshes"
    )
    assert 'working_dir / "openmsk_qdess_fit"' in command[2]
    assert "t2_mapping_step._find_dicom_dir = _openmsk_find_dicom_dir" in command[2]
    assert '"*_subregions-labels.nii.gz"' in command[2]
    assert '"global_cartilage_compartments"' in command[2]
    assert 'summary["warnings"]["generate_meshes"]' in command[2]
    compile(command[2], "<openmsk-postprocessing>", "exec")
    assert result["ok"] is True


def test_postprocessing_recovers_global_t2_metrics_when_subregions_fail(
    tmp_path,
    monkeypatch,
):
    steps_dir = tmp_path / "steps"
    steps_dir.mkdir()
    (steps_dir / "__init__.py").write_text("")
    (steps_dir / "_common.py").write_text(
        """from pathlib import Path
def load_config(_path):
    return {}
def find_file(working_dir, pattern):
    matches = list(Path(working_dir).glob(pattern))
    if len(matches) != 1:
        raise FileNotFoundError(pattern)
    return matches[0]
"""
    )
    (steps_dir / "label_remap.py").write_text(
        """def run(_working_dir, options=None, config=None):
    return {"remapped": True}
"""
    )
    (steps_dir / "subregions.py").write_text(
        """def run(_working_dir, options=None, config=None):
    raise RuntimeError("simulated offline subregion failure")
"""
    )
    (steps_dir / "generate_meshes.py").write_text(
        """def run(_working_dir, options=None, config=None):
    return {"thickness_computed": False}
"""
    )
    (steps_dir / "t2_mapping.py").write_text(
        """import json
from pathlib import Path
def _find_dicom_dir(_working_dir):
    raise AssertionError("OpenMSK must replace directory-order discovery")
def run(working_dir, config=None):
    working_dir = Path(working_dir)
    dicom_dir = _find_dicom_dir(working_dir)
    assert dicom_dir.name == "openmsk_qdess_fit"
    assert list(working_dir.glob("*_subregions-labels.nii.gz"))
    (working_dir / "scan_t2_results.json").write_text(
        json.dumps({"fem_cart_t2_ms_mean": 42.0})
    )
    return {"metrics": {"fem_cart_t2_ms_mean": 42.0}}
"""
    )

    output_dir = tmp_path / "out"
    output_dir.mkdir()
    (output_dir / "scan_all-labels.nii.gz").write_text("canonical labels")
    fit_dir = output_dir / "openmsk_qdess_fit"
    fit_dir.mkdir()
    (fit_dir / "echo_001.dcm").write_bytes(b"DICM")
    config_path = tmp_path / "config.json"
    config_path.write_text("{}")
    monkeypatch.setattr(openmsk, "KNEEPIPELINE_DIR", tmp_path)

    result = openmsk._run_kneepipeline_postprocessing(
        output_dir,
        config_path,
        compute_thickness=False,
        compute_t2=True,
    )

    assert result["ok"] is True
    assert result["returncode"] == 0
    assert result["t2_statistics_scope"] == "global_cartilage_compartments"
    assert "subregions" in result["warnings"]
    assert result["errors"] == {}
    assert (output_dir / "scan_subregions-labels.nii.gz").read_text() == (
        "canonical labels"
    )
    assert json.loads((output_dir / "scan_t2_results.json").read_text()) == {
        "fem_cart_t2_ms_mean": 42.0
    }


def test_upstream_label_contract_includes_all_model_tissues():
    assert openmsk.UPSTREAM_LABELS == {
        0: "background",
        1: "patellar_cartilage",
        2: "femoral_cartilage",
        3: "medial_tibial_cartilage",
        4: "lateral_tibial_cartilage",
        5: "medial_meniscus",
        6: "lateral_meniscus",
        7: "femur",
        8: "tibia",
        9: "patella",
    }
    assert openmsk.UPSTREAM_TO_CANONICAL_LABELS == {
        1: 7,
        2: 4,
        3: 5,
        4: 6,
        5: 8,
        6: 9,
        7: 1,
        8: 2,
        9: 3,
    }
    assert openmsk.CANONICAL_TO_UPSTREAM_LABELS == {
        canonical: upstream
        for upstream, canonical in openmsk.UPSTREAM_TO_CANONICAL_LABELS.items()
    }


def test_label_remap_preserves_unlisted_subregion_labels():
    canonical = np.array([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15])

    upstream = openmsk._remap_integer_labels(
        canonical,
        openmsk.CANONICAL_TO_UPSTREAM_LABELS,
    )

    assert upstream.tolist() == [0, 7, 8, 9, 2, 3, 4, 1, 5, 6, 11, 12, 13, 14, 15]


def test_write_source_nifti_uses_geometry_aligned_rss_of_both_echoes(tmp_path):
    fid = [
        make_series_image(11, 0, 0.0, "sequenceName_fid"),
        make_series_image(11, 1, 1.0, "sequenceName_fid"),
    ]
    se = [
        make_series_image(12, 1, 1.0, "sequenceName_SE"),
        make_series_image(12, 0, 0.0, "sequenceName_SE"),
    ]
    for image in fid + se:
        header = image.getHead()
        header.read_dir[:] = [1.0, 0.0, 0.0]
        header.phase_dir[:] = [0.0, 1.0, 0.0]
        header.slice_dir[:] = [0.0, 0.0, 1.0]
        image.setHead(header)
    fid[0].data[:] = 3
    fid[1].data[:] = 5
    se[0].data[:] = 12
    se[1].data[:] = 4
    output_path = tmp_path / "openmsk_rss.nii.gz"

    ordered_sources, shape = openmsk._write_source_nifti(
        {"FID": fid, "SE": se},
        output_path,
        types.SimpleNamespace(
            sequenceParameters=types.SimpleNamespace(TR=[25.0]),
        ),
    )

    rss = nib.load(output_path)
    rss_data = np.asarray(rss.dataobj)
    assert shape == (4, 4, 2)
    assert [int(image.slice) for image in ordered_sources] == [0, 1]
    np.testing.assert_allclose(rss_data[:, :, 0], 5.0)
    np.testing.assert_allclose(rss_data[:, :, 1], 13.0)
    assert "RSS of both DESS echoes" in rss.header["descrip"].tobytes().decode(
        errors="ignore"
    )


def test_synthetic_qdess_dicom_contains_t2_inputs(tmp_path):
    echo1 = make_image()
    echo2 = make_image()
    echo1.image_index = 100
    echo2.image_index = 200
    metadata = types.SimpleNamespace(
        measurementInformation=types.SimpleNamespace(protocolName="qDESS_test"),
        sequenceParameters=types.SimpleNamespace(TR=[], TE=[], flipAngle_deg=[]),
    )
    echo_groups = {0: [echo1], 1: [echo2]}
    params = openmsk._resolve_qdess_parameters(
        {
            "parameters": {
                "qdesstrms": 26.0,
                "qdesste1ms": 7.5,
                "qdesste2ms": 41.5,
                "qdessflipangledeg": 31.0,
                "qdessglarea": 3133.0,
                "qdesstgus": 1559.0,
            }
        },
        metadata,
        echo_groups,
    )

    dicom_dir = openmsk._write_synthetic_qdess_dicom_input(
        echo_groups,
        tmp_path / "qdess_dicom",
        metadata,
        {},
        params,
    )

    files = sorted(dicom_dir.glob("*.dcm"))
    assert len(files) == 2
    first = pydicom.dcmread(files[0])
    second = pydicom.dcmread(files[1])
    assert int(first.EchoNumbers) == 1
    assert int(second.EchoNumbers) == 2
    assert float(first.EchoTime) == 7.5
    assert float(second.EchoTime) == 44.5
    assert float(first.RepetitionTime) == 26.0
    assert float(first.FlipAngle) == 31.0
    assert float(first[openmsk.QDESS_GL_AREA_TAG].value) == 3133.0
    assert float(first[openmsk.QDESS_TG_TAG].value) == 1559.0
    assert first.SeriesDescription == "qDESS_test"


def test_second_qdess_echo_time_is_computed_from_tr_and_first_echo():
    echo1 = make_series_image(1, 0, 0.0, "qDESS_test", echo_time=5.05)
    echo2 = make_series_image(2, 0, 0.0, "qDESS_test", echo_time=5.05)
    metadata = types.SimpleNamespace(
        sequenceParameters=types.SimpleNamespace(TR=[25.0], TE=[5.05, 5.05]),
    )

    te_values, te_sources = openmsk._resolve_qdess_echo_times(
        {
            "parameters": {
                "qdesste1ms": 8.0,
                "qdesste2ms": 42.0,
            }
        },
        metadata,
        {1: [echo1], 2: [echo2]},
    )

    assert te_values == [5.05, 44.95]
    assert te_sources == [
        "mrd.sequenceParameters.TE[0]",
        "computed as 2 * TR - TE1",
    ]


def test_nifti_to_mrd_reindexes_rotated_labels_to_source_grid(tmp_path, monkeypatch):
    source = make_image()

    reference_xyz = np.array(
        [
            [1, 2, 3, 4],
            [5, 6, 7, 8],
            [9, 10, 11, 12],
            [13, 14, 15, 16],
        ],
        dtype=np.int16,
    )[:, :, None]
    reference_path = tmp_path / "source.nii.gz"
    nib.save(nib.Nifti1Image(reference_xyz, np.eye(4)), reference_path)

    rotated_xyz = np.zeros_like(reference_xyz)
    size = reference_xyz.shape[0]
    for x_index in range(size):
        for y_index in range(size):
            rotated_xyz[size - 1 - y_index, x_index, 0] = reference_xyz[x_index, y_index, 0]
    rotated_affine = np.array(
        [
            [0, 1, 0, 0],
            [-1, 0, 0, size - 1],
            [0, 0, 1, 0],
            [0, 0, 0, 1],
        ],
        dtype=float,
    )
    label_path = tmp_path / "source_all-labels.nii.gz"
    nib.save(nib.Nifti1Image(rotated_xyz, rotated_affine), label_path)

    def fail_resample(*_args, **_kwargs):
        raise AssertionError("pure orientation changes must not interpolate label data")

    monkeypatch.setattr(openmsk, "resample_from_to", fail_resample)

    outputs = openmsk._nifti_to_mrd_images(
        label_path,
        [source],
        openmsk.SEGMENT_SERIES_INDEX,
        openmsk.SEGMENT_SERIES_NAME,
        openmsk.SEGMENT_IMAGE_TYPE,
        data_role="Segmentation",
        dtype=np.int16,
        comment="OpenMSK segmentation",
        source_geometry_segment=True,
        reference_nifti_path=reference_path,
    )

    expected_yx = reference_xyz[:, :, 0].T
    np.testing.assert_array_equal(np.squeeze(outputs[0].data), expected_yx)


def test_nifti_to_mrd_returns_upstream_labels_for_canonical_subregions(tmp_path):
    source = make_image()
    canonical_xyz = np.array(
        [
            [0, 1, 2, 3],
            [4, 5, 6, 7],
            [8, 9, 11, 12],
            [13, 14, 15, 0],
        ],
        dtype=np.int16,
    )[:, :, None]
    label_path = tmp_path / "source_subregions-labels.nii.gz"
    nib.save(nib.Nifti1Image(canonical_xyz, np.eye(4)), label_path)

    outputs = openmsk._nifti_to_mrd_images(
        label_path,
        [source],
        openmsk.SUBREGION_SERIES_INDEX,
        openmsk.SUBREGION_SERIES_NAME,
        openmsk.SUBREGION_IMAGE_TYPE,
        data_role="Segmentation",
        dtype=np.int16,
        comment="OpenMSK subregion segmentation",
        source_geometry_segment=True,
        label_map=openmsk.CANONICAL_TO_UPSTREAM_LABELS,
    )

    expected_xyz = np.array(
        [
            [0, 7, 8, 9],
            [2, 3, 4, 1],
            [5, 6, 11, 12],
            [13, 14, 15, 0],
        ],
        dtype=np.int16,
    )[:, :, None]
    np.testing.assert_array_equal(np.squeeze(outputs[0].data), expected_xyz[:, :, 0].T)


def test_metrics_report_images_match_musclemap_explicit_volume_contract(
    tmp_path,
    monkeypatch,
):
    source = make_source_image_with_minihead()
    metrics_json = tmp_path / "openmsk_echo1_thickness_results.json"
    metrics_json.write_text(json.dumps({"fem_cart_mm_mean": 1.2345}))
    metrics_outputs = [
        {
            "label": "thickness",
            "json_path": metrics_json,
            "payload": {"fem_cart_mm_mean": 1.2345},
        }
    ]
    report_pages = [
        np.arange(20, dtype=np.uint16).reshape(4, 5),
        np.arange(20, 40, dtype=np.uint16).reshape(4, 5),
    ]
    monkeypatch.setattr(
        openmsk,
        "_render_metrics_report_pages",
        lambda *_args, **_kwargs: report_pages,
    )

    images = openmsk._build_metrics_report_images(
        metrics_outputs,
        [source],
        "thickness: fem_cart_mm_mean=1.234",
    )

    assert len(images) == 1
    image = images[0]
    header = image.getHead()
    meta = ismrmrd.Meta.deserialize(image.attribute_string)

    assert int(header.image_series_index) == openmsk.METRICS_REPORT_SERIES_INDEX
    assert int(header.image_index) == 1
    assert int(header.slice) == 0
    assert list(header.matrix_size) == [5, 4, 2]
    assert list(header.field_of_view) == [5.0, 4.0, 2.0]
    assert list(header.position) == [0.0, 0.0, 0.0]
    assert list(header.read_dir) == [1.0, 0.0, 0.0]
    assert list(header.phase_dir) == [0.0, 1.0, 0.0]
    assert list(header.slice_dir) == [0.0, 0.0, 1.0]
    assert first(meta, "SeriesDescription") == openmsk.METRICS_REPORT_SERIES_NAME
    assert first(meta, "DataRole") == "Segmentation"
    assert first(meta, "Keep_image_geometry") == "0"
    assert first(meta, "OpenMSKMetricsRows") == "1"
    assert first(meta, "slice_count") == "2"
    assert first(meta, "NumberOfSlices") == "2"
    assert first(meta, "ImagesInAcquisition") == "2"
    assert meta["ImageRowDir"] == [
        "1.000000000000000000",
        "0.000000000000000000",
        "0.000000000000000000",
    ]
    assert meta["ImageColumnDir"] == [
        "0.000000000000000000",
        "1.000000000000000000",
        "0.000000000000000000",
    ]
    assert meta["ImageSliceNormDir"] == [
        "0.000000000000000000",
        "0.000000000000000000",
        "1.000000000000000000",
    ]
    assert meta["SlicePosLightMarker"] == [
        "0.000000000000000000",
        "0.000000000000000000",
        "0.000000000000000000",
    ]
    assert "IceMiniHead" not in meta
    assert "fem_cart_mm_mean" in first(meta, "ImageComments")
    np.testing.assert_array_equal(np.asarray(image.data)[0], np.stack(report_pages))

    orientation_probe = np.zeros((4, 5), dtype=np.uint16)
    orientation_probe[0, 0] = 1
    orientation_probe[1, 4] = 2
    oriented_probe = openmsk._orient_metrics_report_page(orientation_probe)
    assert oriented_probe[-1, -1] == 1
    assert oriented_probe[-2, 0] == 2


def test_collect_metrics_outputs_ignores_thickness_csv_when_json_absent(tmp_path):
    metrics_csv = tmp_path / "openmsk_echo1_thickness_results.csv"
    metrics_csv.write_text("fem_cart_mm_mean,med_tib_cart_mm_mean\n1.2345,2.5\n")

    outputs = openmsk._collect_metrics_outputs(tmp_path)
    comment = openmsk._collect_metrics_comment(tmp_path)
    rows = openmsk._metrics_report_rows(outputs)

    assert outputs == []
    assert comment == ""
    assert rows == []


def test_collect_metrics_outputs_uses_extensionless_json_sources_and_ignores_csv(tmp_path):
    metrics_json = tmp_path / "openmsk_echo1_thickness_results.json"
    metrics_csv = tmp_path / "openmsk_echo1_thickness_results.csv"
    t2_json = tmp_path / "openmsk_echo1_t2_results.json"
    bscore_json = tmp_path / "bscore_results.json"
    metrics_json.write_text(json.dumps({"fem_cart_mm_mean": 1.25}))
    metrics_csv.write_text("med_tib_cart_mm_mean\n2.5\n")
    t2_json.write_text(json.dumps({"fem_cart_t2_ms_mean": 42.0}))
    bscore_json.write_text(json.dumps({"bscore": 3.0}))

    outputs = openmsk._collect_metrics_outputs(tmp_path)
    comment = openmsk._collect_metrics_comment(tmp_path)
    rows = openmsk._metrics_report_rows(outputs)

    assert "thickness: fem_cart_mm_mean=1.25" in comment
    assert "t2: fem_cart_t2_ms_mean=42" in comment
    assert "bscore.json: bscore=3" in comment
    assert "thickness.json" not in comment
    assert "t2.json" not in comment
    assert ".csv" not in comment
    assert {"source": "thickness", "metric": "fem_cart_mm_mean", "value": "1.25"} in rows
    assert {"source": "t2", "metric": "fem_cart_t2_ms_mean", "value": "42"} in rows
    assert {"source": "bscore.json", "metric": "bscore", "value": "3"} in rows
    assert all(row["metric"] != "med_tib_cart_mm_mean" for row in rows)
