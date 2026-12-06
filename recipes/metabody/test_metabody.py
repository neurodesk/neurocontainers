import importlib.util
import json
import os
import subprocess
import sys
import types
from pathlib import Path

import ismrmrd
import nibabel as nib
import numpy as np
import numpy.testing
import pytest


RECIPE_DIR = Path(__file__).parent


def _real_get_json_config_param(config, key, default=None, type="str"):
    """Mirror astewartau/python-ismrmrd-server mrdhelper.get_json_config_param."""
    if not isinstance(config, dict) or "parameters" not in config:
        return default
    if key not in config["parameters"]:
        return default
    value = config["parameters"][key]
    if type == "int":
        return int(value)
    if type in ("float", "double"):
        return float(value)
    if type in ("string", "str", "choice"):
        return str(value)
    if type in ("bool", "boolean"):
        if isinstance(value, bool):
            return value
        if "true" in value.lower():
            return True
        if "false" in value.lower():
            return False
        return default
    return value


def load_metabody_module():
    mrdhelper = types.ModuleType("mrdhelper")
    mrdhelper.get_json_config_param = _real_get_json_config_param
    mrdhelper.get_meta_value = lambda metadata, key: metadata.get(key)
    mrdhelper.extract_minihead_bool_param = lambda *_args: False
    sys.modules["mrdhelper"] = mrdhelper
    sys.modules["constants"] = types.ModuleType("constants")

    parameters = types.ModuleType("parameters")
    parameters.TR = 1.5
    parameters.TRs_per_trial = 6
    parameters.TRs_dummy_scans = 0
    parameters.COND_NAMES = [
        "LEFT ELBOW",
        "RIGHT ELBOW",
        "LEFT HAND",
        "RIGHT HAND",
        "LEFT FOOT",
        "RIGHT FOOT",
        "TONGUE",
    ]
    sys.modules["parameters"] = parameters

    schedule = types.ModuleType("schedule")

    def fake_run_order_blocks(run_order, _subnum):
        if run_order not in range(1, 8):
            raise KeyError(run_order)
        shift = run_order - 1
        ordered = parameters.COND_NAMES[shift:] + parameters.COND_NAMES[:shift]
        return [ordered]

    def fake_generate_trial_schedule(blocks):
        entries = [
            {
                "block": 0,
                "trial": "initial_rest",
                "condition": "REST",
                "simulated_onset": 0.0,
                "duration": 9.0,
            }
        ]
        onset = 9.0
        for block_idx, block in enumerate(blocks, start=1):
            for trial_idx, condition in enumerate(block, start=1):
                entries.append(
                    {
                        "block": block_idx,
                        "trial": trial_idx,
                        "condition": condition,
                        "simulated_onset": onset,
                        "duration": 9.0,
                    }
                )
                onset += 9.0
        return entries

    schedule.run_order_blocks = fake_run_order_blocks
    schedule.generate_trial_schedule = fake_generate_trial_schedule
    sys.modules["schedule"] = schedule

    spec = importlib.util.spec_from_file_location(
        "metabody_under_test", RECIPE_DIR / "metabody.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def load_nifti2mrd_module():
    spec = importlib.util.spec_from_file_location(
        "nifti2mrd_under_test", RECIPE_DIR / "nifti2mrd.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def make_image(
    slice_id: int,
    repetition_id: int,
    value: float,
    repetition_time_ms: float | None = None,
):
    image = ismrmrd.Image.from_array(
        np.full((2, 3), value, dtype=np.float32), transpose=False
    )
    image.slice = slice_id
    image.repetition = repetition_id
    image.image_series_index = 12
    image.field_of_view[:] = [3, 2, 1]
    image.position[:] = [slice_id, 0, 0]
    image.read_dir[:] = [1, 0, 0]
    image.phase_dir[:] = [0, 1, 0]
    image.slice_dir[:] = [0, 0, 1]

    metadata = ismrmrd.Meta()
    metadata["PixelSpacing"] = ["1", "1"]
    metadata["SliceThickness"] = "1"
    if repetition_time_ms is not None:
        metadata["RepetitionTime"] = str(repetition_time_ms)
    image.attribute_string = metadata.serialize()
    return image


def render_single_stat(monkeypatch, colormap: str):
    metabody = load_metabody_module()
    source = make_image(0, 0, 10)
    monkeypatch.setattr(metabody.nib, "save", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(metabody, "validate_schedule_fits", lambda *_a, **_kw: None)
    monkeypatch.setattr(metabody.subprocess, "run", lambda *_args, **_kwargs: None)

    stat_data = np.arange(6, dtype=np.float32).reshape(2, 3, 1, 1) + 1
    stat_image = nib.Nifti1Image(stat_data, np.eye(4))
    monkeypatch.setattr(
        metabody,
        "show_stats",
        lambda *_args, **_kwargs: (["stat-0"], stat_image),
    )

    output = metabody.process_image(
        [source],
        None,
        {"parameters": {"sendOriginal": False, "colormap": colormap}},
        None,
    )
    assert len(output) == 1
    return output[0], ismrmrd.Meta.deserialize(output[0].attribute_string)


def test_openrecon_label_exposes_output_appearance_choices():
    label = json.loads((RECIPE_DIR / "OpenReconLabel.json").read_text())
    parameter = next(
        item for item in label["parameters"] if item["id"] == "colormap"
    )

    assert parameter["label"]["en"] == "Output appearance"
    assert parameter["default"] == "scanner_lut"
    assert [choice["id"] for choice in parameter["values"]] == [
        "scanner_lut",
        "seismic",
        "jet",
        "gray",
        "coolwarm",
        "bwr",
        "none",
    ]


def test_missing_output_appearance_preserves_legacy_seismic_default():
    metabody = load_metabody_module()

    output_spec = metabody.resolve_output_spec({})

    assert isinstance(output_spec, metabody.EmbeddedRgbOutput)
    assert output_spec.colormap == "seismic"


@pytest.mark.parametrize("colormap", ["seismic", "jet", "gray", "coolwarm", "bwr"])
def test_embedded_rgb_has_no_scanner_lut(monkeypatch, colormap):
    image, metadata = render_single_stat(monkeypatch, colormap)

    assert image.data.shape == (3, 1, 2, 3)
    assert image.channels == 3
    assert image.image_type == 6
    assert image.data.dtype == np.uint16
    assert 0 <= image.data.min() <= image.data.max() <= 255
    assert metadata["InternalSend"] == "1"
    assert "RGB" in metadata["ImageProcessingHistory"]
    assert "LUTFileName" not in metadata
    assert "WindowCenter" not in metadata
    assert "WindowWidth" not in metadata


def test_scanner_palette_uses_one_scalar_channel(monkeypatch):
    image, metadata = render_single_stat(monkeypatch, "scanner_lut")

    assert image.data.shape == (1, 1, 2, 3)
    assert image.channels == 1
    assert image.image_type == ismrmrd.IMTYPE_MAGNITUDE
    assert 0 <= image.data.min() <= image.data.max() <= 4095
    assert metadata["LUTFileName"] == "Awave.pal"
    assert "InternalSend" not in metadata
    assert "RGB" not in metadata["ImageProcessingHistory"]
    assert metadata["WindowCenter"] == "2048.0"
    assert metadata["WindowWidth"] == "4096"


def test_grayscale_uses_one_scalar_channel_without_lut(monkeypatch):
    image, metadata = render_single_stat(monkeypatch, "none")

    assert image.data.shape == (1, 1, 2, 3)
    assert image.channels == 1
    assert image.image_type == ismrmrd.IMTYPE_MAGNITUDE
    assert 0 <= image.data.min() <= image.data.max() <= 4095
    assert "LUTFileName" not in metadata
    assert "InternalSend" not in metadata
    assert "RGB" not in metadata["ImageProcessingHistory"]
    assert metadata["WindowCenter"] == "2048.0"
    assert metadata["WindowWidth"] == "4096"


def test_sparse_counters_use_dense_stacking_and_slice_headers(monkeypatch):
    metabody = load_metabody_module()
    images = [
        make_image(4, 11, 41),
        make_image(2, 7, 20),
        make_image(2, 11, 21),
        make_image(4, 7, 40),
    ]
    original_attributes = [image.attribute_string for image in images]
    saved_images = []
    monkeypatch.setattr(metabody.nib, "save", lambda image, _path: saved_images.append(image))
    monkeypatch.setattr(metabody, "validate_schedule_fits", lambda *_a, **_kw: None)
    monkeypatch.setattr(metabody.subprocess, "run", lambda *_args, **_kwargs: None)

    stat_data = np.arange(36, dtype=np.float32).reshape(2, 3, 2, 3) + 1
    stat_image = nib.Nifti1Image(stat_data, np.eye(4))
    monkeypatch.setattr(
        metabody,
        "show_stats",
        lambda *_args, **_kwargs: (["stat-0", "stat-1", "stat-2"], stat_image),
    )

    output = metabody.process_image(images, None, {}, None)

    stacked = saved_images[0].get_fdata()
    assert stacked.shape == (2, 3, 2, 2)
    np.testing.assert_array_equal(saved_images[0].affine[:3, 3], [2, 0, 0])
    np.testing.assert_array_equal(stacked[:, :, 0, 0], 20)
    np.testing.assert_array_equal(stacked[:, :, 0, 1], 21)
    np.testing.assert_array_equal(stacked[:, :, 1, 0], 40)
    np.testing.assert_array_equal(stacked[:, :, 1, 1], 41)

    original_output, stats_output = output[:4], output[4:]
    assert len(stats_output) == 6
    assert [image.slice for image in stats_output] == [2, 4, 2, 4, 2, 4]
    assert [image.repetition for image in stats_output] == [0, 0, 1, 1, 2, 2]
    assert [image.position[0] for image in stats_output] == [2, 4, 2, 4, 2, 4]

    assert all(cloned is not source for cloned, source in zip(original_output, images))
    assert all(image.image_series_index == 99 for image in original_output)
    assert all(image.image_series_index == 100 for image in stats_output)
    assert all(image.image_series_index == 12 for image in images)
    assert [image.attribute_string for image in images] == original_attributes


def test_afni_failure_returns_originals_and_preserves_image_tr(monkeypatch):
    metabody = load_metabody_module()
    # 36 volumes * 2s TR = 72s covers the 1-block 7-condition stub schedule.
    images = [
        make_image(0, rep, 10 + rep, repetition_time_ms=2000)
        for rep in range(36)
    ]
    saved_images = []
    commands = []
    monkeypatch.setattr(
        metabody.nib,
        "save",
        lambda image, _path: saved_images.append(image),
    )

    def fail_afni(command, **kwargs):
        input_path = command[command.index("--input") + 1]
        output_path = command[command.index("--output") + 1]
        assert Path(input_path).name == "nifti_from_h5.nii"
        assert Path(output_path).name == "output_afni"
        assert Path(input_path).parent == Path(output_path).parent
        stim_pairs = [
            command[i + 1]
            for i in range(len(command) - 1)
            if command[i] == "--stim"
        ]
        assert len(stim_pairs) == 7
        for pair in stim_pairs:
            _label, stim_path = pair.split("=", 1)
            assert Path(stim_path).is_file()
            assert not stim_path.startswith("/opt/code/")
        commands.append((command, kwargs))
        raise subprocess.CalledProcessError(1, command)

    monkeypatch.setattr(metabody.subprocess, "run", fail_afni)
    monkeypatch.setattr(
        metabody,
        "show_stats",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("show_stats must not run after AFNI fails")
        ),
    )

    output = metabody.process_image(
        images,
        None,
        {"parameters": {"sendOriginal": True, "colormap": "none", "runOrder": 2}},
        None,
    )

    assert len(output) == len(images)
    assert all(cloned is not source for cloned, source in zip(output, images))
    assert all(image.image_series_index == 99 for image in output)
    assert all(image.image_series_index == 12 for image in images)
    assert len(commands) == 1
    command, kwargs = commands[0]
    assert kwargs == {"check": True}
    assert command[0] == "/opt/code/afni_processing.sh"
    assert command[5:11] == [
        "--tr",
        "2",
        "--stim-dur",
        "9",
        "--skip-trs",
        "0",
    ]
    stim_args = [
        command[i + 1]
        for i in range(11, len(command), 2)
        if command[i] == "--stim"
    ]
    assert [pair.split("=", 1)[0] for pair in stim_args] == [
        "LE",
        "RE",
        "LH",
        "RH",
        "LF",
        "RF",
        "TO",
    ]
    # Temporary workspace and stimulus files are cleaned up after AFNI fails.
    work_dir = Path(command[command.index("--input") + 1]).parent
    assert not work_dir.exists()
    assert saved_images[0].header.get_zooms()[-1] == 2
    assert saved_images[0].header.get_xyzt_units() == ("mm", "sec")


def test_afni_failure_raises_when_send_original_disabled(monkeypatch):
    metabody = load_metabody_module()
    images = [
        make_image(0, rep, 10 + rep, repetition_time_ms=1500)
        for rep in range(48)
    ]

    def fail_afni(command, **_kwargs):
        raise subprocess.CalledProcessError(1, command)

    monkeypatch.setattr(metabody.subprocess, "run", fail_afni)

    with pytest.raises(subprocess.CalledProcessError):
        metabody.process_image(
            images,
            None,
            {"parameters": {"sendOriginal": False, "colormap": "none", "runOrder": 1}},
            None,
        )


def test_process_image_works_from_read_only_cwd(monkeypatch, tmp_path):
    metabody = load_metabody_module()
    ro_dir = tmp_path / "readonly"
    ro_dir.mkdir()
    ro_dir.chmod(0o555)
    monkeypatch.chdir(ro_dir)

    images = [
        make_image(0, rep, 10 + rep, repetition_time_ms=1500)
        for rep in range(48)
    ]
    seen_work_dirs = []

    def fake_run(command, check=False):
        assert check is True
        in_path = Path(command[command.index("--input") + 1])
        assert in_path.is_file()
        assert not str(in_path).startswith(str(ro_dir))
        seen_work_dirs.append(in_path.parent)

    stat_data = np.arange(6, dtype=np.float32).reshape(2, 3, 1, 1) + 1
    stat_image = nib.Nifti1Image(stat_data, np.eye(4))
    seen_show_stats_output = []

    def fake_show_stats(_img_path, _stats_path, output_path="./"):
        seen_show_stats_output.append(Path(output_path))
        return ["LE"], stat_image

    monkeypatch.setattr(metabody.subprocess, "run", fake_run)
    monkeypatch.setattr(metabody, "show_stats", fake_show_stats)

    try:
        output = metabody.process_image(
            images,
            None,
            {"parameters": {"sendOriginal": False, "colormap": "scanner_lut"}},
            None,
        )
    finally:
        ro_dir.chmod(0o755)

    assert len(output) == 1
    assert len(seen_work_dirs) == 1
    assert seen_show_stats_output == seen_work_dirs
    assert not seen_work_dirs[0].exists()
    assert list(ro_dir.iterdir()) == []


def test_missing_or_non_finite_tr_falls_back_to_task_tr():
    metabody = load_metabody_module()

    assert metabody.get_repetition_time_seconds({}) == pytest.approx(1.5)
    assert metabody.get_repetition_time_seconds({"RepetitionTime": "nan"}) == pytest.approx(1.5)
    assert metabody.get_repetition_time_seconds({"RepetitionTime": "inf"}) == pytest.approx(1.5)
    assert metabody.get_repetition_time_seconds({"RepetitionTime": "-1000"}) == pytest.approx(1.5)


def test_short_scan_rejects_out_of_range_schedule_before_afni(monkeypatch):
    metabody = load_metabody_module()
    # 10 volumes * 1.5s = 15s < 72s required by the 1-block stub schedule.
    images = [
        make_image(0, rep, 10 + rep, repetition_time_ms=1500)
        for rep in range(10)
    ]
    monkeypatch.setattr(
        metabody.subprocess,
        "run",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("AFNI must not run when acquisition is too short")
        ),
    )

    output = metabody.process_image(
        images,
        None,
        {"parameters": {"sendOriginal": True, "colormap": "none", "runOrder": 1}},
        None,
    )
    assert len(output) == len(images)
    assert all(image.image_series_index == 99 for image in output)

    with pytest.raises(ValueError, match="shorter than the scheduled stimulus timeline"):
        metabody.process_image(
            images,
            None,
            {"parameters": {"sendOriginal": False, "colormap": "none", "runOrder": 1}},
            None,
        )


def test_get_stimulus_files_writes_distinct_order_timings_and_validates(tmp_path):
    metabody = load_metabody_module()

    pairs_1 = metabody.get_stimulus_files(
        {"parameters": {"runOrder": 1}}, output_dir=str(tmp_path / "order1")
    )
    pairs_3 = metabody.get_stimulus_files(
        {"parameters": {"runOrder": "3"}}, output_dir=str(tmp_path / "order3")
    )
    canonical_labels = ["LE", "RE", "LH", "RH", "LF", "RF", "TO"]
    assert [label for label, _ in pairs_1] == canonical_labels
    assert [label for label, _ in pairs_3] == canonical_labels
    timings_1 = {lbl: Path(p).read_text().strip() for lbl, p in pairs_1}
    timings_3 = {lbl: Path(p).read_text().strip() for lbl, p in pairs_3}
    assert timings_1["LE"] == "9.00"
    assert timings_3["LH"] == "9.00"
    assert timings_1 != timings_3

    with pytest.raises(ValueError, match="Unsupported runOrder"):
        metabody.get_stimulus_files(
            {"parameters": {"runOrder": 99}}, output_dir=str(tmp_path)
        )

    with pytest.raises(ValueError, match="Duplicate AFNI stimulus label"):
        metabody.save_onset_1d_files(
            {"LEFT ELBOW": [9.0], "LEFT EYE": [18.0]},
            str(tmp_path),
            "for_afni",
            "2026_01_01",
        )


def test_nifti_converter_writes_3d_images_and_header(tmp_path):
    nifti2mrd = load_nifti2mrd_module()
    input_path = tmp_path / "input.nii.gz"
    output_path = tmp_path / "output.h5"
    nib.save(
        nib.Nifti1Image(np.ones((3, 4, 2), dtype=np.float32), np.eye(4)),
        input_path,
    )

    nifti2mrd.convert_nifti_to_ismrmrd(str(input_path), str(output_path))

    with ismrmrd.Dataset(str(output_path), "dataset") as dataset:
        header = ismrmrd.xsd.CreateFromDocument(dataset.read_xml_header())
        assert header.experimentalConditions.H1resonanceFrequency_Hz == 1
        assert header.encoding[0].encodedSpace.matrixSize.z == 1
        assert header.encoding[0].reconSpace.matrixSize.z == 1
        assert dataset.number_of_images("image_1") == 2
