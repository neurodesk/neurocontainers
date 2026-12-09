import builtins
import io
import logging
from pathlib import Path

import ismrmrd
import numpy as np
import pytest

import qsmxt
import qsmxt_regional_report as regional
from test_qsmxt_openrecon import (
    FakeConnection, FakeMetadata, _dual_input_images, _fake_qsmxt_binary, _input_images,
)


NATIVE_HEADER = (
    "map\tunit\tindex\tname\tn_voxels\tn_valid\tvolume_mm3\tmean\tsd\tmedian\t"
    "min\tmax\tp5\tp95\treference\treference_offset_ppm\n"
)
NATIVE_ROW = (
    "Chimap\tppm\t10\tleft thalamus\t36\t32\t1187.4\t0.012000\t0.030000\t"
    "0.011000\t-0.010000\t0.090000\t-0.005000\t0.080000\tmean\t0.002000\n"
)

SYNTHSEG_V1_LABELS = (
    (2, "left cerebral white matter"),
    (3, "left cerebral cortex"),
    (4, "left lateral ventricle"),
    (5, "left inferior lateral ventricle"),
    (7, "left cerebellum white matter"),
    (8, "left cerebellum cortex"),
    (10, "left thalamus"),
    (11, "left caudate"),
    (12, "left putamen"),
    (13, "left pallidum"),
    (14, "3rd ventricle"),
    (15, "4th ventricle"),
    (16, "brain-stem"),
    (17, "left hippocampus"),
    (18, "left amygdala"),
    (26, "left accumbens area"),
    (28, "left ventral DC"),
    (41, "right cerebral white matter"),
    (42, "right cerebral cortex"),
    (43, "right lateral ventricle"),
    (44, "right inferior lateral ventricle"),
    (46, "right cerebellum white matter"),
    (47, "right cerebellum cortex"),
    (49, "right thalamus"),
    (50, "right caudate"),
    (51, "right putamen"),
    (52, "right pallidum"),
    (53, "right hippocampus"),
    (54, "right amygdala"),
    (58, "right accumbens area"),
    (60, "right ventral DC"),
)


def _write_tsv(output_dir, raw, relative="sub-01/anat/sub-01_acq-gre_desc-segmentation_stats.tsv"):
    path = output_dir / "derivatives/qsmxt" / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw.encode("utf-8"))
    return path


def _build_pages(output_dir, *, requested_reference="mean"):
    return regional.build_pages(
        output_dir, input_variant="distortion-corrected",
        requested_reference=requested_reference,
    )


def _text_recorder(monkeypatch):
    from PIL import ImageDraw

    rendered = []
    original = ImageDraw.ImageDraw.text

    def record(draw, xy, text, *args, **kwargs):
        rendered.append(text)
        return original(draw, xy, text, *args, **kwargs)

    monkeypatch.setattr(ImageDraw.ImageDraw, "text", record)
    return rendered


def test_native_chimap_values_render_and_raw_tsv_is_preserved(tmp_path, monkeypatch, caplog):
    rendered = _text_recorder(monkeypatch)
    raw = (NATIVE_HEADER + NATIVE_ROW + NATIVE_ROW.replace(
        "Chimap\tppm", "desc-paramagnetic_Chimap\tppm",
    ) + NATIVE_ROW.replace("Chimap\tppm", "R2starmap\tHz")).replace("\n", "\r\n")
    _write_tsv(tmp_path, raw, "sub-01/ses-02/anat/sub-01_ses-02_desc-segmentation_stats.tsv")
    _write_tsv(tmp_path, "unrelated aggregate", "desc-segmentation_stats.tsv")

    with caplog.at_level(logging.INFO):
        pages = _build_pages(tmp_path, requested_reference="ventricles")

    record = next(record for record in caplog.records if "raw TSV" in record.msg)
    assert record.args[-1] == raw
    assert "input_variant=distortion-corrected requested_reference=ventricles" in record.message
    assert rendered.count("10  left thalamus") == 1
    assert {"0.012000", "0.030000", "0.011000", "32/36"} <= set(rendered)
    assert "Requested QSM reference: ventricles" in rendered
    assert "Native QSM reference: mean" in rendered
    assert "Native reference offset: 0.002000 ppm" in rendered
    assert len(pages) == 1
    assert pages[0].dtype == np.uint16
    assert pages[0].shape == (1800, 1600)
    assert pages[0].min() == 0 and pages[0].max() == 4095
    # Dark background like MuscleMap: corners and most canvas pixels are black (0).
    assert pages[0][0, 0] == 0 and pages[0][-1, -1] == 0
    assert float(np.mean(pages[0] == 0)) > 0.8


@pytest.mark.parametrize("include_v2_csf", [False, True])
def test_deep_gray_matter_structures_prioritized_first_on_single_dark_page(
    tmp_path, monkeypatch, include_v2_csf,
):
    rendered = _text_recorder(monkeypatch)
    labels = list(SYNTHSEG_V1_LABELS)
    if include_v2_csf:
        labels.append((24, "csf"))
        labels.sort()
    rows = []
    for index, name in labels:
        fields = NATIVE_ROW.rstrip("\n").split("\t")
        fields[2] = str(index)
        fields[3] = name
        rows.append("\t".join(fields) + "\n")
    _write_tsv(tmp_path, NATIVE_HEADER + "".join(rows))

    pages = _build_pages(tmp_path, requested_reference="ventricles")

    assert len(pages) == 1
    assert pages[0][0, 0] == 0 and pages[0][-1, -1] == 0
    assert float(np.mean(pages[0] == 0)) > 0.8
    assert "Page 1/1" in rendered
    dgm_header = rendered.index("Deep gray matter / subcortical")
    other_header = rendered.index("Other brain structures")
    assert dgm_header < other_header
    expected_dgm = [
        "10  left thalamus", "49  right thalamus",
        "11  left caudate", "50  right caudate",
        "12  left putamen", "51  right putamen",
        "13  left pallidum", "52  right pallidum",
        "17  left hippocampus", "53  right hippocampus",
        "18  left amygdala", "54  right amygdala",
        "26  left accumbens area", "58  right accumbens area",
        "28  left ventral DC", "60  right ventral DC",
    ]
    dgm_positions = [rendered.index(label) for label in expected_dgm]
    assert dgm_positions == sorted(dgm_positions)
    assert dgm_header < dgm_positions[0] and dgm_positions[-1] < other_header
    assert rendered.index(" 2  left cerebral white matter") > other_header
    if include_v2_csf:
        assert rendered.index("24  csf") > other_header


def test_pagination_with_dgm_and_custom_labels_keeps_sections_clean(tmp_path, monkeypatch):
    rendered = _text_recorder(monkeypatch)
    rows = []
    # 16 deep gray matter labels + 2 standard other labels + 40 custom labels (1000..1039).
    for index, name in SYNTHSEG_V1_LABELS:
        if index in regional.DEEP_GRAY_MATTER_LABELS or index in (2, 41):
            fields = NATIVE_ROW.rstrip("\n").split("\t")
            fields[2] = str(index)
            fields[3] = name
            rows.append("\t".join(fields) + "\n")
    for custom_id in range(1000, 1040):
        fields = NATIVE_ROW.rstrip("\n").split("\t")
        fields[2] = str(custom_id)
        fields[3] = f"custom structure {custom_id}"
        rows.append("\t".join(fields) + "\n")
    _write_tsv(tmp_path, NATIVE_HEADER + "".join(rows))

    pages = _build_pages(tmp_path, requested_reference="mean")

    assert len(pages) >= 2
    assert f"Page 2/{len(pages)}" in rendered
    assert "Other brain structures (cont.)" in rendered
    # Standard SynthSeg labels precede custom 1000+ labels.
    assert rendered.index("   2  left cerebral white matter") < rendered.index("1000  custom structure 1000")
    assert rendered.index("  41  right cerebral white matter") < rendered.index("1000  custom structure 1000")
    # Every page starts with the report title and never ends on a section header.
    page_markers = [i for i, text in enumerate(rendered) if text == "Regional QSM table"]
    assert len(page_markers) == len(pages)
    for start, end in zip(page_markers, [*page_markers[1:], len(rendered)]):
        page_texts = rendered[start:end]
        footer_index = page_texts.index("Native Chimap statistics; no values recomputed.")
        assert not page_texts[footer_index - 1].startswith(("Deep gray matter", "Other brain structures"))
    page2_texts = rendered[page_markers[1]:(page_markers[2] if len(page_markers) > 2 else len(rendered))]
    header_end = page2_texts.index("Valid/total")
    assert page2_texts[header_end + 1] == "Other brain structures (cont.)"


@pytest.mark.parametrize("reference,offset", [("", ""), ("none", ""), ("", "0.000000")])
def test_zero_mean_and_missing_native_provenance_are_not_invented(
    tmp_path, monkeypatch, reference, offset,
):
    rendered = _text_recorder(monkeypatch)
    fields = NATIVE_ROW.rstrip("\n").split("\t")
    fields[7] = "0.000000"
    fields[-2:] = [reference, offset]
    _write_tsv(tmp_path, NATIVE_HEADER + "\t".join(fields) + "\n")

    _build_pages(tmp_path, requested_reference="left-thalamus")

    assert "0.000000" in rendered
    assert f"Native QSM reference: {reference or 'not recorded'}" in rendered
    assert f"Native reference offset: {offset + ' ppm' if offset else 'not recorded'}" in rendered
    assert "Native QSM reference: left-thalamus" not in rendered


@pytest.mark.parametrize("field,value", [
    ("map", "chimap"), ("unit", "Hz"), ("index", "0"), ("name", ""),
    ("n_voxels", "0"), ("n_valid", "0"), ("n_valid", "37"), ("n_valid", "1.5"),
    ("mean", "nan"), ("sd", "inf"), ("sd", "-0.1"), ("median", "-inf"),
    ("reference_offset_ppm", "nan"), ("mean", "invalid"),
])
def test_invalid_native_statistics_fail_after_raw_logging(tmp_path, caplog, field, value):
    values = dict(zip(NATIVE_HEADER.strip().split("\t"), NATIVE_ROW.strip().split("\t")))
    values[field] = value
    raw = NATIVE_HEADER + "\t".join(values.values()) + "\n"
    _write_tsv(tmp_path, raw)
    with caplog.at_level(logging.INFO), pytest.raises(ValueError):
        _build_pages(tmp_path)
    assert any(record.args[-1] == raw for record in caplog.records if "raw TSV" in record.msg)


@pytest.mark.parametrize("raw", [
    "", NATIVE_HEADER, NATIVE_HEADER + NATIVE_ROW + NATIVE_ROW,
    NATIVE_HEADER + NATIVE_ROW.rstrip("\n").rsplit("\t", 1)[0] + "\n",
    NATIVE_HEADER.replace("mean", "median") + NATIVE_ROW,
    NATIVE_HEADER + NATIVE_ROW + NATIVE_ROW.replace("\t10\t", "\t11\t").replace("\tmean\t", "\tnone\t"),
    NATIVE_HEADER + NATIVE_ROW + NATIVE_ROW.replace("\t10\t", "\t11\t").replace("0.002000", "0.003000"),
])
def test_malformed_duplicate_or_inconsistent_runs_are_rejected(tmp_path, raw):
    _write_tsv(tmp_path, raw)
    with pytest.raises(ValueError):
        _build_pages(tmp_path)


def test_missing_and_ambiguous_per_run_tsv_fail_explicitly(tmp_path):
    _write_tsv(tmp_path, NATIVE_HEADER + NATIVE_ROW, "desc-segmentation_stats.tsv")
    with pytest.raises(ValueError, match="found 0"):
        _build_pages(tmp_path)
    _write_tsv(tmp_path, NATIVE_HEADER + NATIVE_ROW)
    _write_tsv(tmp_path, NATIVE_HEADER + NATIVE_ROW, "sub-02/anat/sub-02_desc-segmentation_stats.tsv")
    with pytest.raises(ValueError, match="found 2"):
        _build_pages(tmp_path)


def test_raw_data_is_logged_before_renderer_import(tmp_path, monkeypatch, caplog):
    raw = NATIVE_HEADER + NATIVE_ROW
    _write_tsv(tmp_path, raw)
    original_import = builtins.__import__

    def fail_renderer(name, *args, **kwargs):
        if name == "matplotlib":
            assert any(record.args[-1] == raw for record in caplog.records if "raw TSV" in record.msg)
            raise ImportError("renderer unavailable")
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fail_renderer)
    with caplog.at_level(logging.INFO), pytest.raises(ImportError, match="renderer unavailable"):
        _build_pages(tmp_path)


def test_all_regions_paginate_with_long_labels_and_repeated_provenance(tmp_path, monkeypatch):
    rendered = _text_recorder(monkeypatch)
    reference = ",".join(["left-thalamus", "right-caudate"] * 7)
    rows = []
    for index in range(1, 51):
        fields = NATIVE_ROW.rstrip("\n").split("\t")
        fields[2] = str(index)
        fields[3] = f"region {index} with a long anatomical label that wraps onto another line"
        fields[-2] = reference
        rows.append("\t".join(fields) + "\n")
    _write_tsv(tmp_path, NATIVE_HEADER + "".join(rows))

    pages = _build_pages(tmp_path, requested_reference=reference)

    assert len(pages) > 1
    assert len({page.shape for page in pages}) == 1
    assert rendered.count("Regional QSM table") == len(pages)
    assert rendered.count("Native reference offset: 0.002000 ppm") == len(pages)
    assert rendered.count("0.012000") == 50
    assert rendered.count("32/36") == 50
    for index in range(1, 51):
        assert any(f"{index}  region {index} " in text for text in rendered)
    assert f"Page {len(pages)}/{len(pages)}" in rendered


def _conversion(images):
    return {
        "anchor_image": images[0], "input_variant": "distortion-corrected",
        "input_short_label": "DC",
    }


def test_report_is_one_prerotated_explicit_volume_with_clean_identity():
    images = _input_images()
    source_meta = qsmxt._meta_from_image(images[0])
    source_meta.update({
        "PatientID": "synthetic", "StudyInstanceUID": "1.2.3.4",
        "SeriesInstanceUID": "1.2.3.4.5", "SOPInstanceUID": "1.2.3.4.5.6",
        "PSSeriesInstanceUID": "1.2.3.4.5", "ReferencedImageSequence0": "source",
        "IceMiniHead": "unsafe", "RescaleSlope": "0.01", "RescaleIntercept": "-2",
        "QSMxTUnits": "ppm", "QSMxTDisplayFormula": "physical", "ImageTypeValue3": "P",
    })
    images[0].attribute_string = source_meta.serialize()
    pages = (np.arange(20, dtype=np.uint16).reshape(4, 5), np.full((4, 5), 4095, dtype=np.uint16))
    report = qsmxt._build_regional_report_image(pages, _conversion(images), 190)
    wire = io.BytesIO()
    report.serialize_into(wire.write)
    wire.seek(0)
    report = ismrmrd.Image.deserialize_from(wire.read)
    qsmxt._validate_regional_report_image(report, images)

    header = report.getHead()
    meta = qsmxt._meta_from_image(report)
    assert report.data.shape == (1, 2, 4, 5)
    np.testing.assert_array_equal(report.data[0], np.stack([np.rot90(page, 2) for page in pages]))
    assert tuple(header.matrix_size) == (5, 4, 2)
    assert tuple(header.field_of_view) == (5, 4, 2)
    assert tuple(header.position) == (0, 0, 0)
    assert tuple(header.read_dir) == (1, 0, 0)
    assert tuple(header.phase_dir) == (0, 1, 0)
    assert tuple(header.slice_dir) == (0, 0, 1)
    assert header.channels == 1 and header.slice == 0 and header.image_index == 1
    assert meta["DataRole"] == "Segmentation"
    assert meta["SeriesDescription"] == "QSMxT Regional QSM table DC"
    assert meta["PatientID"] == "synthetic" and meta["StudyInstanceUID"] == "1.2.3.4"
    assert meta["SeriesInstanceUID"] != "1.2.3.4.5"
    assert meta["SOPInstanceUID"] != "1.2.3.4.5.6"
    assert meta["slice_count"] == meta["NumberOfSlices"] == meta["ImagesInAcquisition"] == "2"
    assert meta["Keep_image_geometry"] == "0" and meta["partition_count"] == "1"
    assert meta["WindowCenter"] == "2048" and meta["WindowWidth"] == "4096"
    for key in ("IceMiniHead", "ImageTypeValue3", "RescaleSlope", "RescaleIntercept",
                "QSMxTUnits", "QSMxTDisplayFormula", "PSSeriesInstanceUID", "ReferencedImageSequence0"):
        assert key not in meta
    with pytest.raises(ValueError, match="Quantitative"):
        qsmxt._validate_output_images([report], images)


@pytest.mark.parametrize("field,value", [
    ("DataRole", ["Image", "Quantitative"]), ("Keep_image_geometry", "1"),
    ("partition_count", "2"), ("slice_count", "1"), ("NumberOfSlices", "1"),
    ("ImagesInAcquisition", "1"), ("SliceNo", "1"), ("WindowCenter", "2048.5"),
    ("WindowWidth", "1"), ("IceMiniHead", "source"), ("QSMxTUnits", "ppm"),
    ("RescaleSlope", "1"), ("QSMxTInputSeries", "both"),
    ("SeriesDescription", "QSMxT Regional QSM table ND"), ("SeriesInstanceUID", ""),
    ("SeriesNumberRangeNameUID", "source"), ("ImageRowDir", ["0", "1", "0"]),
    ("ImageType", "ORIGINAL\\PRIMARY\\M"), ("ComplexImageComponent", "PHASE"),
])
def test_report_validator_rejects_broken_metadata_contract(field, value):
    images = _input_images()
    report = qsmxt._build_regional_report_image(
        (np.zeros((4, 5), dtype=np.uint16),) * 2, _conversion(images), 190,
    )
    meta = qsmxt._meta_from_image(report)
    meta[field] = value
    report.attribute_string = meta.serialize()
    with pytest.raises(ValueError):
        qsmxt._validate_regional_report_image(report, images)


@pytest.mark.parametrize("field,value", [
    ("image_series_index", 1), ("slice", 1), ("image_index", 2), ("channels", 2),
    ("field_of_view", (5, 4, 3)), ("position", (1, 0, 0)), ("read_dir", (0, 1, 0)),
    ("matrix_size", (5, 4, 3)),
])
def test_report_validator_rejects_broken_header_contract(field, value):
    images = _input_images()
    report = qsmxt._build_regional_report_image(
        (np.zeros((4, 5), dtype=np.uint16),) * 2, _conversion(images), 190,
    )
    header = report.getHead()
    setattr(header, field, value)
    report.setHead(header)
    with pytest.raises(ValueError):
        qsmxt._validate_regional_report_image(report, images)


@pytest.mark.parametrize("dtype,value", [(np.uint16, 4096), (np.float32, 12)])
def test_report_validator_rejects_invalid_pixel_storage(dtype, value):
    images = _input_images()
    report = qsmxt._build_regional_report_image(
        (np.zeros((4, 5), dtype=np.uint16),), _conversion(images), 190,
    )
    invalid = ismrmrd.Image.from_array(np.full((1, 4, 5), value, dtype=dtype), transpose=False)
    header = report.getHead()
    header.data_type = invalid.data_type
    invalid.setHead(header)
    invalid.attribute_string = report.attribute_string
    with pytest.raises(ValueError):
        qsmxt._validate_regional_report_image(invalid, images)


def _analysis_binary(tmp_path):
    fake = _fake_qsmxt_binary(tmp_path)
    with fake.open("a") as stream:
        stream.write(
            "\nref = sys.argv[sys.argv.index('--qsm-reference') + 1] if '--qsm-reference' in sys.argv else 'mean'\n"
            "runs_seg = '--do-analysis' in sys.argv or '--do-segmentation' in sys.argv or (ref not in ('mean', 'none') and '--no-qsm' not in sys.argv)\n"
            "if runs_seg:\n"
            "    dseg = np.zeros(img.shape, dtype=np.float32)\n"
            "    dseg.flat[0] = 10.0\n"
            "    if dseg.size > 1:\n"
            "        dseg.flat[1] = 49.0\n"
            "    if dseg.size > 2:\n"
            "        dseg.flat[2] = 13.0\n"
            "    if dseg.size > 3:\n"
            "        dseg.flat[3] = 52.0\n"
            "    dseg_path = dest.with_name(dest.name.replace('_Chimap.nii', '_dseg.nii'))\n"
            "    nib.save(nib.Nifti1Image(dseg, affine), str(dseg_path))\n"
            "if '--do-analysis' in sys.argv:\n"
            "    assert '--no-qsm' not in sys.argv\n"
            "    stats = dest.with_name(dest.name.replace('_Chimap.nii', '_desc-segmentation_stats.tsv'))\n"
            f"    stats.write_text({NATIVE_HEADER + NATIVE_ROW!r})\n"
            "mask = dest.with_name(dest.name.replace('_Chimap.nii', '_mask.nii'))\n"
            "nib.save(nib.Nifti1Image(np.ones(img.shape), affine), str(mask))\n"
        )
    return fake


@pytest.mark.parametrize("selection,expected_variants", [
    ("distortion-corrected", ["DC"]), ("non-distortion-corrected", ["ND"]),
    ("both", ["DC", "ND"]),
])
def test_process_delivers_maps_then_tables_with_unique_identities(
    tmp_path, monkeypatch, selection, expected_variants,
):
    monkeypatch.setattr(qsmxt, "OPENRECON_WORK_ROOT", tmp_path / "work")
    binary = _analysis_binary(tmp_path)
    images = _dual_input_images()
    for image in images:
        header = image.getHead()
        header.image_series_index += qsmxt.OUTPUT_SERIES_START - 1
        image.setHead(header)
    connection = FakeConnection(images)

    qsmxt.process(connection, {"parameters": {
        "qsmxtbinary": str(binary), "inputseries": selection,
        "echotimesms": "10,20", "regionalqsmtable": True,
    }}, FakeMetadata())

    assert connection.closed and not connection.logs
    batches = connection.sent_batches[4:]
    assert len(batches) == len(expected_variants) * 3
    for variant, map_batch, seg_batch, report_batch in zip(
        expected_variants, batches[::3], batches[1::3], batches[2::3],
    ):
        assert qsmxt._meta_from_image(map_batch[0])["QSMxTOutput"] == "qsm"
        seg_meta = qsmxt._meta_from_image(seg_batch[0])
        assert seg_meta["QSMxTOutput"] == "segmentation"
        assert seg_meta["DataRole"] == "Segmentation"
        assert seg_meta["SeriesDescription"] == f"QSMxT segmentation {variant}"
        assert seg_meta["ImageType"] == "DERIVED\\PRIMARY\\M\\OR_QSM_SEG"
        assert seg_meta["RescaleSlope"] == "1" and seg_meta["RescaleIntercept"] == "0"
        seg_values = set(np.concatenate([img.data.ravel() for img in seg_batch]).tolist())
        assert {0, 10, 13, 49, 52} <= seg_values
        assert len(report_batch) == 1
        qsmxt._validate_regional_report_image(report_batch[0], connection.images)
        assert qsmxt._meta_from_image(report_batch[0])["SeriesDescription"].endswith(variant)
    outputs = [batch[0] for batch in connection.sent_batches]
    for key in ("SeriesInstanceUID", "SOPInstanceUID", "SeriesNumberRangeNameUID"):
        assert len({qsmxt._meta_from_image(image)[key] for image in outputs}) == len(outputs)
    assert len({int(image.getHead().image_series_index) for image in outputs}) == len(outputs)
    assert list((tmp_path / "work").iterdir()) == []


def test_non_qsm_map_selection_still_runs_analysis_and_returns_table(tmp_path, monkeypatch):
    monkeypatch.setattr(qsmxt, "OPENRECON_WORK_ROOT", tmp_path / "work")
    binary = _analysis_binary(tmp_path)
    settings = qsmxt._settings_from_config({"sendoutputs": "mask", "regionalqsmtable": True})
    command = qsmxt._qsmxt_command(Path("bids"), Path("output"), settings)
    assert "--do-analysis" in command and "--no-qsm" not in command
    connection = FakeConnection(_input_images())

    qsmxt.process(connection, {"qsmxtbinary": str(binary), "echotimesms": "10,20",
                              "sendoutputs": "mask", "regionalqsmtable": True}, FakeMetadata())

    assert connection.closed and not connection.logs
    assert [qsmxt._meta_from_image(batch[0]).get("QSMxTOutput") for batch in connection.sent_batches[2:]] == [
        "mask", "segmentation", "regionalqsmtable",
    ]


def test_segmentation_output_returned_for_region_reference_and_explicit_selection(tmp_path, monkeypatch):
    monkeypatch.setattr(qsmxt, "OPENRECON_WORK_ROOT", tmp_path / "work")
    binary = _analysis_binary(tmp_path)

    # Region reference automatically returns the SynthSeg segmentation map.
    ref_conn = FakeConnection(_input_images())
    qsmxt.process(ref_conn, {"qsmxtbinary": str(binary), "echotimesms": "10,20",
                             "qsmreference": "ventricles"}, FakeMetadata())
    assert ref_conn.closed and not ref_conn.logs
    assert [qsmxt._meta_from_image(batch[0]).get("QSMxTOutput") for batch in ref_conn.sent_batches[2:]] == [
        "qsm", "segmentation",
    ]

    # Explicit sendoutputs="segmentation" runs --do-segmentation and returns integer labels.
    settings = qsmxt._settings_from_config({"sendoutputs": "segmentation"})
    command = qsmxt._qsmxt_command(Path("bids"), Path("output"), settings)
    assert "--do-segmentation" in command and "--do-analysis" not in command
    seg_conn = FakeConnection(_input_images())
    qsmxt.process(seg_conn, {"qsmxtbinary": str(binary), "echotimesms": "10,20",
                             "sendoutputs": "segmentation"}, FakeMetadata())
    assert seg_conn.closed and not seg_conn.logs
    assert [qsmxt._meta_from_image(batch[0]).get("QSMxTOutput") for batch in seg_conn.sent_batches[2:]] == [
        "segmentation",
    ]
    seg_batch = seg_conn.sent_batches[2]
    meta = qsmxt._meta_from_image(seg_batch[0])
    assert meta["DataRole"] == "Segmentation"
    assert meta["QSMxTWindowDomain"] == "label"
    assert meta["WindowCenter"] == "26.5" and meta["WindowWidth"] == "53"
    assert meta["RescaleSlope"] == "1" and meta["RescaleIntercept"] == "0"

    # Validator rejects scaled or quantitative-roled segmentation images.
    bad_role = qsmxt._clone_mrd_image(seg_batch[0])
    bad_meta = qsmxt._meta_from_image(bad_role)
    bad_meta["DataRole"] = ["Image", "Quantitative"]
    bad_role.attribute_string = bad_meta.serialize()
    with pytest.raises(ValueError, match="segmentation DataRole must be Segmentation"):
        qsmxt._validate_output_images([bad_role], seg_conn.images)

    bad_scale = qsmxt._clone_mrd_image(seg_batch[0])
    bad_meta = qsmxt._meta_from_image(bad_scale)
    bad_meta["QSMxTDisplayScale"] = "10"
    bad_meta["RescaleSlope"] = "0.1"
    bad_scale.attribute_string = bad_meta.serialize()
    with pytest.raises(ValueError, match="preserve integer label values"):
        qsmxt._validate_output_images([bad_scale], seg_conn.images)


def test_missing_or_empty_segmentation_reports_diagnostics_without_dropping_other_outputs(
    tmp_path, monkeypatch, caplog,
):
    monkeypatch.setattr(qsmxt, "OPENRECON_WORK_ROOT", tmp_path / "work")
    binary = _analysis_binary(tmp_path)
    original_find = qsmxt._find_qsmxt_outputs

    def drop_dc_dseg(output_dir, conversion, settings):
        if conversion["input_variant"] == "distortion-corrected":
            for path in output_dir.rglob("*_dseg.nii*"):
                path.unlink()
        return original_find(output_dir, conversion, settings)

    monkeypatch.setattr(qsmxt, "_find_qsmxt_outputs", drop_dc_dseg)
    connection = FakeConnection(_dual_input_images())
    with caplog.at_level(logging.WARNING):
        qsmxt.process(connection, {"qsmxtbinary": str(binary), "echotimesms": "10,20",
                                  "inputseries": "both", "qsmreference": "ventricles"}, FakeMetadata())

    assert connection.closed
    assert len(connection.logs) == 1
    assert connection.logs[0][0] == qsmxt.constants.MRD_LOGGING_ERROR
    assert "Expected QSMxT segmentation map missing for distortion-corrected input." in connection.logs[0][1]
    assert [qsmxt._meta_from_image(batch[0])["SeriesDescription"] for batch in connection.sent_batches[4:]] == [
        "QSMxT QSM DC", "QSMxT QSM ND", "QSMxT segmentation ND",
    ]
    assert any("Requested QSMxT output segmentation not found" in rec.message for rec in caplog.records)

    # Empty all-zero segmentation logs a warning and emits valid width=1, center=0.5.
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        display, display_meta = qsmxt._scanner_display_volume(
            np.zeros((2, 3, 4), dtype=np.float32), "segmentation", "label",
        )
    assert display.dtype == np.uint16 and display.max() == 0
    assert display_meta["window_input_min"] == 0.0 and display_meta["window_input_max"] == 1.0
    assert any("empty segmentation" in rec.message for rec in caplog.records)


@pytest.mark.parametrize("failure", ["missing", "parse", "render", "validate"])
def test_optional_report_failure_retains_maps_and_continues_next_pair(
    tmp_path, monkeypatch, caplog, failure,
):
    monkeypatch.setattr(qsmxt, "OPENRECON_WORK_ROOT", tmp_path / "work")
    binary = _analysis_binary(tmp_path)
    original_build = regional.build_pages
    original_validate = qsmxt._validate_regional_report_image

    def fail_first(output_dir, **kwargs):
        if kwargs["input_variant"] == "distortion-corrected":
            stats = next(output_dir.rglob("*_desc-segmentation_stats.tsv"))
            if failure == "missing":
                stats.unlink()
            elif failure == "parse":
                stats.write_text(NATIVE_HEADER + NATIVE_ROW.replace("0.012000", "nan"))
        return original_build(output_dir, **kwargs)

    original_render = regional._render_pages

    def render(table):
        if failure == "render" and table.input_variant == "distortion-corrected":
            raise RuntimeError("renderer unavailable")
        return original_render(table)

    def validate(report, images):
        variant = qsmxt._meta_from_image(report)["QSMxTInputSeries"]
        if failure == "validate" and variant == "distortion-corrected":
            raise ValueError("bad report")
        return original_validate(report, images)

    monkeypatch.setattr(regional, "build_pages", fail_first)
    monkeypatch.setattr(regional, "_render_pages", render)
    monkeypatch.setattr(qsmxt, "_validate_regional_report_image", validate)
    connection = FakeConnection(_dual_input_images())
    with caplog.at_level(logging.INFO):
        qsmxt.process(connection, {"qsmxtbinary": str(binary), "echotimesms": "10,20",
                                  "inputseries": "both", "regionalqsmtable": True}, FakeMetadata())

    assert connection.closed and len(connection.logs) == 1
    assert connection.logs[0][0] == qsmxt.constants.MRD_LOGGING_ERROR
    assert "Optional regional QSM table missing for distortion-corrected" in connection.logs[0][1]
    assert [qsmxt._meta_from_image(batch[0])["SeriesDescription"] for batch in connection.sent_batches[4:]] == [
        "QSMxT QSM DC", "QSMxT segmentation DC",
        "QSMxT QSM ND", "QSMxT segmentation ND", "QSMxT Regional QSM table ND",
    ]
    raw_records = [record for record in caplog.records if "raw TSV" in record.msg]
    assert len(raw_records) == (1 if failure == "missing" else 2)


def test_report_transport_failure_is_not_report_preparation_failure(tmp_path, monkeypatch):
    monkeypatch.setattr(qsmxt, "OPENRECON_WORK_ROOT", tmp_path / "work")
    binary = _analysis_binary(tmp_path)

    class FailedTransport(FakeConnection):
        def send_image(self, images):
            if (
                isinstance(images, ismrmrd.Image)
                and qsmxt._meta_from_image(images).get("QSMxTOutput") == "regionalqsmtable"
            ):
                raise RuntimeError("report transport failed")
            super().send_image(images)

    connection = FailedTransport(_dual_input_images())
    qsmxt.process(connection, {"qsmxtbinary": str(binary), "echotimesms": "10,20",
                              "inputseries": "both", "regionalqsmtable": True}, FakeMetadata())

    assert connection.closed and len(connection.logs) == 1
    assert "report transport failed" in connection.logs[0][1]
    assert "Optional regional QSM table missing" not in connection.logs[0][1]
    assert len(connection.sent_batches) == 6


def test_defaults_saved_swi_choices_and_noqsm_conflict(tmp_path, monkeypatch):
    assert qsmxt._settings_from_config({})["regional_qsm_table"] is False
    for choice in ("laplacian", "laplacian-slice", "romeo"):
        settings = qsmxt._settings_from_config({"swiunwrapping": choice})
        command = qsmxt._qsmxt_command(Path("bids"), Path("output"), settings)
        assert command[command.index("--swi-unwrapping") + 1] == choice
        assert "--do-analysis" not in command
    connection = FakeConnection(_input_images())
    monkeypatch.setattr(qsmxt, "OPENRECON_WORK_ROOT", tmp_path / "work")
    qsmxt.process(connection, {"regionalqsmtable": True, "noqsm": True}, FakeMetadata())
    assert connection.closed and len(connection.sent_batches) == 2
    assert "Regional QSM table requires QSM" in connection.logs[0][1]
    assert not (tmp_path / "work").exists()
