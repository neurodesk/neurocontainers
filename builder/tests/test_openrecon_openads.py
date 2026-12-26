"""Focused builder and OpenRecon contract tests for recipes/openads-webapp."""

from __future__ import annotations

import base64
import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pytest

from builder.tests.test_openrecon_webapp import (
    FakeMeta,
    RecordingConnection,
    _install_fake_cli,
    _oblique_affine,
    _patch_validate_for_tmp,
    _slice_volume_to_mrd,
    webapp,
)
from builder.tests.test_openrecon_webapp_multi_input import MRD, StoredImage
from workflows.openrecon_webapp import (
    check_recipe_webapp_contract,
    render_openrecon_label,
    validate_rendered_label,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
RECIPE_DIR = REPO_ROOT / "recipes" / "openads-webapp"


def _openads_contract_descriptor() -> dict[str, Any]:
    return {
        "schemaVersion": 1,
        "app": "openads",
        "operation": "analyze",
        "version": "0.2.20261223",
        "target": "linux-x64",
        "executable": "openads",
        "archiveLayout": "single-top-dir",
        "displayName": "OpenADS Stroke",
        "description": "Acute ischemic stroke core segmentation on DWI+b0/ADC",
        "notices": ["LICENSE", "NOTICE"],
        "selfCheck": {"args": ["self-check"], "minFreeRamMiB": 4096},
        "invocation": {
            "args": [
                "{input:dwi}",
                "{output_dir}",
                "--offline",
                "--threads",
                "{threads}",
                "--report",
                "{report}",
            ],
            "capabilities": ["input.3d-nifti", "output.qc-report"],
            "optionArgs": {
                "runShap": {"false": ["--no-shap"]},
                "runSyn": {"true": ["--syn"]},
                "threshold": ["--threshold", "{opt:threshold}"],
            },
            "optionalArgs": {
                "adc": ["--adc", "{input:adc}"],
                "b0": ["--b0", "{input:b0}"],
            },
            "reportFlag": "--report",
            "timeoutSecs": 2400,
        },
        "inputs": [
            {"role": "dwi", "required": True},
            {"role": "b0", "required": False},
            {"role": "adc", "required": False},
        ],
        "options": [
            {"name": "runSyn", "type": "boolean", "default": False},
            {"name": "runShap", "type": "boolean", "default": True},
            {
                "name": "threshold",
                "type": "number",
                "default": 0.5,
                "minimum": 0,
                "maximum": 1,
            },
        ],
        "outputs": [
            {
                "role": "stroke_native",
                "encoding": "label-map",
                "gridMode": "source-slices",
                "gridCheck": "exact-input",
                "allowEmptyMask": True,
                "requireNonzeroVoxels": False,
                "required": True,
                "seriesDescription": "OpenADS stroke core",
            },
            {
                "role": "brain_mask",
                "encoding": "label-map",
                "gridMode": "source-slices",
                "gridCheck": "exact-input",
                "allowEmptyMask": False,
                "requireNonzeroVoxels": True,
                "required": False,
                "seriesDescription": "OpenADS brain mask",
            },
            {
                "role": "qc-report",
                "encoding": "qc-report",
                "gridMode": "none",
                "gridCheck": "none",
                "mediaType": "application/json",
                "required": False,
                "seriesDescription": "OpenADS Stroke QC",
            },
        ],
    }


FAKE_OPENADS_CLI = """
import json, sys
from pathlib import Path
import nibabel as nib
import numpy as np

args = sys.argv[1:]
dwi_path = Path(args[0])
out_dir = Path(args[1])
report_path = Path(args[args.index("--report") + 1])
out_dir.mkdir(parents=True, exist_ok=True)
if "--fail" in args:
    sys.stderr.write("simulated openads failure\\n")
    sys.exit(2)

dwi_img = nib.load(str(dwi_path))
dwi_data = np.asarray(dwi_img.dataobj, dtype=np.float32)
has_b0 = "--b0" in args
has_adc = "--adc" in args
if not (has_b0 or has_adc):
    sys.stderr.write("openads: Provide an ADC image or a b0 volume alongside DWI\\n")
    sys.exit(1)

stroke = np.zeros(dwi_data.shape[:3], dtype=np.float32)
stroke[1:3, 1:3, 0:2] = 1.0
brain = np.ones(dwi_data.shape[:3], dtype=np.float32)

stroke_path = out_dir / "dwi_stroke-mask.nii.gz"
brain_path = out_dir / "dwi_DWIbrain-mask.nii.gz"
qc_path = out_dir / "qc-report.json"
nib.save(nib.Nifti1Image(stroke, dwi_img.affine), str(stroke_path))
nib.save(nib.Nifti1Image(brain, dwi_img.affine), str(brain_path))

summary = {
    "space": "MNI152 affine",
    "lesion_mni_ml": 12.34,
    "lesion_native_ml": 10.5,
    "icv_ml": 1450.0,
    "affected_vascular": ["MCA"],
    "affected_aspects": ["insula", "M1"],
    "shap_atlases": 0,
    "elapsed_seconds": 0.1,
    "cli_args": args,
}
qc_path.write_text(json.dumps(summary, indent=2) + "\\n", encoding="utf-8")
report_path.write_text(
    json.dumps(
        {
            "schemaVersion": 1,
            "app": "openads",
            "operation": "analyze",
            "summary": summary,
            "artifacts": [
                {"role": "stroke_native", "path": str(stroke_path)},
                {"role": "brain_mask", "path": str(brain_path)},
                {"role": "qc-report", "path": str(qc_path)},
            ],
        },
        indent=2,
    ),
    encoding="utf-8",
)
"""


def _volume(base: int, shape: tuple[int, int, int] = (6, 5, 4)) -> np.ndarray:
    arr = np.full(shape, base, dtype=np.uint16)
    arr[0, 0, 0] = base + 5
    return arr


def _make_mrd_volume(
    data: np.ndarray,
    *,
    affine: np.ndarray | None = None,
    study_uid: str = "1.2.840.openads.1",
    series_uid: str = "1.2.840.openads.1.1",
    series_index: int = 2,
    measurement_uid: int = 1,
    repetition: int = 0,
    image_type: int = 1,
    desc: str = "ep2d_diff_3scan_trace_p2_TRACEW",
    protocol: str = "ep2d_diff_3scan_trace_p2",
    dicom_image_type: str = "DERIVED\\PRIMARY\\DIFFUSION\\TRACEW",
    patient_id: str | None = "PAT-001",
    bvalue: float | None = 1000.0,
    extra_meta: dict[str, Any] | None = None,
    drop_meta: tuple[str, ...] = ("RescaleSlope", "RescaleIntercept"),
) -> list[StoredImage]:
    raw_slices = _slice_volume_to_mrd(
        data,
        affine if affine is not None else _oblique_affine(),
        description=desc,
    )
    out: list[StoredImage] = []
    for k, src in enumerate(raw_slices):
        img = StoredImage(np.array(src.data, copy=True))
        head = src.getHead()
        head.image_type = image_type
        head.measurement_uid = measurement_uid
        head.image_series_index = series_index
        head.repetition = repetition
        head.slice = k
        head.image_index = repetition * len(raw_slices) + k + 1
        img.setHead(head)
        meta = FakeMeta.deserialize(src.attribute_string)
        for key in drop_meta:
            meta.pop(key, None)
        if study_uid:
            meta["StudyInstanceUID"] = study_uid
        else:
            meta.pop("StudyInstanceUID", None)
        if series_uid:
            meta["SeriesInstanceUID"] = series_uid
        else:
            meta.pop("SeriesInstanceUID", None)
        meta["SeriesDescription"] = desc
        if protocol:
            meta["ProtocolName"] = protocol
        meta["ImageType"] = dicom_image_type
        meta["SeriesNumber"] = str(series_index)
        meta["AcquisitionTime"] = f"10{series_index:02d}00"
        if patient_id is not None:
            meta["PatientID"] = patient_id
        if bvalue is not None:
            meta["DiffusionBValue"] = str(bvalue)
        for key, val in (extra_meta or {}).items():
            meta[key] = val
        img.attribute_string = meta.serialize()
        out.append(img)
    return out


def _with_slice_overrides(
    images: list[Any], overrides: dict[int, dict[str, Any]]
) -> list[Any]:
    for idx, fields in overrides.items():
        meta = FakeMeta.deserialize(images[idx].attribute_string)
        for key, val in fields.items():
            meta[key] = val
        images[idx].attribute_string = meta.serialize()
    return images


def _xml_hdr(
    *,
    protocol: Any = None,
    patient_id: Any = None,
    patient_name: Any = None,
    patient_bdate: Any = None,
    study_uid: Any = None,
    xml_text: str | None = None,
) -> Any:
    hdr = SimpleNamespace(
        measurementInformation=SimpleNamespace(protocolName=protocol)
        if protocol is not None
        else None,
        subjectInformation=SimpleNamespace(
            patientID=patient_id,
            patientName=patient_name,
            patientBirthdate=patient_bdate,
        ),
        studyInformation=SimpleNamespace(studyInstanceUID=study_uid)
        if study_uid is not None
        else None,
    )
    if xml_text is not None:
        hdr.toXML = lambda: xml_text
    return hdr


def _setup_openads_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cli_script: str = FAKE_OPENADS_CLI
):
    descriptor = _openads_contract_descriptor()
    install_dir = tmp_path / "openads_bin"
    _, desc_sha = _install_fake_cli(install_dir, descriptor, cli_script)
    _patch_validate_for_tmp(monkeypatch)

    profile = json.loads(
        (RECIPE_DIR / "openrecon_profile.json").read_text(encoding="utf-8")
    )
    profile["install_dir"] = str(install_dir)
    profile["runtime"]["workspace_root"] = str(tmp_path / "work")
    profile_path = tmp_path / "openrecon_profile.json"
    profile_path.write_text(json.dumps(profile, indent=2), encoding="utf-8")

    monkeypatch.setitem(sys.modules, "openrecon_webapp", webapp)
    monkeypatch.setattr(webapp, "ismrmrd", MRD)
    monkeypatch.setattr(webapp.multi_input, "STORE_ROOT", str(tmp_path / "store"))
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", desc_sha)

    spec = importlib.util.spec_from_file_location(
        "openadswebapp", RECIPE_DIR / "openadswebapp.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["openadswebapp"] = module
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "PROFILE_PATH", profile_path)

    # Restore original macro functions cleanly after each test.
    orig_assemble = webapp.multi_input.assemble
    orig_resolve = webapp.resolve_report_artifacts
    monkeypatch.setattr(webapp.multi_input, "assemble", orig_assemble)
    monkeypatch.setattr(webapp, "resolve_report_artifacts", orig_resolve)
    return module, descriptor


def _capture_qc_reports(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    captured: list[dict[str, Any]] = []
    orig = webapp.grid_qc.build_qc_series

    def spy(engine, payload, *args, **kwargs):
        captured.append(json.loads(json.dumps(payload)))
        return orig(engine, payload, *args, **kwargs)

    monkeypatch.setattr(webapp.grid_qc, "build_qc_series", spy)
    return captured


def _errors(conn: RecordingConnection) -> str:
    return "\n".join(msg for level, msg in conn.logs if level == "ERROR")


# ---------------------------------------------------------------------------
# Contract & label tests
# ---------------------------------------------------------------------------


def test_openads_profile_label_and_recipe_contract():
    import yaml

    profile = json.loads(
        (RECIPE_DIR / "openrecon_profile.json").read_text(encoding="utf-8")
    )
    descriptor = _openads_contract_descriptor()
    webapp.validate_profile(profile, descriptor)
    rendered = render_openrecon_label(profile)
    assert validate_rendered_label(rendered) == []
    committed = json.loads(
        (RECIPE_DIR / "OpenReconLabel.json").read_text(encoding="utf-8")
    )
    assert committed == rendered

    recipe = yaml.safe_load((RECIPE_DIR / "build.yaml").read_text(encoding="utf-8"))
    assert check_recipe_webapp_contract(REPO_ROOT, "openads-webapp", recipe) == []


# ---------------------------------------------------------------------------
# Normal Siemens acceptance tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "desc,protocol,image_type,bval,expected_role",
    [
        (
            "ep2d_diff_3scan_trace_p2_TRACEW",
            "ep2d_diff_3scan_trace_p2",
            "DERIVED\\PRIMARY\\DIFFUSION\\TRACEW",
            1000.0,
            "dwi",
        ),
        (
            "ep2d_diff_3scan_trace_p2_ADC",
            "ep2d_diff_3scan_trace_p2",
            "DERIVED\\PRIMARY\\DIFFUSION\\ADC",
            1000.0,
            "adc",
        ),
        (
            "ep2d_diff_b1000_ADC",
            "ep2d_diff_b1000",
            "DERIVED\\PRIMARY\\DIFFUSION\\ADC",
            1000.0,
            "adc",
        ),
        (
            "resolve_3scan_trace_tra_p2_160_TRACEW",
            "resolve_3scan_trace_tra_p2_160",
            "DERIVED\\PRIMARY\\DIFFUSION\\TRACEW",
            1000.0,
            "dwi",
        ),
        (
            "resolve_3scan_trace_tra_p2_160_ADC",
            "resolve_3scan_trace_tra_p2_160",
            "DERIVED\\PRIMARY\\DIFFUSION\\ADC",
            None,
            "adc",
        ),
        (
            "ep2d_diff_3scan_trace_p2_TRACEW_DFC",
            "ep2d_diff_3scan_trace_p2",
            "DERIVED\\PRIMARY\\DIFFUSION\\TRACEW",
            1000.0,
            "dwi",
        ),
        (
            "ep2d_diff_4scan_trace_p2_b0",
            "ep2d_diff_4scan_trace_p2",
            "ORIGINAL\\PRIMARY\\DIFFUSION\\NONE",
            0.0,
            "b0",
        ),
        (
            "ep2d_diff_3scan_trace_p2",
            "ep2d_diff_3scan_trace_p2",
            "ORIGINAL\\PRIMARY\\M\\ND",
            0.0,
            "b0",
        ),
        ("DWI_b1000", "DWI_b0_b1000", "ORIGINAL\\PRIMARY\\M\\ND", 1000.0, "dwi"),
        ("02e8eb42_b0", "", "ORIGINAL\\PRIMARY\\M\\ND", 0.0, "b0"),
        ("02e8eb42_ADC", "", "DERIVED\\PRIMARY\\DIFFUSION\\ADC", None, "adc"),
    ],
)
def test_normal_siemens_single_volume_names_accepted_silently(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    desc,
    protocol,
    image_type,
    bval,
    expected_role,
):
    mod, _ = _setup_openads_env(tmp_path, monkeypatch)
    imgs = _make_mrd_volume(
        _volume(200),
        desc=desc,
        protocol=protocol,
        dicom_image_type=image_type,
        bvalue=bval,
    )
    frames = [webapp.dwi._Frame(im, webapp, MRD) for im in imgs]
    role, _, _, warnings = mod._classify_single_volume_series(
        frames,
        _xml_hdr(protocol=protocol),
        webapp.dwi._XmlInfo(),
        "auto",
        engine=webapp,
        mrd_mod=MRD,
    )
    assert role == expected_role
    assert warnings == []


def test_single_multi_b_series_trace_and_directional_and_iceminhead(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    pytest.importorskip("PIL")
    mod, _ = _setup_openads_env(tmp_path, monkeypatch)
    qc_reports = _capture_qc_reports(monkeypatch)

    # 1. Multi-b TRACEW (b=0, b=500, b=1000) via IceMiniHead B_value only
    def minihead_b(val: int) -> str:
        body = f'<ParamLong."B_value"> {{ {val if val else ""} }}'
        return base64.b64encode(body.encode("utf-8")).decode("ascii")

    imgs_mb = [
        *_make_mrd_volume(
            _volume(500),
            repetition=0,
            bvalue=None,
            extra_meta={"IceMiniHead": minihead_b(0)},
        ),
        *_make_mrd_volume(
            _volume(300),
            repetition=1,
            bvalue=None,
            extra_meta={"IceMiniHead": minihead_b(500)},
        ),
        *_make_mrd_volume(
            _volume(200),
            repetition=2,
            bvalue=None,
            extra_meta={"IceMiniHead": minihead_b(1000)},
        ),
    ]
    conn = RecordingConnection(imgs_mb)
    mod.process(conn, {"parameters": {"sendoriginal": True, "scaninput": "auto"}}, None)
    assert conn.closed and _errors(conn) == ""
    assert len(conn.batches) == 4  # 1 original + stroke_native + brain_mask + qc-report
    assert len(conn.batches[0]) == len(imgs_mb)
    qc = qc_reports[-1]
    assert list(qc.keys())[0] == "notices"
    assert "Research use only, not for diagnosis." in qc["notices"][0]
    assert "JHU Non-Profit Research Software License Agreement" in qc["notices"][1]
    assert qc["input_mode"] == "dwi+b0 (single multi-b scan)"
    assert {row["role"] for row in qc["scans_used"]} == {"dwi", "b0"}
    assert "warnings" not in qc
    assert "--b0" in qc["cli_args"] and "--no-shap" in qc["cli_args"]

    # 2. Multi-b directional (b=0 + 3 orthogonal b=1000 directions via XML diffusion table)
    xml_text = """<?xml version="1.0"?>
    <ismrmrdHeader xmlns="http://www.ismrmrd.org/ns">
      <encoding><trajectory>cartesian</trajectory></encoding>
      <sequenceParameters><diffusionDimension>repetition</diffusionDimension>
        <diffusion><bvalue>0</bvalue><gradientDirection><rl>0</rl><ap>0</ap><fh>0</fh></gradientDirection></diffusion>
        <diffusion><bvalue>1000</bvalue><gradientDirection><rl>1</rl><ap>0</ap><fh>0</fh></gradientDirection></diffusion>
        <diffusion><bvalue>1000</bvalue><gradientDirection><rl>0</rl><ap>1</ap><fh>0</fh></gradientDirection></diffusion>
        <diffusion><bvalue>1000</bvalue><gradientDirection><rl>0</rl><ap>0</ap><fh>1</fh></gradientDirection></diffusion>
      </sequenceParameters>
    </ismrmrdHeader>"""
    imgs_dir = [
        *_make_mrd_volume(
            _volume(500),
            repetition=0,
            bvalue=None,
            desc="ep2d_diff_mddw_20_p2",
            dicom_image_type="ORIGINAL\\PRIMARY\\M\\ND",
        ),
        *_make_mrd_volume(
            _volume(210),
            repetition=1,
            bvalue=None,
            desc="ep2d_diff_mddw_20_p2",
            dicom_image_type="ORIGINAL\\PRIMARY\\M\\ND",
        ),
        *_make_mrd_volume(
            _volume(220),
            repetition=2,
            bvalue=None,
            desc="ep2d_diff_mddw_20_p2",
            dicom_image_type="ORIGINAL\\PRIMARY\\M\\ND",
        ),
        *_make_mrd_volume(
            _volume(230),
            repetition=3,
            bvalue=None,
            desc="ep2d_diff_mddw_20_p2",
            dicom_image_type="ORIGINAL\\PRIMARY\\M\\ND",
        ),
    ]
    conn2 = RecordingConnection(imgs_dir)
    mod.process(
        conn2,
        {"parameters": {"sendoriginal": False, "scaninput": "auto"}},
        _xml_hdr(xml_text=xml_text),
    )
    assert conn2.closed and _errors(conn2) == ""
    assert len(conn2.batches) == 3  # derived only when sendoriginal=False and success


def test_single_transaction_with_tracew_adc_exp_and_phase(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Inline ADC + TRACEW + skippable EXP + phase in one transaction."""
    pytest.importorskip("PIL")
    mod, _ = _setup_openads_env(tmp_path, monkeypatch)
    qc_reports = _capture_qc_reports(monkeypatch)

    dwi_imgs = _make_mrd_volume(_volume(200), series_index=2, series_uid="1.2.840.m.2")
    adc_imgs = _make_mrd_volume(
        _volume(800),
        series_index=3,
        series_uid="1.2.840.m.3",
        desc="ep2d_diff_3scan_trace_p2_ADC",
        dicom_image_type="DERIVED\\PRIMARY\\DIFFUSION\\ADC",
        bvalue=1000.0,
    )
    exp_imgs = _make_mrd_volume(
        _volume(100),
        series_index=4,
        series_uid="1.2.840.m.4",
        desc="ep2d_diff_3scan_trace_p2_EXP",
        dicom_image_type="DERIVED\\PRIMARY\\DIFFUSION\\EXP",
        bvalue=1000.0,
    )
    phase_imgs = _make_mrd_volume(
        _volume(2048),
        series_index=5,
        series_uid="1.2.840.m.5",
        image_type=2,
        desc="ep2d_diff_3scan_trace_p2",
        dicom_image_type="ORIGINAL\\PRIMARY\\P\\ND",
        bvalue=1000.0,
    )
    conn = RecordingConnection([*dwi_imgs, *adc_imgs, *exp_imgs, *phase_imgs])
    mod.process(conn, {"parameters": {"sendoriginal": True, "scaninput": "auto"}}, None)
    assert conn.closed and _errors(conn) == ""
    # 4 original series + 3 derived series
    assert len(conn.batches) == 7
    qc = qc_reports[-1]
    assert qc["input_mode"] == "dwi+adc (single multi-series scan)"
    assert [row["role"] for row in qc["scans_used"]] == ["dwi", "adc"]
    assert "--adc" in qc["cli_args"] and "--b0" not in qc["cli_args"]


# ---------------------------------------------------------------------------
# Multi-scan study pairing, patient identity, XmlDate, and store consumption
# ---------------------------------------------------------------------------


def test_paired_scans_exact_patient_id_xmldate_and_store_consumption(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    pytest.importorskip("PIL")
    xs_dt = pytest.importorskip("xsdata.models.datatype")
    XmlDate = xs_dt.XmlDate

    mod, _ = _setup_openads_env(tmp_path, monkeypatch)
    qc_reports = _capture_qc_reports(monkeypatch)

    # 1. Exact PatientID comparison: 'PAT01' != 'pat01' and 'PAT 01' != 'PAT  01'
    for idx, (pid1, pid2) in enumerate([("PAT01", "pat01"), ("PAT 01", "PAT  01")]):
        st = f"1.2.840.pid.{idx}"
        c1 = RecordingConnection(
            _make_mrd_volume(
                _volume(200), study_uid=st, series_uid=f"{st}.1", patient_id=pid1
            )
        )
        mod.process(
            c1, {"parameters": {"scaninput": "auto", "sendoriginal": False}}, None
        )
        assert c1.closed and _errors(c1) == ""
        assert len(c1.batches) == 1  # waiting scan always returns originals

        adc_bad = _make_mrd_volume(
            _volume(800),
            study_uid=st,
            series_uid=f"{st}.2",
            desc="ep2d_diff_3scan_trace_p2_ADC",
            dicom_image_type="DERIVED\\PRIMARY\\DIFFUSION\\ADC",
            patient_id=pid2,
        )
        c2 = RecordingConnection(adc_bad)
        mod.process(
            c2, {"parameters": {"scaninput": "auto", "sendoriginal": False}}, None
        )
        assert c2.closed and "Patient details differ across roles" in _errors(c2)
        assert len(c2.batches) == 1 and len(c2.batches[0]) == len(adc_bad)

        # Waiting dwi scan is STILL in store after refused adc, so matching patient succeeds!
        adc_ok = _make_mrd_volume(
            _volume(800),
            study_uid=st,
            series_uid=f"{st}.3",
            desc="ep2d_diff_3scan_trace_p2_ADC",
            dicom_image_type="DERIVED\\PRIMARY\\DIFFUSION\\ADC",
            patient_id=pid1,
        )
        c3 = RecordingConnection(adc_ok)
        mod.process(
            c3, {"parameters": {"scaninput": "auto", "sendoriginal": True}}, None
        )
        assert c3.closed and _errors(c3) == "" and len(c3.batches) == 4
        assert "warnings" not in qc_reports[-1]
        for batch in c3.batches:
            for im in batch:
                assert mod.EVIDENCE_META_KEY not in im.attribute_string

        # Store was consumed: sending another adc now waits rather than re-running stale dwi.
        c4 = RecordingConnection(adc_ok)
        mod.process(
            c4, {"parameters": {"scaninput": "auto", "sendoriginal": True}}, None
        )
        assert c4.closed and _errors(c4) == "" and len(c4.batches) == 1

    # 2. XmlDate tuple subclass: XmlDate(1980, 1, 2) vs XmlDate(1980, 2, 1) -> REFUSE
    st_bd = "1.2.840.bd.diff"
    c_bd1 = RecordingConnection(
        _make_mrd_volume(
            _volume(200), study_uid=st_bd, series_uid=f"{st_bd}.1", patient_id=None
        )
    )
    mod.process(
        c_bd1,
        {"parameters": {"scaninput": "auto", "sendoriginal": False}},
        _xml_hdr(patient_bdate=XmlDate(1980, 1, 2)),
    )
    assert c_bd1.closed and _errors(c_bd1) == ""

    c_bd2 = RecordingConnection(
        _make_mrd_volume(
            _volume(800),
            study_uid=st_bd,
            series_uid=f"{st_bd}.2",
            desc="ep2d_diff_3scan_trace_p2_ADC",
            dicom_image_type="DERIVED\\PRIMARY\\DIFFUSION\\ADC",
            patient_id=None,
        )
    )
    mod.process(
        c_bd2,
        {"parameters": {"scaninput": "auto", "sendoriginal": False}},
        _xml_hdr(patient_bdate=XmlDate(1980, 2, 1)),
    )
    assert c_bd2.closed and "Patient details differ across roles" in _errors(c_bd2)

    # 3. Same XmlDate(1980, 1, 2) vs DICOM '19800102' + trailing ^ in PatientName -> ACCEPT
    st_ok = "1.2.840.bd.same"
    c_ok1 = RecordingConnection(
        _make_mrd_volume(
            _volume(200),
            study_uid=st_ok,
            series_uid=f"{st_ok}.1",
            patient_id=None,
            extra_meta={"PatientName": "Doe^Jane^^^"},
        )
    )
    mod.process(
        c_ok1,
        {"parameters": {"scaninput": "auto", "sendoriginal": False}},
        _xml_hdr(patient_bdate=XmlDate(1980, 1, 2)),
    )
    c_ok2 = RecordingConnection(
        _make_mrd_volume(
            _volume(800),
            study_uid=st_ok,
            series_uid=f"{st_ok}.2",
            desc="ep2d_diff_3scan_trace_p2_ADC",
            dicom_image_type="DERIVED\\PRIMARY\\DIFFUSION\\ADC",
            patient_id=None,
            extra_meta={"PatientName": "doe^jane", "PatientBirthDate": "19800102"},
        )
    )
    mod.process(
        c_ok2, {"parameters": {"scaninput": "auto", "sendoriginal": False}}, None
    )
    assert c_ok2.closed and _errors(c_ok2) == "" and len(c_ok2.batches) == 3
    assert "warnings" not in qc_reports[-1]


def test_different_studies_and_mismatched_grid_and_missing_patient_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    pytest.importorskip("PIL")
    mod, _ = _setup_openads_env(tmp_path, monkeypatch)
    qc_reports = _capture_qc_reports(monkeypatch)

    # Different studies never mix
    c1 = RecordingConnection(
        _make_mrd_volume(
            _volume(200), study_uid="1.2.840.study.A", series_uid="1.2.840.study.A.1"
        )
    )
    mod.process(c1, {"parameters": {"scaninput": "auto"}}, None)
    assert len(c1.batches) == 1
    c2 = RecordingConnection(
        _make_mrd_volume(
            _volume(800),
            study_uid="1.2.840.study.B",
            series_uid="1.2.840.study.B.1",
            desc="ep2d_diff_3scan_trace_p2_ADC",
            dicom_image_type="DERIVED\\PRIMARY\\DIFFUSION\\ADC",
        )
    )
    mod.process(c2, {"parameters": {"scaninput": "auto"}}, None)
    assert c2.closed and _errors(c2) == "" and len(c2.batches) == 1  # waits in study B

    # Mismatched grid in same study -> refused, originals returned
    shifted = _oblique_affine().copy()
    shifted[:3, 3] += [5.0, 0.0, 0.0]
    c3 = RecordingConnection(
        _make_mrd_volume(
            _volume(800),
            affine=shifted,
            study_uid="1.2.840.study.A",
            series_uid="1.2.840.study.A.2",
            desc="ep2d_diff_3scan_trace_p2_ADC",
            dicom_image_type="DERIVED\\PRIMARY\\DIFFUSION\\ADC",
        )
    )
    mod.process(c3, {"parameters": {"scaninput": "auto", "sendoriginal": False}}, None)
    assert c3.closed and "not on the same voxel grid" in _errors(c3)
    assert len(c3.batches) == 1

    # Paired scans with NO patient IDs at all -> proceeds with visible warning
    st_anon = "1.2.840.anon.1"
    ca1 = RecordingConnection(
        _make_mrd_volume(
            _volume(200), study_uid=st_anon, series_uid=f"{st_anon}.1", patient_id=None
        )
    )
    mod.process(ca1, {"parameters": {"scaninput": "auto"}}, None)
    ca2 = RecordingConnection(
        _make_mrd_volume(
            _volume(800),
            study_uid=st_anon,
            series_uid=f"{st_anon}.2",
            desc="ep2d_diff_3scan_trace_p2_ADC",
            dicom_image_type="DERIVED\\PRIMARY\\DIFFUSION\\ADC",
            patient_id=None,
        )
    )
    mod.process(ca2, {"parameters": {"scaninput": "auto"}}, None)
    assert ca2.closed and _errors(ca2) == "" and len(ca2.batches) == 4
    assert any(
        "Patient identity could not be compared" in w
        for w in qc_reports[-1].get("warnings", [])
    )


# ---------------------------------------------------------------------------
# Comprehensive refusal cases (multi-valued, reversed, per-slice, unknown text)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "case_id,scaninput,field,vals,extra,substr",
    [
        (
            "unknown_text_auto",
            "auto",
            "SeriesDescription",
            ["scan_unknown"],
            {
                "ProtocolName": "head",
                "ImageType": "ORIGINAL\\PRIMARY\\M\\ND",
                "DiffusionBValue": "",
            },
            "Cannot determine",
        ),
        (
            "generic_diff_no_bval_auto",
            "auto",
            "SeriesDescription",
            ["ep2d_diff_3scan_trace_p2"],
            {
                "ProtocolName": "ep2d_diff_3scan_trace_p2",
                "ImageType": "ORIGINAL\\PRIMARY\\M\\ND",
                "DiffusionBValue": "",
            },
            "Cannot determine",
        ),
        (
            "non_diff_t1_mprage",
            "auto",
            "SeriesDescription",
            ["t1_mprage_sag_p2_iso"],
            {},
            "non-diffusion",
        ),
        (
            "non_diff_flair",
            "dwi",
            "SeriesDescription",
            ["t2_space_da-fl_sag"],
            {},
            "non-diffusion",
        ),
        (
            "non_diff_b0map",
            "b0",
            "SeriesDescription",
            ["gre_b0map_tra"],
            {"DiffusionBValue": "0"},
            "non-diffusion",
        ),
        (
            "derived_exp_alone",
            "auto",
            "ImageType",
            ["DERIVED\\PRIMARY\\DIFFUSION\\EXP"],
            {"SeriesDescription": "ep2d_diff_3scan_trace_p2_EXP"},
            "No usable DWI",
        ),
        (
            "conflict_dwi_and_adc_desc",
            "auto",
            "SeriesDescription",
            ["DWI_b1000", "ADC"],
            {},
            "Conflicting diffusion role",
        ),
        (
            "conflict_bval_0_vs_1000",
            "auto",
            "DiffusionBValue",
            ["0", "1000"],
            {},
            "Conflicting b-values",
        ),
        (
            "conflict_desc_b1000_bval_0",
            "auto",
            "SeriesDescription",
            ["DWI_b1000"],
            {"DiffusionBValue": "0", "ImageType": "ORIGINAL\\PRIMARY\\M\\ND"},
            "contradicts",
        ),
        (
            "conflict_desc_b0_bval_1000",
            "auto",
            "SeriesDescription",
            ["DWI_b0"],
            {"DiffusionBValue": "1000", "ImageType": "ORIGINAL\\PRIMARY\\M\\ND"},
            "contradicts",
        ),
        (
            "conflict_imagetype_adc_vs_tracew",
            "auto",
            "ImageType",
            ["DERIVED\\PRIMARY\\DIFFUSION\\ADC", "DERIVED\\PRIMARY\\DIFFUSION\\TRACEW"],
            {},
            "Conflicting ImageType",
        ),
        (
            "intermediate_bval_200",
            "auto",
            "DiffusionBValue",
            ["200"],
            {
                "SeriesDescription": "ep2d_diff_3scan_trace_p2",
                "ImageType": "ORIGINAL\\PRIMARY\\M\\ND",
            },
            "intermediate b-value",
        ),
        (
            "explicit_dwi_given_adc",
            "dwi",
            "SeriesDescription",
            ["ep2d_diff_3scan_trace_p2_ADC"],
            {"ImageType": "DERIVED\\PRIMARY\\DIFFUSION\\ADC"},
            "indicates ADC",
        ),
        (
            "explicit_b0_given_high_b",
            "b0",
            "DiffusionBValue",
            ["1000"],
            {"SeriesDescription": "ep2d_diff_3scan_trace_p2_TRACEW"},
            "indicates high-b DWI",
        ),
        (
            "malformed_study_uid_empty_first",
            "auto",
            "StudyInstanceUID",
            ["", "1.2.3.4"],
            {},
            "Malformed StudyInstanceUID",
        ),
        (
            "malformed_study_uid_empty_last",
            "auto",
            "StudyInstanceUID",
            ["1.2.3.4", ""],
            {},
            "Malformed StudyInstanceUID",
        ),
        (
            "two_study_uids",
            "auto",
            "StudyInstanceUID",
            ["1.2.3.4", "1.2.3.5"],
            {},
            "StudyInstanceUID differs",
        ),
        (
            "two_series_uids",
            "auto",
            "SeriesInstanceUID",
            ["1.2.3.4.1", "1.2.3.4.2"],
            {},
            "SeriesInstanceUID differs",
        ),
        (
            "two_patient_ids",
            "auto",
            "PatientID",
            ["PAT-A", "PAT-B"],
            {},
            "Patient details differ",
        ),
        (
            "nonzero_rescale_intercept",
            "auto",
            "RescaleIntercept",
            ["-1024"],
            {},
            "RescaleIntercept",
        ),
    ],
)
def test_refusal_cases_order_and_slice_positions_return_originals(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case_id: str,
    scaninput: str,
    field: str,
    vals: list[str],
    extra: dict[str, Any],
    substr: str,
):
    mod, _ = _setup_openads_env(tmp_path, monkeypatch)
    variants = [vals]
    if len(vals) > 1:
        variants.append(list(reversed(vals)))
    for variant in variants:
        val_to_set: Any = variant[0] if len(variant) == 1 else variant
        for slice_idx in (0, 2, 3):
            imgs = _make_mrd_volume(_volume(200), extra_meta=extra)
            if extra.get("DiffusionBValue") == "":
                for im in imgs:
                    m = FakeMeta.deserialize(im.attribute_string)
                    m.pop("DiffusionBValue", None)
                    im.attribute_string = m.serialize()
            if (
                field
                in (
                    "SeriesDescription",
                    "ImageType",
                    "DiffusionBValue",
                    "RescaleIntercept",
                )
                and len(vals) == 1
            ):
                # Apply single-valued case across all slices for clean series-level test,
                # or test slice override when multi-valued.
                _with_slice_overrides(
                    imgs, {i: {field: val_to_set} for i in range(len(imgs))}
                )
            else:
                _with_slice_overrides(imgs, {slice_idx: {field: val_to_set}})
            conn = RecordingConnection(imgs)
            mod.process(
                conn,
                {"parameters": {"scaninput": scaninput, "sendoriginal": False}},
                None,
            )
            err = _errors(conn)
            assert conn.closed and err, f"{case_id} (slice={slice_idx}) was not refused"
            assert substr.lower() in err.lower(), f"{case_id}: {err!r}"
            assert sum(len(b) for b in conn.batches) == len(imgs)


def test_refuse_multi_volume_without_bvals_and_single_directional_and_no_study_uid(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    mod, _ = _setup_openads_env(tmp_path, monkeypatch)

    # 1. Multi-volume series with NO b-values -> refused
    imgs_no_b = [
        *_make_mrd_volume(
            _volume(500),
            repetition=0,
            bvalue=None,
            desc="ep2d_diff_3scan_trace_p2",
            dicom_image_type="ORIGINAL\\PRIMARY\\M\\ND",
        ),
        *_make_mrd_volume(
            _volume(200),
            repetition=1,
            bvalue=None,
            desc="ep2d_diff_3scan_trace_p2",
            dicom_image_type="ORIGINAL\\PRIMARY\\M\\ND",
        ),
    ]
    c1 = RecordingConnection(imgs_no_b)
    mod.process(c1, {"parameters": {"scaninput": "auto", "sendoriginal": False}}, None)
    assert c1.closed and "no b-value metadata" in _errors(c1).lower()
    assert sum(len(b) for b in c1.batches) == len(imgs_no_b)

    # 2. Single directional volume (non-zero gradient direction, not TRACEW) -> refused
    imgs_1dir = _make_mrd_volume(
        _volume(200),
        desc="ep2d_diff_mddw",
        dicom_image_type="ORIGINAL\\PRIMARY\\M\\ND",
        bvalue=1000.0,
        extra_meta={"DiffusionGradientDirection": ["1", "0", "0"]},
    )
    c2 = RecordingConnection(imgs_1dir)
    mod.process(c2, {"parameters": {"scaninput": "auto", "sendoriginal": False}}, None)
    assert c2.closed and "single directional diffusion volume" in _errors(c2).lower()
    assert sum(len(b) for b in c2.batches) == len(imgs_1dir)

    # 3. Single-role scan without StudyInstanceUID -> refused
    imgs_no_study = _make_mrd_volume(_volume(200), study_uid="")
    c3 = RecordingConnection(imgs_no_study)
    mod.process(c3, {"parameters": {"scaninput": "auto", "sendoriginal": False}}, None)
    assert c3.closed and "no StudyInstanceUID" in _errors(c3)
    assert sum(len(b) for b in c3.batches) == len(imgs_no_study)

    # 4. Duplicate role in one transaction (two DWI series) -> refused
    imgs_dup = [
        *_make_mrd_volume(_volume(200), series_index=2, series_uid="1.2.840.dup.2"),
        *_make_mrd_volume(_volume(210), series_index=3, series_uid="1.2.840.dup.3"),
    ]
    c4 = RecordingConnection(imgs_dup)
    mod.process(c4, {"parameters": {"scaninput": "auto", "sendoriginal": False}}, None)
    assert c4.closed and "multiple series matching role 'dwi'" in _errors(c4)
    assert sum(len(b) for b in c4.batches) == len(imgs_dup)


def test_explicit_scaninput_unknown_text_warns_never_silent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    pytest.importorskip("PIL")
    mod, _ = _setup_openads_env(tmp_path, monkeypatch)
    qc_reports = _capture_qc_reports(monkeypatch)
    st = "1.2.840.warn.1"

    dwi_imgs = _make_mrd_volume(
        _volume(200),
        study_uid=st,
        series_uid=f"{st}.1",
        desc="custom_scan_1",
        protocol="brain_exam",
        dicom_image_type="ORIGINAL\\PRIMARY\\M\\ND",
        bvalue=None,
    )
    c1 = RecordingConnection(dwi_imgs)
    mod.process(c1, {"parameters": {"scaninput": "dwi"}}, None)
    assert c1.closed and _errors(c1) == ""

    adc_imgs = _make_mrd_volume(
        _volume(800),
        study_uid=st,
        series_uid=f"{st}.2",
        desc="custom_scan_2",
        protocol="brain_exam",
        dicom_image_type="ORIGINAL\\PRIMARY\\M\\ND",
        bvalue=None,
    )
    c2 = RecordingConnection(adc_imgs)
    mod.process(c2, {"parameters": {"scaninput": "adc"}}, None)
    assert c2.closed and _errors(c2) == ""
    warnings = qc_reports[-1].get("warnings", [])
    assert len(warnings) == 2
    assert any("role dwi" in w for w in warnings)
    assert any("role adc" in w for w in warnings)


def test_per_image_empty_xml_preserved_alongside_literal_none(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Empty XML <value /> stays empty while literal 'None' on another slice stays 'None'."""
    pytest.importorskip("PIL")
    ismrmrd = pytest.importorskip("ismrmrd")

    mod, _ = _setup_openads_env(tmp_path, monkeypatch)
    monkeypatch.setattr(webapp, "ismrmrd", ismrmrd)

    vol_b0 = np.full((6, 6, 5), 500, dtype=np.uint16)
    vol_dwi = np.full((6, 6, 5), 200, dtype=np.uint16)
    imgs = []
    for rep, (vol, bval) in enumerate([(vol_b0, "0"), (vol_dwi, "1000")]):
        for s in range(5):
            arr = vol[:, :, s].T.reshape(1, 1, 6, 6)
            im = ismrmrd.Image.from_array(arr, transpose=False)
            head = im.getHead()
            head.field_of_view[:] = (6.0, 6.0, 1.0)
            head.position[:] = (0.0, 0.0, float(s))
            head.read_dir[:] = (1.0, 0.0, 0.0)
            head.phase_dir[:] = (0.0, 1.0, 0.0)
            head.slice_dir[:] = (0.0, 0.0, 1.0)
            head.image_type = ismrmrd.IMTYPE_MAGNITUDE
            head.image_series_index = 2
            head.repetition = rep
            head.image_index = rep * 5 + s + 1
            head.slice = s
            im.setHead(head)
            m = ismrmrd.Meta()
            m["StudyInstanceUID"] = "1.2.840.xml.1"
            m["SeriesInstanceUID"] = "1.2.840.xml.1.2"
            m["SeriesDescription"] = "ep2d_diff_3scan_trace_p2_TRACEW"
            m["ImageType"] = "DERIVED\\PRIMARY\\DIFFUSION\\TRACEW"
            m["DiffusionBValue"] = bval
            if s < 4:
                m["PatientName"] = ""
                m["ProtocolName"] = ""
                m["ListMeta"] = ["A", ""]
            else:
                m["PatientName"] = "None"
                m["ProtocolName"] = "None"
                m["ListMeta"] = ["A", "None"]
            im.attribute_string = m.serialize()
            imgs.append(im)

    conn = RecordingConnection(imgs)
    mod.process(conn, {"parameters": {"scaninput": "auto", "sendoriginal": True}}, None)
    assert conn.closed and _errors(conn) == "" and len(conn.batches) == 4
    orig = conn.batches[0]
    assert len(orig) == 10
    for im in orig:
        attr = im.attribute_string
        assert mod.EVIDENCE_META_KEY not in attr
        if int(im.getHead().slice) < 4:
            assert "<name>PatientName</name><value>None</value>" not in attr
            assert "<name>ProtocolName</name><value>None</value>" not in attr
            assert (
                "<name>ListMeta</name><value>A</value><value>None</value>" not in attr
            )
        else:
            assert "<name>PatientName</name><value>None</value>" in attr
            assert "<name>ProtocolName</name><value>None</value>" in attr
            assert "<name>ListMeta</name><value>A</value><value>None</value>" in attr


def test_cli_failure_returns_originals_and_no_derived(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    failing_cli = "import sys; sys.stderr.write('boom\\n'); sys.exit(2)\n"
    mod, _ = _setup_openads_env(tmp_path, monkeypatch, cli_script=failing_cli)
    imgs = [
        *_make_mrd_volume(_volume(500), repetition=0, bvalue=0.0),
        *_make_mrd_volume(_volume(200), repetition=1, bvalue=1000.0),
    ]
    conn = RecordingConnection(imgs)
    mod.process(
        conn, {"parameters": {"scaninput": "auto", "sendoriginal": False}}, None
    )
    assert conn.closed and "boom" in _errors(conn)
    assert len(conn.batches) == 1 and len(conn.batches[0]) == len(imgs)
