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
import yaml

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


def _load_openads_adapter():
    sys.modules["openrecon_webapp"] = webapp
    spec = importlib.util.spec_from_file_location(
        "openadswebapp", RECIPE_DIR / "openadswebapp.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["openadswebapp"] = module
    spec.loader.exec_module(module)
    return module


def _encode_minihead(*, bvalue: float | None = None, image_type: str = "") -> str:
    parts = ["<XProtocol> {"]
    if bvalue is not None:
        val = "" if bvalue == 0 else f" {bvalue:g} "
        parts.append(f'  <ParamLong."B_value"> {{ {val} }}')
    if image_type:
        parts.append(f'  <ParamString."ImageType"> {{ "{image_type}" }}')
    parts.append("}")
    return base64.b64encode("\n".join(parts).encode("utf-8")).decode("ascii")


def _fake_openads_cli_body(*, empty_stroke: bool = False, fail_exit: int = 0) -> str:
    return f"""
import json, sys
from pathlib import Path
import nibabel as nib
import numpy as np

args = sys.argv[1:]
if args and args[0] == "self-check":
    print(json.dumps({{"app": "openads", "assetsTotal": 83, "assetsPresent": 83}}))
    raise SystemExit(0)

if {fail_exit}:
    sys.stderr.write("simulated openads CLI failure\\n")
    raise SystemExit({fail_exit})

dwi_path = Path(args[0])
out_dir = Path(args[1])
out_dir.mkdir(parents=True, exist_ok=True)
opts = {{}}
i = 2
while i < len(args):
    tok = args[i]
    if tok in ("--b0", "--adc", "--threshold", "--threads", "--report"):
        opts[tok] = args[i + 1]
        i += 2
    else:
        opts[tok] = True
        i += 1

dwi_img = nib.load(str(dwi_path))
dwi_data = np.asarray(dwi_img.dataobj, dtype=np.float32)
adc_path = Path(opts["--adc"]) if "--adc" in opts else None
adc_data = np.asarray(nib.load(str(adc_path)).dataobj, dtype=np.float32) if adc_path else None

brain = (dwi_data > 0).astype(np.uint8)
if not np.any(brain):
    brain[1:3, 1:3, 1:3] = 1
stroke = np.zeros_like(brain, dtype=np.uint8)
if not {empty_stroke}:
    stroke[1:3, 1:3, 1:2] = 1

stroke_path = out_dir / "dwi_stroke-mask.nii.gz"
brain_path = out_dir / "dwi_DWIbrain-mask.nii.gz"
qc_path = out_dir / "qc-report.json"
nib.save(nib.Nifti1Image(stroke, dwi_img.affine), str(stroke_path))
nib.save(nib.Nifti1Image(brain, dwi_img.affine), str(brain_path))

summary = {{
    "space": "MNI152 affine",
    "lesion_mni_ml": 0.0 if {empty_stroke} else 12.5,
    "lesion_native_ml": 0.0 if {empty_stroke} else 8.2,
    "icv_ml": 1520.0,
    "affected_vascular": [] if {empty_stroke} else ["LMCA"],
    "affected_aspects": [] if {empty_stroke} else ["L_Insula", "L_M2"],
    "shap_atlases": 0,
    "elapsed_seconds": 1.25,
}}
qc_path.write_text(json.dumps(summary), encoding="utf-8")

record_path = out_dir.parent.parent / "last_cli_invocation.json"
record = {{
    "argv": args,
    "dwi_shape": list(dwi_data.shape),
    "dwi_mean": float(np.mean(dwi_data)),
    "dwi_values": dwi_data.tolist(),
    "has_b0": "--b0" in opts,
    "has_adc": "--adc" in opts,
    "adc_values": adc_data.tolist() if adc_data is not None else None,
}}
record_path.write_text(json.dumps(record), encoding="utf-8")

report = {{
    "schemaVersion": 1,
    "app": "openads",
    "operation": "analyze",
    "summary": summary,
    "artifacts": [
        {{"role": "stroke_native", "path": str(stroke_path), "mediaType": "application/gzip"}},
        {{"role": "brain_mask", "path": str(brain_path), "mediaType": "application/gzip"}},
        {{"role": "qc-report", "path": str(qc_path), "mediaType": "application/json"}},
    ],
}}
Path(opts["--report"]).write_text(json.dumps(report), encoding="utf-8")
"""


def _make_volume_images(
    data: np.ndarray,
    *,
    affine: np.ndarray | None = None,
    series_index: int = 1,
    repetition: int = 0,
    image_type_int: int = 1,
    meta: dict[str, Any] | None = None,
    series_uid: str = "1.2.826.0.1.3680043.9.7404.100",
    study_uid: str = "1.2.826.0.1.3680043.9.7404.1",
    frame_uid: str = "1.2.826.0.1.3680043.9.7404.50",
    patient_id: str = "PAT001",
    patient_name: str = "Test^Patient",
    birth_date: Any = "19700101",
    description: str = "ep2d_diff_3scan_trace_p2",
    protocol: str = "ep2d_diff_3scan_trace_p2",
    image_type_str: str = r"ORIGINAL\PRIMARY\M\ND",
) -> list[StoredImage]:
    if affine is None:
        affine = _oblique_affine()
    raw_images = _slice_volume_to_mrd(data, affine, series_index=series_index)
    out: list[StoredImage] = []
    for idx, img in enumerate(raw_images):
        head = img.getHead()
        head.repetition = repetition
        head.image_type = image_type_int
        head.image_index = repetition * len(raw_images) + idx
        base_meta: dict[str, Any] = {
            "SeriesInstanceUID": series_uid,
            "StudyInstanceUID": study_uid,
            "FrameOfReferenceUID": frame_uid,
            "PatientID": patient_id,
            "PatientName": patient_name,
            "PatientBirthDate": birth_date,
            "SeriesDescription": description,
            "ProtocolName": protocol,
            "ImageType": image_type_str,
        }
        if meta:
            base_meta.update(meta)
        stored = StoredImage(img.data.copy(), head)
        stored.attribute_string = FakeMeta(base_meta).serialize()
        out.append(stored)
    return out


class _XmlDateTuple(tuple):
    """Mimic xsdata.models.datatype.XmlDate (tuple subclass with ISO __str__)."""

    def __str__(self) -> str:
        return f"{self[0]:04d}-{self[1]:02d}-{self[2]:02d}"


def _make_metadata(
    *,
    patient_id: str | None = "PAT001",
    patient_name: str | None = "Test^Patient",
    birth_date: Any = None,
    study_uid: str | None = "1.2.826.0.1.3680043.9.7404.1",
    frame_uid: str | None = "1.2.826.0.1.3680043.9.7404.50",
    xml_text: str | None = None,
) -> Any:
    if xml_text is not None:
        return SimpleNamespace(
            subjectInformation=SimpleNamespace(
                patientID=patient_id,
                patientName=patient_name,
                patientBirthDate=birth_date,
            ),
            studyInformation=SimpleNamespace(studyInstanceUID=study_uid),
            measurementInformation=SimpleNamespace(frameOfReferenceUID=frame_uid),
            toXML=lambda: xml_text,
        )
    return SimpleNamespace(
        subjectInformation=SimpleNamespace(
            patientID=patient_id,
            patientName=patient_name,
            patientBirthDate=birth_date,
        ),
        studyInformation=SimpleNamespace(studyInstanceUID=study_uid),
        measurementInformation=SimpleNamespace(frameOfReferenceUID=frame_uid),
    )


def _setup_runtime(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *,
    empty_stroke: bool = False,
    fail_exit: int = 0,
):
    _patch_validate_for_tmp(monkeypatch)
    monkeypatch.setitem(sys.modules, "openrecon_webapp", webapp)
    adapter = _load_openads_adapter()
    descriptor = _openads_contract_descriptor()
    install_dir = tmp_path / "openads_bin"
    _exe, digest = _install_fake_cli(
        install_dir,
        descriptor,
        _fake_openads_cli_body(empty_stroke=empty_stroke, fail_exit=fail_exit),
    )
    profile = json.loads((RECIPE_DIR / "openrecon_profile.json").read_text("utf-8"))
    profile["install_dir"] = str(install_dir)
    profile["runtime"]["workspace_root"] = str(tmp_path / "ws")
    profile_path = tmp_path / "openrecon_profile.json"
    profile_path.write_text(json.dumps(profile, indent=2), encoding="utf-8")
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", digest)
    monkeypatch.setattr(webapp, "ismrmrd", MRD)
    monkeypatch.setattr(adapter, "PROFILE_PATH", profile_path)
    return adapter, tmp_path / "ws"


def _errors(conn: RecordingConnection) -> str:
    return "\n".join(
        msg for level, msg in conn.logs if level == webapp.constants.MRD_LOGGING_ERROR
    )


def _run_adapter(
    adapter: Any,
    images: list[Any],
    *,
    metadata: Any = None,
    config: dict[str, Any] | None = None,
    monkeypatch: pytest.MonkeyPatch | None = None,
) -> tuple[RecordingConnection, list[dict[str, Any]]]:
    captured_reports: list[dict[str, Any]] = []
    orig_build_qc = webapp.grid_qc.build_qc_series

    def spy_build_qc(engine, payload, prepared, **kwargs):
        captured_reports.append(json.loads(json.dumps(payload)))
        return orig_build_qc(engine, payload, prepared, **kwargs)

    if monkeypatch is not None:
        monkeypatch.setattr(webapp.grid_qc, "build_qc_series", spy_build_qc)
    conn = RecordingConnection(images)
    cfg = {"parameters": dict(config or {})}
    adapter.process(
        conn,
        cfg,
        metadata if metadata is not None else _make_metadata(),
    )
    return conn, captured_reports


# ---------------------------------------------------------------------------
# S1-S3: Recipe contract, profile, label, and adapter scope
# ---------------------------------------------------------------------------


def test_openads_profile_and_label_contract():
    profile = json.loads((RECIPE_DIR / "openrecon_profile.json").read_text("utf-8"))
    label = json.loads((RECIPE_DIR / "OpenReconLabel.json").read_text("utf-8"))
    descriptor = _openads_contract_descriptor()

    webapp.validate_profile(profile, descriptor)
    assert profile["input"]["stream"] == "multi-role"
    assert profile["input"]["required_roles"] == ["dwi", "adc"]
    assert "optional_roles" not in profile["input"]
    assert "store" not in profile["input"]
    assert len(profile["input"]["scans"]) == 1
    assert profile["options"]["runSyn"] == {"fixed": False}
    assert profile["options"]["runShap"] == {"fixed": False}

    param_ids = {p["id"] for p in label["parameters"]}
    assert param_ids == {"config", "sendoriginal", "threshold"}
    assert "scaninput" not in param_ids
    assert "runsyn" not in param_ids

    rendered = render_openrecon_label(profile)
    assert label == rendered
    validate_rendered_label(label)
    recipe = yaml.safe_load((RECIPE_DIR / "build.yaml").read_text("utf-8"))
    check_recipe_webapp_contract(RECIPE_DIR, "openads-webapp", recipe)

    safety = label["general"]["regulatory_information"]["safety_advices"]
    assert "Research use only, not for diagnosis" in safety
    assert "JHU Non-Profit Research Software License Agreement" in safety


def test_adapter_is_small_and_has_no_store_or_name_inference():
    source = (RECIPE_DIR / "openadswebapp.py").read_text("utf-8")
    assert len(source.splitlines()) <= 500
    assert "_StudyStore" not in source
    assert "scaninput" not in source


# ---------------------------------------------------------------------------
# F1: Real b-values must be used for ADC across b=0/800, 0/1000, 50/1000, 0/2000
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("b_low", "b_high"),
    [(0.0, 800.0), (0.0, 1000.0), (50.0, 1000.0), (0.0, 2000.0)],
)
def test_f1_real_bvalues_compute_exact_adc_in_mm2_per_s(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    b_low: float,
    b_high: float,
):
    adapter, ws = _setup_runtime(monkeypatch, tmp_path)
    s0 = np.full((6, 6, 4), 1000.0, dtype=np.float64)
    true_adc = np.full((6, 6, 4), 0.0008, dtype=np.float64)
    true_adc[1:3, 1:3, 1:2] = 0.0004  # ischemic core
    true_adc[4:6, 4:6, :] = 0.0025  # CSF
    s_low = (s0 * np.exp(-b_low * true_adc)).astype(np.float32)
    s_high = (s0 * np.exp(-b_high * true_adc)).astype(np.float32)

    images = [
        *_make_volume_images(
            s_low,
            repetition=0,
            image_type_str=r"ORIGINAL\PRIMARY\M\ND",
            meta={"DiffusionBValue": f"{b_low:g}"},
        ),
        *_make_volume_images(
            s_high,
            repetition=1,
            image_type_str=r"DERIVED\PRIMARY\M\TRACEW",
            meta={
                "DiffusionBValue": f"{b_high:g}",
                "DiffusionDirectionality": "ISOTROPIC",
            },
        ),
    ]
    conn, reports = _run_adapter(adapter, images, monkeypatch=monkeypatch)
    assert _errors(conn) == ""
    inv = json.loads((ws / "last_cli_invocation.json").read_text("utf-8"))
    assert inv["has_adc"] is True
    assert inv["has_b0"] is False
    adc_sent = np.asarray(inv["adc_values"], dtype=np.float64)
    np.testing.assert_allclose(adc_sent, true_adc, rtol=1e-4, atol=1e-6)
    assert len(reports) == 1
    assert f"{b_low:g}" in json.dumps(reports[0])
    assert f"{b_high:g}" in json.dumps(reports[0])


def test_s1_multiple_high_b_shells_selects_nearest_1000_and_reports_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    adapter, ws = _setup_runtime(monkeypatch, tmp_path)
    s0 = np.full((6, 6, 4), 1000.0, dtype=np.float64)
    true_adc = np.full((6, 6, 4), 0.0008, dtype=np.float64)
    shells = [0.0, 500.0, 800.0, 2000.0]
    images: list[StoredImage] = []
    for rep, bval in enumerate(shells):
        vol = (s0 * np.exp(-bval * true_adc)).astype(np.float32)
        images.extend(
            _make_volume_images(
                vol,
                repetition=rep,
                image_type_str=(
                    r"ORIGINAL\PRIMARY\M\ND"
                    if bval == 0
                    else r"DERIVED\PRIMARY\M\TRACEW"
                ),
                meta={
                    "DiffusionBValue": f"{bval:g}",
                    **({"DiffusionDirectionality": "ISOTROPIC"} if bval > 0 else {}),
                },
            )
        )
    conn, reports = _run_adapter(adapter, images, monkeypatch=monkeypatch)
    assert _errors(conn) == ""
    inv = json.loads((ws / "last_cli_invocation.json").read_text("utf-8"))
    # Nearest to 1000 among {500, 800, 2000} is 800.
    adc_sent = np.asarray(inv["adc_values"], dtype=np.float64)
    np.testing.assert_allclose(adc_sent, true_adc, rtol=1e-4, atol=1e-6)
    dwi_sent = np.asarray(inv["dwi_values"], dtype=np.float64)
    np.testing.assert_allclose(
        dwi_sent, s0 * np.exp(-800.0 * true_adc), rtol=1e-4, atol=1e-3
    )
    report_blob = json.dumps(reports[0])
    assert "800" in report_blob
    assert "500" in report_blob and "2000" in report_blob


# ---------------------------------------------------------------------------
# F2: RescaleSlope / RescaleIntercept handling
# ---------------------------------------------------------------------------


def test_f2_different_rescale_slope_and_intercept_applied_before_adc(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    adapter, ws = _setup_runtime(monkeypatch, tmp_path)
    true_adc = np.full((6, 6, 4), 0.0009, dtype=np.float64)
    phys_low = np.full((6, 6, 4), 1000.0, dtype=np.float64)
    phys_high = phys_low * np.exp(-1000.0 * true_adc)

    # Low-b stored with slope=2.0, intercept=0.0; high-b stored with slope=0.5, intercept=-100.0.
    stored_low = (phys_low / 2.0).astype(np.float32)
    stored_high = ((phys_high + 100.0) / 0.5).astype(np.float32)

    images = [
        *_make_volume_images(
            stored_low,
            repetition=0,
            meta={
                "DiffusionBValue": "0",
                "RescaleSlope": "2.0",
                "RescaleIntercept": "0.0",
                "RescaleType": "US",
            },
        ),
        *_make_volume_images(
            stored_high,
            repetition=1,
            image_type_str=r"DERIVED\PRIMARY\M\TRACEW",
            meta={
                "DiffusionBValue": "1000",
                "DiffusionDirectionality": "ISOTROPIC",
                "RescaleSlope": "0.5",
                "RescaleIntercept": "-100.0",
                "RescaleType": "US",
            },
        ),
    ]
    conn, _ = _run_adapter(adapter, images, monkeypatch=monkeypatch)
    assert _errors(conn) == ""
    inv = json.loads((ws / "last_cli_invocation.json").read_text("utf-8"))
    adc_sent = np.asarray(inv["adc_values"], dtype=np.float64)
    np.testing.assert_allclose(adc_sent, true_adc, rtol=1e-4, atol=1e-6)
    dwi_sent = np.asarray(inv["dwi_values"], dtype=np.float64)
    np.testing.assert_allclose(dwi_sent, phys_high, rtol=1e-4, atol=1e-3)


@pytest.mark.parametrize(
    "bad_high_meta",
    [
        {"RescaleSlope": "0.0"},
        {"RescaleSlope": "-2.0"},
        {"RescaleSlope": "2.0", "RescaleType": "mm2/s"},
    ],
)
def test_f2_unclear_or_invalid_rescale_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, bad_high_meta: dict[str, str]
):
    adapter, _ = _setup_runtime(monkeypatch, tmp_path)
    vol = np.full((6, 6, 4), 500.0, dtype=np.float32)
    images = [
        *_make_volume_images(
            vol,
            repetition=0,
            meta={"DiffusionBValue": "0", "RescaleSlope": "1.0", "RescaleType": "US"},
        ),
        *_make_volume_images(
            vol * 0.5,
            repetition=1,
            image_type_str=r"DERIVED\PRIMARY\M\TRACEW",
            meta={"DiffusionBValue": "1000", **bad_high_meta},
        ),
    ]
    conn, _ = _run_adapter(adapter, images, monkeypatch=monkeypatch)
    assert _errors(conn) != ""
    assert sum(len(b) for b in conn.batches) == len(images)


# ---------------------------------------------------------------------------
# F3: Trace vs >= 3 distinct non-collinear directions & derived map exclusion
# ---------------------------------------------------------------------------


def test_f3_three_distinct_directions_average_repeats_before_geometric_mean(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    adapter, ws = _setup_runtime(monkeypatch, tmp_path)
    low = np.full((6, 6, 4), 1000.0, dtype=np.float32)
    # Direction X repeated twice (+x and -x, different values to prove averaging first).
    gx1 = np.full((6, 6, 4), 300.0, dtype=np.float32)
    gx2 = np.full((6, 6, 4), 500.0, dtype=np.float32)
    gy = np.full((6, 6, 4), 400.0, dtype=np.float32)
    gz = np.full((6, 6, 4), 800.0, dtype=np.float32)

    images = [
        *_make_volume_images(low, repetition=0, meta={"DiffusionBValue": "0"}),
        *_make_volume_images(
            gx1,
            repetition=1,
            meta={
                "DiffusionBValue": "1000",
                "DiffusionGradientDirection": ["1", "0", "0"],
            },
        ),
        *_make_volume_images(
            gx2,
            repetition=2,
            meta={
                "DiffusionBValue": "1000",
                "DiffusionGradientDirection": ["-1", "0", "0"],
            },
        ),
        *_make_volume_images(
            gy,
            repetition=3,
            meta={
                "DiffusionBValue": "1000",
                "DiffusionGradientDirection": ["0", "1", "0"],
            },
        ),
        *_make_volume_images(
            gz,
            repetition=4,
            meta={
                "DiffusionBValue": "1000",
                "DiffusionGradientDirection": ["0", "0", "1"],
            },
        ),
    ]
    conn, _ = _run_adapter(adapter, images, monkeypatch=monkeypatch)
    assert _errors(conn) == ""
    inv = json.loads((ws / "last_cli_invocation.json").read_text("utf-8"))
    # Mean of X repeats = 400; geometric mean of (400, 400, 800) = (400*400*800)^(1/3).
    expected_dwi = (400.0 * 400.0 * 800.0) ** (1.0 / 3.0)
    expected_adc = np.log(1000.0 / expected_dwi) / 1000.0
    np.testing.assert_allclose(inv["dwi_mean"], expected_dwi, rtol=1e-4)
    np.testing.assert_allclose(
        np.mean(inv["adc_values"]), expected_adc, rtol=1e-4, atol=1e-6
    )


@pytest.mark.parametrize(
    "directions",
    [
        # One direction repeated 3 times (including antipodal -g)
        [["1", "0", "0"], ["1", "0", "0"], ["-1", "0", "0"]],
        # Only two distinct orthogonal directions
        [["1", "0", "0"], ["0", "1", "0"]],
        # Three distinct but coplanar directions (zero z-component)
        [["1", "0", "0"], ["0", "1", "0"], ["0.7071068", "0.7071068", "0"]],
    ],
)
def test_f3_insufficient_or_collinear_or_coplanar_directions_refused(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    directions: list[list[str]],
):
    adapter, _ = _setup_runtime(monkeypatch, tmp_path)
    low = np.full((6, 6, 4), 1000.0, dtype=np.float32)
    high = np.full((6, 6, 4), 400.0, dtype=np.float32)
    images = [*_make_volume_images(low, repetition=0, meta={"DiffusionBValue": "0"})]
    for rep, vec in enumerate(directions, start=1):
        images.extend(
            _make_volume_images(
                high,
                repetition=rep,
                meta={
                    "DiffusionBValue": "1000",
                    "DiffusionGradientDirection": vec,
                },
            )
        )
    conn, _ = _run_adapter(adapter, images, monkeypatch=monkeypatch)
    assert _errors(conn) != ""
    assert sum(len(b) for b in conn.batches) == len(images)


def test_f3_high_b_without_trace_or_gradients_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    adapter, _ = _setup_runtime(monkeypatch, tmp_path)
    vol = np.full((6, 6, 4), 800.0, dtype=np.float32)
    images = [
        *_make_volume_images(vol, repetition=0, meta={"DiffusionBValue": "0"}),
        *_make_volume_images(vol * 0.5, repetition=1, meta={"DiffusionBValue": "1000"}),
    ]
    conn, _ = _run_adapter(adapter, images, monkeypatch=monkeypatch)
    assert _errors(conn) != ""
    assert sum(len(b) for b in conn.batches) == len(images)


@pytest.mark.parametrize("token", ["ADC", "FA", "EXP", "eADC", "COLFA", "TENSOR"])
@pytest.mark.parametrize(
    "field", ["ImageType", "ImageComments", "SeriesDescription", "ProtocolName"]
)
def test_f3_derived_maps_never_count_as_dwi_even_with_generic_image_type(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, token: str, field: str
):
    adapter, _ = _setup_runtime(monkeypatch, tmp_path)
    vol = np.full((6, 6, 4), 800.0, dtype=np.float32)
    meta_extra = {
        field: rf"ORIGINAL\PRIMARY\M\{token}"
        if field == "ImageType"
        else f"ep2d_diff_{token}"
    }
    images = [
        *_make_volume_images(
            vol,
            repetition=0,
            image_type_str=r"ORIGINAL\PRIMARY\M\ND",
            meta={"DiffusionBValue": "0", **meta_extra},
        ),
        *_make_volume_images(
            vol * 0.5,
            repetition=1,
            image_type_str=r"ORIGINAL\PRIMARY\M\ND",
            meta={
                "DiffusionBValue": "1000",
                "DiffusionDirectionality": "ISOTROPIC",
                **meta_extra,
            },
        ),
    ]
    conn, _ = _run_adapter(adapter, images, monkeypatch=monkeypatch)
    assert _errors(conn) != ""
    assert sum(len(b) for b in conn.batches) == len(images)


def test_s2_inline_derived_and_phase_are_skipped_and_returned_as_originals(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    adapter, ws = _setup_runtime(monkeypatch, tmp_path)
    low = np.full((6, 6, 4), 1000.0, dtype=np.float32)
    high = np.full((6, 6, 4), 450.0, dtype=np.float32)
    adc_inline = np.full((6, 6, 4), 900.0, dtype=np.float32)
    phase_inline = np.full((6, 6, 4), 2048.0, dtype=np.float32)

    dwi_imgs = [
        *_make_volume_images(
            low, series_index=1, repetition=0, meta={"DiffusionBValue": "0"}
        ),
        *_make_volume_images(
            high,
            series_index=1,
            repetition=1,
            image_type_str=r"DERIVED\PRIMARY\M\TRACEW",
            meta={
                "DiffusionBValue": "1000",
                "DiffusionDirectionality": "ISOTROPIC",
            },
        ),
    ]
    adc_imgs = _make_volume_images(
        adc_inline,
        series_index=2,
        series_uid="1.2.826.0.1.3680043.9.7404.200",
        description="ep2d_diff_3scan_trace_p2_ADC",
        image_type_str=r"DERIVED\PRIMARY\M\ADC",
    )
    phase_imgs = _make_volume_images(
        phase_inline,
        series_index=3,
        series_uid="1.2.826.0.1.3680043.9.7404.300",
        image_type_int=2,
        description="ep2d_diff_3scan_trace_p2_phase",
        image_type_str=r"ORIGINAL\PRIMARY\P\ND",
        meta={"ComplexImageComponent": "PHASE"},
    )
    all_imgs = [*dwi_imgs, *adc_imgs, *phase_imgs]
    conn, _ = _run_adapter(adapter, all_imgs, monkeypatch=monkeypatch)
    assert _errors(conn) == ""
    inv = json.loads((ws / "last_cli_invocation.json").read_text("utf-8"))
    # Adapter computed ADC from b=0/1000 (~0.0007985), NOT from inline ADC (900).
    np.testing.assert_allclose(
        np.mean(inv["adc_values"]), np.log(1000.0 / 450.0) / 1000.0, rtol=1e-4
    )
    # Originals returned: 3 original series (dwi 8 + adc 4 + phase 4 = 16) + stroke 4 + brain 4 + qc 1 = 25
    assert sum(len(b) for b in conn.batches[:3]) == len(all_imgs)


# ---------------------------------------------------------------------------
# F4 & F5: Conflicting evidence, multi-valued fields, empty vs "None"
# ---------------------------------------------------------------------------


def test_f4_conflicting_bvalues_across_metadata_sources_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    adapter, _ = _setup_runtime(monkeypatch, tmp_path)
    low = np.full((6, 6, 4), 1000.0, dtype=np.float32)
    high = np.full((6, 6, 4), 450.0, dtype=np.float32)

    # Case 1: DiffusionBValue vs BValue disagree on the same image.
    imgs1 = [
        *_make_volume_images(low, repetition=0, meta={"DiffusionBValue": "0"}),
        *_make_volume_images(
            high,
            repetition=1,
            image_type_str=r"DERIVED\PRIMARY\M\TRACEW",
            meta={"DiffusionBValue": "1000", "BValue": "800"},
        ),
    ]
    conn1, _ = _run_adapter(adapter, imgs1, monkeypatch=monkeypatch)
    assert "Conflicting b-values" in _errors(conn1)
    assert sum(len(b) for b in conn1.batches) == len(imgs1)

    # Case 2: BValue vs IceMiniHead B_value disagree.
    imgs2 = [
        *_make_volume_images(low, repetition=0, meta={"DiffusionBValue": "0"}),
        *_make_volume_images(
            high,
            repetition=1,
            image_type_str=r"DERIVED\PRIMARY\M\TRACEW",
            meta={
                "DiffusionBValue": "1000",
                "IceMiniHead": _encode_minihead(bvalue=500),
            },
        ),
    ]
    conn2, _ = _run_adapter(adapter, imgs2, monkeypatch=monkeypatch)
    assert "Conflicting b-values" in _errors(conn2)

    # Case 3: Multi-valued DiffusionBValue list with conflicting entries.
    imgs3 = [
        *_make_volume_images(low, repetition=0, meta={"DiffusionBValue": "0"}),
        *_make_volume_images(
            high,
            repetition=1,
            image_type_str=r"DERIVED\PRIMARY\M\TRACEW",
            meta={"DiffusionBValue": ["1000", "2000"]},
        ),
    ]
    conn3, _ = _run_adapter(adapter, imgs3, monkeypatch=monkeypatch)
    assert "Conflicting b-values" in _errors(conn3)

    # Case 4: Image BValue vs MRD XML <diffusion> disagree.
    xml = """<ismrmrdHeader><encoding><encodingLimits/>
    <diffusionDimension>repetition</diffusionDimension>
    <diffusion><bvalue>0</bvalue></diffusion>
    <diffusion><bvalue>800</bvalue></diffusion>
    </encoding></ismrmrdHeader>"""
    imgs4 = [
        *_make_volume_images(low, repetition=0, meta={"DiffusionBValue": "0"}),
        *_make_volume_images(
            high,
            repetition=1,
            image_type_str=r"DERIVED\PRIMARY\M\TRACEW",
            meta={"DiffusionBValue": "1000"},
        ),
    ]
    conn4, _ = _run_adapter(
        adapter, imgs4, metadata=_make_metadata(xml_text=xml), monkeypatch=monkeypatch
    )
    assert "Conflicting b-values" in _errors(conn4)


@pytest.mark.parametrize(
    "conflict_kwargs",
    [
        {"image_type_int": 1, "image_type_str": r"ORIGINAL\PRIMARY\P\ND"},
        {"image_type_int": 2, "image_type_str": r"ORIGINAL\PRIMARY\M\ND"},
        {"image_type_int": 1, "image_type_str": r"ORIGINAL\PRIMARY\M\P"},
        {
            "image_type_int": 1,
            "image_type_str": r"ORIGINAL\PRIMARY\M\ND",
            "meta": {"ComplexImageComponent": "PHASE"},
        },
        {
            "image_type_int": 1,
            "image_type_str": r"ORIGINAL\PRIMARY\M\ND",
            "meta": {"ImageComments": "phase image"},
        },
    ],
)
def test_f4_magnitude_vs_phase_conflict_refused(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    conflict_kwargs: dict[str, Any],
):
    adapter, _ = _setup_runtime(monkeypatch, tmp_path)
    low = np.full((6, 6, 4), 1000.0, dtype=np.float32)
    high = np.full((6, 6, 4), 450.0, dtype=np.float32)
    extra_meta = dict(conflict_kwargs.pop("meta", {}))
    images = [
        *_make_volume_images(low, repetition=0, meta={"DiffusionBValue": "0"}),
        *_make_volume_images(
            high,
            repetition=1,
            meta={"DiffusionBValue": "1000", **extra_meta},
            **conflict_kwargs,
        ),
    ]
    conn, _ = _run_adapter(adapter, images, monkeypatch=monkeypatch)
    assert _errors(conn) != ""
    assert sum(len(b) for b in conn.batches) == len(images)


def test_f4_multiple_patients_studies_or_frames_of_reference_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    adapter, _ = _setup_runtime(monkeypatch, tmp_path)
    low = np.full((6, 6, 4), 1000.0, dtype=np.float32)
    high = np.full((6, 6, 4), 450.0, dtype=np.float32)

    # Exact case-sensitive PatientID mismatch ("PAT001" vs "pat001")
    imgs_pat = [
        *_make_volume_images(
            low, repetition=0, patient_id="PAT001", meta={"DiffusionBValue": "0"}
        ),
        *_make_volume_images(
            high,
            repetition=1,
            patient_id="pat001",
            image_type_str=r"DERIVED\PRIMARY\M\TRACEW",
            meta={"DiffusionBValue": "1000"},
        ),
    ]
    conn_pat, _ = _run_adapter(adapter, imgs_pat, monkeypatch=monkeypatch)
    assert "PatientID" in _errors(conn_pat)

    # Different StudyInstanceUID
    imgs_study = [
        *_make_volume_images(
            low,
            repetition=0,
            study_uid="1.2.826.0.1.3680043.9.7404.1",
            meta={"DiffusionBValue": "0"},
        ),
        *_make_volume_images(
            high,
            repetition=1,
            study_uid="1.2.826.0.1.3680043.9.7404.2",
            image_type_str=r"DERIVED\PRIMARY\M\TRACEW",
            meta={"DiffusionBValue": "1000"},
        ),
    ]
    conn_study, _ = _run_adapter(adapter, imgs_study, monkeypatch=monkeypatch)
    assert "StudyInstanceUID" in _errors(conn_study)

    # Different FrameOfReferenceUID (multi-valued)
    imgs_for = [
        *_make_volume_images(
            low,
            repetition=0,
            meta={
                "DiffusionBValue": "0",
                "FrameOfReferenceUID": [
                    "1.2.826.0.1.3680043.9.7404.50",
                    "1.2.826.0.1.3680043.9.7404.51",
                ],
            },
        ),
        *_make_volume_images(
            high,
            repetition=1,
            image_type_str=r"DERIVED\PRIMARY\M\TRACEW",
            meta={"DiffusionBValue": "1000"},
        ),
    ]
    conn_for, _ = _run_adapter(adapter, imgs_for, monkeypatch=monkeypatch)
    assert "FrameOfReferenceUID" in _errors(conn_for)

    # XmlDate tuple subclass is NOT split into 3 separate values
    xml_date = _XmlDateTuple((1970, 1, 1))
    imgs_date_ok = [
        *_make_volume_images(
            low, repetition=0, birth_date="1970-01-01", meta={"DiffusionBValue": "0"}
        ),
        *_make_volume_images(
            high,
            repetition=1,
            birth_date="1970-01-01",
            image_type_str=r"DERIVED\PRIMARY\M\TRACEW",
            meta={"DiffusionBValue": "1000"},
        ),
    ]
    conn_ok, _ = _run_adapter(
        adapter,
        imgs_date_ok,
        metadata=_make_metadata(birth_date=xml_date),
        monkeypatch=monkeypatch,
    )
    assert _errors(conn_ok) == ""


def test_f5_empty_and_literal_none_metadata_not_mixed_up(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    adapter, _ = _setup_runtime(monkeypatch, tmp_path)
    low = np.full((6, 6, 4), 1000.0, dtype=np.float32)
    high = np.full((6, 6, 4), 450.0, dtype=np.float32)
    # Series 1 has empty PatientName ""; inline ADC series has literal "None".
    # Empty must NOT become "None", and no metadata copying corrupts originals.
    dwi_imgs = [
        *_make_volume_images(
            low,
            series_index=1,
            repetition=0,
            patient_name="",
            meta={"DiffusionBValue": "0", "ImageComments": ""},
        ),
        *_make_volume_images(
            high,
            series_index=1,
            repetition=1,
            patient_name="",
            image_type_str=r"DERIVED\PRIMARY\M\TRACEW",
            meta={"DiffusionBValue": "1000", "ImageComments": ""},
        ),
    ]
    adc_imgs = _make_volume_images(
        low * 0.001,
        series_index=2,
        series_uid="1.2.826.0.1.3680043.9.7404.200",
        patient_name="None",
        description="ep2d_diff_ADC",
        image_type_str=r"DERIVED\PRIMARY\M\ADC",
    )
    conn, _ = _run_adapter(
        adapter,
        [*dwi_imgs, *adc_imgs],
        metadata=_make_metadata(patient_name=None),
        monkeypatch=monkeypatch,
    )
    assert _errors(conn) == ""
    orig_dwi_meta = MRD.Meta.deserialize(conn.batches[0][0].attribute_string)
    orig_adc_meta = MRD.Meta.deserialize(conn.batches[1][0].attribute_string)
    assert orig_dwi_meta.get("PatientName") != "None"
    assert orig_adc_meta.get("PatientName") == "None"


# ---------------------------------------------------------------------------
# F6: Report contents (model predictions, MNI ICV, empty stroke sentence, b-values)
# ---------------------------------------------------------------------------


def test_f6_report_nonempty_and_empty_stroke_mask_wording(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    # 1) Non-empty stroke mask
    adapter, _ = _setup_runtime(monkeypatch, tmp_path / "nonempty", empty_stroke=False)
    low = np.full((6, 6, 4), 1000.0, dtype=np.float32)
    high = np.full((6, 6, 4), 450.0, dtype=np.float32)
    images = [
        *_make_volume_images(low, repetition=0, meta={"DiffusionBValue": "0"}),
        *_make_volume_images(
            high,
            repetition=1,
            image_type_str=r"DERIVED\PRIMARY\M\TRACEW",
            meta={"DiffusionBValue": "1000"},
        ),
    ]
    conn, reports = _run_adapter(adapter, images, monkeypatch=monkeypatch)
    assert _errors(conn) == ""
    assert len(reports) == 1
    lines = "\n".join(webapp.grid_qc.report_lines(reports[0]))
    assert "Research use only, not for diagnosis" in lines
    assert "JHU Non-Profit Research Software License Agreement" in lines
    assert "model prediction" in lines.lower() or "model predicted" in lines.lower()
    assert "MNI" in lines and "ICV" in lines
    assert "0" in lines and "1000" in lines

    # 2) Empty stroke mask (completed run, zero lesion voxels)
    adapter2, _ = _setup_runtime(monkeypatch, tmp_path / "empty", empty_stroke=True)
    conn2, reports2 = _run_adapter(adapter2, images, monkeypatch=monkeypatch)
    assert _errors(conn2) == ""
    assert len(reports2) == 1
    lines2 = "\n".join(webapp.grid_qc.report_lines(reports2[0]))
    assert (
        "Analysis completed. No stroke core was detected. "
        "This does not exclude acute stroke."
    ) in lines2


# ---------------------------------------------------------------------------
# Refusal & real abort cases (S2, F7)
# ---------------------------------------------------------------------------


def test_refusal_cases_return_originals_with_clear_message(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    adapter, _ = _setup_runtime(monkeypatch, tmp_path)
    vol = np.full((6, 6, 4), 800.0, dtype=np.float32)

    cases = {
        "only_high_b": _make_volume_images(
            vol,
            repetition=0,
            image_type_str=r"DERIVED\PRIMARY\M\TRACEW",
            meta={"DiffusionBValue": "1000"},
        ),
        "only_adc": _make_volume_images(
            vol,
            repetition=0,
            description="ep2d_diff_ADC",
            image_type_str=r"DERIVED\PRIMARY\M\ADC",
        ),
        "no_bvalues": [
            *_make_volume_images(vol, repetition=0),
            *_make_volume_images(
                vol * 0.5, repetition=1, image_type_str=r"DERIVED\PRIMARY\M\TRACEW"
            ),
        ],
        "phase_only": _make_volume_images(
            vol,
            repetition=0,
            image_type_int=2,
            image_type_str=r"ORIGINAL\PRIMARY\P\ND",
            meta={"ComplexImageComponent": "PHASE", "DiffusionBValue": "1000"},
        ),
    }
    for name, imgs in cases.items():
        conn, _ = _run_adapter(adapter, imgs, monkeypatch=monkeypatch)
        err = _errors(conn)
        assert err != "", f"{name} should have been refused"
        assert sum(len(b) for b in conn.batches) == len(imgs), name
        # Verify original pixel values and geometry are preserved.
        for sent, orig in zip([im for batch in conn.batches for im in batch], imgs):
            np.testing.assert_array_equal(sent.data, orig.data)
            np.testing.assert_allclose(sent.getHead().position, orig.getHead().position)


def test_real_abort_connection_closed_mid_stream(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    adapter, ws = _setup_runtime(monkeypatch, tmp_path)
    vol = np.full((6, 6, 4), 800.0, dtype=np.float32)
    partial = _make_volume_images(vol, repetition=0, meta={"DiffusionBValue": "0"})[:2]

    class AbortingConnection(RecordingConnection):
        def __iter__(self):
            for item in super().__iter__():
                if item is None:
                    break
                yield item
            raise ConnectionResetError("peer closed connection mid-stream")

    conn = AbortingConnection(partial)
    adapter.process(conn, {"parameters": {}}, _make_metadata())
    assert conn.closed is True
    assert "ConnectionResetError" in _errors(conn)
    assert not ws.exists() or list(ws.iterdir()) == []


def test_cli_failure_returns_originals_and_logs_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    adapter, _ = _setup_runtime(monkeypatch, tmp_path, fail_exit=2)
    low = np.full((6, 6, 4), 1000.0, dtype=np.float32)
    high = np.full((6, 6, 4), 450.0, dtype=np.float32)
    images = [
        *_make_volume_images(low, repetition=0, meta={"DiffusionBValue": "0"}),
        *_make_volume_images(
            high,
            repetition=1,
            image_type_str=r"DERIVED\PRIMARY\M\TRACEW",
            meta={"DiffusionBValue": "1000"},
        ),
    ]
    conn, _ = _run_adapter(adapter, images, monkeypatch=monkeypatch)
    assert "exited with status 2" in _errors(conn)
    assert sum(len(b) for b in conn.batches) == len(images)
