"""Tests for multi-frame input and acquisition parameters in the webapp adapter."""

from __future__ import annotations

import base64
import copy
import json
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from builder.tests import test_openrecon_webapp as base

webapp = base.webapp
qmr = webapp.qmr
AFFINE = base._oblique_affine()
SHAPE = (6, 5, 3)

# Fits log(signal) against the times it receives, like the relaxometry CLIs.
FIT_CLI = """
import json, shutil, sys
from pathlib import Path
import nibabel as nib
import numpy as np

inp, out_dir = Path(sys.argv[1]), Path(sys.argv[2])
report = Path(sys.argv[sys.argv.index("--report") + 1])
times = np.array([float(v) for v in sys.argv[sys.argv.index("--times") + 1].split(",")])
sidecar = json.loads(inp.with_name("input.json").read_text())
img = nib.load(str(inp))
data = np.asarray(img.dataobj, dtype=float)
assert data.shape[3] == len(times)
slope = np.polyfit(times, np.log(data.reshape(-1, len(times)).T), 1)[0]
out_path = out_dir / "t2.nii.gz"
nib.save(nib.Nifti1Image((-1 / slope).reshape(data.shape[:3]), img.affine), out_path)
report.write_text(json.dumps({
    "schemaVersion": 1, "app": "degibbs", "operation": "degibbs",
    "artifacts": [{"role": "t2", "path": str(out_path)}],
    "metrics": {"sidecar": sidecar},
}), encoding="utf-8")
"""


def _descriptor() -> dict:
    desc = base._degibbs_descriptor()
    desc["invocation"]["optionArgs"] = {
        "times": ["--times", "{opt:times}"],
        "mode": ["--mode", "{opt:mode}"],
    }
    desc["invocation"]["capabilities"] = ["input.3d-nifti", "input.json-sidecar"]
    desc["options"] = [
        {"name": "times", "type": "string", "default": "auto"},
        {"name": "mode", "type": "string", "default": "t2", "enum": ["t2", "ir"]},
    ]
    quantitative = {**desc["outputs"][0], "encoding": "quantitative-map"}
    desc["outputs"] = [
        {**quantitative, "role": "t2", "ucumUnit": "ms"},
        {**quantitative, "role": "alpha", "ucumUnit": "deg", "required": False},
    ]
    return desc


def _profile(order_by="echo_time", derive="echo_times_ms", axes=("contrast",)) -> dict:
    profile = base._degibbs_profile()
    profile["input"] = {
        "role": "image",
        "stream": "multi-frame",
        "min_slices": 1,
        "frames": {"min": 3, "axes": list(axes), "order_by": order_by},
    }
    profile["options"] = {
        "times": {
            "derive": derive,
            "expose": {
                "id": "times",
                "label": "Times in ms",
                "type": "string",
                "default": "auto",
            },
        }
    }
    profile["outputs"] = [
        {
            "role": role,
            "product": f"OR_{role.upper()}",
            "series_suffix": f"_{role}",
            "delivery": "source-quantitative",
            "optional": role == "alpha",
        }
        for role in ("t2", "alpha")
    ]
    return profile


def _t2_map() -> np.ndarray:
    return np.random.default_rng(3).uniform(30.0, 120.0, SHAPE)


def _signal(time_ms: float) -> np.ndarray:
    return np.round(20000.0 * np.exp(-time_ms / _t2_map())).astype(np.uint16)


def _frame(volume, *, affine=AFFINE, meta=None, stamp=0, series_index=3, **counters):
    images = base._slice_volume_to_mrd(volume, affine, series_index=series_index)
    for image in images:
        head = image.getHead()
        for name, value in counters.items():
            setattr(head, name, value)
        head.acquisition_time_stamp = stamp
        image.setHead(head)
        fields = base.FakeMeta.deserialize(image.attribute_string)
        fields["RescaleIntercept"] = "0"
        fields.update(meta or {})
        image.attribute_string = fields.serialize()
    return images


def _header(**sequence) -> SimpleNamespace:
    return SimpleNamespace(
        sequenceParameters=SimpleNamespace(**sequence),
        acquisitionSystemInformation=SimpleNamespace(systemFieldStrength_T=2.894),
        experimentalConditions=SimpleNamespace(H1resonanceFrequency_Hz=123251815),
    )


def _run(tmp_path: Path, monkeypatch, images, metadata, *, config=None, profile=None):
    install_dir = tmp_path / "opt_app"
    _, digest = base._install_fake_cli(install_dir, _descriptor(), FIT_CLI)
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", digest)
    base._patch_validate_for_tmp(monkeypatch)
    path = base._write_test_profile(
        tmp_path, install_dir, base_profile=profile or _profile()
    )
    connection = base.RecordingConnection(images)
    webapp.process_profile(
        connection, config or {}, metadata, path, mrd_mod=base.FAKE_MRD
    )
    errors = [message for level, message in connection.logs if level == "ERROR"]
    return connection, errors


def _decode(series) -> np.ndarray:
    meta = base.FakeMeta.deserialize(series[0].attribute_string)
    stored = np.stack([image.data[0, 0].T for image in series], axis=2)
    return stored * float(meta["RescaleSlope"]) + float(meta["RescaleIntercept"])


def test_echoes_are_fitted_with_header_times_and_originals_come_first(
    tmp_path: Path, monkeypatch
):
    echo_times = [12.92, 25.84, 38.76, 51.68]
    images = [
        image
        for echo, time_ms in enumerate(echo_times)
        # Scanner metadata rounds the echo time; the header holds the exact value.
        for image in _frame(
            _signal(time_ms), contrast=echo, meta={"EchoTime": f"{time_ms:.0f}"}
        )
    ]
    np.random.default_rng(0).shuffle(images)
    connection, errors = _run(tmp_path, monkeypatch, images, _header(TE=echo_times))

    assert not errors
    originals, derived = connection.batches
    assert len(originals) == len(images)
    assert [image.getHead().contrast for image in originals] == sorted(
        [0, 1, 2, 3] * SHAPE[2]
    )
    metas = [base.FakeMeta.deserialize(image.attribute_string) for image in originals]
    assert len({meta["SeriesInstanceUID"] for meta in metas}) == 1
    np.testing.assert_allclose(_decode(derived), _t2_map(), rtol=0.01)

    first_echo = originals[: SHAPE[2]]
    for source, output in zip(first_echo, derived):
        np.testing.assert_allclose(source.getHead().position, output.getHead().position)
    meta = base.FakeMeta.deserialize(derived[0].attribute_string)
    parameters = json.loads(meta["OpenReconParameters"])
    assert parameters["options"]["times"] == "12.92,25.84,38.76,51.68"
    # The CLI read the same sidecar from beside its input.
    sidecar = parameters["cli_metrics"]["sidecar"]
    assert sidecar == parameters["input_sidecar"]
    assert sidecar["EchoTimes"] == [0.01292, 0.02584, 0.03876, 0.05168]
    assert sidecar["MagneticFieldStrength"] == 2.894
    assert sidecar["ImagingFrequency"] == pytest.approx(123.251815)
    # An output that depends on the CLI mode is skipped, not an error.
    assert any(
        level == "WARNING" and "alpha" in text for level, text in connection.logs
    )


@pytest.mark.parametrize("source", ["dicom", "minihead", "operator"])
def test_times_come_from_images_or_operator_when_header_has_none(
    tmp_path: Path, monkeypatch, source: str
):
    times = [60.0, 20.0, 40.0]

    def meta(time_ms: float) -> dict:
        if source == "dicom":
            header = {"00180082": {"vr": "DS", "Value": [time_ms]}}
            return {"DicomJson": base64.b64encode(json.dumps(header).encode()).decode()}
        if source == "minihead":
            text = f'<ParamDouble."TI">  {{ <Precision> 6  {time_ms:.6f}  }}'
            return {"IceMiniHead": base64.b64encode(text.encode()).decode()}
        return {}

    images = [
        image
        for index, time_ms in enumerate(times)
        for image in _frame(_signal(time_ms), contrast=index, meta=meta(time_ms))
    ]
    config = {"parameters": {"times": "60; 20, 40"}} if source == "operator" else {}
    connection, errors = _run(
        tmp_path,
        monkeypatch,
        images,
        _header(TI=[]),
        config=config,
        profile=_profile("inversion_time", "inversion_times_ms"),
    )
    assert not errors
    np.testing.assert_allclose(_decode(connection.batches[1]), _t2_map(), rtol=0.01)


def test_missing_times_name_the_parameter_and_keep_the_originals(
    tmp_path: Path, monkeypatch
):
    images = [
        image
        for index in range(3)
        for image in _frame(_signal(20.0 * index + 20), contrast=index)
    ]
    connection, errors = _run(tmp_path, monkeypatch, images, None)
    assert len(connection.batches) == 1 and len(connection.batches[0]) == len(images)
    assert "echo time" in errors[0] and "'Times in ms'" in errors[0]

    connection, errors = _run(
        tmp_path, monkeypatch, images, None, config={"parameters": {"times": "20,40"}}
    )
    assert "2 echo times were entered for 3 frames" in errors[0]

    # Missing slices break the geometry, which is checked after the originals.
    connection, errors = _run(tmp_path, monkeypatch, images[:1] + images[2:], None)
    assert len(connection.batches) == 1 and "has shape" in errors[0]


def _volumes(frames) -> list:
    return [
        webapp.mrd_images_to_volume(f, min_slices=1, mrd_mod=base.FAKE_MRD)
        for f in frames
    ]


def _stack(
    frames, *, order_by="echo_time", axes=("contrast",), metadata=None, **kwargs
):
    return qmr.build_frame_stack(
        _volumes(frames),
        {"min": 2, "axes": list(axes), "order_by": order_by},
        order_by=order_by,
        metadata=metadata,
        read_meta=lambda image: base.FakeMeta.deserialize(image.attribute_string),
        **kwargs,
    )


def test_frames_that_do_not_form_one_acquisition_are_rejected():
    def frame(index, time_ms=None, **kwargs):
        meta = {"EchoTime": str(time_ms or 10.0 * (index + 1))}
        return _frame(_signal(10.0), contrast=index, meta=meta, **kwargs)

    with pytest.raises(ValueError, match="same echo time"):
        _stack([frame(0, 10.0), frame(1, 10.0)])
    with pytest.raises(ValueError, match="differ in repetition"):
        _stack([frame(0), frame(1, repetition=1)])
    with pytest.raises(ValueError, match="different measurements"):
        _stack([frame(0), frame(1, measurement_uid=101)])
    with pytest.raises(ValueError, match="ambiguous"):
        _stack(
            [frame(0), frame(1, repetition=1)],
            order_by="counter",
            axes=("contrast", "repetition"),
        )
    moved = AFFINE.copy()
    moved[0, 3] += 1.0
    with pytest.raises(ValueError, match="not on the grid"):
        _stack([frame(0), frame(1, affine=moved)])
    cropped = _frame(_signal(10.0)[:, :, :2], contrast=1, meta={"EchoTime": "20"})
    with pytest.raises(ValueError, match="shape"):
        _stack([frame(0), cropped])
    mixed = frame(1)
    fields = base.FakeMeta.deserialize(mixed[0].attribute_string)
    fields["EchoTime"] = "45"
    mixed[0].attribute_string = fields.serialize()
    with pytest.raises(ValueError, match="slices of frame 2"):
        _stack([frame(0), mixed])
    with pytest.raises(ValueError, match="at least 2"):
        _stack([frame(0)])

    seconds = _stack([frame(0, 0.01), frame(1, 0.02)])
    with pytest.raises(ValueError, match="Implausible echo times"):
        qmr.derive_quantity(seconds, "echo_times_ms")


def test_separate_series_are_combined_and_single_slices_keep_their_thickness():
    frames = [
        _frame(
            _signal(10.0)[:, :, :1],
            series_index=index,
            meta={"FlipAngle": str(angle), "SeriesInstanceUID": f"1.2.{index}"},
        )
        for index, angle in ((4, 21.0), (5, 6.0))
    ]
    stack = _stack(
        frames, order_by="flip_angle", axes=("series",), metadata=_header(TR=[25.0])
    )
    assert qmr.derive_quantity(stack, "flip_angles_deg") == [6.0, 21.0]
    assert qmr.derive_quantity(stack, "repetition_time_ms") == 25.0
    assert stack.data.shape == (*SHAPE[:2], 1, 2)
    np.testing.assert_allclose(stack.volumes[0].affine, AFFINE, atol=1e-4)
    assert qmr.build_sidecar(stack)["RepetitionTime"] == 0.025
    groups = {webapp.mrd_group_key(f[0], base.FAKE_MRD): f for f in frames}
    assert [s.sources for s in qmr.original_series(groups)] == frames


def test_dynamic_timing_crosses_midnight_and_irregular_intervals_are_rejected():
    def dynamics(stamps):
        return _stack(
            [
                _frame(_signal(10.0), repetition=index, stamp=stamp)
                for index, stamp in enumerate(stamps)
            ],
            order_by="counter",
            axes=("repetition",),
        )

    midnight = qmr.TICKS_PER_DAY
    regular = dynamics([midnight - 1200, midnight - 400, 400, 1200])
    assert regular.times_s == [0.0, 2.0, 4.0, 6.0]
    assert qmr.derive_quantity(regular, "frame_interval_s") == 2.0
    irregular = dynamics([400, 1200, 4000])
    assert qmr.derive_quantity(irregular, "frame_times_s") == [0.0, 2.0, 9.0]
    with pytest.raises(ValueError, match="not evenly spaced"):
        qmr.derive_quantity(irregular, "frame_interval_s")
    for stamps in ([0, 0, 0], [800, 400, 1200]):
        with pytest.raises(qmr.MissingQuantityError):
            qmr.derive_quantity(dynamics(stamps), "frame_times_s")


def test_echo_spacing_requires_a_uniform_train_starting_at_one_spacing():
    def spacing(times):
        frames = [_frame(_signal(10.0), contrast=i) for i in range(len(times))]
        return qmr.derive_quantity(
            _stack(frames, metadata=_header(TE=times)), "echo_spacing_ms"
        )

    assert spacing([10.0, 20.0, 30.0]) == 10.0
    with pytest.raises(ValueError, match="not evenly spaced"):
        spacing([10.0, 20.0, 40.0])
    with pytest.raises(ValueError, match="first echo time"):
        spacing([20.0, 30.0, 40.0])


def test_conditions_select_the_order_and_the_derived_options():
    desc = _descriptor()
    profile = _profile(
        {"option": "mode", "cases": {"t2": "echo_time", "ir": "counter"}}
    )
    profile["options"]["times"]["when"] = {"mode": ["t2"]}
    webapp.validate_profile({**profile, "install_dir": "/opt/degibbs"}, desc)
    assert qmr.resolve_order_by(profile, {}, desc) == "echo_time"
    assert qmr.resolve_order_by(profile, {"mode": "ir"}, desc) == "counter"
    stack = _stack(
        [_frame(_signal(10.0), contrast=i) for i in range(2)],
        metadata=_header(TE=[10.0, 20.0]),
    )
    stacks = {profile["input"]["role"]: stack}
    assert qmr.derive_options(profile, {}, desc, stacks) == {"times": "10,20"}
    entered = {"mode": "ir", "times": "1,2"}
    assert qmr.derive_options(profile, entered, desc, stacks) == {"mode": "ir"}
    assert qmr.operator_frame_values(profile, entered, desc) == {}


def test_multi_frame_profiles_are_validated():
    desc = _descriptor()

    def check(match, edit):
        profile = copy.deepcopy(_profile())
        edit(profile)
        with pytest.raises(ValueError, match=match):
            webapp.validate_profile(profile, desc)

    webapp.validate_profile(_profile(), desc)
    check("input.frames object", lambda p: p["input"].pop("frames"))
    check("axes must list", lambda p: p["input"]["frames"].update(axes=["average"]))
    check("order_by must be", lambda p: p["input"]["frames"].update(order_by="te"))
    check("2 <= min <= max", lambda p: p["input"]["frames"].update(max=2))
    check("unknown quantity", lambda p: p["options"]["times"].update(derive="te"))
    check("must declare", lambda p: p["options"]["times"].update(fixed="1,2"))
    check(
        "does not declare",
        lambda p: p["options"]["times"].update(when={"model": ["epg"]}),
    )
    check("optional must be", lambda p: p["outputs"][0].update(optional="yes"))

    def single_volume(profile):
        profile["input"].update(stream="single-magnitude-volume", min_slices=2)

    check("requires input.stream", single_volume)
    desc["options"][0]["type"] = "number"
    check("one value per frame", lambda p: None)
