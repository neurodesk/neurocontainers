"""Tests for 4D diffusion support in the OpenRecon webapp macro."""

from __future__ import annotations

import base64
import json
import random
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
from test_openrecon_webapp import (
    FAKE_MRD,
    FakeMeta,
    RecordingConnection,
    _degibbs_descriptor,
    _degibbs_profile,
    _install_fake_cli,
    _oblique_affine,
    _pack_explicit_3d_mrd,
    _patch_validate_for_tmp,
    _slice_volume_to_mrd,
    _write_test_profile,
    webapp,
)

from workflows.openrecon_webapp import classify_descriptor_for_openrecon

dwi = webapp.dwi

BVALS = np.array([0.0, 1000.0, 1000.0, 2000.0, 0.0, 2000.0, 1000.0])
_RAW = np.array(
    [
        [0, 0, 0],
        [1, 0, 0],
        [0, 1, 0],
        [0, 0, 1],
        [0, 0, 0],
        [1, 1, 0],
        [0.2, -0.5, 0.8],
    ],
    dtype=float,
)
DIRS_LPS = _RAW / np.maximum(np.linalg.norm(_RAW, axis=1, keepdims=True), 1e-12)


def _volume(index: int, shape=(6, 5, 4)) -> np.ndarray:
    """Every voxel of every volume has its own value."""
    size = int(np.prod(shape))
    data = np.arange(size, dtype=np.uint16).reshape(shape) + 1 + 1000 * index
    return data.astype(np.uint16)


def _edit(image, *, meta=None, drop=(), **counters):
    head = image.getHead()
    for name, value in counters.items():
        setattr(head, name, value)
    image.setHead(head)
    parsed = FakeMeta.deserialize(image.attribute_string)
    for key in drop:
        parsed.pop(key, None)
    parsed.update(meta or {})
    image.attribute_string = parsed.serialize()
    return image


def _gradient_meta(bval: float, direction) -> dict:
    meta: dict = {"DiffusionBValue": str(bval)}
    if np.any(direction):
        meta["DiffusionGradientDirection"] = [str(v) for v in direction]
    return meta


def _dwi_images(affine, *, counter="repetition", gradients=True, **slice_kwargs):
    images = []
    for index, (bval, direction) in enumerate(zip(BVALS, DIRS_LPS)):
        for image in _slice_volume_to_mrd(
            _volume(index), affine, description="ep2d_diff", **slice_kwargs
        ):
            counters = {"image_index": len(images) + 1}
            if counter:
                counters[counter] = index
            images.append(
                _edit(
                    image,
                    meta=_gradient_meta(bval, direction) if gradients else None,
                    drop=("RescaleSlope", "RescaleIntercept"),
                    **counters,
                )
            )
    return images


def _assemble(images, metadata=None, **kwargs):
    return dwi.assemble_dwi_series(
        images, metadata, engine=webapp, mrd_mod=FAKE_MRD, **kwargs
    )


def _assert_matches_acquisition(series):
    assert np.array_equal(series.bvals, BVALS)
    assert np.allclose(series.bvecs_lps, DIRS_LPS, atol=1e-6)
    for index, volume in enumerate(series.volumes):
        assert np.array_equal(volume.volume_xyz, _volume(index))


# ---------------------------------------------------------------------------
# Gradient frames
# ---------------------------------------------------------------------------


def test_fsl_bvecs_match_known_patient_directions():
    # Axial slices, rows toward patient left, columns toward posterior. MRD order
    # gives a right-handed RAS affine, for which FSL negates x.
    mrd_affine = np.diag([-2.0, -2.0, 2.0, 1.0])
    left, posterior, head = np.eye(3)
    assert np.allclose(
        dwi.lps_to_fsl_bvecs([left, posterior, head], mrd_affine),
        [[-1, 0, 0], [0, 1, 0], [0, 0, 1]],
    )
    # dcm2niix flips the rows of the same images: left-handed, no negation.
    dcm2niix_affine = np.diag([-2.0, 2.0, 2.0, 1.0])
    assert np.allclose(
        dwi.lps_to_fsl_bvecs([left, posterior, head], dcm2niix_affine),
        [[1, 0, 0], [0, -1, 0], [0, 0, 1]],
    )


@pytest.mark.parametrize("left_handed", [False, True])
def test_bvec_round_trip_on_oblique_grids(left_handed: bool):
    affine = _oblique_affine(left_handed)
    fsl = dwi.lps_to_fsl_bvecs(DIRS_LPS, affine)
    assert np.allclose(dwi.fsl_to_lps_bvecs(fsl, affine), DIRS_LPS, atol=1e-9)
    assert np.allclose(np.linalg.norm(fsl[1:4], axis=1), 1.0)


@pytest.mark.parametrize("left_handed", [False, True])
def test_tensor_fitted_in_voxel_space_points_along_the_patient_fibre(left_handed: bool):
    """A tensor fitted from the written table keeps its patient-space axis."""
    affine = _oblique_affine(left_handed)
    fibre = np.array([0.6, -0.48, 0.64])  # unit, patient LPS
    rng = np.random.default_rng(1)
    lps = rng.normal(size=(40, 3))
    lps /= np.linalg.norm(lps, axis=1, keepdims=True)
    adc = 0.3e-3 + 1.4e-3 * (lps @ fibre) ** 2

    g = dwi.lps_to_fsl_bvecs(lps, affine)
    design = np.column_stack(
        [
            g[:, 0] ** 2,
            g[:, 1] ** 2,
            g[:, 2] ** 2,
            2 * g[:, 0] * g[:, 1],
            2 * g[:, 0] * g[:, 2],
            2 * g[:, 1] * g[:, 2],
        ]
    )
    xx, yy, zz, xy, xz, yz = np.linalg.lstsq(design, adc, rcond=None)[0]
    _, vectors = np.linalg.eigh([[xx, xy, xz], [xy, yy, yz], [xz, yz, zz]])
    principal = vectors[:, -1].copy()
    # How a viewer places an FSL eigenvector in scanner space.
    if np.linalg.det(affine[:3, :3]) > 0:
        principal[0] *= -1
    axes = affine[:3, :3] / np.linalg.norm(affine[:3, :3], axis=0)
    ras = axes @ principal
    assert abs(float(ras @ (np.array([-1, -1, 1]) * fibre))) == pytest.approx(1.0)


# ---------------------------------------------------------------------------
# Volume grouping
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "counter", ["repetition", "set", "contrast", "average", "phase", None]
)
def test_shuffled_slices_are_grouped_by_any_counter(counter):
    images = _dwi_images(_oblique_affine(), counter=counter)
    random.Random(7).shuffle(images)
    series = _assemble(images)
    _assert_matches_acquisition(series)
    assert series.shape == (6, 5, 4, 7)
    assert series.has_directions
    assert np.array_equal(series.reference.volume_xyz, _volume(0))


def test_two_counters_that_vary_together_stay_separate():
    # b-value on `contrast`, direction on `set`: neither identifies a volume alone.
    images = _dwi_images(_oblique_affine(), counter=None)
    for number, image in enumerate(images):
        index = number // 4
        _edit(image, contrast=index // 3, set=index % 3)
    random.Random(3).shuffle(images)
    series = _assemble(images)
    # Nested counters do not record time, so volumes come out in counter order.
    # What must hold is that every volume keeps its own slices and gradient.
    order = sorted(range(7), key=lambda index: (index % 3, index // 3))
    assert np.array_equal(series.bvals, BVALS[order])
    assert np.allclose(series.bvecs_lps, DIRS_LPS[order], atol=1e-6)
    for index, volume in zip(order, series.volumes):
        assert np.array_equal(volume.volume_xyz, _volume(index))


def test_explicit_3d_messages_become_volumes():
    affine = _oblique_affine()
    images = [
        _edit(
            _pack_explicit_3d_mrd(_volume(index), affine),
            meta=_gradient_meta(bval, direction),
            repetition=index,
        )
        for index, (bval, direction) in enumerate(zip(BVALS, DIRS_LPS))
    ]
    images.reverse()
    _assert_matches_acquisition(_assemble(images))


def test_incomplete_or_inconsistent_series_are_rejected():
    affine = _oblique_affine()
    with pytest.raises(ValueError, match="Incomplete diffusion series"):
        _assemble(_dwi_images(affine)[:-1])

    images = _dwi_images(affine)
    _edit(images[5], meta={"DiffusionBValue": "2000"})
    with pytest.raises(ValueError, match="conflicting b-values"):
        _assemble(images)

    images = _dwi_images(affine)
    _edit(images[5], meta={"DiffusionGradientDirection": ["0", "1", "0"]})
    with pytest.raises(ValueError, match="conflicting gradient directions"):
        _assemble(images)

    images = _dwi_images(affine)
    for image in images[4:8]:
        _edit(image, drop=("DiffusionGradientDirection",))
    with pytest.raises(ValueError, match="no gradient direction"):
        _assemble(images)
    assert not _assemble(images, require_directions=False).has_directions

    with pytest.raises(ValueError, match="at least 9 diffusion volumes"):
        _assemble(_dwi_images(affine), min_volumes=9)
    with pytest.raises(ValueError, match="no b-value"):
        _assemble(_dwi_images(affine, gradients=False))
    images = _dwi_images(affine)
    for image in images:
        _edit(image, meta={"DiffusionGradientFrame": "fsl"})
    with pytest.raises(ValueError, match="DiffusionGradientFrame"):
        _assemble(images)


def test_inline_maps_and_phase_are_ignored_but_two_series_are_ambiguous():
    affine = _oblique_affine()
    source = _dwi_images(affine)

    def extra(description, image_type, index, uid):
        return [
            _edit(image, meta={"ImageType": image_type})
            for image in _slice_volume_to_mrd(
                _volume(9),
                affine,
                series_index=index,
                series_uid=uid,
                description=description,
            )
        ]

    adc = extra("ep2d_diff_ADC", "DERIVED\\PRIMARY\\DIFFUSION\\ADC", 4, "1.2.4")
    trace = extra("ep2d_diff_TRACEW", "DERIVED\\PRIMARY\\DIFFUSION\\TRACEW", 5, "1.2.5")
    phase = extra("ep2d_diff_Pha", "ORIGINAL\\PRIMARY\\P\\ND", 6, "1.2.6")
    _assert_matches_acquisition(_assemble([*adc, *source, *trace, *phase]))

    second = extra("ep2d_diff_b", "ORIGINAL\\PRIMARY\\M\\ND", 7, "1.2.7")
    with pytest.raises(ValueError, match="Expected one diffusion series"):
        _assemble([*source, *second])
    with pytest.raises(ValueError, match="No magnitude diffusion series"):
        _assemble(adc)


# ---------------------------------------------------------------------------
# Metadata sources
# ---------------------------------------------------------------------------


def _minihead(bval, direction, *, positive=1) -> str:
    # Siemens XProtocol writes zero as an empty pair of braces.
    def number(value):
        return f"{{ <Precision> 8 {value} }}" if value else "{ <Precision> 8 }"

    text = (
        '<ParamMap."DICOM"> {\n'
        '  <ParamString."InPlanePhaseEncodingDirection"> { "COL" }\n'
        f'  <ParamLong."PhaseEncodingDirectionPositive"> {number(positive)}\n'
        f'  <ParamLong."B_value"> {{ {int(bval) or ""} }}\n'
        '  <ParamDouble."BandwidthPerPixelPhaseEncode"> { <Precision> 16 20.0 }\n'
        '  <ParamArray."DiffusionGradientDirection"> {\n'
        '    <Default> <ParamDouble.""> { <Precision> 16 }\n'
        f"    {' '.join(number(v) for v in direction)}\n"
        "  }\n}"
    )
    return base64.b64encode(text.encode()).decode()


def test_gradients_from_ice_minihead_including_empty_zero_values():
    images = _dwi_images(_oblique_affine(), gradients=False)
    for number, image in enumerate(images):
        index = number // 4
        _edit(image, meta={"IceMiniHead": _minihead(BVALS[index], DIRS_LPS[index])})
    series = _assemble(images)
    _assert_matches_acquisition(series)
    assert series.sidecar["PhaseEncodingDirection"] == "j"
    # 5 phase-encoding steps at 20 Hz per pixel: 10 ms spacing, 4 intervals.
    assert series.sidecar["TotalReadoutTime"] == pytest.approx(0.04)


@pytest.mark.parametrize(
    ("axis", "positive", "expected"),
    [("COL", 1, "j"), ("COL", 0, "j-"), ("ROW", 1, "i"), ("ROW", 0, "i-")],
)
def test_phase_encoding_polarity_follows_unflipped_mrd_rows(axis, positive, expected):
    images = _dwi_images(_oblique_affine())
    for image in images:
        _edit(
            image,
            meta={
                "InPlanePhaseEncodingDirection": axis,
                "PhaseEncodingDirectionPositive": str(positive),
                "TotalReadoutTime": "0.05",
                "MultibandAccelerationFactor": "2",
            },
        )
    sidecar = _assemble(images).sidecar
    assert sidecar["PhaseEncodingDirection"] == expected
    assert sidecar["TotalReadoutTime"] == 0.05
    assert sidecar["MultibandAccelerationFactor"] == 2


def test_unknown_phase_encoding_is_left_out():
    images = _dwi_images(_oblique_affine())
    for image in images:
        _edit(image, meta={"InPlanePhaseEncodingDirection": "COL"})
    assert "PhaseEncodingDirection" not in _assemble(images).sidecar


def _xml(dimension: str | None) -> str:
    rows = "".join(
        f"<diffusion><gradientDirection><rl>{v[0]}</rl><ap>{v[1]}</ap><fh>{v[2]}</fh>"
        f"</gradientDirection><bvalue>{b}</bvalue></diffusion>"
        for b, v in zip(BVALS, DIRS_LPS)
    )
    dim = f"<diffusionDimension>{dimension}</diffusionDimension>" if dimension else ""
    return (
        '<ismrmrdHeader xmlns="http://www.ismrm.org/ISMRMRD"><sequenceParameters>'
        f"<TR>3500</TR><TE>80</TE>{dim}{rows}</sequenceParameters></ismrmrdHeader>"
    )


def test_gradients_from_mrd_xml_header():
    images = _dwi_images(_oblique_affine(), counter="set", gradients=False)
    header = SimpleNamespace(toXML=lambda: _xml("set").encode())
    series = _assemble(images, header)
    _assert_matches_acquisition(series)
    assert series.sidecar["EchoTime"] == pytest.approx(0.08)
    assert series.sidecar["RepetitionTime"] == pytest.approx(3.5)

    _assert_matches_acquisition(_assemble(images, _xml(None)))
    # A table of another length cannot be matched without a dimension.
    with pytest.raises(ValueError, match="no b-value"):
        _assemble(images[: 6 * 4], _xml(None))


# ---------------------------------------------------------------------------
# Corrected gradient tables
# ---------------------------------------------------------------------------


def _write_bvec(path: Path, table: np.ndarray) -> Path:
    np.savetxt(path, table, fmt="%.8f")
    return path


def test_output_bvecs_follow_the_cli_table_and_reject_a_wrong_frame(tmp_path: Path):
    affine = _oblique_affine()
    series = _assemble(_dwi_images(affine))
    assert dwi.read_output_bvecs(series, None, None) is series.bvecs_lps

    angle = np.radians(4.0)
    rotation = np.array(
        [
            [np.cos(angle), -np.sin(angle), 0],
            [np.sin(angle), np.cos(angle), 0],
            [0, 0, 1],
        ]
    )
    rotated = DIRS_LPS @ rotation.T
    table = dwi.lps_to_fsl_bvecs(rotated, affine)
    for layout in (table.T, table):
        path = _write_bvec(tmp_path / "out.bvec", layout)
        assert np.allclose(
            dwi.read_output_bvecs(series, path, None), rotated, atol=1e-6
        )

    # Swapped axes are finite unit vectors, but no head turns that far.
    path = _write_bvec(tmp_path / "bad.bvec", table[:, [1, 2, 0]].T)
    with pytest.raises(ValueError, match="plausible head rotation"):
        dwi.read_output_bvecs(series, path, None)
    path = _write_bvec(tmp_path / "short.bvec", table[:5].T)
    with pytest.raises(ValueError, match="shape"):
        dwi.read_output_bvecs(series, path, None)
    bval = tmp_path / "out.bval"
    bval.write_text(" ".join(str(b) for b in BVALS[::-1]))
    with pytest.raises(ValueError, match="b-values do not match"):
        dwi.read_output_bvecs(series, None, bval)


@pytest.mark.parametrize(
    ("scale", "offset", "stored"),
    [
        (1, 0, np.uint16),
        (1, -2000, np.int16),
        (100, 0, np.float32),
        (0.5, 0, np.float32),
    ],
)
def test_cli_input_keeps_16_bit_integers(tmp_path: Path, scale, offset, stored):
    # hmc overwrites floating-point volumes with a 0-255 map, but not integers.
    nib = pytest.importorskip("nibabel")
    images = _dwi_images(_oblique_affine())
    for image in images:
        image.data = image.data.astype(np.float32) * scale + offset
    series = _assemble(images)
    path = dwi.write_inputs(
        series, tmp_path, {"inputs": [{"role": "image"}]}, "image", nib
    )["image"]
    written = nib.load(path)
    assert written.get_data_dtype() == stored
    expected = np.stack([v.volume_xyz for v in series.volumes], axis=3)
    assert np.array_equal(np.asarray(written.dataobj), expected)


# ---------------------------------------------------------------------------
# process_profile
# ---------------------------------------------------------------------------

_DWI_CLI = """
import json, sys
from pathlib import Path
import nibabel as nib
import numpy as np

def value(flag):
    return Path(sys.argv[sys.argv.index(flag) + 1])

out_dir = Path(sys.argv[2])
img = nib.load(sys.argv[1])
data = np.asarray(img.dataobj, dtype=np.float32)
bvals = np.loadtxt(value("--bval"))
bvecs = np.loadtxt(value("--bvec"))
assert data.shape == (6, 5, 4, 7), data.shape
assert bvals.tolist() == [0, 1000, 1000, 2000, 0, 2000, 1000]
assert bvecs.shape == (3, 7)
assert json.loads(value("--json").read_text())["PhaseEncodingDirection"] == "j-"
data = data + 0.4
data[0, 0, 0, :] = -3.0
nib.save(nib.Nifti1Image(data, img.affine), out_dir / "dwi.nii.gz")
nib.save(nib.Nifti1Image(data[..., 0] / 2, img.affine), out_dir / "s0.nii.gz")
nib.save(nib.Nifti1Image(data[..., 1] * 1e-6, img.affine), out_dir / "md.nii.gz")
np.savetxt(out_dir / "dwi.bval", bvals[None], fmt="%g")
np.savetxt(out_dir / "dwi.bvec", bvecs, fmt="%.8f")
value("--report").write_text(json.dumps({
    "schemaVersion": 1, "app": "degibbs", "operation": "degibbs",
    REPORT_KEY: [
        {"role": "image", "path": str(out_dir / "dwi.nii.gz")},
        {"role": "s0", "path": str(out_dir / "s0.nii.gz")},
        {"role": "md", "path": str(out_dir / "md.nii.gz")},
        {"role": "bval", "path": str(out_dir / "dwi.bval")},
        {"role": "bvec", "path": str(out_dir / "dwi.bvec")},
    ],
}))
"""


def _dwi_descriptor() -> dict:
    desc = _degibbs_descriptor()
    desc["invocation"]["capabilities"] = [
        "input.4d-dwi",
        "input.bval",
        "input.bvec",
        "input.json-sidecar",
    ]
    desc["invocation"]["optionalArgs"].update(
        bval=["--bval", "{input:bval}"], bvec=["--bvec", "{input:bvec}"]
    )
    for role in ("bval", "bvec"):
        desc["inputs"].append(
            {**desc["inputs"][1], "role": role, "type": "neuro:gradients"}
        )
    image = desc["outputs"][0]
    image["encoding"] = "dwi-4d"
    desc["outputs"].append({**image, "role": "s0", "encoding": "intensity-image"})
    desc["outputs"].append(
        {**image, "role": "md", "encoding": "quantitative-map", "ucumUnit": "mm2/s"}
    )
    desc["outputs"].append(
        {**image, "role": "mk", "encoding": "intensity-image", "required": False}
    )
    return desc


def _dwi_profile() -> dict:
    profile = _degibbs_profile()
    profile["input"]["stream"] = "dwi-4d-series"
    profile["outputs"] = [
        {
            "role": "image",
            "product": "OR_DWI",
            "series_suffix": "_corr",
            "delivery": "source-dwi",
        },
        {
            "role": "s0",
            "product": "OR_S0",
            "series_suffix": "_s0",
            "delivery": "source-image",
        },
        {
            "role": "md",
            "product": "OR_MD",
            "series_suffix": "_md",
            "delivery": "source-quantitative",
            "valid_range": [0, 0.004],
        },
        {
            "role": "mk",
            "product": "OR_MK",
            "series_suffix": "_mk",
            "delivery": "source-image",
            "optional": True,
        },
    ]
    return profile


def _run(tmp_path, monkeypatch, images, cli_code):
    install_dir = tmp_path / "opt_app"
    _, digest = _install_fake_cli(install_dir, _dwi_descriptor(), cli_code)
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", digest)
    _patch_validate_for_tmp(monkeypatch)
    path = _write_test_profile(tmp_path, install_dir, base_profile=_dwi_profile())
    connection = RecordingConnection(images)
    webapp.process_profile(connection, {}, None, path, mrd_mod=FAKE_MRD)
    assert connection.closed
    assert not list((tmp_path / "work").glob("*"))
    series: dict[int, list] = {}
    for batch in connection.batches:
        for image in batch:
            series.setdefault(image.image_series_index, []).append(image)
    return connection, list(series.values())


@pytest.mark.parametrize("report_key", ["artifacts", "outputs"])
def test_process_profile_returns_ordered_4d_series_with_gradients(
    tmp_path: Path, monkeypatch, report_key
):
    affine = _oblique_affine()
    images = _dwi_images(affine)
    for image in images:
        _edit(
            image,
            meta={
                "InPlanePhaseEncodingDirection": "COL",
                "PhaseEncodingDirectionPositive": "0",
                "IceMiniHead": _minihead(0, (0, 0, 0)),
            },
        )
    random.Random(5).shuffle(images)
    connection, series = _run(
        tmp_path, monkeypatch, images, _DWI_CLI.replace("REPORT_KEY", repr(report_key))
    )
    assert not any(level == "ERROR" for level, _ in connection.logs), connection.logs
    assert any("optional output mk" in message for _, message in connection.logs)

    originals, corrected, s0, md = series
    assert [len(group) for group in series] == [28, 28, 4, 4]
    assert [im.getHead().image_index for im in corrected] == list(range(1, 29))
    uids = set()
    for position, (original, image) in enumerate(zip(originals, corrected)):
        index, z = divmod(position, 4)
        source = _volume(index)[:, :, z]
        assert np.array_equal(original.data[0, 0].T, source)
        expected = source.copy()
        if z == 0:
            expected[0, 0] = 0  # the CLI's negative voxel
        assert np.array_equal(image.data[0, 0].T, expected)
        assert image.data.dtype == np.uint16
        assert np.allclose(image.getHead().position, original.getHead().position)
        assert image.getHead().repetition == index

        meta = FakeMeta.deserialize(image.attribute_string)
        assert float(meta["DiffusionBValue"]) == BVALS[index]
        assert meta["OpenReconVolumeIndex"] == index
        if BVALS[index]:
            direction = np.array(meta["DiffusionGradientDirection"], dtype=float)
            assert np.allclose(direction, DIRS_LPS[index], atol=1e-6)
        else:
            assert "DiffusionGradientDirection" not in meta
        assert meta["ImageType"].endswith("\\OR_DWI")
        assert "IceMiniHead" not in meta
        uids.add(meta["OpenReconImageUID"])
        assert "IceMiniHead" in FakeMeta.deserialize(original.attribute_string)
    assert len(uids) == 28

    # A returned series is itself a valid input for the next diffusion app.
    chained = _assemble(corrected)
    assert np.array_equal(chained.bvals, BVALS)
    assert np.allclose(chained.bvecs_lps, DIRS_LPS, atol=1e-6)

    stored = np.stack([image.data[0, 0].T for image in md], axis=-1)
    slope = float(FakeMeta.deserialize(md[0].attribute_string)["RescaleSlope"])
    expected_md = (_volume(1) + 0.4) * 1e-6
    expected_md[0, 0, 0] = 0
    assert np.allclose(stored * slope, expected_md, atol=slope)

    for image in [*s0, *md]:
        meta = FakeMeta.deserialize(image.attribute_string)
        assert not dwi.DIFFUSION_META_KEYS & set(meta)
        params = json.loads(meta["OpenReconParameters"])
        assert params["diffusion"]["shells"] == {"0": 2, "1000": 3, "2000": 2}


def test_series_the_app_cannot_use_is_still_returned(tmp_path: Path, monkeypatch):
    images = _dwi_images(_oblique_affine(), gradients=False)
    connection, series = _run(tmp_path, monkeypatch, images, "raise SystemExit(1)")
    assert any(level == "ERROR" for level, _ in connection.logs)
    assert len(series) == 1
    returned = np.stack([im.data for im in series[0]])
    assert np.array_equal(returned, np.stack([im.data for im in images]))


# ---------------------------------------------------------------------------
# Profile validation and catalog audit
# ---------------------------------------------------------------------------


def test_profile_rules_for_diffusion():
    descriptor = _dwi_descriptor()
    webapp.validate_profile(_dwi_profile(), descriptor)

    profile = _dwi_profile()
    profile["input"]["stream"] = "single-magnitude-volume"
    with pytest.raises(ValueError, match="requires input.stream"):
        webapp.validate_profile(profile, descriptor)

    profile = _dwi_profile()
    profile["outputs"][0]["delivery"] = "source-image"
    with pytest.raises(ValueError, match="requires intensity-image|require each other"):
        webapp.validate_profile(profile, descriptor)

    profile = _dwi_profile()
    profile["outputs"][1]["optional"] = True
    with pytest.raises(ValueError, match="scanner.json requires it"):
        webapp.validate_profile(profile, descriptor)

    descriptor["invocation"]["capabilities"] = ["input.3d-nifti"]
    with pytest.raises(ValueError, match="capability"):
        webapp.validate_profile(_dwi_profile(), descriptor)


def test_audit_accepts_single_series_diffusion_apps():
    archive = {
        "descriptor": _dwi_descriptor(),
        "version": "0.5.20261219",
        "modelsIncluded": True,
    }
    item = classify_descriptor_for_openrecon("newdwi", archive)
    assert item["eligible_for_onboarding"], item["reasons"]
    archive["descriptor"]["invocation"]["capabilities"].append("output.qc-report")
    item = classify_descriptor_for_openrecon("newdwi", archive)
    assert item["tier"] == "tier_b"
