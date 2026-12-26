"""Tests for webapp CLIs that need several MRD volumes as named inputs."""

from __future__ import annotations

import copy
import json
import os
import time
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from builder.tests.test_openrecon_webapp import (
    FakeImage,
    FakeMeta,
    RecordingConnection,
    _degibbs_descriptor,
    _degibbs_profile,
    _install_fake_cli,
    _oblique_affine,
    _slice_volume_to_mrd,
    webapp,
)
from workflows.openrecon_webapp import render_openrecon_label, validate_rendered_label

multi_input = webapp.multi_input
PHASE = 2


class StoredImage(FakeImage):
    """FakeImage with the serialisation methods of ismrmrd.Image."""

    def serialize_into(self, write) -> None:
        head = {
            key: value.tolist() if isinstance(value, np.ndarray) else value
            for key, value in self.getHead().__dict__.items()
        }
        body = json.dumps(
            [head, self.attribute_string, self.data.dtype.str, self.data.shape]
        ).encode()
        write(len(body).to_bytes(8, "little"))
        write(body)
        write(self.data.tobytes())

    @classmethod
    def deserialize_from(cls, read) -> "StoredImage":
        head, text, dtype, shape = json.loads(read(int.from_bytes(read(8), "little")))
        size = int(np.prod(shape)) * np.dtype(dtype).itemsize
        image = cls(np.frombuffer(read(size), dtype=dtype).reshape(shape))
        stored = image.getHead()
        for key, value in head.items():
            setattr(stored, key, np.array(value) if isinstance(value, list) else value)
        image.setHead(stored)
        image.attribute_string = text
        return image


MRD = SimpleNamespace(Image=StoredImage, Meta=FakeMeta, IMTYPE_MAGNITUDE=1)

# Writes role means and shapes, and one output on the grid of the reference role.
CLI = """
import json, sys
from pathlib import Path
import nibabel as nib
import numpy as np
args = sys.argv[1:]
out_dir, report = Path(args[0]), Path(args[args.index("--report") + 1])
images = {}
for name, path in zip(args, args[1:]):
    if name.startswith("--in-"):
        images[name[5:]] = nib.load(path)
grid = images[args[args.index("--grid") + 1]]
data = {k: np.asarray(v.dataobj, dtype=float) for k, v in images.items()}
first = np.full(grid.shape[:3], data[args[args.index("--fill") + 1]].mean())
nib.save(nib.Nifti1Image(first, grid.affine), str(out_dir / "out.nii.gz"))
report.write_text(json.dumps({
    "schemaVersion": 1, "app": "degibbs", "operation": "degibbs",
    "artifacts": [{"role": "image", "path": str(out_dir / "out.nii.gz")}],
    "metrics": {
        "summary": "Left 231 ml/min \\u00b7 right 211 ml/min",
        "roles": {k: [list(v.shape), v.mean(), v.reshape(-1, v.shape[-1])[0].tolist()]
                  for k, v in data.items()},
        "args": args,
    },
}))
"""


def _volume(value: int, shape=(6, 5, 3)) -> np.ndarray:
    volume = np.full(shape, value, dtype=np.uint16)
    volume[0, 0, 0] += 1
    return volume


def _images(volume, *, image_type=1, affine=None, **header) -> list[StoredImage]:
    """MRD slices of one volume, with counters and image type set in the header."""
    keywords = {
        key: header.pop(key)
        for key in ("series_index", "measurement_uid", "description")
        if key in header
    }
    study = header.pop("study", "1.2.840.1")
    keywords["series_uid"] = f"1.2.3.{keywords.get('series_index', 3)}"
    images = []
    for source in _slice_volume_to_mrd(
        volume, _oblique_affine() if affine is None else affine, **keywords
    ):
        image = StoredImage(source.data)
        head = source.getHead()
        head.image_type = image_type
        for name, value in header.items():
            setattr(head, name, value)
        image.setHead(head)
        meta = FakeMeta.deserialize(source.attribute_string)
        if study:
            meta["StudyInstanceUID"] = study
        image.attribute_string = meta.serialize()
        images.append(image)
    return images


def _profile(roles: list[str], scans: list[dict], **input_cfg) -> dict:
    profile = _degibbs_profile()
    profile["options"] = {}
    profile["input"] = {
        "stream": "multi-role",
        "role": roles[0],
        "required_roles": roles,
        "geometry": "same-grid",
        "min_slices": 2,
        "scans": scans,
        **input_cfg,
    }
    return profile


def _descriptor(roles: list[str], options: tuple[dict, ...] = ()) -> dict:
    descriptor = _degibbs_descriptor()
    template = descriptor["inputs"][0]
    descriptor["inputs"] = [{**template, "role": role} for role in roles]
    descriptor["options"] = list(options)
    args = ["{output_dir}", "--report", "{report}", "--grid", roles[0]]
    args += ["--fill", roles[-1]]
    for role in roles:
        args += [f"--in-{role}", f"{{input:{role}}}"]
    descriptor["invocation"].update(
        args=args,
        optionalArgs={},
        optionArgs={
            o["name"]: [f"--{o['name']}", f"{{opt:{o['name']}}}"] for o in options
        },
    )
    return descriptor


@pytest.fixture
def run(tmp_path: Path, monkeypatch):
    """Run one scan through process_profile, like one scanner transaction."""
    validate = webapp.validate_profile

    def validate_tmp(profile, descriptor=None):
        patched = copy.deepcopy(profile)
        patched["install_dir"] = "/opt/degibbs"
        patched["runtime"]["workspace_root"] = "/tmp/share/degibbs"
        return validate(patched, descriptor)

    monkeypatch.setattr(webapp, "validate_profile", validate_tmp)
    monkeypatch.setattr(multi_input, "STORE_ROOT", str(tmp_path / "store"))

    def _run(profile, descriptor, images, *, metadata=None, **parameters):
        profile = copy.deepcopy(profile)
        _, digest = _install_fake_cli(tmp_path / "app", descriptor, CLI)
        monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", digest)
        profile["install_dir"] = str(tmp_path / "app")
        profile["runtime"]["workspace_root"] = str(tmp_path / "work")
        path = tmp_path / "openrecon_profile.json"
        path.write_text(json.dumps(profile), encoding="utf-8")
        connection = RecordingConnection(images)
        webapp.process_profile(
            connection, {"parameters": parameters}, metadata, path, mrd_mod=MRD
        )
        assert connection.closed
        assert not list((tmp_path / "work").glob("*"))
        return connection

    return _run


def _errors(connection) -> str:
    return "\n".join(text for level, text in connection.logs if level == "ERROR")


def _metrics(connection) -> dict:
    meta = FakeMeta.deserialize(connection.batches[-1][0].attribute_string)
    return json.loads(meta["OpenReconParameters"])["cli_metrics"]


CINE = [
    {
        "id": "cine",
        "name": "Phase and magnitude cine",
        "roles": {
            "phase": {"select": {"image_type": "phase"}, "frames": "phase"},
            "magnitude": {"select": {"image_type": "magnitude"}, "frames": "phase"},
        },
    }
]


def _cine(kind: int, base: int, series: int) -> list[StoredImage]:
    return [
        image
        for frame in range(4)
        for image in _images(
            _volume(base + 10 * frame, (6, 5, 1)),
            image_type=kind,
            series_index=series,
            phase=frame,
        )
    ]


def test_single_slice_cine_reaches_the_cli_as_4d_in_frame_order(run):
    roles = ["phase", "magnitude"]
    images = _cine(PHASE, 1000, 4) + _cine(1, 200, 3)
    np.random.default_rng(1).shuffle(images)
    connection = run(_profile(roles, CINE, min_slices=1), _descriptor(roles), images)

    assert _errors(connection) == ""
    magnitude, phase, derived = connection.batches
    # Originals come first, one series per image type, and phase stays phase.
    assert [{im.image_type for im in batch} for batch in connection.batches] == [
        {1},
        {PHASE},
        {1},
    ]
    assert len(magnitude) == len(phase) == 4 and len(derived) == 1
    assert len({b[0].image_series_index for b in connection.batches}) == 3
    metrics = _metrics(connection)["roles"]
    assert metrics["phase"][0] == metrics["magnitude"][0] == [6, 5, 1, 4]
    assert metrics["phase"][2] == [1001, 1011, 1021, 1031]
    assert metrics["magnitude"][2] == [201, 211, 221, 231]
    # The slice keeps its position and thickness.
    source = _images(_volume(0, (6, 5, 1)))[0].getHead()
    np.testing.assert_allclose(derived[0].getHead().position, source.position)
    comment = FakeMeta.deserialize(derived[0].attribute_string)["ImageComments"]
    assert "Left 231 ml/min; right 211 ml/min" in comment and comment.isascii()


def test_two_magnitude_series_are_ambiguous_but_originals_are_returned(run):
    roles = ["phase", "magnitude"]
    images = _cine(PHASE, 1000, 4) + _cine(1, 200, 3) + _cine(1, 300, 5)
    connection = run(_profile(roles, CINE, min_slices=1), _descriptor(roles), images)

    assert "more than one volume for the same phase" in _errors(connection)
    assert sum(len(batch) for batch in connection.batches) == len(images)


ASL = [
    {
        "id": "m0lc",
        "name": "M0, then label and control pairs",
        "equal_counts": ["control", "label"],
        "roles": {
            "control": {"select": {"rank": {"start": 2, "step": 2}}, "combine": "mean"},
            "label": {"select": {"rank": {"start": 1, "step": 2}}, "combine": "mean"},
            "m0": {"select": {"rank": 0}},
        },
    },
    {
        "id": "lc",
        "name": "Label and control pairs, M0 in another scan",
        "equal_counts": ["control", "label"],
        "roles": {
            "control": {"select": {"rank": {"start": 1, "step": 2}}, "combine": "mean"},
            "label": {"select": {"rank": {"step": 2}}, "combine": "mean"},
        },
    },
    {"id": "m0", "name": "M0 only", "roles": {"m0": {"combine": "mean"}}},
]


def _series(values: list[int], **header) -> list[StoredImage]:
    return [
        image
        for index, value in enumerate(values)
        for image in _images(_volume(value), repetition=index, **header)
    ]


def test_asl_repetitions_are_split_and_averaged(run):
    roles = ["control", "label", "m0"]
    profile = _profile(roles, ASL, store={"hours": 24})
    values = [900, 100, 110, 104, 116]
    connection = run(profile, _descriptor(roles), _series(values), scaninput="m0lc")
    assert _errors(connection) == ""
    means = {
        role: item[1] - 1 / 90 for role, item in _metrics(connection)["roles"].items()
    }
    assert means == pytest.approx({"control": 113, "label": 102, "m0": 900})

    # An unpaired volume means the scan is not what the operator said it was.
    broken = run(profile, _descriptor(roles), _series(values[:-1]), scaninput="m0lc")
    assert "expected equal numbers of volumes" in _errors(broken)


def test_scans_of_one_study_are_paired_and_other_studies_are_not(run, tmp_path):
    roles = ["control", "label", "m0"]
    profile = _profile(roles, ASL, store={"hours": 24})
    descriptor = _descriptor(roles)
    pairs = _series([100, 110], measurement_uid=7, series_index=2)
    first = run(profile, descriptor, pairs, scaninput="lc", sendoriginal=False)
    # Nothing to compute yet: the scan is returned even with originals turned off.
    assert _errors(first) == "" and len(first.batches) == 1
    assert "Waiting for m0" in first.logs[-1][1]

    other = run(profile, descriptor, _series([900], study="9.9.9"), scaninput="m0")
    assert "Waiting for control, label" in other.logs[-1][1]

    calibration = _series([800], measurement_uid=8, series_index=5)
    last = run(profile, descriptor, calibration, scaninput="m0")
    assert _errors(last) == ""
    means = _metrics(last)["roles"]
    assert means["m0"][1] == pytest.approx(800 + 1 / 90)
    assert means["control"][1] == pytest.approx(110 + 1 / 90)
    # The result leaves with the running scan, after its images.
    original, derived = last.batches
    assert {im.getHead().measurement_uid for im in original + derived} == {8}
    assert derived[0].image_series_index > original[0].image_series_index
    assert not any(
        study in path.as_posix()
        for study in ("1.2.840.1", "9.9.9")
        for path in (tmp_path / "store").rglob("*")
    )


def test_store_is_private_and_forgets_old_scans(run, tmp_path):
    roles = ["control", "label", "m0"]
    profile = _profile(roles, ASL, store={"hours": 1})
    descriptor = _descriptor(roles)
    run(profile, descriptor, _series([900]), scaninput="m0")
    (stored,) = (tmp_path / "store").glob("*/*.scan")
    assert stored.parent.stat().st_mode & 0o777 == 0o700
    assert stored.stat().st_mode & 0o777 == 0o600

    old = time.time() - 3700
    os.utime(stored, (old, old))
    late = run(profile, descriptor, _series([100, 110]), scaninput="lc")
    assert "Waiting for m0" in late.logs[-1][1]
    assert not stored.exists()


def test_scan_without_study_uid_is_not_stored(run, tmp_path):
    roles = ["control", "label", "m0"]
    profile = _profile(roles, ASL, store={"hours": 24})
    connection = run(
        profile, _descriptor(roles), _series([900], study=""), scaninput="m0"
    )
    assert "no StudyInstanceUID" in _errors(connection)
    assert len(connection.batches) == 1
    assert not list((tmp_path / "store").rglob("*.scan"))


PAIR = [
    {"id": "fixed", "name": "Fixed image", "roles": {"fixed": {}}},
    {"id": "moving", "name": "Moving image", "roles": {"moving": {}}},
]


@pytest.mark.parametrize("order", [("fixed", "moving"), ("moving", "fixed")])
def test_output_uses_the_reference_grid_whichever_scan_is_last(run, order):
    roles = ["fixed", "moving"]
    profile = _profile(roles, PAIR, geometry="independent", store={"hours": 24})
    shifted = _oblique_affine()
    shifted[:3, 3] += 12.0
    scans = {
        "fixed": _images(_volume(100), description="t1"),
        "moving": _images(_volume(300, (8, 7, 4)), affine=shifted, description="t2"),
    }
    for role in order:
        last = run(profile, _descriptor(roles), scans[role], scaninput=role)
        assert _errors(last) == ""
    derived = last.batches[-1]
    assert len(derived) == 3
    for image, source in zip(derived, scans["fixed"]):
        assert image.data.shape[-2:] == (5, 6)
        np.testing.assert_allclose(
            image.getHead().position, source.getHead().position, atol=1e-4
        )
    comment = FakeMeta.deserialize(derived[0].attribute_string)["ImageComments"]
    assert "fixed=t1, moving=t2" in comment


def test_optional_scans_extend_the_result_when_they_arrive(run):
    slabs = ["slab1", "slab2", "slab3"]
    scans = [{"id": s, "name": s.title(), "roles": {s: {}}} for s in slabs]
    profile = _profile(
        slabs[:1],
        scans,
        geometry="independent",
        store={"hours": 24},
        optional_roles=slabs[1:],
    )
    descriptor = _descriptor(slabs[:1])
    template = descriptor["inputs"][0]
    for slab in slabs[1:]:
        descriptor["inputs"].append({**template, "role": slab, "required": False})
        descriptor["invocation"]["optionalArgs"][slab] = [
            f"--in-{slab}",
            f"{{input:{slab}}}",
        ]
    used = []
    for number, slab in enumerate(["slab3", "slab1", "slab2"], start=1):
        last = run(profile, descriptor, _images(_volume(100 * number)), scaninput=slab)
        assert _errors(last) == ""
        used.append(sorted(_metrics(last)["roles"]) if number > 1 else [])
    # The first scan has to wait for the required slab; each later one adds to it.
    assert used == [[], ["slab1", "slab3"], ["slab1", "slab2", "slab3"]]


def test_same_grid_apps_reject_a_moved_volume(run):
    roles = ["fixed", "moving"]
    profile = _profile(roles, PAIR, store={"hours": 24})
    moved = _oblique_affine()
    moved[:3, 3] += 0.5
    run(profile, _descriptor(roles), _images(_volume(1)), scaninput="fixed")
    connection = run(
        profile,
        _descriptor(roles),
        _images(_volume(2), affine=moved),
        scaninput="moving",
    )
    assert "not on the same voxel grid" in _errors(connection)


def _number(name: str, default) -> dict:
    return {"name": name, "type": "number", "default": default, "minimum": 0}


def test_options_come_from_each_scan_header_and_required_roles_follow_the_mode(run):
    roles = ["pdw", "mtw", "t1w"]
    scans = [{"id": r, "name": r, "roles": {r: {}}} for r in roles]
    mode = {
        "name": "mode",
        "type": "string",
        "default": "mtsat",
        "enum": ["mtsat", "mtr"],
    }
    descriptor = _descriptor(roles, (mode, _number("pdFlip", 0), _number("t1Tr", 0)))
    descriptor["inputs"][2]["required"] = False
    descriptor["invocation"]["args"] = descriptor["invocation"]["args"][:-2]
    descriptor["invocation"]["args"][6] = "mtw"
    descriptor["invocation"]["optionalArgs"] = {"t1w": ["--in-t1w", "{input:t1w}"]}
    profile = _profile(
        roles,
        scans,
        store={"hours": 24},
        header_options={
            "pdFlip": {"role": "pdw", "parameter": "flipAngle_deg"},
            "t1Tr": {"role": "t1w", "parameter": "TR"},
        },
        required_roles={
            "option": "mode",
            "values": {"mtsat": roles, "mtr": ["pdw", "mtw"]},
        },
    )
    profile["options"] = {
        "mode": {
            "expose": {
                "id": "mode",
                "label": "Mode",
                "type": "choice",
                "default": "mtsat",
                "values": [{"id": "mtsat", "name": "a"}, {"id": "mtr", "name": "b"}],
            }
        }
    }

    def header(tr, flip):
        parameters = SimpleNamespace(TR=[tr], flipAngle_deg=[flip])
        return SimpleNamespace(sequenceParameters=parameters)

    def scan(role, value, tr, flip, **kw):
        return run(
            profile,
            descriptor,
            _images(_volume(value)),
            metadata=header(tr, flip),
            scaninput=role,
            **kw,
        )

    scan("pdw", 300, 28.0, 6.0)
    ratio = scan("mtw", 200, 28.0, 6.0, mode="mtr")
    assert set(_metrics(ratio)["roles"]) == {"pdw", "mtw"}
    full = scan("t1w", 500, 18.0, 20.0)
    args = _metrics(full)["args"]
    assert set(_metrics(full)["roles"]) == set(roles)
    assert args[args.index("--pdFlip") + 1] == "6.0"
    assert args[args.index("--t1Tr") + 1] == "18.0"


def test_empty_default_of_a_numeric_option_means_unset():
    descriptor = _descriptor(["image"], (_number("venc", ""),))
    command = {"inputs": {"image": "a"}, "output_dir": "o", "report_path": "r"}
    assert "--venc" not in webapp.expand_scanner_command(descriptor, **command)
    argv = webapp.expand_scanner_command(descriptor, **command, options={"venc": 80})
    assert argv[-2:] == ["--venc", "80"]


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"scans": PAIR[:1]}, "disagree on"),
        ({"store": None}, "input.store is required"),
        ({"store": {"hours": 48}}, "input.store.hours"),
        ({"store": {"hours": 1, "root": "/tmp/x"}}, "input.store"),
        ({"role": "other"}, "sets the output grid"),
        ({"optional_roles": ["moving"]}, "input.optional_roles"),
        ({"optional_roles": ["third"]}, "disagree on"),
        ({"geometry": "any"}, "input.geometry"),
        ({"min_slices": 0}, "min_slices"),
        (
            {
                "scans": [
                    *PAIR[:1],
                    {**PAIR[1], "roles": {"moving": {"select": {"x": 1}}}},
                ]
            },
            "select accepts",
        ),
    ],
)
def test_invalid_multi_role_profiles_are_rejected(change, message):
    base = {"geometry": "independent", "store": {"hours": 24}}
    webapp.validate_profile(_profile(["fixed", "moving"], PAIR, **base))
    with pytest.raises(ValueError, match=message):
        webapp.validate_profile(
            _profile(["fixed", "moving"], **{"scans": PAIR, **base, **change})
        )


def test_descriptor_input_that_the_profile_leaves_out_is_rejected():
    profile = _profile(["phase", "magnitude"], CINE, min_slices=1)
    descriptor = _descriptor(["phase", "magnitude", "mask"])
    with pytest.raises(ValueError, match="mask"):
        webapp.validate_profile(profile, descriptor)


def test_label_asks_what_the_scan_contains_only_when_there_is_a_choice():
    pair = _profile(
        ["fixed", "moving"], PAIR, geometry="independent", store={"hours": 24}
    )
    label = render_openrecon_label(pair)
    assert validate_rendered_label(label) == []
    (parameter,) = [p for p in label["parameters"] if p["id"] == "scaninput"]
    assert [v["id"] for v in parameter["values"]] == ["fixed", "moving"]
    cine = render_openrecon_label(_profile(["phase", "magnitude"], CINE, min_slices=1))
    assert "scaninput" not in [p["id"] for p in cine["parameters"]]


def test_store_round_trip_with_real_ismrmrd_images(tmp_path: Path, monkeypatch):
    ismrmrd = pytest.importorskip("ismrmrd")
    image = ismrmrd.Image.from_array(
        np.arange(30, dtype=np.uint16).reshape(1, 1, 5, 6), transpose=False
    )
    image.attribute_string = "<ismrmrdMeta/>"
    monkeypatch.setattr(multi_input, "STORE_ROOT", str(tmp_path / "store"))
    store = multi_input._StudyStore({"store": {"hours": 1}}, "app", "1.2")
    store.save("fixed", ["fixed"], [image, image], {"header": {"TR": 5.0}})
    ((head, loaded),) = store.load(["fixed"], ismrmrd)
    assert head["header"] == {"TR": 5.0} and len(loaded) == 2
    np.testing.assert_array_equal(loaded[1].data, image.data)
    assert loaded[1].attribute_string == image.attribute_string


# One scan whose content follows the CLI's mode, with timing from the protocol.


def _choice(name: str, values: list[str]) -> dict:
    return {
        "expose": {
            "id": name,
            "label": name,
            "type": "choice",
            "default": values[0],
            "values": [{"id": value, "name": value} for value in values],
        }
    }


def _derived(quantity: str, modes: list[str], **extra) -> dict:
    return {"derive": quantity, "when": {"mode": modes}, **extra}


def _field_map() -> tuple[dict, dict]:
    roles = ["primary", "second"]
    mode = {
        "name": "mode",
        "type": "string",
        "default": "b0",
        "enum": ["b0", "afi"],
    }
    descriptor = _descriptor(
        roles, (mode, *(_number(n, 0) for n in ("deltaTe", "tr1", "tr2")))
    )
    magnitude = {"image_type": "magnitude"}
    scans = [
        {
            "id": "phasediff",
            "name": "Field map",
            "roles": {
                "primary": {"select": {"image_type": "phase"}},
                "second": {"select": magnitude, "combine": "first"},
            },
        },
        {
            "id": "afi",
            "name": "AFI",
            "roles": {
                "primary": {"select": {**magnitude, "rank": 0}},
                "second": {"select": {**magnitude, "rank": 1}},
            },
        },
    ]
    profile = _profile(
        roles,
        scans,
        scan_option={"option": "mode", "values": {"b0": "phasediff", "afi": "afi"}},
    )
    entered = {
        "id": "deltate",
        "label": "Delta TE",
        "type": "double",
        "default": 0.0,
        "minimum": 0.0,
        "maximum": 100.0,
    }
    tr = "repetition_time_ms"
    profile["options"] = {
        "mode": _choice("mode", ["b0", "afi"]),
        "deltaTe": _derived("echo_time_difference_ms", ["b0"], expose=entered),
        "tr1": _derived(tr, ["afi"]),
        "tr2": _derived(tr, ["afi"], role="second"),
    }
    return profile, descriptor


def _sequence(**parameters) -> SimpleNamespace:
    return SimpleNamespace(sequenceParameters=SimpleNamespace(**parameters))


def _arguments(connection) -> dict[str, str]:
    args = _metrics(connection)["args"]
    return dict(zip(args, args[1:]))


def test_mode_selects_the_scan_layout_and_which_timing_is_read(run):
    profile, descriptor = _field_map()
    echoes = [
        *_images(_volume(300), series_index=2, contrast=0),
        *_images(_volume(200), series_index=2, contrast=1),
    ]
    phase = _images(_volume(2048), image_type=PHASE, series_index=3)
    header = _sequence(TE=[4.92, 7.38])
    b0 = _arguments(run(profile, descriptor, [*echoes, *phase], metadata=header))
    assert (b0["--mode"], b0["--deltaTe"]) == ("b0", "2.46")
    assert b0["--tr1"] == "0"  # The default, because the mode does not use it.

    header = _sequence(TR=[20.0, 100.0])
    connection = run(profile, descriptor, echoes, metadata=header, mode="afi")
    afi = _arguments(connection)
    assert (afi["--tr1"], afi["--tr2"]) == ("20.0", "100.0")
    assert afi["--deltaTe"] == "0"
    means = {k: round(v[1]) for k, v in _metrics(connection)["roles"].items()}
    assert means == {"primary": 300, "second": 200}

    assert "scaninput" not in [
        parameter["id"] for parameter in render_openrecon_label(profile)["parameters"]
    ]


def test_echo_time_difference_needs_exactly_two_echo_times(run):
    profile, descriptor = _field_map()
    images = [
        *_images(_volume(300), series_index=2),
        *_images(_volume(2048), image_type=PHASE, series_index=3),
    ]
    missing = run(profile, descriptor, images)
    assert "two echo times" in _errors(missing)
    assert "'Delta TE'" in _errors(missing)
    assert len(missing.batches) == 2  # Both originals still go back.
    three = run(profile, descriptor, images, metadata=_sequence(TE=[2.0, 4.0, 6.0]))
    assert "two echo times" in _errors(three)
    entered = run(profile, descriptor, images, deltate=2.46)
    assert _arguments(entered)["--deltaTe"] == "2.46"

    # Rounded echo times recorded with the images are used without a protocol list.
    for image, echo in zip(images, [4.92] * 3 + [7.38] * 3):
        meta = FakeMeta.deserialize(image.attribute_string)
        meta["EchoTime"] = str(echo)
        image.attribute_string = meta.serialize()
    assert _arguments(run(profile, descriptor, images))["--deltaTe"] == "2.46"


def test_complex_echoes_reach_the_cli_as_two_series_with_their_echo_times(run):
    roles = ["image", "phase"]
    times = {"name": "times", "type": "string", "default": "auto"}
    descriptor = _descriptor(roles, (times,))
    scans = [
        {
            "id": "megre",
            "name": "Multi-echo GRE",
            "equal_counts": roles,
            "roles": {
                "image": {"select": {"image_type": "magnitude"}, "frames": "contrast"},
                "phase": {"select": {"image_type": "phase"}, "frames": "contrast"},
            },
        }
    ]
    profile = _profile(roles, scans)
    label = {"id": "times", "label": "Echo times", "type": "string", "default": "auto"}
    profile["options"] = {"times": {"derive": "echo_times_ms", "expose": label}}
    images = []
    for echo in (2, 0, 1):
        images += _images(_volume(100 * (echo + 1)), series_index=2, contrast=echo)
        images += _images(
            _volume(1000 + echo), image_type=PHASE, series_index=3, contrast=echo
        )
    header = _sequence(TE=[2.38, 4.76, 7.14])
    connection = run(profile, descriptor, images, metadata=header)
    assert _arguments(connection)["--times"] == "2.38,4.76,7.14"
    received = _metrics(connection)["roles"]
    assert received["image"][2] == [101.0, 201.0, 301.0]
    assert received["phase"][2] == [1001.0, 1002.0, 1003.0]
    # The originals come back by echo and slice, although they arrived otherwise.
    for batch in connection.batches[:2]:
        heads = [image.getHead() for image in batch]
        assert [head.image_index for head in heads] == list(range(1, 10))
        places = [(head.contrast, head.slice) for head in heads]
        assert places == [(echo, k) for echo in range(3) for k in range(3)]

    wrong = run(profile, descriptor, images, metadata=header, times="2.38,4.76")
    assert "2 values were entered in 'Echo times' for 3 frames" in _errors(wrong)


def test_invalid_scan_options_and_derived_options_are_rejected():
    profile, descriptor = _field_map()
    webapp.validate_profile(profile, descriptor)

    def rejected(message, change):
        broken = copy.deepcopy(profile)
        change(broken)
        with pytest.raises(ValueError, match=message):
            webapp.validate_profile(broken, descriptor)

    values = {"b0": "phasediff", "afi": "phasediff"}
    rejected(
        "every scan must be used",
        lambda p: p["input"]["scan_option"].update(values=values),
    )
    rejected(
        "scan_option cannot be combined",
        lambda p: p["input"].update(store={"hours": 24}),
    )
    rejected("exposed choice", lambda p: p["options"].update(mode={"fixed": "b0"}))
    rejected("role must be one of", lambda p: p["options"]["tr2"].update(role="mask"))

    def store_only(changed):
        del changed["input"]["scan_option"]
        changed["input"]["store"] = {"hours": 24}

    rejected("'derive' cannot be combined", store_only)


def _opposite_pair(**input_cfg) -> tuple[dict, dict]:
    roles = ["first", "second"]
    axis = {"name": "peDir", "type": "string", "default": "j", "enum": ["i", "j"]}
    scans = [
        {"id": role, "name": role, "roles": {role: {"combine": "first-b0"}}}
        for role in roles
    ]
    profile = _profile(
        roles,
        scans,
        store={"hours": 24, "consume": True},
        opposite_phase_encoding={"roles": roles, "option": "peDir"},
        **input_cfg,
    )
    profile["options"] = {"peDir": _choice("pedir", ["j", "i"])}
    profile["outputs"][0].update(input_role="second", input_range=256)
    return profile, _descriptor(roles, (axis,))


def _epi(values, *, bvalues=None, series_index=3, **meta) -> list[StoredImage]:
    """An EPI scan of a few volumes with phase-encoding metadata."""
    images = _series(values, series_index=series_index, description=f"s{series_index}")
    for image in images:
        stored = FakeMeta.deserialize(image.attribute_string)
        for key, value in meta.items():
            stored[key] = value
        if bvalues is not None:
            stored["DiffusionBValue"] = bvalues[image.getHead().repetition]
        image.attribute_string = stored.serialize()
    return images


AP = {"InPlanePhaseEncodingDirection": "COL", "PhaseEncodingDirectionPositive": 1}
PA = {**AP, "PhaseEncodingDirectionPositive": 0}


def test_corrected_image_belongs_to_its_own_scan_at_its_own_scale(run):
    profile, descriptor = _opposite_pair()
    first = _epi([100], TotalReadoutTime=0.05, **AP)
    run(profile, descriptor, first, scaninput="first")
    second = _epi([356], series_index=4, TotalReadoutTime=0.05, **PA)
    last = run(profile, descriptor, second, scaninput="second")
    assert _errors(last) == ""
    derived = last.batches[-1]
    meta = FakeMeta.deserialize(derived[0].attribute_string)
    assert meta["SeriesDescription"].startswith("s4")
    assert int(meta["PhaseEncodingDirectionPositive"]) == 0
    assert "not checked" not in meta["ImageComments"]
    # The fake CLI returns the mean, 356.01 of an input range of 100 to 357.
    expected = round((356 + 1 / 90) * 257 / 256 + 100)
    assert {int(v) for image in derived for v in np.unique(image.data)} == {expected}


@pytest.mark.parametrize("order", [("first", "second"), ("second", "first")])
def test_header_of_the_output_does_not_depend_on_the_order_of_the_scans(run, order):
    profile, descriptor = _opposite_pair()
    scans = {
        "first": _epi([100], **AP),
        "second": _epi([300], series_index=4, **PA),
    }
    for role in order:
        last = run(profile, descriptor, scans[role], scaninput=role)
    meta = FakeMeta.deserialize(last.batches[-1][0].attribute_string)
    assert meta["SeriesDescription"].startswith("s4")


@pytest.mark.parametrize(
    ("second", "message"),
    [
        (AP, "same phase-encoding direction"),
        ({**PA, "InPlanePhaseEncodingDirection": "ROW"}, "along image axis 'i'"),
        ({**PA, "TotalReadoutTime": 0.08}, "different total readout times"),
        # Every known value counts, also when another one is missing.
        (
            {"InPlanePhaseEncodingDirection": "COL", "TotalReadoutTime": 0.08},
            "different total readout times",
        ),
    ],
)
def test_scans_that_are_no_opposite_pair_are_refused(run, second, message):
    profile, descriptor = _opposite_pair()
    first = _epi([100], TotalReadoutTime=0.05, **AP)
    run(profile, descriptor, first, scaninput="first")
    scan = _epi([300], series_index=4, **second)
    last = run(profile, descriptor, scan, scaninput="second")
    assert message in _errors(last)
    assert len(last.batches) == 1  # The originals


def test_pair_without_direction_metadata_says_so_and_a_copy_is_refused(run):
    profile, descriptor = _opposite_pair()
    run(profile, descriptor, _epi([100]), scaninput="first")
    copied = run(profile, descriptor, _epi([100]), scaninput="second")
    assert "hold the same images" in _errors(copied)
    run(profile, descriptor, _epi([100]), scaninput="first")
    last = run(profile, descriptor, _epi([300]), scaninput="second")
    comment = FakeMeta.deserialize(last.batches[-1][0].attribute_string)
    assert (
        "phase-encoding axis, direction, readout time not in all images and not checked"
        in comment["ImageComments"]
    )


def test_every_slice_counts_for_the_phase_encoding(run):
    profile, descriptor = _opposite_pair()
    run(profile, descriptor, _epi([100], **AP), scaninput="first")
    mixed = _epi([300], **PA)
    mixed[1:] = _epi([300], **AP)[1:]
    last = run(profile, descriptor, mixed, scaninput="second")
    assert "slices of input 'second' disagree on their phase-encoding direction" in (
        _errors(last)
    )


def test_values_that_some_slices_lack_are_checked_but_reported(run):
    profile, descriptor = _opposite_pair()
    partial = _epi([100], **AP)
    partial[1:] = _epi([100])[1:]
    run(profile, descriptor, partial, scaninput="first")
    same = run(profile, descriptor, _epi([300], **AP), scaninput="second")
    assert "same phase-encoding direction" in _errors(same)
    invalid = _epi([300], **PA)
    invalid[1:] = _epi([300], **{**PA, "PhaseEncodingDirectionPositive": 2})[1:]
    last = run(profile, descriptor, invalid, scaninput="second")
    comment = FakeMeta.deserialize(last.batches[-1][0].attribute_string)
    assert (
        "phase-encoding axis, direction, readout time not in all images"
        in (comment["ImageComments"])
    )


@pytest.mark.parametrize("linked", ["store", "study"])
def test_a_linked_store_is_neither_read_nor_emptied(run, tmp_path, linked):
    profile, descriptor = _opposite_pair()
    run(profile, descriptor, _epi([100], **AP), scaninput="first")
    (scan,) = (tmp_path / "store").rglob("*.scan")
    directory = scan.parent if linked == "study" else tmp_path / "store"
    victim = tmp_path / "victim"
    directory.rename(victim)
    directory.symlink_to(victim, target_is_directory=True)
    old = victim / "old.scan"
    old.write_bytes(b"{}")
    os.utime(old, (0, 0))
    last = run(profile, descriptor, _epi([300], **PA), scaninput="second")
    assert "must not be a symlink" in _errors(last)
    assert old.exists() and len(list(victim.rglob("*.scan"))) == 2


def test_a_store_that_others_can_change_is_refused(run, tmp_path):
    profile, descriptor = _opposite_pair()
    run(profile, descriptor, _epi([100], **AP), scaninput="first")
    (scan,) = (tmp_path / "store").rglob("*.scan")
    os.utime(scan, (0, 0))
    for path in (scan.parent, tmp_path / "store"):
        path.chmod(0o777)
        last = run(profile, descriptor, _epi([300], **PA), scaninput="second")
        assert "can be changed by other users" in _errors(last)
        assert scan.exists()
        path.chmod(0o700)


def test_a_store_planted_before_the_first_scan_is_refused(run, tmp_path):
    profile, descriptor = _opposite_pair()
    (tmp_path / "store").mkdir()
    (tmp_path / "store").chmod(0o777)
    last = run(profile, descriptor, _epi([100], **AP), scaninput="first")
    assert "can be changed by other users" in _errors(last)
    assert not list((tmp_path / "store").iterdir())


def test_every_averaged_volume_counts_for_the_pair(run):
    profile, descriptor = _opposite_pair()
    profile["input"]["scans"][0]["roles"]["first"]["combine"] = "mean"
    for change, message in (
        (PA, "slices of input 'first' disagree on their phase-encoding direction"),
        ({**AP, "RescaleSlope": "3.0"}, "different intensity scales"),
    ):
        images = _epi([100, 110], **AP)
        images[3:] = _epi([100, 110], **change)[3:]
        run(profile, descriptor, images, scaninput="first")
        last = run(profile, descriptor, _epi([300], **PA), scaninput="second")
        assert message in _errors(last)


def test_a_refused_scan_is_not_used_for_the_next_pair(run, tmp_path):
    profile, descriptor = _opposite_pair()
    run(profile, descriptor, _epi([100], **AP), scaninput="first")
    refused = run(profile, descriptor, _epi([200], **AP), scaninput="second")
    assert "same phase-encoding direction" in _errors(refused)
    # The first scan still waits, so the second one can simply be repeated.
    assert [p.name for p in (tmp_path / "store").rglob("*.scan")] == ["first.scan"]
    new = run(profile, descriptor, _epi([300], **PA), scaninput="first")
    assert "Waiting for second" in new.logs[-1][1]


def test_a_scan_that_arrives_during_a_run_is_kept(run, tmp_path, monkeypatch):
    profile, descriptor = _opposite_pair()
    run(profile, descriptor, _epi([100], **AP), scaninput="first")
    finish = multi_input.MultiInput.finish

    def replaced_meanwhile(self):
        (path,) = (tmp_path / "store").rglob("*.scan")
        newer = path.with_suffix(".new")
        newer.write_bytes(path.read_bytes())
        os.replace(newer, path)
        finish(self)

    monkeypatch.setattr(multi_input.MultiInput, "finish", replaced_meanwhile)
    last = run(profile, descriptor, _epi([300], **PA), scaninput="second")
    assert _errors(last) == ""
    assert len(list((tmp_path / "store").rglob("*.scan"))) == 1


def test_a_used_pair_is_not_mixed_with_the_next_one(run, tmp_path):
    profile, descriptor = _opposite_pair()
    run(profile, descriptor, _epi([100], **AP), scaninput="first")
    run(profile, descriptor, _epi([300], **PA), scaninput="second")
    assert not list((tmp_path / "store").rglob("*.scan"))
    third = run(profile, descriptor, _epi([110], **AP), scaninput="first")
    assert "Waiting for second" in third.logs[-1][1] and len(third.batches) == 1


def test_b0_volume_is_found_by_its_b_value_also_after_storage(run):
    profile, descriptor = _opposite_pair()
    diffusion = _epi([500, 100, 510], bvalues=[1000, 0, 1000], **AP)
    run(profile, descriptor, diffusion, scaninput="first")
    last = run(profile, descriptor, _epi([300, 310], **PA), scaninput="second")
    assert _errors(last) == ""
    roles = _metrics(last)["roles"]
    assert roles["first"][1] == pytest.approx(100 + 1 / 90)
    assert roles["second"][1] == pytest.approx(300 + 1 / 90)

    # Gradient directions are not needed, so an unknown frame for them does not matter.
    framed = _epi([500, 100], bvalues=[1000, 0], DiffusionGradientFrame="FSL", **AP)
    assert _errors(run(profile, descriptor, framed, scaninput="first")) == ""

    weighted = _epi([500, 510], bvalues=[1000, 1000], **AP)
    assert "None of the 2 diffusion volumes has b=0" in _errors(
        run(profile, descriptor, weighted, scaninput="first")
    )
    two = _epi([100], **AP) + _epi([200], series_index=9, **AP)
    assert "Expected one diffusion series" in _errors(
        run(profile, descriptor, two, scaninput="first")
    )


def test_b0_volume_is_found_in_the_table_of_a_stored_scan(run):
    profile, descriptor = _opposite_pair()
    header = "<h><diffusionDimension>repetition</diffusionDimension>{}</h>".format(
        "".join(f"<diffusion><bvalue>{b}</bvalue></diffusion>" for b in (1000, 0))
    )
    run(
        profile,
        descriptor,
        _epi([500, 100], **AP),
        metadata=header,
        scaninput="first",
    )
    last = run(profile, descriptor, _epi([300], **PA), scaninput="second")
    assert _errors(last) == ""
    assert _metrics(last)["roles"]["first"][1] == pytest.approx(100 + 1 / 90)


def test_scans_of_different_scale_are_refused_before_the_cli_runs(run, monkeypatch):
    profile, descriptor = _opposite_pair()
    run(profile, descriptor, _epi([100], RescaleType="A", **AP), scaninput="first")
    with monkeypatch.context() as patched:
        patched.setattr(webapp, "run_webapp_cli", None)
        for other in ({"RescaleSlope": "1.0"}, {"RescaleType": "B"}):
            scan = _epi([300], **other, **PA)
            last = run(profile, descriptor, scan, scaninput="second")
            assert "different intensity scales" in _errors(last)
            assert len(last.batches) == 1
    same = _epi([300], RescaleSlope="2.0000001", **PA)
    assert _errors(run(profile, descriptor, same, scaninput="second")) == ""


def test_invalid_opposite_pair_profiles_are_rejected():
    profile, descriptor = _opposite_pair()
    webapp.validate_profile(profile, descriptor)

    def rejected(message, change):
        broken = copy.deepcopy(profile)
        change(broken)
        with pytest.raises(ValueError, match=message):
            webapp.validate_profile(broken, descriptor)

    pair = profile["input"]["opposite_phase_encoding"]
    for names in (["first"], ["first", "x"], ["first", "second", "second"]):
        rejected(
            "needs two input roles",
            lambda p, r=names: p["input"].update(
                opposite_phase_encoding={**pair, "roles": r}
            ),
        )
    rejected(
        "must be a profile option",
        lambda p: p["input"].update(opposite_phase_encoding={**pair, "option": "x"}),
    )
    descriptor["options"][0]["enum"].append("auto")
    rejected(
        "values all start with i or j",
        lambda p: p["options"].update(peDir=_choice("pedir", ["j", "auto"])),
    )
    free_text = {"id": "pedir", "label": "Axis", "type": "string", "default": "j"}
    rejected(
        "values all start with i or j",
        lambda p: p["options"].update(
            peDir={"expose": {**free_text, "information": "Axis"}}
        ),
    )
    rejected(
        "values all start with i or j|default",
        lambda p: p["options"]["peDir"]["expose"].update(default="auto"),
    )
    rejected(
        "input_role must be",
        lambda p: p["input"].update(
            required_roles={
                "option": "peDir",
                "values": {"j": ["first", "second"], "i": ["first"]},
            }
        ),
    )
    rejected("consume", lambda p: p["input"]["store"].update(consume="yes"))
    rejected("input_role must be", lambda p: p["outputs"][0].update(input_role="x"))
    rejected("input_range must be", lambda p: p["outputs"][0].update(input_range=0))
    rejected(
        "require input.stream",
        lambda p: p["outputs"][0].update(delivery="source-label"),
    )


# ---------------------------------------------------------------------------
# AURORA & GlioMODA OpenRecon contracts (Round 1: explicit scan sets, all 24
# arrival orders, contrast checks, study/patient isolation, scan replacement,
# report provenance & warnings, CLI/alignment errors, and zero-lesion outputs)
# ---------------------------------------------------------------------------

_TUMOUR_CONTRACT_CLI = """
import json, os, sys
from pathlib import Path
import nibabel as nib
import numpy as np

args = sys.argv[1:]
app = Path(sys.argv[0]).name
t1c_path = args[0]
out_dir = Path(args[1])
report = Path(args[args.index("--report") + 1])

if os.environ.get("FAKE_CLI_FAIL_MSG"):
    report_err = os.environ.get("FAKE_CLI_REPORT_ERROR", "")
    if report_err:
        report.write_text(
            json.dumps({"schemaVersion": 1, "app": app, "error": report_err}),
            encoding="utf-8",
        )
    sys.stderr.write(os.environ["FAKE_CLI_FAIL_MSG"] + "\\n")
    sys.exit(2)

t1c = nib.load(t1c_path)
skull_strip = args[args.index("--skull-strip") + 1] if "--skull-strip" in args else "synthstrip"
sequences_arg = args[args.index("--sequences") + 1] if "--sequences" in args else "auto"

present = ["t1c"]
input_means = {"t1c": float(np.asarray(t1c.dataobj, dtype=float).mean())}
for role in ("t2f", "t1n", "t2w"):
    if f"--{role}" in args:
        present.append(role)
        vol = nib.load(args[args.index(f"--{role}") + 1])
        input_means[role] = float(np.asarray(vol.dataobj, dtype=float).mean())

# Mirror webapps --sequences enforcement: explicit set refuses mismatch.
if app == "gliomoda" and sequences_arg != "auto":
    expected = sequences_arg.split("-")
    if set(present) != set(expected):
        sys.stderr.write(
            f"Requested --sequences {sequences_arg} but received {present}\\n"
        )
        sys.exit(2)

# Zero lesions is a valid clinical result: write an all-zero segmentation mask.
seg = np.zeros(t1c.shape[:3], dtype=np.uint8)
if os.environ.get("FAKE_CLI_NONZERO_SEG") == "1":
    seg[1:3, 1:3, 1] = 1
seg_path = out_dir / "segmentation.nii.gz"
nib.save(nib.Nifti1Image(seg, t1c.affine), str(seg_path))
artifacts = [{"role": "segmentation", "path": str(seg_path)}]

if skull_strip != "none":
    mask = np.ones(t1c.shape[:3], dtype=np.uint8)
    mask_path = out_dir / "brain_mask.nii.gz"
    nib.save(nib.Nifti1Image(mask, t1c.affine), str(mask_path))
    artifacts.append({"role": "brain_mask", "path": str(mask_path)})

cli_warnings = json.loads(os.environ.get("FAKE_CLI_WARNINGS", "[]"))
qc_payload = {
    "model": "-".join(present) if app == "gliomoda" else "t1c-o_best",
    "channels": present,
    "sequences": "-".join(present),
    "requested_sequences": sequences_arg,
    "preprocessed": True,
    "skull_strip": skull_strip,
    "output_grid": "native",
    "lesion_count": 1 if os.environ.get("FAKE_CLI_NONZERO_SEG") == "1" else 0,
    "warnings": cli_warnings,
    "args": args,
}
qc_path = out_dir / "qc-report.json"
qc_path.write_text(json.dumps(qc_payload), encoding="utf-8")
artifacts.append({"role": "qc-report", "path": str(qc_path)})
report.write_text(
    json.dumps({
        "schemaVersion": 1,
        "app": app,
        "operation": "segment",
        "artifacts": artifacts,
        "metrics": {
            "channels": present,
            "sequences": sequences_arg,
            "input_means": input_means,
            "args": args,
        },
    }),
    encoding="utf-8",
)
"""


def _aurora_contract_descriptor() -> dict:
    return {
        "schemaVersion": 1,
        "app": "aurora",
        "operation": "segment",
        "version": "0.2.20261225",
        "target": "linux-x64",
        "executable": "aurora",
        "archiveLayout": "single-top-dir",
        "displayName": "AURORA Metastases",
        "description": "Brain metastasis segmentation on T1c MRI",
        "notices": ["LICENSE", "NOTICE"],
        "selfCheck": {"args": ["self-check"], "minFreeRamMiB": 4096},
        "invocation": {
            "args": [
                "{input:t1c}",
                "{output_dir}",
                "--offline",
                "--threads",
                "{threads}",
                "--report",
                "{report}",
            ],
            "optionArgs": {
                "threshold": ["--threshold", "{opt:threshold}"],
                "preprocess": ["--preprocess", "{opt:preprocess}"],
                "skullStrip": ["--skull-strip", "{opt:skullStrip}"],
            },
            "timeoutSecs": 1800,
            "capabilities": ["input.3d-nifti", "output.qc-report"],
            "reportFlag": "--report",
        },
        "inputs": [{"role": "t1c", "required": True}],
        "options": [
            {
                "name": "threshold",
                "type": "number",
                "minimum": 0.05,
                "maximum": 0.95,
                "default": 0.5,
            },
            {
                "name": "preprocess",
                "type": "string",
                "enum": ["auto", "always", "never"],
                "default": "auto",
            },
            {
                "name": "skullStrip",
                "type": "string",
                "enum": ["synthstrip", "bet", "mindgrab", "none"],
                "default": "synthstrip",
            },
        ],
        "outputs": [
            {
                "role": "segmentation",
                "encoding": "label-map",
                "gridMode": "source-slices",
                "gridCheck": "exact-input",
                "requireNonzeroVoxels": False,
                "allowEmptyMask": True,
            },
            {
                "role": "brain_mask",
                "encoding": "label-map",
                "gridMode": "source-slices",
                "gridCheck": "exact-input",
                "required": False,
            },
            {
                "role": "qc-report",
                "encoding": "qc-report",
                "seriesDescription": "AURORA QC report",
                "gridMode": "none",
                "gridCheck": "none",
                "required": False,
            },
        ],
    }


def _gliomoda_contract_descriptor() -> dict:
    desc = _aurora_contract_descriptor()
    desc["app"] = "gliomoda"
    desc["version"] = "0.3.20261225"
    desc["executable"] = "gliomoda"
    desc["displayName"] = "GlioMODA Glioma"
    desc["invocation"]["optionalArgs"] = {
        role: [f"--{role}", f"{{input:{role}}}"] for role in ("t2f", "t1n", "t2w")
    }
    desc["invocation"]["optionArgs"] = {
        "mirror": {"false": ["--no-mirror"]},
        "preprocess": ["--preprocess", "{opt:preprocess}"],
        "sequences": ["--sequences", "{opt:sequences}"],
        "skullStrip": ["--skull-strip", "{opt:skullStrip}"],
    }
    desc["inputs"] = [
        {"role": "t1c", "required": True},
        {"role": "t2f", "required": False},
        {"role": "t1n", "required": False},
        {"role": "t2w", "required": False},
    ]
    desc["options"] = [
        {"name": "mirror", "type": "boolean", "default": False},
        {
            "name": "preprocess",
            "type": "string",
            "enum": ["auto", "always", "never"],
            "default": "auto",
        },
        {
            "name": "sequences",
            "type": "string",
            "enum": [
                "auto",
                "t1c",
                "t1c-t2f",
                "t1c-t1n",
                "t1c-t2w",
                "t1c-t1n-t2w",
                "t1c-t2f-t1n-t2w",
            ],
            "default": "auto",
        },
        {
            "name": "skullStrip",
            "type": "string",
            "enum": ["synthstrip", "bet", "mindgrab", "none"],
            "default": "synthstrip",
        },
    ]
    desc["outputs"][2]["seriesDescription"] = "GlioMODA QC report"
    return desc


def _meta_images(
    volume: np.ndarray,
    *,
    description: str = "",
    study: str = "1.2.840.1",
    series_index: int = 3,
    affine=None,
    extra_meta: dict | None = None,
) -> list[StoredImage]:
    imgs = _images(
        volume,
        study=study,
        description=description,
        series_index=series_index,
        affine=affine,
    )
    if extra_meta:
        for img in imgs:
            meta = FakeMeta.deserialize(img.attribute_string)
            for key, value in extra_meta.items():
                if value is None:
                    meta.pop(key, None)
                else:
                    meta[key] = value
            img.attribute_string = meta.serialize()
    return imgs


def _load_recipe_handler(recipe_name: str, module_name: str, monkeypatch):
    import importlib.util
    import sys

    repo_root = Path(__file__).resolve().parents[2]
    monkeypatch.setitem(sys.modules, "openrecon_webapp", webapp)
    monkeypatch.setattr(webapp, "run_webapp_cli", webapp.run_webapp_cli)
    monkeypatch.setattr(
        webapp, "resolve_report_artifacts", webapp.resolve_report_artifacts
    )
    monkeypatch.setattr(webapp.multi_input, "assemble", webapp.multi_input.assemble)
    monkeypatch.setattr(webapp, "ismrmrd", MRD)
    path = repo_root / "recipes" / recipe_name / f"{module_name}.py"
    spec = importlib.util.spec_from_file_location(f"test_{module_name}", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, mod.__name__, mod)
    spec.loader.exec_module(mod)
    return mod


def _setup_recipe_env(
    recipe_name: str,
    module_name: str,
    descriptor: dict,
    tmp_path: Path,
    monkeypatch,
):
    repo_root = Path(__file__).resolve().parents[2]
    handler = _load_recipe_handler(recipe_name, module_name, monkeypatch)
    profile = json.loads(
        (repo_root / "recipes" / recipe_name / "openrecon_profile.json").read_text(
            encoding="utf-8"
        )
    )
    webapp.validate_profile(profile, descriptor)

    install_dir = tmp_path / f"opt_{recipe_name}"
    _, digest = _install_fake_cli(install_dir, descriptor, _TUMOUR_CONTRACT_CLI)
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", digest)
    orig_validate = webapp.validate_profile

    def validate_tmp(prof, desc=None):
        patched = copy.deepcopy(prof)
        patched["install_dir"] = f"/opt/{descriptor['app']}"
        patched["runtime"]["workspace_root"] = f"/tmp/share/{descriptor['app']}"
        if patched.get("input", {}).get("store"):
            patched["input"]["store"]["root"] = "/tmp/share/store"
        return orig_validate(patched, desc)

    monkeypatch.setattr(webapp, "validate_profile", validate_tmp)
    monkeypatch.setattr(handler, "PROFILE_PATH", tmp_path / "openrecon_profile.json")
    profile["install_dir"] = str(install_dir)
    profile["runtime"]["workspace_root"] = str(tmp_path / "work")
    if profile.get("input", {}).get("store"):
        profile["input"]["store"]["root"] = str(tmp_path / "store")
    handler.PROFILE_PATH.write_text(json.dumps(profile), encoding="utf-8")
    return handler, profile


def _capture_qc_reports(monkeypatch) -> list[dict]:
    captured: list[dict] = []
    orig_build = webapp.grid_qc.build_output_series

    def spy_build(engine, source_path, prepared, out_cfg, *args, **kwargs):
        if out_cfg.get("delivery") == webapp.grid_qc.QC_DELIVERY:
            captured.append(json.loads(Path(source_path).read_text(encoding="utf-8")))
        return orig_build(engine, source_path, prepared, out_cfg, *args, **kwargs)

    monkeypatch.setattr(webapp.grid_qc, "build_output_series", spy_build)
    return captured


def test_aurora_zero_lesions_source_series_warnings_and_cli_errors(
    tmp_path: Path, monkeypatch
):
    pytest.importorskip("PIL")
    handler, _ = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), tmp_path, monkeypatch
    )
    qc_reports = _capture_qc_reports(monkeypatch)

    # 1. Default synthstrip + zero lesions + source_series in QC report.
    conn = RecordingConnection(
        _meta_images(
            _volume(250),
            description="t1_mprage_sag_p2_iso_+C",
            series_index=7,
            extra_meta={"SeriesNumber": "7", "AcquisitionTime": "142305.125"},
        )
    )
    handler.process(conn, {"parameters": {}}, None)
    assert conn.closed and _errors(conn) == ""
    assert len(conn.batches) == 4
    seg_meta = FakeMeta.deserialize(conn.batches[1][0].attribute_string)
    assert seg_meta["ImageType"].endswith("OR_AURORA_SEG")
    assert all(not np.any(im.data) for im in conn.batches[1])
    args = _metrics(conn)["args"]
    assert args[args.index("--preprocess") + 1] == "auto"
    assert args[args.index("--skull-strip") + 1] == "synthstrip"
    assert args[args.index("--threshold") + 1] == "0.5"
    assert np.asarray(conn.batches[3][0].data).shape[-2:] == (1024, 1024)
    assert qc_reports[-1]["source_series"].startswith(
        "t1_mprage_sag_p2_iso_+C (series #7, 14:23:05, uid:"
    )
    assert qc_reports[-1]["warnings"] == []

    # 2. Ambiguous T1c protocol name (no contrast hint) + CLI warning -> runs with both warnings in report.
    monkeypatch.setenv(
        "FAKE_CLI_WARNINGS",
        json.dumps(["SRI24 affine residual slightly elevated (test warning)."]),
    )
    conn_warn = RecordingConnection(
        _meta_images(_volume(250), description="t1_mprage_preop", series_index=8)
    )
    handler.process(conn_warn, {"parameters": {}}, None)
    assert conn_warn.closed and _errors(conn_warn) == ""
    assert len(conn_warn.batches) == 4
    assert np.asarray(conn_warn.batches[3][0].data).shape[-2:] == (1024, 1024)
    assert len(qc_reports[-1]["warnings"]) == 2
    assert any("SRI24 affine residual" in w for w in qc_reports[-1]["warnings"])
    assert any("could not confirm post-contrast" in w for w in qc_reports[-1]["warnings"])
    monkeypatch.delenv("FAKE_CLI_WARNINGS", raising=False)

    # 3. skullstrip=none omits optional brain_mask cleanly.
    conn_none = RecordingConnection(
        _meta_images(_volume(250), description="t1_mprage_tra_KM", series_index=9)
    )
    handler.process(
        conn_none, {"parameters": {"skullstrip": "none", "threshold": 0.7}}, None
    )
    assert conn_none.closed and _errors(conn_none) == ""
    assert len(conn_none.batches) == 3
    args = _metrics(conn_none)["args"]
    assert args[args.index("--threshold") + 1] == "0.7"
    assert args[args.index("--skull-strip") + 1] == "none"

    # 4. CLI alignment failure (non-zero exit + structured report error): originals returned, 0 derived series, clear error.
    monkeypatch.setenv("FAKE_CLI_FAIL_MSG", "Alignment check failed")
    monkeypatch.setenv(
        "FAKE_CLI_REPORT_ERROR",
        "SRI24 registration Dice below threshold; refusing to segment.",
    )
    conn_fail = RecordingConnection(
        _meta_images(_volume(250), description="t1_mprage_sag_+C", series_index=10)
    )
    handler.process(conn_fail, {"parameters": {}}, None)
    assert conn_fail.closed
    assert len(conn_fail.batches) == 1  # Originals only; no derived series.
    err = _errors(conn_fail)
    assert "Alignment check failed" in err
    assert "SRI24 registration Dice below threshold" in err


@pytest.mark.parametrize(
    "desc,extra_meta,seq_params",
    [
        ("t2_space_da-fl_sag_p2_iso", {}, None),
        ("AX_FLAIR_3D", {}, None),
        ("scan_neutral", {}, SimpleNamespace(TI=2500.0, TR=9000.0, TE=85.0)),
        ("t2_tse_tra_512", {}, None),
        ("scan_neutral", {"EchoTime": "95.0"}, None),
        ("ep2d_diff_3scan_trace_p2", {}, None),
        ("AAHead_Scout_32ch", {}, None),
        ("t1_mprage_sag_nativ", {}, None),
        ("t1_se_tra_ohne_KM", {}, None),
        ("t1_pre", {}, None),
        ("T1_non-contrast", {}, None),
    ],
)
def test_aurora_refuses_non_t1c_contradictions(
    tmp_path: Path, monkeypatch, desc, extra_meta, seq_params
):
    handler, _ = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), tmp_path, monkeypatch
    )
    cli_calls = 0
    orig_run = webapp.run_webapp_cli

    def counted(*args, **kwargs):
        nonlocal cli_calls
        cli_calls += 1
        return orig_run(*args, **kwargs)

    monkeypatch.setattr(webapp, "run_webapp_cli", counted)
    meta = SimpleNamespace(sequenceParameters=seq_params) if seq_params else None
    conn = RecordingConnection(
        _meta_images(_volume(250), description=desc, extra_meta=extra_meta)
    )
    handler.process(conn, {"parameters": {}}, meta)
    assert conn.closed
    assert cli_calls == 0
    assert len(conn.batches) == 1  # Originals returned; no segmentation.
    assert "AURORA requires a post-contrast T1w (T1c) scan" in _errors(conn)


@pytest.mark.parametrize(
    "desc,extra_meta,expect_warning",
    [
        # Realistic vendor & German post-contrast T1c names -> accepted WITHOUT warning.
        ("t1_mprage_sag_p2_iso_+C", {}, False),
        ("t1_mprage_tra_KM", {}, False),
        ("t1_vibe_dixon_mit_KM", {}, False),
        ("t1_space_p2_iso_n_KM", {}, False),
        ("t1_mprage_nach_KM", {}, False),
        ("t1_fl2d_tra_Kontrast", {}, False),
        ("Ax_T1_FSPGR_3D_GAD", {}, False),
        ("3D_T1_TFE_POST", {}, False),
        ("t1_mprage_preop_+KM", {}, False),
        ("MPRAGE_1mm", {"ContrastBolusAgent": "Dotarem"}, False),
        # Ordinary/ambiguous T1c names without contrast hint -> NOT refused; visible warning.
        ("t1_mprage_sag_p2_iso", {}, True),
        ("3D_BRAVO", {}, True),
        ("t1_mprage_preop", {}, True),
        ("scan_04", {}, True),
        ("", {}, True),
    ],
)
def test_aurora_accepts_vendor_german_and_ambiguous_t1c_names(
    monkeypatch, desc, extra_meta, expect_warning
):
    handler = _load_recipe_handler("aurora", "aurora", monkeypatch)
    imgs = _meta_images(
        _volume(200),
        description=desc,
        extra_meta={"SeriesDescription": desc, **extra_meta},
    )
    _, warnings = handler.validate_t1c_metadata(imgs, None, mrd_mod=MRD)
    assert bool(warnings) is expect_warning


def test_gliomoda_all_24_arrival_orders_and_explicit_sequence_guardrails(
    tmp_path: Path, monkeypatch
):
    import itertools

    pytest.importorskip("PIL")
    handler, _ = _setup_recipe_env(
        "gliomoda-webapp",
        "gliomodawebapp",
        _gliomoda_contract_descriptor(),
        tmp_path,
        monkeypatch,
    )
    qc_reports = _capture_qc_reports(monkeypatch)
    cli_calls = 0
    orig_run = webapp.run_webapp_cli

    def counted(*args, **kwargs):
        nonlocal cli_calls
        cli_calls += 1
        return orig_run(*args, **kwargs)

    monkeypatch.setattr(webapp, "run_webapp_cli", counted)

    role_descs = {
        "t1c": "t1_mprage_sag_p2_iso_+C",
        "t2f": "t2_space_da-fl_sag_p2_iso",
        "t1n": "t1_mprage_sag_nativ",
        "t2w": "t2_tse_tra_p2",
    }
    role_vals = {"t1c": 200, "t2f": 250, "t1n": 300, "t2w": 350}

    def send(
        study: str,
        scaninput: str | None,
        *,
        sequences: str = "t1c",
        desc: str = "",
        val: int = 200,
        series_index: int = 3,
        shift: float = 0.0,
        sendorig: bool = True,
        extra_meta: dict | None = None,
        metadata=None,
    ):
        affine = _oblique_affine()
        affine[:3, 3] += shift
        imgs = _meta_images(
            _volume(val),
            study=study,
            description=desc,
            series_index=series_index,
            affine=affine,
            extra_meta=extra_meta,
        )
        params: dict = {"sequences": sequences, "sendoriginal": sendorig}
        if scaninput is not None:
            params["scaninput"] = scaninput
        conn = RecordingConnection(imgs)
        handler.process(conn, {"parameters": params}, metadata)
        assert conn.closed
        return conn

    # 1. All 24 arrival orders of the 4-sequence set: scans 1-3 wait (0 CLI calls), scan 4 runs ONCE.
    all_orders = list(itertools.permutations(("t1c", "t2f", "t1n", "t2w")))
    assert len(all_orders) == 24
    for idx, order in enumerate(all_orders):
        study = f"1.2.840.24.{idx}"
        calls_before = cli_calls
        seen: set[str] = set()
        for step, role in enumerate(order):
            conn = send(
                study,
                role,
                sequences="t1c-t2f-t1n-t2w",
                desc=role_descs[role],
                val=role_vals[role],
                series_index=step + 1,
                shift=float(step * 3),
                sendorig=(step % 2 == 0),
                extra_meta={
                    "SeriesNumber": str(step + 1),
                    "AcquisitionTime": f"100{step}00",
                },
            )
            assert _errors(conn) == ""
            seen.add(role)
            if step < 3:
                assert cli_calls == calls_before
                assert len(conn.batches) == 1  # Originals returned even when sendorig=False.
                missing = [r for r in ("t1c", "t2f", "t1n", "t2w") if r not in seen]
                msg = conn.logs[-1][1]
                for m in missing:
                    assert m in msg
            else:
                assert cli_calls == calls_before + 1
                assert len(conn.batches) == 3  # seg + brain_mask + qc-report (sendorig=False on step 3)
                args = _metrics(conn)["args"]
                assert args[args.index("--sequences") + 1] == "t1c-t2f-t1n-t2w"
                assert "--no-mirror" in args
                assert _metrics(conn)["channels"] == ["t1c", "t2f", "t1n", "t2w"]

    # 2. Missing scan: T1c+FLAIR chosen, only T1c sent -> waits, names FLAIR (t2f), 0 CLI calls.
    calls_before = cli_calls
    c_wait = send(
        "1.2.840.missing.1",
        "t1c",
        sequences="t1c-t2f",
        desc="t1_mprage_sag_+C",
        sendorig=False,
    )
    assert _errors(c_wait) == ""
    assert cli_calls == calls_before
    assert len(c_wait.batches) == 1
    assert "FLAIR (t2f)" in c_wait.logs[-1][1]

    # 3. Scan outside chosen set: returned unchanged (even sendorig=False), NOT stored, NOT passed to CLI.
    c_extra = send(
        "1.2.840.outset.1",
        "t2f",
        sequences="t1c",
        desc="t2_space_da-fl_sag",
        sendorig=False,
    )
    assert _errors(c_extra) == ""
    assert cli_calls == calls_before
    assert len(c_extra.batches) == 1
    assert "outside the chosen scan set" in c_extra.logs[-1][1]
    assert "not stored or used" in c_extra.logs[-1][1]

    # Now T1c arrives for same study with sequences="t1c": runs T1c-only, t2f NEVER reaches CLI.
    c_t1c_only = send(
        "1.2.840.outset.1",
        "t1c",
        sequences="t1c",
        desc="t1_mprage_sag_+C",
    )
    assert _errors(c_t1c_only) == ""
    assert cli_calls == calls_before + 1
    assert _metrics(c_t1c_only)["channels"] == ["t1c"]
    assert "--t2f" not in _metrics(c_t1c_only)["args"]
    assert _metrics(c_t1c_only)["args"][
        _metrics(c_t1c_only)["args"].index("--sequences") + 1
    ] == "t1c"

    # Defense in depth: even if an extra role already exists in the _StudyStore,
    # running with sequences="t1c" never passes it to the CLI.
    store = webapp.multi_input._StudyStore(
        {"store": {"root": str(tmp_path / "store"), "hours": 24}},
        "gliomoda",
        "1.2.840.prestored.1",
    )
    store.save(
        "t2f",
        ["t2f"],
        _meta_images(_volume(250), study="1.2.840.prestored.1", description="FLAIR"),
        {"description": "FLAIR"},
    )
    c_prestored = send(
        "1.2.840.prestored.1",
        "t1c",
        sequences="t1c",
        desc="t1_mprage_sag_+C",
    )
    assert _errors(c_prestored) == ""
    assert _metrics(c_prestored)["channels"] == ["t1c"]
    assert "--t2f" not in _metrics(c_prestored)["args"]

    # 4. Conflicting sequences choices within one study: refused, originals returned, 0 CLI calls.
    send("1.2.840.conflict.1", "t2f", sequences="t1c-t2f", desc="FLAIR_3D")
    calls_before = cli_calls
    c_conflict = send(
        "1.2.840.conflict.1",
        "t1c",
        sequences="t1c-t2f-t1n-t2w",
        desc="t1_mprage_+C",
        sendorig=False,
    )
    assert cli_calls == calls_before
    assert len(c_conflict.batches) == 1
    assert "Conflicting 'Scans to use' choice" in _errors(c_conflict)
    assert "t1c-t2f" in _errors(c_conflict)
    assert "t1c-t2f-t1n-t2w" in _errors(c_conflict)

    # 5. Unselected scaninput default: refused with clear guidance, originals returned, 0 CLI calls.
    calls_before = cli_calls
    c_unsel = send(
        "1.2.840.unsel.1",
        None,
        sequences="t1c",
        desc="t1_mprage_+C",
        sendorig=False,
    )
    assert cli_calls == calls_before
    assert len(c_unsel.batches) == 1
    assert "No scan type was selected" in _errors(c_unsel)

    # 6. Patient identity mismatch under same StudyInstanceUID: refused, originals returned, 0 CLI calls.
    send(
        "1.2.840.patient.1",
        "t2f",
        sequences="t1c-t2f",
        desc="FLAIR_3D",
        extra_meta={"PatientID": "PAT-001", "PatientName": "Alice"},
    )
    calls_before = cli_calls
    c_pat_err = send(
        "1.2.840.patient.1",
        "t1c",
        sequences="t1c-t2f",
        desc="t1_mprage_+C",
        sendorig=False,
        extra_meta={"PatientID": "PAT-999", "PatientName": "Alice"},
    )
    assert cli_calls == calls_before
    assert len(c_pat_err.batches) == 1
    assert "Patient details differ" in _errors(c_pat_err)
    assert "PAT-001" not in _errors(c_pat_err)
    assert "PAT-999" not in _errors(c_pat_err)
    assert "Alice" not in _errors(c_pat_err)

    # 7. Repeat scan of same role replaces prior copy; latest pixels win; report lists series/number/time/acq_ref/replaced.
    send(
        "1.2.840.repeat.1",
        "t2f",
        sequences="t1c-t2f",
        desc="FLAIR_motion",
        val=250,
        series_index=2,
        extra_meta={"SeriesNumber": "2", "AcquisitionTime": "091500"},
    )
    c_rep_wait = send(
        "1.2.840.repeat.1",
        "t2f",
        sequences="t1c-t2f",
        desc="FLAIR_repeat",
        val=450,
        series_index=4,
        extra_meta={"SeriesNumber": "4", "AcquisitionTime": "092130"},
    )
    assert _errors(c_rep_wait) == ""
    assert "Replaced earlier FLAIR_motion (#2, 09:15:00, uid:" in c_rep_wait.logs[-1][1]

    monkeypatch.setenv(
        "FAKE_CLI_WARNINGS",
        json.dumps(["Modalities co-registered with minor residual (test warning)."]),
    )
    c_rep_done = send(
        "1.2.840.repeat.1",
        "t1c",
        sequences="t1c-t2f",
        desc="t1_mprage_sag",  # Ambiguous contrast -> adds warning
        val=200,
        series_index=5,
        extra_meta={"SeriesNumber": "5", "AcquisitionTime": "092545"},
    )
    monkeypatch.delenv("FAKE_CLI_WARNINGS", raising=False)
    assert _errors(c_rep_done) == ""
    assert len(c_rep_done.batches) == 4
    # Verify CLI received the replacement scan's pixel data (450, not 250).
    assert _metrics(c_rep_done)["input_means"]["t2f"] > 400.0
    # Verify genuinely empty segmentation + non-empty brain_mask + 1024x1024 QC report.
    assert all(not np.any(im.data) for im in c_rep_done.batches[1])
    assert any(np.any(im.data) for im in c_rep_done.batches[2])
    assert np.asarray(c_rep_done.batches[3][0].data).shape[-2:] == (1024, 1024)
    qc = qc_reports[-1]
    assert qc["selected_scan_set"] == "t1c-t2f"
    by_role = {row["role"]: row for row in qc["scans_used"]}
    assert by_role["t2f"]["series"] == "FLAIR_repeat"
    assert by_role["t2f"]["series_number"] == "4"
    assert by_role["t2f"]["acq_time"] == "09:21:30"
    assert by_role["t2f"]["acq_ref"].startswith("uid:")
    assert "FLAIR_motion (#2, 09:15:00, uid:" in by_role["t2f"]["replaced"]
    assert by_role["t1c"]["series"] == "t1_mprage_sag"
    assert by_role["t1c"]["series_number"] == "5"
    assert by_role["t1c"]["acq_time"] == "09:25:45"
    assert by_role["t1c"]["replaced"] == "no"
    assert any("was replaced" in w for w in qc["warnings"])
    assert any("could not confirm post-contrast" in w for w in qc["warnings"])
    assert any("minor residual" in w for w in qc["warnings"])

    # 8. CLI alignment failure on GlioMODA: originals returned, 0 derived series, clear error.
    monkeypatch.setenv("FAKE_CLI_FAIL_MSG", "SRI24 alignment failed")
    monkeypatch.setenv(
        "FAKE_CLI_REPORT_ERROR",
        "Brain overlap after affine registration too low (0.31 < 0.70).",
    )
    c_fail = send(
        "1.2.840.fail.1",
        "t1c",
        sequences="t1c",
        desc="t1_mprage_sag_+C",
    )
    assert len(c_fail.batches) == 1
    assert "SRI24 alignment failed" in _errors(c_fail)
    assert "Brain overlap after affine registration too low" in _errors(c_fail)


@pytest.mark.parametrize(
    "role,desc,extra_meta,seq_params",
    [
        ("t1c", "t2_space_da-fl_sag_p2_iso", {}, None),
        ("t1c", "scan_x", {}, SimpleNamespace(TI=2400.0, TR=8500.0, TE=90.0)),
        ("t1c", "t2_tse_tra", {}, None),
        ("t1c", "scan_x", {"EchoTime": "85.0"}, None),
        ("t1c", "t1_mprage_sag_nativ", {}, None),
        ("t1c", "t1_se_tra_ohne_KM", {}, None),
        ("t1n", "t1_mprage_sag_KM", {}, None),
        ("t1n", "t1_mprage_sag_p2_iso_+C", {}, None),
        ("t1n", "MPRAGE_1mm", {"ContrastBolusAgent": "Gadovist"}, None),
        ("t1n", "AX_FLAIR", {}, None),
        ("t1n", "t2_tse_tra", {}, None),
        ("t2f", "t1_mprage_sag", {}, None),
        ("t2f", "t2_tse_tra", {}, None),
        ("t2f", "scan_x", {"EchoTime": "3.0"}, None),
        ("t2w", "t2_space_da-fl_sag", {}, None),
        ("t2w", "scan_x", {}, SimpleNamespace(TI=2500.0, TR=9000.0, TE=80.0)),
        ("t2w", "t1_mprage_sag", {}, None),
        ("t2w", "scan_x", {"EchoTime": "4.0"}, None),
        ("t1c", "ep2d_diff_trace", {}, None),
    ],
)
def test_gliomoda_refuses_wrong_scan_type_contradictions(
    tmp_path: Path, monkeypatch, role, desc, extra_meta, seq_params
):
    handler, _ = _setup_recipe_env(
        "gliomoda-webapp",
        "gliomodawebapp",
        _gliomoda_contract_descriptor(),
        tmp_path,
        monkeypatch,
    )
    cli_calls = 0
    orig_run = webapp.run_webapp_cli

    def counted(*args, **kwargs):
        nonlocal cli_calls
        cli_calls += 1
        return orig_run(*args, **kwargs)

    monkeypatch.setattr(webapp, "run_webapp_cli", counted)
    meta = SimpleNamespace(sequenceParameters=seq_params) if seq_params else None
    conn = RecordingConnection(
        _meta_images(
            _volume(200),
            study="1.2.840.badtype",
            description=desc,
            extra_meta=extra_meta,
        )
    )
    handler.process(
        conn,
        {"parameters": {"scaninput": role, "sequences": "t1c-t2f-t1n-t2w", "sendoriginal": False}},
        meta,
    )
    assert conn.closed
    assert cli_calls == 0
    assert len(conn.batches) == 1  # Originals returned even when sendoriginal=False.
    assert _errors(conn) != ""


@pytest.mark.parametrize(
    "desc,extra_meta,expect_warning",
    [
        ("t1_mprage_sag_p2_iso_+C", {}, False),
        ("t1_mprage_tra_KM", {}, False),
        ("t1_vibe_dixon_mit_KM", {}, False),
        ("t1_space_p2_iso_n_KM", {}, False),
        ("Ax_T1_FSPGR_3D_GAD", {}, False),
        ("3D_T1_TFE_POST", {}, False),
        ("t1_mprage_preop_+KM", {}, False),
        ("MPRAGE_1mm", {"ContrastBolusAgent": "Dotarem"}, False),
        ("t1_mprage_sag_p2_iso", {}, True),
        ("3D_BRAVO", {}, True),
        ("t1_mprage_preop", {}, True),
        ("scan_04", {}, True),
    ],
)
def test_gliomoda_accepts_vendor_german_and_ambiguous_t1c_names(
    monkeypatch, desc, extra_meta, expect_warning
):
    handler = _load_recipe_handler("gliomoda-webapp", "gliomodawebapp", monkeypatch)
    imgs = _meta_images(
        _volume(200),
        description=desc,
        extra_meta={"SeriesDescription": desc, **extra_meta},
    )
    warnings = handler.validate_role_metadata("t1c", imgs, None, mrd_mod=MRD)
    assert bool(warnings) is expect_warning


# ---------------------------------------------------------------------------
# Round 2 tests: shared validator identity + 55-case vendor/German/timing
# corpus, fail-closed study store / flock / concurrency / per-role expiry /
# PII redaction / compact acq_ref, and exact single original recovery across
# every refusal, assembly error, and CLI failure (both sendoriginal settings).
# ---------------------------------------------------------------------------


def _reconstruct_mrd_volume(images: list[StoredImage]) -> np.ndarray:
    ordered = sorted(
        images,
        key=lambda im: (int(im.getHead().slice), int(im.getHead().image_index)),
    )
    planes = [np.asarray(im.data)[0, 0].T for im in ordered]
    return np.stack(planes, axis=-1)


def _assert_exact_originals_only(
    conn: RecordingConnection, expected_vol: np.ndarray
) -> None:
    flat = [im for batch in conn.batches for im in batch]
    assert len(flat) == expected_vol.shape[2], (
        f"Expected {expected_vol.shape[2]} original slices returned once, got {len(flat)}"
    )
    series_ids = {int(im.getHead().image_series_index) for im in flat}
    assert len(series_ids) == 1, f"Expected 1 original series, got {series_ids}"
    for im in flat:
        meta = FakeMeta.deserialize(im.attribute_string)
        assert not str(meta.get("ImageType", "")).upper().startswith("DERIVED")
    actual_vol = _reconstruct_mrd_volume(flat)
    assert np.array_equal(actual_vol, expected_vol)


def test_shared_scan_metadata_files_are_identical():
    repo_root = Path(__file__).resolve().parents[2]
    aurora_sm = repo_root / "recipes" / "aurora" / "scan_metadata.py"
    glio_sm = repo_root / "recipes" / "gliomoda-webapp" / "scan_metadata.py"
    assert aurora_sm.is_file() and glio_sm.is_file()
    assert aurora_sm.read_bytes() == glio_sm.read_bytes()


# Shared classification corpus: (desc, extra_meta, seq_params, expected_by_role)
# Covers all 15 Astra Round-2 cases, Round-1 cases, and >35 realistic Siemens,
# GE, and Philips protocol names in English and German.
_SHARED_CLASSIFICATION_CORPUS: list[tuple[str, dict, object, dict[str, str]]] = [
    # --- Astra Round 2 reproduced cases (all 15) ---
    ("T1 pre contrast", {}, None, {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"}),
    ("T1 pre-contrast", {}, None, {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"}),
    ("T1 o.KM", {}, None, {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"}),
    ("T1 no gad", {}, None, {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"}),
    ("T1 w/o contrast", {}, None, {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"}),
    ("T1 KM frei", {}, None, {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"}),
    ("T1 sin contraste", {}, None, {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"}),
    ("T1 sans contraste", {}, None, {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"}),
    ("T1 MPRAGE pre and post", {}, None, {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"}),
    ("T2* GRE", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"}),
    ("T2star", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"}),
    ("T2 SWI", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"}),
    ("DWI T2", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"}),
    ("T1 FLAIR post", {}, None, {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"}),
    ("T2FLAIR", {"EchoTime": "90.0"}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "accept", "t2w": "refuse"}),
    ("MP2RAGE", {}, SimpleNamespace(TE=3.0, TI=1600.0, TR=5000.0), {"t1c": "warn", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"}),
    ("Unknown sequence", {"EchoTime": "3.0"}, None, {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"}),
    # --- Additional timing / agent edge cases ---
    ("scan_neutral", {}, SimpleNamespace(TI=2500.0, TR=9000.0), {"t1c": "warn", "t1n": "warn", "t2f": "warn", "t2w": "warn"}),
    ("scan_neutral", {}, SimpleNamespace(TI=2500.0, TR=9000.0, TE=85.0), {"t1c": "refuse", "t1n": "refuse", "t2f": "accept", "t2w": "refuse"}),
    ("scan_neutral", {"EchoTime": "90.0"}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "warn", "t2w": "warn"}),
    ("MPRAGE_1mm", {"ContrastBolusAgent": "NONE"}, None, {"t1c": "warn", "t1n": "accept"}),
    ("MPRAGE_1mm", {"ContrastBolusAgent": "Dotarem"}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("MPRAGE_1mm", {"ContrastBolusAgent": "Gadovist"}, None, {"t1c": "accept", "t1n": "refuse"}),
    # --- Realistic Siemens / GE / Philips post-contrast T1c names (English & German) ---
    ("t1_mprage_sag_p2_iso_+C", {}, None, {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"}),
    ("t1_mprage_tra_KM", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("t1_mprage_sag_p2_iso_m.KM", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("t1_mprage_tra_n.KM", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("t1_vibe_dixon_mit_KM", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("t1_space_p2_iso_n_KM", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("t1_mprage_nach_KM", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("t1_fl2d_tra_Kontrast", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("t1_fl2d_tra_KM+", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("t1_mprage_preop_+KM", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("t1_space_sag_iso_CE", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("t1_vibe_dixon_post_gad", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("Ax_T1_FSPGR_3D_GAD", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("Ax_T1_FSPGR_3D_+C", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("3D_T1_BRAVO_POST", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("3D_T1_TFE_POST", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("sT1W_3D_TFE_GD", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("T1W_TSE_POST_CONTRAST", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("T1_MPRAGE_Dotarem", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("T1_MPRAGE_avec_injection", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    ("T1_MPRAGE_con_contraste", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    # --- Realistic pre-contrast / native T1 names (English & German) ---
    ("t1_mprage_sag_nativ", {}, None, {"t1c": "refuse", "t1n": "accept"}),
    ("t1_se_tra_ohne_KM", {}, None, {"t1c": "refuse", "t1n": "accept"}),
    ("t1_mprage_sag_o._KM", {}, None, {"t1c": "refuse", "t1n": "accept"}),
    ("t1_se_tra_KM-frei", {}, None, {"t1c": "refuse", "t1n": "accept"}),
    ("t1_mprage_tra_unenhanced", {}, None, {"t1c": "refuse", "t1n": "accept"}),
    ("Ax_T1_FSPGR_PRE_CONTRAST", {}, None, {"t1c": "refuse", "t1n": "accept"}),
    ("3D_T1_TFE_NATIVE", {}, None, {"t1c": "refuse", "t1n": "accept"}),
    ("T1_non_enhanced", {}, None, {"t1c": "refuse", "t1n": "accept"}),
    ("T1_FLAIR_tra_nativ", {}, None, {"t1c": "refuse", "t1n": "accept", "t2f": "refuse"}),
    # --- Ordinary / ambiguous T1 names without contrast hint (must warn, NOT refuse for t1c) ---
    ("t1_mprage_sag_p2_iso", {}, None, {"t1c": "warn", "t1n": "accept"}),
    ("t1_mprage_sag_p2_iso_preop", {}, None, {"t1c": "warn", "t1n": "accept"}),
    ("T1W_3D_TFE_SENSE", {}, None, {"t1c": "warn", "t1n": "accept"}),
    ("Ax_3D_BRAVO", {}, None, {"t1c": "warn", "t1n": "accept"}),
    ("scan_04", {}, None, {"t1c": "warn", "t1n": "warn", "t2f": "warn", "t2w": "warn"}),
    ("", {}, None, {"t1c": "warn", "t1n": "warn", "t2f": "warn", "t2w": "warn"}),
    # --- Realistic Siemens / GE / Philips T2-FLAIR names ---
    ("t2_space_da-fl_sag_p2_iso", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "accept", "t2w": "refuse"}),
    ("t2_tirm_tra_dark-fluid_3mm", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "accept", "t2w": "refuse"}),
    ("3D_Cube_T2_FLAIR", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "accept", "t2w": "refuse"}),
    ("3D_Brain_VIEW_FLAIR", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "accept", "t2w": "refuse"}),
    ("Ax_T2_FLAIR_PROPELLER", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "accept", "t2w": "refuse"}),
    # --- Realistic Siemens / GE / Philips conventional T2w names ---
    ("t2_tse_tra_512", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "accept"}),
    ("t2_blade_tra_p2", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "accept"}),
    ("t2_space_sag_p2_iso", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "accept"}),
    ("Ax_T2_FRFSE", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "accept"}),
    ("T2W_MVXD_tra", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "accept"}),
    ("3D_T2_VISTA_SENSE", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "accept"}),
    # --- Separate non-conventional families (T2*, SWI, DWI, TOF, scout) ---
    ("t2_fl2d_tra_hemo", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"}),
    ("ep2d_diff_3scan_trace_p2_ADC", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"}),
    ("swi3d_tra_p2_1.5mm", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"}),
    ("3D_SWAN_Ax", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"}),
    ("tof_fl3d_tra_p2", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"}),
    ("AAHead_Scout_32ch", {}, None, {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"}),
]


def test_shared_contrast_classification_corpus_both_handlers(monkeypatch):
    aurora = _load_recipe_handler("aurora", "aurora", monkeypatch)
    glio = _load_recipe_handler("gliomoda-webapp", "gliomodawebapp", monkeypatch)
    assert len(_SHARED_CLASSIFICATION_CORPUS) >= 60

    def classify(fn, imgs, meta):
        try:
            res = fn(imgs, meta, mrd_mod=MRD)
        except ValueError:
            return "refuse"
        warnings = res[1] if isinstance(res, tuple) else res
        return "warn" if warnings else "accept"

    for desc, extra_meta, seq_params, expected_map in _SHARED_CLASSIFICATION_CORPUS:
        imgs = _meta_images(
            _volume(200),
            description=desc,
            extra_meta={"SeriesDescription": desc, **extra_meta},
        )
        meta = SimpleNamespace(sequenceParameters=seq_params) if seq_params else None
        for role, expected in expected_map.items():
            got_glio = classify(
                lambda ims, md, mrd_mod, r=role: glio.validate_role_metadata(
                    r, ims, md, mrd_mod=mrd_mod
                ),
                imgs,
                meta,
            )
            assert got_glio == expected, (
                f"gliomoda role={role} desc={desc!r} extra={extra_meta} timing={seq_params}: "
                f"expected {expected!r}, got {got_glio!r}"
            )
            if role == "t1c":
                got_aurora = classify(aurora.validate_t1c_metadata, imgs, meta)
                assert got_aurora == expected, (
                    f"aurora desc={desc!r} extra={extra_meta} timing={seq_params}: "
                    f"expected {expected!r}, got {got_aurora!r}"
                )


def test_gliomoda_fail_closed_study_store_expiry_pii_acq_ref_and_lock(
    tmp_path: Path, monkeypatch
):
    pytest.importorskip("PIL")
    handler, _ = _setup_recipe_env(
        "gliomoda-webapp",
        "gliomodawebapp",
        _gliomoda_contract_descriptor(),
        tmp_path,
        monkeypatch,
    )
    qc_reports = _capture_qc_reports(monkeypatch)
    cli_calls = 0
    orig_run = webapp.run_webapp_cli

    def counted(*args, **kwargs):
        nonlocal cli_calls
        cli_calls += 1
        return orig_run(*args, **kwargs)

    monkeypatch.setattr(webapp, "run_webapp_cli", counted)
    store_root = tmp_path / "store"

    def send(
        study: str,
        role: str,
        *,
        sequences: str = "t1c-t2f",
        desc: str = "",
        val: int = 200,
        series_index: int = 3,
        sendorig: bool = False,
        extra_meta: dict | None = None,
        metadata=None,
    ):
        imgs = _meta_images(
            _volume(val),
            study=study,
            description=desc,
            series_index=series_index,
            extra_meta=extra_meta,
        )
        conn = RecordingConnection(imgs)
        handler.process(
            conn,
            {"parameters": {"scaninput": role, "sequences": sequences, "sendoriginal": sendorig}},
            metadata,
        )
        assert conn.closed
        return conn, imgs

    # 1. Missing sidecar: Patient A FLAIR stored, record deleted -> Patient B T1c MUST NOT combine.
    send(
        "1.2.840.fc.missing",
        "t2f",
        desc="FLAIR_3D",
        series_index=1,
        extra_meta={"PatientID": "PAT-SECRET-A", "PatientName": "Jane Doe", "PatientBirthDate": "19800101"},
    )
    # Verify NO plaintext PII anywhere in store/ sidecar files!
    for path in store_root.glob("*.gliomoda_state.json"):
        raw = path.read_text(encoding="utf-8")
        for secret in ("PAT-SECRET-A", "Jane Doe", "19800101"):
            assert secret not in raw
        path.unlink()

    calls_before = cli_calls
    c_miss, _ = send(
        "1.2.840.fc.missing",
        "t1c",
        desc="t1_mprage_+C",
        series_index=2,
        extra_meta={"PatientID": "PAT-SECRET-B", "PatientName": "John Smith"},
    )
    assert cli_calls == calls_before
    assert _errors(c_miss) == ""
    _assert_exact_originals_only(c_miss, _volume(200))
    assert "discarded" in c_miss.logs[-1][1] and "FLAIR (t2f)" in c_miss.logs[-1][1]

    # 2. Corrupt sidecar -> fail closed, discards orphaned FLAIR, asks to resend.
    send("1.2.840.fc.corrupt", "t2f", desc="FLAIR_3D", series_index=1, extra_meta={"PatientID": "P1"})
    sidecars = list(store_root.glob("*.gliomoda_state.json"))
    assert sidecars
    for sc in sidecars:
        sc.write_text("{not valid json", encoding="utf-8")
    calls_before = cli_calls
    c_corr, _ = send("1.2.840.fc.corrupt", "t1c", desc="t1_mprage_+C", series_index=2, extra_meta={"PatientID": "P2"})
    assert cli_calls == calls_before
    assert _errors(c_corr) == ""
    _assert_exact_originals_only(c_corr, _volume(200))
    assert "discarded" in c_corr.logs[-1][1] and "FLAIR (t2f)" in c_corr.logs[-1][1]

    # 3. Stale sidecar (mtime > 24h) -> discards stale scan, asks to resend.
    send("1.2.840.fc.stale", "t2f", desc="FLAIR_3D", series_index=1, extra_meta={"PatientID": "P1"})
    old_ts = time.time() - 25 * 3600
    for sc in store_root.glob("*.gliomoda_state.json"):
        os.utime(sc, (old_ts, old_ts))
    calls_before = cli_calls
    c_stale, _ = send("1.2.840.fc.stale", "t1c", desc="t1_mprage_+C", series_index=2, extra_meta={"PatientID": "P1"})
    assert cli_calls == calls_before
    _assert_exact_originals_only(c_stale, _volume(200))
    assert "FLAIR (t2f)" in c_stale.logs[-1][1]

    # 4. Stop between the two saves: t2f #1 saved in both, then t2f #2 overwrites _StudyStore
    #    without updating sidecar -> acquisition_id mismatch discards t2f and asks to resend.
    study_int = "1.2.840.fc.interrupted"
    send(study_int, "t2f", desc="FLAIR_v1", val=210, series_index=1, extra_meta={"PatientID": "P1", "SeriesInstanceUID": "1.2.99.1"})
    raw_store = webapp.multi_input._StudyStore({"store": {"root": str(store_root), "hours": 24}}, "gliomoda", study_int)
    raw_store.save(
        "t2f",
        ["t2f"],
        _meta_images(_volume(260), study=study_int, description="FLAIR_v2", series_index=2, extra_meta={"PatientID": "P1", "SeriesInstanceUID": "1.2.99.2"}),
        {"description": "FLAIR_v2"},
    )
    calls_before = cli_calls
    c_int, _ = send(study_int, "t1c", desc="t1_mprage_+C", series_index=3, extra_meta={"PatientID": "P1"})
    assert cli_calls == calls_before
    _assert_exact_originals_only(c_int, _volume(200))
    assert "discarded" in c_int.logs[-1][1] and "FLAIR (t2f)" in c_int.logs[-1][1]

    # 5. Single-role expiry: t2f saved 25h ago, t1n saved now -> t2f expires individually, t1n stays!
    study_exp = "1.2.840.fc.single_expiry"
    send(study_exp, "t2f", sequences="t1c-t2f-t1n-t2w", desc="FLAIR_3D", series_index=1, extra_meta={"PatientID": "P1"})
    send(study_exp, "t1n", sequences="t1c-t2f-t1n-t2w", desc="T1_nativ", series_index=2, extra_meta={"PatientID": "P1"})
    sc_exp = handler._StudySidecar({"store": {"root": str(store_root), "hours": 24}}, "gliomoda", study_exp)
    data = json.loads(sc_exp.path.read_text(encoding="utf-8"))
    data["roles"]["t2f"]["saved_at"] = time.time() - 25 * 3600
    sc_exp.path.write_text(json.dumps(data), encoding="utf-8")
    calls_before = cli_calls
    c_exp, _ = send(study_exp, "t1c", sequences="t1c-t2f-t1n-t2w", desc="t1_mprage_+C", series_index=3, extra_meta={"PatientID": "P1"})
    assert cli_calls == calls_before
    msg = c_exp.logs[-1][1]
    assert "FLAIR (t2f)" in msg and "T2 (t2w)" in msg
    assert "T1 (t1n)" not in msg  # t1n remained fresh!

    # 6. Changing scan set mid-study: refused while active; allowed once all roles expire.
    study_chg = "1.2.840.fc.change_set"
    send(study_chg, "t2f", sequences="t1c-t2f", desc="FLAIR_3D", series_index=1, extra_meta={"PatientID": "P1"})
    c_chg_err, _ = send(study_chg, "t1c", sequences="t1c", desc="t1_mprage_+C", series_index=2, extra_meta={"PatientID": "P1"})
    assert "Conflicting 'Scans to use' choice" in _errors(c_chg_err)
    _assert_exact_originals_only(c_chg_err, _volume(200))
    # Expire t2f -> fresh choice t1c succeeds.
    sc_chg = handler._StudySidecar({"store": {"root": str(store_root), "hours": 24}}, "gliomoda", study_chg)
    data = json.loads(sc_chg.path.read_text(encoding="utf-8"))
    data["roles"]["t2f"]["saved_at"] = time.time() - 25 * 3600
    sc_chg.path.write_text(json.dumps(data), encoding="utf-8")
    c_chg_ok, _ = send(study_chg, "t1c", sequences="t1c", desc="t1_mprage_+C", series_index=3, extra_meta={"PatientID": "P1"})
    assert _errors(c_chg_ok) == ""
    assert _metrics(c_chg_ok)["channels"] == ["t1c"]

    # 7. Repeat after a failed CLI run: t2f waits -> t1c #1 CLI fails -> t1c #2 replaces #1 & succeeds!
    study_retry = "1.2.840.fc.retry_after_fail"
    send(study_retry, "t2f", sequences="t1c-t2f", desc="FLAIR_3D", series_index=1, extra_meta={"PatientID": "P1", "SeriesInstanceUID": "1.2.77.1"})
    monkeypatch.setenv("FAKE_CLI_FAIL_MSG", "Alignment failed on motion-corrupted T1c")
    c_r1, _ = send(study_retry, "t1c", sequences="t1c-t2f", desc="T1c_motion_+C", series_index=2, extra_meta={"PatientID": "P1", "SeriesInstanceUID": "1.2.77.2"})
    monkeypatch.delenv("FAKE_CLI_FAIL_MSG", raising=False)
    assert "Alignment failed on motion-corrupted T1c" in _errors(c_r1)
    _assert_exact_originals_only(c_r1, _volume(200))
    c_r2, _ = send(study_retry, "t1c", sequences="t1c-t2f", desc="T1c_clean_+C", series_index=3, extra_meta={"PatientID": "P1", "SeriesInstanceUID": "1.2.77.3"})
    assert _errors(c_r2) == ""
    assert _metrics(c_r2)["channels"] == ["t1c", "t2f"]
    by_role = {r["role"]: r for r in qc_reports[-1]["scans_used"]}
    assert "T1c_motion_+C" in by_role["t1c"]["replaced"] and "uid:2-" in by_role["t1c"]["replaced"]
    assert by_role["t1c"]["acq_ref"].startswith("uid:3-")

    # 8. Multiple replacements + compact unique acquisition ref (even with identical SeriesDescription & SeriesNumber!).
    study_multi_rep = "1.2.840.fc.multi_rep"
    send(study_multi_rep, "t2f", desc="FLAIR_3D", series_index=2, extra_meta={"SeriesNumber": "2", "SeriesInstanceUID": "1.2.88.101"})
    send(study_multi_rep, "t2f", desc="FLAIR_3D", series_index=2, extra_meta={"SeriesNumber": "2", "SeriesInstanceUID": "1.2.88.102"})
    send(study_multi_rep, "t2f", desc="FLAIR_3D", series_index=2, extra_meta={"SeriesNumber": "2", "SeriesInstanceUID": "1.2.88.103"})
    c_mr, _ = send(study_multi_rep, "t1c", desc="t1_mprage_+C", series_index=5, extra_meta={"SeriesInstanceUID": None})
    assert _errors(c_mr) == ""
    by_role = {r["role"]: r for r in qc_reports[-1]["scans_used"]}
    assert by_role["t2f"]["acq_ref"].startswith("uid:103-")
    assert "2 prior:" in by_role["t2f"]["replaced"]
    assert "uid:101-" in by_role["t2f"]["replaced"] and "uid:102-" in by_role["t2f"]["replaced"]
    assert by_role["t1c"]["acq_ref"].startswith("sha:")  # Content-hash fallback when SeriesInstanceUID absent

    # 9. Later-slice and XML-vs-image patient identity mismatches refused with ZERO PII leakage!
    bad_slice_imgs = _meta_images(
        _volume(200), study="1.2.840.fc.slice_pat", description="t1_mprage_+C",
        extra_meta={"PatientID": "SECRET-ONE"},
    )
    m2 = FakeMeta.deserialize(bad_slice_imgs[-1].attribute_string)
    m2["PatientID"] = "SECRET-TWO"
    bad_slice_imgs[-1].attribute_string = m2.serialize()
    c_sp = RecordingConnection(bad_slice_imgs)
    handler.process(c_sp, {"parameters": {"scaninput": "t1c", "sequences": "t1c", "sendoriginal": False}}, None)
    assert "Patient details differ" in _errors(c_sp)
    assert "SECRET-ONE" not in _errors(c_sp) and "SECRET-TWO" not in _errors(c_sp)
    _assert_exact_originals_only(c_sp, _volume(200))

    xml_conflict_meta = SimpleNamespace(subjectInformation=SimpleNamespace(patientID="XML-SECRET"))
    c_xml, _ = send(
        "1.2.840.fc.xml_pat", "t1c", sequences="t1c", desc="t1_mprage_+C",
        extra_meta={"PatientID": "IMG-SECRET"}, metadata=xml_conflict_meta,
    )
    assert "Patient details differ" in _errors(c_xml)
    assert "XML-SECRET" not in _errors(c_xml) and "IMG-SECRET" not in _errors(c_xml)
    _assert_exact_originals_only(c_xml, _volume(200))

    # 10. Lock timeout (fcntl.flock held externally): clear error + originals returned unchanged.
    if getattr(handler, "fcntl", None) is not None:
        study_lock = "1.2.840.fc.lock_timeout"
        sc_lock = handler._StudySidecar({"store": {"root": str(store_root), "hours": 24}}, "gliomoda", study_lock)
        sc_lock._prepare_root()
        fd = os.open(str(sc_lock.lock_path), os.O_CREAT | os.O_RDWR, 0o600)
        handler.fcntl.flock(fd, handler.fcntl.LOCK_EX | handler.fcntl.LOCK_NB)
        monkeypatch.setattr(handler, "LOCK_TIMEOUT_SECONDS", 0.08)
        try:
            c_lt, _ = send(study_lock, "t1c", sequences="t1c", desc="t1_mprage_+C", sendorig=False)
            assert "Could not acquire study lock" in _errors(c_lt)
            _assert_exact_originals_only(c_lt, _volume(200))
        finally:
            handler.fcntl.flock(fd, handler.fcntl.LOCK_UN)
            os.close(fd)


def test_gliomoda_concurrent_processes_serialized_by_flock(tmp_path: Path):
    """Two real OS processes concurrently submitting t2f and t1c for the same study."""
    import subprocess
    import sys

    pytest.importorskip("PIL")
    try:
        import fcntl  # noqa: F401
    except ImportError:
        pytest.skip("fcntl not available on this platform")

    repo_root = Path(__file__).resolve().parents[2]
    desc = _gliomoda_contract_descriptor()
    install_dir = tmp_path / "opt_gliomoda"
    _, digest = _install_fake_cli(install_dir, desc, _TUMOUR_CONTRACT_CLI)
    profile = json.loads(
        (repo_root / "recipes" / "gliomoda-webapp" / "openrecon_profile.json").read_text(
            encoding="utf-8"
        )
    )
    profile["install_dir"] = str(install_dir)
    profile["runtime"]["workspace_root"] = str(tmp_path / "work")
    profile["input"]["store"]["root"] = str(tmp_path / "store")
    profile_path = tmp_path / "openrecon_profile.json"
    profile_path.write_text(json.dumps(profile), encoding="utf-8")

    worker_script = tmp_path / "concurrent_worker.py"
    worker_script.write_text(
        f"""
import copy, importlib.util, json, os, sys
from pathlib import Path

repo = Path({str(repo_root)!r})
sys.path.insert(0, str(repo))
sys.path.insert(0, str(repo / "macros" / "openrecon_webapp"))
import openrecon_webapp as webapp
from builder.tests.test_openrecon_webapp import RecordingConnection
from builder.tests.test_openrecon_webapp_multi_input import MRD, _errors, _meta_images, _volume

role = sys.argv[1]
desc = sys.argv[2]
idx = int(sys.argv[3])
out_file = Path(sys.argv[4])

os.environ["OPENRECON_DESCRIPTOR_SHA256"] = {digest!r}
sys.modules["openrecon_webapp"] = webapp
webapp.ismrmrd = MRD
orig_val = webapp.validate_profile
def val_tmp(p, d=None):
    c = copy.deepcopy(p)
    c["install_dir"] = "/opt/gliomoda"
    c["runtime"]["workspace_root"] = "/tmp/share/gliomoda"
    c["input"]["store"]["root"] = "/tmp/share/store"
    return orig_val(c, d)
webapp.validate_profile = val_tmp

spec = importlib.util.spec_from_file_location("gw", repo / "recipes/gliomoda-webapp/gliomodawebapp.py")
mod = importlib.util.module_from_spec(spec)
sys.modules["gw"] = mod
spec.loader.exec_module(mod)
mod.PROFILE_PATH = Path({str(profile_path)!r})

imgs = _meta_images(
    _volume(200 + idx * 10),
    study="1.2.840.concurrent.1",
    description=desc,
    series_index=idx,
    extra_meta={{"PatientID": "PAT-CONC", "SeriesInstanceUID": f"1.2.840.conc.{{idx}}"}},
)
conn = RecordingConnection(imgs)
mod.process(conn, {{"parameters": {{"scaninput": role, "sequences": "t1c-t2f", "sendoriginal": True}}}}, None)
out_file.write_text(json.dumps({{
    "closed": conn.closed,
    "error": _errors(conn),
    "batches": len(conn.batches),
}}))
""",
        encoding="utf-8",
    )

    out1 = tmp_path / "w1.json"
    out2 = tmp_path / "w2.json"
    p1 = subprocess.Popen([sys.executable, str(worker_script), "t2f", "FLAIR_3D", "1", str(out1)])
    p2 = subprocess.Popen([sys.executable, str(worker_script), "t1c", "t1_mprage_+C", "2", str(out2)])
    assert p1.wait(timeout=60) == 0
    assert p2.wait(timeout=60) == 0

    r1 = json.loads(out1.read_text(encoding="utf-8"))
    r2 = json.loads(out2.read_text(encoding="utf-8"))
    assert r1["closed"] and r2["closed"]
    assert r1["error"] == "" and r2["error"] == ""
    # Exactly one process waited (1 batch) and exactly one ran the CLI (4 batches).
    assert sorted([r1["batches"], r2["batches"]]) == [1, 4]


@pytest.mark.parametrize("sendoriginal", [True, False])
def test_originals_exact_single_delivery_on_every_refusal_and_failure(
    tmp_path: Path, monkeypatch, sendoriginal: bool
):
    pytest.importorskip("PIL")

    # Use 20 slices (> SEND_CHUNK_SIZE=16) so originals span multiple send_image batches!
    multi_batch_vol = _volume(275, shape=(6, 5, 20))

    # --- AURORA paths ---
    aurora_dir = tmp_path / f"aurora_{sendoriginal}"
    aurora_dir.mkdir()
    aurora, _ = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), aurora_dir, monkeypatch
    )

    # 1. AURORA contrast refusal
    c_a_ref = RecordingConnection(_meta_images(multi_batch_vol, description="AX_FLAIR"))
    aurora.process(c_a_ref, {"parameters": {"sendoriginal": sendoriginal}}, None)
    assert c_a_ref.closed and "AURORA requires a post-contrast T1w" in _errors(c_a_ref)
    _assert_exact_originals_only(c_a_ref, multi_batch_vol)

    # 2. AURORA CLI alignment failure
    monkeypatch.setenv("FAKE_CLI_FAIL_MSG", "Alignment failed")
    c_a_cli = RecordingConnection(_meta_images(multi_batch_vol, description="t1_mprage_+C"))
    aurora.process(c_a_cli, {"parameters": {"sendoriginal": sendoriginal}}, None)
    monkeypatch.delenv("FAKE_CLI_FAIL_MSG", raising=False)
    assert c_a_cli.closed and "Alignment failed" in _errors(c_a_cli)
    _assert_exact_originals_only(c_a_cli, multi_batch_vol)

    # --- GlioMODA paths ---
    glio_dir = tmp_path / f"glio_{sendoriginal}"
    glio_dir.mkdir()
    glio, _ = _setup_recipe_env(
        "gliomoda-webapp",
        "gliomodawebapp",
        _gliomoda_contract_descriptor(),
        glio_dir,
        monkeypatch,
    )

    # 3. GlioMODA unselected scaninput
    c_g_unsel = RecordingConnection(
        _meta_images(multi_batch_vol, study="1.2.840.o.1", description="t1_mprage_+C")
    )
    glio.process(c_g_unsel, {"parameters": {"sequences": "t1c", "sendoriginal": sendoriginal}}, None)
    assert c_g_unsel.closed and "No scan type was selected" in _errors(c_g_unsel)
    _assert_exact_originals_only(c_g_unsel, multi_batch_vol)

    # 4. GlioMODA contrast refusal
    c_g_ref = RecordingConnection(
        _meta_images(multi_batch_vol, study="1.2.840.o.2", description="AX_FLAIR")
    )
    glio.process(
        c_g_ref,
        {"parameters": {"scaninput": "t1c", "sequences": "t1c", "sendoriginal": sendoriginal}},
        None,
    )
    assert c_g_ref.closed and "FLAIR" in _errors(c_g_ref)
    _assert_exact_originals_only(c_g_ref, multi_batch_vol)

    # 5. GlioMODA missing StudyInstanceUID assembly error
    c_g_nouid = RecordingConnection(
        _meta_images(multi_batch_vol, study="", description="t1_mprage_+C")
    )
    glio.process(
        c_g_nouid,
        {"parameters": {"scaninput": "t1c", "sequences": "t1c", "sendoriginal": sendoriginal}},
        None,
    )
    assert c_g_nouid.closed and "StudyInstanceUID" in _errors(c_g_nouid)
    _assert_exact_originals_only(c_g_nouid, multi_batch_vol)

    # 6. GlioMODA malformed 1-slice geometry assembly error (fails inside multi_input.assemble)
    one_slice_vol = _volume(275, shape=(6, 5, 1))
    c_g_geom = RecordingConnection(
        _meta_images(one_slice_vol, study="1.2.840.o.geom", description="t1_mprage_+C")
    )
    glio.process(
        c_g_geom,
        {"parameters": {"scaninput": "t1c", "sequences": "t1c", "sendoriginal": sendoriginal}},
        None,
    )
    assert c_g_geom.closed and _errors(c_g_geom) != ""
    _assert_exact_originals_only(c_g_geom, one_slice_vol)

    # 7. GlioMODA waiting-stage originals (voxel exactness!)
    c_g_wait = RecordingConnection(
        _meta_images(multi_batch_vol, study="1.2.840.o.wait", description="FLAIR_3D")
    )
    glio.process(
        c_g_wait,
        {"parameters": {"scaninput": "t2f", "sequences": "t1c-t2f", "sendoriginal": sendoriginal}},
        None,
    )
    assert c_g_wait.closed and _errors(c_g_wait) == ""
    _assert_exact_originals_only(c_g_wait, multi_batch_vol)

    # 8. GlioMODA CLI alignment failure
    monkeypatch.setenv("FAKE_CLI_FAIL_MSG", "SRI24 alignment failed")
    c_g_cli = RecordingConnection(
        _meta_images(multi_batch_vol, study="1.2.840.o.cli", description="t1_mprage_+C")
    )
    glio.process(
        c_g_cli,
        {"parameters": {"scaninput": "t1c", "sequences": "t1c", "sendoriginal": sendoriginal}},
        None,
    )
    monkeypatch.delenv("FAKE_CLI_FAIL_MSG", raising=False)
    assert c_g_cli.closed and "SRI24 alignment failed" in _errors(c_g_cli)
    _assert_exact_originals_only(c_g_cli, multi_batch_vol)
