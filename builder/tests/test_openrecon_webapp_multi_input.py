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
# AURORA & GlioMODA OpenRecon contracts (Design A-G: read-first pre-checks,
# single _StudyStore source of truth, ReplayConnection original recovery,
# strict-accept / strict-refuse / warn-otherwise shared validator)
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

if app == "gliomoda" and sequences_arg != "auto":
    if set(present) != set(sequences_arg.split("-")):
        sys.stderr.write(f"Requested --sequences {sequences_arg} but received {present}\\n")
        sys.exit(2)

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
if "FAKE_CLI_NOTICES" in os.environ:
    qc_payload["notices"] = json.loads(os.environ["FAKE_CLI_NOTICES"])
qc_path = out_dir / "qc-report.json"
qc_path.write_text(json.dumps(qc_payload), encoding="utf-8")
artifacts.append({"role": "qc-report", "path": str(qc_path)})
report.write_text(
    json.dumps({
        "schemaVersion": 1,
        "app": app,
        "operation": "segment",
        "artifacts": artifacts,
        "metrics": {"channels": present, "sequences": sequences_arg, "input_means": input_means, "args": args},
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
        r: [f"--{r}", f"{{input:{r}}}"] for r in ("t2f", "t1n", "t2w")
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
    image_type: int = 1,
    affine=None,
    extra_meta: dict | None = None,
) -> list[StoredImage]:
    imgs = _images(
        volume,
        image_type=image_type,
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


def _reconstruct_mrd_volume(images: list[StoredImage]) -> np.ndarray:
    ordered = sorted(
        images, key=lambda im: (int(im.getHead().slice), int(im.getHead().image_index))
    )
    return np.stack([np.asarray(im.data)[0, 0].T for im in ordered], axis=-1)


def _assert_exact_originals_only(
    conn: RecordingConnection, expected_vol: np.ndarray
) -> None:
    flat = [im for batch in conn.batches for im in batch]
    assert len(flat) == expected_vol.shape[2], (
        f"Expected {expected_vol.shape[2]} original slices once, got {len(flat)}"
    )
    series_ids = {int(im.getHead().image_series_index) for im in flat}
    assert len(series_ids) == 1, f"Expected 1 original series, got {series_ids}"
    assert np.array_equal(_reconstruct_mrd_volume(flat), expected_vol)


def _load_recipe_handler(recipe_name: str, module_name: str, monkeypatch):
    import importlib.util
    import sys

    repo_root = Path(__file__).resolve().parents[2]
    monkeypatch.setitem(sys.modules, "openrecon_webapp", webapp)
    monkeypatch.setattr(
        webapp, "resolve_report_artifacts", webapp.resolve_report_artifacts
    )
    monkeypatch.setattr(webapp.multi_input, "assemble", webapp.multi_input.assemble)
    monkeypatch.setattr(webapp, "ismrmrd", MRD)
    monkeypatch.delitem(sys.modules, "scan_metadata", raising=False)
    path = repo_root / "recipes" / recipe_name / f"{module_name}.py"
    spec = importlib.util.spec_from_file_location(f"test_{module_name}", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, mod.__name__, mod)
    spec.loader.exec_module(mod)
    return mod


def _setup_recipe_env(
    recipe_name: str, module_name: str, descriptor: dict, tmp_path: Path, monkeypatch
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
        return orig_validate(patched, desc)

    monkeypatch.setattr(webapp, "validate_profile", validate_tmp)
    monkeypatch.setattr(multi_input, "STORE_ROOT", str(tmp_path / "store"))
    monkeypatch.setattr(handler, "PROFILE_PATH", tmp_path / "openrecon_profile.json")
    profile["install_dir"] = str(install_dir)
    profile["runtime"]["workspace_root"] = str(tmp_path / "work")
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


def test_shared_scan_metadata_files_are_identical():
    repo_root = Path(__file__).resolve().parents[2]
    aurora_sm = repo_root / "recipes" / "aurora" / "scan_metadata.py"
    glio_sm = repo_root / "recipes" / "gliomoda-webapp" / "scan_metadata.py"
    assert aurora_sm.is_file() and glio_sm.is_file()
    assert aurora_sm.read_bytes() == glio_sm.read_bytes()


# Shared classification corpus under Design E (strict accept / strict refuse / warn otherwise):
# covers all Astra R2 + R3 cases plus realistic Siemens, GE and Philips names in English & German.
_SHARED_CLASSIFICATION_CORPUS: list[tuple[str, dict, object, dict[str, str]]] = [
    # --- Astra R2 + R3 cases ---
    (
        "T1 pre contrast",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 pre-contrast",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 vor KM",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 C-",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 -C",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 o.KM",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 no gad",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 w/o contrast",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 KM frei",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 sin contraste",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 sans contraste",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 MPRAGE pre and post",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 com contraste",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 après injection",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 injecté",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 con mdc",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T2* GRE",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T2star",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T2 SWI",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "DWI T2",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 FLAIR post",
        {},
        None,
        {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T2FLAIR",
        {"EchoTime": "90.0"},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "accept", "t2w": "refuse"},
    ),
    (
        "MP2RAGE",
        {},
        SimpleNamespace(TE=3.0, TI=1600.0, TR=5000.0),
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "MP2RAGE_nativ",
        {},
        SimpleNamespace(TE=3.0, TI=1600.0, TR=5000.0),
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "Unknown sequence",
        {"EchoTime": "3.0"},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    # --- Astra R4 cases (signed/negated contrast, MIP post, separator safety) ---
    (
        "T1 KM-",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 Gd-",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 MPRAGE kein KM",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 MPRAGE keine Kontrastmittel",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 MPRAGE o_KM",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 SE -GD",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 SE -KM",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 SE KM negativ",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 negative contrast",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 minus KM",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    ("MIP post", {}, None, {"t1c": "warn", "t1n": "warn"}),
    ("t1_mprage_sag-KM_iso", {}, None, {"t1c": "warn", "t1n": "warn"}),
    ("T1-MPRAGE-post", {}, None, {"t1c": "warn", "t1n": "warn"}),
    ("t1_mprage_KM-tra", {}, None, {"t1c": "warn", "t1n": "warn"}),
    ("MP-RAGE_+C", {}, None, {"t1c": "accept", "t1n": "refuse"}),
    # --- Astra R5 cases (signed/parenthesized minus, neg, subtraction, fat-sat negation, pre-op) ---
    (
        "T1 KM (-)",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 Gd (-)",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 contrast -",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1_-KM",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 - Gd",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 GD neg",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 Gd no fat sat",
        {},
        None,
        {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 KM ohne FS",
        {},
        None,
        {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 post subtraction",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 post sub",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 +C non fs",
        {},
        None,
        {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1_MPRAGE_w/o_fs_+C",
        {},
        None,
        {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1_MPRAGE_w/o_fs+C",
        {},
        None,
        {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1_MPRAGE_FS_off_Gd",
        {},
        None,
        {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1_MPRAGE_pre-op",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 KM (\u2212)",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 Gd ?",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    # --- Astra R6 cases (fat suppression must not consume contrast negation) ---
    (
        "T1 FS NO contrast",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 fat sat no gad",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 FS no KM",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 post FS no CE",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 post no fat sat",
        {},
        None,
        {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 KM FS no",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1_MPRAGE_fatsat_off_KM",
        {},
        None,
        {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    # --- Astra R7 cases (underscores must not swallow negations; zero beside contrast warns) ---
    (
        "T1_ohne_Fatsat_ohne_KM",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1_no_fat_sat_pre_contrast",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1_no_water_excitation_ohne_KM",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1 FS KM (0)",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1_FS_KM_0",
        {},
        None,
        {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1_MPRAGE_KM_0.8mm",
        {},
        None,
        {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "T1_MPRAGE_KM_01",
        {},
        None,
        {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    # --- Timing & ContrastBolusAgent edge cases ---
    (
        "scan_neutral",
        {},
        SimpleNamespace(TI=2500.0, TR=9000.0),
        {"t1c": "warn", "t1n": "warn", "t2f": "warn", "t2w": "warn"},
    ),
    (
        "scan_neutral",
        {},
        SimpleNamespace(TI=2500.0, TR=9000.0, TE=85.0),
        {"t1c": "refuse", "t1n": "refuse", "t2f": "accept", "t2w": "refuse"},
    ),
    (
        "scan_neutral",
        {"EchoTime": "90.0"},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "warn", "t2w": "warn"},
    ),
    (
        "MPRAGE_1mm",
        {"ContrastBolusAgent": "NONE"},
        None,
        {"t1c": "warn", "t1n": "warn"},
    ),
    (
        "MPRAGE_1mm",
        {"ContrastBolusAgent": "Dotarem"},
        None,
        {"t1c": "accept", "t1n": "refuse"},
    ),
    (
        "MPRAGE_1mm",
        {"ContrastBolusAgent": "Gadovist"},
        None,
        {"t1c": "accept", "t1n": "refuse"},
    ),
    # --- Siemens / GE / Philips post-contrast T1c names (English & German) ---
    (
        "t1_mprage_sag_p2_iso_+C",
        {},
        None,
        {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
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
    # --- Pre-contrast / native T1 names ---
    ("t1_mprage_sag_nativ", {}, None, {"t1c": "refuse", "t1n": "accept"}),
    ("t1_se_tra_ohne_KM", {}, None, {"t1c": "refuse", "t1n": "accept"}),
    ("t1_mprage_sag_o._KM", {}, None, {"t1c": "refuse", "t1n": "accept"}),
    ("t1_se_tra_KM-frei", {}, None, {"t1c": "refuse", "t1n": "accept"}),
    ("t1_mprage_tra_unenhanced", {}, None, {"t1c": "refuse", "t1n": "accept"}),
    ("Ax_T1_FSPGR_PRE_CONTRAST", {}, None, {"t1c": "refuse", "t1n": "accept"}),
    ("3D_T1_TFE_NATIVE", {}, None, {"t1c": "refuse", "t1n": "accept"}),
    ("T1_non_enhanced", {}, None, {"t1c": "refuse", "t1n": "accept"}),
    (
        "T1_FLAIR_tra_nativ",
        {},
        None,
        {"t1c": "refuse", "t1n": "accept", "t2f": "refuse"},
    ),
    # --- Ordinary / ambiguous T1 names without contrast hint -> WARN for both t1c and t1n ---
    ("t1_mprage_sag_p2_iso", {}, None, {"t1c": "warn", "t1n": "warn"}),
    ("t1_mprage_sag_p2_iso_preop", {}, None, {"t1c": "warn", "t1n": "warn"}),
    ("T1W_3D_TFE_SENSE", {}, None, {"t1c": "warn", "t1n": "warn"}),
    ("Ax_3D_BRAVO", {}, None, {"t1c": "warn", "t1n": "warn"}),
    ("scan_04", {}, None, {"t1c": "warn", "t1n": "warn", "t2f": "warn", "t2w": "warn"}),
    ("", {}, None, {"t1c": "warn", "t1n": "warn", "t2f": "warn", "t2w": "warn"}),
    # --- T2-FLAIR ---
    (
        "t2_space_da-fl_sag_p2_iso",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "accept", "t2w": "refuse"},
    ),
    (
        "t2_tirm_tra_dark-fluid_3mm",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "accept", "t2w": "refuse"},
    ),
    (
        "3D_Cube_T2_FLAIR",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "accept", "t2w": "refuse"},
    ),
    (
        "3D_Brain_VIEW_FLAIR",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "accept", "t2w": "refuse"},
    ),
    (
        "Ax_T2_FLAIR_PROPELLER",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "accept", "t2w": "refuse"},
    ),
    # --- Conventional T2w ---
    (
        "t2_tse_tra_512",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "accept"},
    ),
    (
        "t2_blade_tra_p2",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "accept"},
    ),
    (
        "t2_space_sag_p2_iso",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "accept"},
    ),
    (
        "Ax_T2_FRFSE",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "accept"},
    ),
    (
        "T2W_MVXD_tra",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "accept"},
    ),
    (
        "3D_T2_VISTA_SENSE",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "accept"},
    ),
    # --- Non-structural / separate families ---
    (
        "t2_fl2d_tra_hemo",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "ep2d_diff_3scan_trace_p2_ADC",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "swi3d_tra_p2_1.5mm",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "3D_SWAN_Ax",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "tof_fl3d_tra_p2",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
    (
        "AAHead_Scout_32ch",
        {},
        None,
        {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
    ),
]


def test_shared_contrast_classification_corpus_both_handlers(monkeypatch):
    aurora = _load_recipe_handler("aurora", "aurora", monkeypatch)
    glio = _load_recipe_handler("gliomoda-webapp", "gliomodawebapp", monkeypatch)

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
                f"gliomoda role={role} desc={desc!r} extra={extra_meta} timing={seq_params}: expected {expected!r}, got {got_glio!r}"
            )
            if role == "t1c":
                got_aurora = classify(aurora.validate_t1c_metadata, imgs, meta)
                assert got_aurora == expected, (
                    f"aurora desc={desc!r}: expected {expected!r}, got {got_aurora!r}"
                )


def test_aurora_successful_zero_lesions_warnings_mixed_phase_and_cleanup(
    tmp_path: Path, monkeypatch
):
    pytest.importorskip("PIL")
    handler, _ = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), tmp_path, monkeypatch
    )
    qc_reports = _capture_qc_reports(monkeypatch)

    # 1. Ordinary successful run (zero lesions + synthstrip + source_series with acq_ref).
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
    assert (
        getattr(handler._CTX, "aurora", None) is None
    )  # Thread-local cleared in finally.
    assert len(conn.batches) == 4
    assert all(not np.any(im.data) for im in conn.batches[1])  # Zero-lesion mask valid.
    assert np.asarray(conn.batches[3][0].data).shape[-2:] == (1024, 1024)
    assert qc_reports[-1]["source_series"].startswith(
        "t1_mprage_sag_p2_iso_+C (#7, 14:23:05, uid:"
    )
    assert qc_reports[-1]["warnings"] == []

    # 2. Ambiguous T1c name + CLI warning -> runs with both warnings in report.
    monkeypatch.setenv(
        "FAKE_CLI_WARNINGS", json.dumps(["SRI24 residual slightly elevated."])
    )
    conn_w = RecordingConnection(
        _meta_images(_volume(250), description="t1_mprage_preop", series_index=8)
    )
    handler.process(conn_w, {"parameters": {}}, None)
    monkeypatch.delenv("FAKE_CLI_WARNINGS", raising=False)
    assert conn_w.closed and _errors(conn_w) == ""
    assert len(qc_reports[-1]["warnings"]) == 2
    assert any("SRI24 residual" in w for w in qc_reports[-1]["warnings"])
    assert any(
        "could not confirm post-contrast" in w for w in qc_reports[-1]["warnings"]
    )

    # 3. skullstrip=none omits optional brain_mask cleanly.
    conn_none = RecordingConnection(
        _meta_images(_volume(250), description="t1_mprage_tra_KM", series_index=9)
    )
    handler.process(
        conn_none, {"parameters": {"skullstrip": "none", "threshold": 0.7}}, None
    )
    assert conn_none.closed and _errors(conn_none) == "" and len(conn_none.batches) == 3

    # 4. Mixed phase + magnitude: AURORA validates magnitude ONLY, and on refusal/failure returns ALL 6 received images!
    phase_t1c = _meta_images(
        _volume(100), description="T1_POST_+C", series_index=1, image_type=PHASE
    )
    mag_flair = _meta_images(
        _volume(220), description="AX_FLAIR", series_index=2, image_type=1
    )
    for sendorig in (True, False):
        c_mix_ref = RecordingConnection(phase_t1c + mag_flair)
        handler.process(c_mix_ref, {"parameters": {"sendoriginal": sendorig}}, None)
        assert c_mix_ref.closed and "FLAIR" in _errors(c_mix_ref)
        flat = [im for b in c_mix_ref.batches for im in b]
        assert len(flat) == 6
        by_type = {}
        for im in flat:
            by_type.setdefault(int(im.getHead().image_type), []).append(im)
        assert np.array_equal(_reconstruct_mrd_volume(by_type[PHASE]), _volume(100))
        assert np.array_equal(_reconstruct_mrd_volume(by_type[1]), _volume(220))

    # CLI failure on mixed series with sendoriginal=False also recovers ALL 6 received images!
    phase_flair = _meta_images(
        _volume(100), description="AX_FLAIR", series_index=1, image_type=PHASE
    )
    mag_t1c = _meta_images(
        _volume(250), description="T1_POST_+C", series_index=2, image_type=1
    )
    monkeypatch.setenv("FAKE_CLI_FAIL_MSG", "Alignment failed")
    c_mix_cli = RecordingConnection(phase_flair + mag_t1c)
    handler.process(c_mix_cli, {"parameters": {"sendoriginal": False}}, None)
    monkeypatch.delenv("FAKE_CLI_FAIL_MSG", raising=False)
    assert c_mix_cli.closed and "Alignment failed" in _errors(c_mix_cli)
    assert len([im for b in c_mix_cli.batches for im in b]) == 6

    c_mix_ok = RecordingConnection(phase_flair + mag_t1c)
    handler.process(c_mix_ok, {"parameters": {"sendoriginal": True}}, None)
    assert c_mix_ok.closed and _errors(c_mix_ok) == "" and len(c_mix_ok.batches) == 4
    assert qc_reports[-1]["source_series"].startswith("T1_POST_+C (#2, uid:")


def test_gliomoda_24_orders_patient_checks_out_of_set_and_provenance(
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
        "t1c": "t1_mprage_sag_+C",
        "t2f": "t2_space_da-fl_sag",
        "t1n": "t1_mprage_sag_nativ",
        "t2w": "t2_tse_tra_p2",
    }
    role_vals = {"t1c": 200, "t2f": 250, "t1n": 300, "t2w": 350}

    def send(
        study,
        scaninput,
        *,
        sequences="t1c",
        desc="",
        val=200,
        series_index=3,
        shift=0.0,
        sendorig=True,
        extra_meta=None,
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
        params = {"sequences": sequences, "sendoriginal": sendorig}
        if scaninput is not None:
            params["scaninput"] = scaninput
        conn = RecordingConnection(imgs)
        handler.process(conn, {"parameters": params}, metadata)
        assert conn.closed and getattr(handler._CTX, "gliomoda", None) is None
        return conn

    # 1. All 24 arrival orders of 4-sequence study: scans 1-3 wait (0 CLI calls), scan 4 runs ONCE.
    for idx, order in enumerate(itertools.permutations(("t1c", "t2f", "t1n", "t2w"))):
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
                    "PatientID": f"P{idx}",
                },
            )
            assert _errors(conn) == ""
            seen.add(role)
            if step < 3:
                assert cli_calls == calls_before
                _assert_exact_originals_only(conn, _volume(role_vals[role]))
                msg = conn.logs[-1][1]
                assert "t1c-t2f-t1n-t2w" in msg
                for m in ("t1c", "t2f", "t1n", "t2w"):
                    if m not in seen:
                        assert m in msg
            else:
                assert cli_calls == calls_before + 1
                assert (
                    len(conn.batches) == 3
                )  # sendorig=False on step 3 -> seg + brain + qc-report
                assert _metrics(conn)["channels"] == ["t1c", "t2f", "t1n", "t2w"]
                args = _metrics(conn)["args"]
                assert (
                    args[args.index("--sequences") + 1] == "t1c-t2f-t1n-t2w"
                    and "--no-mirror" in args
                )

    # 2. Out-of-set scan: returned unchanged, NOT stored, never reaches CLI.
    calls_before = cli_calls
    c_out = send(
        "1.2.840.out.1", "t2f", sequences="t1c", desc="FLAIR_3D", sendorig=False
    )
    assert _errors(c_out) == "" and cli_calls == calls_before
    _assert_exact_originals_only(c_out, _volume(200))
    assert "outside the chosen scan set" in c_out.logs[-1][1]
    c_t1c = send("1.2.840.out.1", "t1c", sequences="t1c", desc="t1_mprage_+C")
    assert (
        _errors(c_t1c) == ""
        and _metrics(c_t1c)["channels"] == ["t1c"]
        and "--t2f" not in _metrics(c_t1c)["args"]
    )

    # 3. Other patient refused (no PII in error); disjoint/absent patient IDs warn cleanly.
    send(
        "1.2.840.pat.1",
        "t2f",
        sequences="t1c-t2f",
        desc="FLAIR_3D",
        extra_meta={"PatientID": "SECRET-A", "PatientName": "Jane"},
    )
    calls_before = cli_calls
    c_p_err = send(
        "1.2.840.pat.1",
        "t1c",
        sequences="t1c-t2f",
        desc="t1_mprage_+C",
        sendorig=False,
        extra_meta={"PatientID": "SECRET-B"},
    )
    assert cli_calls == calls_before
    assert "Patient details differ" in _errors(c_p_err)
    assert (
        "SECRET-A" not in _errors(c_p_err)
        and "SECRET-B" not in _errors(c_p_err)
        and "Jane" not in _errors(c_p_err)
    )
    _assert_exact_originals_only(c_p_err, _volume(200))

    # Disjoint identifiers (PatientID on FLAIR, only PatientName on T1c): continues WITH visible warning!
    send(
        "1.2.840.pat.2",
        "t2f",
        sequences="t1c-t2f",
        desc="FLAIR_3D",
        extra_meta={"PatientID": "ID_ONLY"},
    )
    c_disjoint = send(
        "1.2.840.pat.2",
        "t1c",
        sequences="t1c-t2f",
        desc="t1_mprage_+C",
        extra_meta={"PatientName": "NAME_ONLY"},
    )
    assert _errors(c_disjoint) == "" and len(c_disjoint.batches) == 4
    assert any("could not be compared" in w for w in qc_reports[-1]["warnings"])

    # 4. Repeat scan replaces earlier copy (latest pixels win) + latest scan set applies + provenance in report.
    send(
        "1.2.840.rep.1",
        "t2f",
        sequences="t1c-t2f",
        desc="FLAIR_old",
        val=220,
        series_index=2,
        extra_meta={
            "SeriesNumber": "2",
            "AcquisitionTime": "091500",
            "PatientID": "P9",
        },
    )
    send(
        "1.2.840.rep.1",
        "t2f",
        sequences="t1c-t2f",
        desc="FLAIR_new",
        val=440,
        series_index=4,
        extra_meta={
            "SeriesNumber": "4",
            "AcquisitionTime": "092130",
            "PatientID": "P9",
        },
    )
    c_rep = send(
        "1.2.840.rep.1",
        "t1c",
        sequences="t1c-t2f",
        desc="t1_mprage_+C",
        val=200,
        series_index=5,
        extra_meta={
            "SeriesNumber": "5",
            "AcquisitionTime": "092545",
            "PatientID": "P9",
        },
    )
    assert _errors(c_rep) == "" and _metrics(c_rep)["input_means"]["t2f"] > 400.0
    qc = qc_reports[-1]
    assert qc["selected_scan_set"] == "t1c-t2f"
    by_role = {r["role"]: r for r in qc["scans_used"]}
    assert (
        by_role["t2f"]["series"] == "FLAIR_new"
        and by_role["t2f"]["series_number"] == "4"
        and by_role["t2f"]["acq_time"] == "09:21:30"
        and by_role["t2f"]["acq_ref"].startswith("uid:")
    )
    assert (
        by_role["t1c"]["series"] == "t1_mprage_+C"
        and by_role["t1c"]["series_number"] == "5"
        and by_role["t1c"]["acq_ref"].startswith("uid:")
    )

    # 5. Astra R4 F1: cross-stored-role patient conflict (FLAIR ID=A, T2 ID=B, T1/T1c no ID, same Name) MUST REFUSE.
    for role, seq, desc, meta in (
        (
            "t2f",
            "t1c-t2f",
            "FLAIR_3D",
            {"PatientID": "ID-AAA", "PatientName": "Shared"},
        ),
        ("t2w", "t1c-t2w", "T2_TSE", {"PatientID": "ID-BBB", "PatientName": "Shared"}),
        ("t1n", "t1c-t1n", "T1_nativ", {"PatientName": "Shared"}),
    ):
        send("1.2.840.r4.f1", role, sequences=seq, desc=desc, extra_meta=meta)
    calls_before = cli_calls
    c_f1 = send(
        "1.2.840.r4.f1",
        "t1c",
        sequences="t1c-t2f-t1n-t2w",
        desc="T1_post_+C",
        sendorig=False,
        extra_meta={"PatientName": "Shared"},
    )
    assert cli_calls == calls_before
    err_f1 = _errors(c_f1)
    assert (
        "Patient details differ across roles" in err_f1
        and "t2f" in err_f1
        and "t2w" in err_f1
    )
    assert "ID-AAA" not in err_f1 and "ID-BBB" not in err_f1 and "Shared" not in err_f1
    _assert_exact_originals_only(c_f1, _volume(200))

    # 6. Astra R4 F2: GlioMODA mixed phase (T1 POST) + magnitude (FLAIR) selected as t1c -> refuses & returns all 6!
    phase_t1 = _meta_images(
        _volume(100),
        study="1.2.840.r4.f2",
        description="T1_POST_+C",
        series_index=1,
        image_type=PHASE,
    )
    mag_fl = _meta_images(
        _volume(220),
        study="1.2.840.r4.f2",
        description="AX_FLAIR",
        series_index=2,
        image_type=1,
    )
    for sendorig in (True, False):
        calls_before = cli_calls
        c_f2 = RecordingConnection(phase_t1 + mag_fl)
        handler.process(
            c_f2,
            {
                "parameters": {
                    "scaninput": "t1c",
                    "sequences": "t1c",
                    "sendoriginal": sendorig,
                }
            },
            None,
        )
        assert c_f2.closed and cli_calls == calls_before and "FLAIR" in _errors(c_f2)
        flat = [im for b in c_f2.batches for im in b]
        assert len(flat) == 6
        by_type = {}
        for im in flat:
            by_type.setdefault(int(im.getHead().image_type), []).append(im)
        assert np.array_equal(_reconstruct_mrd_volume(by_type[PHASE]), _volume(100))
        assert np.array_equal(_reconstruct_mrd_volume(by_type[1]), _volume(220))

    # 7. Astra R4 F3: deterministic interleaving right before assemble sees the ACTUAL stored scan used!
    send(
        "1.2.840.r4.f3a",
        "t2f",
        sequences="t1c-t2f",
        desc="FLAIR_old",
        val=210,
        extra_meta={"PatientID": "PAT-A"},
    )
    store_cls = webapp.multi_input._StudyStore
    orig_load = store_cls.load
    injected_b = [False]

    def interleave_b(self, roles, mrd_mod):
        if not injected_b[0] and "t2f" in roles:
            injected_b[0] = True
            self.save(
                "t2f",
                ["t2f"],
                _meta_images(
                    _volume(260),
                    study="1.2.840.r4.f3a",
                    description="FLAIR_new_B",
                    extra_meta={"PatientID": "PAT-B"},
                ),
                {"description": "FLAIR_new_B"},
            )
        return orig_load(self, roles, mrd_mod)

    monkeypatch.setattr(store_cls, "load", interleave_b)
    calls_before = cli_calls
    c_f3a = send(
        "1.2.840.r4.f3a",
        "t1c",
        sequences="t1c-t2f",
        desc="T1_post_+C",
        sendorig=False,
        extra_meta={"PatientID": "PAT-A"},
    )
    monkeypatch.setattr(store_cls, "load", orig_load)
    assert (
        cli_calls == calls_before
        and "Patient details differ across roles" in _errors(c_f3a)
    )
    _assert_exact_originals_only(c_f3a, _volume(200))

    # Interleaved same-patient replacement updates provenance to FLAIR_new_A (not stale FLAIR_old).
    send(
        "1.2.840.r4.f3b",
        "t2f",
        sequences="t1c-t2f",
        desc="FLAIR_old",
        val=210,
        extra_meta={"PatientID": "PAT-A"},
    )
    injected_a = [False]

    def interleave_a(self, roles, mrd_mod):
        if not injected_a[0] and "t2f" in roles:
            injected_a[0] = True
            self.save(
                "t2f",
                ["t2f"],
                _meta_images(
                    _volume(260),
                    study="1.2.840.r4.f3b",
                    description="FLAIR_new_A",
                    extra_meta={"PatientID": "PAT-A"},
                ),
                {"description": "FLAIR_new_A"},
            )
        return orig_load(self, roles, mrd_mod)

    monkeypatch.setattr(store_cls, "load", interleave_a)
    c_f3b = send(
        "1.2.840.r4.f3b",
        "t1c",
        sequences="t1c-t2f",
        desc="T1_post_+C",
        extra_meta={"PatientID": "PAT-A"},
    )
    monkeypatch.setattr(store_cls, "load", orig_load)
    assert _errors(c_f3b) == ""
    by_role_f3b = {r["role"]: r for r in qc_reports[-1]["scans_used"]}
    assert by_role_f3b["t2f"]["series"] == "FLAIR_new_A"

    # 8. Astra R4 F4: stored unconfirmed FLAIR warning is preserved in the final QC report!
    send(
        "1.2.840.r4.f4",
        "t2f",
        sequences="t1c-t2f",
        desc="unknown",
        extra_meta={"PatientID": "PAT-W"},
    )
    c_f4 = send(
        "1.2.840.r4.f4",
        "t1c",
        sequences="t1c-t2f",
        desc="T1_POST_+C",
        extra_meta={"PatientID": "PAT-W"},
    )
    assert _errors(c_f4) == ""
    assert any("could not confirm T2-FLAIR" in w for w in qc_reports[-1]["warnings"])


@pytest.mark.parametrize("sendoriginal", [True, False])
def test_originals_exact_once_all_paths_derived_invalid_options_and_transport(
    tmp_path: Path, monkeypatch, sendoriginal: bool
):
    pytest.importorskip("PIL")
    multi_vol = _volume(275, shape=(6, 5, 20))  # 20 slices > SEND_CHUNK_SIZE=16

    # --- AURORA ---
    a_dir = tmp_path / f"a_{sendoriginal}"
    a_dir.mkdir()
    aurora, _ = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), a_dir, monkeypatch
    )

    # Contrast refusal (including incoming ImageType=DERIVED!)
    c_ar = RecordingConnection(
        _meta_images(
            multi_vol,
            description="AX_FLAIR",
            extra_meta={"ImageType": "DERIVED\\PRIMARY\\M\\ND"},
        )
    )
    aurora.process(c_ar, {"parameters": {"sendoriginal": sendoriginal}}, None)
    assert c_ar.closed and "FLAIR" in _errors(c_ar)
    _assert_exact_originals_only(c_ar, multi_vol)

    # Invalid option
    c_ao = RecordingConnection(_meta_images(multi_vol, description="t1_mprage_+C"))
    aurora.process(
        c_ao, {"parameters": {"sendoriginal": sendoriginal, "threshold": 99.0}}, None
    )
    assert c_ao.closed and "out of range" in _errors(c_ao)
    _assert_exact_originals_only(c_ao, multi_vol)

    # CLI failure (stderr reaches operator through shared WebappCliError!)
    monkeypatch.setenv("FAKE_CLI_FAIL_MSG", "SRI24 alignment failed: Dice 0.31")
    c_ac = RecordingConnection(
        _meta_images(
            multi_vol,
            description="t1_mprage_+C",
            extra_meta={"ImageType": "DERIVED\\PRIMARY\\M\\ND"},
        )
    )
    aurora.process(c_ac, {"parameters": {"sendoriginal": sendoriginal}}, None)
    monkeypatch.delenv("FAKE_CLI_FAIL_MSG", raising=False)
    assert c_ac.closed and "SRI24 alignment failed: Dice 0.31" in _errors(c_ac)
    _assert_exact_originals_only(c_ac, multi_vol)

    # Transport error in send_image: propagates cleanly without resending.
    class FailingTransport(RecordingConnection):
        def __init__(self, imgs):
            super().__init__(imgs)
            self.send_calls = 0

        def send_image(self, batch):
            self.send_calls += 1
            raise BrokenPipeError("simulated transport drop")

    if sendoriginal:
        c_tr = FailingTransport(_meta_images(_volume(250), description="t1_mprage_+C"))
        aurora.process(c_tr, {"parameters": {"sendoriginal": True}}, None)
        assert (
            c_tr.closed and c_tr.send_calls == 1 and "BrokenPipeError" in _errors(c_tr)
        )

    # --- GlioMODA ---
    g_dir = tmp_path / f"g_{sendoriginal}"
    g_dir.mkdir()
    glio, _ = _setup_recipe_env(
        "gliomoda-webapp",
        "gliomodawebapp",
        _gliomoda_contract_descriptor(),
        g_dir,
        monkeypatch,
    )

    # Unselected scaninput
    c_gu = RecordingConnection(
        _meta_images(multi_vol, study="1.2.840.g.1", description="t1_mprage_+C")
    )
    glio.process(
        c_gu, {"parameters": {"sequences": "t1c", "sendoriginal": sendoriginal}}, None
    )
    assert c_gu.closed and "No scan type was selected" in _errors(c_gu)
    _assert_exact_originals_only(c_gu, multi_vol)

    # Invalid sequences option
    c_go = RecordingConnection(
        _meta_images(multi_vol, study="1.2.840.g.2", description="t1_mprage_+C")
    )
    glio.process(
        c_go,
        {
            "parameters": {
                "scaninput": "t1c",
                "sequences": "bogus",
                "sendoriginal": sendoriginal,
            }
        },
        None,
    )
    assert c_go.closed and "Unsupported 'Scans to use'" in _errors(c_go)
    _assert_exact_originals_only(c_go, multi_vol)

    # Contrast refusal with incoming ImageType=DERIVED\PRIMARY\M\ND (never duplicated!)
    c_gd = RecordingConnection(
        _meta_images(
            multi_vol,
            study="1.2.840.g.3",
            description="AX_FLAIR",
            extra_meta={"ImageType": "DERIVED\\PRIMARY\\M\\ND"},
        )
    )
    glio.process(
        c_gd,
        {
            "parameters": {
                "scaninput": "t1c",
                "sequences": "t1c",
                "sendoriginal": sendoriginal,
            }
        },
        None,
    )
    assert c_gd.closed and "FLAIR" in _errors(c_gd)
    _assert_exact_originals_only(c_gd, multi_vol)

    # Assembly error: missing StudyInstanceUID on multi-scan study
    c_gn = RecordingConnection(
        _meta_images(multi_vol, study="", description="t1_mprage_+C")
    )
    glio.process(
        c_gn,
        {
            "parameters": {
                "scaninput": "t1c",
                "sequences": "t1c-t2f",
                "sendoriginal": sendoriginal,
            }
        },
        None,
    )
    assert c_gn.closed and "StudyInstanceUID" in _errors(c_gn)
    _assert_exact_originals_only(c_gn, multi_vol)

    # Assembly error: 1-slice geometry
    one_vol = _volume(275, shape=(6, 5, 1))
    c_g1 = RecordingConnection(
        _meta_images(one_vol, study="1.2.840.g.4", description="t1_mprage_+C")
    )
    glio.process(
        c_g1,
        {
            "parameters": {
                "scaninput": "t1c",
                "sequences": "t1c",
                "sendoriginal": sendoriginal,
            }
        },
        None,
    )
    assert c_g1.closed and _errors(c_g1) != ""
    _assert_exact_originals_only(c_g1, one_vol)

    # CLI failure (stderr reaches operator through shared WebappCliError!)
    monkeypatch.setenv("FAKE_CLI_FAIL_MSG", "GlioMODA alignment failed: overlap 0.28")
    c_gc = RecordingConnection(
        _meta_images(
            multi_vol,
            study="1.2.840.g.5",
            description="t1_mprage_+C",
            extra_meta={"ImageType": "DERIVED\\PRIMARY\\M\\ND"},
        )
    )
    glio.process(
        c_gc,
        {
            "parameters": {
                "scaninput": "t1c",
                "sequences": "t1c",
                "sendoriginal": sendoriginal,
            }
        },
        None,
    )
    monkeypatch.delenv("FAKE_CLI_FAIL_MSG", raising=False)
    assert c_gc.closed and "GlioMODA alignment failed: overlap 0.28" in _errors(c_gc)
    _assert_exact_originals_only(c_gc, multi_vol)


def test_closed_vocabulary_property_over_generated_names(monkeypatch):
    aurora = _load_recipe_handler("aurora", "aurora", monkeypatch)
    glio = _load_recipe_handler("gliomoda-webapp", "gliomodawebapp", monkeypatch)

    def classify(role: str, desc: str) -> str:
        imgs = _meta_images(
            _volume(200), description=desc, extra_meta={"SeriesDescription": desc}
        )
        try:
            w = glio.validate_role_metadata(role, imgs, None, mrd_mod=MRD)
        except ValueError:
            res = "refuse"
        else:
            res = "warn" if w else "accept"
        if role == "t1c":
            try:
                _, aw = aurora.validate_t1c_metadata(imgs, None, mrd_mod=MRD)
            except ValueError:
                ares = "refuse"
            else:
                ares = "warn" if aw else "accept"
            assert ares == res, f"aurora/gliomoda mismatch on {desc!r}: {ares} vs {res}"
        return res

    # 1. Valid T1c base + ANY negation sign or unknown token is NEVER silently accepted as t1c.
    t1c_bases = (
        "T1 MPRAGE +C",
        "t1_mprage_sag_p2_iso_+C",
        "T1 Gd",
        "T1 KM",
        "3D_T1_BRAVO_POST",
        "t1_vibe_dixon_mit_KM",
    )
    neg_or_unknown = (
        "-",
        "(-)",
        "[-]",
        "\u2212",
        "(\u2212)",
        " - ",
        "_-KM",
        "-GD",
        "KM-",
        "Gd-",
        "-post",
        "neg",
        "no",
        "sub",
        "subtraction",
        "mip",
        "delayed",
        "reconstructed",
        "contraste",
        "injecte",
        "xyz123",
        "?",
        "!",
        "~",
        "w/o",
    )
    for base in t1c_bases:
        assert classify("t1c", base) == "accept", (
            f"base {base!r} should silently accept"
        )
        for suffix in neg_or_unknown:
            candidate = (
                f"{base} {suffix}"
                if not suffix.startswith(("_", "-"))
                else f"{base}{suffix}"
            )
            got = classify("t1c", candidate)
            assert got != "accept", (
                f"contradictory/unknown name {candidate!r} was silently accepted as t1c"
            )

    # 2. Complete fat-suppression negation phrases never cause refusal on valid T1c names.
    for base in ("T1 Gd", "T1 KM", "T1_MPRAGE_+C", "3D_T1_BRAVO_POST"):
        for fs_phrase in (
            "no fat sat",
            "ohne FS",
            "non fs",
            "w/o fs",
            "without fatsat",
            "FS off",
            "fatsat off",
        ):
            got = classify("t1c", f"{base} {fs_phrase}")
            assert got == "accept", (
                f"fat-sat phrase wrongly blocked {base} {fs_phrase}: {got}"
            )

    # 2b. Fat suppression x negation (before/after) x contrast words (both orders):
    #     a negation directly before a contrast word is NEVER accepted silently as t1c and NEVER refused as t1n.
    fs_terms = ("FS", "fat sat", "fatsat", "fat-sat", "SPIR", "SPAIR", "STIR", "DIXON")
    neg_terms = (
        "no",
        "non",
        "ohne",
        "w/o",
        "wo",
        "without",
        "kein",
        "keine",
        "pre",
        "vor",
    )
    contrast_terms = (
        "contrast",
        "kontrast",
        "KM",
        "Gd",
        "gad",
        "CE",
        "enhanced",
        "post",
        "+C",
        "Dotarem",
    )
    for fs in fs_terms:
        for neg in neg_terms:
            for cword in contrast_terms:
                # Negation directly before contrast word (after FS, before FS, and with an earlier "post"):
                for name in (
                    f"T1 {fs} {neg} {cword}",
                    f"T1 post {fs} {neg} {cword}",
                    f"T1 {neg} {cword} {fs}",
                ):
                    assert classify("t1c", name) != "accept", (
                        f"negated contrast accepted silently as t1c: {name!r}"
                    )
                    assert classify("t1n", name) != "refuse", (
                        f"negated contrast refused as t1n: {name!r}"
                    )
                # Ambiguous trailing negation after FS (e.g., "T1 KM FS no") must never silently accept as t1c:
                trailing = f"T1 {cword} {fs} {neg}"
                assert classify("t1c", trailing) != "accept", (
                    f"ambiguous trailing negation accepted silently: {trailing!r}"
                )
            # Negation directly before FS word (allowed fat-sat negation forms) keeps positive T1c accepted:
            if neg in ("no", "non", "ohne", "w/o", "wo", "without"):
                for pos in ("Gd", "KM", "post", "+C", "Dotarem"):
                    for ok_name in (f"T1 {neg} {fs} {pos}", f"T1 {pos} {neg} {fs}"):
                        assert classify("t1c", ok_name) == "accept", (
                            f"valid fat-sat negation blocked: {ok_name!r}"
                        )

    # 3. Names without any explicit refusal statement (other weighting / non-structural / unmistakable native) are NEVER refused.
    neutral_tokens = (
        "series",
        "scan",
        "custom",
        "proto",
        "alpha",
        "beta",
        "delayed",
        "sub",
        "mip",
        "01",
        "v2",
        "recon",
        "xyz",
    )
    for i in range(len(neutral_tokens)):
        name = "_".join(neutral_tokens[i : i + 3])
        for role in ("t1c", "t1n", "t2f", "t2w"):
            assert classify(role, name) != "refuse", (
                f"neutral name {name!r} refused for {role}"
            )
        t1_name = f"T1_MPRAGE_{name}"
        assert classify("t1c", t1_name) == "warn", (
            f"unknown-token T1 name {t1_name!r} should warn for t1c"
        )
        assert classify("t1n", t1_name) == "warn", (
            f"unknown-token T1 name {t1_name!r} should warn for t1n"
        )

    # 4. Separator invariance across the entire shared corpus (spaces, underscores, and mixed separators give identical results).
    import re as _re

    def _variants(name: str) -> tuple[str, str, str]:
        # Split on whitespace/underscores while keeping w/o, [mno].km, decimal numbers, and +/- signs intact.
        parts = [p for p in _re.split(r"[\s_]+", name.strip()) if p]
        if len(parts) <= 1:
            return (name, name, name)
        as_spaces = " ".join(parts)
        as_underscores = "_".join(parts)
        mixed = "".join(
            p
            + (
                ""
                if i == len(parts) - 1
                else ("_" if i % 3 == 0 else ("/" if i % 3 == 1 else " "))
            )
            for i, p in enumerate(parts)
        )
        return (as_spaces, as_underscores, mixed)

    for desc, extra_meta, seq_params, expected_map in _SHARED_CLASSIFICATION_CORPUS:
        if not desc:
            continue
        meta = SimpleNamespace(sequenceParameters=seq_params) if seq_params else None
        for variant in _variants(desc):
            imgs = _meta_images(
                _volume(200),
                description=variant,
                extra_meta={"SeriesDescription": variant, **extra_meta},
            )
            for role, expected in expected_map.items():
                try:
                    w = glio.validate_role_metadata(role, imgs, meta, mrd_mod=MRD)
                    got = "warn" if w else "accept"
                except ValueError:
                    got = "refuse"
                assert got == expected, (
                    f"separator variant {variant!r} (from {desc!r}) role={role}: expected {expected!r}, got {got!r}"
                )

    # 5. Astra R7/B2 cross-field cases: contradictory SeriesDescription vs XML protocolName refuses.
    for sdesc, proto, expected in (
        ("T1_ohne_Fatsat_ohne_KM", "T1_MPRAGE_KM", "refuse"),
        ("T1_no_fat_sat_pre_contrast", "T1_POST", "refuse"),
    ):
        imgs = _meta_images(
            _volume(200), description=sdesc, extra_meta={"SeriesDescription": sdesc}
        )
        xml_meta = SimpleNamespace(
            measurementInformation=SimpleNamespace(protocolName=proto)
        )
        for label_fn, fn in (
            (
                "gliomoda",
                lambda: glio.validate_role_metadata("t1c", imgs, xml_meta, mrd_mod=MRD),
            ),
            (
                "aurora",
                lambda: aurora.validate_t1c_metadata(imgs, xml_meta, mrd_mod=MRD)[1],
            ),
        ):
            try:
                got = "warn" if fn() else "accept"
            except ValueError:
                got = "refuse"
            assert got == expected, (
                f"{label_fn} cross-field ({sdesc!r} vs {proto!r}): expected {expected!r}, got {got!r}"
            )


def test_gliomoda_xml_evidence_propagation_replacement_expiry_and_stripping(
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
    ev_key = handler.scan_metadata.EVIDENCE_META_KEY

    def xml_hdr(
        *,
        protocol: str = "",
        patient_id: str = "",
        patient_name: str = "",
        te=None,
        tr=None,
        ti=None,
    ):
        return SimpleNamespace(
            measurementInformation=SimpleNamespace(protocolName=protocol)
            if protocol
            else None,
            subjectInformation=SimpleNamespace(
                patientID=patient_id or None,
                patientName=patient_name or None,
                patientBirthdate=None,
            ),
            sequenceParameters=SimpleNamespace(TE=te, TR=tr, TI=ti),
        )

    def assert_clean_outputs(
        conn: RecordingConnection, forbidden_pii: tuple[str, ...] = ()
    ) -> None:
        for batch in conn.batches:
            for im in batch:
                raw = getattr(im, "attribute_string", "") or ""
                assert ev_key not in raw, (
                    f"Private {ev_key} leaked into outgoing image metadata!"
                )
                for secret in forbidden_pii:
                    assert secret not in raw, (
                        f"PII {secret!r} leaked into outgoing image metadata!"
                    )
        for _, msg in conn.logs:
            assert ev_key not in str(msg)
            for secret in forbidden_pii:
                assert secret not in str(msg), (
                    f"PII {secret!r} leaked into log message!"
                )

    # 1. Astra R5 F2a: stored FLAIR has XML PatientID="PAT-A" + image PatientName="Test";
    #    incoming T1c has image PatientID="PAT-B" + same PatientName="Test" -> MUST REFUSE!
    flair_a = _meta_images(
        _volume(240),
        study="1.2.840.xml.f2a",
        description="FLAIR_3D",
        extra_meta={"PatientName": "Test", "CustomTag": "keep-f"},
    )
    c_f2a_1 = RecordingConnection(flair_a)
    handler.process(
        c_f2a_1,
        {
            "parameters": {
                "scaninput": "t2f",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        xml_hdr(patient_id="PAT-A"),
    )
    assert c_f2a_1.closed and _errors(c_f2a_1) == ""
    _assert_exact_originals_only(c_f2a_1, _volume(240))
    assert_clean_outputs(c_f2a_1, ("PAT-A",))
    assert (
        ev_key not in flair_a[0].attribute_string
    )  # Caller's original images were not mutated!

    for sendorig in (True, False):
        t1c_b = _meta_images(
            _volume(210),
            study="1.2.840.xml.f2a",
            description="T1_POST_+C",
            extra_meta={
                "PatientID": "PAT-B",
                "PatientName": "Test",
                "CustomTag": "keep-t",
            },
        )
        c_f2a_2 = RecordingConnection(t1c_b)
        handler.process(
            c_f2a_2,
            {
                "parameters": {
                    "scaninput": "t1c",
                    "sequences": "t1c-t2f",
                    "sendoriginal": sendorig,
                }
            },
            None,
        )
        assert c_f2a_2.closed
        err = _errors(c_f2a_2)
        assert (
            "Patient details differ across roles" in err
            and "t1c" in err
            and "t2f" in err
        )
        assert "PAT-A" not in err and "PAT-B" not in err and "Test" not in err
        _assert_exact_originals_only(c_f2a_2, _volume(210))
        assert_clean_outputs(c_f2a_2, ("PAT-A",))
        assert (
            FakeMeta.deserialize(c_f2a_2.batches[0][0].attribute_string)["CustomTag"]
            == "keep-t"
        )

    # 2a. Astra R5 F2b / B2: stored T1c with SeriesDescription="T1 POST" + contradictory XML
    #     protocolName="T1 native" is refused immediately before storage (originals returned).
    c_f2b_refuse = RecordingConnection(
        _meta_images(
            _volume(200),
            study="1.2.840.xml.f2b.refuse",
            description="T1 POST",
            extra_meta={"PatientID": "P-F2B"},
        )
    )
    handler.process(
        c_f2b_refuse,
        {"parameters": {"scaninput": "t1c", "sequences": "t1c-t2f"}},
        xml_hdr(protocol="T1 native"),
    )
    assert c_f2b_refuse.closed and "pre-contrast/native" in _errors(c_f2b_refuse)
    _assert_exact_originals_only(c_f2b_refuse, _volume(200))

    # 2b. Stored T1c with SeriesDescription="T1 POST" + ambiguous XML protocolName="T1 pre and post";
    #     incoming FLAIR completes the set -> XML warning MUST survive storage into qc-report.json!
    c_f2b_1 = RecordingConnection(
        _meta_images(
            _volume(200),
            study="1.2.840.xml.f2b",
            description="T1 POST",
            extra_meta={"PatientID": "P-F2B"},
        )
    )
    handler.process(
        c_f2b_1,
        {"parameters": {"scaninput": "t1c", "sequences": "t1c-t2f"}},
        xml_hdr(protocol="T1 pre and post"),
    )
    assert c_f2b_1.closed and _errors(c_f2b_1) == ""
    c_f2b_2 = RecordingConnection(
        _meta_images(
            _volume(250),
            study="1.2.840.xml.f2b",
            description="3D_Cube_T2_FLAIR",
            extra_meta={"PatientID": "P-F2B"},
        )
    )
    handler.process(
        c_f2b_2, {"parameters": {"scaninput": "t2f", "sequences": "t1c-t2f"}}, None
    )
    assert c_f2b_2.closed and _errors(c_f2b_2) == ""
    assert any(
        "could not confirm post-contrast T1w" in w for w in qc_reports[-1]["warnings"]
    )
    assert_clean_outputs(c_f2b_2)

    # 3. Ordinary study with XML-ONLY metadata (empty SeriesDescription; protocolName & patientID ONLY in XML):
    #    runs cleanly with ZERO false warnings and XML protocol names in scans_used!
    for sendorig in (True, False):
        study = f"1.2.840.xml.clean.{int(sendorig)}"
        fl_imgs = _meta_images(
            _volume(230),
            study=study,
            description="",
            extra_meta={"SeriesDescription": "", "CustomTag": "xml-fl"},
        )
        c_xml_1 = RecordingConnection(fl_imgs)
        handler.process(
            c_xml_1,
            {
                "parameters": {
                    "scaninput": "t2f",
                    "sequences": "t1c-t2f",
                    "sendoriginal": sendorig,
                }
            },
            xml_hdr(protocol="t2_space_da-fl_sag_p2_iso", patient_id="XML-ONLY-SECRET"),
        )
        assert c_xml_1.closed and _errors(c_xml_1) == ""
        assert_clean_outputs(c_xml_1, ("XML-ONLY-SECRET",))

        t1_imgs = _meta_images(
            _volume(205),
            study=study,
            description="",
            extra_meta={"SeriesDescription": "", "CustomTag": "xml-t1"},
        )
        c_xml_2 = RecordingConnection(t1_imgs)
        handler.process(
            c_xml_2,
            {
                "parameters": {
                    "scaninput": "t1c",
                    "sequences": "t1c-t2f",
                    "sendoriginal": sendorig,
                }
            },
            xml_hdr(protocol="t1_mprage_sag_p2_iso_+C", patient_id="XML-ONLY-SECRET"),
        )
        assert c_xml_2.closed and _errors(c_xml_2) == ""
        assert len(c_xml_2.batches) == (4 if sendorig else 3)
        assert qc_reports[-1]["warnings"] == []
        by_role = {r["role"]: r for r in qc_reports[-1]["scans_used"]}
        assert by_role["t2f"]["series"] == "t2_space_da-fl_sag_p2_iso"
        assert by_role["t1c"]["series"] == "t1_mprage_sag_p2_iso_+C"
        assert "XML-ONLY-SECRET" not in json.dumps(qc_reports[-1])
        assert_clean_outputs(c_xml_2, ("XML-ONLY-SECRET",))
        if sendorig:
            assert np.array_equal(
                _reconstruct_mrd_volume(c_xml_2.batches[0]), _volume(205)
            )
            assert (
                FakeMeta.deserialize(c_xml_2.batches[0][0].attribute_string)[
                    "CustomTag"
                ]
                == "xml-t1"
            )

    # 4. Replacement: resending stored FLAIR replaces its GliomodaEvidence atomically with the scan.
    study_rep = "1.2.840.xml.replace"
    c_r1 = RecordingConnection(
        _meta_images(
            _volume(220),
            study=study_rep,
            description="",
            extra_meta={"SeriesDescription": ""},
        )
    )
    handler.process(
        c_r1,
        {"parameters": {"scaninput": "t2f", "sequences": "t1c-t2f"}},
        xml_hdr(protocol="t2_space_da-fl_sag_p2_iso", patient_id="OLD-PAT"),
    )
    c_r2 = RecordingConnection(
        _meta_images(
            _volume(410),
            study=study_rep,
            description="",
            extra_meta={"SeriesDescription": ""},
        )
    )
    handler.process(
        c_r2,
        {"parameters": {"scaninput": "t2f", "sequences": "t1c-t2f"}},
        xml_hdr(protocol="3D_Cube_T2_FLAIR", patient_id="NEW-PAT"),
    )
    c_r3 = RecordingConnection(
        _meta_images(
            _volume(200),
            study=study_rep,
            description="",
            extra_meta={"SeriesDescription": ""},
        )
    )
    handler.process(
        c_r3,
        {"parameters": {"scaninput": "t1c", "sequences": "t1c-t2f"}},
        xml_hdr(protocol="t1_mprage_sag_+C", patient_id="NEW-PAT"),
    )
    assert c_r3.closed and _errors(c_r3) == ""
    assert qc_reports[-1]["warnings"] == []
    assert {r["role"]: r["series"] for r in qc_reports[-1]["scans_used"]}[
        "t2f"
    ] == "3D_Cube_T2_FLAIR"
    assert_clean_outputs(c_r3, ("OLD-PAT", "NEW-PAT"))

    # 5. Expiry: aging stored .scan past store.hours removes its evidence together with the scan.
    study_exp = "1.2.840.xml.expire"
    c_e1 = RecordingConnection(
        _meta_images(
            _volume(225),
            study=study_exp,
            description="",
            extra_meta={"SeriesDescription": ""},
        )
    )
    handler.process(
        c_e1,
        {"parameters": {"scaninput": "t2f", "sequences": "t1c-t2f"}},
        xml_hdr(protocol="3D_Cube_T2_FLAIR", patient_id="EXPIRED-PAT"),
    )
    expired_files = list((tmp_path / "store").glob("*/*.scan"))
    old_ts = time.time() - (25 * 3600)
    for sf in expired_files:
        os.utime(sf, (old_ts, old_ts))
    c_e2 = RecordingConnection(
        _meta_images(_volume(200), study=study_exp, description="t1_mprage_sag_+C")
    )
    handler.process(
        c_e2,
        {"parameters": {"scaninput": "t1c", "sequences": "t1c-t2f"}},
        xml_hdr(patient_id="FRESH-PAT"),
    )
    assert c_e2.closed and _errors(c_e2) == ""
    assert "Waiting for t2f" in c_e2.logs[-1][1]
    assert_clean_outputs(c_e2, ("EXPIRED-PAT", "FRESH-PAT"))

    # 6. Real ismrmrd.Image + ismrmrd.Meta round-trip: clone, store, load, strip without mutating original.
    ismrmrd = pytest.importorskip("ismrmrd")
    arr = np.arange(30, dtype=np.uint16).reshape(1, 1, 5, 6)
    real_img = ismrmrd.Image.from_array(arr, transpose=False)
    m = ismrmrd.Meta()
    m["SeriesDescription"] = "T1_POST_+C"
    m["EmptyTag"] = ""
    m["CustomKeep"] = "preserved"
    orig_wire_xml = m.serialize()
    real_img.attribute_string = orig_wire_xml
    orig_attr = real_img.attribute_string
    assert real_img.meta["EmptyTag"] is None  # ismrmrd deserializes <value /> as None
    assert (
        handler.scan_metadata.text(
            handler.scan_metadata.meta_dict(real_img, ismrmrd).get("EmptyTag")
        )
        == ""
    )
    ev_json = handler.scan_metadata.build_evidence_json(
        [real_img], xml_hdr(protocol="t1_mprage_+C", patient_id="REAL-PAT"), ismrmrd
    )
    copies = handler.scan_metadata.attach_evidence_copies([real_img], ev_json, ismrmrd)
    assert (
        real_img.attribute_string == orig_attr
        and ev_key not in real_img.attribute_string
    )
    assert ev_key in copies[0].attribute_string
    assert "<value>None</value>" not in copies[0].attribute_string
    monkeypatch.setattr(multi_input, "STORE_ROOT", str(tmp_path / "real_store"))
    store = multi_input._StudyStore({"store": {"hours": 1}}, "gliomoda", "1.2.3")
    store.save("t1c", ["t1c"], copies, {})
    ((_, loaded),) = store.load(["t1c"], ismrmrd)
    assert handler.scan_metadata.extract_patient_ids(loaded, None, ismrmrd) == {
        "patient_id": ("real-pat",)
    }
    stripped = handler.scan_metadata.strip_evidence_batch(loaded, ismrmrd)
    assert ev_key not in stripped[0].attribute_string
    assert "<value>None</value>" not in stripped[0].attribute_string
    assert stripped[0].attribute_string == orig_wire_xml
    restored_meta = ismrmrd.Meta.deserialize(stripped[0].attribute_string)
    assert (
        restored_meta["SeriesDescription"] == "T1_POST_+C"
        and restored_meta["CustomKeep"] == "preserved"
    )
    np.testing.assert_array_equal(stripped[0].data, arr)


def test_aurora_ignores_incoming_gliomoda_evidence_and_stripping_fails_closed(
    tmp_path: Path, monkeypatch
):
    pytest.importorskip("PIL")
    a_dir = tmp_path / "aurora"
    a_dir.mkdir()
    aurora, _ = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), a_dir, monkeypatch
    )
    qc_reports = _capture_qc_reports(monkeypatch)
    ev_key = aurora.scan_metadata.EVIDENCE_META_KEY
    spoof_ev = json.dumps(
        {"series_description": "spoofed_series", "protocol_name": "T1_POST_+C"}
    )

    # 1. AURORA ignores incoming GliomodaEvidence for BOTH validation and provenance.
    imgs_named = _meta_images(
        _volume(250),
        description="T1",
        extra_meta={"SeriesDescription": "T1", ev_key: spoof_ev},
    )
    label_named, warn_named = aurora.validate_t1c_metadata(
        imgs_named, None, mrd_mod=MRD
    )
    assert (
        warn_named
        and "spoofed_series" not in label_named
        and "T1_POST_+C" not in label_named
    )

    conn_a = RecordingConnection(imgs_named)
    aurora.process(conn_a, {"parameters": {}}, None)
    assert conn_a.closed and _errors(conn_a) == ""
    assert any(
        "could not confirm post-contrast" in w for w in qc_reports[-1]["warnings"]
    )
    assert qc_reports[-1]["source_series"].startswith("T1 (")
    assert "spoofed_series" not in qc_reports[-1]["source_series"]

    imgs_empty = _meta_images(
        _volume(250),
        description="",
        extra_meta={"SeriesDescription": "", ev_key: spoof_ev},
    )
    label_empty, warn_empty = aurora.validate_t1c_metadata(
        imgs_empty, None, mrd_mod=MRD
    )
    assert (
        warn_empty
        and "spoofed_series" not in label_empty
        and "T1_POST_+C" not in label_empty
    )

    # 2. Evidence removal fails closed: if stripping fails on an originals batch, untouched originals are sent;
    #    if stripping fails on an image without a clean untouched original (e.g. derived), raise instead of leaking.
    sm = aurora.scan_metadata
    untouched = _meta_images(
        _volume(215), description="T1_POST_+C", extra_meta={"CustomTag": "clean-orig"}
    )
    tainted_orig = sm.attach_evidence_copies(untouched, spoof_ev, MRD)
    tainted_derived = sm.attach_evidence_copies(
        _meta_images(_volume(999), description="SEG"), spoof_ev, MRD
    )

    class BrokenMeta:
        @staticmethod
        def deserialize(raw):
            raise RuntimeError("corrupt meta")

    broken_mrd = SimpleNamespace(Image=StoredImage, Meta=BrokenMeta, IMTYPE_MAGNITUDE=1)
    inner = RecordingConnection([])
    replay = sm.ReplayConnection(
        inner, tainted_orig, untouched, "GlioMODA", webapp, broken_mrd
    )

    # 2a. Tainted original recovers the clean untouched original (exact voxels + original metadata, no GliomodaEvidence).
    replay.send_image(tainted_orig)
    assert len(inner.batches) == 1 and len(inner.batches[0]) == len(untouched)
    assert all(ev_key not in (im.attribute_string or "") for im in inner.batches[0])
    assert np.array_equal(_reconstruct_mrd_volume(inner.batches[0]), _volume(215))
    assert (
        FakeMeta.deserialize(inner.batches[0][0].attribute_string)["CustomTag"]
        == "clean-orig"
    )

    # 2b. Tainted derived image (no matching clean original) MUST raise and NEVER be sent!
    sent_before = len(inner.batches)
    with pytest.raises(RuntimeError, match=ev_key):
        replay.send_image(tainted_derived)
    assert len(inner.batches) == sent_before

    # 2c. mrd_mod=None with tainted image and no fallback also fails closed.
    with pytest.raises(RuntimeError, match=ev_key):
        sm.strip_evidence_batch(tainted_derived, None)

    # 2d. Astra R7: ambiguous fallback (identical blank slices sharing slice=0) MUST NOT guess on restamped copies.
    blank_origs: list[StoredImage] = []
    for idx in range(1, 5):
        im = _meta_images(
            _volume(0, shape=(6, 5, 1)),
            description="T1_POST_+C",
            extra_meta={"IdxTag": str(idx)},
        )[0]
        h = im.getHead()
        h.slice = 0
        h.image_index = idx
        im.setHead(h)
        blank_origs.append(im)
    tainted_direct = sm.attach_evidence_copies(blank_origs, spoof_ev, MRD)
    # Restamped copies are fresh Image objects (not identical Python objects to tainted_direct).
    restamped_tainted = []
    for idx, src in enumerate(tainted_direct, start=10):
        c = copy.copy(src)
        h = copy.copy(src.getHead())
        h.image_index = idx
        c.setHead(h)
        restamped_tainted.append(c)

    inner_ambig = RecordingConnection([])
    replay_ambig = sm.ReplayConnection(
        inner_ambig, tainted_direct, blank_origs, "GlioMODA", webapp, broken_mrd
    )
    # Restamped copies with ambiguous fallback keys MUST raise instead of duplicating slice 4!
    with pytest.raises(RuntimeError, match=ev_key):
        replay_ambig.send_image(restamped_tainted)
    assert len(inner_ambig.batches) == 0

    # Direct copies (exact 1-to-1 object link from items -> originals) still recover each original cleanly!
    replay_ambig.send_image(tainted_direct)
    assert len(inner_ambig.batches) == 1
    assert [
        FakeMeta.deserialize(im.attribute_string)["IdxTag"]
        for im in inner_ambig.batches[0]
    ] == ["1", "2", "3", "4"]


@pytest.mark.parametrize(
    ("recipe_name", "module_name", "descriptor_fn", "base_params"),
    [
        ("aurora", "aurora", _aurora_contract_descriptor, {}),
        (
            "gliomoda-webapp",
            "gliomodawebapp",
            _gliomoda_contract_descriptor,
            {"scaninput": "t1c", "sequences": "t1c"},
        ),
    ],
)
def test_fixed_notice_on_normal_empty_and_warning_results(
    tmp_path: Path, monkeypatch, recipe_name, module_name, descriptor_fn, base_params
):
    pytest.importorskip("PIL")
    handler, _ = _setup_recipe_env(
        recipe_name, module_name, descriptor_fn(), tmp_path, monkeypatch
    )
    qc_reports = _capture_qc_reports(monkeypatch)
    fixed = handler.scan_metadata.FIXED_NOTICE
    short_notice = "Skull-base/small tumours can be missed. Not for diagnosis."

    def run_case(
        desc: str, *, nonzero: bool = False, cli_notices=None, cli_warnings=None
    ):
        if nonzero:
            monkeypatch.setenv("FAKE_CLI_NONZERO_SEG", "1")
        else:
            monkeypatch.delenv("FAKE_CLI_NONZERO_SEG", raising=False)
        if cli_notices is not None:
            monkeypatch.setenv("FAKE_CLI_NOTICES", json.dumps(cli_notices))
        else:
            monkeypatch.delenv("FAKE_CLI_NOTICES", raising=False)
        if cli_warnings is not None:
            monkeypatch.setenv("FAKE_CLI_WARNINGS", json.dumps(cli_warnings))
        else:
            monkeypatch.delenv("FAKE_CLI_WARNINGS", raising=False)
        vol = _volume(260)
        imgs = _meta_images(
            vol,
            study=f"1.2.840.notice.{recipe_name}.{len(qc_reports)}",
            description=desc,
            extra_meta={"SeriesDescription": desc},
        )
        conn = RecordingConnection(imgs)
        handler.process(
            conn, {"parameters": {**base_params, "sendoriginal": True}}, None
        )
        assert conn.closed and _errors(conn) == "" and len(conn.batches) == 4
        # Originals remain completely unchanged (exact voxels, no notice stamped onto originals).
        assert np.array_equal(_reconstruct_mrd_volume(conn.batches[0]), vol)
        orig_meta = FakeMeta.deserialize(conn.batches[0][0].attribute_string)
        assert short_notice not in str(orig_meta.get("ImageComments", ""))
        # Every derived series (segmentation, brain_mask, qc-report) carries the short notice in ImageComments.
        for derived_batch in conn.batches[1:]:
            dmeta = FakeMeta.deserialize(derived_batch[0].attribute_string)
            assert short_notice in dmeta["ImageComments"]
            assert dmeta["ImageComment"] == dmeta["ImageComments"]
        return conn, qc_reports[-1]

    # 1. Normal non-empty result with the REAL shortened CLI notice (skullstrip=none / atlas bypass):
    #    FIXED_NOTICE is always first, and the CLI's shortened variant is dropped so it never duplicates or replaces it.
    short_cli_notice = fixed.replace(" Check the brain mask.", "")
    _, qc_short = run_case(
        "t1_mprage_sag_+C", nonzero=True, cli_notices=[short_cli_notice]
    )
    assert list(qc_short.keys())[0] == "notices"
    assert qc_short["notices"] == [fixed]
    assert qc_short["warnings"] == []
    lines_short = webapp.grid_qc.report_lines(qc_short)
    assert lines_short[0] == f"Notices: {fixed}"
    assert not any(line.startswith("Warnings:") for line in lines_short)

    # 1b. Extra distinct CLI notices are preserved after FIXED_NOTICE (deduplicated), while exact/shortened variants are dropped.
    extra_notice = "Atlas input bypass was used."
    _, qc_extra = run_case(
        "t1_mprage_sag_+C",
        nonzero=True,
        cli_notices=[short_cli_notice, extra_notice, fixed, extra_notice],
    )
    assert qc_extra["notices"] == [fixed, extra_notice]
    assert qc_extra["warnings"] == []
    assert (
        webapp.grid_qc.report_lines(qc_extra)[0] == f"Notices: {fixed}, {extra_notice}"
    )

    # 1c. Non-list / empty / whitespace-only notices always normalize to [FIXED_NOTICE].
    for bad_raw in (None, "", "   ", [], ["", "  "], 123, {"text": "x"}):
        assert handler.scan_metadata.normalize_notices(bad_raw) == [fixed]

    # 2. Empty (zero-lesion) result with `notices` field missing -> falls back to FIXED_NOTICE, 0 warnings.
    conn_empty, qc_empty = run_case("t1_mprage_sag_+C", nonzero=False, cli_notices=None)
    assert all(not np.any(im.data) for im in conn_empty.batches[1])
    assert qc_empty["notices"] == [fixed]
    assert qc_empty["warnings"] == []
    assert webapp.grid_qc.report_lines(qc_empty)[0] == f"Notices: {fixed}"

    # 3. Warning result (ambiguous name + CLI warning) with empty CLI notices -> fallback FIXED_NOTICE, warnings intact & separate.
    _, qc_warn = run_case(
        "t1_mprage_preop",
        nonzero=True,
        cli_notices=[],
        cli_warnings=["Registration residual elevated."],
    )
    assert qc_warn["notices"] == [fixed]
    assert len(qc_warn["warnings"]) == 2
    assert fixed not in qc_warn["warnings"]
    lines_warn = webapp.grid_qc.report_lines(qc_warn)
    assert lines_warn[0] == f"Notices: {fixed}"
    assert any(line.startswith("Warnings:") for line in lines_warn)

    # 4. Label, OpenReconREADME.md, and build.yaml readme all carry the full fixed notice text.
    repo_root = Path(__file__).resolve().parents[2] / "recipes" / recipe_name
    label = json.loads((repo_root / "OpenReconLabel.json").read_text(encoding="utf-8"))
    assert label["general"]["regulatory_information"]["safety_advices"] == fixed
    readme_text = " ".join(
        (repo_root / "OpenReconREADME.md").read_text(encoding="utf-8").split()
    )
    build_text = " ".join(
        (repo_root / "build.yaml").read_text(encoding="utf-8").split()
    )
    assert fixed in readme_text and fixed in build_text


def test_multivalued_metadata_identity_study_and_sequence_both_apps(
    tmp_path: Path, monkeypatch
):
    """Astra B2: multi-valued metadata for identity, study, and sequence/contrast in both apps."""
    pytest.importorskip("PIL")
    a_dir = tmp_path / "aurora"
    g_dir = tmp_path / "gliomoda"
    a_dir.mkdir()
    g_dir.mkdir()
    aurora, _ = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), a_dir, monkeypatch
    )
    aurora_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    glio, _ = _setup_recipe_env(
        "gliomoda-webapp",
        "gliomodawebapp",
        _gliomoda_contract_descriptor(),
        g_dir,
        monkeypatch,
    )
    qc_reports = _capture_qc_reports(monkeypatch)

    def classify_role(role: str, extra_meta: dict, xml_meta=None) -> tuple[str, str]:
        imgs = _meta_images(_volume(210), description="x", extra_meta=extra_meta)
        try:
            g_res = glio.validate_role_metadata(role, imgs, xml_meta, mrd_mod=MRD)
            g_out = "warn" if g_res else "accept"
        except ValueError:
            g_out = "refuse"
        if role != "t1c":
            return g_out, g_out
        try:
            _, a_w = aurora.validate_t1c_metadata(imgs, xml_meta, mrd_mod=MRD)
            a_out = "warn" if a_w else "accept"
        except ValueError:
            a_out = "refuse"
        return a_out, g_out

    # 1. Contradictory multi-valued descriptions/protocols must REFUSE regardless of order or duplicates.
    for role, extra in (
        ("t1c", {"SeriesDescription": ["T1c", "T1_no_contrast"]}),
        ("t1c", {"SeriesDescription": ["T1_no_contrast", "T1c"]}),
        ("t1c", {"SeriesDescription": ["T1c", "T1c", "T1_no_contrast"]}),
        ("t1c", {"SeriesDescription": ["T1c", "FLAIR"]}),
        ("t1c", {"SeriesDescription": ["FLAIR", "T1c"]}),
        (
            "t1c",
            {"SeriesDescription": "T1c", "ProtocolName": ["T1_MPRAGE_+C", "T2_TSE"]},
        ),
        (
            "t1c",
            {"SeriesDescription": "T1c", "SequenceDescription": ["T1c", "DWI_b1000"]},
        ),
        (
            "t1c",
            {
                "SeriesDescription": "T1_MPRAGE",
                "ContrastBolusAgent": ["Dotarem", "NONE"],
            },
        ),
        ("t1c", {"SeriesDescription": "T1_MPRAGE_+C", "EchoTime": ["3.0", "95.0"]}),
        ("t1n", {"SeriesDescription": ["T1_nativ", "T1c"]}),
        ("t1n", {"SeriesDescription": ["T1c", "T1_nativ"]}),
        ("t2f", {"SeriesDescription": ["T2_FLAIR", "T1_MPRAGE"]}),
        ("t2f", {"SeriesDescription": ["T2_FLAIR", "T2_TSE"]}),
        ("t2w", {"SeriesDescription": ["T2_TSE", "T2_FLAIR"]}),
        ("t2w", {"SeriesDescription": ["T2_TSE", "T1_MPRAGE"]}),
    ):
        a_out, g_out = classify_role(role, extra)
        assert a_out == "refuse" and g_out == "refuse", (
            f"expected refuse for role={role} extra={extra!r}, got aurora={a_out}, glio={g_out}"
        )

    # Non-contradictory multi-valued sets (order & duplicates ignored) still accept silently.
    for role, extra in (
        ("t1c", {"SeriesDescription": ["t1_mprage_sag_+C", "t1_mprage_sag_+C"]}),
        ("t1c", {"SeriesDescription": ["t1_mprage_sag", "+C"]}),
        ("t1c", {"SeriesDescription": ["+C", "t1_mprage_sag"]}),
        (
            "t1c",
            {"SeriesDescription": "MPRAGE_1mm", "ContrastBolusAgent": ["", "Dotarem"]},
        ),
        ("t1c", {"SeriesDescription": "t1_mprage_+C", "EchoTime": ["3.0", "3.0"]}),
        ("t2f", {"SeriesDescription": ["t2_flair", "t2_space_da-fl"]}),
        ("t2w", {"SeriesDescription": ["t2_tse", "t2_tse_tra"]}),
    ):
        a_out, g_out = classify_role(role, extra)
        assert a_out == "accept" and g_out == "accept", (
            f"expected accept for role={role} extra={extra!r}, got aurora={a_out}, glio={g_out}"
        )

    # Cross-slice contradiction (slice 0 T1c, slice 1 FLAIR or T1_no_contrast) refuses in both apps.
    for bad_desc in ("T1_no_contrast", "FLAIR"):
        imgs_a = _meta_images(
            _volume(210),
            description="t1_mprage_+C",
            extra_meta={"SeriesDescription": "t1_mprage_+C"},
        )
        m_bad = FakeMeta.deserialize(imgs_a[1].attribute_string)
        m_bad["SeriesDescription"] = bad_desc
        imgs_a[1].attribute_string = m_bad.serialize()
        with pytest.raises(ValueError):
            aurora.validate_t1c_metadata(imgs_a, None, mrd_mod=MRD)
        with pytest.raises(ValueError):
            glio.validate_role_metadata("t1c", imgs_a, None, mrd_mod=MRD)

    # 2. Multi-valued PatientID / PatientName / PatientBirthDate across roles in GlioMODA.
    # Conflicting ["COMMON", "ID-A"] vs ["COMMON", "ID-B"] -> REFUSED.
    st_conflict = "1.2.840.mv.conflict"
    c1 = RecordingConnection(
        _meta_images(
            _volume(211),
            study=st_conflict,
            description="t2_space_da-fl_sag",
            extra_meta={
                "SeriesDescription": "t2_space_da-fl_sag",
                "PatientID": ["COMMON", "ID-A"],
            },
        )
    )
    glio.process(
        c1,
        {
            "parameters": {
                "scaninput": "t2f",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        None,
    )
    assert c1.closed and _errors(c1) == ""
    c2 = RecordingConnection(
        _meta_images(
            _volume(212),
            study=st_conflict,
            description="t1_mprage_sag_+C",
            extra_meta={
                "SeriesDescription": "t1_mprage_sag_+C",
                "PatientID": ["COMMON", "ID-B"],
            },
        )
    )
    glio.process(
        c2,
        {
            "parameters": {
                "scaninput": "t1c",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        None,
    )
    err2 = _errors(c2)
    assert c2.closed and "Patient details differ across roles" in err2
    assert "ID-A" not in err2 and "ID-B" not in err2 and "COMMON" not in err2
    assert len(c2.batches) == 1  # originals returned once

    # Equal sets in different order with duplicates (["COMMON", "ID-A"] vs ["ID-A", "COMMON", "COMMON"]) -> PASS without patient warning.
    st_equal = "1.2.840.mv.equal"
    c3 = RecordingConnection(
        _meta_images(
            _volume(213),
            study=st_equal,
            description="t2_space_da-fl_sag",
            extra_meta={
                "SeriesDescription": "t2_space_da-fl_sag",
                "PatientID": ["COMMON", "ID-A"],
                "PatientName": ["Doe^John", "Alias"],
                "PatientBirthDate": ["19800101"],
            },
        )
    )
    glio.process(
        c3,
        {
            "parameters": {
                "scaninput": "t2f",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        None,
    )
    c4 = RecordingConnection(
        _meta_images(
            _volume(214),
            study=st_equal,
            description="t1_mprage_sag_+C",
            extra_meta={
                "SeriesDescription": "t1_mprage_sag_+C",
                "PatientID": ["ID-A", "COMMON", "COMMON"],
                "PatientName": ["Alias", "Doe^John", "Alias"],
                "PatientBirthDate": ["19800101", "19800101"],
            },
        )
    )
    glio.process(
        c4,
        {
            "parameters": {
                "scaninput": "t1c",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        None,
    )
    assert c4.closed and _errors(c4) == "" and len(c4.batches) == 3
    assert qc_reports[-1]["warnings"] == []

    # Genuinely missing patient ID on one role keeps the accepted warning.
    st_missing = "1.2.840.mv.missing"
    c5 = RecordingConnection(
        _meta_images(
            _volume(215),
            study=st_missing,
            description="t2_space_da-fl_sag",
            extra_meta={
                "SeriesDescription": "t2_space_da-fl_sag",
                "PatientID": ["COMMON", "ID-A"],
            },
        )
    )
    glio.process(
        c5,
        {
            "parameters": {
                "scaninput": "t2f",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        None,
    )
    c6 = RecordingConnection(
        _meta_images(
            _volume(216),
            study=st_missing,
            description="t1_mprage_sag_+C",
            extra_meta={"SeriesDescription": "t1_mprage_sag_+C"},
        )
    )
    glio.process(
        c6,
        {
            "parameters": {
                "scaninput": "t1c",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        None,
    )
    assert c6.closed and _errors(c6) == "" and len(c6.batches) == 3
    assert any(
        "Patient identity could not be compared" in w
        for w in qc_reports[-1]["warnings"]
    )

    # 3. Within-scan conflicting multi-valued PatientID refuses in BOTH aurora and gliomoda-webapp.
    imgs_pat_mix = _meta_images(
        _volume(217),
        study="1.2.840.mv.within",
        description="t1_mprage_sag_+C",
        extra_meta={
            "SeriesDescription": "t1_mprage_sag_+C",
            "PatientID": ["COMMON", "ID-A"],
        },
    )
    m_s1 = FakeMeta.deserialize(imgs_pat_mix[1].attribute_string)
    m_s1["PatientID"] = ["COMMON", "ID-B"]
    imgs_pat_mix[1].attribute_string = m_s1.serialize()
    for mod, params in (
        (aurora, {"sendoriginal": False}),
        (glio, {"scaninput": "t1c", "sequences": "t1c", "sendoriginal": False}),
    ):
        conn = RecordingConnection(imgs_pat_mix)
        mod.process(conn, {"parameters": params}, None)
        assert conn.closed and "Patient details differ within this scan" in _errors(
            conn
        )
        assert len(conn.batches) == 1

    # 4. Multi-valued conflicting StudyInstanceUID refuses in BOTH aurora and gliomoda-webapp; duplicates pass.
    imgs_st_bad = _meta_images(
        _volume(218),
        study="1.2.840.st.a",
        description="t1_mprage_sag_+C",
        extra_meta={
            "SeriesDescription": "t1_mprage_sag_+C",
            "StudyInstanceUID": ["1.2.840.st.a", "1.2.840.st.b"],
        },
    )
    for mod, params in (
        (aurora, {"sendoriginal": False}),
        (glio, {"scaninput": "t1c", "sequences": "t1c", "sendoriginal": False}),
    ):
        conn = RecordingConnection(imgs_st_bad)
        mod.process(conn, {"parameters": params}, None)
        assert conn.closed and "StudyInstanceUID differs" in _errors(conn)
        assert len(conn.batches) == 1

    imgs_st_dup = _meta_images(
        _volume(219),
        study="1.2.840.st.dup",
        description="t1_mprage_sag_+C",
        extra_meta={
            "SeriesDescription": "t1_mprage_sag_+C",
            "StudyInstanceUID": ["1.2.840.st.dup", "1.2.840.st.dup"],
        },
    )
    conn_dup = RecordingConnection(imgs_st_dup)
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", aurora_sha)
    aurora.process(conn_dup, {"parameters": {"sendoriginal": False}}, None)
    assert conn_dup.closed and _errors(conn_dup) == "" and len(conn_dup.batches) == 3


def test_empty_xml_meta_values_preserved_without_literal_none_both_apps(
    tmp_path: Path, monkeypatch
):
    """Astra M1: empty XML <value /> tags must not turn into literal 'None' on returned originals,
    while a user-typed literal 'None' stays 'None'."""
    pytest.importorskip("PIL")
    ismrmrd = pytest.importorskip("ismrmrd")

    def make_real_images(study_uid: str, *, empty_series_desc: bool = False) -> list:
        vol = _volume(220)
        out = []
        for s in range(vol.shape[2]):
            arr = (
                vol[:, :, s]
                .T.reshape(1, 1, vol.shape[1], vol.shape[0])
                .astype(np.uint16)
            )
            im = ismrmrd.Image.from_array(arr, transpose=False)
            head = im.getHead()
            head.field_of_view[:] = (float(vol.shape[0]), float(vol.shape[1]), 1.0)
            head.position[:] = (0.0, 0.0, float(s))
            head.read_dir[:] = (1.0, 0.0, 0.0)
            head.phase_dir[:] = (0.0, 1.0, 0.0)
            head.slice_dir[:] = (0.0, 0.0, 1.0)
            head.image_type = ismrmrd.IMTYPE_MAGNITUDE
            head.image_series_index = 2
            head.image_index = s + 1
            head.slice = s
            im.setHead(head)
            m = ismrmrd.Meta()
            m["StudyInstanceUID"] = study_uid
            m["SeriesDescription"] = "" if empty_series_desc else "t1_mprage_sag_+C"
            m["PatientName"] = ""
            m["ProtocolName"] = ""
            m["MultiTag"] = ["A", ""]
            m["LiteralNone"] = "None"
            m["SeriesInstanceUID"] = f"{study_uid}.2.1"
            m["ImageType"] = "ORIGINAL\\PRIMARY\\M\\ND"
            # Simulate wire deserialization of XML <value /> (sets empty entries to None in im.meta)
            im.attribute_string = m.serialize()
            assert im.meta["PatientName"] is None
            assert im.meta["ProtocolName"] is None
            assert im.meta["MultiTag"] == ["A", None]
            assert im.meta["LiteralNone"] == "None"
            out.append(im)
        return out

    xml_proto = SimpleNamespace(
        measurementInformation=SimpleNamespace(protocolName="t1_mprage_sag_+C"),
        subjectInformation=SimpleNamespace(patientID="PAT-M1"),
    )

    for recipe_name, module_name, desc_fn, params in (
        ("aurora", "aurora", _aurora_contract_descriptor, {"sendoriginal": True}),
        (
            "gliomoda-webapp",
            "gliomodawebapp",
            _gliomoda_contract_descriptor,
            {"scaninput": "t1c", "sequences": "t1c", "sendoriginal": True},
        ),
    ):
        sub = tmp_path / recipe_name
        sub.mkdir()
        handler, _ = _setup_recipe_env(
            recipe_name, module_name, desc_fn(), sub, monkeypatch
        )
        monkeypatch.setattr(webapp, "ismrmrd", ismrmrd)
        imgs = make_real_images(f"1.2.840.m1.{recipe_name}", empty_series_desc=True)
        conn = RecordingConnection(imgs)
        handler.process(conn, {"parameters": params}, xml_proto)
        assert conn.closed and _errors(conn) == "" and len(conn.batches) == 4
        orig_out = conn.batches[0][0]
        attr = orig_out.attribute_string
        assert "<name>PatientName</name><value>None</value>" not in attr, (
            f"{recipe_name}: PatientName became 'None': {attr}"
        )
        assert "<name>ProtocolName</name><value>None</value>" not in attr, (
            f"{recipe_name}: ProtocolName became 'None': {attr}"
        )
        assert "<name>MultiTag</name><value>A</value><value>None</value>" not in attr, (
            f"{recipe_name}: MultiTag list element became 'None': {attr}"
        )
        assert "<name>LiteralNone</name><value>None</value>" in attr, (
            f"{recipe_name}: real user 'None' was altered: {attr}"
        )
        out_meta = ismrmrd.Meta.deserialize(attr)
        assert not str(out_meta["SeriesDescription"]).startswith("None"), (
            f"{recipe_name}: bad SeriesDescription {out_meta['SeriesDescription']!r}"
        )


def test_zero_contrast_decimal_multidigit_and_units_both_apps(monkeypatch):
    """Astra M2: decimal/multi-digit/unit zero contrast warns like T1_Gd_0; non-zero 0.1 stays contrast."""
    aurora = _load_recipe_handler("aurora", "aurora", monkeypatch)
    glio = _load_recipe_handler("gliomoda-webapp", "gliomodawebapp", monkeypatch)

    def classify(role: str, desc: str) -> tuple[str, str]:
        imgs = _meta_images(
            _volume(225), description=desc, extra_meta={"SeriesDescription": desc}
        )
        try:
            gw = glio.validate_role_metadata(role, imgs, None, mrd_mod=MRD)
            g_res = "warn" if gw else "accept"
        except ValueError:
            g_res = "refuse"
        if role != "t1c":
            return g_res, g_res
        try:
            _, aw = aurora.validate_t1c_metadata(imgs, None, mrd_mod=MRD)
            a_res = "warn" if aw else "accept"
        except ValueError:
            a_res = "refuse"
        return a_res, g_res

    for zero_name in (
        "T1_Gd_0",
        "T1_Gd_0.0",
        "T1_Gd_00",
        "T1_Gd_0,0",
        "T1_Gd_0.0ml",
        "T1_Gd_0,0ml",
        "T1_Gd_0.0_ml",
        "T1_KM_00",
        "T1_0.0ml_Gd",
        "T1_0,0_KM",
    ):
        a_t1c, g_t1c = classify("t1c", zero_name)
        assert a_t1c == "warn" and g_t1c == "warn", (
            f"{zero_name} for t1c: aurora={a_t1c}, glio={g_t1c}"
        )
        _, g_t1n = classify("t1n", zero_name)
        assert g_t1n == "warn", f"{zero_name} for t1n: expected warn, got {g_t1n}"

    for pos_name in ("T1_Gd_0.1", "T1_Gd_0.05", "T1_Gd_10"):
        a_t1c, g_t1c = classify("t1c", pos_name)
        assert a_t1c == "accept" and g_t1c == "accept", (
            f"{pos_name} for t1c: aurora={a_t1c}, glio={g_t1c}"
        )
        _, g_t1n = classify("t1n", pos_name)
        assert g_t1n == "refuse", f"{pos_name} for t1n: expected refuse, got {g_t1n}"
