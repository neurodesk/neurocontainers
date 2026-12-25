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
# AURORA & GlioMODA OpenRecon contracts (zero-lesion, optional brain_mask,
# unsupported GlioMODA sequence combinations, and scan provenance in report)
# ---------------------------------------------------------------------------

_TUMOUR_CONTRACT_CLI = """
import json, sys
from pathlib import Path
import nibabel as nib
import numpy as np

args = sys.argv[1:]
app = Path(sys.argv[0]).name
t1c = nib.load(args[0])
out_dir = Path(args[1])
report = Path(args[args.index("--report") + 1])
skull_strip = args[args.index("--skull-strip") + 1] if "--skull-strip" in args else "synthstrip"

# Zero lesions is a valid clinical result: write an all-zero segmentation mask.
seg = np.zeros(t1c.shape[:3], dtype=np.uint8)
seg_path = out_dir / "segmentation.nii.gz"
nib.save(nib.Nifti1Image(seg, t1c.affine), str(seg_path))
artifacts = [{"role": "segmentation", "path": str(seg_path)}]

if skull_strip != "none":
    mask = np.ones(t1c.shape[:3], dtype=np.uint8)
    mask_path = out_dir / "brain_mask.nii.gz"
    nib.save(nib.Nifti1Image(mask, t1c.affine), str(mask_path))
    artifacts.append({"role": "brain_mask", "path": str(mask_path)})

present = ["t1c"] + [r for r in ("t2f", "t1n", "t2w") if f"--{r}" in args]
qc_path = out_dir / "qc-report.json"
qc_path.write_text(
    json.dumps({
        "model": "-".join(present) if app == "gliomoda" else "t1c-o_best",
        "channels": present,
        "skull_strip": skull_strip,
        "lesion_count": 0,
        "args": args,
    }),
    encoding="utf-8",
)
artifacts.append({"role": "qc-report", "path": str(qc_path)})
report.write_text(
    json.dumps({
        "schemaVersion": 1,
        "app": app,
        "operation": "segment",
        "artifacts": artifacts,
        "metrics": {"channels": present, "args": args},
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
            "name": "skullStrip",
            "type": "string",
            "enum": ["synthstrip", "bet", "mindgrab", "none"],
            "default": "synthstrip",
        },
    ]
    desc["outputs"][2]["seriesDescription"] = "GlioMODA QC report"
    return desc


def _load_recipe_handler(recipe_name: str, module_name: str, monkeypatch):
    import importlib.util
    import sys

    repo_root = Path(__file__).resolve().parents[2]
    monkeypatch.setitem(sys.modules, "openrecon_webapp", webapp)
    path = repo_root / "recipes" / recipe_name / f"{module_name}.py"
    spec = importlib.util.spec_from_file_location(f"test_{module_name}", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, mod.__name__, mod)
    spec.loader.exec_module(mod)
    return mod


def test_aurora_profile_allows_zero_lesions_and_optional_brain_mask(
    tmp_path: Path, monkeypatch
):
    pytest.importorskip("PIL")
    repo_root = Path(__file__).resolve().parents[2]
    profile = json.loads(
        (repo_root / "recipes" / "aurora" / "openrecon_profile.json").read_text(
            encoding="utf-8"
        )
    )
    descriptor = _aurora_contract_descriptor()
    webapp.validate_profile(profile, descriptor)

    install_dir = tmp_path / "opt_aurora"
    _, digest = _install_fake_cli(install_dir, descriptor, _TUMOUR_CONTRACT_CLI)
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", digest)
    orig_validate = webapp.validate_profile

    def validate_tmp(prof, desc=None):
        patched = copy.deepcopy(prof)
        patched["install_dir"] = "/opt/aurora"
        patched["runtime"]["workspace_root"] = "/tmp/share/aurora"
        return orig_validate(patched, desc)

    monkeypatch.setattr(webapp, "validate_profile", validate_tmp)
    profile["install_dir"] = str(install_dir)
    profile["runtime"]["workspace_root"] = str(tmp_path / "work")
    profile_path = tmp_path / "openrecon_profile.json"
    profile_path.write_text(json.dumps(profile), encoding="utf-8")

    # Default synthstrip: originals + empty segmentation + brain_mask + report.
    conn = RecordingConnection(_images(_volume(250), description="T1c_MPRAGE"))
    webapp.process_profile(conn, {"parameters": {}}, None, profile_path, mrd_mod=MRD)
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

    # skullstrip=none omits optional brain_mask without failing.
    conn_none = RecordingConnection(_images(_volume(250), description="T1c_stripped"))
    webapp.process_profile(
        conn_none,
        {"parameters": {"skullstrip": "none", "threshold": 0.7}},
        None,
        profile_path,
        mrd_mod=MRD,
    )
    assert conn_none.closed and _errors(conn_none) == ""
    assert len(conn_none.batches) == 3
    args = _metrics(conn_none)["args"]
    assert args[args.index("--threshold") + 1] == "0.7"
    assert args[args.index("--skull-strip") + 1] == "none"


def test_gliomoda_holds_unsupported_sets_and_reports_used_scans(
    tmp_path: Path, monkeypatch
):
    pytest.importorskip("PIL")
    repo_root = Path(__file__).resolve().parents[2]
    handler = _load_recipe_handler("gliomoda-webapp", "gliomodawebapp", monkeypatch)
    profile = json.loads(
        (repo_root / "recipes" / "gliomoda-webapp" / "openrecon_profile.json").read_text(
            encoding="utf-8"
        )
    )
    descriptor = _gliomoda_contract_descriptor()
    webapp.validate_profile(profile, descriptor)

    install_dir = tmp_path / "opt_gliomoda"
    _, digest = _install_fake_cli(install_dir, descriptor, _TUMOUR_CONTRACT_CLI)
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", digest)
    orig_validate = webapp.validate_profile

    def validate_tmp(prof, desc=None):
        patched = copy.deepcopy(prof)
        patched["install_dir"] = "/opt/gliomoda"
        patched["runtime"]["workspace_root"] = "/tmp/share/gliomoda"
        patched["input"]["store"]["root"] = "/tmp/share/store"
        return orig_validate(patched, desc)

    monkeypatch.setattr(webapp, "validate_profile", validate_tmp)
    monkeypatch.setattr(handler, "PROFILE_PATH", tmp_path / "openrecon_profile.json")
    profile["install_dir"] = str(install_dir)
    profile["runtime"]["workspace_root"] = str(tmp_path / "work")
    profile["input"]["store"]["root"] = str(tmp_path / "store")
    handler.PROFILE_PATH.write_text(json.dumps(profile), encoding="utf-8")

    # Restore multi_input.assemble cleanly after this test.
    monkeypatch.setattr(webapp.multi_input, "assemble", webapp.multi_input.assemble)
    monkeypatch.setattr(webapp, "ismrmrd", MRD)

    def send(study: str, role: str, desc: str, *, shift: float = 0.0, sendorig=True):
        affine = _oblique_affine()
        affine[:3, 3] += shift
        imgs = _images(_volume(200), study=study, description=desc, affine=affine)
        conn = RecordingConnection(imgs)
        handler.process(
            conn,
            {"parameters": {"scaninput": role, "sendoriginal": sendorig}},
            None,
        )
        assert conn.closed and _errors(conn) == ""
        return conn

    # 1. T1 alone and T1+T2 wait for T1c without running the CLI.
    c_t1 = send("1.2.840.10", "t1n", "T1_pre")
    assert len(c_t1.batches) == 1
    assert "Waiting for t1c" in c_t1.logs[-1][1]

    c_t1_t2 = send("1.2.840.10", "t2w", "T2_SPACE", shift=4.0)
    assert len(c_t1_t2.batches) == 1
    assert "Waiting for t1c" in c_t1_t2.logs[-1][1]

    # 2. T1c+FLAIR+T1 has no exact model: must hold and wait for T2 (even when sendoriginal=False).
    send("1.2.840.20", "t1n", "T1_MPRAGE", shift=2.0)
    send("1.2.840.20", "t2f", "FLAIR_3D", shift=5.0)
    c_3seq = send("1.2.840.20", "t1c", "T1c_MPRAGE", sendorig=False)
    assert len(c_3seq.batches) == 1
    assert "no model for T1c+FLAIR+T1" in c_3seq.logs[-1][1]
    assert "Waiting for T2" in c_3seq.logs[-1][1]

    # 3. Adding T2 completes the 4-sequence study, runs with --no-mirror, and reports all scans.
    c_4seq = send("1.2.840.20", "t2w", "T2_TSE", shift=9.0)
    assert len(c_4seq.batches) == 4
    args = _metrics(c_4seq)["args"]
    assert "--no-mirror" in args
    assert args[args.index("--preprocess") + 1] == "auto"
    assert args[args.index("--skull-strip") + 1] == "synthstrip"
    assert _metrics(c_4seq)["channels"] == ["t1c", "t2f", "t1n", "t2w"]
    report_meta = FakeMeta.deserialize(c_4seq.batches[3][0].attribute_string)
    for token in ("t1c=T1c_MPRAGE", "t2f=FLAIR_3D", "t1n=T1_MPRAGE", "t2w=T2_TSE"):
        assert token in report_meta["ImageComments"]

    # 4. T1c+FLAIR+T2 has no exact model: must hold and wait for T1.
    send("1.2.840.30", "t2f", "FLAIR_3D")
    send("1.2.840.30", "t2w", "T2_TSE")
    c_3seq_b = send("1.2.840.30", "t1c", "T1c_MPRAGE")
    assert len(c_3seq_b.batches) == 1
    assert "no model for T1c+FLAIR+T2" in c_3seq_b.logs[-1][1]
    assert "Waiting for T1" in c_3seq_b.logs[-1][1]
