"""Route MRD images into the named input roles of a multi-input webapp CLI.

A profile with ``input.stream: "multi-role"`` lists in ``input.scans`` what one scan
can contain and how to recognise each role in it. Roles that arrive in different
scans of one study are kept in a private store until every required role is there.
Roles in ``input.optional_roles`` are used when a scan of the study provided them.
"""

from __future__ import annotations

import copy
import hashlib
import json
import logging
import os
import re
import stat
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any

try:
    import numpy as np
except ImportError:  # pragma: no cover - minimal host validation env without numpy
    np = None  # type: ignore[assignment]

import dwi
import qmr

STREAM = "multi-role"
SCAN_PARAMETER_ID = "scaninput"
DEFAULT_STORE_ROOT = "/tmp/share/openrecon_webapp_store"

IMAGE_TYPES = {"magnitude": (0, 1), "phase": (2,), "real": (3,), "imag": (4,)}
COUNTERS = ("contrast", "phase", "repetition", "set", "average")
COMBINES = ("single", "mean", "first", "first-b0")
GEOMETRIES = ("same-grid", "independent")
GRID_TOLERANCE_MM = 1e-2
# Opposite EPI scans have to distort by the same amount. DICOM rounds the bandwidth that
# the readout time comes from, so equal protocols can differ in the last digits.
READOUT_TOLERANCE = 1e-3
# ISMRMRD sequenceParameters a CLI option can take from the header of a role's scan.
HEADER_PARAMETERS = ("TR", "TE", "TI", "flipAngle_deg")

_ID_RE = re.compile(r"^[A-Za-z0-9]+$")
_ROLE_RE = re.compile(r"^[a-z][a-zA-Z0-9_-]*$")


# --------------------------------------------------------------------------- profile


def _check_selector(value: Any, where: str) -> None:
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return
    if isinstance(value, dict) and value and set(value) <= {"start", "step", "stop"}:
        numbers = [value.get("start", 0), value.get("step", 1), value.get("stop", 1)]
        if (
            all(isinstance(n, int) and not isinstance(n, bool) for n in numbers)
            and numbers[0] >= 0
            and numbers[1] >= 1
        ):
            return
    raise ValueError(
        f"{where} must be a non-negative integer or {{start, step, stop}}, "
        f"got {value!r}"
    )


def _matches(value: int, selector: Any) -> bool:
    if isinstance(selector, int):
        return value == selector
    start = selector.get("start", 0)
    stop = selector.get("stop")
    return (
        value >= start
        and (stop is None or value < stop)
        and (value - start) % selector.get("step", 1) == 0
    )


def required_roles(input_cfg: dict[str, Any], options: dict[str, Any]) -> list[str]:
    """Roles the CLI needs, which can depend on the value of one of its options."""
    required = input_cfg["required_roles"]
    if isinstance(required, list):
        return list(required)
    value = str(options.get(required["option"]))
    if value not in required["values"]:
        raise ValueError(
            f"No required roles are defined for {required['option']}={value!r}"
        )
    return list(required["values"][value])


def _all_required_roles(input_cfg: dict[str, Any]) -> set[str]:
    required = input_cfg["required_roles"]
    if isinstance(required, list):
        return set(required)
    return {role for roles in required["values"].values() for role in roles}


def _used_roles(input_cfg: dict[str, Any]) -> set[str]:
    return _all_required_roles(input_cfg) | set(input_cfg.get("optional_roles", []))


def validate_input(input_cfg: dict[str, Any]) -> None:
    """Validate the ``input`` block of a multi-role profile."""
    required = input_cfg.get("required_roles")
    lists = (
        [required]
        if isinstance(required, list)
        else list(required["values"].values())
        if isinstance(required, dict)
        and isinstance(required.get("option"), str)
        and isinstance(required.get("values"), dict)
        else []
    )
    if not lists or not all(
        isinstance(roles, list)
        and roles
        and len(set(roles)) == len(roles)
        and all(isinstance(r, str) and _ROLE_RE.fullmatch(r) for r in roles)
        for roles in lists
    ):
        raise ValueError(
            "input.required_roles must be a list of roles, or an option with a list "
            "of roles for each of its values"
        )
    reference = input_cfg.get("role")
    if not all(reference in roles for roles in lists):
        raise ValueError(
            f"input.role {reference!r} sets the output grid, so it must always be "
            "one of input.required_roles"
        )
    optional = input_cfg.get("optional_roles", [])
    if (
        not isinstance(optional, list)
        or len(set(optional)) != len(optional)
        or set(optional) & _all_required_roles(input_cfg)
        or (optional and not input_cfg.get("store"))
    ):
        # Without a store, a role either is in the scan or never arrives.
        raise ValueError(
            "input.optional_roles must list roles that are not required, and it needs "
            "input.store"
        )
    if input_cfg.get("geometry") not in GEOMETRIES:
        raise ValueError(f"input.geometry must be one of {list(GEOMETRIES)}")

    scans = input_cfg.get("scans")
    if not isinstance(scans, list) or not scans:
        raise ValueError("input.scans must be a non-empty list")
    ids: set[str] = set()
    provided: set[str] = set()
    for scan in scans:
        if not isinstance(scan, dict):
            raise ValueError("Each input.scans entry must be an object")
        scan_id = scan.get("id")
        where = f"input.scans {scan_id!r}"
        if not isinstance(scan_id, str) or not _ID_RE.fullmatch(scan_id):
            raise ValueError(f"{where}: id must match ^[A-Za-z0-9]+$")
        if scan_id in ids:
            raise ValueError(f"{where}: duplicate id")
        ids.add(scan_id)
        if not isinstance(scan.get("name"), str) or not scan["name"].strip():
            raise ValueError(f"{where}: requires a name")
        roles = scan.get("roles")
        if not isinstance(roles, dict) or not roles:
            raise ValueError(f"{where}: roles must be a non-empty object")
        for role, spec in roles.items():
            _validate_role_spec(role, spec, where)
        equal = scan.get("equal_counts", [])
        if not isinstance(equal, list) or not set(equal) <= set(roles):
            raise ValueError(f"{where}: equal_counts must list roles of this scan")
        provided |= set(roles)
    unknown = provided ^ _used_roles(input_cfg)
    if unknown:
        raise ValueError(
            "input.scans and input.required_roles or input.optional_roles disagree on "
            f"{sorted(unknown)}"
        )

    _validate_scan_option(input_cfg, ids)
    one_scan = all(any(set(r) <= set(s["roles"]) for s in scans) for r in lists)
    store = input_cfg.get("store")
    if store is None:
        if not one_scan:
            raise ValueError(
                "input.store is required because no single scan has every role"
            )
    else:
        hours = store.get("hours") if isinstance(store, dict) else None
        if (
            isinstance(hours, bool)
            or not isinstance(hours, (int, float))
            or not 0 < hours <= 24
        ):
            raise ValueError("input.store.hours must be in (0, 24]")
        root = store.get("root", DEFAULT_STORE_ROOT)
        if (
            not isinstance(root, str)
            or not root.startswith("/tmp/")
            or ".." in Path(root).parts
        ):
            raise ValueError(f"input.store.root must sit under /tmp/: {root!r}")
        if not isinstance(store.get("consume", False), bool):
            raise ValueError("input.store.consume must be a boolean")

    pair = input_cfg.get("opposite_phase_encoding")
    if pair is not None and (
        not isinstance(pair, dict)
        or set(pair) != {"roles", "option"}
        or not isinstance(pair["option"], str)
        or not isinstance(pair["roles"], list)
        or len(pair["roles"]) != 2
        or len(set(pair["roles"])) != 2
        or not set(pair["roles"]) <= _used_roles(input_cfg)
    ):
        raise ValueError(
            "input.opposite_phase_encoding needs two input roles and the option that "
            "holds their phase-encoding axis"
        )

    for name, source in (input_cfg.get("header_options") or {}).items():
        if (
            not isinstance(source, dict)
            or source.get("role") not in _used_roles(input_cfg)
            or source.get("parameter") not in HEADER_PARAMETERS
        ):
            raise ValueError(
                f"input.header_options.{name} needs a role and a parameter from "
                f"{list(HEADER_PARAMETERS)}"
            )


def _validate_scan_option(input_cfg: dict[str, Any], ids: set[str]) -> None:
    """``input.scan_option`` lets a CLI option say what the scan contains."""
    choice = input_cfg.get("scan_option")
    if choice is None:
        return
    if (
        not isinstance(choice, dict)
        or set(choice) != {"option", "values"}
        or not isinstance(choice["option"], str)
        or not isinstance(choice["values"], dict)
        or set(choice["values"].values()) != ids
    ):
        raise ValueError(
            "input.scan_option needs an option and, for each of its values, one of "
            "the input.scans ids; every scan must be used"
        )
    if input_cfg.get("store"):
        # One option value would stand for all the scans of a study.
        raise ValueError("input.scan_option cannot be combined with input.store")


def _validate_role_spec(role: Any, spec: Any, where: str) -> None:
    where = f"{where} role {role!r}"
    if not isinstance(role, str) or not _ROLE_RE.fullmatch(role):
        raise ValueError(f"{where}: invalid role name")
    if not isinstance(spec, dict) or set(spec) - {"select", "combine", "frames"}:
        raise ValueError(f"{where}: only select, combine and frames are allowed")
    select = spec.get("select", {})
    if not isinstance(select, dict) or set(select) - {"image_type", "rank", *COUNTERS}:
        raise ValueError(
            f"{where}: select accepts image_type, rank, {', '.join(COUNTERS)}"
        )
    if select.get("image_type", "magnitude") not in IMAGE_TYPES:
        raise ValueError(f"{where}: image_type must be one of {list(IMAGE_TYPES)}")
    for key in ("rank", *COUNTERS):
        if key in select:
            _check_selector(select[key], f"{where}: select.{key}")
    if "frames" in spec:
        if spec["frames"] not in COUNTERS or "combine" in spec:
            raise ValueError(
                f"{where}: frames must be one of {list(COUNTERS)} and excludes combine"
            )
    elif spec.get("combine", "single") not in COMBINES:
        raise ValueError(f"{where}: combine must be one of {list(COMBINES)}")


def validate_descriptor(profile: dict[str, Any], descriptor: dict[str, Any]) -> None:
    """Check the profile's roles and options against scanner.json."""
    input_cfg = profile["input"]
    roles = {item["role"]: item for item in descriptor["inputs"]}
    used = _used_roles(input_cfg)
    if used - set(roles):
        raise ValueError(
            f"Profile input roles {sorted(used - set(roles))} are not in scanner.json"
        )
    required = input_cfg["required_roles"]
    lists = (
        [required] if isinstance(required, list) else list(required["values"].values())
    )
    needed = {role for role, item in roles.items() if item["required"]}
    for listed in lists:
        if needed - set(listed):
            raise ValueError(
                f"scanner.json requires input roles {sorted(needed - set(listed))} "
                "that input.required_roles leaves out"
            )
    options = {item["name"] for item in descriptor.get("options", [])}
    configured = set(profile.get("options") or {})
    if isinstance(required, dict) and required["option"] not in configured:
        raise ValueError(
            f"input.required_roles.option {required['option']!r} must be a profile "
            "option"
        )
    pair = input_cfg.get("opposite_phase_encoding")
    if pair is not None:
        spec = (profile.get("options") or {}).get(pair["option"], {})
        exposed = spec.get("expose", {})
        axes = [value["id"] for value in exposed.get("values", [])]
        if axes and "default" in exposed:
            axes.append(exposed["default"])
        if "fixed" in spec:
            axes = [spec["fixed"]]
        if not axes or any(str(axis)[:1] not in ("i", "j") for axis in axes):
            raise ValueError(
                f"input.opposite_phase_encoding.option {pair['option']!r} must be a "
                "profile option whose values all start with i or j"
            )
    choice = input_cfg.get("scan_option")
    if choice is not None:
        chooser = {o["name"]: o for o in descriptor.get("options", [])}.get(
            choice["option"]
        )
        exposed = (profile.get("options") or {}).get(choice["option"], {})
        offered = [v["id"] for v in exposed.get("expose", {}).get("values", [])]
        if chooser is None or not offered or not set(offered) <= set(choice["values"]):
            raise ValueError(
                f"input.scan_option.option {choice['option']!r} must be an exposed "
                "choice whose values all have a scan"
            )
    derived = {
        name: spec
        for name, spec in (profile.get("options") or {}).items()
        if "derive" in spec
    }
    if derived and input_cfg.get("store"):
        # Stored scans keep only a few values of their header.
        raise ValueError("Options with 'derive' cannot be combined with input.store")
    for name, spec in derived.items():
        if spec.get("role", input_cfg["role"]) not in used:
            raise ValueError(
                f"Profile option {name!r}.role must be one of {sorted(used)}"
            )
    for name in input_cfg.get("header_options") or {}:
        if name not in options or name in configured:
            raise ValueError(
                f"input.header_options.{name} must be a scanner.json option that the "
                "profile does not set itself"
            )


def label_parameters(input_cfg: dict[str, Any]) -> list[dict[str, Any]]:
    """OpenRecon parameters for choosing what a scan contains."""
    if (
        input_cfg.get("stream") != STREAM
        or len(input_cfg["scans"]) < 2
        or input_cfg.get("scan_option")
    ):
        return []
    information = "Say what this scan contains."
    if input_cfg.get("store"):
        information += (
            " Images are kept for the other scans of this study until all inputs are "
            "there; the scan that completes the set returns the result."
        )
    return [
        {
            "id": SCAN_PARAMETER_ID,
            "label": {"en": "This scan contains"},
            "type": "choice",
            "values": [
                {"id": scan["id"], "name": {"en": scan["name"]}}
                for scan in input_cfg["scans"]
            ],
            "default": input_cfg["scans"][0]["id"],
            "information": {"en": information},
        }
    ]


def _chosen_scan(
    input_cfg: dict[str, Any], config: Any, options: dict[str, Any], engine: Any
) -> dict[str, Any]:
    scans = {scan["id"]: scan for scan in input_cfg["scans"]}
    choice = input_cfg.get("scan_option")
    if choice:
        return scans[choice["values"][options[choice["option"]]]]
    default = input_cfg["scans"][0]["id"]
    if len(scans) == 1:
        return scans[default]
    chosen = str(engine._config_raw_value(config, SCAN_PARAMETER_ID, default, "str"))
    if chosen not in scans:
        raise ValueError(f"{SCAN_PARAMETER_ID}={chosen!r} is not one of {list(scans)}")
    return scans[chosen]


# ----------------------------------------------------------------------------- images


def _image_type(image: Any) -> int:
    return int(image.getHead().image_type)


def original_views(images: list[Any], engine: Any, mrd_mod: Any) -> list[Any]:
    """Group everything received into the series it came from, for safe return.

    Images are renumbered on return, so they are sorted by volume and slice first.
    """
    series: dict[tuple[Any, ...], list[tuple[tuple[int, ...], Any]]] = {}
    for image in images:
        key = engine.mrd_group_key(image, mrd_mod)
        head = image.getHead()
        order = (*key[3:], int(head.slice), int(head.image_index))
        series.setdefault((*key[:3], _image_type(image)), []).append((order, image))
    return [
        SimpleNamespace(
            sources=[image for _, image in sorted(found, key=lambda item: item[0])]
        )
        for _, found in sorted(series.items())
    ]


def _volume_groups(
    images: list[Any], engine: Any, mrd_mod: Any
) -> list[tuple[dict[str, int], list[Any]]]:
    """Split images into single volumes, in series and then counter order."""
    groups: dict[tuple[Any, ...], list[Any]] = {}
    for image in images:
        head = image.getHead()
        counters = [int(getattr(head, name, 0)) for name in COUNTERS]
        key = (
            int(getattr(head, "image_series_index", 0)),
            counters[COUNTERS.index("repetition")],
            *counters,
            engine._source_series_uid(image, mrd_mod),
            _image_type(image),
        )
        groups.setdefault(key, []).append(image)
    out = []
    for key in sorted(groups):
        head = groups[key][0].getHead()
        labels = {name: int(getattr(head, name, 0)) for name in COUNTERS}
        labels["series"] = int(getattr(head, "image_series_index", 0))
        labels["image_type"] = _image_type(groups[key][0])
        out.append((labels, groups[key]))
    return out


def _inventory(groups: list[tuple[dict[str, int], list[Any]]]) -> str:
    names = {value: name for name, values in IMAGE_TYPES.items() for value in values}
    lines = []
    for labels, images in groups[:20]:
        counters = " ".join(f"{name}={labels[name]}" for name in COUNTERS)
        kind = names.get(labels["image_type"], str(labels["image_type"]))
        lines.append(f"series {labels['series']} {kind} {counters} ({len(images)})")
    if len(groups) > 20:
        lines.append(f"and {len(groups) - 20} more")
    return "; ".join(lines) or "nothing"


@dataclass
class RoleInput:
    """One CLI input: a 3D volume, or a 4D series when ``frames`` stacked it."""

    reference: Any
    data_xyzt: Any
    description: str
    volumes: int
    prepared: list[Any] = field(default_factory=list)
    header: dict[str, float] = field(default_factory=dict)
    frame_of_reference: str = ""

    @property
    def images(self) -> list[Any]:
        """The MRD images of all volumes that the input is made from."""
        return [image for volume in self.prepared for image in volume.sources]


def _select_groups(
    spec: dict[str, Any], groups: list[tuple[dict[str, int], list[Any]]]
) -> list[tuple[dict[str, int], list[Any]]]:
    select = spec.get("select", {})
    allowed = IMAGE_TYPES[select.get("image_type", "magnitude")]
    chosen = [
        item
        for item in groups
        if item[0]["image_type"] in allowed
        and all(
            _matches(item[0][name], select[name]) for name in COUNTERS if name in select
        )
    ]
    if "rank" in select:
        chosen = [
            item for rank, item in enumerate(chosen) if _matches(rank, select["rank"])
        ]
    return chosen


def _check_same_grid(first: Any, other: Any, what: str) -> None:
    if first.volume_xyz.shape != other.volume_xyz.shape:
        raise ValueError(
            f"{what} have different matrix sizes: {first.volume_xyz.shape} and "
            f"{other.volume_xyz.shape}"
        )
    corners = np.array(
        [
            [i, j, k, 1.0]
            for i in (0, first.volume_xyz.shape[0] - 1)
            for j in (0, first.volume_xyz.shape[1] - 1)
            for k in (0, first.volume_xyz.shape[2] - 1)
        ]
    ).T
    drift = float(np.max(np.abs((first.affine - other.affine) @ corners)))
    if drift > GRID_TOLERANCE_MM:
        raise ValueError(
            f"{what} are not on the same voxel grid (they differ by {drift:.2f} mm)"
        )


def build_role(
    role: str,
    spec: dict[str, Any],
    groups: list[tuple[dict[str, int], list[Any]]],
    *,
    engine: Any,
    min_slices: int,
    allow_explicit_3d: bool,
    mrd_mod: Any,
    diffusion: Any = None,
) -> RoleInput:
    """Turn the images selected for one role into the array its NIfTI file holds."""
    chosen = _select_groups(spec, groups)
    if not chosen:
        raise ValueError(
            f"No images match input {role!r} {spec.get('select', {})}; received "
            f"{_inventory(groups)}"
        )
    frames = spec.get("frames")
    combine = spec.get("combine", "single")
    if frames is not None:
        chosen = sorted(chosen, key=lambda item: item[0][frames])
        values = [labels[frames] for labels, _ in chosen]
        if len(set(values)) != len(values):
            raise ValueError(
                f"Input {role!r} has more than one volume for the same {frames}; "
                f"received {_inventory(chosen)}"
            )
    elif combine == "single" and len(chosen) != 1:
        raise ValueError(
            f"Input {role!r} needs exactly one volume, but {len(chosen)} match; "
            f"received {_inventory(chosen)}"
        )
    elif combine == "first":
        chosen = chosen[:1]
    elif combine == "first-b0":
        everything = [image for _, images in chosen for image in images]
        volume = dwi.first_b0(
            everything, diffusion or dwi._XmlInfo(), engine=engine, mrd_mod=mrd_mod
        )
        chosen = [(chosen[0][0], volume)]

    volumes = [
        engine.mrd_images_to_volume(
            images,
            min_slices=min_slices,
            allow_explicit_3d=allow_explicit_3d,
            mrd_mod=mrd_mod,
        )
        for _, images in chosen
    ]
    for volume in volumes[1:]:
        _check_same_grid(volumes[0], volume, f"The volumes of input {role!r}")
    if frames is not None:
        data = np.stack([volume.volume_xyz for volume in volumes], axis=3)
    elif combine == "mean" and len(volumes) > 1:
        data = np.mean([volume.volume_xyz for volume in volumes], axis=0)
    else:
        data = volumes[0].volume_xyz
    return RoleInput(
        reference=volumes[0],
        data_xyzt=data,
        description=engine._series_description(volumes[0].sources[0], mrd_mod, role),
        volumes=len(volumes),
        prepared=volumes,
    )


# ------------------------------------------------------------------ study information


def _attribute(node: Any, *names: str) -> Any:
    for name in names:
        node = getattr(node, name, None)
        if isinstance(node, (list, tuple)):
            node = node[0] if node else None
        if node is None:
            return None
    return node


def _uid(images: list[Any], metadata: Any, name: str, section: str, engine, mrd_mod):
    meta = engine._meta_from_image(images[0], mrd_mod)
    value = engine.openrecon_metadata._source_uid(meta, name)
    # The XML schema spells the attributes studyInstanceUID, frameOfReferenceUID.
    value = value or _attribute(metadata, section, name[0].lower() + name[1:])
    return str(value or "").strip()


def _phase_encoding(
    role: str, item: RoleInput, axis: str, engine: Any, mrd_mod: Any
) -> tuple[dict[str, Any], set[str]]:
    """The phase encoding of one input, and which values some of its slices lack."""
    steps = item.reference.volume_xyz.shape["ij".index(axis)]
    found: dict[str, list[Any]] = {"axis": [], "direction": [], "readout time": []}
    for image in item.images:
        frame = dwi._Frame(image, engine, mrd_mod)
        values = (*dwi.phase_encoding(frame), dwi.readout_time(frame, steps))
        for known, value in zip(found.values(), values):
            if value is not None:
                known.append(value)
    for name, known in found.items():
        same = (
            np.allclose(known, known[0], rtol=READOUT_TOLERANCE, atol=0.0)
            if name == "readout time" and known
            else len(set(known)) <= 1
        )
        if not same:
            raise ValueError(
                f"The slices of input {role!r} disagree on their phase-encoding {name}"
            )
    values = {name: known[0] if known else None for name, known in found.items()}
    images = len(item.images)
    return values, {name for name, known in found.items() if len(known) < images}


def check_opposite_phase_encoding(
    pair: dict[str, Any],
    roles: dict[str, RoleInput],
    options: dict[str, Any],
    *,
    engine: Any,
    mrd_mod: Any,
) -> str:
    """Reject two scans that cannot be a pair; return a note on what was not checked."""
    names = pair["roles"]
    items = [roles[role] for role in names]
    if np.array_equal(items[0].data_xyzt, items[1].data_xyzt):
        raise ValueError(f"Inputs {names} hold the same images, not two opposite scans")
    chosen = str(options[pair["option"]])[:1]
    found, incomplete = zip(
        *(
            _phase_encoding(role, item, chosen, engine, mrd_mod)
            for role, item in zip(names, items)
        )
    )
    for role, values in zip(names, found):
        if values["axis"] not in (None, chosen):
            raise ValueError(
                f"Input {role!r} is phase encoded along image axis {values['axis']!r}, "
                f"but {pair['option']} is {chosen!r} (i: rows, j: columns)"
            )
    known = {
        name: [values[name] for values in found]
        for name in found[0]
        if all(values[name] is not None for values in found)
    }
    if "direction" in known and len(set(known["direction"])) == 1:
        raise ValueError(
            f"Inputs {names} have the same phase-encoding direction; one of "
            "them must be acquired with the opposite direction"
        )
    if "readout time" in known and not np.isclose(
        *known["readout time"], rtol=READOUT_TOLERANCE, atol=0.0
    ):
        raise ValueError(
            f"Inputs {names} have different total readout times: "
            "{:g} s and {:g} s".format(*known["readout time"])
        )
    unknown = [name for name in found[0] if name in set().union(*incomplete)]
    if not unknown:
        return ""
    return f"phase-encoding {', '.join(unknown)} not in all images and not checked"


def _check_same_calibration(items: list[RoleInput], engine: Any, mrd_mod: Any) -> None:
    """Reject inputs whose stored values differ in meaning; no scaling means slope 1."""
    scales, units = [], set()
    for volume in (volume for item in items for volume in item.prepared):
        slope, intercept, unit = engine._calibration_signature(
            volume.sources[0], mrd_mod
        )
        scales.append([1.0 if slope is None else slope, intercept or 0.0])
        units.add(unit)
    if len(units - {""}) > 1 or not np.allclose(
        scales, scales[0], rtol=1e-5, atol=1e-8
    ):
        raise ValueError(
            "The inputs have different intensity scales (RescaleSlope, "
            "RescaleIntercept or RescaleType)"
        )


def restore_range(values: Any, roles: dict[str, RoleInput], top: float) -> Any:
    """Undo a CLI's scaling of the common range of all its inputs to 0..``top``."""
    low = min(float(np.min(item.data_xyzt)) for item in roles.values())
    high = max(float(np.max(item.data_xyzt)) for item in roles.values())
    return np.asarray(values, dtype=np.float64) * ((high - low) / top) + low


def _diffusion_info(metadata: Any) -> dict[str, Any]:
    xml = dwi._parse_xml(metadata)
    return {"dimension": xml.dimension, "table": xml.table} if xml.table else {}


def _header_values(metadata: Any) -> dict[str, float]:
    out = {}
    for name in HEADER_PARAMETERS:
        value = _attribute(metadata, "sequenceParameters", name)
        try:
            number = float(value)
        except (TypeError, ValueError):
            continue
        if np.isfinite(number):
            out[name] = number
    return out


# ------------------------------------------------------------------------------ store


class _StudyStore:
    """Scans of one study, kept until every role has arrived."""

    def __init__(self, input_cfg: dict[str, Any], app: str, study_uid: str):
        cfg = input_cfg["store"]
        self.root = Path(cfg.get("root", DEFAULT_STORE_ROOT))
        self.max_age = float(cfg["hours"]) * 3600.0
        digest = hashlib.sha256(f"{app}\n{study_uid}".encode()).hexdigest()
        self.study_dir = self.root / digest[:32]
        self.loaded: list[tuple[Path, tuple[int, int]]] = []

    @staticmethod
    def _check_private(path: Path) -> None:
        """Refuse a directory that other users could replace or have planted.

        Everybody can write to the parent of the store. Inside a directory that only
        this user can change, a path stays what it was when it was checked.
        """
        found = path.lstat()
        if stat.S_ISLNK(found.st_mode):
            raise RuntimeError(f"Scan store must not be a symlink: {path}")
        if found.st_uid != os.geteuid() or found.st_mode & 0o022:
            raise RuntimeError(f"Scan store can be changed by other users: {path}")

    def _own(self, *paths: Path) -> None:
        """Create directories, outermost first, and make sure that they are private.

        Creating before checking leaves no moment in which a missing directory passes.
        """
        for path in paths:
            path.mkdir(mode=0o700, parents=True, exist_ok=True)
            self._check_private(path)
            os.chmod(path, 0o700)

    def purge(self) -> None:
        """Delete scans older than the limit, whichever study they belong to."""
        self._own(self.root)
        oldest = time.time() - self.max_age
        for study in self.root.iterdir():
            try:
                self._check_private(study)
                scans = list(study.glob("*.scan*"))
                old = [path for path in scans if path.lstat().st_mtime < oldest]
                for path in old:
                    path.unlink()
                if old and len(old) == len(scans):
                    study.rmdir()
            except (OSError, RuntimeError):
                continue  # Gone already, still in use, or not a directory of ours.

    def save(
        self, scan_id: str, roles: list[str], images: list[Any], info: dict[str, Any]
    ) -> None:
        """Write one scan, replacing earlier scans that hold any of its roles."""
        self._own(self.root, self.study_dir)
        fd, temporary = tempfile.mkstemp(
            prefix=f"{scan_id}.scan.", dir=str(self.study_dir)
        )
        try:
            with os.fdopen(fd, "wb") as stream:
                head = {**info, "roles": roles, "scan": scan_id, "images": len(images)}
                stream.write(json.dumps(head).encode("utf-8") + b"\n")
                for image in images:
                    image.serialize_into(stream.write)
            superseded = [
                path
                for path, head in self._entries()
                if set(head["roles"]) & set(roles)
            ]
            os.replace(temporary, self.study_dir / f"{scan_id}.scan")
        except BaseException:
            Path(temporary).unlink(missing_ok=True)
            raise
        for path in superseded:
            if path.name != f"{scan_id}.scan":
                path.unlink(missing_ok=True)

    @staticmethod
    def _generation(found: os.stat_result) -> tuple[int, int]:
        return found.st_ino, found.st_mtime_ns

    def forget_loaded(self) -> None:
        """Delete the scans that were loaded, but none that replaced them since."""
        self._own(self.root, self.study_dir)
        for path, generation in self.loaded:
            try:
                if self._generation(path.lstat()) == generation:
                    path.unlink()
            except FileNotFoundError:
                continue

    def _entries(self) -> list[tuple[Path, dict[str, Any]]]:
        self._own(self.root, self.study_dir)
        entries = []
        oldest = time.time() - self.max_age
        for path in sorted(self.study_dir.glob("*.scan")):
            if path.is_symlink() or path.lstat().st_mtime < oldest:
                continue
            with path.open("rb") as stream:
                entries.append((path, json.loads(stream.readline())))
        return entries

    def load(
        self, roles: list[str], mrd_mod: Any
    ) -> list[tuple[dict[str, Any], list[Any]]]:
        """Read the stored scans that hold any of ``roles``."""
        scans = []
        for path, head in self._entries():
            if not set(head["roles"]) & set(roles):
                continue
            with path.open("rb") as stream:
                self.loaded.append((path, self._generation(os.fstat(stream.fileno()))))
                stream.readline()
                images = [
                    mrd_mod.Image.deserialize_from(stream.read)
                    for _ in range(int(head["images"]))
                ]
            scans.append((head, images))
        return scans


# --------------------------------------------------------------------------- assembly


@dataclass
class MultiInput:
    """All inputs of one CLI run, or the roles that are still missing."""

    reference: Any = None
    roles: dict[str, RoleInput] = field(default_factory=dict)
    options: dict[str, Any] = field(default_factory=dict)
    waiting_for: list[str] = field(default_factory=list)
    scan_name: str = ""
    note: str = ""
    store: _StudyStore | None = None

    def finish(self) -> None:
        """Call after the result was sent: a used-up set of scans is not used again."""
        if self.store is not None:
            self.store.forget_loaded()

    @property
    def waiting_message(self) -> str:
        return (
            f"Kept this scan ({self.scan_name}). Waiting for "
            f"{', '.join(self.waiting_for)} from another scan of this study; no "
            "result yet."
        )

    def write_inputs(self, input_dir: Path, nib: Any) -> dict[str, str]:
        paths = {}
        for role, item in self.roles.items():
            path = input_dir / f"{role}.nii.gz"
            nifti = nib.Nifti1Image(item.data_xyzt, item.reference.affine)
            nifti.header.set_xyzt_units(xyz="mm")
            nifti.set_qform(item.reference.affine, code=1)
            nifti.set_sform(item.reference.affine, code=1)
            nib.save(nifti, str(path))
            paths[role] = str(path)
        return paths

    def grids(self) -> list[tuple[Any, Any]]:
        """The affine and shape of every input volume."""
        return [
            (item.reference.affine, item.data_xyzt.shape)
            for item in self.roles.values()
        ]

    def provenance(self) -> dict[str, Any]:
        return {
            role: {
                "series_description": item.description,
                "shape": list(item.data_xyzt.shape),
                "volumes": item.volumes,
            }
            for role, item in self.roles.items()
        }

    def comment(self, warning: str, metrics: dict[str, Any]) -> str:
        """The research warning, the CLI's one-line result, and which scans were used."""
        summary = metrics.get("summary")
        parts = [warning, summary if isinstance(summary, str) else ""]
        parts.append(self.note)
        parts.append(
            "inputs "
            + ", ".join(f"{role}={v.description}" for role, v in self.roles.items())
        )
        text = "; ".join(part.strip() for part in parts if part and part.strip())
        text = text.replace("\u00b7", ";").encode("ascii", "replace").decode("ascii")
        return re.sub(r"\s+", " ", re.sub(r"\s*;\s*", "; ", text)).strip()


def _set_measurement_uid(images: list[Any], measurement_uid: int) -> None:
    """Stored images leave with the running scan, so they carry its measurement UID."""
    for image in images:
        head = copy.copy(image.getHead())
        head.measurement_uid = measurement_uid
        image.setHead(head)


def assemble(
    images: list[Any],
    metadata: Any,
    profile: dict[str, Any],
    config: Any,
    options: dict[str, Any],
    *,
    descriptor: dict[str, Any],
    engine: Any,
    mrd_mod: Any,
) -> MultiInput:
    """Build the roles of one CLI run from this scan and the study's stored scans."""
    input_cfg = profile["input"]
    scan = _chosen_scan(input_cfg, config, options, engine)
    needed = required_roles(input_cfg, options)
    wanted = [*needed, *input_cfg.get("optional_roles", [])]

    def build(scan_cfg: dict[str, Any], source: list[Any], info: dict[str, Any]):
        groups = _volume_groups(source, engine, mrd_mod)
        diffusion = dwi._XmlInfo(**(info.get("diffusion") or {}))
        built = {
            role: build_role(
                role,
                spec,
                groups,
                engine=engine,
                min_slices=int(input_cfg.get("min_slices", 2)),
                allow_explicit_3d=bool(input_cfg.get("allow_explicit_3d", True)),
                mrd_mod=mrd_mod,
                diffusion=diffusion,
            )
            for role, spec in scan_cfg["roles"].items()
        }
        counts = {
            role: built[role].volumes for role in scan_cfg.get("equal_counts", [])
        }
        if len(set(counts.values())) > 1:
            raise ValueError(
                f"{scan_cfg['name']}: expected equal numbers of volumes, got {counts}; "
                f"received {_inventory(groups)}"
            )
        for item in built.values():
            item.header = dict(info.get("header") or {})
            item.frame_of_reference = str(info.get("frame_of_reference") or "")
        return built

    info = {
        "header": _header_values(metadata),
        "diffusion": _diffusion_info(metadata),
        "frame_of_reference": _uid(
            images,
            metadata,
            "FrameOfReferenceUID",
            "measurementInformation",
            engine,
            mrd_mod,
        ),
    }
    # Building first means a scan that does not fit its description is never stored.
    roles = build(scan, images, info)
    store = None
    if input_cfg.get("store") and set(wanted) - set(roles):
        study_uid = _uid(
            images,
            metadata,
            "StudyInstanceUID",
            "studyInformation",
            engine,
            mrd_mod,
        )
        if not study_uid:
            raise ValueError(
                "This scan has no StudyInstanceUID, so it cannot be matched with the "
                "other scans of the study"
            )
        store = _StudyStore(input_cfg, profile["app"], study_uid)
        store.purge()
        consume = bool(input_cfg["store"].get("consume"))
        if not consume:
            store.save(scan["id"], list(scan["roles"]), images, info)
        by_id = {item["id"]: item for item in input_cfg["scans"]}
        measurement_uid = int(getattr(images[0].getHead(), "measurement_uid", 0))
        for head, stored in store.load(sorted(set(wanted) - set(roles)), mrd_mod):
            if head["scan"] not in by_id:
                continue
            _set_measurement_uid(stored, measurement_uid)
            for role, item in build(by_id[head["scan"]], stored, head).items():
                roles.setdefault(role, item)
        if consume and set(needed) - set(roles):
            # A scan that completes a set is not stored: if it is refused, it must not
            # end up in the next set. The scan that waited stays for another try.
            store.save(scan["id"], list(scan["roles"]), images, info)

    missing = [role for role in needed if role not in roles]
    if missing:
        if not input_cfg.get("store"):
            raise ValueError(f"{scan['name']} does not provide {', '.join(missing)}")
        return MultiInput(waiting_for=missing, scan_name=scan["name"])

    roles = {role: roles[role] for role in wanted if role in roles}
    reference = roles[input_cfg["role"]]
    if input_cfg["geometry"] == "same-grid":
        for role, item in roles.items():
            pair = f"Inputs {input_cfg['role']!r} and {role!r}"
            if (
                item.frame_of_reference
                and reference.frame_of_reference
                and item.frame_of_reference != reference.frame_of_reference
            ):
                raise ValueError(f"{pair} have different frames of reference")
            _check_same_grid(reference.reference, item.reference, pair)

    if any("input_range" in output for output in profile["outputs"]):
        _check_same_calibration(list(roles.values()), engine, mrd_mod)
    note = ""
    pair_cfg = input_cfg.get("opposite_phase_encoding")
    if pair_cfg and set(pair_cfg["roles"]) <= set(roles):
        note = check_opposite_phase_encoding(
            pair_cfg, roles, options, engine=engine, mrd_mod=mrd_mod
        )

    header_options = {}
    for name, source in (input_cfg.get("header_options") or {}).items():
        if source["role"] not in roles:
            continue
        value = roles[source["role"]].header.get(source["parameter"])
        if value is None:
            raise ValueError(
                f"The MRD header of input {source['role']!r} has no "
                f"{source['parameter']}, which option {name!r} needs"
            )
        header_options[name] = value
    resolved = options
    if any("derive" in spec for spec in profile.get("options", {}).values()):
        stacks = {
            role: qmr.read_role_timing(
                item.prepared,
                images,
                metadata=metadata,
                read_meta=lambda image: engine._meta_from_image(image, mrd_mod),
            )
            for role, item in roles.items()
        }
        try:
            resolved = qmr.derive_options(profile, options, descriptor, stacks)
        except qmr.MissingQuantityError as exc:
            raise ValueError(qmr.operator_hint(profile, exc)) from exc
    result = MultiInput(
        reference=reference.reference,
        roles=roles,
        options={**resolved, **header_options},
        scan_name=scan["name"],
        note=note,
        store=store if (input_cfg.get("store") or {}).get("consume") else None,
    )
    logging.info("Inputs: %s", json.dumps(result.provenance(), sort_keys=True))
    return result
