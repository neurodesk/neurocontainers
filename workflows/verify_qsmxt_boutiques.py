"""Run the QSMxT Boutiques descriptors on a synthetic BIDS phantom.

``--in-container`` needs only the Python standard library, NumPy, NiBabel and
SciPy, so it runs inside the QSMxT image, which has no ``bosh`` and no checkout
of this repository.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import re
import shlex
import subprocess
from pathlib import Path

import numpy as np

IMAGE_DESCRIPTORS = Path("/boutique")
IMAGE_FIXTURE = Path("/opt/qsmxt/verify_v10_runtime.py")


def file_digest(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def check_descriptor(descriptor: dict) -> None:
    """Check the parts of a descriptor that ``render_command`` relies on."""
    for field in (
        "name",
        "description",
        "tool-version",
        "schema-version",
        "command-line",
        "inputs",
    ):
        if not descriptor.get(field):
            raise ValueError(f"Descriptor is missing {field}")
    identifiers: set[str] = set()
    keys: set[str] = set()
    for item in descriptor["inputs"]:
        for field in ("id", "name", "type", "value-key"):
            if not item.get(field):
                raise ValueError(f"Descriptor input is missing {field}")
        if item["id"] in identifiers or item["value-key"] in keys:
            raise ValueError(f"Descriptor input {item['id']} is not unique")
        identifiers.add(item["id"])
        keys.add(item["value-key"])
        if item["value-key"] not in descriptor["command-line"]:
            raise ValueError(f"Command line does not use input {item['id']}")


def render_command(descriptor: dict, invocation: dict) -> list[str]:
    """Turn an invocation into an argument vector without ``bosh`` or a shell.

    Only the positional scalar inputs of the QSMxT descriptors are supported.
    Anything else is refused, so a changed descriptor is not silently mis-run.
    """
    check_descriptor(descriptor)
    unknown = set(invocation) - {item["id"] for item in descriptor["inputs"]}
    if unknown:
        raise ValueError(f"Unknown invocation inputs: {sorted(unknown)}")
    values: dict[str, list[str]] = {}
    for item in descriptor["inputs"]:
        identifier = item["id"]
        if (
            item["type"] not in {"String", "File"}
            or item.get("list")
            or item.get("command-line-flag")
        ):
            raise ValueError(f"Unsupported kind of descriptor input: {identifier}")
        value = invocation.get(identifier, item.get("default-value"))
        if value is None:
            if not item.get("optional"):
                raise ValueError(f"Invocation is missing {identifier}")
            values[item["value-key"]] = []
            continue
        if not isinstance(value, str) or not value:
            raise ValueError(f"Invocation value for {identifier} must be text")
        if "value-choices" in item and value not in item["value-choices"]:
            raise ValueError(f"Invocation value for {identifier} is not a choice")
        values[item["value-key"]] = [value]
    command: list[str] = []
    for token in shlex.split(descriptor["command-line"]):
        if token in values:
            command.extend(values[token])
        elif re.search(r"\[[A-Z0-9_]+\]", token):
            raise ValueError(f"Unresolved command-line placeholder: {token}")
        else:
            command.append(token)
    return command


def load_descriptors(
    directory: Path, version: str, *, in_container: bool
) -> tuple[dict[str, dict], str]:
    """Load and validate both descriptors and report which validation ran."""
    try:
        from boutiques.validator import validate_descriptor
    except ImportError:
        if not in_container:
            raise
        validate_descriptor = None
    descriptors = {}
    for name in ("qsmxt", "qsmxt-run"):
        descriptor = json.loads((directory / f"{name}.json").read_text())
        if validate_descriptor:
            validate_descriptor(descriptor)
        else:
            check_descriptor(descriptor)
        if descriptor["tool-version"] != version:
            raise ValueError(f"{name} descriptor does not match version {version}")
        descriptors[name] = descriptor
    return descriptors, "boutiques" if validate_descriptor else "structural"


def load_fixture(path: Path):
    """Import the phantom generator that is also installed in the image."""
    spec = importlib.util.spec_from_file_location("qsmxt_phantom", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def verify(
    output: Path,
    version: str,
    *,
    image: Path | None = None,
    descriptors: Path | None = None,
    in_container: bool = False,
    fixture_module: Path | None = None,
) -> dict:
    output = output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    if image:
        from builder.boutiques import extract

        image = image.resolve(strict=True)
        descriptors = output / "descriptors"
        extract(image, descriptors, expected_version=version)
    assert descriptors is not None
    descriptors = descriptors.resolve(strict=True)
    loaded, validation = load_descriptors(
        descriptors, version, in_container=in_container
    )

    if fixture_module is None:
        fixture_module = (
            IMAGE_FIXTURE
            if in_container
            else Path(__file__).resolve().parents[1]
            / "recipes/qsmxt/verify_v10_runtime.py"
        )
    module = load_fixture(fixture_module)
    bids, _, affine = module.fixture(output / "fixture")
    results = output / "results"
    results.mkdir()
    launcher = ["bosh", "exec", "launch", "--skip-data-collection"]
    if image:
        launcher += ["--imagepath", str(image), "--volumes", f"{output}:{output}"]
    else:
        launcher += ["--no-container"]

    def launch(name: str, invocation: dict) -> str:
        encoded = json.dumps(invocation)
        (output / f"{name}.invocation.json").write_text(encoded + "\n")
        if in_container:
            command = render_command(loaded[name], invocation)
        else:
            command = [*launcher, str(descriptors / f"{name}.json"), encoded]
        result = subprocess.run(command, text=True, capture_output=True)
        log = result.stdout + result.stderr
        (output / f"{name}.log").write_text(log)
        if result.returncode:
            print(log[-4000:])
        result.check_returncode()
        return log

    version_output = launch("qsmxt", {"action": "--version"})
    if f"qsmxt {version}" not in version_output:
        raise ValueError("Installed QSMxT does not report the requested version")
    launch("qsmxt-run", {"bids_dir": str(bids), "output_dir": str(results)})
    data, reconstructed = module.primary(results)
    if data.shape != (32, 32, 24) or not np.allclose(reconstructed.affine, affine):
        raise ValueError("Reconstruction changed the phantom's voxel grid")
    artifact = next(results.glob("derivatives/qsmxt/sub-01/anat/*_Chimap.nii*"))
    evidence = {
        "version": version,
        "mode": "sif" if image else "in-container" if in_container else "native",
        "descriptor_validation": validation,
        "image_sha256": file_digest(image) if image else None,
        "descriptor_sha256": file_digest(descriptors / "qsmxt-run.json"),
        "output_sha256": file_digest(artifact),
        "output_shape": list(data.shape),
        "nonzero_voxels": int(np.count_nonzero(data)),
        "finite": bool(np.isfinite(data).all()),
    }
    (output / "evidence.json").write_text(json.dumps(evidence, indent=2) + "\n")
    return evidence


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--image", type=Path, help="Built QSMxT SIF to extract and execute"
    )
    mode.add_argument(
        "--native-descriptors",
        type=Path,
        help="Validate descriptors against qsmxt on PATH, without a SIF",
    )
    mode.add_argument(
        "--in-container",
        type=Path,
        nargs="?",
        const=IMAGE_DESCRIPTORS,
        metavar="DIRECTORY",
        help=(
            "Run inside the QSMxT image without bosh, using its descriptors "
            f"(default: {IMAGE_DESCRIPTORS})"
        ),
    )
    parser.add_argument(
        "--fixture-module",
        type=Path,
        help=(
            "Phantom generator; defaults to the recipe copy, or to "
            f"{IMAGE_FIXTURE} with --in-container"
        ),
    )
    parser.add_argument("--version", required=True)
    parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="New directory for the phantom, results and evidence",
    )
    args = parser.parse_args(argv)
    evidence = verify(
        args.output,
        args.version,
        image=args.image,
        descriptors=args.in_container or args.native_descriptors,
        in_container=args.in_container is not None,
        fixture_module=args.fixture_module,
    )
    print(json.dumps(evidence))


if __name__ == "__main__":
    main()
