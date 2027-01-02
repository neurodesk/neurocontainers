import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

pytest.importorskip("nibabel")

from workflows import verify_qsmxt_boutiques as verifier

ROOT = Path(__file__).resolve().parents[2]
VERSION = "1.2.3"

posix_only = pytest.mark.skipif(
    os.name != "posix", reason="The stand-in qsmxt is a POSIX executable"
)


def recipe_descriptors():
    """The descriptors the QSMxT recipe installs under /boutique."""
    recipe = yaml.safe_load(
        (ROOT / "recipes/qsmxt/build.yaml").read_text(encoding="utf-8")
    )
    return {
        item["boutique"]["name"]: {**item["boutique"], "tool-version": VERSION}
        for item in recipe["build"]["directives"]
        if "boutique" in item
    }


def write_descriptors(directory, descriptors):
    directory.mkdir()
    for name, descriptor in descriptors.items():
        (directory / f"{name}.json").write_text(json.dumps(descriptor))
    return directory


def test_recipe_descriptors_render_to_qsmxt_command_lines():
    descriptors = recipe_descriptors()

    assert verifier.render_command(descriptors["qsmxt"], {"action": "--help"}) == [
        "qsmxt",
        "--help",
    ]
    assert verifier.render_command(descriptors["qsmxt"], {}) == ["qsmxt", "--version"]
    assert verifier.render_command(
        descriptors["qsmxt-run"],
        {"bids_dir": "/data/my bids;true", "output_dir": "/data/out"},
    ) == ["qsmxt", "run", "/data/my bids;true", "/data/out"]


@pytest.mark.parametrize(
    "name,invocation,message",
    [
        ("qsmxt-run", {"bids_dir": "/data/bids"}, "missing output_dir"),
        (
            "qsmxt-run",
            {"bids_dir": "/b", "output_dir": "/o", "extra": "1"},
            "Unknown invocation inputs",
        ),
        ("qsmxt-run", {"bids_dir": 3, "output_dir": "/o"}, "must be text"),
        ("qsmxt", {"action": "--force"}, "not a choice"),
    ],
)
def test_render_rejects_invalid_invocations(name, invocation, message):
    with pytest.raises(ValueError, match=message):
        verifier.render_command(recipe_descriptors()[name], invocation)


def test_render_refuses_descriptors_it_cannot_express():
    descriptor = recipe_descriptors()["qsmxt-run"]
    invocation = {"bids_dir": "/b", "output_dir": "/o"}

    with pytest.raises(ValueError, match="Unresolved command-line placeholder"):
        verifier.render_command(
            {**descriptor, "command-line": descriptor["command-line"] + " [EXTRA]"},
            invocation,
        )
    flagged = [{**item, "command-line-flag": "--x"} for item in descriptor["inputs"]]
    with pytest.raises(ValueError, match="Unsupported kind"):
        verifier.render_command({**descriptor, "inputs": flagged}, invocation)
    with pytest.raises(ValueError, match="does not use input"):
        verifier.render_command(
            {**descriptor, "command-line": "qsmxt run [BIDS_DIR]"}, invocation
        )


def test_descriptor_version_must_match(tmp_path):
    pytest.importorskip("boutiques")
    directory = write_descriptors(tmp_path / "boutique", recipe_descriptors())

    loaded, validation = verifier.load_descriptors(
        directory, VERSION, in_container=False
    )
    assert set(loaded) == {"qsmxt", "qsmxt-run"}
    assert validation == "boutiques"
    with pytest.raises(ValueError, match="does not match version"):
        verifier.load_descriptors(directory, "9.9.9", in_container=True)


# Stands in for the Rust binary: reports a version and writes a susceptibility
# map on the grid of the input phase image.
FAKE_QSMXT = """#!{python}
import os
import sys
from pathlib import Path

if sys.argv[1:] == ["--version"]:
    print("qsmxt {version}")
    raise SystemExit(0)

import nibabel as nib
import numpy as np

assert sys.argv[1] == "run" and len(sys.argv) == 4, sys.argv
behaviour = os.environ.get("FAKE_QSMXT", "")
if behaviour == "fail":
    raise SystemExit("reconstruction failed")
bids, output = Path(sys.argv[2]), Path(sys.argv[3])
phase = nib.load(bids / "sub-01/anat/sub-01_echo-1_part-phase_MEGRE.nii.gz")
data = np.full(phase.shape, 0.1, dtype=np.float32)
if behaviour == "cropped":
    data = data[:-1]
anat = output / "derivatives/qsmxt/sub-01/anat"
anat.mkdir(parents=True)
nib.save(nib.Nifti1Image(data, phase.affine), anat / "sub-01_Chimap.nii")
"""

# The recipe's phantom needs SciPy, which the unit test environment may not have.
PHANTOM = """
import json

import nibabel as nib
import numpy as np


def fixture(root):
    anat = root / "bids/sub-01/anat"
    anat.mkdir(parents=True)
    affine = np.eye(4)
    nib.save(
        nib.Nifti1Image(np.ones((32, 32, 24), dtype=np.float32), affine),
        anat / "sub-01_echo-1_part-phase_MEGRE.nii.gz",
    )
    return root / "bids", None, affine


def primary(output):
    (path,) = output.rglob("*_Chimap.nii*")
    image = nib.load(path)
    return image.get_fdata(), image
"""

# The QSMxT image has neither this repository nor Boutiques.
ISOLATED = """
import runpy
import sys

sys.modules["builder"] = None
sys.modules["boutiques"] = None
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")
"""


def run_in_container(tmp_path, behaviour="", version=VERSION, phantom=None):
    """Run a lone copy of the verifier the way a fulltest inside the image would."""
    binaries = tmp_path / "bin"
    binaries.mkdir()
    qsmxt = binaries / "qsmxt"
    qsmxt.write_text(FAKE_QSMXT.format(python=sys.executable, version=VERSION))
    qsmxt.chmod(0o755)
    descriptors = write_descriptors(tmp_path / "boutique", recipe_descriptors())
    if phantom is None:
        phantom = tmp_path / "phantom.py"
        phantom.write_text(PHANTOM)
    script = tmp_path / "verify_qsmxt_boutiques.py"
    script.write_bytes(Path(verifier.__file__).read_bytes())
    return subprocess.run(
        [
            sys.executable,
            "-c",
            ISOLATED,
            str(script),
            "--in-container",
            str(descriptors),
            "--fixture-module",
            str(phantom),
            "--version",
            version,
            "--output",
            str(tmp_path / "check"),
        ],
        cwd=tmp_path,
        env={
            **os.environ,
            "PATH": f"{binaries}{os.pathsep}{os.environ['PATH']}",
            "FAKE_QSMXT": behaviour,
        },
        text=True,
        capture_output=True,
    )


@posix_only
def test_in_container_mode_runs_without_repository_or_boutiques(tmp_path):
    result = run_in_container(tmp_path)

    assert result.returncode == 0, result.stdout + result.stderr
    output = tmp_path / "check"
    evidence = json.loads((output / "evidence.json").read_text())
    assert json.loads(result.stdout) == evidence
    assert evidence["mode"] == "in-container"
    assert evidence["descriptor_validation"] == "structural"
    assert evidence["image_sha256"] is None
    assert evidence["output_shape"] == [32, 32, 24]
    assert evidence["nonzero_voxels"] == 32 * 32 * 24
    assert json.loads((output / "qsmxt-run.invocation.json").read_text()) == {
        "bids_dir": str(output / "fixture/bids"),
        "output_dir": str(output / "results"),
    }


@posix_only
def test_in_container_mode_runs_the_recipe_phantom(tmp_path):
    pytest.importorskip("scipy")
    result = run_in_container(
        tmp_path, phantom=ROOT / "recipes/qsmxt/verify_v10_runtime.py"
    )

    assert result.returncode == 0, result.stdout + result.stderr


@posix_only
@pytest.mark.parametrize(
    "behaviour,version,message",
    [
        ("fail", VERSION, "reconstruction failed"),
        ("cropped", VERSION, "voxel grid"),
        ("", "9.9.9", "does not match version"),
    ],
)
def test_in_container_mode_fails_and_writes_no_evidence(
    tmp_path, behaviour, version, message
):
    result = run_in_container(tmp_path, behaviour=behaviour, version=version)

    assert result.returncode != 0
    assert message in result.stdout + result.stderr
    assert not (tmp_path / "check/evidence.json").exists()


def test_modes_are_mutually_exclusive():
    with pytest.raises(SystemExit):
        verifier.main(
            ["--in-container", "--image", "x.sif", "--version", "1", "--output", "o"]
        )
