"""Tests for the shared declarative OpenRecon webapp macro and workflow tooling."""

from __future__ import annotations

import base64
import copy
import hashlib
import importlib.util
import io
import json
import os
import stat
import sys
import tarfile
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import numpy as np
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from builder import update_bundles
from workflows.check_recipes import check_recipes
from workflows.openrecon_webapp import (
    audit_scanner_catalog,
    check_recipe_profiles,
    classify_descriptor_for_openrecon,
    render_openrecon_label,
    verify_descriptor_source,
    verify_signed_scanner_catalog,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
_MACRO_PATH = REPO_ROOT / "macros" / "openrecon_webapp" / "openrecon_webapp.py"
_SPEC = importlib.util.spec_from_file_location("openrecon_webapp_testmod", _MACRO_PATH)
assert _SPEC is not None and _SPEC.loader is not None
webapp = importlib.util.module_from_spec(_SPEC)
sys.modules["openrecon_webapp_testmod"] = webapp
_SPEC.loader.exec_module(webapp)

LPS = np.diag([-1.0, -1.0, 1.0])


# ---------------------------------------------------------------------------
# Minimal in-memory ISMRMRD test double matching real ismrmrd.Image / Meta
# ---------------------------------------------------------------------------


class FakeMeta(dict):
    def serialize(self) -> str:
        return json.dumps(self)

    @classmethod
    def deserialize(cls, text: str) -> "FakeMeta":
        return cls(json.loads(text))


class FakeHead:
    def __init__(self, shape_zyx=(1, 1, 1)):
        nz, ny, nx = shape_zyx
        self.matrix_size = np.array([nx, ny, nz], dtype=np.int32)
        self.field_of_view = np.array(
            [float(nx), float(ny), float(nz)], dtype=np.float32
        )
        self.position = np.zeros(3, dtype=np.float32)
        self.read_dir = np.array([1.0, 0.0, 0.0], dtype=np.float32)
        self.phase_dir = np.array([0.0, 1.0, 0.0], dtype=np.float32)
        self.slice_dir = np.array([0.0, 0.0, 1.0], dtype=np.float32)
        self.channels = 1
        self.data_type = 2
        self.image_type = 1
        self.measurement_uid = 100
        self.image_series_index = 1
        self.image_index = 1
        self.slice = 0
        self.contrast = 0
        self.phase = 0
        self.repetition = 0
        self.set = 0
        self.average = 0

    def __copy__(self) -> "FakeHead":
        clone = FakeHead()
        for attr, val in self.__dict__.items():
            setattr(clone, attr, val.copy() if isinstance(val, np.ndarray) else val)
        return clone


class FakeImage:
    def __init__(self, data: np.ndarray, head: FakeHead | None = None):
        self.data = np.array(data, copy=True)
        if self.data.ndim == 4:
            shape_zyx = self.data.shape[1:]
            channels = self.data.shape[0]
        elif self.data.ndim == 3:
            shape_zyx = self.data.shape
            channels = 1
        else:
            shape_zyx = (1, self.data.shape[0], self.data.shape[1])
            channels = 1
        self._head = copy.copy(head) if head is not None else FakeHead(shape_zyx)
        self._head.channels = channels
        self._head.data_type = int(self.data.dtype.num)
        self.attribute_string = ""

    @property
    def data_type(self) -> int:
        return self._head.data_type

    @property
    def image_type(self) -> int:
        return self._head.image_type

    @property
    def image_series_index(self) -> int:
        return self._head.image_series_index

    def getHead(self) -> FakeHead:
        return copy.copy(self._head)

    def setHead(self, head: FakeHead) -> None:
        self._head = copy.copy(head)

    @classmethod
    def from_array(cls, data: np.ndarray, transpose: bool = False) -> "FakeImage":
        arr = np.asarray(data)
        if transpose:
            arr = arr.T
        return cls(arr)


FAKE_MRD = SimpleNamespace(
    Image=FakeImage,
    Meta=FakeMeta,
    IMTYPE_MAGNITUDE=1,
)


class RecordingConnection:
    def __init__(self, items):
        self._items = list(items) + [None]
        self.batches: list[list[FakeImage]] = []
        self.logs: list[tuple[str, str]] = []
        self.closed = False

    def __iter__(self):
        return iter(self._items)

    def send_image(self, batch):
        self.batches.append(list(batch))

    def send_logging(self, level, message):
        self.logs.append((level, message))

    def send_close(self):
        self.closed = True


def _oblique_affine(left_handed: bool = False) -> np.ndarray:
    rot, _ = np.linalg.qr(
        np.array([[1.0, 0.25, -0.1], [-0.2, 1.0, 0.15], [0.1, -0.1, 1.0]])
    )
    if np.linalg.det(rot) < 0:
        rot[:, 2] *= -1.0
    if left_handed:
        rot[:, 2] *= -1.0
    affine = np.eye(4, dtype=float)
    affine[:3, :3] = rot @ np.diag([1.2, 0.85, 2.4])
    affine[:3, 3] = (-85.0, 95.0, -35.0)
    return affine


def _slice_volume_to_mrd(
    volume_xyz: np.ndarray,
    affine: np.ndarray,
    *,
    series_index: int = 3,
    contrast: int = 0,
    measurement_uid: int = 100,
    series_uid: str = "1.2.3.4",
    description: str = "t1_mprage",
    partial_direction_meta: bool = False,
) -> list[FakeImage]:
    mat = LPS @ affine[:3, :3]
    spacing = np.linalg.norm(mat, axis=0)
    dirs = mat / spacing
    nx, ny, nz = volume_xyz.shape
    images: list[FakeImage] = []
    for k in range(nz):
        plane = np.ascontiguousarray(volume_xyz[:, :, k].T)
        im = FakeImage.from_array(plane[np.newaxis, np.newaxis], transpose=False)
        h = im.getHead()
        center = LPS @ affine[:3, 3] + mat @ np.array(
            [(nx - 1) / 2.0, (ny - 1) / 2.0, float(k)]
        )
        h.matrix_size[:] = (nx, ny, 1)
        h.field_of_view[:] = (nx * spacing[0], ny * spacing[1], spacing[2])
        h.position[:] = center
        h.read_dir[:] = dirs[:, 0]
        h.phase_dir[:] = dirs[:, 1]
        h.slice_dir[:] = dirs[:, 2]
        h.image_type = FAKE_MRD.IMTYPE_MAGNITUDE
        h.measurement_uid = measurement_uid
        h.image_series_index = series_index
        h.image_index = k + 1
        h.slice = k
        h.contrast = contrast
        im.setHead(h)
        meta = FakeMeta(
            SeriesDescription=description,
            SeriesInstanceUID=series_uid,
            SOPInstanceUID=f"{series_uid}.{k}",
            SOPClassUID="1.2.840.10008.5.1.4.1.1.4",
            ImageType="ORIGINAL\\PRIMARY\\M\\ND",
            RescaleSlope="2.0",
            RescaleIntercept="10.0",
        )
        if partial_direction_meta:
            meta["ImageRowDir"] = [float(x) for x in dirs[:, 0]]
            meta["ImageColumnDir"] = [float(x) for x in dirs[:, 1]]
        im.attribute_string = meta.serialize()
        images.append(im)
    return images


def _pack_explicit_3d_mrd(
    volume_xyz: np.ndarray,
    affine: np.ndarray,
    *,
    series_index: int = 4,
    partial_direction_meta: bool = False,
) -> FakeImage:
    mat = LPS @ affine[:3, :3]
    spacing = np.linalg.norm(mat, axis=0)
    dirs = mat / spacing
    nx, ny, nz = volume_xyz.shape
    vol_zyx = np.ascontiguousarray(volume_xyz.transpose((2, 1, 0)))
    im = FakeImage.from_array(vol_zyx[np.newaxis], transpose=False)
    h = im.getHead()
    center = LPS @ affine[:3, 3] + mat @ np.array(
        [(nx - 1) / 2.0, (ny - 1) / 2.0, (nz - 1) / 2.0]
    )
    h.matrix_size[:] = (nx, ny, nz)
    h.field_of_view[:] = (nx * spacing[0], ny * spacing[1], nz * spacing[2])
    h.position[:] = center
    h.read_dir[:] = dirs[:, 0]
    h.phase_dir[:] = dirs[:, 1]
    h.slice_dir[:] = dirs[:, 2]
    h.image_type = FAKE_MRD.IMTYPE_MAGNITUDE
    h.image_series_index = series_index
    h.image_index = 1
    im.setHead(h)
    meta = FakeMeta(
        SeriesDescription="vol3d",
        SeriesInstanceUID="1.2.3.9",
        SOPInstanceUID="1.2.3.9.1",
        ImageType="ORIGINAL\\PRIMARY\\M\\ND",
    )
    if partial_direction_meta:
        meta["ImageRowDir"] = [float(x) for x in dirs[:, 0]]
        meta["ImageColumnDir"] = [float(x) for x in dirs[:, 1]]
    im.attribute_string = meta.serialize()
    return im


def _degibbs_descriptor(version: str = "0.5.20261219") -> dict:
    return {
        "schemaVersion": 1,
        "app": "degibbs",
        "operation": "degibbs",
        "version": version,
        "target": "linux-x64",
        "executable": "degibbs",
        "archiveLayout": "single-top-dir",
        "displayName": "Degibbs",
        "description": "Gibbs ringing removal (MRtrix3 mrdegibbs WASM)",
        "notices": ["LICENSE", "NOTICE"],
        "selfCheck": {"args": ["self-check"], "minFreeRamMiB": 2048},
        "invocation": {
            "args": ["{input:image}", "{output_dir}", "--report", "{report}"],
            "optionalArgs": {"sidecar": ["--json", "{input:sidecar}"]},
            "optionArgs": {"sliceAxes": ["--axes", "{opt:sliceAxes}"]},
            "timeoutSecs": 1800,
            "capabilities": ["input.3d-nifti"],
            "reportFlag": "--report",
        },
        "inputs": [
            {
                "role": "image",
                "kind": "volume",
                "required": True,
                "type": "neuro:volume",
                "formats": ["nifti", "dicom"],
                "description": "A 3D or 4D image, as NIfTI or DICOM",
                "allowEnhancedMr": True,
                "minContrasts": 1,
            },
            {
                "role": "sidecar",
                "kind": "sidecar",
                "required": False,
                "type": "neuro:metadata",
                "formats": ["json"],
                "description": "Optional acquisition JSON for the image",
                "allowEnhancedMr": True,
                "minContrasts": 1,
            },
        ],
        "options": [
            {
                "name": "sliceAxes",
                "type": "string",
                "description": (
                    "The two in-plane axes; the sidecar's SliceEncodingDirection "
                    "sets them when present"
                ),
                "enum": ["0,1", "0,2", "1,2"],
            }
        ],
        "outputs": [
            {
                "role": "image",
                "encoding": "intensity-image",
                "mediaType": "application/gzip",
                "space": "input",
                "seriesDescription": "Degibbs corrected",
                "imageType": "DERIVED\\PRIMARY\\OTHER\\DEGIBBS",
                "derivationDescription": (
                    "Derived from MRtrix3 mrdegibbs Gibbs ringing removal"
                ),
                "gridMode": "source-slices",
                "gridCheck": "exact-input",
                "minInBoundsPercent": 50,
                "requireNonzeroVoxels": True,
                "allowEmptyMask": False,
                "required": True,
            }
        ],
    }


def _install_fake_cli(
    install_dir: Path, descriptor: dict, python_body: str
) -> tuple[Path, str]:
    install_dir.mkdir(parents=True, exist_ok=True)
    raw_desc = webapp.canonical_json_bytes(descriptor)
    (install_dir / "scanner.json").write_bytes(raw_desc)
    digest = hashlib.sha256(raw_desc).hexdigest()
    exe = install_dir / descriptor["executable"]
    exe.write_text(f"#!{sys.executable}\n{python_body}\n", encoding="utf-8")
    exe.chmod(exe.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return exe, digest


def _patch_validate_for_tmp(monkeypatch):
    orig_validate = webapp.validate_profile

    def _wrapped(prof, descriptor=None):
        patched = copy.deepcopy(prof)
        patched["install_dir"] = "/opt/degibbs"
        patched["runtime"]["workspace_root"] = "/tmp/share/degibbs"
        return orig_validate(patched, descriptor)

    monkeypatch.setattr(webapp, "validate_profile", _wrapped)


def _degibbs_profile() -> dict:
    return {
        "schema_version": 1,
        "app": "degibbs",
        "operation": "degibbs",
        "config_id": "degibbs",
        "software_name": "Degibbs",
        "install_dir": "/opt/degibbs",
        "input": {
            "role": "image",
            "stream": "single-magnitude-volume",
            "min_slices": 2,
            "allow_explicit_3d": True,
            "reject_multiple_groups": True,
        },
        "options": {"sliceAxes": {"fixed": "0,1"}},
        "outputs": [
            {
                "role": "image",
                "product": "OR_DEGIBBS",
                "series_suffix": "_degibbs",
                "delivery": "source-image",
                "require_nonzero_voxels": True,
            }
        ],
        "runtime": {
            "send_original_default": True,
            "timeout_seconds": 300,
            "workspace_root": "/tmp/share/degibbs",
            "threads": 1,
            "research_warning": (
                "RESEARCH ONLY - NOT FOR DIAGNOSTIC USE; "
                "REVIEW DEGIBBS OUTPUT BEFORE USE"
            ),
        },
        "label": {
            "name": "degibbs",
            "information": (
                "Research-only Gibbs-ringing removal "
                "(MRtrix3 mrdegibbs WASM) from reconstructed MR images."
            ),
            "vendor": "neurodesk",
            "manufacture_date": "2026/12/24",
            "safety_advices": (
                "Research use only. Review Gibbs-corrected images "
                "alongside original scans before use."
            ),
            "special_operating_instructions": (
                "OpenRecon Degibbs Gibbs-ringing removal on a single "
                "reconstructed magnitude 3D/2D-stack series."
            ),
            "additional_relevant_information": (
                "Runs the Neurodesk webapps portable Degibbs CLI on CPU "
                "and returns optional restamped originals followed by the "
                "Gibbs-corrected series on the source geometry."
            ),
            "min_required_memory": 4096,
            "min_count_required_cpu_cores": 2,
            "can_use_gpu": False,
        },
    }


def _write_test_profile(
    tmp_path: Path, install_dir: Path, *, base_profile: dict | None = None
) -> Path:
    profile = copy.deepcopy(base_profile or _degibbs_profile())
    profile["install_dir"] = str(install_dir)
    profile["runtime"]["workspace_root"] = str(tmp_path / "work")
    profile_path = tmp_path / "openrecon_profile.json"
    profile_path.write_text(json.dumps(profile), encoding="utf-8")
    return profile_path


# ---------------------------------------------------------------------------
# 1. Canonical JSON, descriptor & archive verification, and H1 auto_update
# ---------------------------------------------------------------------------


def test_canonical_descriptor_sha256_matches_webapps_degibbs_release():
    desc = _degibbs_descriptor()
    assert (
        webapp.descriptor_sha256(desc)
        == "4f7496e7df027a6875e0c6649e0a03b99f7216dccd03b33e673a927ef13b4e43"
    )


def test_verify_descriptor_source_checks_archive_sha_and_layout(tmp_path: Path):
    desc = _degibbs_descriptor()
    raw = webapp.canonical_json_bytes(desc)
    digest = hashlib.sha256(raw).hexdigest()
    tar_path = tmp_path / "degibbs-linux-x64.tar.gz"
    with tarfile.open(tar_path, "w:gz") as tar:
        info = tarfile.TarInfo("degibbs-0.5.20261219-linux-x64/scanner.json")
        info.size = len(raw)
        tar.addfile(info, io.BytesIO(raw))
    archive_sha = hashlib.sha256(tar_path.read_bytes()).hexdigest()

    parsed, actual_desc_sha, actual_arch_sha = verify_descriptor_source(
        tar_path,
        expected_sha256=digest,
        expected_archive_sha256=archive_sha,
    )
    assert parsed["app"] == "degibbs"
    assert actual_desc_sha == digest
    assert actual_arch_sha == archive_sha

    with pytest.raises(ValueError, match="archive SHA-256 mismatch"):
        verify_descriptor_source(tar_path, expected_archive_sha256="0" * 64)

    # Layout mismatch: single-top-dir descriptor stored at flat archive root
    bad_layout_tar = tmp_path / "bad-layout.tar.gz"
    with tarfile.open(bad_layout_tar, "w:gz") as tar:
        info = tarfile.TarInfo("scanner.json")
        info.size = len(raw)
        tar.addfile(info, io.BytesIO(raw))
    with pytest.raises(ValueError, match="archiveLayout='single-top-dir'"):
        verify_descriptor_source(bad_layout_tar)

    # Multiple top-level directories violate single-top-dir layout
    multi_top_tar = tmp_path / "multi-top.tar.gz"
    with tarfile.open(multi_top_tar, "w:gz") as tar:
        info1 = tarfile.TarInfo("degibbs-0.5.20261219-linux-x64/scanner.json")
        info1.size = len(raw)
        tar.addfile(info1, io.BytesIO(raw))
        info2 = tarfile.TarInfo("extra_dir/file.txt")
        info2.size = 2
        tar.addfile(info2, io.BytesIO(b"hi"))
    with pytest.raises(ValueError, match="single top-level directory"):
        verify_descriptor_source(multi_top_tar)

    # Leading / or ../ paths must be rejected (never silently stripped)
    for bad_name, match in [
        ("/degibbs/scanner.json", "absolute path"),
        ("../degibbs/scanner.json", "escapes root"),
    ]:
        bad_path_tar = tmp_path / f"bad-{abs(hash(bad_name))}.tar.gz"
        with tarfile.open(bad_path_tar, "w:gz") as tar:
            info = tarfile.TarInfo(bad_name)
            info.size = len(raw)
            tar.addfile(info, io.BytesIO(raw))
        with pytest.raises(ValueError, match=match):
            verify_descriptor_source(bad_path_tar)


def test_github_release_asset_scanner_descriptor_tracks_version_bump(monkeypatch):
    new_version = "0.6.20261231"
    desc = _degibbs_descriptor(version=new_version)
    raw_desc = webapp.canonical_json_bytes(desc)
    expected_desc_sha = hashlib.sha256(raw_desc).hexdigest()

    tar_buf = io.BytesIO()
    with tarfile.open(fileobj=tar_buf, mode="w:gz") as tar:
        info = tarfile.TarInfo(f"degibbs-{new_version}-linux-x64/scanner.json")
        info.size = len(raw_desc)
        tar.addfile(info, io.BytesIO(raw_desc))
    archive_bytes = tar_buf.getvalue()
    expected_archive_sha = hashlib.sha256(archive_bytes).hexdigest()

    class FakeResp:
        def __init__(self, *, json_data=None, body=b"", url="https://github.com/test"):
            self._json = json_data
            self._body = body
            self.url = url
            self.headers = {}

        def raise_for_status(self):
            return None

        def json(self):
            return self._json

        def iter_content(self, _chunk_size):
            yield self._body

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return False

    class FakeSession:
        def get(self, url, **_kwargs):
            if "/releases/tags/" in url:
                return FakeResp(
                    json_data={
                        "tag_name": f"degibbs-v{new_version}",
                        "draft": False,
                        "prerelease": False,
                        "assets": [
                            {
                                "name": f"degibbs-{new_version}-linux-x64.tar.gz",
                                "size": len(archive_bytes),
                                "digest": f"sha256:{expected_archive_sha}",
                                "state": "uploaded",
                            }
                        ],
                    },
                    url=url,
                )
            return FakeResp(body=archive_bytes, url=url)

    monkeypatch.setattr(
        update_bundles,
        "latest_version",
        lambda *_a, **_kw: SimpleNamespace(
            version=new_version,
            tag=f"degibbs-v{new_version}",
            url=f"https://github.com/neurodesk/webapps/releases/tag/degibbs-v{new_version}",
        ),
    )

    obs = update_bundles._github_release_asset(
        {
            "method": "github_release_asset",
            "repo": "neurodesk/webapps",
            "asset": "degibbs-{version}-linux-x64.tar.gz",
            "version_regex": r"degibbs-v(?P<version>\d+\.\d+\.\d+)",
            "scanner_descriptor": True,
        },
        FakeSession(),
        FakeSession(),
    )
    assert obs.version == new_version
    assert obs.metadata["sha256"] == expected_archive_sha
    assert obs.metadata["scanner_descriptor_sha256"] == expected_desc_sha


# ---------------------------------------------------------------------------
# 2. Independent MRD <-> NIfTI geometry & H2/H3 coherence tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("left_handed", [False, True])
@pytest.mark.parametrize("partial_meta", [False, True])
def test_oblique_shuffled_2d_slice_stack_preserves_handedness(
    left_handed: bool, partial_meta: bool
):
    rng = np.random.default_rng(42)
    vol = rng.integers(10, 500, size=(14, 10, 6), dtype=np.int16)
    vol[1, 2, 0] = 900
    vol[12, 8, 5] = 999
    affine = _oblique_affine(left_handed=left_handed)

    mrd_slices = _slice_volume_to_mrd(vol, affine, partial_direction_meta=partial_meta)
    shuffled = [mrd_slices[i] for i in [4, 1, 5, 0, 3, 2]]

    prepared = webapp.mrd_images_to_volume(shuffled, mrd_mod=FAKE_MRD)
    assert not prepared.is_explicit_3d
    assert prepared.volume_xyz.shape == vol.shape
    assert np.allclose(prepared.affine, affine, atol=1e-4)
    assert np.sign(np.linalg.det(prepared.affine[:3, :3])) == np.sign(
        np.linalg.det(affine[:3, :3])
    )
    assert np.array_equal(prepared.volume_xyz, vol.astype(np.float32))


@pytest.mark.parametrize("left_handed", [False, True])
@pytest.mark.parametrize("partial_meta", [False, True])
def test_explicit_3d_mrd_volume_preserves_handedness_with_partial_meta(
    left_handed: bool, partial_meta: bool
):
    rng = np.random.default_rng(11)
    vol = rng.integers(0, 800, size=(12, 9, 5), dtype=np.int16)
    vol[2, 7, 4] = 1234
    affine = _oblique_affine(left_handed=left_handed)

    im3d = _pack_explicit_3d_mrd(vol, affine, partial_direction_meta=partial_meta)
    prepared = webapp.mrd_images_to_volume([im3d], mrd_mod=FAKE_MRD)
    assert prepared.is_explicit_3d
    assert prepared.volume_xyz.shape == vol.shape
    assert np.allclose(prepared.affine, affine, atol=1e-4)
    assert np.sign(np.linalg.det(prepared.affine[:3, :3])) == np.sign(
        np.linalg.det(affine[:3, :3])
    )
    assert np.array_equal(prepared.volume_xyz, vol.astype(np.float32))


def test_irreconcilable_and_nonfinite_direction_metadata_is_rejected():
    vol = np.ones((8, 6, 3), dtype=np.int16)
    im = _pack_explicit_3d_mrd(vol, _oblique_affine())
    meta = FakeMeta.deserialize(im.attribute_string)
    h = im.getHead()
    meta["ImageRowDir"] = [float(x) for x in h.slice_dir]
    meta["ImageColumnDir"] = [float(x) for x in h.phase_dir]
    im.attribute_string = meta.serialize()
    with pytest.raises(ValueError, match="irreconcilable"):
        webapp.mrd_images_to_volume([im], mrd_mod=FAKE_MRD)

    # Non-finite header.slice_dir must be rejected, NEVER fall back to cross product
    im_nan = _pack_explicit_3d_mrd(vol, _oblique_affine(left_handed=True))
    h_nan = im_nan.getHead()
    h_nan.slice_dir[:] = (np.nan, 0.0, 1.0)
    im_nan.setHead(h_nan)
    with pytest.raises(ValueError, match="non-finite"):
        webapp.mrd_images_to_volume([im_nan], mrd_mod=FAKE_MRD)

    # Non-finite ImageSliceNormDir metadata must also be rejected
    im_meta_nan = _pack_explicit_3d_mrd(vol, _oblique_affine(left_handed=True))
    meta_nan = FakeMeta.deserialize(im_meta_nan.attribute_string)
    meta_nan["ImageSliceNormDir"] = ["nan", "0", "1"]
    im_meta_nan.attribute_string = meta_nan.serialize()
    with pytest.raises(ValueError, match="Non-finite"):
        webapp.mrd_images_to_volume([im_meta_nan], mrd_mod=FAKE_MRD)

    # Explicitly blank ImageSliceNormDir or degenerate tiny header.slice_dir must fail
    im_blank = _pack_explicit_3d_mrd(vol, _oblique_affine(left_handed=True))
    meta_blank = FakeMeta.deserialize(im_blank.attribute_string)
    meta_blank["ImageSliceNormDir"] = "   "
    im_blank.attribute_string = meta_blank.serialize()
    with pytest.raises(ValueError, match="invalid-shape"):
        webapp.mrd_images_to_volume([im_blank], mrd_mod=FAKE_MRD)

    im_tiny = _pack_explicit_3d_mrd(vol, _oblique_affine(left_handed=True))
    h_tiny = im_tiny.getHead()
    h_tiny.slice_dir[:] = (1e-12, 0.0, 0.0)
    im_tiny.setHead(h_tiny)
    with pytest.raises(ValueError, match="degenerate"):
        webapp.mrd_images_to_volume([im_tiny], mrd_mod=FAKE_MRD)


def test_geometry_rejects_duplicate_and_irregular_slices():
    vol = np.ones((8, 6, 4), dtype=np.int16)
    affine = _oblique_affine()
    slices = _slice_volume_to_mrd(vol, affine)

    dup = copy.deepcopy(slices)
    h = dup[2].getHead()
    h.position[:] = dup[1].getHead().position
    dup[2].setHead(h)
    with pytest.raises(ValueError, match="duplicate"):
        webapp.mrd_images_to_volume(dup, mrd_mod=FAKE_MRD)

    irreg = copy.deepcopy(slices)
    h = irreg[3].getHead()
    h.position[:] = h.position + h.slice_dir * 5.0
    irreg[3].setHead(h)
    with pytest.raises(ValueError, match="irregular slice spacing"):
        webapp.mrd_images_to_volume(irreg, mrd_mod=FAKE_MRD)


def test_rejects_conflicting_series_uids_mixed_dtypes_and_inconsistent_rescale():
    vol = np.full((8, 6, 3), 100, dtype=np.uint16)
    affine = _oblique_affine()

    # Different SeriesInstanceUID on slice 2
    diff_uid = _slice_volume_to_mrd(vol, affine)
    meta2 = FakeMeta.deserialize(diff_uid[2].attribute_string)
    meta2["SeriesInstanceUID"] = "9.9.9.9"
    diff_uid[2].attribute_string = meta2.serialize()
    with pytest.raises(ValueError, match="conflicting source groups"):
        webapp.mrd_images_to_volume(diff_uid, mrd_mod=FAKE_MRD)

    # Different measurement_uid on slice 1
    diff_meas = _slice_volume_to_mrd(vol, affine)
    h1 = diff_meas[1].getHead()
    h1.measurement_uid = 999
    diff_meas[1].setHead(h1)
    with pytest.raises(ValueError, match="conflicting source groups"):
        webapp.mrd_images_to_volume(diff_meas, mrd_mod=FAKE_MRD)

    # Mixed pixel dtype (uint16 + float32)
    mixed_dtype = _slice_volume_to_mrd(vol, affine)
    mixed_dtype[1].data = mixed_dtype[1].data.astype(np.float32)
    with pytest.raises(ValueError, match="incompatible pixel dtypes"):
        webapp.mrd_images_to_volume(mixed_dtype, mrd_mod=FAKE_MRD)

    # Inconsistent RescaleSlope across slices
    bad_cal = _slice_volume_to_mrd(vol, affine)
    m1 = FakeMeta.deserialize(bad_cal[1].attribute_string)
    m1["RescaleSlope"] = "5.0"
    bad_cal[1].attribute_string = m1.serialize()
    with pytest.raises(ValueError, match="Inconsistent intensity calibration"):
        webapp.mrd_images_to_volume(bad_cal, mrd_mod=FAKE_MRD)


# ---------------------------------------------------------------------------
# 3. H4 / M8 numeric clamping, fractional label & post-conversion nonzero checks
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("source_dtype", "overflow_val", "expected_max"),
    [
        (np.uint16, 1e9, 65535),
        (np.uint32, 1e12, 4294967295),
        (np.int32, 1e12, 2147483647),
    ],
)
def test_integer_upper_bound_clamping_never_wraps(
    source_dtype, overflow_val, expected_max
):
    data = np.array([[[-50.0, overflow_val]]], dtype=np.float64)
    cast, _ = webapp._cast_for_delivery(data, "source-image", np.dtype(source_dtype))
    assert cast.dtype == np.dtype(source_dtype)
    assert int(cast[0, 0, 1]) == expected_max
    assert int(cast[0, 0, 0]) == (
        0 if np.issubdtype(source_dtype, np.unsignedinteger) else -50
    )


def test_label_delivery_rejects_fractional_probabilities_and_sets_windowing():
    vol = np.zeros((8, 6, 3), dtype=np.float64)
    vol[2:5, 2:4, 1] = 3.0
    affine = _oblique_affine()
    prepared = webapp.mrd_images_to_volume(
        _slice_volume_to_mrd(vol.astype(np.int16), affine), mrd_mod=FAKE_MRD
    )
    processing = webapp.openrecon_metadata.processing_metadata(
        "TestSeg", str(_MACRO_PATH), {}
    )
    derived = webapp.build_derived_series(
        vol,
        prepared,
        series_index=9,
        suffix="_labels",
        product="OR_TEST_SEG",
        delivery="source-label",
        software_tag="TestSeg",
        comment="RESEARCH ONLY",
        processing=processing,
        mrd_mod=FAKE_MRD,
    )
    meta = FakeMeta.deserialize(derived[0].attribute_string)
    assert "RescaleSlope" not in meta
    assert "RescaleIntercept" not in meta
    assert meta["WindowWidth"] == "4"
    assert meta["WindowCenter"] == "2.0"
    assert meta["ImageType"] == "DERIVED\\PRIMARY\\M\\OR_TEST_SEG"
    assert derived[0].data.dtype == np.int16

    # Fractional probability map must be rejected instead of silently rounded
    probs = np.full((8, 6, 3), 0.42, dtype=np.float64)
    with pytest.raises(ValueError, match="non-integral"):
        webapp.build_derived_series(
            probs,
            prepared,
            series_index=10,
            suffix="_labels",
            product="OR_TEST_SEG",
            delivery="source-label",
            software_tag="TestSeg",
            comment="RESEARCH ONLY",
            processing=processing,
            mrd_mod=FAKE_MRD,
        )


def test_float32_narrowing_overflow_and_uint32_input_precision():
    # Huge finite float64 overflows float32 -> must be rejected
    huge = np.array([[[1e100]]], dtype=np.float64)
    with pytest.raises(ValueError, match="overflows target float32"):
        webapp._cast_for_delivery(huge, "source-image", np.dtype(np.float32))

    # uint32 values above 2^24 preserve exact precision through input volume assembly
    vol = np.full((8, 6, 3), 20000001, dtype=np.uint32)
    prepared = webapp.mrd_images_to_volume(
        _slice_volume_to_mrd(vol, _oblique_affine()), mrd_mod=FAKE_MRD
    )
    assert prepared.volume_xyz.dtype == np.float64
    assert int(prepared.volume_xyz[0, 0, 0]) == 20000001


def test_post_conversion_all_zero_unsigned_output_is_rejected():
    src = np.full((8, 6, 3), 100, dtype=np.uint16)
    prepared = webapp.mrd_images_to_volume(
        _slice_volume_to_mrd(src, _oblique_affine()), mrd_mod=FAKE_MRD
    )
    processing = webapp.openrecon_metadata.processing_metadata(
        "Degibbs", str(_MACRO_PATH), {}
    )
    # Nonzero in float (-0.4), but clamps/rounds to all zeros in uint16!
    all_neg = np.full((8, 6, 3), -0.4, dtype=np.float64)
    with pytest.raises(ValueError, match="all zeros after conversion"):
        webapp.build_derived_series(
            all_neg,
            prepared,
            series_index=9,
            suffix="_degibbs",
            product="OR_DEGIBBS",
            delivery="source-image",
            software_tag="Degibbs",
            comment="RESEARCH ONLY",
            processing=processing,
            require_nonzero_voxels=True,
            mrd_mod=FAKE_MRD,
        )


def _decoded(quantized) -> np.ndarray:
    # Decode from the serialized decimal strings, as a DICOM reader would.
    meta: dict[str, str] = {}
    webapp.qmr.stamp_quantitative_meta(meta, quantized)
    assert all(
        len(meta[key]) <= 16
        for key in ("RescaleSlope", "RescaleIntercept", "WindowCenter", "WindowWidth")
    )
    return quantized.codes * float(meta["RescaleSlope"]) + float(
        meta["RescaleIntercept"]
    )


@pytest.mark.parametrize(
    "low, high",
    [(0.0, 5873.4), (0.0, 3.1e-3), (-412.0, 180.0), (-0.02, 1.7), (0.0, 7e7)],
)
def test_quantitative_scaling_recovers_physical_values(low: float, high: float):
    data = np.random.default_rng(1).uniform(low, high, size=(12, 10, 6))
    data[0, 0, 0], data[1, 0, 0], data[2, 0, 0] = 0.0, low, high
    quantized = webapp.qmr.quantize_quantitative_map(data, unit="ms")
    decoded = _decoded(quantized)

    assert quantized.codes.dtype == np.uint16
    assert quantized.codes.max() <= 4095
    assert np.max(np.abs(decoded - data)) <= quantized.slope * 0.5001
    # At most 0.1 % coarser than the best possible scale, and zero is exact.
    levels = 2047 if low < 0 else 4095
    assert quantized.slope <= max(-low, high) / levels * 1.0011
    assert decoded[0, 0, 0] == 0.0
    assert quantized.clipped_voxels == quantized.nonfinite_voxels == 0


def test_quantitative_fixed_range_saturates_and_counts_invalid_voxels():
    data = np.full((8, 6, 3), 45.0)
    data[0, 0, 0] = 1e9
    data[1, 0, 0] = -3.0
    data[2, 0, 0] = np.nan
    data[3, 0, 0] = np.inf
    quantized = webapp.qmr.quantize_quantitative_map(
        data, unit="ms", valid_range=(0.0, 2000.0), window=(60.0, 120.0)
    )
    decoded = _decoded(quantized)
    assert decoded[0, 0, 0] == pytest.approx(2000.0, abs=quantized.slope)
    assert decoded[1, 0, 0] == decoded[2, 0, 0] == decoded[3, 0, 0] == 0.0
    assert decoded[4, 0, 0] == pytest.approx(45.0, abs=quantized.slope / 2)
    assert (quantized.clipped_voxels, quantized.nonfinite_voxels) == (2, 2)
    # A fixed range gives the same scale whatever the data.
    other = webapp.qmr.quantize_quantitative_map(
        np.full((8, 6, 3), 3.0), valid_range=(0.0, 2000.0)
    )
    assert other.slope == quantized.slope

    with pytest.raises(ValueError, match="no finite voxels"):
        webapp.qmr.quantize_quantitative_map(np.full((4, 4, 2), np.nan))


def test_quantitative_profile_outputs_are_validated():
    desc = _degibbs_descriptor()
    desc["outputs"][0]["encoding"] = "quantitative-map"
    profile = _degibbs_profile()
    out = profile["outputs"][0]
    with pytest.raises(ValueError, match="requires intensity-image encoding"):
        webapp.validate_profile(profile, desc)
    out["valid_range"] = [0, 100]
    with pytest.raises(ValueError, match="only apply to"):
        webapp.validate_profile(profile, desc)
    out["delivery"] = "source-quantitative"
    webapp.validate_profile(profile, desc)
    for key, bad in (
        ("valid_range", [10, 100]),
        ("valid_range", [0, float("inf")]),
        ("window", [50, 0]),
        ("unit", ""),
    ):
        broken = copy.deepcopy(profile)
        broken["outputs"][0][key] = bad
        with pytest.raises(ValueError, match=key):
            webapp.validate_profile(broken, desc)
    desc["outputs"][0]["encoding"] = "label-map"
    with pytest.raises(ValueError, match="requires quantitative-map"):
        webapp.validate_profile(profile, desc)


# ---------------------------------------------------------------------------
# 4. End-to-end process_profile(), H5 privacy, M2 output_file, M5 timeout, M6 report
# ---------------------------------------------------------------------------


def test_process_profile_intensity_round_trip_privacy_and_provenance(
    tmp_path: Path, monkeypatch
):
    install_dir = tmp_path / "opt_degibbs"
    desc = _degibbs_descriptor()
    cli_code = """
import json, os, stat, sys
from pathlib import Path
import nibabel as nib
import numpy as np

inp, out_dir = Path(sys.argv[1]), Path(sys.argv[2])
report = Path(sys.argv[sys.argv.index("--report") + 1])
axes = sys.argv[sys.argv.index("--axes") + 1]
assert axes == "0,1", axes
# Verify H5: transaction directory and subdirs are private (0700)
run_mode = stat.S_IMODE(os.stat(report.parent).st_mode)
assert run_mode == 0o700, oct(run_mode)
img = nib.load(str(inp))
data = np.asarray(img.dataobj, dtype=np.float32) - 50.0
out_path = out_dir / "input_desc-degibbs.nii.gz"
nib.save(nib.Nifti1Image(data, img.affine), str(out_path))
report.write_text(json.dumps({
    "schemaVersion": 1,
    "app": "degibbs",
    "operation": "degibbs",
    "artifacts": [{"role": "image", "path": str(out_path)}],
    "metrics": {"axes": axes},
}), encoding="utf-8")
"""
    _, digest = _install_fake_cli(install_dir, desc, cli_code)
    monkeypatch.setenv("OPENRECON_SOFTWARE_VERSION", "0.5.20261219")
    monkeypatch.setenv("OPENRECON_CONTAINER_VERSION", "0.5.20261219")
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", digest)
    _patch_validate_for_tmp(monkeypatch)
    profile_path = _write_test_profile(tmp_path, install_dir)

    vol = np.full((10, 8, 4), 20, dtype=np.uint16)
    vol[5, 4, 2] = 500
    conn = RecordingConnection(
        _slice_volume_to_mrd(vol, _oblique_affine(), series_index=2)
    )

    webapp.process_profile(
        conn,
        {"parameters": {"sendoriginal": True}},
        None,
        profile_path,
        mrd_mod=FAKE_MRD,
    )

    assert conn.closed
    assert not any(level == "ERROR" for level, _ in conn.logs), conn.logs
    assert len(conn.batches) == 2

    originals, derived = conn.batches
    assert originals[0].image_series_index < derived[0].image_series_index
    out_vol = np.stack([im.data[0, 0].T for im in derived], axis=2)
    assert out_vol.dtype == np.uint16
    assert int(out_vol[0, 0, 0]) == 0
    assert int(out_vol[5, 4, 2]) == 450

    dmeta = FakeMeta.deserialize(derived[0].attribute_string)
    assert dmeta["ImageType"] == "DERIVED\\PRIMARY\\M\\OR_DEGIBBS"
    params = json.loads(dmeta["OpenReconParameters"])
    assert params["scanner_descriptor_sha256"] == digest
    assert len(params["openrecon_webapp_sha256"]) == 64
    assert len(params["openrecon_profile_sha256"]) == 64
    assert not list((tmp_path / "work").glob("*"))


def test_process_profile_delivers_signed_quantitative_map(tmp_path: Path, monkeypatch):
    install_dir = tmp_path / "opt_degibbs"
    desc = _degibbs_descriptor()
    desc["outputs"][0].update(encoding="quantitative-map", ucumUnit="Hz")
    cli_code = """
import json, sys
from pathlib import Path
import nibabel as nib
import numpy as np

inp, out_dir = Path(sys.argv[1]), Path(sys.argv[2])
report = Path(sys.argv[sys.argv.index("--report") + 1])
img = nib.load(str(inp))
data = np.asarray(img.dataobj, dtype=np.float32) - 50.0
data[0, 0, 0] = np.nan
out_path = out_dir / "b0.nii.gz"
nib.save(nib.Nifti1Image(data, img.affine), str(out_path))
report.write_text(json.dumps({
    "schemaVersion": 1, "app": "degibbs", "operation": "degibbs",
    "artifacts": [{"role": "image", "path": str(out_path)}],
}), encoding="utf-8")
"""
    _, digest = _install_fake_cli(install_dir, desc, cli_code)
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", digest)
    _patch_validate_for_tmp(monkeypatch)
    profile = _degibbs_profile()
    profile["outputs"][0]["delivery"] = "source-quantitative"
    profile_path = _write_test_profile(tmp_path, install_dir, base_profile=profile)

    vol = np.random.default_rng(2).integers(0, 400, (10, 8, 4)).astype(np.uint16)
    conn = RecordingConnection(_slice_volume_to_mrd(vol, _oblique_affine()))
    webapp.process_profile(conn, {}, None, profile_path, mrd_mod=FAKE_MRD)

    assert not any(level == "ERROR" for level, _ in conn.logs), conn.logs
    originals, derived = conn.batches
    # The source calibration stays on the originals and is replaced on the map.
    assert FakeMeta.deserialize(originals[0].attribute_string)["RescaleSlope"] == "2.0"
    meta = FakeMeta.deserialize(derived[0].attribute_string)
    stored = np.stack([im.data[0, 0].T for im in derived], axis=2)
    decoded = stored * float(meta["RescaleSlope"]) + float(meta["RescaleIntercept"])
    expected = vol.astype(float) - 50.0
    expected[0, 0, 0] = 0.0
    assert np.max(np.abs(decoded - expected)) <= float(meta["RescaleSlope"]) * 0.5001
    assert meta["RescaleType"] == meta["OpenReconUnits"] == "Hz"
    assert meta["OpenReconNonfiniteVoxels"] == "1"
    assert "Hz" in meta["ImageComments"]
    params = json.loads(meta["OpenReconParameters"])
    assert len(params["openrecon_helpers_sha256"]["qmr"]) == 64


def test_process_profile_supports_output_file_descriptors(tmp_path: Path, monkeypatch):
    desc = _degibbs_descriptor()
    desc["app"] = "niimath"
    desc["operation"] = "filter"
    desc["executable"] = "niimath"
    desc["options"] = []
    desc["invocation"]["args"] = [
        "{input:image}",
        "-s",
        "1",
        "{output_file}",
        "--report",
        "{report}",
    ]
    desc["invocation"]["optionalArgs"] = {}
    desc["invocation"]["optionArgs"] = {}

    cli_code = """
import json, os, sys
from pathlib import Path
import nibabel as nib

assert os.environ["SLURM_CPUS_PER_TASK"] == "3"
inp = Path(sys.argv[1])
out_file = Path(sys.argv[4])
report = Path(sys.argv[sys.argv.index("--report") + 1])
img = nib.load(str(inp))
nib.save(img, str(out_file))
report.write_text(json.dumps({
    "schemaVersion": 1,
    "app": "niimath",
    "operation": "filter",
    "artifacts": [{"role": "image", "path": str(out_file)}],
}), encoding="utf-8")
"""
    install_dir = tmp_path / "opt_niimath"
    _, digest = _install_fake_cli(install_dir, desc, cli_code)
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", digest)
    _patch_validate_for_tmp(monkeypatch)

    base = _degibbs_profile()
    base["app"] = "niimath"
    base["operation"] = "filter"
    base["config_id"] = "niimath"
    base["software_name"] = "NiiMath"
    base["options"] = {}
    base["runtime"]["threads"] = 3
    profile_path = _write_test_profile(tmp_path, install_dir, base_profile=base)

    vol = np.full((8, 6, 3), 120, dtype=np.int16)
    conn = RecordingConnection(_slice_volume_to_mrd(vol, _oblique_affine()))
    webapp.process_profile(
        conn,
        {"parameters": {"sendoriginal": False}},
        None,
        profile_path,
        mrd_mod=FAKE_MRD,
    )
    assert conn.closed
    assert not any(level == "ERROR" for level, _ in conn.logs), conn.logs
    assert len(conn.batches) == 1
    assert len(conn.batches[0]) == 3


def test_originals_are_delivered_before_cli_failure_and_timeout_kills_process_group(
    tmp_path: Path, monkeypatch
):
    install_dir = tmp_path / "opt_timeout"
    desc = _degibbs_descriptor()
    pid_file = tmp_path / "grandchild.pid"
    cli_code = f"""
import subprocess, sys, time
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
with open({str(pid_file)!r}, "w", encoding="utf-8") as fh:
    fh.write(str(child.pid))
time.sleep(60)
"""
    _, digest = _install_fake_cli(install_dir, desc, cli_code)
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", digest)
    _patch_validate_for_tmp(monkeypatch)

    base = _degibbs_profile()
    base["runtime"]["timeout_seconds"] = 1
    profile_path = _write_test_profile(tmp_path, install_dir, base_profile=base)

    vol = np.full((8, 6, 3), 100, dtype=np.int16)
    conn = RecordingConnection(_slice_volume_to_mrd(vol, _oblique_affine()))
    webapp.process_profile(
        conn,
        {"parameters": {"sendoriginal": True}},
        None,
        profile_path,
        mrd_mod=FAKE_MRD,
    )

    assert conn.closed
    # Originals were sent BEFORE the timed-out CLI ran
    assert len(conn.batches) == 1
    assert any(level == "ERROR" and "timed out" in msg for level, msg in conn.logs)
    assert not list((tmp_path / "work").glob("*"))
    if pid_file.is_file() and os.name == "posix":
        grandchild_pid = int(pid_file.read_text(encoding="utf-8").strip())
        with pytest.raises(ProcessLookupError):
            os.kill(grandchild_pid, 0)


def test_report_containment_rejects_symlinks_traversal_and_non_nifti(tmp_path: Path):
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    outside = tmp_path / "secret.nii.gz"
    outside.write_bytes(b"outside")
    inside_txt = out_dir / "not_a_nifti.txt"
    inside_txt.write_bytes(b"text")
    report = tmp_path / "report.json"

    # Symlinked report must fail
    real_report = tmp_path / "real_report.json"
    real_report.write_text("{}", encoding="utf-8")
    report.symlink_to(real_report)
    with pytest.raises(webapp.WebappCliError, match="not a symlink"):
        webapp.resolve_report_artifacts(
            report,
            out_dir,
            expected_app="degibbs",
            expected_operation="degibbs",
            requested_roles=["image"],
        )
    report.unlink()

    # Path traversal must fail
    report.write_text(
        json.dumps(
            {
                "schemaVersion": 1,
                "app": "degibbs",
                "operation": "degibbs",
                "artifacts": [{"role": "image", "path": "../secret.nii.gz"}],
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(webapp.WebappCliError, match="escapes output directory"):
        webapp.resolve_report_artifacts(
            report,
            out_dir,
            expected_app="degibbs",
            expected_operation="degibbs",
            requested_roles=["image"],
        )

    # Non-NIfTI file extension must fail
    report.write_text(
        json.dumps(
            {
                "schemaVersion": 1,
                "app": "degibbs",
                "operation": "degibbs",
                "artifacts": [{"role": "image", "path": str(inside_txt)}],
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(webapp.WebappCliError, match="must be a NIfTI file"):
        webapp.resolve_report_artifacts(
            report,
            out_dir,
            expected_app="degibbs",
            expected_operation="degibbs",
            requested_roles=["image"],
        )


def test_dynamic_series_description_truncation_for_long_software_names():
    vol = np.ones((8, 6, 3), dtype=np.int16)
    im = _slice_volume_to_mrd(vol, _oblique_affine(), description="A" * 60)[0]
    desc = webapp._derived_description(
        im, "_corrected", FAKE_MRD, "VeryLongSoftwareName2026"
    )
    assert len(f"{desc}_VeryLongSoftwareName2026") <= 64


# ---------------------------------------------------------------------------
# 5. Signed catalog verification, M1/M3 audit & M7 check_recipes integration
# ---------------------------------------------------------------------------


def test_signed_scanner_catalog_verification_and_protected_tier_audit():
    desc = _degibbs_descriptor()
    digest = webapp.descriptor_sha256(desc)
    protected_desc = copy.deepcopy(desc)
    protected_desc["app"] = "synthseg"
    protected_desc["operation"] = "segment"

    catalog = {
        "schemaVersion": 1,
        "repository": "neurodesk/webapps",
        "keyId": "neurodesk-scanner-2026",
        "apps": {
            "degibbs": {
                "app": "degibbs",
                "displayName": "Degibbs",
                "description": desc["description"],
                "archives": [
                    {
                        "target": "linux-x64",
                        "version": desc["version"],
                        "url": "https://example.org/degibbs.tar.gz",
                        "sha256": "a" * 64,
                        "bytes": 47857702,
                        "modelsIncluded": True,
                        "descriptorSha256": digest,
                        "descriptor": desc,
                    }
                ],
            },
            "synthseg": {
                "app": "synthseg",
                "displayName": "SynthSeg",
                "description": "Brain segmentation",
                "archives": [
                    {
                        "target": "linux-x64",
                        "version": protected_desc["version"],
                        "url": "https://example.org/synthseg.tar.gz",
                        "sha256": "b" * 64,
                        "bytes": 109000000,
                        "modelsIncluded": True,
                        "descriptorSha256": webapp.descriptor_sha256(protected_desc),
                        "descriptor": protected_desc,
                    }
                ],
            },
        },
    }

    priv = Ed25519PrivateKey.generate()
    pub_pem = priv.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    sig_bytes = priv.sign(webapp.canonical_json_bytes(catalog))
    sig_record = {
        "schemaVersion": 1,
        "algorithm": "ed25519",
        "keyId": "neurodesk-scanner-2026",
        "signature": base64.b64encode(sig_bytes).decode("ascii"),
    }

    verify_signed_scanner_catalog(
        catalog, sig_record, pub_pem, expected_key_id="neurodesk-scanner-2026"
    )

    # Empty keyId must fail
    empty_key_cat = copy.deepcopy(catalog)
    empty_key_cat["keyId"] = ""
    empty_sig = {**sig_record, "keyId": ""}
    with pytest.raises(ValueError, match="non-empty"):
        verify_signed_scanner_catalog(empty_key_cat, empty_sig, pub_pem)

    # M1: Protected bespoke apps are separated out of tier_a
    report = audit_scanner_catalog(
        catalog, repo_root=REPO_ROOT, signature_verified=True
    )
    assert report["signature_verified"] is True
    assert [item["app"] for item in report["tier_a"]] == ["degibbs"]
    assert report["tier_a"][0]["eligible_for_onboarding"] is True
    assert [item["app"] for item in report["protected_bespoke"]] == ["synthseg"]
    assert report["protected_bespoke"][0]["eligible_for_onboarding"] is False


def test_committed_openrecon_webapp_profiles_match_labels_and_check_recipes_catches_drift(
    tmp_path: Path,
):
    assert check_recipe_profiles(REPO_ROOT) == []

    # Create a minimal scratch recipe using macros/openrecon_webapp without
    # openrecon_profile.json: check_recipes must fail on openrecon-webapp.
    scratch_root = tmp_path / "repo"
    recipe_dir = scratch_root / "recipes" / "degibbs"
    recipe_dir.mkdir(parents=True)
    (scratch_root / "macros").symlink_to(REPO_ROOT / "macros")
    (scratch_root / "recipes" / "OpenReconSchema_1.1.0.json").symlink_to(
        REPO_ROOT / "recipes" / "OpenReconSchema_1.1.0.json"
    )
    (recipe_dir / "build.yaml").write_text(
        """name: degibbs
version: "0.5.20261219"
copyright:
  - license: MPL-2.0
    url: https://example.org/license
architectures:
  - x86_64
categories:
  - image reconstruction
domains:
  - neuroimaging
icon: "data:image/svg+xml;base64,PHN2Zy8+"
build:
  kind: neurodocker
  base-image: ubuntu:22.04
  pkg-manager: apt
  directives:
    - include: macros/openrecon/neurodocker.yaml
    - include: macros/openrecon_webapp/neurodocker.yaml
    - environment:
        OPENRECON_DESCRIPTOR_SHA256: "4f7496e7df027a6875e0c6649e0a03b99f7216dccd03b33e673a927ef13b4e43"
""",
        encoding="utf-8",
    )
    (recipe_dir / "degibbs.py").write_text(
        "def process(connection, config, metadata):\n    pass\n",
        encoding="utf-8",
    )
    (recipe_dir / "OpenReconLabel.json").write_text(
        json.dumps(render_openrecon_label(_degibbs_profile()), indent=2) + "\n",
        encoding="utf-8",
    )

    with mock.patch(
        "workflows.check_recipes.write_build_files", return_value=(None, Path("df"))
    ):
        rep = check_recipes(scratch_root, ["degibbs"], output_root=tmp_path / "out")
    assert any(
        f.check == "openrecon-webapp" and "missing openrecon_profile.json" in f.message
        for f in rep.failures
    ), rep.failures

    # Malformed committed OpenReconLabel.json must record a per-recipe failure without aborting batch
    (recipe_dir / "openrecon_profile.json").write_text(
        json.dumps(_degibbs_profile(), indent=2) + "\n", encoding="utf-8"
    )
    (recipe_dir / "OpenReconLabel.json").write_text("{bad json", encoding="utf-8")
    with mock.patch(
        "workflows.check_recipes.write_build_files", return_value=(None, Path("df"))
    ):
        rep_bad = check_recipes(scratch_root, ["degibbs"], output_root=tmp_path / "out")
    assert any(f.check == "openrecon-webapp" for f in rep_bad.failures), (
        rep_bad.failures
    )


def test_profile_parameter_cap_is_enforced():
    profile = _degibbs_profile()
    profile["options"] = {
        f"opt{i}": {
            "expose": {
                "id": f"p{i}",
                "label": f"Param {i}",
                "type": "boolean",
                "default": False,
            }
        }
        for i in range(13)
    }
    with pytest.raises(ValueError, match="maximum is 14"):
        render_openrecon_label(profile)


# ---------------------------------------------------------------------------
# Resampled nifti-grid and QC-report deliveries (grid_qc.py)
# ---------------------------------------------------------------------------

_GRID_CLI = """
import json, sys
from pathlib import Path
import nibabel as nib
import numpy as np

src = nib.load(sys.argv[1])
out_dir = Path(sys.argv[2])
report = Path(sys.argv[sys.argv.index("--report") + 1])
spacing = np.linalg.norm(src.affine[:3, :3], axis=0)
low = src.affine @ np.array([-0.5, -0.5, -0.5, 1.0])
shape = np.maximum(2, np.rint(np.array(src.shape) * spacing)).astype(int)
affine = np.eye(4)
affine[:3, :3] = src.affine[:3, :3] / spacing
affine[:3, 3] = low[:3] + affine[:3, :3] @ np.array([0.5, 0.5, 0.5])
data = np.random.default_rng(7).random(shape) * 128.0
np.save(Path(sys.argv[0]).with_name("expected.npy"), data.astype(np.float32))
nib.save(nib.Nifti1Image(data.astype(np.float32), affine), out_dir / "synth.nii.gz")
labels = (data > 100).astype(np.uint8) * 3
nib.save(nib.Nifti1Image(labels, affine), out_dir / "labels.nii.gz")
(out_dir / "qc.json").write_text(json.dumps({
    "volume_ml": 12.5, "source": sys.argv[1], "lesions": [{"id": 1, "ml": 0.25}],
}), encoding="utf-8")
report.write_text(json.dumps({
    "schemaVersion": 1, "app": "degibbs", "operation": "degibbs",
    "artifacts": [
        {"role": "image", "path": str(out_dir / "synth.nii.gz")},
        {"role": "labels", "path": str(out_dir / "labels.nii.gz")},
        {"role": "qc", "path": str(out_dir / "qc.json")},
    ],
}), encoding="utf-8")
"""


def _grid_descriptor(space: str = "subject-1mm") -> dict:
    desc = _degibbs_descriptor()
    image = desc["outputs"][0]
    image.update(gridMode="nifti-grid", gridCheck="none", space=space)
    labels = {**image, "role": "labels", "encoding": "label-map"}
    qc = {
        **image,
        "role": "qc",
        "encoding": "qc-report",
        "mediaType": "application/json",
        "gridMode": "none",
        "seriesDescription": "Example QC",
    }
    desc["outputs"] = [image, labels, qc]
    desc["invocation"]["capabilities"] += ["output.nifti-grid", "output.qc-report"]
    return desc


def _grid_profile() -> dict:
    profile = _degibbs_profile()
    profile["outputs"] = [
        {"role": role, "product": product, "series_suffix": suffix, "delivery": kind}
        for role, product, suffix, kind in (
            ("image", "OR_SYNTH", "_synth", "grid-image"),
            ("labels", "OR_LABELS", "_labels", "grid-label"),
            ("qc", "OR_QC", "_qc", "secondary-capture"),
        )
    ]
    return profile


def _mrd_series_on_grid(
    images: list[FakeImage], affine: np.ndarray, shape: tuple[int, ...]
) -> np.ndarray:
    """Place returned voxels on a NIfTI grid, using only the MRD header geometry."""
    volume = np.full(shape, np.nan)
    to_voxel = np.linalg.inv(affine)
    for image in images:
        head = image.getHead()
        pixels = np.asarray(image.data)
        pixels = pixels.reshape(pixels.shape[-3:])
        matrix = np.asarray(head.matrix_size, dtype=float)
        assert tuple(matrix[::-1]) == pixels.shape
        step = np.asarray(head.field_of_view, dtype=float) / matrix
        offsets = np.indices(pixels.shape)[::-1].reshape(3, -1).T - (matrix - 1) / 2
        basis = np.stack([head.read_dir, head.phase_dir, head.slice_dir])
        lps = np.asarray(head.position, dtype=float) + (offsets * step) @ basis
        index = lps @ LPS @ to_voxel[:3, :3].T + to_voxel[:3, 3]
        nearest = np.rint(index).astype(int)
        assert np.allclose(index, nearest, atol=0.02)
        assert np.all(np.isnan(volume[tuple(nearest.T)]))
        volume[tuple(nearest.T)] = pixels.ravel()
    assert not np.any(np.isnan(volume))
    return volume


@pytest.mark.parametrize("explicit_3d", [False, True])
@pytest.mark.parametrize("left_handed", [False, True])
def test_grid_and_qc_outputs_round_trip_through_process_profile(
    tmp_path: Path, monkeypatch, explicit_3d: bool, left_handed: bool
):
    pytest.importorskip("PIL")
    install_dir = tmp_path / "opt_grid"
    _, digest = _install_fake_cli(install_dir, _grid_descriptor(), _GRID_CLI)
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", digest)
    _patch_validate_for_tmp(monkeypatch)
    profile_path = _write_test_profile(
        tmp_path, install_dir, base_profile=_grid_profile()
    )
    affine = _oblique_affine(left_handed)
    vol = np.full((9, 8, 5), 100, dtype=np.int16)
    items = (
        [_pack_explicit_3d_mrd(vol, affine)]
        if explicit_3d
        else _slice_volume_to_mrd(vol, affine)
    )
    conn = RecordingConnection(items)
    webapp.process_profile(
        conn, {"parameters": {}}, None, profile_path, mrd_mod=FAKE_MRD
    )
    assert conn.closed
    assert not any(level == "ERROR" for level, _ in conn.logs), conn.logs

    by_series: dict[int, list[FakeImage]] = {}
    for batch in conn.batches:
        for image in batch:
            by_series.setdefault(image.image_series_index, []).append(image)
    assert list(by_series) == sorted(by_series)
    original, synth, labels, report = by_series.values()
    assert np.array_equal(np.asarray(original[0].data).ravel()[:3], [100, 100, 100])

    metas = [
        FakeMeta.deserialize(series[0].attribute_string)
        for series in (original, synth, labels, report)
    ]
    assert len({meta["SeriesInstanceUID"] for meta in metas}) == 4
    image_uids = [
        FakeMeta.deserialize(image.attribute_string)["OpenReconImageUID"]
        for image in (*synth, *labels, *report)
    ]
    assert len(set(image_uids)) == len(image_uids)

    # Voxel for voxel: header geometry must put every value at its NIfTI position.
    expected = np.load(install_dir / "expected.npy").astype(float)
    spacing = np.linalg.norm(affine[:3, :3], axis=0)
    out_affine = np.eye(4)
    out_affine[:3, :3] = affine[:3, :3] / spacing
    out_affine[:3, 3] = (affine @ [-0.5, -0.5, -0.5, 1.0])[:3] + out_affine[:3, :3] @ [
        0.5,
        0.5,
        0.5,
    ]
    returned = _mrd_series_on_grid(synth, out_affine, expected.shape)
    scale = float(metas[1]["OpenReconStoredScale"])
    assert np.allclose(returned / scale, expected, atol=0.51 / scale)
    returned_labels = _mrd_series_on_grid(labels, out_affine, expected.shape)
    assert np.array_equal(returned_labels, np.where(expected > 100, 3, 0))

    assert len(synth) == (1 if explicit_3d else synth[-1].getHead().image_index)
    for position, image in enumerate(synth):
        head = image.getHead()
        assert (head.slice, head.image_index) == (position, position + 1)
        basis = np.stack([head.read_dir, head.phase_dir, head.slice_dir])
        assert np.linalg.det(basis) == pytest.approx(1.0, abs=1e-4)
    for meta in metas[1:3]:
        assert meta["Keep_image_geometry"] == 1
        assert "RescaleSlope" not in meta
        assert np.allclose(
            [float(v) for v in meta["ImageRowDir"]], synth[0].getHead().read_dir
        )
    assert metas[1]["ImageType"].endswith("OR_SYNTH")

    # The report is one volume of legible pages with neutral geometry.
    assert len(report) == 1
    pages = np.asarray(report[0].data)
    assert pages.dtype == np.uint16 and pages.shape[-2:] == (1024, 1024)
    assert 0 < np.count_nonzero(pages > 2000) < pages.size / 4
    assert metas[3]["Keep_image_geometry"] == 0
    assert metas[3]["ImageType"].endswith("OR_QC")


@pytest.mark.parametrize(
    ("source", "expected"),
    [("details", "Volume ml: 12.5"), ("envelope", "Grade: mild")],
)
def test_qc_report_source_covers_clis_without_a_qc_artifact(
    tmp_path: Path, monkeypatch, source: str, expected: str
):
    code = _GRID_CLI.replace('"role": "qc"', '"role": "details"').replace(
        '"artifacts": [', '"metrics": {"grade": "mild"}, "artifacts": ['
    )
    install_dir = tmp_path / "opt_grid"
    _, digest = _install_fake_cli(install_dir, _grid_descriptor(), code)
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", digest)
    _patch_validate_for_tmp(monkeypatch)
    rendered: list[list[str]] = []
    pytest.importorskip("PIL")
    original = webapp.grid_qc.render_report_pages

    def record(title, lines, warning):
        rendered.append(lines)
        return original(title, lines, warning)

    monkeypatch.setattr(webapp.grid_qc, "render_report_pages", record)

    def run(**changes):
        profile = _grid_profile()
        profile["outputs"][2].update(changes)
        path = _write_test_profile(tmp_path, install_dir, base_profile=profile)
        volume = np.full((9, 8, 5), 100, dtype=np.int16)
        conn = RecordingConnection(_slice_volume_to_mrd(volume, _oblique_affine()))
        webapp.process_profile(conn, {}, None, path, mrd_mod=FAKE_MRD)
        return [message for level, message in conn.logs if level == "ERROR"]

    assert run(report_source=source) == []
    assert expected in [line.strip() for line in rendered[0]]
    assert "found 0" in run()[0]


@pytest.mark.parametrize(
    ("affine", "axes"),
    [
        (np.diag([1.0, 1.0, 1.0, 1.0]), "LPS"),
        (np.diag([1.0, 1.0, 5.0, 1.0]), "LPS"),
        (np.diag([1.0, 4.0, 1.0, 1.0]), "LIP"),
        (np.diag([3.0, 1.0, 1.0, 1.0]), "PIR"),
    ],
)
def test_conventional_grid_slices_along_the_coarsest_axis(affine, axes):
    nib = pytest.importorskip("nibabel")
    data = np.arange(4 * 5 * 6).reshape(4, 5, 6)
    out, out_affine = webapp.grid_qc.conventional_grid(data, affine)
    assert "".join(nib.aff2axcodes(out_affine)) == axes
    for index in np.ndindex(data.shape):
        moved = np.linalg.solve(out_affine, affine @ [*index, 1.0])[:3]
        assert out[tuple(np.rint(moved).astype(int))] == data[index]


def test_grid_delivery_rejects_sheared_misplaced_and_empty_outputs():
    affine = _oblique_affine()
    prepared = webapp.mrd_images_to_volume(
        _slice_volume_to_mrd(np.full((8, 6, 4), 9, dtype=np.int16), affine),
        mrd_mod=FAKE_MRD,
    )
    processing = webapp.openrecon_metadata.processing_metadata(
        "Test", str(_MACRO_PATH), {}
    )

    def build(data, grid, **overrides):
        options = {
            "delivery": "grid-image",
            "suffix": "_x",
            "product": "OR_X",
            "space": "native",
            "min_in_bounds_percent": 50,
            "comment": "RESEARCH ONLY",
            "require_nonzero_voxels": True,
            "allow_empty_mask": False,
            "display_max_override": None,
            "series_index": 5,
            "software_tag": "Test",
            "processing": processing,
            "mrd_mod": FAKE_MRD,
        }
        return webapp.grid_qc.build_grid_series(
            webapp, data, grid, prepared, **{**options, **overrides}
        )

    data = np.full((8, 6, 4), 2000.0)
    sheared = affine.copy()
    sheared[:3, 0] += 0.2 * sheared[:3, 1]
    with pytest.raises(ValueError, match="sheared"):
        build(data, sheared)
    moved = affine.copy()
    moved[:3, 3] += 500.0
    with pytest.raises(ValueError, match="inside the source"):
        build(data, moved)
    # A stitched output only has to lie inside the volumes it was made from.
    both = [(affine, (8, 6, 4)), (moved, (8, 6, 4))]
    assert build(data, moved, source_grids=both)
    with pytest.raises(ValueError, match="empty"):
        build(np.zeros((8, 6, 4)), affine)
    with pytest.raises(ValueError, match="NaN"):
        build(np.full((8, 6, 4), np.nan), affine)

    # Template-space outputs do not overlap the patient and must say so.
    meta = FakeMeta.deserialize(
        build(data, moved, space="MNI152-1mm")[0].attribute_string
    )
    assert "NOT PATIENT COORDINATES" in meta["ImageComments"]
    # Integer-scaled intensities are delivered unchanged.
    assert meta["OpenReconStoredScale"] == "1"
    empty = build(
        np.zeros((8, 6, 4)), affine, delivery="grid-label", allow_empty_mask=True
    )
    assert not np.any(empty[0].data)


def test_qc_report_text_is_complete_and_hides_scratch_paths():
    grid_qc = webapp.grid_qc
    payload = {
        "input": "/tmp/share/app-x1/input/input.nii.gz",
        "ok": True,
        "ratio": 0.123456,
        "missing": None,
        "empty": [],
        "region_ml": {"left_hippocampus": 3.5, "internal": {"sha": "abc"}},
        "lesions": [{"id": 1, "names": ["a", "b"]}, {"id": 2}],
    }
    lines = grid_qc.report_lines(payload, exclude=frozenset({"region_ml.internal"}))
    assert lines == [
        "Input: input.nii.gz",
        "Ok: yes",
        "Ratio: 0.1235",
        "Missing: not available",
        "Region ml",
        "  Left hippocampus: 3.5",
        "Lesions 1/2",
        "  Id: 1",
        "  Names: a, b",
        "Lesions 2/2",
        "  Id: 2",
    ]
    assert grid_qc.report_lines(
        payload, include=["lesions.id", "region_ml.left_hippocampus"]
    ) == ["Region ml", "  Left hippocampus: 3.5", "Lesions", "  Id", "  1", "  2"]
    volumes = {"volumes": [{"region": "CSF", "ml": 1.5}, {"region": "Thalamus"}]}
    assert grid_qc.report_lines(volumes) == [
        "Volumes",
        "  Region    Ml",
        "  CSF       1.5",
        "  Thalamus",
    ]
    assert grid_qc.report_lines(volumes, columns=12)[0] == "Volumes 1/2"
    assert [
        grid_qc._label(key)
        for key in ("totalVolumeMl", "aria_h_sites", "maxDiameter3dMm", "leftWMVolume")
    ] == ["Total volume ml", "Aria h sites", "Max diameter3d mm", "Left WM volume"]
    wrapped = grid_qc._wrap("  Key: " + "word " * 40, 50)
    assert max(map(len, wrapped)) <= 50
    assert " ".join(" ".join(wrapped).split()) == "Key: " + "word " * 39 + "word"
    assert grid_qc._wrap("x" * 120, 50)[0] == "x" * 50


def test_qc_report_pages_are_split_and_capped():
    pytest.importorskip("PIL")
    grid_qc = webapp.grid_qc
    pages = grid_qc.render_report_pages("Title", [f"line {i}" for i in range(80)], "W")
    assert pages.shape[0] == 3
    many = grid_qc.render_report_pages("Title", ["line"] * 5000, "W")
    assert many.shape[0] == grid_qc.QC_MAX_PAGES


def test_profile_rejects_grid_and_qc_deliveries_that_contradict_the_descriptor():
    def check(role, **changes):
        profile = _grid_profile()
        next(o for o in profile["outputs"] if o["role"] == role).update(changes)
        webapp.validate_profile(profile, _grid_descriptor())

    check("image")
    for role, changes, message in (
        ("image", {"delivery": "source-image"}, "same-grid delivery"),
        ("image", {"delivery": "grid-label"}, "label-map encoding"),
        ("labels", {"delivery": "grid-image"}, "intensity-image encoding"),
        ("labels", {"delivery": "secondary-capture"}, "qc-report encoding"),
        ("qc", {"exclude_fields": "all"}, "exclude_fields"),
        ("qc", {"report_source": ""}, "report_source"),
    ):
        with pytest.raises(ValueError, match=message):
            check(role, **changes)
    same_grid = _degibbs_profile()
    same_grid["outputs"][0]["delivery"] = "grid-image"
    with pytest.raises(ValueError, match="gridMode='source-slices'"):
        webapp.validate_profile(same_grid, _degibbs_descriptor())


def test_audit_accepts_grid_and_qc_apps():
    def classify(desc):
        archive = {"descriptor": desc, "version": desc["version"]}
        return classify_descriptor_for_openrecon("example", archive)

    report = classify(_grid_descriptor())
    assert (report["tier"], report["eligible_for_onboarding"]) == ("tier_b", False)
    desc = _grid_descriptor()
    desc["outputs"][2]["required"] = False
    report = classify(desc)
    assert (report["tier"], report["eligible_for_onboarding"]) == ("tier_a", True)
    assert "resampled nifti-grid" in report["reasons"][0]
    desc["inputs"].append({**desc["inputs"][0], "role": "second"})
    report = classify(desc)
    assert report["tier"] == "tier_b"
    assert "input.stream 'multi-role'" in report["reasons"][0]


@pytest.mark.parametrize("timeout, valid", [(1, True), (3600, True), (3601, False)])
def test_profile_timeout_covers_the_longest_scanner_cli(timeout: int, valid: bool):
    profile = _degibbs_profile()
    profile["runtime"]["timeout_seconds"] = timeout
    if valid:
        webapp.validate_profile(profile)
    else:
        with pytest.raises(ValueError, match="1..3600"):
            webapp.validate_profile(profile)


def test_numeric_choice_option_has_string_label_default() -> None:
    profile = _degibbs_profile()
    profile["options"] = {
        "folds": {
            "expose": {
                "id": "folds",
                "label": "Folds",
                "type": "choice",
                "default": 1,
                "values": [{"id": 1, "name": "1 fold"}, {"id": 3, "name": "3 folds"}],
            }
        }
    }
    label = render_openrecon_label(profile)
    param = next(p for p in label["parameters"] if p["id"] == "folds")
    assert param["default"] == "1"
    assert [value["id"] for value in param["values"]] == ["1", "3"]

    descriptor = {
        "options": [{"name": "folds", "type": "integer", "enum": [1, 3], "default": 1}]
    }
    config = {"parameters": {"folds": "3"}}
    _, options = webapp.resolve_runtime_options(profile, descriptor, config)
    assert options == {"folds": 3}


def test_value_the_scanner_does_not_offer_is_refused() -> None:
    values = [{"id": 1, "name": "1 fold"}, {"id": 3, "name": "3 folds"}]
    profile = _degibbs_profile()
    profile["options"] = {
        "folds": {"expose": {"id": "folds", "default": 1, "values": values}}
    }
    descriptor = {
        "options": [
            {"name": "folds", "type": "integer", "enum": [1, 3, 5], "default": 1}
        ]
    }
    for value, folds in (("1", 1), (3, 3)):
        config = {"parameters": {"folds": value}}
        _, options = webapp.resolve_runtime_options(profile, descriptor, config)
        assert options == {"folds": folds}
    with pytest.raises(ValueError, match=r"'folds' must be one of \[1, 3\], got 5"):
        webapp.resolve_runtime_options(
            profile, descriptor, {"parameters": {"folds": "5"}}
        )
    # A decimal option may list whole numbers or text.
    descriptor["options"][0] = {"name": "folds", "type": "number", "default": 1}
    profile["options"]["folds"]["expose"]["values"][1]["id"] = "2.5"
    for value, folds in (("1", 1.0), ("2.50", 2.5)):
        config = {"parameters": {"folds": value}}
        _, options = webapp.resolve_runtime_options(profile, descriptor, config)
        assert options == {"folds": folds}


def test_output_check_of_an_adapter_withholds_the_derived_series(
    tmp_path: Path, monkeypatch
):
    install_dir = tmp_path / "opt_degibbs"
    cli_code = """
import json, shutil, sys
from pathlib import Path

out_path = Path(sys.argv[2]) / "copy.nii.gz"
shutil.copy(sys.argv[1], out_path)
Path(sys.argv[sys.argv.index("--report") + 1]).write_text(json.dumps({
    "schemaVersion": 1, "app": "degibbs", "operation": "degibbs",
    "artifacts": [{"role": "image", "path": str(out_path)}],
}), encoding="utf-8")
"""
    _, digest = _install_fake_cli(install_dir, _degibbs_descriptor(), cli_code)
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", digest)
    _patch_validate_for_tmp(monkeypatch)
    profile_path = _write_test_profile(tmp_path, install_dir)

    def check(inputs, artifacts, options, run_dir):
        assert options == {"sliceAxes": "0,1"}
        assert Path(inputs["image"]).is_relative_to(run_dir)
        before, after = (
            np.asarray(webapp.nib.load(str(files["image"])).dataobj)
            for files in (inputs, artifacts)
        )
        if np.array_equal(before, after):
            raise ValueError("the scan was not changed")

    for check_output, batches in ((None, 2), (check, 1)):
        conn = RecordingConnection(
            _slice_volume_to_mrd(
                np.full((10, 8, 4), 20, dtype=np.uint16), _oblique_affine()
            )
        )
        webapp.process_profile(
            conn, {}, None, profile_path, check_output=check_output, mrd_mod=FAKE_MRD
        )
        assert conn.closed and len(conn.batches) == batches
        errors = [text for level, text in conn.logs if level == "ERROR"]
        assert ["the scan was not changed" in text for text in errors] == (
            [True] if check_output else []
        )
    assert not list((tmp_path / "work").glob("*"))


def _required_venc_profile() -> tuple[dict, dict]:
    descriptor = _degibbs_descriptor()
    descriptor["options"].append(
        {"name": "venc", "type": "number", "minimum": 0.01, "default": ""}
    )
    descriptor["invocation"].setdefault("optionArgs", {})["venc"] = [
        "--venc",
        "{opt:venc}",
    ]
    profile = _degibbs_profile()
    profile["options"]["venc"] = {
        "expose": {
            "id": "venc",
            "label": "VENC",
            "type": "double",
            "default": 0.0,
            "minimum": 0.0,
            "maximum": 999.0,
            "required": True,
        }
    }
    return profile, descriptor


def test_required_option_may_have_a_default_the_cli_rejects() -> None:
    profile, descriptor = _required_venc_profile()
    webapp.validate_profile(profile, descriptor)
    _, options = webapp.resolve_runtime_options(profile, descriptor, None)
    assert "venc" not in options
    config = {"parameters": {"venc": "100"}}
    _, options = webapp.resolve_runtime_options(profile, descriptor, config)
    assert options["venc"] == 100.0

    profile["options"]["venc"]["expose"]["required"] = False
    with pytest.raises(ValueError, match="minimum"):
        webapp.validate_profile(profile, descriptor)
    profile["options"]["venc"]["expose"]["required"] = "yes"
    with pytest.raises(ValueError, match="required must be boolean"):
        webapp.validate_profile(profile)


def test_missing_required_option_returns_originals_without_running_the_cli(
    tmp_path: Path, monkeypatch
) -> None:
    profile, descriptor = _required_venc_profile()
    install_dir = tmp_path / "opt_required"
    marker = tmp_path / "cli_ran"
    _, digest = _install_fake_cli(
        install_dir, descriptor, f"open({str(marker)!r}, 'w').close()"
    )
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", digest)
    _patch_validate_for_tmp(monkeypatch)
    profile_path = _write_test_profile(tmp_path, install_dir, base_profile=profile)
    vol = np.full((8, 6, 3), 100, dtype=np.int16)
    conn = RecordingConnection(_slice_volume_to_mrd(vol, _oblique_affine()))
    webapp.process_profile(conn, None, None, profile_path, mrd_mod=FAKE_MRD)

    assert len(conn.batches) == 1
    assert any(level == "ERROR" and "not entered: VENC" in m for level, m in conn.logs)
    assert not marker.exists()
