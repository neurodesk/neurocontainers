"""Candidate packaging checks run without MATLAB or publication credentials."""

import hashlib
import json
import os
import tarfile

import pytest

from builder import matlab_standalone as standalone


CONN_NOTICE = "MIT/X Consortium License\nPermission is hereby granted, free of charge\n"


def request(software="fieldtrip"):
    tags = {"fieldtrip": "20250825", "physio": "v9.1.0", "conn": "v25b"}
    return {
        "software": software,
        "source_ref": "a" * 40,
        "source_version": tags[software],
        "spm_ref": "b" * 40 if software in ("physio", "conn") else "",
        "runtime_release": "R2023b",
    }


def compiled_fixture(tmp_path, software="fieldtrip", *, exit_code=0, marker=True):
    value = request(software)
    workspace = tmp_path / "workspace"
    source = workspace / "_matlab_source"
    source.mkdir(parents=True)
    if software == "conn":
        (source / "readme.txt").write_text(CONN_NOTICE)
    else:
        (source / "LICENSE").write_text("Source license\n")
    if software in ("physio", "conn"):
        spm = workspace / "_matlab_spm"
        spm.mkdir()
        (spm / "LICENCE.txt").write_text("SPM license\n")
    output = tmp_path / "output"
    compiled = output / "compiled"
    compiled.mkdir(parents=True)
    executable = "spm12" if software == "physio" else software
    header = bytearray(20)
    header[:6] = b"\x7fELF\x02\x01"
    header[18:20] = b"\x3e\x00"
    (compiled / executable).write_bytes(header)
    (compiled / executable).chmod(0o755)
    message = (
        standalone.MARKERS[software]
        if marker
        else f"failed before printing {standalone.MARKERS[software]}"
    )
    launcher = "#!/bin/bash\nset -eu\n"
    if software == "conn":
        launcher += """\
[[ "$#" == 3 && "$1" == "$(dirname "$PWD")/matlab" ]]
[[ "$2" == batch && -f "$3" ]]
grep -Fq "strcmp(conn('ver'),'25.b')" "$3"
grep -Fq "strcmp(spm('ver'),'SPM12')" "$3"
grep -Fq "GLNXA64" "$3"
grep -Fq "atlas.nii" "$3"
grep -Fq "disp('NEURO_CONN_SMOKE_OK')" "$3"
"""
    (compiled / f"run_{executable}.sh").write_text(
        launcher + f"printf '%s\\n' '{message}'\nexit {exit_code}\n"
    )
    (compiled / "readme.txt").write_text("MATLAB Runtime R2023b is required.\n")
    if software == "physio":
        (compiled / "spm12.ctf").write_bytes(b"test CTF bytes")
    (output / "compiler-report.json").write_text(
        json.dumps(
            {
                "software": software,
                "runtime_release": "R2023b",
                "matlab_root": str(tmp_path / "matlab"),
            }
        )
    )
    return value, workspace, output


@pytest.mark.parametrize(
    "field,value",
    [
        ("software", "samsrfx"),
        ("software", []),
        ("source_ref", "main"),
        ("source_ref", "A" * 40),
        ("source_version", "latest"),
        ("source_version", "20250825\nmalicious"),
        ("runtime_release", "R2020b"),
        ("runtime_release", "latest"),
        ("spm_ref", "b" * 40),
    ],
)
def test_request_rejects_unreviewed_source_and_runtime_identifiers(field, value):
    with pytest.raises(ValueError):
        standalone.validate_request({**request(), field: value})


@pytest.mark.parametrize("software", ["physio", "conn"])
def test_spm_targets_require_both_official_source_revisions(software):
    assert standalone.validate_request(request(software))["spm_ref"] == "b" * 40
    with pytest.raises(ValueError, match="SPM12"):
        standalone.validate_request({**request(software), "spm_ref": ""})


@pytest.mark.parametrize("tag", ["25b", "v25.b", "v24.07.29", "v25b\n", "master"])
def test_conn_requires_release_tag(tag):
    with pytest.raises(ValueError, match="source_version"):
        standalone.validate_request({**request("conn"), "source_version": tag})


def test_conn_prepares_official_compiler_and_spm_inputs(tmp_path, monkeypatch):
    value, workspace, _ = compiled_fixture(tmp_path, "conn")
    source = workspace / "_matlab_source"
    spm = workspace / "_matlab_spm"
    calls = []
    monkeypatch.setattr(standalone, "verify_checkout", lambda *args: calls.append(args))
    for path in (
        source / "conn.m",
        source / "conn_batch.m",
        source / "conn_grid.m",
        source / "conn_remotely.m",
        source / "conn_premakestandalone.m",
        source / "standalone/conn_makestandalone.m",
        source / "rois/atlas.nii",
        spm / "spm.m",
        spm / "spm_jobman.m",
        spm / "Contents.m",
    ):
        path.parent.mkdir(exist_ok=True)
        path.touch()
    standalone.prepare(value, workspace)
    assert calls == [
        (source, "alfnie/conn", "a" * 40, "v25b"),
        (spm, "spm/spm12", "b" * 40),
    ]
    for path in (source / "standalone/conn_makestandalone.m", spm / "Contents.m"):
        path.unlink()
        with pytest.raises(ValueError, match=path.name):
            standalone.prepare(value, workspace)
        path.touch()


@pytest.mark.parametrize("annotated", [False, True])
def test_checkout_verifies_official_tag_resolves_to_requested_commit(
    monkeypatch, tmp_path, annotated
):
    calls = []

    def check_output(command, **kwargs):
        calls.append(command)
        if "rev-parse" in command:
            return "a" * 40 + "\n"
        tag = "refs/tags/20250825"
        if annotated:
            return f"{'c' * 40}\t{tag}\n{'a' * 40}\t{tag}^{{}}\n"
        return f"{'a' * 40}\t{tag}\n"

    monkeypatch.setattr(standalone.subprocess, "check_output", check_output)
    standalone.verify_checkout(tmp_path, "fieldtrip/fieldtrip", "a" * 40, "20250825")
    assert calls[1][2] == "https://github.com/fieldtrip/fieldtrip.git"
    with pytest.raises(ValueError, match="requested commit"):
        standalone.verify_checkout(
            tmp_path, "fieldtrip/fieldtrip", "b" * 40, "20250825"
        )


def test_checkout_rejects_tag_moved_to_another_commit(monkeypatch, tmp_path):
    monkeypatch.setattr(
        standalone.subprocess,
        "check_output",
        lambda command, **kwargs: (
            "a" * 40 if "rev-parse" in command else f"{'b' * 40}\trefs/tags/20250825\n"
        ),
    )
    with pytest.raises(ValueError, match="official tag"):
        standalone.verify_checkout(
            tmp_path, "fieldtrip/fieldtrip", "a" * 40, "20250825"
        )


@pytest.mark.parametrize(
    "defect", ["architecture", "permission", "runtime", "readme_size", "ctf", "symlink"]
)
def test_compiled_inputs_must_match_the_runtime_and_linux_abi(tmp_path, defect):
    value, _, output = compiled_fixture(tmp_path, "physio")
    directory = output / "compiled"
    if defect == "architecture":
        (directory / "spm12").write_bytes(b"not an x86 ELF executable")
    elif defect == "permission":
        (directory / "spm12").chmod(0o644)
    elif defect == "runtime":
        (directory / "readme.txt").write_text("Runtime R2022a")
    elif defect == "readme_size":
        (directory / "readme.txt").write_text("R2023b " * 10000)
    elif defect == "ctf":
        (directory / "spm12.ctf").unlink()
    else:
        (directory / "spm12.ctf").unlink()
        (directory / "spm12.ctf").symlink_to(directory / "readme.txt")
    with pytest.raises(ValueError):
        standalone.validate_compiled(directory, value)


@pytest.mark.parametrize("exit_code,marker", [(1, True), (0, False)])
@pytest.mark.parametrize("software", ["fieldtrip", "conn"])
def test_runtime_check_requires_exit_success_and_completed_assertions(
    tmp_path, exit_code, marker, software
):
    value, workspace, output = compiled_fixture(
        tmp_path, software, exit_code=exit_code, marker=marker
    )
    with pytest.raises(ValueError, match="runtime smoke"):
        standalone.package(value, workspace, output)
    assert (output / "runtime-smoke.log").is_file()
    assert not (output / "manifest.json").exists()
    assert not list(output.glob("*.tar.gz"))


@pytest.mark.parametrize("software", ["fieldtrip", "physio", "conn"])
def test_package_hashes_real_bytes_preserves_layout_and_is_rerunnable(
    tmp_path, software
):
    value, workspace, output = compiled_fixture(tmp_path, software)
    first = standalone.package(value, workspace, output)
    archive = output / first["archive"]
    assert first["sha256"] == hashlib.sha256(archive.read_bytes()).hexdigest()
    assert first["swift_object"].startswith(
        f"matlab-candidates/{software}/{'a' * 40}/2023b/"
    )
    prefix = "spm12" if software == "physio" else software
    with tarfile.open(archive) as bundle:
        if software == "conn":
            assert first["archive"] == "conn-v25b-spm12-bbbbbbbbbbbb_mcr2023b.tar.gz"
            assert first["source_repository"] == "alfnie/conn"
            assert first["spm_ref"] == value["spm_ref"]
            assert first["runtime_smoke"]["marker"] == "NEURO_CONN_SMOKE_OK"
            notice = bundle.extractfile("conn/LICENSES/source-readme.txt")
            assert notice.read() == CONN_NOTICE.encode()
            assert b"R2023b" in bundle.extractfile("conn/readme.txt").read()
            assert bundle.getmember("conn/run_conn.sh").isfile()
        else:
            license_file = bundle.extractfile(f"{prefix}/LICENSES/source-LICENSE")
            assert license_file.read() == b"Source license\n"
        if software in ("physio", "conn"):
            spm = bundle.extractfile(f"{prefix}/LICENSES/spm12-LICENCE.txt")
            assert spm.read() == b"SPM license\n"
        assert bundle.getmember(f"{prefix}/{prefix}").mode & 0o111
        assert all(member.uid == member.gid == member.mtime == 0 for member in bundle)
    for path in (output / "compiled").rglob("*"):
        os.utime(path, (1700000000, 1700000000))
    assert standalone.package(value, workspace, output)["sha256"] == first["sha256"]
    assert standalone.verify_candidate(output) == first


def test_archive_rejects_symlinks_without_creating_an_artifact(tmp_path):
    directory = tmp_path / "compiled"
    directory.mkdir()
    (directory / "outside").symlink_to("/etc/passwd")
    archive = tmp_path / "candidate.tar.gz"
    with pytest.raises(ValueError, match="symlinks"):
        standalone.write_archive(directory, archive, "fieldtrip")
    assert not archive.exists()


@pytest.mark.parametrize(
    "defect",
    [
        "bytes",
        "digest",
        "destination",
        "archive",
        "repository",
        "smoke",
        "log",
        "checksum",
    ],
)
def test_publisher_rejects_changed_bytes_provenance_and_release_destinations(
    tmp_path, defect
):
    value, workspace, output = compiled_fixture(tmp_path)
    manifest = standalone.package(value, workspace, output)
    if defect == "bytes":
        with (output / manifest["archive"]).open("ab") as handle:
            handle.write(b"modified")
    elif defect == "digest":
        manifest["sha256"] = "x" * 64
    elif defect == "destination":
        manifest["swift_object"] = "fieldtrip20250825_mcr2023b.tar.gz"
    elif defect == "archive":
        manifest["archive"] = "../outside.tar.gz"
    elif defect == "repository":
        manifest["source_repository"] = "someone/fork"
    elif defect == "smoke":
        manifest["runtime_smoke"]["passed"] = False
    elif defect == "log":
        (output / "runtime-smoke.log").write_text(
            "error at disp('NEURO_FIELDTRIP_SMOKE_OK')"
        )
    else:
        (output / "SHA256SUMS").write_text("wrong checksum")
    (output / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(ValueError):
        standalone.verify_candidate(output)


@pytest.mark.parametrize("software", ["physio", "conn"])
def test_package_requires_spm_license_file(tmp_path, software):
    value, workspace, output = compiled_fixture(tmp_path, software)
    (workspace / "_matlab_spm/LICENCE.txt").unlink()
    with pytest.raises(ValueError, match="spm12 has no"):
        standalone.package(value, workspace, output)
    assert not (output / "manifest.json").exists()


def test_conn_rejects_missing_source_notice(tmp_path):
    value, workspace, output = compiled_fixture(tmp_path, "conn")
    (workspace / "_matlab_source/readme.txt").write_text("Installation only")
    with pytest.raises(ValueError, match="license notice"):
        standalone.package(value, workspace, output)
    assert not (output / "manifest.json").exists()
