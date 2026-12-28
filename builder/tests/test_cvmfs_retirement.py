"""User-visible retirement notices and migration of existing CVMFS wrappers."""

import subprocess
from pathlib import Path

import pytest

from cvmfs import retirement


@pytest.mark.parametrize(
    ("image", "explanation"),
    [
        ("afni_26.3.02_20261010", "superseded"),
        ("bcbtoolkit_0.0.0_20260610", "incorrect command wrappers"),
        ("lashis_1.0_20210105", "no command wrappers"),
        ("other_arm64_1.0_20260101", None),
    ],
)
def test_refresh_old_wrapper_and_preserve_exit_status(tmp_path, image, explanation):
    directory = tmp_path / image
    directory.mkdir()
    (directory / "commands.txt").write_text("demo\n")
    command = directory / "demo"
    old = "#!/usr/bin/env bash\necho 'known bug or vulnerability' >&2\nexit 1\n"
    command.write_text(old)
    command.chmod(0o755)
    assert retirement.update_wrappers(directory, check=True) == 1
    assert command.read_text() == old
    assert retirement.update_wrappers(directory, check=False) == 1
    assert retirement.update_wrappers(directory, check=True) == 0
    result = subprocess.run([command], text=True, capture_output=True)
    assert result.returncode == 1
    assert not result.stdout
    assert result.stderr == retirement.notice(image) + "\n"
    assert "vulnerability" not in result.stderr
    if explanation:
        assert explanation in result.stderr
    else:
        assert "superseded" not in result.stderr
    name, tag = image.rsplit("_", 1)
    assert f"apptainer pull docker://vnmd/{name}:{tag}" in result.stderr


def test_only_regular_executable_commands_are_updated(tmp_path):
    directory = tmp_path / "demo_1.0_20261201"
    directory.mkdir()
    target = tmp_path / "outside"
    target.write_text("keep")
    target.chmod(0o755)
    (directory / "link").symlink_to(target)
    (directory / "plain").write_text("keep")
    (directory / "commands.txt").write_text("../outside\nlink\nplain\nmissing\n")
    assert retirement.update_wrappers(directory, check=False) == 0
    assert target.read_text() == (directory / "plain").read_text() == "keep"
    with pytest.raises(ValueError):
        retirement.notice("demo_1.0_$(date)")


def test_sync_preserves_protected_images_and_converges(tmp_path):
    scripts = Path(retirement.__file__).parent
    sync = (scripts / "sync_containers_to_cvmfs.sh").read_text()
    block = sync[
        sync.index("# disable unpacked container versions") : sync.index(
            "# Existing commands.txt"
        )
    ]
    root = tmp_path / "containers"
    tools = ["active", "failed", "pinned", "retired", "empty"]
    for tool in tools:
        image = f"{tool}_1.0_20260101"
        directory = root / image
        (directory / f"{image}.simg").mkdir(parents=True)
        (directory / "commands.txt").write_text("" if tool == "empty" else "demo\n")
        (directory / "demo").write_text("command")
        (directory / "demo").chmod(0o755)
    harness = """
    SCRIPT_DIR=$1
    declare -A KEEP_IMAGES=([active_1.0_20260101]=1)
    declare -A FAILED_TOOLS=([failed]=1)
    python3() {
        if [[ "$1" == */reconcile_module_files.py ]]; then
            echo pinned_1.0_20260101
        else
            command python3 "$@"
        fi
    }
    open_cvmfs_transaction() { echo opened; }
    publish_cvmfs_transaction() { echo published; }
    abort_cvmfs_transaction() { exit 3; }
    sudo() { "$@"; }
    """ + block.replace("/cvmfs/neurodesk.ardc.edu.au", str(tmp_path))
    for expected in [1, 0]:
        run = subprocess.run(
            ["bash", "-c", harness, "test", scripts],
            text=True,
            capture_output=True,
            check=True,
        )
        assert run.stdout.count("opened") == run.stdout.count("published") == expected
    for tool in tools:
        image = f"{tool}_1.0_20260101"
        directory = root / image
        assert (directory / f"{image}.simg").exists() == (
            tool not in {"empty", "retired"}
        )
        if tool == "retired":
            assert (directory / "demo").read_bytes() == retirement.wrapper(image)
        else:
            assert (directory / "demo").read_text() == "command"


def test_missing_docker_hub_tag_uses_the_exact_alternate_build():
    for ref in retirement.GHCR_BUILDS:
        image = ref.replace(":", "_")
        command = f"apptainer pull docker://ghcr.io/neurodesk/{ref}"
        assert command in retirement.notice(image)
        assert command.encode() in retirement.wrapper(image)
        assert "Docker Hub" not in retirement.notice(image)
    for filename in retirement.RETIRED_S3_FILES:
        image = filename.removesuffix(".simg")
        command = f"https://neurocontainers.s3.us-east-2.amazonaws.com/{filename}"
        assert command in retirement.notice(image)
        assert command.encode() in retirement.wrapper(image)
        assert "Docker Hub" not in retirement.notice(image)
