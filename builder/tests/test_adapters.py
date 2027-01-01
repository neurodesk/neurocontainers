from __future__ import annotations

from pathlib import Path

from builder.adapters import BuildInputs, BuildKitAdapter, DockerAdapter, SifAdapter
from builder.tester import ContainerTesterAdapter, TestRequest


def test_docker_build_and_offline_smoke_test_use_the_same_image(tmp_path: Path) -> None:
    inputs = BuildInputs(
        name="tool",
        version="1.0",
        tag="tool:1.0",
        architecture="aarch64",
        build_dir=tmp_path,
        dockerfile_path=tmp_path / "tool.Dockerfile",
    )
    build = DockerAdapter().command(inputs)
    run = ContainerTesterAdapter().command(
        TestRequest(tag=inputs.tag, architecture=inputs.architecture, offline_mode=True)
    )

    assert build[build.index("-t") + 1] == run[run.index("/bin/sh") - 1] == "tool:1.0"
    for command in (build, run):
        assert command[command.index("--platform") + 1] == "linux/arm64"
    assert (
        build[build.index("--build-context") + 1]
        == f"neurocontainer-cache={tmp_path / 'cache'}"
    )
    assert run[run.index("--network") + 1] == "none"
    assert run.index("--network") < run.index(inputs.tag)


def test_buildkit_archive_can_be_handed_to_the_sif_builder(tmp_path: Path) -> None:
    inputs = BuildInputs(
        name="tool",
        version="1.0",
        tag="tool:1.0",
        architecture="x86_64",
        build_dir=tmp_path,
        dockerfile_path=tmp_path / "tool.Dockerfile",
    )
    archive = tmp_path / "image archive.tar"
    image = tmp_path / "tool.sif"
    build = BuildKitAdapter().command(inputs, archive)
    convert = SifAdapter().command(archive, image)

    assert "platform=linux/amd64" in build
    assert "filename=tool.Dockerfile" in build
    assert (
        build[build.index("--output") + 1]
        == f"type=docker,name=tool:1.0,dest={archive}"
    )
    assert convert[-2:] == [str(image), f"docker-archive://{archive}"]
