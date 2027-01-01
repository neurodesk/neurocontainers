from __future__ import annotations

import json
import os
import re
import select
import shlex
import signal
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from builder.cli import write_build_files
from builder.dockerfile import render_dockerfile
from builder.recipe import _default_template_command, compile_recipe
from builder.tests.template_helpers import write_fragment_recipe


def test_generated_dockerfile_uses_staged_files_and_metadata(tmp_path: Path) -> None:
    recipe, data = write_fragment_recipe(
        tmp_path,
        [
            {"workdir": "/opt/tool-{{ context.version }}"},
            {"run": 'cat {{ get_file("download") }}'},
        ],
    )
    data["files"] = [{"name": "download", "url": "https://example.org/payload.txt"}]
    data["deploy"] = {"path": ["/opt/tool-{{ context.version }}"]}
    data["readme"] = "Tool {{ context.version }}"
    (recipe / "build.yaml").write_text(yaml.safe_dump(data))
    compiled = compile_recipe(recipe, architecture="x86_64")
    build, path = write_build_files(tmp_path, compiled, tmp_path / "build", stage=True)
    dockerfile = path.read_text().replace("\\\n", " ")
    lines = dockerfile.splitlines()
    workdir = next(line.split()[1] for line in lines if line.startswith("WORKDIR "))
    assert workdir == "/opt/tool-1.0.0"
    assert f'ENV DEPLOY_PATH="{workdir}"' in lines

    # The rendered RUN must read the exact file made by offline staging.
    (run,) = [line for line in lines if line.startswith("RUN --mount=")]
    _, mount, command = run.split(" ", 2)
    fields = dict(
        part.split("=", 1)
        for part in mount.removeprefix("--mount=").split(",")
        if "=" in part
    )
    assert fields["from"] == "neurocontainer-cache"
    source = build / "cache" / fields["source"].lstrip("/")
    placeholder = source / "payload.txt"
    assert placeholder.is_file()
    placeholder.write_text("staged contents")
    args = shlex.split(command.replace(fields["target"], str(source)))
    assert subprocess.check_output(args, text=True) == "staged contents"

    copies = [json.loads(line[5:]) for line in lines if line.startswith("COPY [")]
    for filename in ("README.md", "build.yaml"):
        assert [filename, f"/{filename}"] in copies
        assert (build / filename).is_file()
    assert (build / "README.md").read_text().strip() == "Tool 1.0.0"


def _foreign_copy_recipe(tmp_path: Path, copy_options: dict) -> Path:
    recipe_dir = tmp_path / "foreign-source"
    recipe_dir.mkdir()
    (recipe_dir / "build.yaml").write_text(
        yaml.safe_dump(
            {
                "name": "foreign-source",
                "version": "1.0.0",
                "readme": "Foreign source fixture",
                "architectures": ["aarch64"],
                "categories": ["programming"],
                "variables": {"vendor": "example.org/vendor:1.2.3"},
                "build": {
                    "kind": "neurodocker",
                    "base-image": "ubuntu:22.04",
                    "pkg-manager": "apt",
                    "directives": [
                        {"copy": ["/app/src", "/opt/src"], **copy_options},
                        {"copy": ["/app/Makefile", "/opt/Makefile"], **copy_options},
                    ],
                },
            }
        )
    )
    return recipe_dir


def test_copy_from_foreign_image_uses_explicit_platform_without_local_staging(
    tmp_path: Path,
) -> None:
    recipe_dir = _foreign_copy_recipe(
        tmp_path,
        {
            "from_image": "{{ context.vendor }}",
            "from_platform": "linux/amd64",
        },
    )
    compiled = compile_recipe(recipe_dir, architecture="aarch64")
    dockerfile = render_dockerfile(compiled.definition)
    stage = "FROM --platform=linux/amd64 example.org/vendor:1.2.3 AS copy-source-0"
    assert dockerfile.count(stage) == 1
    assert dockerfile.index(stage) < dockerfile.index("FROM ubuntu:22.04")
    assert 'COPY --from=copy-source-0 ["/app/src",' in dockerfile
    assert 'COPY --from=copy-source-0 ["/app/Makefile",' in dockerfile


@pytest.mark.parametrize(
    "options, message",
    [
        ({"from_platform": "linux/amd64"}, "requires from_image"),
        ({"from_image": "vendor\nFROM evil"}, "must be an image reference"),
        (
            {"from_image": "vendor", "from_platform": "linux/arm64 --evil"},
            "must be an OCI platform",
        ),
    ],
)
def test_copy_rejects_invalid_image_options(tmp_path: Path, options, message) -> None:
    recipe_dir = _foreign_copy_recipe(tmp_path, options)
    with pytest.raises(ValueError, match=message):
        compile_recipe(recipe_dir, architecture="aarch64")


@pytest.fixture(params=["apt", "yum", ""], ids=["apt", "yum", "minimal"])
def startup_script(tmp_path: Path, request: pytest.FixtureRequest) -> Path:
    snippet = _default_template_command(request.param)
    block = re.search(
        r'if \[ ! -f "\$ND_ENTRYPOINT" \]; then\n(.*?)\nfi', snippet, re.S
    )
    assert block is not None, snippet
    startup = tmp_path / "startup.sh"
    subprocess.run(
        ["sh", "-e", "-c", f'ND_ENTRYPOINT="$1"\n{block.group(0)}', "_", str(startup)],
        check=True,
    )
    startup.chmod(0o755)
    return startup


def test_startup_without_arguments_runs_bash_with_a_user(startup_script: Path) -> None:
    result = subprocess.run(
        [startup_script],
        env={**os.environ, "USER": ""},
        input='test "$USER" = "$(whoami)" && echo "${BASH_VERSION:+bash}"\n',
        capture_output=True,
        text=True,
        check=True,
        timeout=5,
    )
    assert result.stdout.strip() == "bash"


@pytest.mark.parametrize("shell", ["sh", "bash"])
def test_bootstrap_startup_script_execs_command_and_receives_sigterm(
    startup_script: Path, shell: str
) -> None:
    child = "import os, time\nprint(os.getpid(), flush=True)\ntime.sleep(10)\n"
    proc = subprocess.Popen(
        [shell, str(startup_script), sys.executable, "-c", child],
        env={**os.environ, "USER": "tester"},
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        readable, _, _ = select.select([proc.stdout], [], [], 5.0)
        assert readable, "child did not report its PID in time"
        reported_pid = proc.stdout.readline().strip()
        assert reported_pid and int(reported_pid) == proc.pid
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=5) == -signal.SIGTERM
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        if proc.stdout is not None:
            proc.stdout.close()
