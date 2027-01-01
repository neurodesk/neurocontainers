from __future__ import annotations

import io
import shlex
import subprocess
import tarfile
from pathlib import Path

import pytest

from builder.ir import Env, Run
from builder.dockerfile import render_directive
from builder.template import RenderContext, TemplateError, TemplateRenderer
from builder.recipe import compile_recipe
from builder.staging import DeclaredFile
from builder.tests.template_helpers import apply_builtin_template


def test_get_file_requires_declared_file() -> None:
    renderer = TemplateRenderer()
    context = RenderContext(name="tool", version="1.2.3", arch="x86_64")
    with pytest.raises(TemplateError):
        renderer.render_string('{{ get_file("missing") }}', context)


def test_get_local_mounts_requested_context_once() -> None:
    renderer = TemplateRenderer()
    context = RenderContext(
        name="tool",
        version="1.2.3",
        arch="x86_64",
        local_keys={"src"},
    )
    with context.mount_scope("local-inputs") as scope:
        assert (
            renderer.render_string('{{ get_local("src") }}', context)
            == "/.neurocontainer-local/src"
        )
        renderer.render_string('{{ get_local("src") }}', context)
    assert scope.mounts == (
        "--mount=type=bind,from=src,source=/,target=/.neurocontainer-local/src,readonly",
    )


def test_failed_render_restores_mount_scope() -> None:
    renderer = TemplateRenderer()
    context = RenderContext(
        name="tool", version="1.2.3", arch="x86_64", local_keys={"src"}
    )
    context.staging_plan.add_file(DeclaredFile(name="payload", contents="payload"))
    with context.mount_scope("outer") as outer:
        with pytest.raises(TemplateError):
            with context.mount_scope("failed"):
                renderer.render_string(
                    '{{ get_file("payload") }} {{ context.missing }}', context
                )
        assert (
            renderer.render_string('{{ get_file("payload") }}', context)
            == "/.neurocontainer-cache/outer/payload"
        )
    assert outer.mounts == (
        "--mount=type=bind,from=neurocontainer-cache,source=/outer,"
        "target=/.neurocontainer-cache/outer,readonly",
    )
    assert (
        renderer.render_string('{{ get_file("payload") }}', context)
        == "/.neurocontainer-cache/payload"
    )
    with context.mount_scope("next") as next_scope:
        renderer.render_string('{{ get_local("src") }}', context)
    assert next_scope.mounts == (
        "--mount=type=bind,from=src,source=/,target=/.neurocontainer-local/src,readonly",
    )


def test_conditional_fixture_resolves_arch_variable() -> None:
    fixture = Path(__file__).resolve().parent / "fixtures" / "conditional"
    compiled = compile_recipe(fixture, architecture="x86_64")
    assert any(
        getattr(item, "values", {}).get("SELECTED_PACKAGE") == "curl"
        for item in compiled.definition.directives
    )


def test_bids_validator_installs_build_dependencies_before_npm() -> None:
    directives = []
    apply_builtin_template(
        "bids_validator", {"version": "1.13.0"}, "apt", directives.append
    )
    command = "\n".join(item.command for item in directives if isinstance(item, Run))
    assert command.index("python3-setuptools") < command.index(
        "npm install -g bids-validator@1.13.0"
    )


@pytest.mark.parametrize("method", ["binaries", "source"])
def test_mrtrix_template_preserves_existing_library_search_path(method) -> None:
    directives = []
    apply_builtin_template(
        "mrtrix3", {"version": "3.0.4", "method": method}, "apt", directives.append
    )
    library_path = next(
        item.values["LD_LIBRARY_PATH"]
        for item in directives
        if isinstance(item, Env) and "LD_LIBRARY_PATH" in item.values
    )
    result = subprocess.run(
        [
            "/bin/sh",
            "-c",
            f'export LD_LIBRARY_PATH="{library_path}"; printenv LD_LIBRARY_PATH',
        ],
        env={"PATH": "/usr/bin:/bin", "LD_LIBRARY_PATH": "/existing/libraries"},
        text=True,
        capture_output=True,
        check=True,
    )
    assert result.stdout.strip() == "/opt/mrtrix3-3.0.4/lib:/existing/libraries"


@pytest.mark.parametrize("options", [None, "", "-nogui -debug"])
def test_mrtrix_source_template_configure_options(options) -> None:
    directives = []
    arguments = {"version": "3.0.4", "method": "source"}
    if options is not None:
        arguments["configure_options"] = options
    apply_builtin_template("mrtrix3", arguments, "apt", directives.append)
    command = "\n".join(item.command for item in directives if isinstance(item, Run))
    configure = next(
        line for line in command.splitlines() if "python3 configure" in line
    )
    expected = "-nogui" if options is None else options
    assert shlex.split(configure) == ["python3", "configure", *shlex.split(expected)]


@pytest.mark.parametrize("version", ["6.0.6", "6.0.7.99", "7.0.0"])
def test_fsl_template_installs_new_versions_without_a_url_table_entry(version) -> None:
    directives = []
    apply_builtin_template("fsl", {"version": version}, "apt", directives.append)
    command = "\n".join(item.command for item in directives if isinstance(item, Run))
    lines = command.splitlines()
    download = next(line for line in lines if "curl -fsSL" in line)
    invoke = next(line for line in lines if 'python3 "$fslinstaller"' in line)

    assert shlex.split(download) == [
        "curl",
        "-fsSL",
        "--retry",
        "5",
        "--retry-delay",
        "5",
        "--retry-connrefused",
        "-o",
        "$fslinstaller",
        "https://fsl.fmrib.ox.ac.uk/fsldownloads/fslconda/releases/fslinstaller.py",
    ]
    assert shlex.split(invoke) == [
        "python3",
        "$fslinstaller",
        "-d",
        f"/opt/fsl-{version}",
        "-V",
        version,
    ]
    assert "fslpython_install.sh" not in command


def test_fsl_template_accepts_a_custom_installer_url() -> None:
    directives = []
    url = "https://mirror.example.org/fslinstaller.py?revision=1&format=python"
    apply_builtin_template(
        "fsl",
        {"version": "6.0.7.99", "fslinstaller_url": url},
        "apt",
        directives.append,
    )
    command = "\n".join(item.command for item in directives if isinstance(item, Run))
    installer = next(line for line in command.splitlines() if "curl -fsSL" in line)

    assert shlex.split(installer)[-1] == url
    assert f'"{url}"' in installer


def test_fsl_template_keeps_legacy_archive_installation() -> None:
    directives = []
    apply_builtin_template("fsl", {"version": "6.0.5.1"}, "apt", directives.append)
    command = "\n".join(item.command for item in directives if isinstance(item, Run))

    assert (
        "curl -fL https://fsl.fmrib.ox.ac.uk/fsldownloads/fsl-6.0.5.1-centos7_64.tar.gz"
    ) in command
    assert "tar -xz -C /opt/fsl-6.0.5.1 --strip-components 1" in command
    assert "bash /opt/fsl-6.0.5.1/etc/fslconf/fslpython_install.sh" in command
    assert "fslinstaller.py" not in command


def test_miniconda_template_bootstraps_python_and_pip_for_pip_install() -> None:
    directives: list[Run] = []
    apply_builtin_template(
        "miniconda",
        {
            "version": "latest",
            "env_name": "testenv",
            "env_exists": "false",
            "pip_install": "examplepkg",
            "arch": "aarch64",
        },
        "apt",
        directives.append,
    )
    command = "\n".join(item.command for item in directives if isinstance(item, Run))
    assert 'bash -c "source activate testenv' in command
    assert "if ! python -m pip --version >/dev/null 2>&1; then" in command
    assert "conda install -y" in command
    assert "--name testenv python pip" in command


@pytest.mark.parametrize(
    ("version", "options", "has_tos", "expected"),
    [
        (
            "py37_4.12.0",
            {"conda_install": "python=3.7"},
            False,
            ["install -y --name base python=3.7"],
        ),
        ("latest", {}, True, ["tos accept", "update -yq -nbase conda"]),
        (
            "py39_24.7.1-0",
            {"mamba": "true"},
            True,
            [
                "tos accept",
                "install -yq -nbase conda-libmamba-solver",
                "config --set solver libmamba",
            ],
        ),
    ],
)
def test_miniconda_runs_requested_setup_with_and_without_tos(
    tmp_path, monkeypatch, version, options, has_tos, expected
):
    from builder.template_backend import TemplateMethod

    # Execute the rendered shell with only the simulated installer tools on PATH.
    monkeypatch.setattr(TemplateMethod, "install_dependencies", lambda self: ":")
    for tool in ("curl", "bash", "rm", "sync"):
        (tmp_path / tool).symlink_to("/bin/true")
    conda = tmp_path / "conda"
    conda.write_text(
        "#!/bin/sh\n"
        'if [ "$*" = "tos --help" ]; then exit "$TOS_STATUS"; fi\n'
        'printf "%s\\n" "$*" >> "$HOME/calls"\n'
    )
    conda.chmod(0o755)
    directives = []
    apply_builtin_template(
        "miniconda",
        {"version": version, "install_path": str(tmp_path), **options},
        "apt",
        directives.append,
    )
    run = next(item for item in directives if isinstance(item, Run))
    command = render_directive(run)[0].removeprefix("RUN ").replace("\\\n", " ")
    subprocess.run(
        ["/bin/sh", "-ec", command],
        cwd=tmp_path,
        env={
            "HOME": str(tmp_path),
            "PATH": str(tmp_path),
            "TOS_STATUS": "0" if has_tos else "1",
        },
        check=True,
    )
    calls = (tmp_path / "calls").read_text().splitlines()
    assert [
        call
        for call in calls
        if call.startswith(("tos ", "update ", "install ", "config --set solver "))
    ] == expected
    assert "clean --all --yes" in calls


def test_matlabmcr_template_uses_release_named_runtime_dirs_for_r2023b() -> None:
    directives = []
    apply_builtin_template(
        "matlabmcr",
        {"version": "2023b", "install_path": "/opt/mcr"},
        "apt",
        directives.append,
    )
    env = next(item.values for item in directives if isinstance(item, Env))
    assert "/opt/mcr/R2023b/runtime/glnxa64" in env["LD_LIBRARY_PATH"]
    assert env["MATLABCMD"].strip() == "/opt/mcr/R2023b/toolbox/matlab"
    assert env["MCRROOT"].strip() == "/opt/mcr/R2023b"
    assert env["XAPPLRESDIR"].strip() == "/opt/mcr/R2023b/x11/app-defaults"


def test_matlabmcr_template_allows_legacy_ncurses_package() -> None:
    directives = []
    apply_builtin_template(
        "matlabmcr",
        {
            "version": "2019b",
            "install_path": "/opt/mcr",
            "ncurses_package": "libncurses5",
        },
        "apt",
        directives.append,
    )
    command = "\n".join(item.command for item in directives if isinstance(item, Run))
    assert "libncurses5" in command
    assert "libncurses6" not in command


def test_matlabmcr_rejects_unmapped_runtime_before_building() -> None:
    with pytest.raises(ValueError, match="Unsupported MATLAB Runtime release"):
        apply_builtin_template("matlabmcr", {"version": "2099a"}, "apt", lambda _: None)


def test_freesurfer_extracts_cached_archive_without_downloading(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from builder.template_backend import TemplateMethod

    archive = tmp_path / "freesurfer archive.tar.gz"
    with tarfile.open(archive, "w:gz") as handle:
        for name in ("bin/recon-all", "subjects/bert/omitted"):
            payload = b"fixture data"
            entry = tarfile.TarInfo(f"freesurfer/{name}")
            entry.size = len(payload)
            handle.addfile(entry, io.BytesIO(payload))
    destination = tmp_path / "installed"
    monkeypatch.setattr(TemplateMethod, "install_dependencies", lambda self: ":")
    directives = []
    apply_builtin_template(
        "freesurfer",
        {"version": "7.4.1", "install_path": str(destination), "archive": str(archive)},
        "apt",
        directives.append,
    )
    command = next(item.command for item in directives if isinstance(item, Run))
    subprocess.run(
        ["bash", "-e", "-c", "curl() { return 97; }; " + command], check=True
    )
    assert (destination / "bin/recon-all").read_bytes() == b"fixture data"
    assert not (destination / "subjects/bert").exists()
