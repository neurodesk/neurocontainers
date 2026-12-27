from __future__ import annotations

import io
import zipfile
from pathlib import Path

import pytest

from builder.dockerfile import render_dockerfile
from builder.image_fingerprint import HttpResponse, RegistryClient, RegistryError
from builder.ir import Copy, Definition, Entrypoint, Env, From, User, Workdir
from builder.recipe import compile_recipe
from builder.release import write_github_release_outputs, write_release_file
from builder.run_tests import prepare_required_files, run_test_suite
from builder.staging import StagingPlan, declared_file_from_mapping, materialize_plan
from builder.template import RenderContext, TemplateError, TemplateRenderer
from builder.update_assets import rewrite_release_assets
from builder.update_bundles import read_archive_member
from builder.update_observations import _debian_newer
from builder.validation import validate_recipe_dict
from tools import one_pr_release, prune_candidate_artifacts
from workflows.container_tester import ContainerTester, ReleaseContainerDownloader


def test_jinja_sandbox_blocks_dunder_escape() -> None:
    renderer = TemplateRenderer()
    context = RenderContext(name="demo", version="1.0.0", arch="x86_64")
    with pytest.raises((TemplateError, Exception)):
        renderer.render_string(
            "{{ context.__class__.__mro__ }}",
            context,
        )
    with pytest.raises((TemplateError, Exception)):
        renderer.render_condition(
            "get_file.__globals__['__builtins__'] is not None",
            context,
        )


def test_update_assets_rejects_template_delimiters_in_upstream_names() -> None:
    class FakeResponse:
        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict:
            return {
                "assets": [
                    {
                        "name": "tool-1.0.0-{{7*7}}.tar.gz",
                        "browser_download_url": "https://github.com/org/repo/releases/download/v1.0.0/tool-1.0.0-{{7*7}}.tar.gz",
                    }
                ]
            }

    class FakeSession:
        def get(self, url: str, timeout: int = 30) -> FakeResponse:
            return FakeResponse()

    recipe_text = (
        "files:\n"
        "  - name: tarball\n"
        "    url: https://github.com/org/repo/releases/download/v0.9.0/tool-0.9.0.tar.gz\n"
    )
    with pytest.raises(ValueError, match="unsafe template delimiter"):
        rewrite_release_assets(
            recipe_text,
            {"assets": {"tarball": r"tool-.*\.tar\.gz"}},
            "org/repo",
            "v1.0.0",
            "1.0.0",
            FakeSession(),
        )


def test_staging_and_recipe_reject_path_traversal(tmp_path: Path) -> None:
    secret = tmp_path / "secret.txt"
    secret.write_text("top-secret")
    recipe_dir = tmp_path / "recipes" / "demo"
    recipe_dir.mkdir(parents=True)
    build_dir = tmp_path / "build" / "demo"
    build_dir.mkdir(parents=True)

    with pytest.raises(ValueError, match="traversal|relative"):
        declared_file_from_mapping("../escape.txt", {"contents": "x"})

    import yaml

    (recipe_dir / "build.yaml").write_text(
        yaml.safe_dump(
            {
                "name": "demo",
                "version": "1.0.0",
                "architectures": ["x86_64"],
                "categories": ["workflows"],
                "domains": ["neuroimaging"],
                "icon": "data:image/png;base64,iVBORw0KGgo=",
                "files": [{"name": "leak", "filename": str(secret)}],
                "build": {
                    "kind": "neurodocker",
                    "base-image": "ubuntu:24.04",
                    "pkg-manager": "apt",
                    "directives": [],
                },
            }
        )
    )
    with pytest.raises(ValueError, match="escapes"):
        compile_recipe(recipe_dir, architecture="x86_64")

    plan = StagingPlan(recipe_dir=recipe_dir)
    plan.add_file(declared_file_from_mapping("leak", {"filename": str(secret)}))
    with pytest.raises(ValueError, match="escapes allowed roots"):
        materialize_plan(
            plan,
            recipe_dir,
            build_dir,
            http_cache_dir=tmp_path / "httpcache",
        )


def test_validation_rejects_traversal_in_name_and_version() -> None:
    base = {
        "name": "demo",
        "version": "1.0.0",
        "architectures": ["x86_64"],
        "build": {
            "kind": "neurodocker",
            "base-image": "ubuntu:24.04",
            "pkg-manager": "apt",
            "directives": [],
        },
        "categories": ["workflows"],
        "domains": ["neuroimaging"],
        "icon": "data:image/png;base64,iVBORw0KGgo=",
    }
    with pytest.raises(ValueError):
        validate_recipe_dict({**base, "name": "../escape"})
    with pytest.raises(ValueError):
        validate_recipe_dict({**base, "version": "1.0.0\nINJECT=1"})


def test_dockerfile_rejects_directive_injection() -> None:
    with pytest.raises(ValueError, match="invalid FROM"):
        render_dockerfile(Definition(directives=[From("ubuntu:24.04\nRUN id")]))
    with pytest.raises(ValueError, match="unsafe USER"):
        render_dockerfile(
            Definition(directives=[From("ubuntu:24.04"), User("neuro; id")])
        )
    with pytest.raises(ValueError, match="invalid ENV key"):
        render_dockerfile(
            Definition(directives=[From("ubuntu:24.04"), Env({"A=1\nRUN id": "x"})])
        )
    with pytest.raises(ValueError, match="newlines"):
        render_dockerfile(
            Definition(directives=[From("ubuntu:24.04"), Workdir("/opt\nRUN id")])
        )
    with pytest.raises(ValueError, match="newlines"):
        render_dockerfile(
            Definition(directives=[From("ubuntu:24.04"), Entrypoint("/bin/sh\nRUN id")])
        )
    out = render_dockerfile(
        Definition(directives=[From("ubuntu:24.04"), Copy(('a"b',), "/opt/")])
    )
    assert 'COPY ["a\\"b",' in out


def test_github_output_and_release_path_reject_injection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out_file = tmp_path / "github_output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(out_file))
    with pytest.raises(ValueError, match="newlines"):
        write_github_release_outputs("demo\nFOO=bar", "1.0.0", {})
    with pytest.raises(ValueError, match="unsafe GITHUB_OUTPUT"):
        one_pr_release.write_output({"ok": "line1\nline2"})
    with pytest.raises(ValueError, match="escapes"):
        write_release_file(tmp_path, "../escape", "1.0.0", {})


def test_registry_client_blocks_http_and_foreign_auth_realms() -> None:
    def transport(method, url, headers, params):
        return HttpResponse(
            status_code=401,
            headers={
                "WWW-Authenticate": 'Bearer realm="http://evil.example/token",service="ghcr.io"'
            },
            body=b"",
        )

    client = RegistryClient("ghcr.io", credentials=("u", "p"), transport=transport)
    with pytest.raises(RegistryError, match="non-HTTPS"):
        client.get("/v2/org/app/manifests/latest", "application/json")

    def foreign_transport(method, url, headers, params):
        return HttpResponse(
            status_code=401,
            headers={
                "WWW-Authenticate": 'Bearer realm="https://evil.example/token",service="ghcr.io"'
            },
            body=b"",
        )

    client2 = RegistryClient(
        "ghcr.io", credentials=("u", "p"), transport=foreign_transport
    )
    with pytest.raises(RegistryError, match="untrusted auth host"):
        client2.get("/v2/org/app/manifests/latest", "application/json")


def test_run_tests_containment_and_host_script_policy(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="unsafe dataset"):
        prepare_required_files(
            [{"dataset": "../evil", "files": ["a"]}], "demo", tmp_path
        )

    fake_sif = tmp_path / "demo.sif"
    fake_sif.write_bytes(b"sif")
    suite_yaml = tmp_path / "fulltest.yaml"
    suite_yaml.write_text(
        "name: demo\nversion: 1.0.0\ntest_data:\n  output_dir: ../outside\ntests: []\n"
    )
    with pytest.raises(ValueError, match="escapes"):
        run_test_suite(
            suite_yaml,
            tmp_path,
            tmp_path / "work",
            container_override=str(fake_sif),
        )

    host_script_yaml = tmp_path / "host_script.yaml"
    host_script_yaml.write_text(
        "name: demo\n"
        "version: 1.0.0\n"
        "setup:\n"
        "  host_script: echo should-not-run\n"
        "tests: []\n"
    )
    result = run_test_suite(
        host_script_yaml,
        tmp_path,
        tmp_path / "work2",
        container_override=str(fake_sif),
        allow_host_scripts=False,
    )
    assert result.failed == 1
    assert "disabled by runner policy" in result.results[0].message


def test_container_tester_blocks_builtin_traversal_and_prefix_bypass(
    tmp_path: Path,
) -> None:
    tester = ContainerTester()
    result = tester._run_builtin_test(
        "demo.sif", {"name": "evil", "builtin": "../../etc/passwd"}
    )
    assert result["status"] == "failed"
    assert "Disallowed builtin test" in result["stderr"]

    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    sibling = tmp_path / "cache-other"
    sibling.mkdir()
    victim = sibling / "important.simg"
    victim.write_text("keep")

    downloader = ReleaseContainerDownloader(cache_dir=str(cache_dir))
    assert downloader.cleanup_downloaded_container(str(victim)) is False
    assert victim.exists()


def test_prune_candidate_artifacts_rejects_foreign_link_host() -> None:
    gh = prune_candidate_artifacts.GitHub(token="secret")
    with pytest.raises(ValueError, match="unexpected origin"):
        gh._request("GET", "https://evil.example/actions/artifacts")


def test_update_observations_rejects_invalid_debian_version() -> None:
    with pytest.raises(ValueError, match="invalid Debian version"):
        _debian_newer("--help", "1.0-1")


def test_update_bundles_zip_member_size_enforced() -> None:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("info.txt", "A" * 70000)

    class FakeResponse:
        url = "https://example.com/archive.zip"
        headers = {}

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def raise_for_status(self) -> None:
            return None

        def iter_content(self, chunk_size: int):
            yield buf.getvalue()

    class FakeSession:
        def get(self, url: str, stream: bool = True, timeout: int = 60):
            return FakeResponse()

    with pytest.raises(ValueError, match="bounded member"):
        read_archive_member(
            FakeSession(), "https://example.com/archive.zip", "info.txt"
        )


def test_icon_validation_blocks_unsafe_svg_and_oversized_payloads() -> None:
    import base64
    from builder.validation import validate_container_icon

    def svg_uri(xml_text: str) -> str:
        encoded = base64.b64encode(xml_text.encode("utf-8")).decode("ascii")
        return f"data:image/svg+xml;base64,{encoded}"

    # Clean SVG passes
    validate_container_icon(
        None,
        None,
        svg_uri('<svg xmlns="http://www.w3.org/2000/svg"><circle r="5"/></svg>'),
    )
    # Script element rejected
    with pytest.raises(ValueError, match="forbidden element"):
        validate_container_icon(
            None, None, svg_uri("<svg><script>alert(1)</script></svg>")
        )
    # Event handler rejected
    with pytest.raises(ValueError, match="event attribute"):
        validate_container_icon(None, None, svg_uri('<svg onload="alert(1)"/>'))
    # External href / SSRF rejected
    with pytest.raises(ValueError, match="external or script reference"):
        validate_container_icon(
            None,
            None,
            svg_uri(
                '<svg xmlns:xlink="http://www.w3.org/1999/xlink">'
                '<image xlink:href="http://169.254.169.254/latest/meta-data/"/>'
                "</svg>"
            ),
        )
    # DOCTYPE/ENTITY rejected
    with pytest.raises(ValueError, match="DOCTYPE"):
        validate_container_icon(
            None,
            None,
            svg_uri('<!DOCTYPE svg [<!ENTITY x SYSTEM "file:///etc/passwd">]><svg/>'),
        )
    # Unsupported MIME rejected
    with pytest.raises(ValueError, match="not supported"):
        validate_container_icon(None, None, "data:image/x-icon;base64,AAAB")
    # Oversized icon rejected
    huge = base64.b64encode(b"\x00" * (256 * 1024 + 1)).decode("ascii")
    with pytest.raises(ValueError, match="exceeds maximum"):
        validate_container_icon(None, None, f"data:image/png;base64,{huge}")


def test_run_tests_cli_no_host_scripts_flag_threads_policy(tmp_path: Path, monkeypatch):
    from builder import run_tests

    suite_file = tmp_path / "demo.yaml"
    suite_file.write_text("name: demo\nversion: 1.0.0\ntests: []\n", encoding="utf-8")
    captured: list[bool] = []

    def fake_run_test_suite(*args, **kwargs):
        captured.append(kwargs.get("allow_host_scripts", True))
        return run_tests.TestSuiteResult(
            name="demo",
            container="demo.simg",
            total=0,
            passed=0,
            failed=0,
            skipped=0,
            duration=0.0,
            results=[],
        )

    monkeypatch.setattr(run_tests, "run_test_suite", fake_run_test_suite)
    monkeypatch.setattr(
        "sys.argv",
        [
            "run_tests.py",
            str(suite_file),
            "--work-dir",
            str(tmp_path / "work"),
            "--containers-dir",
            str(tmp_path / "containers"),
            "--no-log",
            "--no-jsonl",
            "--no-host-scripts",
        ],
    )
    assert run_tests.main() == 0
    assert captured == [False]
