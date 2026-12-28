"""Object storage cleanup follows published domains and current releases."""

import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import quote

import pytest

from tools import cleanup_stale_containers as cleanup


@pytest.fixture(autouse=True)
def example_catalog_context(monkeypatch):
    monkeypatch.setattr(
        cleanup,
        "SOURCE_REPOSITORIES",
        frozenset({"example/neuro", "example/micro"}),
    )
    monkeypatch.setattr(cleanup, "load_download_list", lambda: set())


@pytest.fixture
def public_inventory(monkeypatch):
    monkeypatch.setattr(
        cleanup,
        "inspect_published_containers",
        lambda: SimpleNamespace(
            ids=frozenset({"served_1.0_20250101"}), revision="123", root_hash="a" * 40
        ),
    )


@pytest.mark.parametrize("dry_run", [False, True])
def test_cleanup_keeps_served_image_while_replacement_is_pending(
    tmp_path: Path, monkeypatch, capsys, dry_run: bool
) -> None:
    monkeypatch.setattr(cleanup, "SOURCE_REPOSITORIES", frozenset({"example/neuro"}))
    catalog = tmp_path / "catalog"
    catalog.mkdir()
    domain(
        catalog,
        "neuroimaging",
        ["Example/neuro"],
        {
            "tool": {
                "apps": {"tool 1.0": {"version": "20261030"}},
                "categories": ["statistics"],
            }
        },
    )
    sources = tmp_path / "sources"
    release(sources, "Example/neuro", "tool", "20261030")
    monkeypatch.setattr(
        cleanup,
        "inspect_published_containers",
        lambda: SimpleNamespace(
            ids=frozenset({"tool_1.0_20261005"}),
            revision="70787",
            root_hash="a" * 40,
        ),
    )
    objects = ["tool_1.0_20261005.simg", "unreferenced_1.0_20200101.simg"]
    monkeypatch.setattr(
        cleanup,
        "list_nectar_objects",
        lambda _: [{"Path": key, "ModTime": "2000-01-01T00:00:00Z"} for key in objects],
    )
    monkeypatch.setattr(
        cleanup,
        "list_s3_objects",
        lambda _: [
            {"Key": key, "LastModified": "2000-01-01T00:00:00Z"} for key in objects
        ],
    )
    calls = []
    monkeypatch.setattr(
        cleanup.subprocess, "run", lambda command, **_: calls.append(command)
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "cleanup",
            "--s3-bucket",
            "neurocontainers",
            "--catalog-root",
            str(catalog),
            "--sources-root",
            str(sources),
            "--retention-days",
            "7",
            "--dry-run" if dry_run else "--apply",
        ],
    )

    cleanup.main()

    if dry_run:
        assert calls == []
        output = capsys.readouterr().out
        assert (
            "Would delete unreferenced Nectar object: nectar:/neurodesk/unreferenced_1.0_20200101.simg"
            in output
        )
        assert (
            "Would delete unreferenced AWS object: s3://neurocontainers/unreferenced_1.0_20200101.simg"
            in output
        )
        assert "tool_1.0_20261005.simg" not in output
        return

    assert calls == [
        ["rclone", "deletefile", "nectar:/neurodesk/unreferenced_1.0_20200101.simg"],
        [
            "aws",
            "s3api",
            "delete-object",
            "--bucket",
            "neurocontainers",
            "--key",
            "unreferenced_1.0_20200101.simg",
            "--no-cli-pager",
        ],
    ]


def domain(root: Path, name: str, repositories: list[str], catalog: dict) -> None:
    registry_path = root / "domains.json"
    registry = (
        json.loads(registry_path.read_text())
        if registry_path.exists()
        else {"domains": {}}
    )
    registry["domains"][name] = {"source_repositories": repositories}
    registry_path.write_text(json.dumps(registry))
    directory = root / name
    directory.mkdir()
    (directory / "apps.json").write_text(json.dumps(catalog) + "\n")


def release(sources: Path, repository: str, tool: str, date: str) -> None:
    directory = sources / quote(repository, safe="") / "releases" / tool
    directory.mkdir(parents=True)
    (directory / "1.0.json").write_text(
        json.dumps({"apps": {f"{tool} 1.0": {"version": date}}})
    )


@pytest.mark.parametrize("dry_run", [False, True])
def test_cleanup_protects_every_domain_and_source_release(
    tmp_path: Path, monkeypatch, capsys, dry_run: bool, public_inventory
) -> None:
    catalog = tmp_path / "catalog"
    catalog.mkdir()
    domain(
        catalog,
        "neuroimaging",
        ["Example/neuro"],
        {
            "published": {
                "apps": {"published 1.0": {"version": "20250101"}},
                "categories": ["statistics"],
            }
        },
    )
    domain(
        catalog,
        "microscopy",
        ["Example/micro"],
        {
            "viewer": {
                "apps": {
                    "viewerGUI-viewer 2.0": {
                        "version": "20250104",
                        "image": "viewer_2.0",
                    }
                },
                "categories": ["visualization"],
            }
        },
    )
    sources = tmp_path / "sources"
    release(sources, "Example/neuro", "neuro", "20250102")
    release(sources, "Example/micro", "micro", "20250103")
    old = "2000-01-01T00:00:00Z"
    recent = "2999-01-01T00:00:00Z"
    objects = [
        "published_1.0_20250101.simg",
        "neuro_1.0_20250102.simg",
        "micro_1.0_20250103.simg",
        "viewer_2.0_20250104.simg",
        "stale_1.0_20200101.simg",
        "recent_1.0_20261010.simg",
    ]
    monkeypatch.setattr(
        cleanup,
        "list_nectar_objects",
        lambda _: [
            {"Path": key, "ModTime": recent if key.startswith("recent") else old}
            for key in objects
            + [
                "promotion-staging/"
                + "a" * 40
                + "/published/published_1.0_20250101.simg",
                "orphan_1.0_20200101.simg/slo/segment",
                "nested/unreferenced_1.0_20200101.simg",
            ]
        ],
    )
    monkeypatch.setattr(
        cleanup,
        "list_s3_objects",
        lambda _: [
            {"Key": key, "LastModified": recent if key.startswith("recent") else old}
            for key in objects
        ],
    )
    calls = []
    monkeypatch.setattr(
        cleanup.subprocess, "run", lambda command, **_: calls.append(command)
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "cleanup",
            "--s3-bucket",
            "neurocontainers",
            "--catalog-root",
            str(catalog),
            "--sources-root",
            str(sources),
            "--retention-days",
            "7",
            "--dry-run" if dry_run else "--apply",
        ],
    )

    cleanup.main()

    if dry_run:
        assert calls == []
        output = capsys.readouterr().out
        assert (
            "Would delete unreferenced Nectar object: nectar:/neurodesk/stale_1.0_20200101.simg"
            in output
        )
        assert "promotion-staging" not in output
        assert "nested/" not in output
        return

    assert calls == [
        ["rclone", "deletefile", "nectar:/neurodesk/stale_1.0_20200101.simg"],
        [
            "aws",
            "s3api",
            "delete-object",
            "--bucket",
            "neurocontainers",
            "--key",
            "stale_1.0_20200101.simg",
            "--no-cli-pager",
        ],
    ]


@pytest.mark.parametrize("dry_run", [False, True])
def test_unavailable_public_inventory_stops_before_storage_access(
    tmp_path: Path, monkeypatch, dry_run: bool
) -> None:
    monkeypatch.setattr(cleanup, "SOURCE_REPOSITORIES", frozenset({"example/neuro"}))
    domain(
        tmp_path,
        "neuroimaging",
        ["Example/neuro"],
        {
            "tool": {
                "apps": {"tool 1.0": {"version": "20261030"}},
                "categories": ["statistics"],
            }
        },
    )
    monkeypatch.setattr(
        cleanup, "load_source_release_keys", lambda *_: {"tool_1.0_20261030.simg"}
    )

    def unavailable():
        raise cleanup.PublicationUnavailable("signature verification failed")

    monkeypatch.setattr(cleanup, "inspect_published_containers", unavailable)
    monkeypatch.setattr(
        cleanup, "list_nectar_objects", lambda _: pytest.fail("storage accessed")
    )
    monkeypatch.setattr(
        cleanup, "list_s3_objects", lambda _: pytest.fail("storage accessed")
    )
    monkeypatch.setattr(
        cleanup.subprocess,
        "run",
        lambda *_args, **_kwargs: pytest.fail("storage mutated"),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "cleanup",
            "--s3-bucket",
            "neurocontainers",
            "--catalog-root",
            str(tmp_path),
            "--dry-run" if dry_run else "--apply",
        ],
    )

    with pytest.raises(SystemExit, match="Cannot protect public CVMFS images"):
        cleanup.main()


def test_bad_catalog_stops_before_storage_access(tmp_path: Path, monkeypatch) -> None:
    domain(
        tmp_path,
        "neuroimaging",
        ["Example/neuro"],
        {
            "published": {
                "apps": {"published 1.0": {"version": "20250101", "image": "../bad"}},
                "categories": ["statistics"],
            }
        },
    )
    monkeypatch.setattr(
        cleanup, "list_nectar_objects", lambda _: pytest.fail("storage accessed")
    )
    monkeypatch.setattr(
        cleanup, "list_s3_objects", lambda _: pytest.fail("storage accessed")
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "cleanup",
            "--s3-bucket",
            "neurocontainers",
            "--catalog-root",
            str(tmp_path),
            "--apply",
        ],
    )

    with pytest.raises(SystemExit, match="Invalid image"):
        cleanup.main()


def test_gui_only_catalog_without_image_fails_closed(tmp_path: Path) -> None:
    domain(
        tmp_path,
        "neuroimaging",
        ["Example/neuro"],
        {
            "viewer": {
                "apps": {"viewerGUI-viewer 2.0": {"version": "20250104"}},
                "categories": ["visualization"],
            }
        },
    )

    with pytest.raises(SystemExit, match="Image required"):
        cleanup.load_domain_catalog(tmp_path)


def test_new_source_without_releases_is_allowed_but_missing_checkout_fails(
    tmp_path: Path,
) -> None:
    sources = tmp_path / "sources"
    empty = sources / quote("Example/empty", safe="")
    empty.mkdir(parents=True)

    assert cleanup.load_source_release_keys({"Example/empty"}, sources) == set()
    with pytest.raises(SystemExit, match="Source checkout not found"):
        cleanup.load_source_release_keys({"Example/missing"}, sources)


NEURO = {
    "tool": {
        "apps": {"tool 1.0": {"version": "20261030"}},
        "categories": ["statistics"],
    }
}


def eessi_only_domain(root: Path, **changes) -> None:
    """Add astronomy without source repositories, as the live catalog has it."""
    domain(root, "neuroimaging", ["Example/neuro"], NEURO)
    domain(root, "astronomy", [], changes.pop("apps", {}))
    registry = json.loads((root / "domains.json").read_text())
    config = registry["domains"]["astronomy"]
    config["eessi_stacks"] = ["2026.06"]
    config["eessiCatalogUrl"] = "https://catalog.example/astronomy/eessi.json"
    for key, value in changes.items():
        if value is None:
            del config[key]
        else:
            config[key] = value
    (root / "domains.json").write_text(json.dumps(registry))


def test_eessi_only_domain_does_not_change_what_is_protected(tmp_path: Path) -> None:
    containers, both = tmp_path / "containers", tmp_path / "both"
    containers.mkdir()
    both.mkdir()
    domain(containers, "neuroimaging", ["Example/neuro"], NEURO)
    eessi_only_domain(both)

    protected = cleanup.load_domain_catalog(both)

    assert protected == ({"tool_1.0_20261030.simg"}, {"Example/neuro"})
    assert protected == cleanup.load_domain_catalog(containers)


@pytest.mark.parametrize(
    "changes, message",
    [
        ({"eessi_stacks": None}, "No source repositories for astronomy"),
        ({"eessi_stacks": []}, "No source repositories for astronomy"),
        ({"eessi_stacks": "2026.06"}, "No source repositories for astronomy"),
        ({"eessi_stacks": ["2026.06", "latest"]}, "No source repositories for"),
        ({"eessi_stacks": ["latest"]}, "No source repositories for astronomy"),
        ({"source_repositories": None}, "No source repositories for astronomy"),
        ({"source_repositories": "Example/neuro"}, "No source repositories for"),
        ({"eessiCatalogUrl": None}, "EESSI catalog address of astronomy"),
        ({"apps": NEURO}, "astronomy lists images but no source repositories"),
    ],
)
def test_domain_without_sources_stops_unless_it_is_eessi_only(
    tmp_path: Path, changes: dict, message: str
) -> None:
    eessi_only_domain(tmp_path, **changes)

    with pytest.raises(SystemExit, match=message):
        cleanup.load_domain_catalog(tmp_path)


@pytest.mark.parametrize("own_folder", [False, True])
def test_misspelt_domain_stops(tmp_path: Path, own_folder: bool) -> None:
    eessi_only_domain(tmp_path)
    path = tmp_path / "domains.json"
    path.write_text(path.read_text().replace('"astronomy":', '"astronmy":'))
    if own_folder:
        (tmp_path / "astronomy").rename(tmp_path / "astronmy")

    with pytest.raises(SystemExit, match="astronmy"):
        cleanup.load_domain_catalog(tmp_path)


def forbid_storage(monkeypatch) -> None:
    def forbidden(*_args, **_kwargs):
        pytest.fail("went on to sources or storage")

    for name in (
        "load_source_release_keys",
        "load_download_list",
        "inspect_published_containers",
        "list_nectar_objects",
        "list_s3_objects",
    ):
        monkeypatch.setattr(cleanup, name, forbidden)
    monkeypatch.setattr(cleanup.subprocess, "run", forbidden)


def run_cleanup(monkeypatch, catalog: Path, *options: str) -> None:
    monkeypatch.setattr(
        sys,
        "argv",
        ["cleanup", "--s3-bucket", "b", "--catalog-root", str(catalog), *options],
    )
    cleanup.main()


def test_container_domain_that_loses_its_source_stops(
    tmp_path: Path, monkeypatch
) -> None:
    """It looks like an EESSI-only domain, but its releases need protection."""
    eessi_only_domain(tmp_path)
    forbid_storage(monkeypatch)

    with pytest.raises(SystemExit, match=r"missing \['example/micro'\]"):
        run_cleanup(monkeypatch, tmp_path, "--apply")


def test_unlisted_source_stops(tmp_path: Path, monkeypatch) -> None:
    domain(tmp_path, "neuroimaging", ["Example/neuro", "Example/new"], NEURO)
    domain(tmp_path, "microscopy", ["Example/micro"], {})
    forbid_storage(monkeypatch)

    with pytest.raises(SystemExit, match=r"unexpected \['example/new'\]"):
        run_cleanup(monkeypatch, tmp_path, "--apply")


def test_image_name_that_already_ends_in_the_build_date(tmp_path: Path) -> None:
    app = {"version": "20260101", "image": "renamed_arm64_1_20260101"}
    apps = {"renamed": {"apps": {"renamed 1": app}, "categories": ["statistics"]}}
    domain(tmp_path, "neuroimaging", ["Example/neuro"], apps)
    releases = tmp_path / "releases/renamed"
    releases.mkdir(parents=True)
    (releases / "1.json").write_text(json.dumps({"apps": apps["renamed"]["apps"]}))

    expected = {
        "renamed_arm64_1_20260101.simg",
        "renamed_arm64_1_20260101_20260101.simg",
    }
    assert cleanup.load_domain_catalog(tmp_path)[0] == expected
    assert cleanup.load_release_keys(tmp_path / "releases") == expected


LOAD_DOWNLOAD_LIST = cleanup.load_download_list


def one_source(monkeypatch, tmp_path: Path, releases: bool = True) -> list[str]:
    monkeypatch.setattr(cleanup, "SOURCE_REPOSITORIES", frozenset({"example/neuro"}))
    domain(tmp_path, "neuroimaging", ["Example/neuro"], NEURO)
    sources = tmp_path / "sources"
    if releases:
        release(sources, "Example/neuro", "tool", "20261030")
    else:
        (sources / quote("Example/neuro", safe="")).mkdir(parents=True)
    return ["--sources-root", str(sources)]


@pytest.fixture
def serve_download_list(monkeypatch):
    """Serve the download list over HTTP, so that broken answers are real ones."""
    servers = []

    def serve(body: bytes, status: int = 200, length: int | None = -1) -> None:
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(status)
                if length is not None:
                    self.send_header(
                        "Content-Length", str(len(body) if length < 0 else length)
                    )
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args):
                pass

        server = HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        servers.append(server)
        monkeypatch.setattr(cleanup, "load_download_list", LOAD_DOWNLOAD_LIST)
        monkeypatch.setattr(
            cleanup, "DOWNLOAD_LIST", f"http://127.0.0.1:{server.server_port}/log.txt"
        )

    yield serve
    for server in servers:
        server.shutdown()
        server.server_close()


def test_image_on_the_download_list_is_kept(
    tmp_path: Path, monkeypatch, capsys, public_inventory, serve_download_list
) -> None:
    options = one_source(monkeypatch, tmp_path)
    serve_download_list(b"tool_1.0_20261005 categories:other,\n")
    names = ["tool_1.0_20261005.simg", "tool_1.0_20260901.simg"]
    old = "2000-01-01T00:00:00Z"
    monkeypatch.setattr(
        cleanup,
        "list_nectar_objects",
        lambda _: [{"Path": name, "ModTime": old} for name in names],
    )
    monkeypatch.setattr(
        cleanup,
        "list_s3_objects",
        lambda _: [{"Key": name, "LastModified": old} for name in names],
    )

    run_cleanup(monkeypatch, tmp_path, *options)

    output = capsys.readouterr().out
    assert output.count("Would delete unreferenced") == 2
    assert output.count("tool_1.0_20260901.simg") == 2
    assert "tool_1.0_20261005.simg" not in output


LIST_LINE = b"tool_1.0_20261005 categories:other,\n"


@pytest.mark.parametrize(
    "answer",
    [
        {"body": b""},
        {"body": b"<html>not the list</html>"},
        {"body": LIST_LINE, "status": 503},
        {"body": LIST_LINE, "status": 206},
        {"body": LIST_LINE, "length": 2 * len(LIST_LINE)},
        {"body": LIST_LINE, "length": None},
    ],
    ids=["empty", "not-a-list", "error", "partial", "cut-off", "unknown-length"],
)
def test_unreadable_download_list_stops(
    tmp_path: Path, monkeypatch, serve_download_list, answer: dict
) -> None:
    options = one_source(monkeypatch, tmp_path)
    load = cleanup.load_source_release_keys
    forbid_storage(monkeypatch)
    monkeypatch.setattr(cleanup, "load_source_release_keys", load)
    serve_download_list(**answer)

    with pytest.raises(SystemExit, match="Cannot read the download list"):
        run_cleanup(monkeypatch, tmp_path, "--apply", *options)


def test_source_without_any_release_stops(tmp_path: Path, monkeypatch) -> None:
    options = one_source(monkeypatch, tmp_path, releases=False)
    load = cleanup.load_source_release_keys
    forbid_storage(monkeypatch)
    monkeypatch.setattr(cleanup, "load_source_release_keys", load)

    with pytest.raises(SystemExit, match="have no releases"):
        run_cleanup(monkeypatch, tmp_path, "--apply", *options)


def test_s3_download_named_in_retirement_notice_is_kept(
    tmp_path: Path, monkeypatch, capsys, public_inventory
) -> None:
    options = one_source(monkeypatch, tmp_path)
    monkeypatch.setattr(cleanup, "list_nectar_objects", lambda _: [])
    monkeypatch.setattr(cleanup, "RETIRED_S3_FILES", {"retired_1.0_20240101.simg"})
    monkeypatch.setattr(
        cleanup,
        "list_s3_objects",
        lambda _: [
            {"Key": f"retired_1.0_{date}.simg", "LastModified": "2024-01-02T00:00:00Z"}
            for date in ["20240101", "20240102"]
        ],
    )
    run_cleanup(monkeypatch, tmp_path, *options)
    output = capsys.readouterr().out
    assert "retired_1.0_20240101.simg" not in output
    assert "retired_1.0_20240102.simg" in output
