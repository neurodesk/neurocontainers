"""Payload and failure handling of the GitHub-verified commit helper."""

import base64
import subprocess
from types import SimpleNamespace

import pytest

from fake_github_graphql import fake_github
from tools import github_verified_commit as verified


def git(directory, *args):
    return subprocess.run(
        ["git", *args], cwd=directory, check=True, capture_output=True, text=True
    ).stdout.strip()


@pytest.fixture
def checkout(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    (root / "releases" / "tool").mkdir(parents=True)
    git(root, "init", "-b", "main")
    git(root, "config", "user.name", "test")
    git(root, "config", "user.email", "test@example.com")
    git(root, "config", "core.autocrlf", "false")
    (root / "releases" / "tool" / "1.json").write_text('{"v": 1}\n', newline="\n")
    (root / "releases" / "tool" / "2.json").write_text('{"v": 2}\n', newline="\n")
    git(root, "add", ".")
    git(root, "commit", "-m", "Initial")
    remote = tmp_path / "remote.git"
    git(tmp_path, "clone", "--bare", str(root), str(remote))
    monkeypatch.setenv("RELEASE_TOKEN", "secret-token")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    with fake_github(remote) as github:
        monkeypatch.setenv("GITHUB_GRAPHQL_URL", github.url)
        yield SimpleNamespace(
            root=root, github=github, base=git(root, "rev-parse", "HEAD")
        )


def publish(checkout, *extra):
    return verified.main(
        [
            "--repo-root",
            str(checkout.root),
            "--repository",
            "example/repo",
            "--branch",
            "main",
            "--message",
            "Publish metadata [skipci]",
            *extra,
        ]
    )


def change(checkout, name="1.json", content=b'{"v": 3}\n'):
    path = checkout.root / "releases" / "tool" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)


def test_commit_carries_additions_changes_and_deletions(checkout):
    change(checkout, content='{"name": "é"}\n'.encode())
    change(checkout, "sub dir/3.json", b"\x00\xff\r\n")
    (checkout.root / "releases" / "tool" / "2.json").unlink()
    (checkout.root / "outside.json").write_text("{}")

    assert publish(checkout) == 0

    (request,) = checkout.github.requests
    assert request["branch"] == {
        "repositoryNameWithOwner": "example/repo",
        "branchName": "main",
    }
    assert request["message"] == {"headline": "Publish metadata [skipci]"}
    assert request["expectedHeadOid"] == checkout.base
    assert request["fileChanges"]["deletions"] == [{"path": "releases/tool/2.json"}]
    assert {
        item["path"]: base64.b64decode(item["contents"])
        for item in request["fileChanges"]["additions"]
    } == {
        "releases/tool/1.json": '{"name": "é"}\n'.encode(),
        "releases/tool/sub dir/3.json": b"\x00\xff\r\n",
    }
    assert checkout.github.authorizations == ["bearer secret-token"]
    assert checkout.github.git("ls-tree", "-r", "--name-only", "main").splitlines() == [
        "releases/tool/1.json",
        "releases/tool/sub dir/3.json",
    ]
    # The checkout itself is never committed to.
    assert git(checkout.root, "rev-parse", "HEAD") == checkout.base


def test_unchanged_files_send_no_request(checkout):
    change(checkout, content=b'{"v": 1}\n')

    assert publish(checkout) == 0
    assert checkout.github.requests == []


@pytest.mark.parametrize(
    "reply",
    [
        (502, "bad gateway"),
        (401, {"message": "Bad credentials"}),
        (200, "not json"),
        (200, []),
        (200, {"data": None, "errors": [{"message": "rule violation"}]}),
        (200, {"data": {"createCommitOnBranch": {"commit": None}}}),
    ],
)
def test_unconfirmed_commit_is_retryable(checkout, capsys, reply):
    change(checkout)
    checkout.github.replies.append(reply)

    assert publish(checkout) == verified.EXIT_RETRY

    output = capsys.readouterr()
    assert "GitHub did not create the commit" in output.err
    assert "secret-token" not in output.out + output.err


def test_moved_branch_is_rejected_without_replacing_it(checkout, capsys):
    change(checkout)
    github = checkout.github
    moved = github.git(
        "commit-tree", "main^{tree}", "-p", "main", "-m", "Concurrent merge"
    ).strip()
    github.before.append(lambda: github.git("update-ref", "refs/heads/main", moved))

    assert publish(checkout) == verified.EXIT_RETRY
    assert github.head() == moved
    assert "STALE_DATA" in capsys.readouterr().err


def test_file_changed_on_the_branch_since_base_is_not_replaced(checkout, capsys):
    change(checkout, content=b'{"v": "theirs"}\n')
    git(checkout.root, "commit", "-am", "Concurrent edit")
    change(checkout, content=b'{"v": "ours"}\n')

    assert publish(checkout, "--base", checkout.base) == 1
    assert checkout.github.requests == []
    assert "releases/tool/1.json changed on the branch" in capsys.readouterr().err


def test_symbolic_link_is_not_committed(checkout):
    try:
        (checkout.root / "releases" / "tool" / "link.json").symlink_to("1.json")
    except OSError:
        pytest.skip("symbolic links are unavailable")

    assert publish(checkout) == 1
    assert checkout.github.requests == []


def test_missing_token_fails_without_a_request(checkout, monkeypatch):
    change(checkout)
    monkeypatch.delenv("RELEASE_TOKEN")

    assert publish(checkout) == 1
    assert checkout.github.requests == []
