#!/usr/bin/env python3
"""Commit working-tree changes to a branch as a GitHub-verified commit.

GitHub signs commits created by the ``createCommitOnBranch`` GraphQL mutation,
so automation can publish without holding a signing key. Nothing is committed or
pushed with Git.

GitHub creates the commit only while the branch still points at the local HEAD.
Exit status 75 means GitHub did not confirm the commit: update the checkout,
revalidate and run again. A rerun after a lost response finds nothing to commit.
Any other non-zero status is not retryable.
"""

from __future__ import annotations

import argparse
import base64
import http.client
import json
import os
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Sequence
from pathlib import Path
from typing import Any

DEFAULT_API_URL = "https://api.github.com/graphql"
DEFAULT_REST_API_URL = "https://api.github.com"
EXIT_RETRY = 75
USER_AGENT = "neurocontainers-release"
MUTATION = """
mutation($input: CreateCommitOnBranchInput!) {
  createCommitOnBranch(input: $input) {
    commit { oid url }
  }
}
"""


class CommitNotCreated(RuntimeError):
    """GitHub did not confirm the commit."""


def run_git(repo: Path, *args: str) -> str:
    """Run Git in ``repo`` and return its stdout."""
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
    ).stdout


def blob_oid(repo: Path, revision: str, path: str) -> str | None:
    """Return the blob at ``revision:path``, or None when the path is absent."""
    result = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "--verify", f"{revision}:{path}"],
        capture_output=True,
        text=True,
    )
    return result.stdout.strip() if result.returncode == 0 else None


def normalize_pathspecs(repo: Path, pathspecs: str | Sequence[str]) -> list[str]:
    """Convert pathspecs to repo-relative POSIX strings."""
    raw = [pathspecs] if isinstance(pathspecs, str) else list(pathspecs)
    if not raw:
        raise ValueError("At least one path is required")
    resolved_repo = repo.resolve()
    normalized: list[str] = []
    for item in raw:
        candidate = Path(item)
        if candidate.is_absolute():
            normalized.append(candidate.resolve().relative_to(resolved_repo).as_posix())
        else:
            normalized.append(candidate.as_posix())
    return normalized


def file_changes(
    repo: Path, pathspecs: str | Sequence[str], base: str | None = None
) -> dict[str, list[dict[str, str]]]:
    """Describe how files matching ``pathspecs`` differ from HEAD.

    The mutation replaces whole files. With ``base``, refuse to replace a file
    that the branch changed after that revision, as a Git rebase would.
    """
    specs = normalize_pathspecs(repo, pathspecs)
    if base:
        run_git(repo, "rev-parse", "--verify", f"{base}^{{commit}}")
    status = run_git(
        repo,
        "status",
        "--porcelain",
        "-z",
        "--untracked-files=all",
        "--no-renames",
        "--",
        *specs,
    )
    additions: list[dict[str, str]] = []
    deletions: list[dict[str, str]] = []
    for path in sorted(entry[3:] for entry in status.split("\0") if entry):
        file = repo / path
        if file.is_symlink():
            raise RuntimeError(f"Cannot commit a symbolic link: {path}")
        committed = blob_oid(repo, "HEAD", path)
        current = (
            run_git(repo, "hash-object", "--no-filters", "--", path).strip()
            if file.is_file()
            else None
        )
        if current == committed:
            continue
        if base and blob_oid(repo, base, path) != committed:
            raise RuntimeError(
                f"{path} changed on the branch after {base}; refusing to replace it"
            )
        if current is None:
            deletions.append({"path": path})
        else:
            contents = base64.b64encode(file.read_bytes()).decode("ascii")
            additions.append({"path": path, "contents": contents})
    return {"additions": additions, "deletions": deletions}


def create_branch_ref(
    rest_api_url: str, token: str, repository: str, branch: str, sha: str
) -> None:
    """Create ``refs/heads/<branch>`` pointing at ``sha`` via the REST API."""
    url = f"{rest_api_url.rstrip('/')}/repos/{repository}/git/refs"
    request = urllib.request.Request(
        url,
        data=json.dumps({"ref": f"refs/heads/{branch}", "sha": sha}).encode("utf-8"),
        headers={
            "Authorization": f"bearer {token}",
            "Accept": "application/vnd.github+json",
            "Content-Type": "application/json",
            "User-Agent": USER_AGENT,
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=60):
            return
    except urllib.error.HTTPError as error:
        detail = error.read(500).decode("utf-8", errors="replace")
        if error.code == 422:
            raise RuntimeError(
                f"Could not create branch {branch}: HTTP 422: {detail}"
            ) from error
        raise CommitNotCreated(
            f"Could not create branch {branch}: HTTP {error.code}: {detail}"
        ) from error
    except (OSError, http.client.HTTPException) as error:
        raise CommitNotCreated(f"Could not create branch {branch}: {error}") from error


def delete_branch_if_at(
    rest_api_url: str, token: str, repository: str, branch: str, expected_sha: str
) -> None:
    """Best-effort cleanup of a newly created branch that never received a commit."""
    quoted = urllib.parse.quote(branch, safe="/")
    base_url = rest_api_url.rstrip("/")
    headers = {
        "Authorization": f"bearer {token}",
        "Accept": "application/vnd.github+json",
        "User-Agent": USER_AGENT,
    }
    try:
        check = urllib.request.Request(
            f"{base_url}/repos/{repository}/git/ref/heads/{quoted}",
            headers=headers,
            method="GET",
        )
        with urllib.request.urlopen(check, timeout=30) as response:
            ref_body = json.load(response)
        if ref_body.get("object", {}).get("sha") != expected_sha:
            return
        delete = urllib.request.Request(
            f"{base_url}/repos/{repository}/git/refs/heads/{quoted}",
            headers=headers,
            method="DELETE",
        )
        with urllib.request.urlopen(delete, timeout=30):
            return
    except (OSError, http.client.HTTPException, ValueError):
        return


def create_commit(api_url: str, token: str, commit_input: dict[str, Any]) -> str:
    """Send one ``createCommitOnBranch`` mutation and return the commit URL."""
    request = urllib.request.Request(
        api_url,
        data=json.dumps(
            {"query": MUTATION, "variables": {"input": commit_input}}
        ).encode("utf-8"),
        headers={
            "Authorization": f"bearer {token}",
            "Content-Type": "application/json",
            "User-Agent": USER_AGENT,
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            body = json.load(response)
    except urllib.error.HTTPError as error:
        detail = error.read(500).decode("utf-8", errors="replace")
        raise CommitNotCreated(f"HTTP {error.code}: {detail}") from error
    except (OSError, http.client.HTTPException, ValueError) as error:
        raise CommitNotCreated(f"Request failed: {error}") from error
    try:
        url = body["data"]["createCommitOnBranch"]["commit"]["url"]
    except (KeyError, TypeError):
        url = None
    if not url or body.get("errors"):
        raise CommitNotCreated(f"Unexpected response: {json.dumps(body)[:1000]}")
    return url


def commit_working_tree(
    repo_root: Path,
    repository: str,
    branch: str,
    message: str,
    token: str,
    *,
    pathspecs: str | Sequence[str] = "releases",
    body: str | None = None,
    base: str | None = None,
    create_branch: bool = False,
    graphql_url: str | None = None,
    rest_api_url: str | None = None,
) -> str | None:
    """Commit working-tree changes matching ``pathspecs`` as a verified commit."""
    changes = file_changes(repo_root, pathspecs, base)
    if not changes["additions"] and not changes["deletions"]:
        return None
    head_oid = run_git(repo_root, "rev-parse", "HEAD").strip()
    api_graphql = graphql_url or os.environ.get("GITHUB_GRAPHQL_URL") or DEFAULT_API_URL
    api_rest = rest_api_url or os.environ.get("GITHUB_API_URL") or DEFAULT_REST_API_URL
    if create_branch:
        create_branch_ref(api_rest, token, repository, branch, head_oid)
    commit_message: dict[str, str] = {"headline": message}
    if body:
        commit_message["body"] = body
    try:
        return create_commit(
            api_graphql,
            token,
            {
                "branch": {
                    "repositoryNameWithOwner": repository,
                    "branchName": branch,
                },
                "message": commit_message,
                "expectedHeadOid": head_oid,
                "fileChanges": changes,
            },
        )
    except Exception:
        if create_branch:
            delete_branch_if_at(api_rest, token, repository, branch, head_oid)
        raise


def parser() -> argparse.ArgumentParser:
    """Build the command-line parser."""
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("--repo-root", type=Path, default=Path("."))
    result.add_argument("--repository", default=os.environ.get("GITHUB_REPOSITORY"))
    result.add_argument("--branch", required=True)
    result.add_argument("--directory", default="releases")
    result.add_argument(
        "--path",
        action="append",
        dest="paths",
        help="Specific repo path(s) to commit instead of --directory",
    )
    result.add_argument("--message", required=True, help="Commit headline")
    result.add_argument("--body", help="Optional commit message body")
    result.add_argument(
        "--base", help="Revision the new file contents were approved against"
    )
    result.add_argument(
        "--create-branch",
        action="store_true",
        help="Create --branch at HEAD before committing",
    )
    result.add_argument(
        "--token-env",
        default="RELEASE_TOKEN",
        help="Environment variable holding the GitHub token",
    )
    return result


def main(argv: list[str] | None = None) -> int:
    """Commit the changes under selected paths of the checkout."""
    args = parser().parse_args(argv)
    token = os.environ.get(args.token_env)
    if not token or not args.repository:
        print(f"{args.token_env} and --repository are required", file=sys.stderr)
        return 1
    pathspecs: str | Sequence[str] = args.paths if args.paths else args.directory
    try:
        url = commit_working_tree(
            args.repo_root,
            args.repository,
            args.branch,
            args.message,
            token,
            pathspecs=pathspecs,
            body=args.body,
            base=args.base,
            create_branch=args.create_branch,
        )
    except CommitNotCreated as error:
        print(f"GitHub did not create the commit: {error}", file=sys.stderr)
        return EXIT_RETRY
    except (RuntimeError, ValueError) as error:
        print(error, file=sys.stderr)
        return 1
    if url is None:
        scope = ", ".join(args.paths) if args.paths else f"{args.directory}/"
        print(f"No changes to commit under {scope}")
        return 0
    print(f"Created {url}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
