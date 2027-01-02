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
import urllib.request
from pathlib import Path
from typing import Any

DEFAULT_API_URL = "https://api.github.com/graphql"
EXIT_RETRY = 75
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


def file_changes(
    repo: Path, directory: str, base: str | None = None
) -> dict[str, list[dict[str, str]]]:
    """Describe how the files under ``directory`` differ from HEAD.

    The mutation replaces whole files. With ``base``, refuse to replace a file
    that the branch changed after that revision, as a Git rebase would.
    """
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
        directory,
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
            "User-Agent": "neurocontainers-release",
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


def parser() -> argparse.ArgumentParser:
    """Build the command-line parser."""
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("--repo-root", type=Path, default=Path("."))
    result.add_argument("--repository", default=os.environ.get("GITHUB_REPOSITORY"))
    result.add_argument("--branch", required=True)
    result.add_argument("--directory", default="releases")
    result.add_argument("--message", required=True, help="Commit headline")
    result.add_argument(
        "--base", help="Revision the new file contents were approved against"
    )
    return result


def main(argv: list[str] | None = None) -> int:
    """Commit the changes under one directory of the checkout."""
    args = parser().parse_args(argv)
    token = os.environ.get("RELEASE_TOKEN")
    if not token or not args.repository:
        print("RELEASE_TOKEN and --repository are required", file=sys.stderr)
        return 1
    try:
        changes = file_changes(args.repo_root, args.directory, args.base)
        if not changes["additions"] and not changes["deletions"]:
            print(f"No changes to commit under {args.directory}/")
            return 0
        url = create_commit(
            os.environ.get("GITHUB_GRAPHQL_URL") or DEFAULT_API_URL,
            token,
            {
                "branch": {
                    "repositoryNameWithOwner": args.repository,
                    "branchName": args.branch,
                },
                "message": {"headline": args.message},
                "expectedHeadOid": run_git(args.repo_root, "rev-parse", "HEAD").strip(),
                "fileChanges": changes,
            },
        )
    except CommitNotCreated as error:
        print(f"GitHub did not create the commit: {error}", file=sys.stderr)
        return EXIT_RETRY
    except RuntimeError as error:
        print(error, file=sys.stderr)
        return 1
    print(f"Created {url}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
