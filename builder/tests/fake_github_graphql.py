"""A local stand-in for GitHub's ``createCommitOnBranch`` mutation."""

import base64
import json
import os
import subprocess
import tempfile
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


class FakeGitHub:
    """Apply mutations to a bare repository, with GitHub's branch-head check.

    ``before`` callbacks run ahead of the next requests, to move the branch under
    the caller. ``replies`` override the next responses as ``(status, body)``;
    ``None`` keeps the real response, which is still applied to the repository.
    """

    def __init__(self, remote: Path):
        self.remote = remote
        self.requests: list[dict] = []
        self.authorizations: list[str] = []
        self.before: list = []
        self.replies: list = []
        self.url = ""

    def git(self, *args: str, data: bytes | None = None, index: str = "") -> str:
        env = {
            **os.environ,
            "GIT_AUTHOR_NAME": "app[bot]",
            "GIT_AUTHOR_EMAIL": "app@example.com",
            "GIT_COMMITTER_NAME": "web-flow",
            "GIT_COMMITTER_EMAIL": "web@example.com",
        }
        if index:
            env["GIT_INDEX_FILE"] = index
        return subprocess.run(
            ["git", "--git-dir", str(self.remote), *args],
            input=data,
            env=env,
            check=True,
            capture_output=True,
        ).stdout.decode()

    def head(self, branch: str = "main") -> str:
        return self.git("rev-parse", f"refs/heads/{branch}").strip()

    def apply(self, commit_input: dict) -> dict:
        branch = commit_input["branch"]["branchName"]
        head = self.head(branch)
        if commit_input["expectedHeadOid"] != head:
            return {
                "data": {"createCommitOnBranch": None},
                "errors": [
                    {
                        "type": "STALE_DATA",
                        "message": f'Expected branch to point to "{head}"',
                    }
                ],
            }
        changes = commit_input["fileChanges"]
        with tempfile.TemporaryDirectory() as directory:
            index = os.path.join(directory, "index")
            self.git("read-tree", head, index=index)
            for item in changes["additions"]:
                blob = self.git(
                    "hash-object",
                    "-w",
                    "--stdin",
                    data=base64.b64decode(item["contents"], validate=True),
                ).strip()
                entry = f"100644 {blob}\t{item['path']}\n".encode()
                self.git("update-index", "--index-info", data=entry, index=index)
            for item in changes["deletions"]:
                entry = f"0 {'0' * 40}\t{item['path']}\n".encode()
                self.git("update-index", "--index-info", data=entry, index=index)
            tree = self.git("write-tree", index=index).strip()
        message = commit_input["message"]["headline"]
        commit = self.git("commit-tree", tree, "-p", head, "-m", message).strip()
        self.git("update-ref", f"refs/heads/{branch}", commit, head)
        return {
            "data": {
                "createCommitOnBranch": {
                    "commit": {"oid": commit, "url": f"https://example/{commit}"}
                }
            }
        }


@contextmanager
def fake_github(remote: Path):
    """Serve a :class:`FakeGitHub` for ``remote`` on a loopback port."""
    github = FakeGitHub(remote)

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            request = json.loads(body)
            assert "createCommitOnBranch(input: $input)" in request["query"]
            github.requests.append(request["variables"]["input"])
            github.authorizations.append(self.headers["Authorization"])
            if github.before:
                github.before.pop(0)()
            reply = github.replies.pop(0) if github.replies else None
            if reply is None:
                status, response = 200, github.apply(github.requests[-1])
            else:
                status, response = reply
                if response is None:
                    github.apply(github.requests[-1])
                    response = "upstream timed out"
            data = response if isinstance(response, str) else json.dumps(response)
            self.send_response(status)
            self.end_headers()
            self.wfile.write(data.encode())

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    github.url = f"http://127.0.0.1:{server.server_port}/graphql"
    try:
        yield github
    finally:
        server.shutdown()
        server.server_close()
