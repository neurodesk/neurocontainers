"""A local stand-in for GitHub's ``createCommitOnBranch`` mutation and Git refs API."""

import base64
import json
import os
import subprocess
import tempfile
import threading
import urllib.parse
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


class FakeGitHub:
    """Apply mutations and branch ref operations to a bare repository.

    ``before`` callbacks run ahead of the next GraphQL requests, to move the
    branch under the caller. ``replies`` override the next GraphQL responses as
    ``(status, body)``; ``None`` keeps the real response, which is still applied
    to the repository.
    """

    def __init__(self, remote: Path):
        self.remote = remote
        self.requests: list[dict] = []
        self.ref_requests: list[tuple[str, str, dict | None]] = []
        self.authorizations: list[str] = []
        self.before: list = []
        self.replies: list = []
        self.url = ""
        self.rest_url = ""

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

    def branch_exists(self, branch: str) -> bool:
        result = subprocess.run(
            [
                "git",
                "--git-dir",
                str(self.remote),
                "rev-parse",
                "--verify",
                f"refs/heads/{branch}",
            ],
            capture_output=True,
            text=True,
        )
        return result.returncode == 0

    def create_ref(self, ref: str, sha: str) -> tuple[int, dict]:
        if not ref.startswith("refs/heads/"):
            return 422, {"message": "Invalid ref"}
        branch = ref[len("refs/heads/") :]
        if self.branch_exists(branch):
            return 422, {"message": "Reference already exists"}
        self.git("update-ref", ref, sha)
        return 201, {"ref": ref, "object": {"sha": sha}}

    def get_ref(self, branch: str) -> tuple[int, dict]:
        if not self.branch_exists(branch):
            return 404, {"message": "Not Found"}
        return 200, {
            "ref": f"refs/heads/{branch}",
            "object": {"sha": self.head(branch)},
        }

    def delete_ref(self, branch: str) -> tuple[int, str]:
        if not self.branch_exists(branch):
            return 404, json.dumps({"message": "Not Found"})
        self.git("update-ref", "-d", f"refs/heads/{branch}")
        return 204, ""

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
        msg_input = commit_input["message"]
        message = msg_input["headline"]
        if msg_input.get("body"):
            message = f"{message}\n\n{msg_input['body']}"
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

    def send(handler: BaseHTTPRequestHandler, status: int, response: object) -> None:
        data = response if isinstance(response, str) else json.dumps(response)
        handler.send_response(status)
        handler.end_headers()
        if data:
            handler.wfile.write(data.encode())

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            marker = "/git/ref/heads/"
            if marker in self.path:
                branch = urllib.parse.unquote(self.path.split(marker, 1)[1])
                github.ref_requests.append(("GET", branch, None))
                status, response = github.get_ref(branch)
                send(self, status, response)
                return
            send(self, 404, {"message": "Not Found"})

        def do_DELETE(self):
            marker = "/git/refs/heads/"
            if marker in self.path:
                branch = urllib.parse.unquote(self.path.split(marker, 1)[1])
                github.ref_requests.append(("DELETE", branch, None))
                status, response = github.delete_ref(branch)
                send(self, status, response)
                return
            send(self, 404, {"message": "Not Found"})

        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            request = json.loads(body)
            if self.path.endswith("/git/refs"):
                github.ref_requests.append(("POST", self.path, request))
                github.authorizations.append(self.headers["Authorization"])
                status, response = github.create_ref(request["ref"], request["sha"])
                send(self, status, response)
                return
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
            send(self, status, response)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    github.rest_url = f"http://127.0.0.1:{server.server_port}"
    github.url = f"{github.rest_url}/graphql"
    try:
        yield github
    finally:
        server.shutdown()
        server.server_close()
