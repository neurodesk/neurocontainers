"""Delete Nectar registry images that the domain catalog no longer publishes.

The Nectar Harbor project mirrors every container build as
``<name>_<version>:<build date>`` plus ``latest``. Neurodesk only serves the
builds listed in the domain catalog, so every other artifact only consumes the
project's storage quota. Artifacts pushed within ``--min-age-days`` are kept so
an in-flight build or promotion staging tag is never removed.

Pass ``--catalog-root`` pointing to a checkout of the scigetorg/apps-catalog
catalog (preferred). The legacy ``--apps-json`` flag still accepts a path or
URL to a single flat apps.json for backward compatibility.

Runs as a dry run unless ``--apply`` is given. A dry run prints a plan hash;
``--apply --expect-plan <hash>`` deletes only if the recomputed plan matches
that reviewed dry run, while ``--apply --allow-unreviewed`` deletes without a
prior dry-run hash for unattended scheduled runs (still subject to the
``MAX_DELETE_FRACTION`` guard). Deleting needs ``NECTAR_REGISTRY_USERNAME`` and
``NECTAR_REGISTRY_PASSWORD``.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

HARBOR_API = "https://registry.rc.nectar.org.au/api/v2.0"
PROJECT = "ssdsorg"
APPS_JSON_URL = (
    "https://raw.githubusercontent.com/neurodesk/neurocommand/main/neurodesk/apps.json"
)
PAGE_SIZE = 100
# A truncated or empty apps.json would mark nearly every image for deletion.
MAX_DELETE_FRACTION = 0.5


@dataclass(frozen=True)
class Artifact:
    repository: str
    digest: str
    tags: tuple[str, ...]
    size: int
    pushed: datetime


@dataclass(frozen=True)
class Plan:
    keep: list[Artifact]
    recent: list[Artifact]
    delete: list[Artifact]
    published_missing: list[tuple[str, str]]


def published_images(apps: dict) -> set[tuple[str, str]]:
    """Return the (repository, tag) pairs that apps.json serves.

    The top-level key names the image and each app key ends with its version;
    GUI launchers such as "napari GUI-napari 0.8.0" share the image's build.
    """
    images = set()
    for image, entry in apps.items():
        for app, details in (entry.get("apps") or {}).items():
            version = app.rsplit(" ", 1)[-1]
            if " " not in app or not details.get("version"):
                raise ValueError(f"Unexpected apps.json entry: {app!r}")
            images.add((f"{image}_{version}".lower(), str(details["version"])))
    return images


def published_images_from_catalog(catalog_root: Path) -> set[tuple[str, str]]:
    """Return (repository, tag) pairs from a domains.json catalog checkout.

    Mirrors the image-identity logic of cleanup_stale_containers.py, but
    produces Harbor (repository, tag) pairs instead of SIF keys.
    """
    try:
        registry = json.loads(
            (catalog_root / "domains.json").read_text(encoding="utf-8")
        )
        domains = registry["domains"]
    except (OSError, ValueError, KeyError) as exc:
        raise SystemExit(f"Cannot read catalog domains.json: {exc}") from exc
    if not isinstance(domains, dict) or not domains:
        raise SystemExit("Catalog has no configured domains")

    images: set[tuple[str, str]] = set()
    for domain in sorted(domains):
        apps_path = catalog_root / domain / "apps.json"
        try:
            catalog = json.loads(apps_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise SystemExit(f"Cannot read {domain} apps catalog: {exc}") from exc
        if not isinstance(catalog, dict):
            raise SystemExit(f"Invalid {domain} apps catalog")
        for tool, entry in catalog.items():
            apps = entry.get("apps") or {}
            # First pass: resolve the primary image name for each (version, builddate).
            primary: dict[tuple[str, str], str] = {}
            for name, app in apps.items():
                parts = name.rsplit(" ", 1)
                if len(parts) == 2 and parts[0] == tool:
                    builddate = str(app.get("version", ""))
                    image = app.get("image") or f"{tool}_{parts[1]}"
                    primary[(parts[1], builddate)] = image
            # Second pass: emit one (repository, tag) pair per app row.
            for name, app in apps.items():
                builddate = str(app.get("version", ""))
                if not builddate:
                    raise SystemExit(f"Missing version for {tool}/{name}")
                parts = name.rsplit(" ", 1)
                if "image" in app:
                    image = app["image"]
                else:
                    key = (parts[-1], builddate) if len(parts) == 2 else None
                    image = (primary.get(key) if key else None) or f"{tool}_{parts[-1]}"
                images.add((image.lower(), builddate))
    if not images:
        raise SystemExit("All published domain catalogs are empty")
    return images


def plan_deletions(
    artifacts: Iterable[Artifact],
    published: set[tuple[str, str]],
    cutoff: datetime,
) -> Plan:
    """Split artifacts into kept, too recent to judge, and deletable."""
    keep, recent, delete = [], [], []
    present = set()
    for artifact in artifacts:
        refs = {(artifact.repository, tag) for tag in artifact.tags}
        present |= refs
        if refs & published:
            keep.append(artifact)
        elif artifact.pushed > cutoff:
            recent.append(artifact)
        else:
            delete.append(artifact)
    return Plan(keep, recent, delete, sorted(published - present))


def parse_artifact(repository: str, item: dict) -> Artifact:
    """Build an Artifact from Harbor's JSON.

    Tags carry their own push times: re-tagging an old digest, as a promotion
    does, makes the artifact recent even though the digest is old.
    """
    tags = item.get("tags") or []
    times = [item["push_time"]] + [
        tag["push_time"] for tag in tags if tag.get("push_time")
    ]
    return Artifact(
        repository=repository,
        digest=item["digest"],
        tags=tuple(tag["name"] for tag in tags),
        size=int(item.get("size") or 0),
        pushed=max(datetime.fromisoformat(t.replace("Z", "+00:00")) for t in times),
    )


class Harbor:
    def __init__(self, api: str, project: str, username: str = "", password: str = ""):
        self.api = api.rstrip("/")
        self.registry = self.api.removesuffix("/api/v2.0")
        self.project = project
        self.auth = (
            "Basic " + base64.b64encode(f"{username}:{password}".encode()).decode()
            if username
            else None
        )

    def _request(self, method: str, path: str) -> tuple[object, dict]:
        # The project is public, so the REST API is read anonymously: under
        # OIDC, Harbor's REST API rejects the CLI secret that deletes need.
        request = urllib.request.Request(f"{self.api}{path}", method=method)
        request.add_header("Accept", "application/json")
        with urllib.request.urlopen(request, timeout=60) as response:
            body = response.read()
            return (json.loads(body) if body else None), dict(response.headers)

    def _pages(self, path: str) -> Iterator[dict]:
        page = 1
        while True:
            separator = "&" if "?" in path else "?"
            items, _ = self._request(
                "GET", f"{path}{separator}page={page}&page_size={PAGE_SIZE}"
            )
            yield from items or []
            if not items or len(items) < PAGE_SIZE:
                return
            page += 1

    def _repository_path(self, repository: str) -> str:
        # Harbor needs a slash inside a repository name double-encoded.
        name = urllib.parse.quote(urllib.parse.quote(repository, safe=""), safe="")
        return f"/projects/{self.project}/repositories/{name}"

    def repositories(self) -> list[str]:
        prefix = f"{self.project}/"
        return [
            item["name"].removeprefix(prefix)
            for item in self._pages(f"/projects/{self.project}/repositories")
        ]

    def artifacts(self, repository: str) -> list[Artifact]:
        path = f"{self._repository_path(repository)}/artifacts?with_tag=true"
        return [parse_artifact(repository, item) for item in self._pages(path)]

    def artifact(self, repository: str, digest: str) -> Artifact | None:
        path = f"{self._repository_path(repository)}/artifacts/{digest}?with_tag=true"
        try:
            item, _ = self._request("GET", path)
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return None
            raise
        return parse_artifact(repository, item)

    def delete_artifact(self, artifact: Artifact) -> None:
        # Deletes go through the registry API, whose token service accepts an
        # OIDC user's CLI secret. Deleting the manifest removes all its tags.
        name = f"{self.project}/{artifact.repository}"
        query = urllib.parse.urlencode(
            {"service": "harbor-registry", "scope": f"repository:{name}:delete"}
        )
        request = urllib.request.Request(f"{self.registry}/service/token?{query}")
        request.add_header("Authorization", self.auth or "")
        with urllib.request.urlopen(request, timeout=60) as response:
            token = json.load(response)["token"]
        request = urllib.request.Request(
            f"{self.registry}/v2/{name}/manifests/{artifact.digest}", method="DELETE"
        )
        request.add_header("Authorization", f"Bearer {token}")
        urllib.request.urlopen(request, timeout=60).close()


def load_apps(source: str) -> dict:
    if source.startswith(("http://", "https://")):
        with urllib.request.urlopen(source, timeout=60) as response:
            return json.load(response)
    with open(source, encoding="utf-8") as handle:
        return json.load(handle)


def plan_hash(plan: Plan) -> str:
    """Identify the deletion set so an apply run can match a reviewed dry run."""
    refs = sorted(f"{a.repository}@{a.digest}" for a in plan.delete)
    return hashlib.sha256("\n".join(refs).encode()).hexdigest()[:16]


def gib(artifacts: Iterable[Artifact]) -> float:
    return sum(artifact.size for artifact in artifacts) / 1024**3


def write_report(plan: Plan, path: str) -> None:
    def rows(artifacts: list[Artifact]) -> list[dict]:
        return [
            {
                "repository": a.repository,
                "digest": a.digest,
                "tags": list(a.tags),
                "size": a.size,
                "pushed": a.pushed.isoformat(),
            }
            for a in sorted(artifacts, key=lambda a: (a.repository, a.pushed))
        ]

    with open(path, "w", encoding="utf-8") as handle:
        json.dump(
            {
                "keep": rows(plan.keep),
                "recent": rows(plan.recent),
                "delete": rows(plan.delete),
                "published_missing": [list(ref) for ref in plan.published_missing],
            },
            handle,
            indent=1,
        )


def non_negative_int(value: str) -> int:
    days = int(value)
    if days < 0:
        raise argparse.ArgumentTypeError("must not be negative")
    return days


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group()
    source.add_argument(
        "--catalog-root",
        type=Path,
        help="Path to a domains.json catalog checkout (preferred)",
    )
    source.add_argument(
        "--apps-json",
        default=APPS_JSON_URL,
        help="Path or URL to a single apps.json (legacy fallback)",
    )
    parser.add_argument("--api", default=HARBOR_API)
    parser.add_argument("--project", default=PROJECT)
    parser.add_argument("--min-age-days", type=non_negative_int, default=14)
    parser.add_argument("--report", help="Write the full plan as JSON")
    parser.add_argument("--apply", action="store_true", help="Delete artifacts")
    parser.add_argument(
        "--expect-plan",
        default="",
        help="Plan hash from the reviewed dry run; --apply aborts on a mismatch",
    )
    parser.add_argument(
        "--allow-unreviewed",
        action="store_true",
        help="Allow --apply without --expect-plan (for scheduled runs)",
    )
    args = parser.parse_args(argv)

    username = os.environ.get("NECTAR_REGISTRY_USERNAME", "")
    password = os.environ.get("NECTAR_REGISTRY_PASSWORD", "")
    if args.expect_plan and args.allow_unreviewed:
        parser.error("--expect-plan and --allow-unreviewed cannot be used together")
    if args.apply and not args.expect_plan and not args.allow_unreviewed:
        parser.error(
            "--apply needs --expect-plan with the reviewed dry run's hash "
            "(or --allow-unreviewed)"
        )
    if args.apply and not (username and password):
        parser.error(
            "--apply needs NECTAR_REGISTRY_USERNAME and NECTAR_REGISTRY_PASSWORD"
        )

    if args.catalog_root is not None:
        published = published_images_from_catalog(args.catalog_root)
    else:
        published = published_images(load_apps(args.apps_json))
    started = datetime.now(timezone.utc)
    harbor = Harbor(args.api, args.project, username, password)
    artifacts = [
        artifact
        for repository in harbor.repositories()
        for artifact in harbor.artifacts(repository)
    ]
    cutoff = started - timedelta(days=args.min_age_days)
    plan = plan_deletions(artifacts, published, cutoff)
    if args.report:
        write_report(plan, args.report)

    print(f"apps.json publishes {len(published)} images")
    print(
        f"Keep:   {len(plan.keep):5d} artifacts, {gib(plan.keep):8.1f} GiB (in apps.json)"
    )
    print(
        f"Recent: {len(plan.recent):5d} artifacts, {gib(plan.recent):8.1f} GiB "
        f"(pushed in the last {args.min_age_days} days)"
    )
    print(f"Delete: {len(plan.delete):5d} artifacts, {gib(plan.delete):8.1f} GiB")
    if plan.published_missing:
        print(f"{len(plan.published_missing)} published builds are missing from Nectar")

    print(f"Plan hash: {plan_hash(plan)}")

    if not args.apply:
        print("Dry run: nothing deleted. Pass --apply --expect-plan <hash> to delete.")
        return 0
    if not args.allow_unreviewed and plan_hash(plan) != args.expect_plan:
        print(
            f"::error::The plan changed since review (hash {plan_hash(plan)}, "
            f"expected {args.expect_plan}). Review a new dry run before applying."
        )
        return 1
    if not published or len(plan.delete) > MAX_DELETE_FRACTION * len(artifacts):
        print(
            f"::error::Refusing to delete {len(plan.delete)} of {len(artifacts)} "
            f"artifacts: more than {MAX_DELETE_FRACTION:.0%}, or apps.json lists "
            "no images. Check apps.json before pruning."
        )
        return 1

    failures = changed = 0
    for artifact in plan.delete:
        # A build or promotion may tag this digest after planning; re-read it
        # right before deleting so a fresh tag is never removed with it.
        current = harbor.artifact(artifact.repository, artifact.digest)
        if current is None:
            continue
        if current.tags != artifact.tags or current.pushed >= started:
            changed += 1
            print(
                f"Skipping {artifact.repository}@{artifact.digest}: changed since planning"
            )
            continue
        try:
            harbor.delete_artifact(artifact)
        except urllib.error.HTTPError as error:
            failures += 1
            print(
                f"::warning::{artifact.repository}@{artifact.digest}: HTTP {error.code}"
            )
    # Empty repositories are left in place: they use no storage, and deleting
    # one could race a concurrent push into it.
    deleted = len(plan.delete) - failures - changed
    print(
        f"Deleted {deleted} artifacts; {changed} changed since planning; {failures} failed"
    )
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
