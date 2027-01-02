"""Resolve SIF referrers and finalize chronological v2 registry tags."""

from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import re
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from builder.image_fingerprint import (
    MANIFEST_ACCEPT,
    PROMOTION_RETRY_ATTEMPTS,
    TRANSIENT_HTTP_STATUSES,
    RegistryClient,
    RegistryError,
    TransientRegistryError,
    parse_image_reference,
    resolve_credentials,
    retry_transient,
)

SIF_MEDIA_TYPE = "application/vnd.sylabs.sif.layer.v1.sif"
DIGEST = re.compile(r"sha256:[0-9a-f]{64}\Z")


@dataclass(frozen=True)
class SifReference:
    image: str
    subject_digest: str
    artifact_digest: str
    layer_digest: str

    @property
    def pull_uri(self) -> str:
        ref = parse_image_reference(self.image)
        return f"oras://{ref.registry}/{ref.repository}@{self.artifact_digest}"


def dated_tag(tag: str) -> tuple[str, str] | None:
    version, separator, date = tag.rpartition("_")
    if not separator or not version or not re.fullmatch(r"\d{8}", date):
        return None
    try:
        datetime.strptime(date, "%Y%m%d")
    except ValueError:
        return None
    return version, date


def floating_tags(tags: list[str], version: str) -> dict[str, str]:
    releases = [
        (parsed[1], tag, parsed[0]) for tag in tags if (parsed := dated_tag(tag))
    ]
    matching = [release for release in releases if release[2] == version]
    if not matching:
        raise ValueError(f"No dated release tags for version {version}")
    return {version: max(matching)[1], "latest": max(releases)[1]}


def registry_pages(
    client: RegistryClient, path: str, fallback: str | None = None
) -> list[dict]:
    pages = []
    visited = set()
    while path:
        if path in visited:
            raise RegistryError("Registry pagination repeated a page")
        visited.add(path)
        response = client.get(path, MANIFEST_ACCEPT)
        if response.status_code == 404 and fallback and not pages:
            path, fallback = fallback, None
            continue
        if response.status_code != 200:
            message = f"Registry read failed for {path}: HTTP {response.status_code}"
            if response.status_code in TRANSIENT_HTTP_STATUSES:
                raise TransientRegistryError(message)
            raise RegistryError(message)
        pages.append(response.json())
        next_link = re.search(r'<([^>]+)>;\s*rel="?next"?', response.header("Link"))
        path = ""
        if next_link:
            url = urlsplit(next_link[1])
            if url.netloc and url.netloc != client.registry:
                raise RegistryError("Registry pagination changed host")
            if not url.path.startswith("/v2/"):
                raise RegistryError("Invalid registry pagination path")
            path = url.path + (f"?{url.query}" if url.query else "")
    return pages


def read_manifest(
    client: RegistryClient, repository: str, reference: str
) -> tuple[str, dict]:
    response = client.get(f"/v2/{repository}/manifests/{reference}", MANIFEST_ACCEPT)
    if response.status_code != 200:
        message = f"Manifest {repository}:{reference}: HTTP {response.status_code}"
        if response.status_code in TRANSIENT_HTTP_STATUSES:
            raise TransientRegistryError(message)
        raise RegistryError(message)
    digest = "sha256:" + hashlib.sha256(response.body).hexdigest()
    advertised = response.header("Docker-Content-Digest")
    if advertised and advertised != digest:
        raise RegistryError("Registry manifest digest does not match its bytes")
    if reference.startswith("sha256:") and reference != digest:
        raise RegistryError("Registry returned the wrong manifest digest")
    return digest, response.json()


def reader_client(registry: str) -> RegistryClient:
    # Quay is the anonymous public mirror. Most GHCR packages predate public
    # defaults and GitHub has no API to change package visibility, so GHCR
    # publication is verified with the workflow's registry login.
    credentials = resolve_credentials(registry) if registry == "ghcr.io" else None
    return RegistryClient(registry, credentials=credentials)


def resolve_sif(image: str, client: RegistryClient | None = None) -> SifReference:
    ref = parse_image_reference(image)
    client = client or reader_client(ref.registry)
    subject_digest, _ = read_manifest(client, ref.repository, ref.reference)
    pages = registry_pages(
        client,
        f"/v2/{ref.repository}/referrers/{subject_digest}",
        f"/v2/{ref.repository}/manifests/{subject_digest.replace(':', '-')}",
    )
    candidates = []
    for page in pages:
        for descriptor in page.get("manifests", []):
            if descriptor.get("artifactType") != SIF_MEDIA_TYPE:
                continue
            artifact_digest = descriptor.get("digest", "")
            if not DIGEST.fullmatch(artifact_digest):
                raise RegistryError("Invalid SIF manifest digest")
            _, manifest = read_manifest(client, ref.repository, artifact_digest)
            layers = manifest.get("layers", [])
            if (
                manifest.get("subject", {}).get("digest") != subject_digest
                or manifest.get("artifactType") != SIF_MEDIA_TYPE
                or len(layers) != 1
                or layers[0].get("mediaType") != SIF_MEDIA_TYPE
                or not DIGEST.fullmatch(layers[0].get("digest", ""))
            ):
                raise RegistryError("Invalid SIF referrer subject or layer")
            if candidates and candidates[0].layer_digest != layers[0]["digest"]:
                raise RegistryError(f"Ambiguous SIF contents for {image}")
            candidates.append(
                SifReference(
                    image, subject_digest, artifact_digest, layers[0]["digest"]
                )
            )
    if not candidates:
        raise TransientRegistryError(f"No SIF referrer for {image}")
    return min(candidates, key=lambda candidate: candidate.artifact_digest)


def resolve_sif_with_retry(
    image: str,
    client: RegistryClient | None = None,
    *,
    attempts: int = PROMOTION_RETRY_ATTEMPTS,
) -> SifReference:
    """Resolve a SIF referrer, retrying only transient availability errors.

    Integrity errors (digest mismatches, malformed referrers, ambiguous SIF
    contents, unsafe pagination) raise plain ``RegistryError`` and fail
    immediately without retries.
    """
    return retry_transient(
        lambda: resolve_sif(image) if client is None else resolve_sif(image, client),
        retryable=(TransientRegistryError,),
        attempts=attempts,
        description=f"SIF referrer resolution for {image}",
    )


def oras_tag(source: str, alias: str, attempts: int = 3) -> None:
    """Point alias at source, retrying transient registry failures."""
    for attempt in range(1, attempts + 1):
        try:
            subprocess.run(["oras", "tag", source, alias], check=True)
            return
        except subprocess.CalledProcessError:
            if attempt == attempts:
                raise
            time.sleep(30 * attempt)


def finalize(
    repository: str, version: str, build_date: str, *, apply: bool
) -> dict[str, str]:
    ref = parse_image_reference(repository)
    client = RegistryClient(ref.registry, credentials=resolve_credentials(ref.registry))
    candidate = f"{version}_{build_date}"
    if dated_tag(candidate) != (version, build_date):
        raise ValueError("Invalid release version or build date")

    def _read_tags_with_candidate() -> list[str]:
        tags = [
            tag
            for page in registry_pages(client, f"/v2/{ref.repository}/tags/list?n=100")
            for tag in page.get("tags", []) or []
        ]
        if candidate not in tags:
            raise TransientRegistryError(f"Dated candidate tag is missing: {candidate}")
        return tags

    tags = retry_transient(
        _read_tags_with_candidate,
        retryable=(TransientRegistryError,),
        description=f"Dated tag visibility for {repository}:{candidate}",
    )
    plan = floating_tags(tags, version)
    identities = {}
    for tag in {candidate, *plan.values()}:
        # Reader resolution proves the complete publication is pullable.
        identities[tag] = resolve_sif_with_retry(f"{repository}:{tag}")
    if apply:
        for alias, tag in plan.items():
            expected_digest = identities[tag].subject_digest
            source = f"{repository}@{expected_digest}"
            oras_tag(source, alias)

            def _verify_alias(
                alias: str = alias, expected: str = expected_digest
            ) -> None:
                actual = resolve_sif(f"{repository}:{alias}")
                if actual.subject_digest != expected:
                    raise TransientRegistryError(
                        f"Floating tag verification failed: {repository}:{alias}"
                    )

            retry_transient(
                _verify_alias,
                retryable=(TransientRegistryError,),
                description=f"Floating tag verification for {repository}:{alias}",
            )
    return plan


def _audit_release_entry(
    path: Path, date: str, registries: list[str]
) -> tuple[dict[str, Any], bool]:
    row: dict[str, Any] = {
        "release": str(path),
        "tag": f"{path.stem}_{date}",
        "registries": {},
    }
    failed = False
    layers = set()
    for registry in registries:
        image = f"{registry.rstrip('/')}/{path.parent.name}:{row['tag']}"
        try:
            identity = resolve_sif(image)
            row["registries"][registry] = asdict(identity)
            layers.add(identity.layer_digest)
        except (RegistryError, ValueError, OSError) as error:
            failed = True
            row["registries"][registry] = {"error": str(error)}
    if len(layers) > 1:
        failed = True
        row["error"] = "Mirrors publish different SIF bytes"
    return row, failed


def audit_releases(
    releases: Path, registries: list[str], *, workers: int = 1
) -> tuple[list[dict[str, Any]], bool]:
    if workers < 1:
        raise ValueError("workers must be at least 1")
    paths = sorted(releases.glob("*/*.json"))
    if not paths:
        raise ValueError(f"No release metadata found under {releases}")
    tasks: list[tuple[Path, str | None]] = []
    for path in paths:
        metadata = json.loads(path.read_text())
        dates = sorted(
            {str(app["version"]) for app in metadata.get("apps", {}).values()}
        )
        if not dates:
            tasks.append((path, None))
        else:
            for date in dates:
                tasks.append((path, date))

    def _run_task(task: tuple[Path, str | None]) -> tuple[dict[str, Any], bool]:
        path, date = task
        if date is None:
            return {"release": str(path), "error": "No published applications"}, True
        return _audit_release_entry(path, date, registries)

    if workers == 1:
        outcomes = [_run_task(task) for task in tasks]
    else:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            outcomes = list(executor.map(_run_task, tasks))

    results = [row for row, _ in outcomes]
    failed = any(entry_failed for _, entry_failed in outcomes)
    return results, failed


def _classify_audit_error(message: str) -> str:
    if "HTTP 401" in message:
        return "HTTP 401"
    if "HTTP 403" in message:
        return "HTTP 403"
    if "HTTP 404" in message:
        return "HTTP 404"
    if "No SIF referrer" in message:
        return "No SIF referrer"
    return "Other"


def summarize_audit(
    rows: list[dict[str, Any]], registries: list[str]
) -> dict[str, Any]:
    release_dirs = {Path(str(row["release"])).parent.name for row in rows}
    fully_covered = 0
    mirror_mismatches: list[dict[str, str]] = []
    empty_releases: list[str] = []
    registry_stats: dict[str, dict[str, Any]] = {
        registry: {"ok": 0, "gaps": 0, "error_counts": Counter()}
        for registry in registries
    }
    repo_stats: dict[str, dict[str, Any]] = {}

    for row in rows:
        repo = Path(str(row["release"])).parent.name
        stats = repo_stats.setdefault(
            repo,
            {
                "repository": repo,
                "total": 0,
                "ok": 0,
                "gaps": 0,
                "missing_registries": set(),
                "error_counts": Counter(),
            },
        )
        stats["total"] += 1
        row_error = row.get("error")
        if row_error == "No published applications":
            empty_releases.append(str(row["release"]))
            stats["gaps"] += 1
            stats["error_counts"]["Empty metadata"] += 1
            continue
        if row_error == "Mirrors publish different SIF bytes":
            mirror_mismatches.append(
                {"release": str(row["release"]), "tag": str(row.get("tag", ""))}
            )

        row_registries = row.get("registries", {})
        row_ok = not row_error
        for registry in registries:
            entry = row_registries.get(registry, {})
            if "error" in entry or not entry:
                row_ok = False
                bucket = _classify_audit_error(
                    str(entry.get("error", "Missing registry result"))
                )
                registry_stats[registry]["gaps"] += 1
                registry_stats[registry]["error_counts"][bucket] += 1
                stats["missing_registries"].add(registry)
                stats["error_counts"][bucket] += 1
            else:
                registry_stats[registry]["ok"] += 1
        if row_ok:
            fully_covered += 1
            stats["ok"] += 1
        else:
            stats["gaps"] += 1
            if row_error:
                stats["error_counts"]["Mirror mismatch"] += 1

    gap_repositories = [
        {
            "repository": item["repository"],
            "total": item["total"],
            "ok": item["ok"],
            "gaps": item["gaps"],
            "missing_registries": sorted(item["missing_registries"]),
            "error_counts": dict(sorted(item["error_counts"].items())),
        }
        for item in sorted(repo_stats.values(), key=lambda entry: entry["repository"])
        if item["gaps"] > 0
    ]

    return {
        "total_entries": len(rows),
        "release_directories": len(release_dirs),
        "fully_covered": fully_covered,
        "with_gaps": len(rows) - fully_covered,
        "mirror_mismatches": mirror_mismatches,
        "empty_releases": empty_releases,
        "registries": {
            registry: {
                "ok": data["ok"],
                "gaps": data["gaps"],
                "error_counts": dict(sorted(data["error_counts"].items())),
            }
            for registry, data in registry_stats.items()
        },
        "gap_repositories": gap_repositories,
    }


def render_audit_markdown(
    rows: list[dict[str, Any]],
    registries: list[str],
    *,
    max_gap_repos: int = 100,
) -> str:
    summary = summarize_audit(rows, registries)
    lines = [
        "# v2 Registry Coverage Audit",
        "",
        "Read-only audit of `releases/*/*.json` against v2 OCI registries and SIF referrers.",
        "",
        "## Overview",
        "",
        "| Metric | Count |",
        "| --- | ---: |",
        f"| Release directories audited | {summary['release_directories']} |",
        f"| Release entries audited | {summary['total_entries']} |",
        f"| Fully covered across all registries | {summary['fully_covered']} |",
        f"| Entries with gaps | {summary['with_gaps']} |",
        f"| Mirror SIF mismatches | {len(summary['mirror_mismatches'])} |",
        f"| Empty release metadata files | {len(summary['empty_releases'])} |",
        "",
        "## Coverage by registry",
        "",
        "| Registry | Covered | Gaps | HTTP 401 | HTTP 404 | No SIF referrer | Other |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for registry in registries:
        reg = summary["registries"][registry]
        errors = reg["error_counts"]
        other = sum(
            count
            for bucket, count in errors.items()
            if bucket not in {"HTTP 401", "HTTP 404", "No SIF referrer"}
        )
        lines.append(
            f"| `{registry}` | {reg['ok']} | {reg['gaps']} | "
            f"{errors.get('HTTP 401', 0)} | {errors.get('HTTP 404', 0)} | "
            f"{errors.get('No SIF referrer', 0)} | {other} |"
        )

    if summary["mirror_mismatches"]:
        lines.extend(
            [
                "",
                "## Mirror SIF mismatches",
                "",
                "| Release | Tag |",
                "| --- | --- |",
            ]
        )
        for mismatch in summary["mirror_mismatches"]:
            lines.append(f"| `{mismatch['release']}` | `{mismatch['tag']}` |")

    gap_repos = summary["gap_repositories"]
    lines.extend(["", f"## Repositories with gaps ({len(gap_repos)})", ""])
    if not gap_repos:
        lines.append("All audited release entries resolved cleanly on every registry.")
    else:
        lines.extend(
            [
                "| Repository | Covered | Gaps | Affected registries | Error summary |",
                "| --- | ---: | ---: | --- | --- |",
            ]
        )
        for item in gap_repos[:max_gap_repos]:
            affected = ", ".join(f"`{r}`" for r in item["missing_registries"]) or "-"
            error_summary = ", ".join(
                f"{bucket}: {count}" for bucket, count in item["error_counts"].items()
            )
            lines.append(
                f"| `{item['repository']}` | {item['ok']}/{item['total']} | "
                f"{item['gaps']} | {affected} | {error_summary} |"
            )
        if len(gap_repos) > max_gap_repos:
            lines.extend(
                [
                    "",
                    f"_Showing first {max_gap_repos} of {len(gap_repos)} repositories with gaps. "
                    "Download the `v2-coverage.json` artifact for the complete per-release report._",
                ]
            )

    lines.extend(
        [
            "",
            "> Note: `HTTP 401` does not distinguish a private repository from a missing repository. "
            "See `workflows/V2_PUBLICATION.md` for pulling verified SIF referrers with "
            "`python3 -m tools.v2_registry resolve`.",
            "",
        ]
    )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    resolve = commands.add_parser("resolve", help="Print a verified SIF artifact URI")
    resolve.add_argument("image")
    resolve.add_argument("--expected-sha256", help="Require this SIF layer SHA-256")
    resolve.add_argument(
        "--retry-transient",
        action="store_true",
        help="Retry transient registry availability/propagation errors",
    )
    finish = commands.add_parser("finalize", help="Select newest-date floating tags")
    finish.add_argument("repository")
    finish.add_argument("version")
    finish.add_argument("build_date")
    finish.add_argument("--apply", action="store_true")
    audit = commands.add_parser(
        "audit", help="Report publication gaps without modifying registries"
    )
    audit.add_argument("--releases", type=Path, default=Path("releases"))
    audit.add_argument("--registry", action="append", default=[])
    audit.add_argument(
        "--workers",
        type=int,
        default=1,
        help="Number of concurrent workers for registry queries",
    )
    audit.add_argument(
        "--json-output",
        type=Path,
        default=None,
        help="Write JSON audit rows to this file instead of stdout",
    )
    audit.add_argument(
        "--markdown-output",
        type=Path,
        default=None,
        help="Write a Markdown summary report to this file",
    )
    args = parser.parse_args(argv)
    try:
        if args.command == "resolve":
            identity = (
                resolve_sif_with_retry(args.image)
                if args.retry_transient
                else resolve_sif(args.image)
            )
            if (
                args.expected_sha256
                and identity.layer_digest != "sha256:" + args.expected_sha256
            ):
                raise RegistryError("SIF referrer does not match the tested artifact")
            print(identity.pull_uri)
        elif args.command == "finalize":
            print(
                json.dumps(
                    finalize(
                        args.repository, args.version, args.build_date, apply=args.apply
                    )
                )
            )
        else:
            registries = args.registry or ["quay.io/neurodesk", "ghcr.io/neurodesk"]
            rows, failed = audit_releases(
                args.releases,
                registries,
                workers=args.workers,
            )
            payload = json.dumps(rows, indent=2)
            if args.json_output is not None:
                args.json_output.parent.mkdir(parents=True, exist_ok=True)
                args.json_output.write_text(payload + "\n", encoding="utf-8")
            else:
                print(payload)
            if args.markdown_output is not None:
                args.markdown_output.parent.mkdir(parents=True, exist_ok=True)
                args.markdown_output.write_text(
                    render_audit_markdown(rows, registries), encoding="utf-8"
                )
            return int(failed)
    except (RegistryError, ValueError, OSError, subprocess.CalledProcessError) as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
