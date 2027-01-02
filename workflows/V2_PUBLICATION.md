# Pull and verify v2 container artifacts

The v2 image tag (`quay.io/neurodesk/<tool>:<version>_<calver>`, `<version>`, or
`latest`) identifies a multi-layer Docker/OCI image. Its Singularity/Apptainer
SIF is attached as an OCI referrer (`application/vnd.sylabs.sif.layer.v1.sif`),
not stored as the tagged image's single layer, so running
`apptainer pull oras://quay.io/neurodesk/<tool>:<version>_<calver>` directly
fails because Apptainer's `oras://` transport requires a single-layer SIF
manifest.

From this repository, resolve the verified SIF referrer digest first and pass
the resulting `oras://...@sha256:...` URI to `apptainer pull`:

```bash
python3 -m pip install requests

# Pinned release tag (<version>_<calver>)
artifact=$(python3 -m tools.v2_registry resolve quay.io/neurodesk/niftyreg:2.1.2_20261003)
apptainer pull niftyreg.simg "$artifact"

# Floating version or latest tag
artifact=$(python3 -m tools.v2_registry resolve quay.io/neurodesk/niftyreg:2.1.2)
apptainer pull niftyreg.simg "$artifact"
```

### Verification options and authentication

- `--expected-sha256 HEX_DIGEST`: require the resolved SIF layer digest to match
  a known tested SHA-256 before printing the `oras://` URI.
- `--retry-transient`: retry transient registry availability/propagation errors
  (HTTP 404/408/429/5xx or delayed referrer indexing); integrity errors still
  fail immediately.
- **Registry authentication:** Quay (`quay.io/neurodesk/...`) is queried
  anonymously. GHCR (`ghcr.io/neurodesk/...`) uses credentials from
  `docker login ghcr.io`, `GHCR_TOKEN`, or `GITHUB_TOKEN` when present (and
  falls back to anonymous reads otherwise), because many historical GHCR
  packages are private and GitHub has no API to make them public.

The resolver checks registry access, the manifest digest, the SIF referrer
subject, and the single SIF layer, and rejects conflicting SIF attachments.
Apptainer verifies the downloaded registry blob against its descriptor digest.

## Inspect migration coverage

```bash
# Stream full JSON report to stdout (exits 1 if any gap is found)
python3 -m tools.v2_registry audit > v2-coverage.json

# Write both JSON and Markdown summary reports concurrently
python3 -m tools.v2_registry audit \
  --releases releases \
  --workers 8 \
  --json-output v2-audit-report/v2-coverage.json \
  --markdown-output v2-audit-report/v2-coverage.md
```

This read-only command checks every release metadata file under `releases/`
against Quay and GHCR (`--registry` may be repeated to override the defaults).
It reports inaccessible tags, absent SIF referrers, and disagreement between
mirrored SIF digests, exiting nonzero when any gap is detected. `HTTP 401` does
not distinguish a private repository from a missing repository. Correct gaps
through the normal tested publication path. The command never modifies
visibility or tags.

### Scheduled read-only audit workflow

`.github/workflows/v2-registry-audit.yml` runs this audit weekly (and on manual
`workflow_dispatch`) on a GitHub-hosted `ubuntu-latest` runner with read-only
`contents: read` permissions:

- Audits all `releases/*/*.json` entries against Quay and GHCR without modifying
  any registry state.
- Writes the Markdown summary to the workflow job summary and uploads both
  `v2-coverage.json` and `v2-coverage.md` as an artifact retained for 14 days.
- Succeeds with a warning annotation when expected legacy-only or private
  registry gaps are present, while failing if the audit itself crashes before
  producing a report.

Issue `#2408` remains open for historical backfill, registry visibility fixes,
and legacy tag sunset decisions.

## Finalize floating tags

```bash
python3 -m tools.v2_registry finalize quay.io/neurodesk/niftyreg 2.1.2 20261003
```

Without `--apply`, this command prints the planned floating tags. With `--apply`,
it uses authenticated ORAS to tag immutable image digests after SIF
verification. The version alias selects the greatest build date within that
version. `latest` selects the greatest date across versions. Equal dates use
the lexicographically greatest dated tag to make reruns deterministic.

Promotion and manual v2 publication share the `promote-container-and-metadata`
concurrency group. Operators must not run concurrent manual `--apply` commands
outside that serialized workflow. Registry tags have no compare-and-swap API.
Recovering an older release does not move either alias to an older date.

Quay publication and anonymous Quay SIF verification are required before release
metadata is exposed. The administrative visibility API remains best-effort for
already-public repositories; failed anonymous verification blocks publication.
GHCR publication is verified with the workflow's GHCR login, so a private GHCR
package does not block release metadata.
This does not backfill historical releases or change existing legacy tags.
