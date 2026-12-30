# Verify promoted containers

Artifact signing is disabled by default. After the staging acceptance below,
set the repository Actions variable `ARTIFACT_SIGNING_ENABLED` to the literal
value `true` to enable it. Each promotion resolves this policy once; all other
values preserve the existing unsigned release flow.

When enabled, trusted main-branch promotion signs the immutable GHCR image and SIF referrer
digests with Cosign and GitHub OIDC. It also signs the exact tested SIF bytes and
a promotion acceptance statement using streaming `sigstore-python` (avoiding Cosign's
full-file blob buffering on multi-gigabyte SIFs). Every signature is verified against
the exact workflow identity with Cosign before the promotion job can finalize release
metadata.

The statement binds the candidate head, merged commit, recipe fingerprint,
artifact hashes and the hash of the candidate test results. It records acceptance
of a merged PR's tested candidate. The candidate comes from the PR workflow, so
this is not evidence that the artifact was built in a trusted build environment.

## Verify a GHCR image

Install [Cosign](https://docs.sigstore.dev/cosign/system_config/installation/),
then use an immutable digest from the release you intend to verify:

```bash
identity='https://github.com/neurodesk/neurocontainers/.github/workflows/promote-container-candidate.yml@refs/heads/main'
issuer='https://token.actions.githubusercontent.com'
cosign verify --certificate-identity "$identity" --certificate-oidc-issuer "$issuer" \
  ghcr.io/neurodesk/CONTAINER@sha256:DIGEST
```

Use the same command with the resolved SIF manifest digest to verify its registry
signature. Signature discovery uses Cosign's registry storage conventions.

## Verify a downloaded SIF

For each `NAME.simg` promoted with signing enabled, the S3 download location also contains:

- `NAME.simg.sigstore.json`: signature bundle for the SIF bytes.
- `NAME.simg.promotion.json`: promotion acceptance statement.
- `NAME.simg.promotion.sigstore.json`: signature bundle for that statement.

Download the SIF and sidecars from the same release location, then run:

```bash
cosign verify-blob --certificate-identity "$identity" --certificate-oidc-issuer "$issuer" \
  --bundle NAME.simg.sigstore.json NAME.simg
cosign verify-blob --certificate-identity "$identity" --certificate-oidc-issuer "$issuer" \
  --bundle NAME.simg.promotion.sigstore.json NAME.simg.promotion.json
```

Check the signed statement's SIF hash against your downloaded file and confirm
the intended version, candidate head and merge commit. The same SIF bundle can
verify identical bytes obtained from another download location. It does not
verify the unpacked directory served by CVMFS. The separate manual build workflow
does not produce these signatures.

Existing releases without bundles remain unsigned. A missing bundle or failed
verification must never be interpreted as a verified release. Rerunning a
trusted promotion may create fresh signatures for the same immutable bytes;
it does not alter the SIF. Signing or required sidecar publication failure stops
release finalization. Fulcio/Rekor and registry availability are required.

## Mirror sidecars on CVMFS

After staging acceptance, the Stratum 0 operator can set
`CVMFS_MIRROR_SIGNATURES=true` for `cvmfs/sync_containers_to_cvmfs.sh`. This is
disabled by default and does not enable artifact signing. Both new and previously
installed containers in the current catalog are considered. The mirror stores
the three files under:

```text
/cvmfs/neurodesk.ardc.edu.au/containers/NAME/signatures/NAME.simg.sigstore.json
/cvmfs/neurodesk.ardc.edu.au/containers/NAME/signatures/NAME.simg.promotion.json
/cvmfs/neurodesk.ardc.edu.au/containers/NAME/signatures/NAME.simg.promotion.sigstore.json
```

Install the AWS CLI on the publisher and grant its read credentials `s3:ListBucket`
and `s3:GetObject` on the `neurocontainers` bucket. Listing is needed because an
anonymous request for an absent S3 key can return 403; that response cannot safely
be treated as an unsigned release. `CVMFS_SIGNATURE_BUCKET` selects a staging
bucket. An optional `CVMFS_SIGNATURE_SOURCE` HTTP endpoint must return 404 for
absent keys; permission failures remain errors.

To preview without a CVMFS transaction, use the same current log-format inventory
as the sync and an empty staging directory outside CVMFS:

```bash
signature_stage=$(mktemp -d)
python3 cvmfs/mirror_signature_sidecars.py prepare \
  --repo-root /cvmfs/neurodesk.ardc.edu.au --log /path/to/current-log.txt \
  --staging "$signature_stage"
```

Exit 0 means no changes; 1 means complete sidecar sets were staged; 2 means an
error. The JSON report lists changed, unsigned and not-installed releases.
Only a successful listing with all three files absent counts as unsigned.
Partial sets, malformed JSON, denied access, changed staged bytes and loss of
previously mirrored sidecars fail the operation. The sync downloads everything
before opening a transaction, applies only that completed staging plan, and
publishes the sets together. An apply failure aborts the transaction. Unchanged
sets cause no publication; unsigned releases remain usable and unsigned.

Mirroring preserves bytes and is not cryptographic verification. Use the
`cosign verify-blob` commands above against an original SIF and the mirrored
bundles. Do not pass the unpacked `NAME.simg/` directory as a SIF. A staging
operator run must still demonstrate successful publication and failure rollback
before enabling this on the production cron job. New `signatures` directories
use mode 0755 and files use 0644, even with a restrictive publisher umask;
existing directory permissions remain operator-controlled.

## Enforce SIF verification on Stratum 0

Install the NeuroCommand installer with `--verify-sif` support, Cosign (tested
with v3.1.3) on the sync user's PATH, and a writable home for the Sigstore
trust cache. Configure the scheduled sync environment with these settings.

```sh
export CVMFS_VERIFY_SIGNATURES=true
export CVMFS_MIRROR_SIGNATURES=true
export CVMFS_SIGNATURE_SOURCE=https://neurocontainers.s3.us-east-2.amazonaws.com
export CVMFS_SIGNATURE_LEGACY=/etc/neurodesk/cvmfs-legacy.txt
```

The legacy file is optional. Without it every catalog image needs signatures.
Keep the file under administrator control, outside the checkouts. Use exactly
one release ID per line, optionally followed by a space and the lowercase
SHA-256 of the originally published SIF. Blank lines and # comments are allowed.

- A bare ID preserves a complete, previously installed unsigned sandbox. It
  never permits another download. Freeze this list from the pre-signing
  catalog after checking the installations and excluding any signed builds.
- Use an ID and an independently checked digest for specific unsigned builds
  in flight at cutover. These receive `legacy-pinned` records. Removing a pin
  requires a signed reinstall. Do not add unrelated new manual releases.
- The old `CVMFS_ALLOW_UNSIGNED_LEGACY` switch grants no exceptions. Never
  regenerate this list from the live catalog on a schedule.

The enforced path requires all three sidecars for every non-exempt release.
A public HTTPS source works here because both 403 and 404 stop installation.
It needs no AWS credentials. The standalone mirror's listing requirements
above still apply when verification is disabled.

Before opening a transaction the publisher checks the signed promotion
statement and candidate against the requested release. The installer checks
the original SIF immediately after retrieval and before unpacking or running
any image commands. It verifies both bundles with the identity and issuer
above and checks the SIF digest against the statement. No converted Docker
image or unpacked cache can replace the SIF.

Verification always mirrors the exact checked bundles in the install
transaction. It suppresses the separate mirror pass, which could otherwise
replace verified evidence. A successful installation includes
`containers/NAME/sif-verification.json`, with the SIF digest, status and, for
signed installs, merge commit and sidecar hashes. The next sync reinstalls
images missing this record or with changed evidence, except for explicit
legacy entries. The record documents an input check and does not authenticate
the unpacked tree independently of CVMFS.

For rollout, run the following preview with the same environment and inventory
as the publisher. It lists existing installations needing a verified rebuild.
New images are checked on first install.

```sh
python3 cvmfs/verify_install.py --plan "$inventory" \
  --containers /cvmfs/neurodesk.ardc.edu.au/containers
```

Hold the sync lock before staging on the publisher. Never adopt another
operator's open transaction. Test a signed release and a corrupted copy,
check that failures precede unpacking, and abort the test transaction.
Compare the committed revision and prior installation before enabling cron.
After publication verify the original SIF against the bundles through a
fresh client mount and run the module. If verification fails, pause new syncs
and resolve the missing evidence or restore the previous verified publisher
configuration. Keep the last committed images available and leave release
signing enabled.

## Accept signing in staging

Before enabling production signing, run a trusted staging promotion with GitHub
OIDC and test registry/S3 destinations:

```bash
gh workflow run promote-container-candidate.yml --repo neurodesk/neurocontainers \
  --ref main -f pr_number=MERGED_RECIPE_PR -f signing_acceptance=true
```

Use a merged recipe-only PR with a successful, unexpired candidate artifact.
The acceptance job checks out the workflow's exact main commit and validates
the candidate against its merged recipe. It publishes only to
`ghcr.io/neurodesk/signing-acceptance-CONTAINER:run-RUN_ID-ATTEMPT` and
`s3://neurocontainers/signing-acceptance/RUN_ID/ATTEMPT/CONTAINER/`.
It does not finalize release tags, metadata, or lifecycle comments.

The job verifies image and SIF referrer signatures, downloads the SIF and
sidecars from S3, and verifies their signatures against the production workflow
identity. It checks the downloaded SIF hash and rejects changed bytes and a
different workflow identity. Download the `signing-acceptance-*` evidence
artifact and inspect both rejection logs before enabling signing.

Keep the repository opt-in unset until that acceptance succeeds. The acceptance
input does not enable production signing. Local key-based fixtures exercise byte tampering
but cannot substitute for that identity and publication round trip. Commit
signing and repository signature rules remain a separate maintainer policy
decision under issue #504.

See [Cosign blob signing](https://docs.sigstore.dev/cosign/signing/signing_with_blobs/)
and [signature verification](https://docs.sigstore.dev/cosign/verifying/verify/).
