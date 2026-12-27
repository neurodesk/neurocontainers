# MATLAB standalone candidates

[build-matlab-standalone.yml](../.github/workflows/build-matlab-standalone.yml) prepares Linux x86_64 candidates for FieldTrip, PhysIO with SPM12, and CONN with SPM12. The workflow has not completed a licensed compilation or a compiled application test. Its Python package validation has been tested without MATLAB. No candidate has been uploaded or promoted.

The recipe updater continues to follow published standalone artifacts. A newer source tag alone does not advance a compiled recipe. Candidate objects use a separate Swift prefix that the current recipe policies do not select.

## Sources and compilation entrypoints

| Software | Official source | Implemented command |
| --- | --- | --- |
| FieldTrip | `fieldtrip/fieldtrip`, exact date tag and full commit SHA | `ft_defaults; ft_compile_standalone(source)` |
| PhysIO | `ComputationalPsychiatry/PhysIO`, exact `vX.Y.Z` tag and full commit SHA | Copy the source into pinned SPM12's `toolbox/PhysIO`, run `tapas_physio_init()`, then `spm_make_standalone(compiled)` |
| CONN | `alfnie/conn`, exact year-letter tag and full commit SHA | Run `standalone/conn_makestandalone.m` with CONN and pinned SPM12 on the MATLAB path |
| SPM12 dependency | `spm/spm12`, full commit SHA | PhysIO uses SPM's `config/spm_make_standalone.m`. CONN includes SPM through its own compiler script. |

FieldTrip supplies both [the compiler helper](https://github.com/fieldtrip/fieldtrip/blob/master/utilities/ft_compile_standalone.m) and [the standalone script gateway](https://github.com/fieldtrip/fieldtrip/blob/master/utilities/ft_standalone.m). The helper explicitly includes Signal Processing, Image Processing, Statistics and Machine Learning, Optimization, and Curve Fitting toolboxes.

PhysIO moved from the archived TAPAS repository to [ComputationalPsychiatry/PhysIO](https://github.com/ComputationalPsychiatry/PhysIO). Its [installation instructions](https://github.com/ComputationalPsychiatry/PhysIO/blob/master/README.md#installation) describe placing the source under SPM's toolbox directory. The source exposes `tapas_physio_cfg_matlabbatch.m` at that directory's root. Its [initializer](https://github.com/ComputationalPsychiatry/PhysIO/blob/master/tapas_physio_init.m) returns `isPhysioCorrectlyInitialized`, which the build asserts before compilation.

SPM12's [compiler helper](https://github.com/spm/spm12/blob/main/config/spm_make_standalone.m) discovers root `*_cfg_*.m` files in each toolbox directory. It writes `spm_cfg_static_tools.m`, then calls `mcc` with the SPM source tree. The candidate build checks that this generated registration includes PhysIO.

PhysIO's [requirements](https://github.com/ComputationalPsychiatry/PhysIO/blob/master/requirements.txt) include Signal Processing and Statistics and Machine Learning. SPM12's helper normally enables only Signal Processing with `mcc -N`. The candidate build adds a second `-p` entry for `toolbox/stats` in the checked-out helper. The replacement requires exactly one match of the known declaration and stops if that declaration changes. The manifest records the adjustment. This integration has not been verified by a licensed build.

### CONN standalone

The [v25b source](https://github.com/alfnie/conn/tree/87e4f24988cf3a9bf7aa81f41c705a2baf68540f/standalone) and [master snapshot](https://github.com/alfnie/conn/tree/3b8513a9d1b9cfe85c4f82eeddf16e60c4bc57d9/standalone) contain identical Linux build scripts. The following inputs passed the workflow's request and source preparation checks against the official repositories. Compilation and runtime checks still require a licensed run.

```yaml
software: conn
source_version: v25b
source_ref: 87e4f24988cf3a9bf7aa81f41c705a2baf68540f
spm_ref: 03ac9473cad402407b6472228377c0167fdc54b8
runtime_release: R2023b
publish_candidate: false
```

The workflow follows [make_linux.m](https://github.com/alfnie/conn/blob/87e4f24988cf3a9bf7aa81f41c705a2baf68540f/standalone/make_linux.m) through compilation and takes `conn`, `run_conn.sh` and the generated `readme.txt` before the upstream ZIP step. [conn_makestandalone.m](https://github.com/alfnie/conn/blob/87e4f24988cf3a9bf7aa81f41c705a2baf68540f/standalone/conn_makestandalone.m) initializes SPM jobs, writes the static toolbox list, dumps the batch configuration and copies SPM's version metadata to `Contents.txt`. It calls [conn_premakestandalone](https://github.com/alfnie/conn/blob/87e4f24988cf3a9bf7aa81f41c705a2baf68540f/conn_premakestandalone.m) to generate help for batch, grid and remote commands. Its MATLAB Compiler invocation selects Signal Processing Toolbox with `-N -p`, adds both source trees with `-a` and embeds the CTF in the executable.

The helper resolves SPM from the MATLAB path. SPM12 is our compatibility target for the [existing container tests](../recipes/conn/fulltest.yaml). The [current MATLAB installation guide](https://web.conn-toolbox.org/installation) recommends SPM 25.01.02. A licensed build still needs to establish compatibility with the chosen SPM12 revision.

The [GitHub release](https://github.com/alfnie/conn/releases/tag/v25b) provides `conn25b.zip` for MATLAB. The [official Linux standalone instructions](https://web.conn-toolbox.org/installation/standalone-linux) still direct users to NITRC for `conn22a_glnxa64.zip`. No alternative official Linux binary was found there or on GitHub. The [22a recipe](../recipes/conn/build.yaml) remains frozen while NITRC gates automated access. Any recipe change needs a separately verified artifact, runtime and [recipe-only PR](ONE_PR_RELEASES.md).

## Dispatch inputs and credentials

The workflow runs only on the repository's default branch. Its current runner is GitHub-hosted `ubuntu-22.04`; suitability of that runner for the available MATLAB license remains unconfirmed.

| Input | Accepted value |
| --- | --- |
| `software` | `fieldtrip`, `physio` or `conn` |
| `source_ref` | Full lowercase 40-character commit SHA from the selected official repository |
| `source_version` | Exact FieldTrip `YYYYMMDD`, PhysIO `vX.Y.Z` or CONN year-letter tag such as `v25b` |
| `runtime_release` | Exact release such as `R2023b`, at least `R2021a` |
| `spm_ref` | Full `spm/spm12` commit SHA for PhysIO and CONN, empty for FieldTrip |
| `publish_candidate` | Defaults to `false`; `true` uploads a validated candidate to Swift |

The workflow verifies the checkout commit and resolves the official source tag to that same commit. It does not accept a branch name as an immutable source reference.

Both MATLAB actions use `v3`. The named repository secret `MATLAB_BATCH_LICENSE_TOKEN` is mapped to `MLM_LICENSE_TOKEN` for MATLAB execution. A missing token stops the job before MATLAB setup. The script also checks MATLAB Compiler entitlement. [MathWorks' action documentation](https://github.com/matlab-actions/setup-matlab/tree/v3#use-matlab-batch-licensing-token) states that public-project automatic licensing excludes transformation products such as MATLAB Compiler. The token's entitlement, toolbox coverage, and suitability for this runner have not been verified.

Candidate publication uses the existing `SWIFT_OS_AUTH_URL`, `SWIFT_OS_APPLICATION_CREDENTIAL_ID`, and `SWIFT_OS_APPLICATION_CREDENTIAL_SECRET` secrets. Those credentials are supplied only to the upload step in a separate job. No new repository variable is required.

## Candidate checks and output

[compile_matlab_standalone.m](compile_matlab_standalone.m) invokes the upstream entrypoints. [builder.matlab_standalone](../builder/matlab_standalone.py) validates and packages their output. Packaging requires a nonempty Linux x86_64 ELF executable, its runtime launcher, a compiler readme naming the requested MATLAB release, and SPM's external CTF when applicable.

The compiled application runs through its generated shell launcher, using the installed MATLAB directory for runtime libraries. FieldTrip must demean a synthetic trace while preserving its shape. PhysIO must create its configuration structure through SPM's compiled `eval` gateway. Each check requires both a zero exit code and an assertion-completion marker. These are focused smoke checks; they do not validate every analysis function or replace recipe container tests.

CONN runs `run_conn.sh <matlab_root> batch <script.m>` through the [batch gateway](https://github.com/alfnie/conn/blob/87e4f24988cf3a9bf7aa81f41c705a2baf68540f/conn_batch.m#L671-L684). This avoids the progress window opened by `run`. The script checks `conn('ver')` against the tag (`25.b` for `v25b`), `spm('ver')` against `SPM12`, the `GLNXA64` platform and the bundled `rois/atlas.nii`. The archive keeps the [source MIT notice](https://github.com/alfnie/conn/blob/87e4f24988cf3a9bf7aa81f41c705a2baf68540f/readme.txt) in `conn/LICENSES/source-readme.txt` alongside SPM12's license, separate from the compiler readme.

The archive includes source license files, deterministic archive metadata, and the compiled files under `fieldtrip/`, `spm12/` or `conn/`. SHA256 is computed from the resulting archive bytes. The manifest records the official source, both source revisions where applicable, the MATLAB release, compiler adjustments, archive size, digest, and smoke result.

GitHub Actions retains the archive, manifest, checksum file, and runtime log for review. With `publish_candidate=true`, a separate job rechecks the bytes, manifest, runtime result, and exact destination before uploading into:

```text
matlab-candidates/<software>/<source_ref>/<runtime>/<sha256>/<archive>
```

This workflow has no release-promotion step. A future promotion must verify the real compiled package in the recipe container and reconcile its filename and runtime metadata with the watched artifact feed. In particular, the current PhysIO feed names the older `R2021a` release and a specific SPM revision. A new PhysIO semantic version cannot be presented as that old artifact.

## SamSrfX source limit

The public [SamSrf repository](https://github.com/samsrf/samsrf/tree/519810ae8269ee03afbdf4597853945435dbf168) contains `SamSrfX.m` and publishes a standalone binary. Inspection of the complete source tree at commit `519810ae8269ee03afbdf4597853945435dbf168` found no compiler project, `mcc` build script, standalone compilation helper, or release compilation workflow. The source file alone does not specify all runtime assets and compiler options used for the published application.

The candidate workflow therefore rejects SamSrfX as a source compilation target. Its existing compiled download feed remains automatic. Source publication still needs an upstream-supported build entrypoint or a locally developed compiler project validated with the licensed toolchain; neither has been established here.

## Local verification

The packaging tests execute real shell launcher fixtures and produce real archives without requiring MATLAB or Swift credentials:

```bash
python -m pytest builder/tests/test_matlab_standalone.py -q
```

They cover source and tag validation, runtime and architecture mismatches, missing CTF and license files, failed runtime assertions, deterministic packaging, SHA256 verification, and rejection of changed publication destinations. These tests do not prove that MATLAB Compiler can build the upstream applications.
