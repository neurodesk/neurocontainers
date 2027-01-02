from __future__ import annotations

from fnmatch import fnmatchcase
from pathlib import Path

import pytest
import yaml

from builder.release_plan import plan_recipe_changes
from builder.shared_inputs import SharedInputs


def test_build_app_workflow_uses_staged_cache_context() -> None:
    workflow = Path(".github/workflows/build-app.yml").read_text()

    assert '--build-context "neurocontainer-cache=./cache"' in workflow
    assert (
        "neurocontainer-cache=$HOME/.cache/neurocontainers/build-context"
        not in workflow
    )


def test_build_app_workflow_uses_version_stable_build_cache_ref() -> None:
    workflow = Path(".github/workflows/build-app.yml").read_text()

    assert "CACHE_REF=ghcr.io/${GH_REGISTRY}/${CONTAINER_NAME}:buildcache" in workflow
    assert "CACHE_REF=ghcr.io/${GH_REGISTRY}/${IMAGENAME}:buildcache" not in workflow


def test_manual_workflow_expands_named_variants_and_passes_identity_to_builder() -> (
    None
):
    build_workflow = Path(".github/workflows/build-app.yml").read_text()
    manual_workflow = Path(".github/workflows/manual-build.yml").read_text()

    assert "variant: ${{ matrix.variant }}" in manual_workflow
    assert "architecture: ${{ matrix.architecture }}" in manual_workflow
    assert "-m tools.variant_matrix" in manual_workflow
    assert 'VARIANT_ARGS=(--variant "$VARIANT")' in build_workflow
    assert "INPUT_ARCHITECTURE: ${{ inputs.architecture }}" in build_workflow
    assert 'ARCHITECTURE="${INPUT_ARCHITECTURE}"' in build_workflow
    assert 'CONTAINER_NAME="${APPLICATION}_${VARIANT}"' in build_workflow


def test_candidate_workflow_builds_every_declared_variant() -> None:
    candidate_workflow = Path(
        ".github/workflows/pr-container-candidate.yml"
    ).read_text()

    assert (
        "include: ${{ fromJSON(needs.detect.outputs.targets) }}" in candidate_workflow
    )
    assert (
        "matrix.container }} | ${{ matrix.version }} | ${{ matrix.architecture"
        in candidate_workflow
    )
    assert (
        '--architecture "${ARCHITECTURE}" --variant "${VARIANT}"' in candidate_workflow
    )
    # aarch64 candidates must not land on the x86 ARC pool.
    assert "matrix.architecture == 'aarch64'" in candidate_workflow
    assert "--architecture x86_64" not in candidate_workflow


def test_candidate_workflow_skips_mixed_prs_without_hiding_other_detection_errors() -> (
    None
):
    candidate_workflow = Path(
        ".github/workflows/pr-container-candidate.yml"
    ).read_text()

    assert "Automated releases require a recipe-only PR." in candidate_workflow
    assert 'echo "recipes=[]" >> "$GITHUB_OUTPUT"' in candidate_workflow
    assert 'echo "targets=[]" >> "$GITHUB_OUTPUT"' in candidate_workflow
    assert 'echo "changed_recipes=[]" >> "$GITHUB_OUTPUT"' in candidate_workflow
    assert 'echo "source_only_recipes=[]" >> "$GITHUB_OUTPUT"' in candidate_workflow
    assert 'exit "$status"' in candidate_workflow


@pytest.mark.parametrize(
    "changed_path",
    [
        "recipes/tool/helper.sh",
        "macros/fixture.yaml",
        "macros/nested/helper.py",
        "builder/templates/fixture.yaml",
        "builder/templates/helper.sh",
    ],
)
def test_promotion_push_trigger_covers_planned_recipe_inputs(changed_path: str) -> None:
    workflow = yaml.safe_load(
        Path(".github/workflows/promote-container-candidate.yml").read_text()
    )
    triggers = workflow.get("on", workflow.get(True))
    fragments = {
        "builder/templates/fixture.yaml": (
            "binaries:\n  directives:\n  - include: fixture.yaml\n"
            "  - file: {name: template-helper, filename: helper.sh}\n"
        ),
        "macros/fixture.yaml": (
            "directives:\n- file: {name: macro-helper, filename: nested/helper.py}\n"
        ),
    }
    recipe = {"build": {"directives": [{"group": [{"template": {"name": "fixture"}}]}]}}
    dependencies = SharedInputs.from_recipe(recipe, fragments.get)
    plan = plan_recipe_changes(
        [changed_path],
        {"tool": recipe},
        {"tool": recipe},
        shared_dependencies={"tool": dependencies},
    )
    assert plan.candidate_recipes == ["tool"]
    assert triggers["push"]["branches"] == ["main"]
    assert any(
        fnmatchcase(changed_path, pattern) for pattern in triggers["push"]["paths"]
    )
    for unrelated in (
        "builder/recipe.py",
        "tools/one_pr_release.py",
        "releases/tool/1.0.0.json",
    ):
        assert not any(
            fnmatchcase(unrelated, pattern) for pattern in triggers["push"]["paths"]
        )


def test_promotion_workflow_skips_mixed_prs_without_hiding_other_detection_errors() -> (
    None
):
    promotion_workflow = Path(
        ".github/workflows/promote-container-candidate.yml"
    ).read_text()

    assert "Automated releases require a recipe-only PR." in promotion_workflow
    assert 'echo "recipes=[]" >> "$GITHUB_OUTPUT"' in promotion_workflow
    assert 'echo "release_plan={}" >> "$GITHUB_OUTPUT"' in promotion_workflow
    assert 'exit "$status"' in promotion_workflow


def test_candidate_workflow_reports_every_premerge_check_in_one_comment() -> None:
    candidate_workflow = Path(
        ".github/workflows/pr-container-candidate.yml"
    ).read_text()
    reporter = Path(".github/workflows/report-container-candidate.yml").read_text()
    validator = Path(".github/workflows/validate-recipes.yml").read_text()

    assert "Validate changed recipes and OpenRecon metadata" in candidate_workflow
    assert "candidate-report-${{ matrix.container }}" in candidate_workflow
    assert 'tee "candidate/${CONTAINER}/dive-report.txt"' in candidate_workflow
    assert '--dive-status "${DIVE_OUTCOME}"' in candidate_workflow
    assert "candidate-report-" in reporter
    assert "passed — review and merge PR" in reporter
    assert "candidate failed after PR" in reporter
    assert "closed without merging" in reporter
    assert "Action required:" in reporter
    assert "### What was tested" in reporter
    assert "Deploy check:" in reporter
    assert "Runtime/fulltest:" in reporter
    assert "github.rest.pulls.get" in reporter
    assert "head: `${forkOwner}:${run.head_branch}`" in reporter
    assert "reportPrNumbers" in reporter
    assert "candidate.head.sha === run.head_sha" in reporter
    assert "pr.head.sha !== run.head_sha" in reporter
    assert "core.setFailed(`Expected one PR" in reporter
    assert "### Dive failures" in reporter
    assert "report.dive.failedChecks" in reporter
    assert "What automatic promotion publishes" in reporter
    assert "container-release-status:start" in reporter
    assert "container-release-identity:" in reporter
    assert "promote-container-candidate.yml" in reporter
    assert "promotionRun?.conclusion === 'success'" in reporter
    assert "--name ${candidate.artifactName} --dir ${candidateDir}" in reporter
    assert "--pattern 'candidate-*'" not in reporter
    assert "artifact.expires_at" in reporter
    assert "artifact.size_in_bytes" in reporter
    assert "report.tests.passedTests" in reporter
    assert (
        "No recipe build candidates; no container approval comment is needed"
        in reporter
    )
    assert "classified the recipe changes as source-only" in reporter
    assert "file.filename.match(/^recipes\\/([^/]+)\\//)" in reporter
    assert "container-release-outcome: ${outcome}" in reporter
    assert "container-release-transition: ${previousOutcome}-to-${outcome}" in reporter
    assert "previousOutcome && previousOutcome !== outcome" in reporter
    assert "alreadyNotified" in reporter
    assert "The previous failing candidate result no longer applies" in reporter
    assert "View the full lifecycle summary" in reporter
    assert reporter.count("github.rest.issues.createComment") == 2
    assert "github.rest.issues.updateComment" in reporter
    assert reporter.index("body: transitionBody") < reporter.index(
        "github.rest.issues.updateComment"
    )
    assert "createComment" not in validator
    assert "pull-requests: write" not in validator


def test_promotion_finalizer_classifies_changes_since_candidate_merge() -> None:
    workflow = Path(".github/workflows/promote-container-candidate.yml").read_text()

    finalizer = workflow.split("  finalize:\n", 1)[1].split("  sync_openrecon:\n", 1)[0]
    assert finalizer.count("MERGE_SHA: ${{ needs.resolve.outputs.merge_sha }}") == 2
    assert finalizer.count('--merge-sha "${MERGE_SHA}"') == 2


def test_recipe_pr_validation_checks_fulltest_only_changes() -> None:
    workflow = Path(".github/workflows/validate-recipes.yml").read_text()

    assert 'elif [[ "$file" == *"/fulltest.yaml" ]]' in workflow
    assert 'recipe_file="${file%/fulltest.yaml}/build.yaml"' in workflow
    assert 'python builder/validation.py "$recipe_file" --verbose' in workflow


def test_promotion_updates_the_existing_candidate_comment_in_place() -> None:
    workflow = Path(".github/workflows/promote-container-candidate.yml").read_text()

    report_job = workflow.split("  report_promotion:", 1)[1]

    assert (
        "needs: [resolve, await_candidate, publish, finalize, sync_openrecon]"
        in report_job
    )
    assert "always()" in report_job
    assert "pull-requests: write" in report_job
    assert "container-release-status:start" in report_job
    assert "container-release-identity:" in report_job
    assert "github.rest.issues.updateComment" in report_job
    assert "github.rest.issues.createComment" not in report_job
    assert "candidate reporter will include this promotion state" in report_job


def test_candidate_artifacts_and_promotion_key_off_container_identity() -> None:
    candidate_workflow = Path(
        ".github/workflows/pr-container-candidate.yml"
    ).read_text()
    promote_workflow = Path(
        ".github/workflows/promote-container-candidate.yml"
    ).read_text()
    publish_steps = promote_workflow.split(
        "      - name: Publish exact tested Docker archive to unique staging tags", 1
    )[1].split("  finalize:", 1)[0]
    finalize_steps = promote_workflow.split("  finalize:", 1)[1]

    assert (
        "name: candidate-${{ matrix.container }}-${{ github.event.pull_request.head.sha }}"
        in candidate_workflow
    )
    assert "source/candidate/${{ matrix.container }}/" in candidate_workflow
    # Two variants of one recipe publish to different registry repositories,
    # while the PR head gives every staging tag a collision-free identity.
    assert 'ghcr="ghcr.io/${GH_REGISTRY}/${container}:${staging_tag}"' in publish_steps
    assert 'quay="quay.io/neurodesk/${container}:${staging_tag}"' in publish_steps
    assert 'staging_tag="candidate-${HEAD_SHA}"' in publish_steps
    assert "${recipe}" not in publish_steps
    assert (
        'v2_registry finalize "${ghcr}" "${version}" "${build_date}" --apply'
        in finalize_steps
    )


def test_candidate_promotion_retries_mandatory_ghcr_pushes() -> None:
    workflow = Path(".github/workflows/promote-container-candidate.yml").read_text()
    helper_source = (
        'source "${GITHUB_WORKSPACE}/.github/workflows/scripts/promotion_registry.sh"'
    )
    acceptance_steps = workflow.split(
        "      - name: Stage, sign and verify a registry and S3 round trip", 1
    )[1].split("      - name: Retain signing acceptance evidence", 1)[0]
    publish_steps = workflow.split(
        "      - name: Publish exact tested Docker archive to unique staging tags", 1
    )[1].split("      - name: Make Quay repositories public", 1)[0]
    attach_steps = workflow.split(
        "      - name: Attach tested SIF to staged OCI images", 1
    )[1].split("      - name: Install pinned Cosign", 1)[0]
    sign_steps = workflow.split("      - name: Sign and verify accepted artifacts", 1)[
        1
    ].split("      - name: Upload trusted promotion metadata", 1)[0]
    finalize_steps = workflow.split(
        "      - name: Finalize public Docker tags from staged manifests", 1
    )[1].split("      - name: Configure AWS credentials", 1)[0]
    token_steps = workflow.split(
        "      - name: Create fresh release token for metadata push", 1
    )[1].split("      - name: Commit generated release metadata directly to main", 1)[0]

    assert helper_source in acceptance_steps
    assert helper_source in publish_steps
    assert helper_source in attach_steps
    assert 'push_mandatory_image "${legacy_ghcr}"' in publish_steps
    assert 'push_mandatory_image "${ghcr}"' in publish_steps
    assert 'push_mandatory_image "${quay}"' in publish_steps
    assert '"docker.io/${DOCKERHUB_ORG}/${legacy}:${staging_tag}"' in publish_steps
    assert (
        'resolve_mandatory_digest "ghcr.io/${GH_REGISTRY}/${container}:${staging_tag}"'
        in attach_steps
    )
    assert "--format annotations --retry-transient" in attach_steps
    assert '--expected-sha256 "${sif_sha256}" --retry-transient' in attach_steps
    assert (
        'attach_mandatory_sif "${ghcr_subject}" "${sif}" "${SIF_ANNOTATION_ARGS[@]}"'
        in attach_steps
    )
    assert (
        'attach_mandatory_sif "${quay_subject}" "${sif}" "${SIF_ANNOTATION_ARGS[@]}"'
        in attach_steps
    )
    assert (
        "jq -er '.ghcr_digest' \"promotion-metadata/staged-digests-${container}.json\""
        in sign_steps
    )
    assert "oras resolve" not in sign_steps
    assert (
        'python -m tools.sign_promotion verify "${subject}" "${resolved#oras://}"'
        in acceptance_steps
    )
    assert "retag_mandatory()" in finalize_steps
    assert 'if oras tag "${source}" "${tag}"; then' in finalize_steps
    assert 'retag_mandatory "${ghcr_ref}" "${version}_${build_date}"' in finalize_steps
    assert '"docker.io/${DOCKERHUB_ORG}/${legacy}"' in finalize_steps
    assert "client-id: ${{ secrets.NEUROCONTAINERS_RELEASE_APP_ID }}" in token_steps
    assert "app-id:" not in token_steps


def test_candidate_promotion_syncs_openrecon_from_verified_manifests() -> None:
    promote_workflow = Path(
        ".github/workflows/promote-container-candidate.yml"
    ).read_text()

    release_step = "      - name: Commit generated release metadata directly to main"
    sync_step = "      - name: Sync OpenRecon metadata"

    assert sync_step in promote_workflow
    assert promote_workflow.index(sync_step) > promote_workflow.index(release_step)
    sync_body = promote_workflow.split(sync_step, 1)[1]
    assert "NEURODESK_GITHUB_TOKEN_ISSUE_AUTOMATION" in sync_body
    assert 'select(.architecture == "x86_64")' in sync_body
    assert "select(.openrecon == true)" in sync_body
    assert 'recipe="$(echo "${manifest}" | jq -r \'.recipe\')"' in sync_body
    assert 'variant="$(echo "${manifest}" | jq -r \'.variant\')"' in sync_body
    assert 'version="$(echo "${manifest}" | jq -r \'.version\')"' in sync_body
    assert (
        '--recipe "${recipe}" --variant "${variant}" --version "${version}"'
        in sync_body
    )
    assert "needs.finalize.outputs.containers" not in promote_workflow
    assert "FINALIZED_CONTAINERS" not in promote_workflow


def test_candidate_promotion_waits_for_exact_candidate_before_using_arc() -> None:
    workflow = Path(".github/workflows/promote-container-candidate.yml").read_text()

    wait_job = workflow.split("  await_candidate:", 1)[1].split("  publish:", 1)[0]
    publish_job = workflow.split("  publish:", 1)[1].split("  finalize:", 1)[0]

    assert "runs-on: ubuntu-latest" in wait_job
    assert "timeout-minutes: 180" in wait_job
    assert "actions: read" in wait_job
    assert "while (Date.now() < deadline)" in wait_job
    assert "await new Promise(resolve => setTimeout(resolve, 30_000))" in wait_job
    assert "item.head_sha === headSha" in wait_job
    assert "run.status === 'completed'" in wait_job
    assert "No successful candidate run" not in publish_job
    assert "needs: [resolve, await_candidate]" in publish_job
    assert (
        "artifact: ${{ fromJSON(needs.await_candidate.outputs.artifacts) }}"
        in publish_job
    )


def test_candidate_publication_is_parallel_and_only_finalization_is_locked() -> None:
    workflow = Path(".github/workflows/promote-container-candidate.yml").read_text()

    pre_jobs, jobs = workflow.split("jobs:", 1)
    publish_job = jobs.split("  publish:", 1)[1].split("  finalize:", 1)[0]
    finalize_job = jobs.split("  finalize:", 1)[1].split("  sync_openrecon:", 1)[0]
    sync_job = jobs.split("  sync_openrecon:", 1)[1].split("  report_promotion:", 1)[0]

    assert "concurrency:" not in pre_jobs
    assert "strategy:" in publish_job
    assert "fail-fast: false" in publish_job
    assert "concurrency:" not in publish_job
    assert "promotion-metadata-${{ steps.identity.outputs.container }}" in publish_job
    assert "concurrency:" in finalize_job
    assert "group: promote-container-and-metadata" in finalize_job
    assert "queue: max" in finalize_job
    assert "candidate-${HEAD_SHA}" in publish_job
    assert "Finalize public Docker tags from staged manifests" not in publish_job
    assert "Finalize public Docker tags from staged manifests" in finalize_job
    assert "Finalize public SIF object names with server-side copies" in finalize_job
    assert "Sync OpenRecon metadata" not in finalize_job
    assert "concurrency:" not in sync_job
    assert "needs: [resolve, finalize]" in sync_job
    assert "needs.finalize.outputs.has_openrecon == 'true'" in sync_job
    assert "name: promotion-selection-v1" in finalize_job
    assert "overwrite: true" in finalize_job
    assert "name: promotion-selection-v1" in sync_job
    assert "run-id:" not in sync_job

    report_job = jobs.split("  report_promotion:", 1)[1]
    assert "name: promotion-selection-v1" in report_job
    assert "if: needs.finalize.result == 'success'" in report_job
    assert "run-id:" not in report_job


def test_secret_bearing_release_jobs_export_only_scalar_outputs() -> None:
    allowed = {
        ("promote-container-candidate.yml", "finalize"): {
            "finalized_count": "${{ steps.select.outputs.finalized_count }}",
            "has_openrecon": "${{ steps.select.outputs.has_openrecon }}",
        },
        ("build-app.yml", "build-image"): {
            "IMGDIFFERS": "${{ steps.imgcompare.outputs.IMGDIFFERS }}",
        },
    }
    observed: dict[tuple[str, str], dict[str, object]] = {}
    for workflow_name in (
        "build-app.yml",
        "promote-container-candidate.yml",
        "pr-container-candidate.yml",
        "report-container-candidate.yml",
    ):
        data = yaml.safe_load(Path(".github/workflows", workflow_name).read_text())
        for job_name, job in data.get("jobs", {}).items():
            serialized = yaml.safe_dump(job)
            outputs = job.get("outputs")
            if outputs and (
                "secrets." in serialized or job.get("secrets") == "inherit"
            ):
                observed[(workflow_name, job_name)] = dict(outputs)
    assert observed == allowed


def test_release_paths_dispatch_unchanged_openrecon_recipes() -> None:
    build_workflow = Path(".github/workflows/build-app.yml").read_text()
    promote_workflow = Path(
        ".github/workflows/promote-container-candidate.yml"
    ).read_text()

    flag = "--dispatch-unchanged"
    assert build_workflow.count(flag) == 1
    assert promote_workflow.count(flag) == 1


def test_candidate_promotion_uses_trusted_main_oidc_identity() -> None:
    """Promotion resolves a main push to the tested PR head before publishing."""
    workflow = Path(".github/workflows/promote-container-candidate.yml").read_text()

    assert "  push:\n    branches: [main]" in workflow
    assert "  workflow_dispatch:" in workflow
    assert "pull_request_target:" not in workflow
    assert "listPullRequestsAssociatedWithCommit" in workflow
    assert "item.merge_commit_sha === context.sha" in workflow
    assert "needs.resolve.outputs.should_promote == 'true' &&" in workflow
    assert "needs.resolve.outputs.recipes != '[]'" in workflow
    assert "HEAD_SHA: ${{ needs.resolve.outputs.head_sha }}" in workflow
    assert "PR_NUMBER: ${{ needs.resolve.outputs.pr_number }}" in workflow


def test_pr_and_postmerge_workflows_share_the_release_planner() -> None:
    candidate = Path(".github/workflows/pr-container-candidate.yml").read_text()
    promotion = Path(".github/workflows/promote-container-candidate.yml").read_text()

    planner = "python tools/one_pr_release.py --repo-root . detect"
    assert "../trusted/tools/one_pr_release.py --repo-root . detect" in candidate
    assert planner in promotion
    assert "steps.detect.outputs.changed_recipes != ''" in candidate
    assert "steps.detect.outputs.changed_recipes != '[]'" in candidate
    assert "RECIPES: ${{ steps.detect.outputs.changed_recipes }}" in candidate
    assert '- "recipes/**"' in promotion
    assert "needs.resolve.outputs.recipes != '[]'" in promotion
    assert "permissions: {}" in promotion


def test_candidate_promotion_installs_aws_cli_before_s3_upload() -> None:
    workflow = Path(".github/workflows/promote-container-candidate.yml").read_text()

    install_step = workflow.split("      - name: Install promotion dependencies", 1)[1]
    install_step = install_step.split(
        "      - name: Download candidate bundles without executing them", 1
    )[0]
    assert "awscli-exe-linux-x86_64.zip" in install_step
    assert "aws --version" in install_step


def test_candidate_promotion_preserves_optional_publish_behaviour() -> None:
    workflow = Path(".github/workflows/promote-container-candidate.yml").read_text()

    assert "for attempt in 1 2 3" in workflow
    assert "Make Quay repositories public" in workflow
    assert "QUAY_API_TOKEN" in workflow
    assert "/changevisibility" in workflow
    assert "python -m builder.oci_labels image" in workflow
    assert workflow.count('"${SIF_ANNOTATION_ARGS[@]}"') == 2


def test_candidate_promotion_refreshes_auth_after_long_publication() -> None:
    workflow = Path(".github/workflows/promote-container-candidate.yml").read_text()

    checkout = workflow.split("      - name: Checkout trusted main", 1)[1].split(
        "      - uses: actions/setup-python@v6", 1
    )[0]
    token_step = "      - name: Create fresh release token for metadata push"
    metadata_step = "      - name: Commit generated release metadata directly to main"

    assert "persist-credentials: false" in checkout
    assert workflow.index(
        "      - name: Attach tested SIF to staged OCI images"
    ) < workflow.index(token_step)
    assert workflow.index(token_step) < workflow.index(metadata_step)
    metadata = workflow.split(metadata_step, 1)[1].split(
        "      - name: Sync OpenRecon metadata", 1
    )[0]
    assert "RELEASE_TOKEN: ${{ steps.metadata-token.outputs.token }}" in metadata
    assert (
        metadata.count('http.https://github.com/.extraheader="${git_auth_header}"') == 2
    )


def test_manual_and_candidate_release_paths_share_openrecon_sync_helper() -> None:
    build_workflow = Path(".github/workflows/build-app.yml").read_text()
    promote_workflow = Path(
        ".github/workflows/promote-container-candidate.yml"
    ).read_text()

    helper = "python tools/sync_openrecon.py"
    assert build_workflow.count(helper) == 1
    assert promote_workflow.count(helper) == 1


def test_build_app_workflow_strips_version_inline_comments() -> None:
    workflow = Path(".github/workflows/build-app.yml").read_text()
    old_version_extractor = (
        "VERSION=$(sed -n 's/^version:[[:space:]]*//p' "
        '"recipes/${APPLICATION}/build.yaml" | head -1 | tr -d "\\"\'")'
    )

    assert "sed 's/[[:space:]]#.*$//'" in workflow
    assert old_version_extractor not in workflow


def test_build_app_workflow_compares_image_config_not_only_rootfs() -> None:
    workflow = Path(".github/workflows/build-app.yml").read_text()
    config_job = workflow.split("  config:", 1)[1].split("  build-image:", 1)[0]
    build_image_job = workflow.split("  build-image:", 1)[1].split(
        "  push-dockerhub:", 1
    )[0]

    assert "secrets." not in config_job
    assert "IMAGE_FINGERPRINT_CACHE" in build_image_job
    assert "IMAGE_FINGERPRINT_NEW" in build_image_job
    assert build_image_job.count("python3 builder/image_fingerprint.py") == 2
    assert "ROOTFS_CACHE" not in workflow
    assert "ROOTFS_NEW" not in workflow


def test_build_image_job_fingerprints_latest_without_pulling_it() -> None:
    # `docker inspect` needs the image locally, so fingerprinting :latest used
    # to download every layer just to read the small config object. Keeping
    # remote fingerprinting inside build-image also keeps secrets out of config,
    # whose outputs carry container names that may contain GH_REGISTRY.
    workflow = Path(".github/workflows/build-app.yml").read_text()
    build_image_job = workflow.split("  build-image:", 1)[1].split(
        "  push-dockerhub:", 1
    )[0]

    assert "docker pull" not in build_image_job
    assert (
        "python3 builder/image_fingerprint.py \\\n"
        '            --remote --allow-missing --architecture "$ARCHITECTURE" "$IMAGE_REF"'
    ) in build_image_job
    assert build_image_job.index("Read latest image fingerprint from registry") < (
        build_image_job.index("Compare new and cached images")
    )


def test_build_image_job_fingerprints_the_new_image_locally() -> None:
    # The new image only exists in the local daemon at comparison time.
    workflow = Path(".github/workflows/build-app.yml").read_text()
    build_image_job = workflow.split("  build-image:", 1)[1].split(
        "  push-dockerhub:", 1
    )[0]
    compare_step = build_image_job.split(
        "      - name: Compare new and cached images", 1
    )[1].split("      - name: Push to GHCR", 1)[0]

    assert 'python3 builder/image_fingerprint.py "$IMAGE_REF"' in compare_step
    assert "--remote" not in compare_step


def test_create_pr_job_generates_release_without_rebuilding() -> None:
    workflow = Path(".github/workflows/build-app.yml").read_text()
    create_pr_job = workflow.split("  create-pr:", 1)[1]

    assert (
        'python3 -m builder release "$APPLICATION" --write --architecture "$ARCHITECTURE"'
        in create_pr_job
    )
    assert (
        'python3 -m builder build "$APPLICATION" --recreate --generate-release --architecture "$ARCHITECTURE"'
        not in create_pr_job
    )


def test_build_app_workflow_stages_without_hidden_docker_builds() -> None:
    workflow = Path(".github/workflows/build-app.yml").read_text()
    config_job = workflow.split("  config:", 1)[1].split("  build-image:", 1)[0]
    build_image_job = workflow.split("  build-image:", 1)[1].split(
        "  push-dockerhub:", 1
    )[0]

    assert (
        'python3 -m builder stage "$APPLICATION" --recreate --architecture "$ARCHITECTURE"'
        in config_job
    )
    assert (
        'python3 -m builder stage "$APPLICATION" --recreate --download --architecture "$ARCHITECTURE"'
        in build_image_job
    )
    assert "python3 -m builder build" not in config_job
    assert "python3 -m builder build" not in build_image_job
    assert "docker buildx build" in build_image_job


def test_dive_waste_check_is_reported_on_release_pr_without_opening_an_issue() -> None:
    build_workflow = Path(".github/workflows/build-app.yml").read_text()
    release_test_workflow = Path(".github/workflows/test-release-pr.yml").read_text()

    assert "Analyze image layer waste with Dive" not in build_workflow
    assert "Open issue for Dive wasted space" not in build_workflow
    assert "Analyze image layer waste with Dive" in release_test_workflow
    assert "Dive image layer waste analysis" in release_test_workflow
    assert "${DOCKER_HOST:-unix:///var/run/docker.sock}" in release_test_workflow
    assert "${docker_socket#unix://}:/var/run/docker.sock" in release_test_workflow
    assert "dive-status-${{ matrix.release.name }}.txt" in release_test_workflow
    assert "gh issue create" not in release_test_workflow


def test_nectar_mirrors_are_best_effort() -> None:
    workflow = Path(".github/workflows/build-app.yml").read_text()
    push_nectar_job = workflow.split("  push-nectar-registry:", 1)[1].split(
        "  build-simg:", 1
    )[0]
    upload_nectar_job = workflow.split("  upload-nectar:", 1)[1].split(
        "  upload-s3:", 1
    )[0]

    assert "continue-on-error: true" in push_nectar_job
    assert "continue-on-error: true" in upload_nectar_job


def test_simg_upload_jobs_are_skipped_when_simg_build_is_skipped() -> None:
    workflow = Path(".github/workflows/build-app.yml").read_text()
    build_simg_header = workflow.split("  build-simg:", 1)[1].split("    runs-on:", 1)[
        0
    ]
    upload_nectar_header = workflow.split("  upload-nectar:", 1)[1].split(
        "    # Nectar", 1
    )[0]
    upload_s3_header = workflow.split("  upload-s3:", 1)[1].split("    runs-on:", 1)[0]

    assert "inputs.skip_simg_build != 'true'" in build_simg_header
    assert "inputs.skip_simg_build != 'true'" in upload_nectar_header
    assert "inputs.skip_simg_build != 'true'" in upload_s3_header


def test_build_simg_uses_selected_runner_pool() -> None:
    workflow = Path(".github/workflows/build-app.yml").read_text()
    build_simg_job = workflow.split("  build-simg:", 1)[1].split("  upload-nectar:", 1)[
        0
    ]

    assert "runs-on: ${{ fromJSON(inputs.runner) }}" in build_simg_job
    assert "contains(inputs.runner, 'arm')" not in build_simg_job


def test_build_simg_sets_apptainer_paths_for_non_github_runners() -> None:
    workflow = Path(".github/workflows/build-app.yml").read_text()
    build_simg_job = workflow.split("  build-simg:", 1)[1].split("  upload-nectar:", 1)[
        0
    ]
    common_setup = build_simg_job.split("      - name: Set runner base path", 1)[
        1
    ].split(
        "      - name: Configure GitHub-hosted runner",
        1,
    )[0]

    assert "elif [ -d /home/runner/_work ]; then" in common_setup
    assert "BASE_PATH=/home/runner/_work" in common_setup
    assert '"$BASE_PATH/apptainer/cache" "$BASE_PATH/apptainer/tmp"' in common_setup
    assert (
        'sudo chown -R "$(id -u):$(id -g)" "$BASE_PATH/tmp" "$BASE_PATH/apptainer"'
        in common_setup
    )
    assert 'sudo chmod -R u+rwX "$BASE_PATH/tmp" "$BASE_PATH/apptainer"' in common_setup
    assert 'APPTAINER_CACHEDIR="$BASE_PATH/apptainer/cache"' in common_setup
    assert 'APPTAINER_TMPDIR="$BASE_PATH/apptainer/tmp"' in common_setup
    assert 'SINGULARITY_CACHEDIR="$BASE_PATH/apptainer/cache"' in common_setup
    assert 'SINGULARITY_TMPDIR="$BASE_PATH/apptainer/tmp"' in common_setup


def test_nectar_registry_username_is_explicit() -> None:
    workflow = Path(".github/workflows/build-app.yml").read_text()
    push_nectar_job = workflow.split("  push-nectar-registry:", 1)[1].split(
        "  build-simg:", 1
    )[0]

    assert "username: s.bollmann@uq.edu.au" in push_nectar_job
    assert "REGISTRY_RC_NECTAR_ORG_AU_USERNAME" not in workflow


def test_update_apps_json_syncs_neurocommand_icons() -> None:
    workflow = Path(".github/workflows/update-apps-json.yml").read_text()

    assert "python -m pip install cairosvg" in workflow
    assert "-r requirements.txt" in workflow
    assert "python .github/workflows/scripts/sync_neurocontainer_icons.py" in workflow
    assert "--neurocontainers-path .." in workflow
    assert "git diff --quiet neurodesk/apps.json neurodesk/icons" in workflow
    assert "git add neurodesk/apps.json neurodesk/icons" in workflow


def test_update_apps_json_pushes_fixed_branch_without_per_release_pr() -> None:
    # apps.json updates flow through the fixed update-apps-json branch that
    # neurocommand's consolidation queue consumes; opening a PR per release
    # floods subscribers with notifications.
    workflow = Path(".github/workflows/update-apps-json.yml").read_text()

    assert 'BRANCH_NAME="update-apps-json"' in workflow
    assert 'git push --force origin "$BRANCH_NAME"' in workflow
    assert "gh pr create" not in workflow
    assert "group: update-apps-json" in workflow


def test_update_apps_json_runs_for_release_file_pushes() -> None:
    # Release metadata can be removed directly from main as well as merged via
    # a PR. A main-branch push trigger covers both paths and avoids leaving the
    # fixed update branch with a stale release snapshot.
    workflow = Path(".github/workflows/update-apps-json.yml").read_text()

    assert (
        '  push:\n    branches: [main]\n    paths:\n      - "releases/**/*.json"'
        in workflow
    )
    assert '      - "recipes/**/build.yaml"' in workflow
    assert "pull_request:" not in workflow
    assert "github.event.pull_request.merged" not in workflow


def test_release_tests_select_native_runners_and_keep_artifacts_separate() -> None:
    import yaml

    workflow = yaml.safe_load(Path(".github/workflows/test-release-pr.yml").read_text())
    job = workflow["jobs"]["test-containers"]
    assert " ".join(job["runs-on"].split()) == (
        "${{ matrix.release.architecture == 'aarch64' && "
        "(github.event.pull_request.head.repo.full_name == github.repository && "
        "'ibm-arm-runners' || 'ubuntu-24.04-arm') || 'neurodesk-arcrunner-release-test' }}"
    )
    assert job["strategy"]["matrix"]["release"] == (
        "${{ fromJson(needs.detect-changes.outputs.modified-releases) }}"
    )
    steps = {step["name"]: step for step in job["steps"]}
    dependencies = steps["Install dependencies"]["run"]
    assert steps["Checkout trusted base"]["with"]["ref"] == (
        "${{ github.event.pull_request.base.sha }}"
    )
    assert steps["Checkout trusted base"]["with"]["path"] == "trusted"
    assert "pip install -r ../trusted/requirements.txt" in dependencies
    assert "sudo apt-get install -y git-annex" in dependencies
    assert "datalad-installer" not in dependencies
    assert (
        steps["Install Apptainer"]["uses"]
        == "./trusted/.github/actions/setup-apptainer"
    )
    dive_step = steps["Analyze image layer waste with Dive"]
    assert dive_step["env"]["PYTHONPATH"] == "${{ github.workspace }}/trusted"
    assert dive_step["env"]["PYTHONSAFEPATH"] == "1"
    assert (
        "${GITHUB_WORKSPACE}/trusted/.github/.dive-ci.yml:/tmp/.dive-ci.yml:ro"
        in dive_step["run"]
    )
    test_step = steps["Run container tests"]
    assert test_step["env"]["PYTHONPATH"] == "${{ github.workspace }}/trusted"
    assert test_step["env"]["PYTHONSAFEPATH"] == "1"
    assert steps["Upload test results"]["with"]["name"] == (
        "test-results-${{ matrix.release.name }}-${{ matrix.release.version }}"
    )
    summary_steps = workflow["jobs"]["summarize-results"]["steps"]
    assert summary_steps[0]["with"]["merge-multiple"] is False
    assert "test-results-*/test-results-*.json" in summary_steps[1]["run"]
    assert "test-results-*/dive-status-*.txt" in summary_steps[1]["run"]


def test_release_summary_counts_single_and_multiple_artifact_layouts(tmp_path) -> None:
    import json
    import os
    import subprocess

    import yaml

    workflow = yaml.safe_load(Path(".github/workflows/test-release-pr.yml").read_text())
    steps = workflow["jobs"]["summarize-results"]["steps"]
    script = next(step["run"] for step in steps if step.get("id") == "summary")
    # download-artifact extracts a single match directly into path, while
    # multiple matches use per-artifact directories with merge-multiple=false.
    for layout in ("single", "multiple", "missing"):
        workspace = tmp_path / layout
        workspace.mkdir()
        folder = workspace / "test-results"
        folder.mkdir()
        expected_total = 0 if layout == "missing" else (1 if layout == "single" else 2)
        for index in range(expected_total):
            destination = (
                folder if layout == "single" else folder / f"test-results-tool{index}"
            )
            destination.mkdir(exist_ok=True)
            (destination / f"test-results-tool{index}.json").write_text(
                json.dumps({"failed": index})
            )
            (destination / f"dive-status-tool{index}.txt").write_text(
                "passed" if index == 0 else "failed"
            )
        output = workspace / "outputs"
        subprocess.run(
            ["bash", "-e", "-c", script],
            cwd=workspace,
            env={**os.environ, "GITHUB_OUTPUT": str(output)},
            check=True,
            capture_output=True,
            text=True,
        )
        values = dict(line.split("=", 1) for line in output.read_text().splitlines())
        assert int(values["total"]) == expected_total
        assert int(values["passed"]) == (0 if layout == "missing" else 1)
        assert int(values["failed"]) == (0 if layout == "single" else 1)
        assert int(values["wasted_space"]) == (1 if layout == "multiple" else 0)


@pytest.mark.parametrize(
    ("workflow", "job_name"),
    [
        ("recipes-ci", "verify"),
        ("cold-build-validation", "verify"),
        ("test-setup-apptainer", "native-smoke"),
    ],
)
def test_fusion_arm64_routing_and_fork_fallback(workflow: str, job_name: str) -> None:
    path = Path(f".github/workflows/{workflow}.yml")
    job = yaml.safe_load(path.read_text())["jobs"][job_name]
    routing = " ".join(job["runs-on"].split())
    assert "github.repository == 'neurodesk/neurocontainers'" in routing
    if workflow == "cold-build-validation":
        assert "matrix.architecture == 'aarch64' && 'ibm-arm-runners'" in routing
        assert "matrix.architecture == 'aarch64' && 'ubuntu-24.04-arm'" in routing
    else:
        assert routing.startswith(
            "${{ matrix.architecture == 'aarch64' && "
            "(github.repository == 'neurodesk/neurocontainers' && "
            "(github.event_name != 'pull_request' || "
            "github.event.pull_request.head.repo.full_name == github.repository) && "
            "'ibm-arm-runners' || 'ubuntu-24.04-arm') || "
        )
    for step in job["steps"]:
        if step.get("uses", "").startswith("useblacksmith/"):
            assert "matrix.architecture != 'aarch64'" in step["if"]


def test_candidate_arm64_uses_fusion_regardless_of_labels() -> None:
    path = Path(".github/workflows/pr-container-candidate.yml")
    job = yaml.safe_load(path.read_text())["jobs"]["candidate"]
    assert " ".join(job["runs-on"].split()).startswith(
        "${{ matrix.architecture == 'aarch64' && "
        "(github.event.pull_request.head.repo.full_name == github.repository && "
        "'ibm-arm-runners' || 'ubuntu-24.04-arm') || "
    )
    assert "ci-github-arm" not in job["runs-on"]
    assert "ci-blacksmith-x86" in job["runs-on"]


@pytest.mark.parametrize(
    ("choice", "expected_x86"),
    [
        ("ibm-arm-runners", "blacksmith-8vcpu-ubuntu-2404"),
        (
            "neurodesk-syd-arcrunner-neurocontainers",
            "neurodesk-syd-arcrunner-neurocontainers",
        ),
    ],
)
def test_manual_build_routes_arm64_to_fusion(
    tmp_path: Path, choice: str, expected_x86: str
) -> None:
    import json
    import subprocess

    workflow = yaml.safe_load(Path(".github/workflows/manual-build.yml").read_text())
    steps = workflow["jobs"]["list-apps"]["steps"]
    select = next(step for step in steps if step.get("id") == "select_runner")
    output = tmp_path / "output"
    subprocess.run(
        ["bash", "-euc", select["run"]],
        env={
            "GITHUB_REPOSITORY": "neurodesk/neurocontainers",
            "CHOICE": choice,
            "GITHUB_OUTPUT": str(output),
        },
        check=True,
    )
    values = dict(line.split("=", 1) for line in output.read_text().splitlines())
    assert json.loads(values["default_runner"]) == expected_x86
    assert json.loads(values["arm64_runner"]) == "ibm-arm-runners"


def test_recipes_ci_expands_only_the_fusion_arm64_matrix_limit() -> None:
    path = Path(".github/workflows/recipes-ci.yml")
    strategy = yaml.safe_load(path.read_text())["jobs"]["verify"]["strategy"]
    assert strategy["max-parallel"] == (
        "${{ github.repository == 'neurodesk/neurocontainers' && "
        "inputs.architecture == 'arm64' && 30 || 8 }}"
    )


def test_candidate_workflow_reclaims_docker_storage_after_saving_archive() -> None:
    workflow = yaml.safe_load(
        Path(".github/workflows/pr-container-candidate.yml").read_text()
    )
    steps = workflow["jobs"]["candidate"]["steps"]
    create_step = next(
        step for step in steps if step.get("name") == "Create immutable candidate files"
    )
    run = create_step["run"]
    save_idx = run.index('docker save "${CANDIDATE_TAG}"')
    rmi_idx = run.index('docker rmi -f "${CANDIDATE_TAG}"')
    prune_idx = run.index("docker builder prune -af")
    assert save_idx < rmi_idx < prune_idx
