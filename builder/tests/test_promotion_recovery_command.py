import json
import os
from pathlib import Path
import subprocess

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[2]
COMMAND = (
    "gh workflow run promote-container-candidate.yml "
    "--repo neurodesk/neurocontainers --ref main "
    "-f pr_number=3769 -f staged_run_id=40427710945"
)
COMMENT = (
    "<!-- one-pr-container-candidate -->\n"
    "<!-- container-release-identity: surfice 1.0.20211006 -->\n"
    "<!-- container-release-status:start -->\n"
    "## promotion running\n"
    "<!-- container-release-status:end -->"
)


def run_report(
    event,
    publish,
    finalize,
    comment=COMMENT,
    *,
    cwd=None,
    selection=None,
    raw_selection=None,
    check=True,
    **overrides,
):
    workflow = yaml.safe_load(
        (ROOT / ".github/workflows/promote-container-candidate.yml").read_text()
    )
    script_step = next(
        step
        for step in workflow["jobs"]["report_promotion"]["steps"]
        if step.get("name") == "Update the existing container lifecycle comment"
    )
    script = script_step["with"]["script"]
    harness = r"""
const input = JSON.parse(process.argv[1]);
const AsyncFunction = Object.getPrototypeOf(async function() {}).constructor;
const observed = {errors: [], summary: []};
const summary = {
  addHeading(text) { observed.summary.push(text); return summary; },
  addRaw(text) { observed.summary.push(text); return summary; },
  addCodeBlock(text) { observed.summary.push(text); return summary; },
  addLink(text, href) { observed.summary.push(href); return summary; },
  async write() {},
};
const core = {
  error: message => observed.errors.push(message),
  notice: () => {},
  setFailed: message => { throw new Error(message); },
  summary,
};
const github = {
  rest: {issues: {
    listComments: 'comments',
    updateComment: async args => { observed.updated = args.body; },
  }},
  paginate: async () => input.comment
    ? [{id: 1, user: {type: 'Bot'}, body: input.comment}]
    : [],
};
const context = {
  eventName: input.event, runId: 40427710945, runNumber: 77,
  repo: {owner: 'neurodesk', repo: 'neurocontainers'},
};
(async () => {
  await new AsyncFunction('github', 'context', 'core', 'require', input.script)(
    github, context, core, require
  );
  process.stdout.write(JSON.stringify(observed));
})().catch(error => { console.error(error); process.exitCode = 1; });
"""
    if cwd is not None and (selection is not None or raw_selection is not None):
        selection_dir = Path(cwd) / "promotion-selection"
        selection_dir.mkdir(parents=True, exist_ok=True)
        payload = (
            raw_selection
            if raw_selection is not None
            else json.dumps(selection, indent=2)
        )
        (selection_dir / "promotion-selection.json").write_text(
            payload, encoding="utf-8"
        )
    env = {
        **os.environ,
        "PR_NUMBER": "3769",
        "AWAIT_RESULT": "success",
        "PUBLISH_RESULT": publish,
        "FINALIZE_RESULT": finalize,
        "SYNC_RESULT": "skipped",
        "SKIP_REASON": "",
        "UNAVAILABLE": "",
        **overrides,
    }
    result = subprocess.run(
        [
            "node",
            "-e",
            harness,
            json.dumps({"script": script, "event": event, "comment": comment}),
        ],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        check=check,
        timeout=10,
    )
    if not check:
        return result
    return json.loads(result.stdout)


def test_finalize_only_failure_reports_the_exact_recovery_command():
    observed = run_report("push", "success", "failure")

    assert "finalization failed" in observed["updated"]
    assert f"```bash\n{COMMAND}\n```" in observed["updated"]
    assert any(COMMAND in error for error in observed["errors"])
    assert COMMAND in observed["summary"]


@pytest.mark.parametrize(
    ("event", "publish"),
    [
        # A failed publish job has no complete staged set to recover.
        ("push", "failure"),
        # Recovery itself only accepts a failed push run as its source.
        ("workflow_dispatch", "success"),
    ],
)
def test_unrecoverable_failures_do_not_offer_recovery(event, publish):
    observed = run_report(event, publish, "failure")

    assert "staged_run_id" not in observed["updated"]
    assert "staged recovery" in observed["updated"]
    assert observed["errors"] == []
    assert observed["summary"] == []


def test_recovery_command_reaches_the_run_without_a_candidate_comment():
    observed = run_report("push", "success", "failure", comment=None)

    assert "updated" not in observed
    assert any(COMMAND in error for error in observed["errors"])
    assert COMMAND in observed["summary"]


def test_missing_bundles_point_at_manual_build_instead_of_a_rerun():
    observed = run_report(
        "push", "skipped", "skipped", AWAIT_RESULT="failure", UNAVAILABLE="missing"
    )

    assert "candidate bundles are unavailable" in observed["updated"]
    assert "manual-build" in observed["updated"]
    assert "pr_number=" not in observed["updated"]


def test_a_refused_republish_keeps_the_finalized_status():
    observed = run_report(
        "workflow_dispatch",
        "skipped",
        "skipped",
        AWAIT_RESULT="failure",
        UNAVAILABLE="finalized",
    )

    assert "updated" not in observed


@pytest.mark.parametrize("event", ["push", "workflow_dispatch"])
def test_successful_report_lists_secret_substring_containers_from_selection(
    tmp_path, event
):
    observed = run_report(
        event,
        "success",
        "success",
        cwd=tmp_path,
        selection=[
            {"container": "neurodesktop-lite", "openrecon": False},
            {"container": "neurodesktop-lite_arm64", "openrecon": False},
        ],
        SYNC_RESULT="skipped",
    )

    assert "promotion finalized" in observed["updated"]
    assert (
        "Finalized containers: neurodesktop-lite, neurodesktop-lite_arm64."
        in observed["updated"]
    )
    assert "No containers were finalized" not in observed["updated"]


def test_successful_report_marks_explicit_empty_selection_as_superseded(tmp_path):
    observed = run_report(
        "push",
        "success",
        "success",
        cwd=tmp_path,
        selection=[],
        SYNC_RESULT="skipped",
    )

    assert (
        "No containers were finalized. Every staged candidate was superseded."
        in (observed["updated"])
    )


@pytest.mark.parametrize("comment", [COMMENT, None])
@pytest.mark.parametrize(
    "raw_selection",
    [
        None,
        "{not json",
        "{}",
        json.dumps([{"container": "../bad", "openrecon": False}]),
    ],
)
def test_successful_report_fails_visibly_on_missing_or_invalid_selection(
    tmp_path, comment, raw_selection
):
    result = run_report(
        "push",
        "success",
        "success",
        comment=comment,
        cwd=tmp_path,
        raw_selection=raw_selection,
        check=False,
    )

    assert result.returncode != 0


@pytest.mark.parametrize("comment", [COMMENT, None])
def test_successful_report_rejects_unexpectedly_skipped_openrecon_sync(
    tmp_path, comment
):
    result = run_report(
        "push",
        "success",
        "success",
        comment=comment,
        cwd=tmp_path,
        selection=[{"container": "qsmxt", "openrecon": True}],
        SYNC_RESULT="skipped",
        check=False,
    )

    assert result.returncode != 0
    assert "OpenRecon sync was unexpectedly skipped" in result.stderr
