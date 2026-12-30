from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github/workflows"
REPOSITORY = "example/flektor"
REVISION = "a" * 40

# Public: runs the code of a pull request, which can come from a fork.
PUBLIC = {
    "commit-lint.yml",
    "contracts.yml",
    "contribution-policy.yml",
    "dco.yml",
    "rust-quality.yml",
    "sdk-quality.yml",
    "security.yml",
}
# Code scanning: runs on pull requests, main and a schedule, and writes only its alerts.
CODE_SCANNING = {"codeql.yml"}
# Metadata: has write permission for Dependabot only, and must not run the code of a pull request.
# GitHub gives a fork a read-only token on `pull_request`, and blocks `pull_request_target` by default.
METADATA = {"dependabot-priority-label.yml"}
# Release: the only workflow with signing material and identity tokens.
RELEASE = {"release.yml"}
# Maintenance: a person with write access starts it. The value lists the jobs that can write.
MAINTENANCE = {
    "compatibility-gates.yml": set(),
    "connector-promotion.yml": set(),
    "dependency-duplicates.yml": {("review", "issues")},
    "dependency-ranges.yml": set(),
    "devcontainer.yml": set(),
    "docs-site.yml": set(),
    "fuzz.yml": {("alert", "issues")},
    "platforms-nightly.yml": {("alert", "issues")},
    "platforms-pr.yml": set(),
    "sdk-deployment-example.yml": set(),
    "telemetry-nightly.yml": set(),
    "test-reliability.yml": set(),
}
RELEASE_WRITERS = {
    ("deploy-plugin-registry", "id-token"),
    ("deploy-plugin-registry", "pages"),
    ("prepare-draft-release", "contents"),
    ("publish-audit-report", "contents"),
    ("publish-native-runtimes", "contents"),
    ("promote-npm", "id-token"),
    ("publish-crates", "id-token"),
    ("publish-npm", "id-token"),
    ("publish-release-assets", "contents"),
}


class Workflow:
    def __init__(self, path: Path) -> None:
        self.text = path.read_text(encoding="utf-8")
        document = yaml.safe_load(self.text)
        # YAML 1.1 reads the key `on` as a boolean.
        events = document.get("on", document.get(True))
        self.events = {events} if isinstance(events, str) else set(events)
        self.permissions = document["permissions"]
        self.jobs = document["jobs"]

    def writers(self) -> set[tuple[str, str]]:
        return {
            (job, scope)
            for job, definition in self.jobs.items()
            for scope, access in definition.get("permissions", self.permissions).items()
            if access == "write"
        }

    def secrets(self) -> set[str]:
        return {
            job
            for job, definition in self.jobs.items()
            if re.search(r"\bsecrets\s*[.\[]", json.dumps(definition, default=str))
        }


class WorkflowTrustTests(unittest.TestCase):
    def setUp(self) -> None:
        self.workflows = {path.name: Workflow(path) for path in WORKFLOWS.glob("*.yml")}

    def test_every_workflow_has_one_trust_level(self) -> None:
        classified = [*PUBLIC, *CODE_SCANNING, *METADATA, *RELEASE, *MAINTENANCE]

        self.assertEqual(sorted(classified), sorted(self.workflows))
        self.assertEqual(list(WORKFLOWS.glob("*.yaml")), [])

    def test_fork_validation_has_no_write_permission_secret_or_custom_runner(self) -> None:
        for name in PUBLIC:
            workflow = self.workflows[name]
            with self.subTest(name):
                # A schedule runs the code of the default branch only.
                self.assertLessEqual(workflow.events, {"pull_request", "workflow_dispatch", "schedule"})
                self.assertEqual(workflow.permissions, {"contents": "read"})
                self.assertEqual(workflow.writers(), set())
                self.assertEqual(workflow.secrets(), set())
                for job, definition in workflow.jobs.items():
                    self.assertNotIn("environment", definition, job)
                    runner = definition["runs-on"]
                    self.assertNotIn("self-hosted", str(runner), job)
                    if "vars." in str(runner):
                        self.assertIn("github.event_name == 'workflow_dispatch' && vars.", runner, job)

    def test_code_scanning_can_only_write_alerts(self) -> None:
        for name in CODE_SCANNING:
            workflow = self.workflows[name]
            with self.subTest(name):
                self.assertEqual(workflow.events, {"pull_request", "push", "schedule", "workflow_dispatch"})
                self.assertEqual(workflow.writers(), {("analyze", "security-events")})
                self.assertEqual(workflow.secrets(), set())

    def test_privileged_labeling_reads_only_metadata_from_the_intended_actor(self) -> None:
        for name in METADATA:
            workflow = self.workflows[name]
            with self.subTest(name):
                self.assertEqual(workflow.events, {"pull_request"})
                for definition in workflow.jobs.values():
                    self.assertEqual(definition["if"], "github.event.pull_request.user.login == 'dependabot[bot]'")
                    for step in definition["steps"]:
                        self.assertNotIn("uses", step)
                        self.assertNotIn("${{", step["run"])

    def test_only_the_expected_jobs_can_write(self) -> None:
        for name, writers in MAINTENANCE.items():
            workflow = self.workflows[name]
            with self.subTest(name):
                self.assertEqual(workflow.events, {"workflow_dispatch"})
                self.assertEqual(workflow.writers(), writers)
                self.assertEqual(workflow.secrets(), set())

        for name in RELEASE:
            workflow = self.workflows[name]
            self.assertEqual(workflow.events, {"workflow_dispatch"})
            self.assertEqual(workflow.writers(), RELEASE_WRITERS)
            for job in workflow.secrets() | {job for job, _ in workflow.writers()}:
                with self.subTest(job):
                    self.assertIn("environment", workflow.jobs[job])
                    self.assertIn("inputs.confirm == 'PUBLISH'", workflow.jobs[job]["if"])

    def test_actions_are_pinned_and_events_are_not_shell_input(self) -> None:
        actions = [*WORKFLOWS.glob("*.yml"), *(ROOT / ".github/actions").glob("*/action.yml")]
        for path in actions:
            text = path.read_text(encoding="utf-8")
            with self.subTest(path.parent.name + "/" + path.name):
                for action in re.findall(r"^\s*(?:-\s+)?uses:\s*([^\s#]+)", text, re.MULTILINE):
                    if not action.startswith("./"):
                        self.assertRegex(action, r"@[0-9a-f]{40}$")
                document = yaml.safe_load(text)
                jobs = document.get("jobs", {"action": document.get("runs", {})})
                for definition in jobs.values():
                    for step in definition.get("steps", []):
                        self.assertNotRegex(
                            step.get("run", ""),
                            r"\$\{\{[^}]*(?:github\.event\.(?:pull_request\.(?:title|body|head)|issue|comment)|github\.head_ref)",
                        )

    def test_release_does_not_share_a_cache_prefix_with_fork_validation(self) -> None:
        def prefixes(name: str) -> set[str]:
            keys = set()
            for definition in self.workflows[name].jobs.values():
                for step in definition["steps"]:
                    if "actions/cache" in step.get("uses", ""):
                        inputs = step["with"]
                        for key in [inputs["key"], *inputs.get("restore-keys", "").splitlines()]:
                            if key.strip():
                                keys.add(re.sub(r"\$\{\{.*", "", key.strip()))
            return keys

        release = prefixes("release.yml")
        self.assertTrue(release)
        self.assertNotIn("", release)
        for name in PUBLIC:
            for key in release:
                self.assertFalse(
                    any(other and (key.startswith(other) or other.startswith(key)) for other in prefixes(name)),
                    f"{name} shares the cache prefix {key}",
                )

    def test_publication_rejects_an_unrelated_validation_run(self) -> None:
        # Arrange: take the check from the workflow, so the test cannot differ from it.
        steps = self.workflows["release.yml"].jobs["verify-validation-run"]["steps"]
        script = next(step["run"] for step in steps if step.get("if") == "inputs.confirm == 'PUBLISH'")
        check = re.search(r"\"\$run_record\" \"\$source_revision\" <<'PY'\n(.*?)\nPY\n", script, re.DOTALL)
        assert check is not None
        approved = {
            "path": ".github/workflows/release.yml@refs/heads/main",
            "event": "workflow_dispatch",
            "status": "completed",
            "conclusion": "success",
            "head_sha": REVISION,
            "head_repository": {"full_name": REPOSITORY},
        }
        rejected = {
            "fork": {"head_repository": {"full_name": "other/flektor"}},
            "pull request": {"event": "pull_request"},
            "other workflow": {"path": ".github/workflows/sdk-quality.yml"},
            "other revision": {"head_sha": "b" * 40},
            "failed": {"conclusion": "failure"},
            "running": {"status": "in_progress", "conclusion": None},
        }

        def exit_code(run: dict[str, object]) -> int:
            with tempfile.TemporaryDirectory() as directory:
                record = Path(directory) / "run.json"
                record.write_text(json.dumps(run), encoding="utf-8")
                return subprocess.run(
                    [sys.executable, "-c", check[1], str(record), REVISION],
                    env={**os.environ, "GITHUB_REPOSITORY": REPOSITORY},
                    capture_output=True,
                    check=False,
                ).returncode

        # Act and assert
        self.assertEqual(exit_code(approved), 0)
        for name, change in rejected.items():
            with self.subTest(name):
                self.assertEqual(exit_code({**approved, **change}), 1)


if __name__ == "__main__":
    unittest.main()
