import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import date
from pathlib import Path
from unittest.mock import patch

from audit_ecosystems import (
    AuditCli,
    AuditException,
    AuditExceptionStore,
    AuditFinding,
    AuditPolicy,
    AuditReport,
    AuditRunner,
    CvssV3Score,
    Ecosystem,
    LockfileDisposition,
    OsvFindingNormalizer,
    OsvScannerAudit,
    SeverityBand,
)


ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "security/audit-fixtures"
TODAY = date(2026, 10, 4)


class AuditEcosystemTests(unittest.TestCase):
    def test_high_and_critical_findings_block_without_exceptions(self):
        # Arrange
        findings = [
            AuditFinding(Ecosystem.RUST, "HIGH", "high-crate", "1.0", 7.0, None),
            AuditFinding(Ecosystem.TYPESCRIPT, "CRITICAL", "critical-package", "1.0", 9.8, None),
        ]

        # Act
        verdict = AuditPolicy().evaluate(findings, [], TODAY)

        # Assert
        self.assertTrue(verdict.blocks)
        self.assertEqual([item.identifier for item in verdict.blocking_findings], ["HIGH", "CRITICAL"])

    def test_medium_findings_are_reported_without_blocking(self):
        # Arrange
        finding = AuditFinding(Ecosystem.TYPESCRIPT, "MEDIUM", "package", "1.0", 6.9, "1.1")

        # Act
        verdict = AuditPolicy().evaluate([finding], [], TODAY)

        # Assert
        self.assertFalse(verdict.blocks)

    def test_unknown_severity_is_reported_without_threshold_blocking(self):
        # Arrange
        finding = AuditFinding(Ecosystem.TYPESCRIPT, "OSV-2026-1", "package", "1.0", None, None)

        # Act
        verdict = AuditPolicy().evaluate([finding], [], TODAY)

        # Assert
        self.assertFalse(verdict.blocks)
        self.assertEqual(finding.severity_band, SeverityBand.UNKNOWN)

    def test_high_advisory_in_report_only_lockfile_does_not_block(self):
        finding = AuditFinding(
            Ecosystem.RUST,
            "GHSA-REPORT-ONLY",
            "fixture-crate",
            "1.0",
            9.8,
            None,
            lockfile="fuzz/Cargo.lock",
            disposition=LockfileDisposition.REPORT_ONLY,
        )

        verdict = AuditPolicy().evaluate([finding], [], TODAY)

        self.assertFalse(verdict.blocks)
        self.assertEqual(finding.to_json()["disposition"], "report-only")

    def test_normalizer_records_lockfile_and_its_disposition(self):
        payload = json.loads((FIXTURES / "rust.json").read_text(encoding="utf-8"))

        findings = OsvFindingNormalizer.normalize(
            payload, Ecosystem.RUST, "fuzz/Cargo.lock", LockfileDisposition.REPORT_ONLY
        )

        self.assertEqual(findings[0].lockfile, "fuzz/Cargo.lock")
        self.assertEqual(findings[0].disposition, LockfileDisposition.REPORT_ONLY)

    def test_osv_severity_label_blocks_when_no_cvss_vector_is_present(self):
        # Arrange
        payload = json.loads((FIXTURES / "typescript.json").read_text(encoding="utf-8"))
        vulnerability = payload["results"][0]["packages"][0]["vulnerabilities"][0]
        vulnerability["severity"] = []
        vulnerability["database_specific"] = {"severity": "HIGH"}

        # Act
        findings = OsvFindingNormalizer.normalize(payload, Ecosystem.TYPESCRIPT)
        verdict = AuditPolicy().evaluate(findings, [], TODAY)

        # Assert
        self.assertEqual(findings[0].severity_band, SeverityBand.HIGH)
        self.assertTrue(verdict.blocks)

    def test_a_current_exception_allows_its_matching_finding(self):
        # Arrange
        finding = AuditFinding(Ecosystem.TYPESCRIPT, "GHSA-1", "package", "1.0", 8.0, None)
        exception = AuditException("GHSA-1", "package", "upstream patch pending", date(2026, 12, 1), "Security maintainer")

        # Act
        verdict = AuditPolicy().evaluate([finding], [exception], TODAY)

        # Assert
        self.assertFalse(verdict.blocks)

    def test_an_expired_exception_blocks_the_audit(self):
        # Arrange
        exception = AuditException("GHSA-1", "package", "upstream patch pending", date(2026, 10, 3), "Security maintainer")

        # Act
        verdict = AuditPolicy().evaluate([], [exception], TODAY)

        # Assert
        self.assertTrue(verdict.blocks)
        self.assertEqual(verdict.expired_exceptions, (exception,))

    def test_exception_without_a_reason_is_invalid(self):
        # Arrange
        contents = (
            '[[exceptions]]\nid = "GHSA-1"\npackage = "package"\n'
            'reason = ""\nexpires = "2026-11-01"\nowner = "Security maintainer"\n'
        )

        # Act
        with self.assertRaises(ValueError) as raised:
            AuditExceptionStore(TODAY).parse(contents)

        # Assert
        self.assertIn("must not be empty", str(raised.exception))

    def test_exception_expiring_after_ninety_days_is_invalid(self):
        # Arrange
        contents = (
            '[[exceptions]]\nid = "GHSA-1"\npackage = "package"\n'
            'reason = "upstream patch pending"\nexpires = "2027-01-03"\nowner = "Security maintainer"\n'
        )

        # Act
        with self.assertRaises(ValueError) as raised:
            AuditExceptionStore(TODAY).parse(contents)

        # Assert
        self.assertIn("more than 90 days", str(raised.exception))

    def test_exception_expiring_after_exactly_ninety_days_is_valid(self):
        # Arrange
        contents = (
            '[[exceptions]]\nid = "GHSA-1"\npackage = "package"\n'
            'reason = "upstream patch pending"\nexpires = "2027-01-02"\nowner = "Security maintainer"\n'
        )

        # Act
        exceptions = AuditExceptionStore(TODAY).parse(contents)

        # Assert
        self.assertEqual(len(exceptions), 1)

    def test_osv_output_normalizes_aliases_severity_and_fix_version(self):
        # Arrange
        payload = json.loads((FIXTURES / "typescript.json").read_text(encoding="utf-8"))
        package = payload["results"][0]["packages"][0]
        package["vulnerabilities"][0]["id"] = "GHSA-alias"
        package["groups"] = [{"ids": ["CVE-2026-0001", "GHSA-alias"]}]

        # Act
        findings = OsvFindingNormalizer.normalize(payload, Ecosystem.TYPESCRIPT)

        # Assert
        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0].identifier, "CVE-2026-0001")
        self.assertEqual(findings[0].aliases, ("GHSA-alias",))
        self.assertEqual(findings[0].severity, 9.8)
        self.assertEqual(findings[0].fixed, "1.0.1")

    def test_cvss_vector_is_classified_at_the_high_threshold(self):
        # Arrange
        vector = "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:N"

        # Act
        score = CvssV3Score.parse(vector)

        # Assert
        self.assertEqual(score, 9.1)
        self.assertEqual(
            AuditFinding(Ecosystem.TYPESCRIPT, "GHSA", "package", "1.0", score, None).severity_band,
            SeverityBand.CRITICAL,
        )

    def test_cvss_v2_vector_is_scored_for_the_blocking_policy(self):
        # Arrange
        payload = json.loads((FIXTURES / "rust.json").read_text(encoding="utf-8"))
        advisory = payload["results"][0]["packages"][0]["vulnerabilities"][0]
        advisory["severity"] = [{"type": "CVSS_V2", "score": "AV:N/AC:L/Au:N/C:P/I:P/A:P"}]

        # Act
        findings = OsvFindingNormalizer.normalize(payload, Ecosystem.RUST)

        # Assert
        self.assertEqual(findings[0].severity, 7.5)
        self.assertTrue(AuditPolicy().evaluate(findings, [], TODAY).blocks)

    def test_report_contains_tools_date_counts_and_release_notes(self):
        # Arrange
        finding = AuditFinding(
            Ecosystem.TYPESCRIPT, "GHSA-NPM", "fixture-npm", "1.0", 7.5, "1.0.1"
        )
        report = AuditReport(
            ecosystems=[Ecosystem.TYPESCRIPT],
            findings=[finding],
            exceptions=[],
            verdict=AuditPolicy().evaluate([finding], [], TODAY),
            osv_version="OSV-Scanner v2.6.0",
            generated_on=TODAY,
            repository_root=ROOT,
        )

        # Act
        payload = report.to_json()
        notes = report.append_release_notes("Release notes")
        restored = AuditReport.from_json(payload, TODAY)

        # Assert
        self.assertEqual(payload["generated_on"], "2026-10-04")
        self.assertEqual(
            payload["ecosystems"]["typescript"]["lockfiles"],
            ["apps/console/web/bun.lock", "sdk/typescript/bun.lock"],
        )
        self.assertEqual(payload["ecosystems"]["typescript"]["counts"]["high"], 1)
        self.assertEqual(payload["tools"]["osv-scanner"], "OSV-Scanner v2.6.0")
        self.assertEqual(set(payload["tools"]), {"osv-scanner"})
        self.assertIn("Dependency security audit", notes)
        self.assertIn("| typescript |", notes)
        self.assertIn("| typescript | audited | 0 | 1 |", restored.append_release_notes("Release notes"))

    def test_release_notes_replace_the_previous_audit_section(self):
        # Arrange
        report = AuditReport(
            ecosystems=[Ecosystem.RUST],
            findings=[],
            exceptions=[],
            verdict=AuditPolicy().evaluate([], [], TODAY),
            osv_version="OSV-Scanner v2.6.0",
            generated_on=TODAY,
            repository_root=ROOT,
        )
        prior = report.append_release_notes("Release notes")

        # Act
        updated = report.append_release_notes(prior)

        # Assert
        self.assertEqual(updated.count("Dependency security audit"), 1)
        self.assertTrue(updated.startswith("Release notes\n"))

    def test_high_advisory_fixture_blocks_for_every_ecosystem(self):
        # Arrange
        policy = AuditPolicy()
        outcomes = {}
        for ecosystem in Ecosystem:
            payload = json.loads((FIXTURES / "{}.json".format(ecosystem.value)).read_text(encoding="utf-8"))
            findings = OsvFindingNormalizer.normalize(payload, ecosystem)
            outcomes[ecosystem] = policy.evaluate(findings, [], TODAY).blocks

        # Act
        blocked_ecosystems = {item.value for item, blocked in outcomes.items() if blocked}

        # Assert
        self.assertEqual(blocked_ecosystems, {item.value for item in Ecosystem})

    def test_blocking_fixture_makes_the_audit_cli_return_failure(self):
        # Arrange
        findings = []
        for ecosystem in Ecosystem:
            payload = json.loads((FIXTURES / "{}.json".format(ecosystem.value)).read_text(encoding="utf-8"))
            findings.extend(OsvFindingNormalizer.normalize(payload, ecosystem))
        verdict = AuditPolicy().evaluate(findings, [], TODAY)
        report = AuditReport(
            ecosystems=list(Ecosystem),
            findings=findings,
            exceptions=[],
            verdict=verdict,
            osv_version="OSV-Scanner v2.6.0",
            generated_on=TODAY,
            repository_root=ROOT,
        )
        with tempfile.TemporaryDirectory() as temporary_directory:
            output = Path(temporary_directory) / "audit-report.json"
            with patch.object(AuditRunner, "run", return_value=report):
                with redirect_stdout(io.StringIO()):
                    # Act
                    exit_code = AuditCli().run(["--output", str(output)])
            stored_report = json.loads(output.read_text(encoding="utf-8"))

        # Assert
        self.assertEqual(exit_code, 1)
        self.assertTrue(stored_report["verdict"]["blocking"])

    def test_missing_typescript_lockfile_is_reported_without_running_a_scan(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary_directory:
            repository_root = Path(temporary_directory)
            exception_path = repository_root / "security/audit-exceptions.toml"
            exception_path.parent.mkdir(parents=True)
            exception_path.write_text("", encoding="utf-8")
            with patch.object(OsvScannerAudit, "version", return_value="OSV-Scanner v2.6.0"):
                with patch.object(OsvScannerAudit, "run") as scan:
                    # Act
                    report = AuditRunner(repository_root, TODAY).run([Ecosystem.TYPESCRIPT])
            npm_report = report.to_json()["ecosystems"]["typescript"]

            # Assert
            self.assertEqual(npm_report["status"], "lockfile_missing")
            scan.assert_not_called()

    def test_lockfile_inventory_includes_multiple_lockfiles_and_dispositions(self):
        report = AuditReport(
            ecosystems=[Ecosystem.RUST],
            findings=[],
            exceptions=[],
            verdict=AuditPolicy().evaluate([], [], TODAY),
            osv_version="OSV-Scanner v2.6.0",
            generated_on=TODAY,
            repository_root=ROOT,
        )

        rust = report.to_json()["ecosystems"]["rust"]
        inventory = {item["path"]: item["disposition"] for item in rust["lockfile_inventory"]}

        self.assertEqual(inventory["Cargo.lock"], "blocking")
        self.assertEqual(inventory["fuzz/Cargo.lock"], "report-only")
        self.assertEqual(
            inventory["connectors/messaging/provider/vendor/rdkafka/Cargo.lock"], "excluded"
        )

    def test_release_workflow_attaches_audit_report_and_updates_notes(self):
        # Arrange
        workflow = (ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")

        # Act
        has_report_in_signed_inventory = (
            "target/security/audit-report.json target/release-artifacts/audit-report.json" in workflow
        )
        has_signed_inventory_upload = (
            'gh release upload "$RELEASE_TAG" "${upload_assets[@]}" --repo "$GITHUB_REPOSITORY"' in workflow
            and "Upload signed inventory without replacing existing release assets" in workflow
            and "Existing release asset differs from the validated candidate" in workflow
        )
        has_notes_update = "gh release edit \"$RELEASE_TAG\" --notes-file" in workflow

        # Assert
        self.assertTrue(has_report_in_signed_inventory)
        self.assertTrue(has_signed_inventory_upload)
        self.assertTrue(has_notes_update)

    def test_security_workflow_runs_on_relevant_pulls_and_tracks_dependency_sources(self):
        # Arrange
        workflow = (ROOT / ".github/workflows/security.yml").read_text(encoding="utf-8")

        # Act
        tracked_sources = '"sdk/typescript/bun.lock"' in workflow and '"Cargo.lock"' in workflow

        # Assert
        self.assertIn("pull_request:", workflow)
        self.assertIn("workflow_dispatch:", workflow)
        self.assertNotIn("schedule:", workflow)
        self.assertTrue(tracked_sources)

    def test_tool_versions_are_pinned_and_recorded_in_the_inventory(self):
        # Arrange
        workflow = (ROOT / ".github/workflows/security.yml").read_text(encoding="utf-8")
        requirements = (ROOT / "scripts/internal/env-requirements.json").read_text(encoding="utf-8")

        # Act
        tools_are_pinned = "osv-scanner@v2.6.0" in workflow
        tools_are_documented = "OSV-Scanner 2.6.0" in requirements

        # Assert
        self.assertTrue(tools_are_pinned)
        self.assertTrue(tools_are_documented)


if __name__ == "__main__":
    unittest.main()
