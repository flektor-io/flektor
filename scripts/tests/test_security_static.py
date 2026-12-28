import json
import tempfile
import unittest
from datetime import date
from pathlib import Path

from check_action_pins import inspect_action_files
from security_static import StaticExceptionStore, StaticSecurityRunner, parse_pre_push_ranges


class SecurityStaticTests(unittest.TestCase):
    def test_pin_guard_rejects_mutable_refs_and_accepts_local_and_full_sha_refs(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            workflows = root / ".github/workflows"
            workflows.mkdir(parents=True)
            (workflows / "check.yml").write_text(
                "jobs:\n  check:\n    steps:\n"
                "      - uses: example/action@v1\n"
                "      - uses: org/pinned@0123456789abcdef0123456789abcdef01234567 # v1\n"
                "      - uses: ./.github/actions/local\n",
                encoding="utf-8",
            )

            findings = inspect_action_files(root)

        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0]["path"], ".github/workflows/check.yml")
        self.assertEqual(findings[0]["rule"], "third-party-action-full-sha")

    def test_secret_exception_requires_exact_rule_path_and_expiry(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "exceptions.toml"
            path.write_text(
                'version = 1\n[[exceptions]]\ntool = "gitleaks"\nrule = "private-key"\n'
                'path = "connectors/http/provider/tests/fixtures/test.pem"\n'
                'reason = "self-signed test material"\nowner = "Security maintainer"\n'
                'expires = "2027-02-01"\n',
                encoding="utf-8",
            )

            exceptions = StaticExceptionStore(date(2026, 12, 5)).load(path)

        self.assertEqual(exceptions[0].path, "connectors/http/provider/tests/fixtures/test.pem")
        self.assertEqual(exceptions[0].rule, "private-key")

    def test_gitleaks_normalizer_discards_secret_values(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "src/secret.rs"
            source.parent.mkdir()
            source.write_text("placeholder", encoding="utf-8")
            raw_report = root / "gitleaks.json"
            raw_report.write_text(
                json.dumps(
                    [
                        {
                            "File": str(source),
                            "RuleID": "generic-api-key",
                            "StartLine": 7,
                            "Secret": "fake-sensitive-value",
                            "Match": "token=fake-sensitive-value",
                        }
                    ]
                ),
                encoding="utf-8",
            )

            findings = StaticSecurityRunner(root)._read_gitleaks(raw_report, root)

        serialized = json.dumps(findings)
        self.assertNotIn("fake-sensitive-value", serialized)
        self.assertEqual(findings[0]["path"], "src/secret.rs")

    def test_report_only_records_new_secrets_without_blocking(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            security = root / "security"
            security.mkdir()
            (security / "static-baseline.json").write_text(
                '{"schemaVersion": 1, "findings": []}\n', encoding="utf-8"
            )
            runner = StaticSecurityRunner(root, date(2026, 12, 5), report_only=True)
            finding = runner._finding("gitleaks", "fake-key", "src/example.rs", 4)

            runner._apply_baseline_and_exceptions([finding], ())

        self.assertFalse(runner.failures)
        self.assertEqual(runner.findings, [finding])

    def test_baseline_rejects_fields_that_could_contain_secret_values(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            security = root / "security"
            security.mkdir()
            (security / "static-baseline.json").write_text(
                '{"schemaVersion": 1, "findings": [{"secret": "value"}]}\n', encoding="utf-8"
            )
            runner = StaticSecurityRunner(root)

            with self.assertRaisesRegex(ValueError, "metadata only"):
                runner._apply_baseline_and_exceptions([], ())

    def test_zizmor_v1_parser_keeps_only_primary_location_metadata(self):
        report = [
            {
                "ident": "template-injection",
                "determinations": {"confidence": "High", "severity": "High", "persona": "Regular"},
                "locations": [
                    {
                        "symbolic": {
                            "kind": "Hidden",
                            "key": {"Local": {"verbatim_path": "./.github/workflows/build.yml"}},
                        },
                        "concrete": {"location": {"start_point": {"row": 6, "column": 8}}},
                        "feature": "non-primary detail that must not enter the report",
                    },
                    {
                        "symbolic": {
                            "kind": "Primary",
                            "key": {"Local": {"verbatim_path": "./.github/workflows/build.yml"}},
                        },
                        "concrete": {"location": {"start_point": {"row": 10, "column": 24}}},
                        "feature": "sensitive workflow snippet",
                    },
                ],
            }
        ]

        findings = StaticSecurityRunner()._parse_zizmor(json.dumps(report))

        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0]["rule"], "template-injection")
        self.assertEqual(findings[0]["path"], ".github/workflows/build.yml")
        self.assertEqual(findings[0]["line"], 11)
        self.assertEqual(findings[0]["severity_rank"], 3)
        self.assertNotIn("sensitive workflow snippet", json.dumps(findings))

    def test_zizmor_parser_rejects_unrecognized_json_shape(self):
        with self.assertRaisesRegex(ValueError, "findings array"):
            StaticSecurityRunner()._parse_zizmor('{"findings": []}')

    def test_tracked_dockerfile_inventory_includes_maintained_files_and_excludes_vendor(self):
        # Arrange
        root = Path(__file__).resolve().parents[2]
        runner = StaticSecurityRunner(root)

        # Act
        dockerfiles = runner._tracked_dockerfiles()

        # Assert
        self.assertIn("Dockerfile.conformance", dockerfiles)
        self.assertIn(".devcontainer/Dockerfile", dockerfiles)
        self.assertIn("apps/benchmarks/Dockerfile.perf10", dockerfiles)
        self.assertIn("examples/deployment/typescript-service/Dockerfile", dockerfiles)
        self.assertFalse(any("vendor/rdkafka" in path for path in dockerfiles))
        self.assertFalse(any(path.endswith(".dockerignore") for path in dockerfiles))

    def test_local_image_inventory_accepts_flektor_conformance_and_benchmark_tags(self):
        self.assertEqual(StaticSecurityRunner._image_category("flektor-conformance:local"), "conformance")
        self.assertEqual(StaticSecurityRunner._image_category("flektor-perf10:arm64-local"), "benchmark")
        self.assertEqual(StaticSecurityRunner._image_category("flektor-sdk05-perf08:latest"), "benchmark")
        self.assertIsNone(StaticSecurityRunner._image_category("debian:bookworm-slim"))

    def test_trivy_normalizer_discards_source_snippets_and_secret_values(self):
        with tempfile.TemporaryDirectory() as temporary:
            report = Path(temporary) / "trivy.json"
            report.write_text(
                json.dumps(
                    {
                        "Results": [
                            {
                                "Target": "sensitive-target-name",
                                "Vulnerabilities": [
                                    {
                                        "VulnerabilityID": "CVE-2026-1234",
                                        "PkgName": "openssl",
                                        "Severity": "HIGH",
                                        "Title": "fake-sensitive-value",
                                    }
                                ],
                                "Misconfigurations": [
                                    {
                                        "ID": "DS002",
                                        "Severity": "MEDIUM",
                                        "Message": "password=fake-sensitive-value",
                                        "CauseMetadata": {"StartLine": 8},
                                    }
                                ],
                                "Secrets": [
                                    {
                                        "RuleID": "private-key",
                                        "Severity": "CRITICAL",
                                        "StartLine": 13,
                                        "Match": "private_key=fake-sensitive-value",
                                    }
                                ],
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )

            findings = StaticSecurityRunner(Path(temporary))._read_trivy(
                report,
                "images/flektor-conformance:local",
            )

        serialized = json.dumps(findings)
        self.assertEqual(
            [finding["rule"] for finding in findings],
            ["CVE-2026-1234:openssl", "DS002", "private-key"],
        )
        self.assertTrue(all(finding["path"] == "images/flektor-conformance:local" for finding in findings))
        self.assertTrue(all("severity" in finding for finding in findings))
        self.assertNotIn("fake-sensitive-value", serialized)
        self.assertNotIn("sensitive-target-name", serialized)

    def test_trivy_database_error_is_unavailable_not_a_pass(self):
        self.assertTrue(
            StaticSecurityRunner._trivy_database_unavailable(
                "failed to download vulnerability DB: network unavailable"
            )
        )
        self.assertFalse(StaticSecurityRunner._trivy_database_unavailable("Docker image scan failed"))

    def test_pre_push_parser_limits_history_to_pushed_commit_ranges(self):
        ranges = parse_pre_push_ranges(
            [
                "refs/heads/topic 1111111111111111111111111111111111111111 "
                "refs/heads/topic 0000000000000000000000000000000000000000",
                "refs/heads/deleted 0000000000000000000000000000000000000000 "
                "refs/heads/deleted 2222222222222222222222222222222222222222",
            ]
        )

        self.assertEqual(
            ranges,
            (("0000000000000000000000000000000000000000", "1111111111111111111111111111111111111111"),),
        )

    def test_reports_are_written_when_configuration_is_missing(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "security").mkdir()
            runner = StaticSecurityRunner(root, date(2026, 12, 5))

            result = runner.run()
            report = json.loads((root / "target/security/security-static.json").read_text(encoding="utf-8"))

        self.assertEqual(result, 1)
        self.assertEqual(report["status"], "failed")
        self.assertTrue(report["failures"])


if __name__ == "__main__":
    unittest.main()
