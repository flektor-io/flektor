import json
import re
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
STATUS_PATH = REPOSITORY_ROOT / "contracts/1.0.0/connector-status.json"
EXAMPLE_TEST_PATH = REPOSITORY_ROOT / "sdk/rust/tests/capability_examples.rs"
EXCLUDED_CAPABILITIES = {
    "flektor.python.run.v1": "covered by the Python provider registry and promotion suite",
}
EXPECTED_FORWARDING_CAPABILITIES = 15


class CapabilityContractCoverageTest(unittest.TestCase):
    def test_forwarding_capabilities_have_contract_fixtures_and_host_examples(self):
        # Arrange
        status = json.loads(STATUS_PATH.read_text(encoding="utf-8"))
        example_source = EXAMPLE_TEST_PATH.read_text(encoding="utf-8")
        missing = []
        covered = 0

        # Act
        for connector in status["connectors"]:
            if connector["status"] != "capability-forwarding":
                continue
            package_id = connector["packageId"]
            connector_id = package_id.removeprefix("flektor-")
            documentation_path = REPOSITORY_ROOT / connector["documentation"]
            documentation = documentation_path.read_text(encoding="utf-8")
            section_match = re.search(
                r"^### Host capability contract\s*$([\s\S]*?)(?=^## |\Z)",
                documentation,
                re.MULTILINE,
            )
            section = section_match.group(1) if section_match else ""
            for target in re.findall(r"\]\(([^)]+)\)", section):
                if target.startswith(("http:", "https:", "#")):
                    continue
                linked_path = (
                    documentation_path.parent / target.split("#", 1)[0]
                ).resolve()
                if not linked_path.is_file():
                    missing.append(f"{package_id}: broken link {target}")

            for capability in connector["requiredCapability"]:
                if capability in EXCLUDED_CAPABILITIES:
                    continue
                covered += 1
                fixture_name = (
                    capability.removeprefix("flektor.")
                    .removesuffix(".v1")
                    .replace(".", "-")
                    .replace("_", "-")
                )
                fixture_directory = (
                    REPOSITORY_ROOT
                    / "connectors"
                    / connector_id
                    / "tests"
                    / "fixtures"
                )
                request_fixture = (
                    f"../connectors/{connector_id}/tests/fixtures/"
                    f"capability-{fixture_name}.request.json"
                )
                response_fixture = (
                    f"../connectors/{connector_id}/tests/fixtures/"
                    f"capability-{fixture_name}.response.json"
                )
                capability_section_match = re.search(
                    rf"^#### `{re.escape(capability)}`\s*$([\s\S]*?)(?=^#### |^## |\Z)",
                    section,
                    re.MULTILINE,
                )
                capability_section = (
                    capability_section_match.group(1) if capability_section_match else ""
                )
                evidence = (
                    bool(section)
                    and "**Host obligations.**" in section
                    and all(
                        marker in capability_section
                        for marker in (
                            "**Request:**",
                            "**Response:**",
                            "**Limits:**",
                            "**Errors:**",
                            "**Fixtures:**",
                            "**Example Host:**",
                        )
                    )
                    and capability in section
                    and (
                        fixture_directory / f"capability-{fixture_name}.request.json"
                    ).is_file()
                    and (
                        fixture_directory / f"capability-{fixture_name}.response.json"
                    ).is_file()
                    and capability in example_source
                    and request_fixture in example_source
                    and response_fixture in example_source
                )
                if not evidence:
                    missing.append(f"{package_id}: {capability}")

        # Assert
        self.assertEqual(
            set(EXCLUDED_CAPABILITIES),
            {"flektor.python.run.v1"},
        )
        self.assertNotIn("flektor.messaging.ack.v1", EXCLUDED_CAPABILITIES)
        self.assertEqual(covered, EXPECTED_FORWARDING_CAPABILITIES)
        self.assertEqual(missing, [])


if __name__ == "__main__":
    unittest.main()
