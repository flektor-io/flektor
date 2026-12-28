"""Enforce the first-party connector growth policy during repository checks."""

import json
import re
import sys
from datetime import date
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
BASELINE_PATH = Path("scripts/internal/connector-inventory-baseline.json")
EXCEPTIONS_PATH = Path("scripts/internal/connector-growth-exceptions.json")
CATALOG_PATH = Path("contracts/1.0.0/first-party-connector-catalog.json")
STATUS_PATH = Path("contracts/1.0.0/connector-status.json")
AUTHORIZATION_REFERENCE = re.compile(
    r"https://github\.com/flektor-io/flektor/(?:issues|pull)/\d+\b", re.IGNORECASE
)
PACKAGE_ID = re.compile(r"flektor-[a-z0-9]+(?:-[a-z0-9]+)*\Z")


class ConnectorGrowthGate:
    def __init__(self, repository_root=REPOSITORY_ROOT):
        self.repository_root = Path(repository_root)

    def inventory(self):
        package_ids = set()
        connector_root = self.repository_root / "connectors"
        if connector_root.is_dir():
            for directory in connector_root.iterdir():
                if directory.is_dir():
                    package_id = directory.name
                    if not package_id.startswith("flektor-"):
                        package_id = f"flektor-{package_id}"
                    package_ids.add(package_id)

        catalog = self._read_json(CATALOG_PATH)
        if not isinstance(catalog, dict):
            raise ValueError("invalid-catalog")
        catalog_connectors = catalog.get("connectors", [])
        if not isinstance(catalog_connectors, list):
            raise ValueError("invalid-catalog-connectors")
        for connector in catalog_connectors:
            if not isinstance(connector, dict) or not isinstance(connector.get("packageId"), str):
                raise ValueError("invalid-catalog-package")
            package_ids.add(connector["packageId"])
        for field in ("laterCandidates", "unsupportedInThisPilot"):
            candidates = catalog.get(field, [])
            if not isinstance(candidates, list) or any(not isinstance(item, str) for item in candidates):
                raise ValueError("invalid-catalog-candidates")
            package_ids.update(candidates)
        return package_ids

    def baseline(self):
        document = self._read_json(BASELINE_PATH)
        package_ids = document.get("connectors")
        if not isinstance(package_ids, list) or any(
            not isinstance(package_id, str) or not PACKAGE_ID.fullmatch(package_id)
            for package_id in package_ids
        ):
            raise ValueError("invalid-baseline")
        if len(package_ids) != len(set(package_ids)):
            raise ValueError("duplicate-baseline-package")
        return set(package_ids)

    def forwarding(self):
        document = self._read_json(STATUS_PATH)
        if not isinstance(document, dict) or not isinstance(document.get("connectors"), list):
            raise ValueError("invalid-connector-status")
        if any(not isinstance(connector, dict) for connector in document["connectors"]):
            raise ValueError("invalid-connector-status-entry")
        return {
            connector["packageId"]
            for connector in document.get("connectors", [])
            if connector.get("status") == "capability-forwarding"
        }

    def check(self):
        try:
            inventory = self.inventory()
            baseline = self.baseline()
            forwarding = self.forwarding()
            exceptions, exception_errors = self._exceptions()
        except (AttributeError, OSError, json.JSONDecodeError, KeyError, TypeError, ValueError):
            return ["invalid-connector-growth-policy-input"]

        violations = list(exception_errors)
        new_package_ids = inventory - baseline
        if forwarding:
            blocked_package_ids = new_package_ids - set(exceptions)
            if blocked_package_ids:
                violations.append(
                    "new-connectors-blocked: "
                    f"{', '.join(sorted(blocked_package_ids))}; "
                    "capability-forwarding connectors remain: "
                    f"{', '.join(sorted(forwarding))}; record a complete approved exception "
                    f"in {EXCEPTIONS_PATH.as_posix()}"
                )
        elif inventory != baseline:
            added_package_ids = inventory - baseline
            removed_package_ids = baseline - inventory
            violations.append(
                "baseline-must-match-inventory: "
                f"add [{', '.join(sorted(added_package_ids))}], "
                f"remove [{', '.join(sorted(removed_package_ids))}] from "
                f"{BASELINE_PATH.as_posix()} in the same change"
            )
        return violations

    def run(self):
        violations = self.check()
        if violations:
            print("Connector growth policy: FAIL", file=sys.stderr)
            for violation in violations:
                print(f"- {violation}", file=sys.stderr)
            return 1
        print("Connector growth policy: PASS")
        return 0

    def _read_json(self, relative_path):
        return json.loads((self.repository_root / relative_path).read_text(encoding="utf-8"))

    def _exceptions(self):
        document = self._read_json(EXCEPTIONS_PATH)
        entries = document.get("exceptions")
        if not isinstance(entries, list):
            raise ValueError("invalid-exceptions")

        valid_exceptions = {}
        violations = []
        for index, entry in enumerate(entries):
            if not isinstance(entry, dict):
                violations.append(f"invalid-exception:{index}")
                continue

            connector_id = entry.get("connectorId")
            required_values = {
                "connectorId": connector_id,
                "reason": entry.get("reason"),
                "approvedBy": entry.get("approvedBy"),
                "date": entry.get("date"),
                "authorizationRef": entry.get("authorizationRef"),
            }
            missing_fields = [
                field for field, value in required_values.items()
                if not isinstance(value, str) or not value.strip()
            ]
            if missing_fields:
                violations.append(
                    f"incomplete-exception:{connector_id or index}: "
                    f"{', '.join(missing_fields)}"
                )
                continue
            if not PACKAGE_ID.fullmatch(connector_id):
                violations.append(f"invalid-exception-connector:{index}")
                continue
            try:
                if date.fromisoformat(required_values["date"]).isoformat() != required_values["date"]:
                    raise ValueError
            except ValueError:
                violations.append(f"invalid-exception-date:{connector_id}")
                continue
            if not AUTHORIZATION_REFERENCE.search(required_values["authorizationRef"]):
                violations.append(f"missing-exception-authorization-reference:{connector_id}")
                continue
            if connector_id in valid_exceptions:
                violations.append(f"duplicate-exception:{connector_id}")
                continue
            valid_exceptions[connector_id] = entry
        return valid_exceptions, violations


if __name__ == "__main__":
    raise SystemExit(ConnectorGrowthGate().run())
