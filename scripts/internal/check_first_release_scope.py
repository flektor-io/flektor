from __future__ import annotations

import json
import re
import sys
import tomllib
from pathlib import Path
from typing import Any


SCOPE_BEGIN = "<!-- BEGIN FIRST RELEASE SCOPE -->"
SCOPE_END = "<!-- END FIRST RELEASE SCOPE -->"
SCOPE_PATTERN = re.compile(
    re.escape(SCOPE_BEGIN) + r"\s*```json\s*(.*?)\s*```\s*" + re.escape(SCOPE_END),
    re.DOTALL,
)
DEFERRED_CLAIMS = (
    re.compile(r"\bflektor[-_]console\b", re.IGNORECASE),
    re.compile(r"\bflektor[-_]introspection\b", re.IGNORECASE),
    re.compile(r"\bMCP server\b", re.IGNORECASE),
    re.compile(r"\bWasm workflow runner\b", re.IGNORECASE),
)
NEGATED_CLAIM = re.compile(
    r"\b(?:not|never|no longer|isn't|aren't|won't|doesn't|unsupported|private|deferred|"
    r"excluded|not yet|no se|no está|no son|no será|no publica|no publicado|diferid[oa])\b",
    re.IGNORECASE,
)


class ReleaseScopeChecker:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.errors: list[str] = []
        self.notes: list[str] = []

    def check(self) -> list[str]:
        plan = self._load_plan()
        if plan is None:
            return self.errors

        sdk_products = self._sdk_products()
        self._compare("sdkPackages", plan, sdk_products, "published SDK packages")

        runtime_targets = self._runtime_targets()
        self._compare("runtimeTargets", plan, runtime_targets, "native runtime targets")

        cli_products = self._cli_products()
        self._compare("cli", plan, cli_products, "CLI products")

        connector_ids = self._connector_ids()
        self._compare("connectors", plan, connector_ids, "first-party connectors")
        self._check_guide_claims()
        self._report_materialization(plan)
        return self.errors

    def _read_json(self, relative_path: str) -> dict[str, Any] | None:
        path = self.root / relative_path
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            self.errors.append(f"Cannot read {relative_path}: {error}")
            return None
        if not isinstance(value, dict):
            self.errors.append(f"{relative_path} must contain a JSON object")
            return None
        return value

    def _load_plan(self) -> dict[str, Any] | None:
        path = self.root / "docs/releasing/README.md"
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as error:
            self.errors.append(f"Cannot read docs/releasing/README.md: {error}")
            return None
        matches = SCOPE_PATTERN.findall(text)
        if len(matches) != 1:
            self.errors.append(
                "docs/releasing/README.md must contain exactly one marked JSON first-release scope"
            )
            return None
        try:
            plan = json.loads(matches[0])
        except json.JSONDecodeError as error:
            self.errors.append(f"The marked first-release scope is invalid JSON: {error}")
            return None
        if not isinstance(plan, dict):
            self.errors.append("The marked first-release scope must be a JSON object")
            return None
        required = {"sdkPackages", "runtimeTargets", "cli", "connectors"}
        if set(plan) != required:
            self.errors.append(
                "The marked first-release scope must contain exactly: "
                + ", ".join(sorted(required))
            )
            return None
        for key, values in plan.items():
            if not isinstance(values, list) or not all(isinstance(value, str) for value in values):
                self.errors.append(f"The first-release scope field {key} must be a string list")
            elif len(values) != len(set(values)):
                self.errors.append(f"The first-release scope field {key} contains duplicates")
        return plan if not self.errors else None

    def _sdk_products(self) -> list[str]:
        manifests = self._read_json("scripts/internal/release-manifests.json")
        if manifests is None:
            return []
        return sorted(
            {
                manifest["product"]
                for manifest in manifests.get("manifests", [])
                if manifest.get("ecosystem") in {"cargo", "npm"}
                and manifest.get("firstRelease") is True
                and isinstance(manifest.get("product"), str)
                and isinstance(manifest.get("artifact"), str)
            }
        )

    def _runtime_targets(self) -> list[str]:
        host = self._read_json("sdk/metadata/inventory/native-host-support.json")
        if host is None:
            return []
        return sorted(
            item["triple"]
            for item in host.get("targets", [])
            if isinstance(item.get("triple"), str) and item.get("release", True)
        )

    def _cli_products(self) -> list[str]:
        path = self.root / "apps/cli/Cargo.toml"
        try:
            manifest = tomllib.loads(path.read_text(encoding="utf-8"))
        except (OSError, tomllib.TOMLDecodeError) as error:
            self.errors.append(f"Cannot read apps/cli/Cargo.toml: {error}")
            return []
        binaries = {
            item["name"]
            for item in manifest.get("bin", [])
            if isinstance(item, dict) and isinstance(item.get("name"), str)
        }
        return ["flektorctl"] if "flektorctl" in binaries else []

    def _connector_ids(self) -> list[str]:
        catalog = self._read_json("contracts/1.0.0/first-party-connector-catalog.json")
        if catalog is None:
            return []
        return sorted(
            item["packageId"]
            for item in catalog.get("connectors", [])
            if isinstance(item.get("packageId"), str)
        )

    def _compare(
        self, key: str, plan: dict[str, Any], expected: list[str], description: str
    ) -> None:
        actual = plan.get(key)
        if not isinstance(actual, list):
            return
        if actual != expected:
            missing = sorted(set(expected) - set(actual))
            extra = sorted(set(actual) - set(expected))
            detail = []
            if missing:
                detail.append(f"missing {', '.join(missing)}")
            if extra:
                detail.append(f"unexpected {', '.join(extra)}")
            self.errors.append(f"First-release {description} do not match source: {'; '.join(detail)}")

    def _check_guide_claims(self) -> None:
        paths = [self.root / "README.md"]
        paths.extend(sorted((self.root / "docs/guides").rglob("*.md")))
        paths.extend(sorted((self.root / "docs/getting-started").rglob("*.md")))
        for path in paths:
            try:
                lines = path.read_text(encoding="utf-8").splitlines()
            except OSError as error:
                self.errors.append(f"Cannot read user guide {path.relative_to(self.root)}: {error}")
                continue
            for line_number, line in enumerate(lines, start=1):
                if NEGATED_CLAIM.search(line):
                    continue
                if any(pattern.search(line) for pattern in DEFERRED_CLAIMS):
                    relative = path.relative_to(self.root)
                    self.errors.append(
                        f"Deferred capability announced in {relative}:{line_number}"
                    )

    def _report_materialization(self, plan: dict[str, Any]) -> None:
        catalog = self._read_json("plugins/manager/publication-catalog.json")
        if catalog is None:
            return
        published = sorted(
            item["packageId"] for item in catalog.get("packages", []) if isinstance(item.get("packageId"), str)
        )
        missing = sorted(set(plan["connectors"]) - set(published))
        if missing:
            self.notes.append(
                f"signed publication catalog currently contains {len(published)}/"
                f"{len(plan['connectors'])} planned connectors; missing {', '.join(missing)}"
            )
        workflow_path = self.root / ".github/workflows/release.yml"
        try:
            workflow = workflow_path.read_text(encoding="utf-8")
        except OSError as error:
            self.errors.append(f"Cannot read .github/workflows/release.yml: {error}")
            return
        if "flektorctl" not in workflow:
            self.notes.append("release workflow currently has no flektorctl build or upload job")


def main() -> int:
    root = Path(__file__).resolve().parents[2]
    checker = ReleaseScopeChecker(root)
    errors = checker.check()
    if errors:
        for error in errors:
            print(f"ERROR: {error}", file=sys.stderr)
        return 1
    print("PASS: documented first-release scope matches release manifests")
    print("PASS: user guides do not announce deferred capabilities")
    for note in checker.notes:
        print(f"PENDING: {note}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
