from __future__ import annotations

import argparse
import json
import re
import sys
import tomllib
from pathlib import Path
from typing import Any

from check_published_packages import PUBLIC_PACKAGES
from release_version_schema import ReleaseManifest, ReleaseVersionError, VersionMapping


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
        self.inventory: dict[str, Any] = {}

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
        required = {"sdkPackages", "runtimeTargets", "cli", "connectors", "consumers", "variantCounts"}
        if set(plan) != required:
            self.errors.append(
                "The marked first-release scope must contain exactly: "
                + ", ".join(sorted(required))
            )
            return None
        for key, values in plan.items():
            if key == "variantCounts":
                if not isinstance(values, dict) or not all(
                    type(count) is int and count > 0 for count in values.values()
                ):
                    self.errors.append("variantCounts must map targets to positive counts")
                continue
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
        self._compare("connectors", plan, published, "publication catalog")
        self._compare("consumers", plan, ["bun", "node"], "TypeScript runtimes")
        targets = plan["runtimeTargets"]
        if sorted(item["triple"] for item in catalog["targets"]) != targets:
            self.errors.append("plugin targets differ from native release targets")
        host = self._read_json("sdk/metadata/inventory/native-host-support.json")
        registry = self._read_json("scripts/internal/release-manifests.json")
        if host is None or registry is None:
            return
        selected = [item for item in host["targets"] if item.get("release", True)]
        rows = registry["manifests"]
        npm = sorted(row["product"] for row in rows if row.get("firstRelease") and row["ecosystem"] == "npm")
        if npm != sorted(["@flektor-io/sdk", *(item["npmPackage"] for item in selected)]):
            self.errors.append("runtime packages differ from the npm release allowlist")
        cargo = sorted(row["product"] for row in rows if row.get("firstRelease") and row["ecosystem"] == "cargo")
        if cargo and cargo != sorted(PUBLIC_PACKAGES):
            self.errors.append("Cargo publication requires the complete reviewed owner set")
        counts = dict.fromkeys(targets, 0)
        variants = []
        for package in catalog["packages"]:
            used = set()
            for variant in package["variants"]:
                for target in variant["targets"]:
                    if target in used or target not in counts:
                        self.errors.append(f"unexpected or duplicate {package['packageId']} target {target}")
                        continue
                    used.add(target)
                    counts[target] += 1
                    variants.append([package["packageId"], package["version"], target])
            if not used:
                self.errors.append(f"no variants for {package['packageId']}")
        if counts != plan["variantCounts"]:
            self.errors.append(f"connector variant counts differ from the reviewed scope: {counts}")
        self.inventory = {
            "version": host["sdkVersion"],
            "npm": npm,
            "cargo": cargo,
            "cli": plan["cli"],
            "cliTargets": targets,
            "hostTargets": targets,
            "profiles": host["profiles"],
            "artifactProfile": host["artifact"]["profile"],
            "consumerChecks": [[runtime, target] for runtime in plan["consumers"] for target in targets],
            "connectorVariants": sorted(variants),
            "connectorSboms": len(variants),
            "productCount": len(npm) + len(cargo) + 2 * len(targets) + 2 * len(variants),
        }
        if host["sdkVersion"] != "0.1.0":
            self.errors.append("the first release must use SDK version 0.1.0")
        workflow_path = self.root / ".github/workflows/release.yml"
        try:
            workflow = workflow_path.read_text(encoding="utf-8")
        except OSError as error:
            self.errors.append(f"Cannot read .github/workflows/release.yml: {error}")
            return
        if "flektorctl" not in workflow:
            self.notes.append("release workflow currently has no flektorctl build or upload job")


def expected_archives(inventory: dict[str, Any]) -> dict[str, set[str]]:
    version = inventory["version"]
    profile = inventory["artifactProfile"]
    providers = {f"{name}-{release}-{target}.tar.zst"
                 for name, release, target in inventory["connectorVariants"]}
    return {
        "typescript": {f"{name.removeprefix('@').replace('/', '-')}-{version}.tgz"
                       for name in inventory["npm"]},
        "cli": {f"flektorctl-{version}-{target}.{'zip' if target.endswith('-msvc') else 'tar.gz'}"
                for target in inventory["cliTargets"]},
        "native": {f"flektor-native-host-{target}-{profile}.zip" for target in inventory["hostTargets"]},
        "plugins": providers,
        "plugin-sboms": {f"{archive}.cdx.json" for archive in providers},
    }


def availability_inventory(
    inventory: dict[str, Any], host: dict[str, Any], cargo: list[str]
) -> dict[str, Any]:
    """Describe declared scope without inferring availability from source or filenames."""
    records: list[dict[str, Any]] = []

    def add(kind: str, name: str, version: str, target: str | None, scope: str) -> None:
        records.append({
            "kind": kind,
            "name": name,
            "version": version,
            "target": target,
            "scope": scope,
            "availability": "unknown",
            "digest": None,
            "evidence": None,
        })

    version = inventory["version"]
    targets = {row["npmPackage"]: row["triple"] for row in host["targets"]
               if row.get("release", True)}
    for name in inventory["npm"]:
        add("npm", name, version, targets.get(name), "planned")
    for row in cargo:
        name, _manifest, package_version = row.split("\t")
        add("cargo", name, package_version, None,
            "planned" if name in inventory["cargo"] else "deferred")
    for target in inventory["cliTargets"]:
        add("cli", inventory["cli"][0], version, target, "planned")
    for target in inventory["hostTargets"]:
        add("native-host", "flektor-native-host", version, target, "planned")
    for name, package_version, target in inventory["connectorVariants"]:
        add("connector", name, package_version, target, "planned")
        add("connector-sbom", name, package_version, target, "planned")
    for row in host["targets"]:
        if row.get("release", True) is False:
            add("native-host", "flektor-native-host", version, row["triple"], "excluded")
    records.sort(key=lambda row: (row["kind"], row["name"], row["target"] or ""))
    return {"schemaVersion": 1, "candidate": version, "artifacts": records}


def check_archives(inventory: dict[str, Any], root: Path, *, flat: bool) -> list[str]:
    """Compare exact public filenames before signing. Metadata is verified separately."""
    errors = []
    expected = expected_archives(inventory)
    if flat:
        expected = {".": set().union(*expected.values())}
    for folder, names in expected.items():
        directory = root / folder
        if not directory.is_dir():
            errors.append(f"missing staging directory: {directory}")
            continue
        actual = set()
        for path in directory.iterdir():
            if not path.name.endswith((".tgz", ".zip", ".tar.gz", ".tar.zst", ".cdx.json", ".crate")):
                continue
            if path.is_symlink() or not path.is_file() or not path.stat().st_size:
                errors.append(f"invalid release file: {path.name}")
            actual.add(path.name)
        for name in sorted(names - actual):
            errors.append(f"missing {folder} artifact: {name}")
        for name in sorted(actual - names):
            errors.append(f"unexpected {folder} artifact: {name}")
    return errors


def runtime_manifests(root: Path) -> list[str]:
    """Only selected platform packages may be staged or sent to npm."""
    support = json.loads((root / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8"))
    names = [target["npmPackage"] for target in support["targets"] if target.get("release", True)]
    if not names or len(names) != len(set(names)):
        raise ReleaseVersionError("missing or duplicate runtime packages")
    paths = []
    for name in sorted(names):
        if not re.fullmatch(r"@flektor-io/runtime-[a-z0-9-]+", name):
            raise ReleaseVersionError("unexpected runtime package name")
        path = f"sdk/typescript/packages/{name.split('/')[1]}/package.json"
        manifest = json.loads((root / path).read_text(encoding="utf-8"))
        if manifest["name"] != name or manifest["version"] != support["sdkVersion"] or manifest.get("private"):
            raise ReleaseVersionError(f"runtime package identity mismatch: {path}")
        paths.append(path)
    return paths


def cargo_rows(root: Path, public_tag: str | None = None) -> list[str]:
    """Stage owner archives internally. Read back only authorized public versions."""
    if public_tag is not None:
        if not public_tag.startswith("v"):
            raise ReleaseVersionError("expected a v-prefixed tag")
        VersionMapping.parts(public_tag[1:])
    registry = json.loads((root / "scripts/internal/release-manifests.json").read_text(encoding="utf-8"))
    rows = []
    for name, relative in PUBLIC_PACKAGES.items():
        owners = [entry for entry in registry["manifests"]
                  if entry.get("artifact") == name and entry.get("ecosystem") == "cargo"
                  and entry.get("publishedPath") == relative]
        if len(owners) != 1:
            raise ReleaseVersionError(f"expected exactly one release owner for {name}")
        if public_tag == "v0.1.0" and owners[0].get("firstRelease") is not True:
            continue
        version = ReleaseManifest.package_version(root, relative, name)
        rows.append(f"{name}\t{relative}\t{version}")
    if rows and len(rows) != len(PUBLIC_PACKAGES):
        raise ReleaseVersionError("partial Cargo release scope")
    return rows


def main() -> int:
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--json", action="store_true")
    mode.add_argument("--availability-json", action="store_true", help="show declared scope and unverified availability")
    mode.add_argument("--stage-cargo", action="store_true")
    mode.add_argument("--runtime-manifests", action="store_true")
    mode.add_argument("--published-cargo", metavar="TAG")
    mode.add_argument("--staged", type=Path, help="verify structured candidate archives")
    mode.add_argument("--flat", type=Path, help="verify manual release archives")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    if args.runtime_manifests:
        print("\n".join(runtime_manifests(root)))
        return 0
    if args.stage_cargo or args.published_cargo is not None:
        for row in cargo_rows(root, args.published_cargo):
            print(row)
        return 0
    checker = ReleaseScopeChecker(root)
    errors = checker.check()
    if not errors and (args.staged or args.flat):
        errors.extend(check_archives(checker.inventory, args.staged or args.flat, flat=bool(args.flat)))
    if errors:
        for error in errors:
            print(f"ERROR: {error}", file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(checker.inventory, indent=2, sort_keys=True))
        return 0
    if args.availability_json:
        host = checker._read_json("sdk/metadata/inventory/native-host-support.json")
        if host is None:
            for error in checker.errors:
                print(f"ERROR: {error}", file=sys.stderr)
            return 1
        print(json.dumps(availability_inventory(checker.inventory, host, cargo_rows(root)),
                         indent=2, sort_keys=True))
        return 0
    print("PASS: documented first-release scope matches release manifests")
    print("PASS: user guides do not announce deferred capabilities")
    for note in checker.notes:
        print(f"PENDING: {note}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
