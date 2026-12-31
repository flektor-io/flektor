from __future__ import annotations

import argparse
import hashlib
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
        runtimes = [item["npmPackage"] for item in selected]
        cli_packages = [name.replace("/runtime-", "/cli-") for name in runtimes]
        if npm != sorted(["@flektor-io/sdk", *runtimes, "@flektor-io/cli", *cli_packages]):
            self.errors.append("npm packages differ from the npm release allowlist")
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
    targets.update({name.replace("/runtime-", "/cli-"): triple for name, triple in list(targets.items())})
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


RECEIPT_STATES = ("built", "validated", "published", "withdrawn")
RECEIPT_DIRECTORY = "docs/releasing/receipts"
RECEIPT_FIELDS = {"kind", "name", "target", "version", "state", "digest", "evidence"}


def load_receipts(directory: Path) -> list[dict[str, Any]]:
    """Read the release receipts in file-name order. A missing directory has none."""
    receipts = []
    for path in sorted(directory.glob("*.json")):
        receipt = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(receipt, dict) or set(receipt) != {
            "schemaVersion", "candidate", "revision", "artifacts"
        } or receipt["schemaVersion"] != 1 or not isinstance(receipt["artifacts"], list):
            raise ReleaseVersionError(f"invalid release receipt: {path.name}")
        receipts.append(receipt)
    return receipts


def apply_receipts(report: dict[str, Any], receipts: list[dict[str, Any]]) -> list[str]:
    """Add the observed state of each artifact to the report and return the contradictions."""
    errors = []
    rows = {(row["kind"], row["name"], row["target"]): row for row in report["artifacts"]}
    for receipt in receipts:
        if receipt["candidate"] != report["candidate"]:
            errors.append(f"receipt names candidate {receipt['candidate']}, not {report['candidate']}")
            continue
        if not re.fullmatch(r"[0-9a-f]{40}", str(receipt["revision"])):
            errors.append("receipt revision must be a full commit SHA")
            continue
        for claim in receipt["artifacts"]:
            if not isinstance(claim, dict) or not RECEIPT_FIELDS <= set(claim) <= RECEIPT_FIELDS | {"consumerCheck"}:
                errors.append("receipt artifact has missing or unknown fields")
                continue
            label = f"{claim['kind']} {claim['name']} {claim['target'] or 'any target'}"
            row = rows.get((claim["kind"], claim["name"], claim["target"]))
            state = claim["state"]
            if row is None or row["scope"] == "excluded":
                errors.append(f"{label}: not in the release scope")
            elif state not in RECEIPT_STATES:
                errors.append(f"{label}: unknown state")
            elif claim["version"] != row["version"]:
                errors.append(f"{label}: receipt version {claim['version']} differs from {row['version']}")
            elif not re.fullmatch(r"sha256:[0-9a-f]{64}", str(claim["digest"])):
                errors.append(f"{label}: digest must be a SHA-256 digest")
            elif not isinstance(claim["evidence"], str) or not claim["evidence"].strip():
                errors.append(f"{label}: evidence reference is missing")
            elif row["scope"] == "deferred" and state in {"published", "withdrawn"}:
                errors.append(f"{label}: publication is deferred")
            elif state == "published" and claim["kind"] != "connector-sbom" and not claim.get("consumerCheck"):
                errors.append(f"{label}: publication needs a clean consumer check")
            elif row["digest"] not in {None, claim["digest"]}:
                errors.append(f"{label}: receipts name different digests")
            elif row["availability"] == "unknown" or (
                RECEIPT_STATES.index(state) > RECEIPT_STATES.index(row["availability"])
            ):
                row.update(availability=state, digest=claim["digest"], evidence=claim["evidence"])
    npm = [row for row in report["artifacts"] if row["kind"] == "npm"]
    if any(row["target"] is None and row["availability"] == "published" for row in npm):
        errors.extend(
            f"npm {row['name']}: the SDK is published without this runtime package"
            for row in npm if row["availability"] != "published"
        )
    return errors


def archive_name(row: dict[str, Any], profile: str) -> str | None:
    """Return the public file name of an artifact. Cargo archives are not public files."""
    name, version, target = row["name"], row["version"], row["target"]
    provider = f"{name}-{version}-{target}.tar.zst"
    return {
        "npm": f"{name.removeprefix('@').replace('/', '-')}-{version}.tgz",
        "cli": f"{name}-{version}-{target}.{'zip' if (target or '').endswith('-msvc') else 'tar.gz'}",
        "native-host": f"{name}-{target}-{profile}.zip",
        "connector": provider,
        "connector-sbom": f"{provider}.cdx.json",
    }.get(row["kind"])


def check_receipt_digests(report: dict[str, Any], profile: str, directory: Path) -> list[str]:
    """Compare the digests that receipts claim with the archives of the candidate."""
    errors = []
    for row in report["artifacts"]:
        name = archive_name(row, profile)
        if row["digest"] is None or name is None:
            continue
        path = directory / name
        if not path.is_file():
            errors.append(f"missing archive for a receipt: {name}")
        elif f"sha256:{hashlib.sha256(path.read_bytes()).hexdigest()}" != row["digest"]:
            errors.append(f"receipt digest differs from the archive: {name}")
    return errors


def release_availability(root: Path, receipts: Path | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
    """Return the checked scope and its availability report, or fail on a contradiction."""
    checker = ReleaseScopeChecker(root)
    checker.check()
    host = checker._read_json("sdk/metadata/inventory/native-host-support.json")
    if checker.errors or host is None:
        raise ReleaseVersionError("; ".join(checker.errors))
    report = availability_inventory(checker.inventory, host, cargo_rows(root))
    recorded = load_receipts(receipts or root / RECEIPT_DIRECTORY)
    current = VersionMapping.parts(report["candidate"])[:3]
    earlier = [item for item in recorded if VersionMapping.parts(item["candidate"])[:3] < current]
    errors = apply_receipts(report, [item for item in recorded if item not in earlier])
    if errors:
        raise ReleaseVersionError("; ".join(errors))
    report["earlierReleases"] = sorted({item["candidate"] for item in earlier}, key=lambda version: VersionMapping.parts(version)[:3])
    return checker.inventory, report


def render_availability(report: dict[str, Any]) -> str:
    """Render one row per product and one column per target."""
    targets = sorted({row["target"] for row in report["artifacts"] if row["target"]})
    products: dict[tuple[str, str, str], dict[str | None, str]] = {}
    for row in report["artifacts"]:
        if row["kind"] == "connector-sbom":
            continue
        name = row["name"]
        if row["kind"] == "npm" and row["target"]:
            family = "runtime" if name.startswith("@flektor-io/runtime-") else "cli"
            name = f"@flektor-io/{family}-*"
        state = row["scope"] if row["availability"] == "unknown" else row["availability"]
        products.setdefault((row["kind"], name, row["version"]), {})[row["target"]] = state
    versions = ", ".join(f"`{version}`" for version in report.get("earlierReleases", []))
    earlier = [f"Earlier releases with receipts, not repeated below: {versions}.", ""] if versions else []
    lines = [
        "# Release availability",
        "",
        "This page is generated from the release manifests, the native Host inventory, the publication",
        "catalog, and the [publication receipts](../releasing/README.md#publication-receipts). Update those",
        "sources and run `./scripts/sync_generated.sh --write --only references`.",
        "",
        f"Release candidate: `{report['candidate']}`. A product keeps its own version. Whether two",
        "components work together depends on their",
        "[compatibility ranges](versioning-policy.md#compatibility-baselines), not on these versions.",
        "",
        *earlier,
        "`planned` means selected for the release without evidence that the artifact exists; `deferred` means",
        "selected for a later release; `excluded` means that the target is not supported. `built`,",
        "`validated`, `published`, and `withdrawn` come from a receipt. A dash means that no artifact is",
        "declared for the target.",
        "",
        "| Kind | Product | Version | Any target | " + " | ".join(f"`{target}`" for target in targets) + " |",
        "| --- | --- | --- | --- |" + " --- |" * len(targets),
    ]
    for (kind, name, version), states in sorted(products.items()):
        cells = [states.get(target, "—") for target in [None, *targets]]
        lines.append(f"| {kind} | `{name}` | {version} | " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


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


def cli_manifests(root: Path) -> list[str]:
    """Return the npm packages of flektorctl: every platform package before the launcher."""
    paths = []
    for runtime in runtime_manifests(root):
        directory = Path(runtime).parent.name.replace("runtime-", "cli-")
        paths.append(f"apps/cli/npm/{directory}/package.json")
    paths.append("apps/cli/npm/cli/package.json")
    version = json.loads((root / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8"))["sdkVersion"]
    for path in paths:
        manifest = json.loads((root / path).read_text(encoding="utf-8"))
        name = f"@flektor-io/{Path(path).parent.name}"
        if manifest["name"] != name or manifest["version"] != version or manifest.get("private"):
            raise ReleaseVersionError(f"CLI package identity mismatch: {path}")
    expected = {f"@flektor-io/{Path(path).parent.name}": version for path in paths[:-1]}
    launcher = json.loads((root / paths[-1]).read_text(encoding="utf-8"))
    if launcher.get("optionalDependencies") != expected:
        raise ReleaseVersionError("@flektor-io/cli must pin every platform package")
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
        version = ReleaseManifest.package_version(root, relative, name)
        rows.append(f"{name}\t{relative}\t{version}")
    return rows


def main() -> int:
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--json", action="store_true")
    mode.add_argument("--availability-json", action="store_true", help="show declared scope and unverified availability")
    mode.add_argument("--availability-markdown", action="store_true", help="render the availability page")
    mode.add_argument("--stage-cargo", action="store_true")
    mode.add_argument("--runtime-manifests", action="store_true")
    mode.add_argument("--published-cargo", metavar="TAG")
    mode.add_argument("--staged", type=Path, help="verify structured candidate archives")
    mode.add_argument("--flat", type=Path, help="verify manual release archives")
    parser.add_argument("--receipts", type=Path, help=f"receipt directory (default: {RECEIPT_DIRECTORY})")
    parser.add_argument("--artifacts", type=Path, help="check receipt digests against the archives in this directory")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    if args.availability_json or args.availability_markdown:
        try:
            inventory, report = release_availability(root, args.receipts)
            errors = check_receipt_digests(report, inventory["artifactProfile"], args.artifacts) if args.artifacts else []
        except ReleaseVersionError as error:
            errors = str(error).split("; ")
        if errors:
            for error in errors:
                print(f"ERROR: {error}", file=sys.stderr)
            return 1
        print(render_availability(report) if args.availability_markdown
              else json.dumps(report, indent=2, sort_keys=True))
        return 0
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
    print("PASS: documented first-release scope matches release manifests")
    print("PASS: user guides do not announce deferred capabilities")
    for note in checker.notes:
        print(f"PENDING: {note}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
