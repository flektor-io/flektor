#!/usr/bin/env python3
"""Inventory public `internal` modules and re-exports that bridge workspace owners."""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import sys
from dataclasses import dataclass
from pathlib import Path

from check_layers import RustSource


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_PATH = REPOSITORY_ROOT / "docs/architecture/hidden-bridges.md"
SOURCE_ROOTS = (
    "apps",
    "connectors",
    "engine",
    "extensions",
    "hosting",
    "infrastructure",
    "plugins",
    "sdk/rust",
    "transport",
)
PUBLIC_DECLARATION = re.compile(r"^\s*pub\s+(mod|use)\b(.*)$")
MODULE_NAME = re.compile(r"^\s*([A-Za-z_][A-Za-z0-9_]*)")


@dataclass(frozen=True)
class BridgePolicy:
    source_path: str
    owner: str
    route_patterns: tuple[str, ...]
    replacement: str
    retirement_condition: str
    status: str

    @property
    def key(self) -> str:
        return self.source_path


@dataclass(frozen=True)
class BridgeDeclaration:
    source_path: str
    line: int
    labels: tuple[str, ...]

    @property
    def key(self) -> str:
        return self.source_path


POLICY_ROWS = {
    "connectors/http/src/lib.rs": (
        "flektor-connector-http",
        (
            r"flektor_connector_http\s*::\s*internal",
            r"connector_http\s*::\s*internal",
            r"provider_http\s*::\s*connector\s*::\s*internal",
        ),
        "The connector contract modules and its co-located provider package.",
        "Retire only after provider consumers use the contract owner and compatibility checks pass.",
        "Retained; connector-specific hidden API.",
    ),
    "connectors/http/provider/src/provider/mod.rs": (
        "flektor-connector-http-provider",
        (r"http\s*::\s*provider\s*::\s*provider\s*::\s*internal",),
        "The provider's response normalization owner and its co-located benchmark package.",
        "Retire after the GraphQL size-check lane no longer needs the in-process normalization path.",
        "Retained; doc-hidden response-size measurement bridge.",
    ),
    "connectors/s3/src/lib.rs": (
        "flektor-connector-s3",
        (
            r"flektor_connector_s3\s*::\s*internal",
            r"connector_s3\s*::\s*internal",
            r"provider_aws_s3\s*::\s*connector\s*::\s*internal",
        ),
        "The connector contract modules and its co-located provider package.",
        "Retire only after provider consumers use the contract owner and compatibility checks pass.",
        "Retained; connector-specific hidden API.",
    ),
    "engine/runtime/src/adapters/mod.rs": (
        "flektor-runtime",
        (r"adapters\s*::\s*(?:plugin|audit|flow_control|engine_membership|remote|replay|secret_store|snapshot|service)",),
        "The documented adapter API for each capability.",
        "Retire after adapter implementation modules have no cross-package consumers.",
        "Retained; adapter implementation modules are hidden from users.",
    ),
    "engine/core/src/application/mod.rs": (
        "flektor-core",
        (r"application\s*::\s*domain_expressions",),
        "The `domain_expressions` owner module.",
        "Retire after consumers import validators from their owning domain and validation modules.",
        "Retained; cross-package expression validators are still consumed.",
    ),
    "engine/runtime/src/composition/composition_internal.rs": (
        "flektor-runtime",
        (r"flektor_runtime\s*::\s*composition\s*::\s*internal",),
        "The private composition contract consumed through `flektor_runtime::composition::internal`.",
        "Retire only after Host and SDK composition use owner-local public contracts.",
        "Retained; the Host and SDK use this cross-crate composition contract.",
    ),
    "engine/runtime/src/composition/mod.rs": (
        "flektor-runtime",
        (r"flektor_runtime\s*::\s*composition\s*::\s*internal",),
        "The private composition contract at `flektor_runtime::composition::internal`.",
        "Retire implementation re-exports after Host and SDK consumers import owner modules directly.",
        "Retained; Host, SDK, apps, and tests consume the private composition contract.",
    ),
    "engine/host-api/src/domain_owner/mod.rs": (
        "flektor-contracts",
        (r"domain\s*::\s*internal", r"domain_model\s*::\s*internal", r"flektor_domain\s*::\s*internal"),
        "The `context`, `entity`, `error`, `node`, `runtime`, `state`, `utils`, and `workflow` owner modules.",
        "Remove the compatibility module after consumers use public owner modules directly.",
        "Retired 2026-12-06; consumers now import canonical domain owner modules.",
    ),
    "engine/host-api/src/lib.rs": (
        "flektor-contracts",
        (r"flektor_contracts\s*::\s*json_schema",),
        "The neutral `flektor-plugin-sdk::json_schema` profile re-exported by the Contracts owner.",
        "Keep while Contracts owns the canonical neutral JSON Schema profile route.",
        "Retained; canonical neutral profile export.",
    ),
    "engine/host-api/src/ports_owner/mod.rs": (
        "flektor-contracts",
        (r"contracts\s*::\s*internal", r"flektor_ports\s*::\s*internal", r"contracts\s*::\s*durable_store"),
        "The public contract owner modules such as `configuration`, `durable`, `entity`, and `ports`.",
        "Remove the compatibility module after consumers import the contract owner modules directly.",
        "Retired 2026-12-06; consumers now import canonical contract owner modules.",
    ),
    "engine/runtime/src/lib.rs": (
        "flektor-runtime",
        (
            r"flektor_runtime\s*::\s*(?:internal|execution|schedule_api|operational_limits)",
            r"core_runtime\s*::\s*internal",
        ),
        "Private Runtime execution, configuration, and operational-limit contracts consumed by Host, SDK, and applications.",
        "Keep only the narrow Runtime-to-Host/SDK contracts; retire an individual route when its consumers move to an owner API.",
        "Retained; active cross-package composition contracts, not package compatibility facades.",
    ),
    "extensions/code/src/shared_core/mod.rs": (
        "flektor-extension-code",
        (r"shared_core\s*::\s*internal", r"flektor_extension_code\s*::\s*shared_core\s*::\s*internal"),
        "The Code extension's documented contract and shared-core modules.",
        "Retire after Code and SDK assembly consumers use owning modules directly.",
        "Retired 2026-12-06; Code source moved into the Host owner.",
    ),
    "hosting/src/code/shared_core/mod.rs": (
        "flektor-host",
        (r"shared_core\s*::\s*internal", r"flektor_hosting\s*::\s*code\s*::\s*shared_core\s*::\s*internal"),
        "The Code VM's owner-local implementation modules.",
        "Replace the hidden sibling-sharing module if its consumers can use owner modules directly.",
        "Retained; private modules share the Code VM implementation.",
    ),
    "hosting/src/host/mod.rs": (
        "flektor-host",
        (r"host\s*::\s*plugin_status",),
        "Host status snapshots exposed through the documented Host product and runtime builder routes.",
        "Retire after the SDK runtime builder and Host status consumers use a documented status route.",
        "Retained; plugin activation status is composed by the SDK runtime builder.",
    ),
    "hosting/src/lib.rs": (
        "flektor-host",
        (r"flektor_hosting\s*::\s*(?:protocol_impl|host_support|egress)", r"crate\s*::\s*protocol_impl"),
        "Documented Host, Host-support, and protocol service modules.",
        "Retire hidden aliases after consumers use the documented Host routes.",
        "Retained; Host composition routes remain in use.",
    ),
    "plugins/host/src/plugin_host/mod.rs": (
        "flektor-plugin-host",
        (r"flektor_plugin_v1", r"plugin_host\s*::\s*flektor_plugin_v1"),
        "The versioned plugin host contract and its documented package route.",
        "Retire only with an explicit plugin protocol compatibility change.",
        "Retired 2026-12-06; plugin hosting moved into the Host owner.",
    ),
    "hosting/src/plugin_host/mod.rs": (
        "flektor-host",
        (r"flektor_plugin_v1", r"plugin_host\s*::\s*flektor_plugin_v1"),
        "The versioned plugin host contract and its documented Host route.",
        "Retire only with an explicit plugin protocol compatibility change.",
        "Retained; protocol compatibility surface.",
    ),
    "plugins/api/src/api/json_schema/mod.rs": (
        "flektor-plugin-sdk",
        (r"json_schema\s*::\s*internal",),
        "Owner-local JSON Schema identity helpers consumed by Host API and runtime contracts.",
        "Retire after cross-package consumers use a dedicated schema identity contract.",
        "Retained; Host API and registry require canonical schema identity.",
    ),
    "plugins/api/src/lib.rs": (
        "flektor-plugin-sdk",
        (r"flektor_plugin_sdk\s*::\s*sandbox_linux",),
        "None; plugin authors do not need the Linux sandbox.",
        "Retire after the Host and the shell provider share the sandbox through a private package.",
        "Retained; the Host and the shell provider share the Linux sandbox.",
    ),
    "sdk/rust/src/adapters.rs": (
        "flektor-sdk",
        (r"adapters\s*::\s*service",),
        "Documented `flektor_sdk::adapters` capability routes.",
        "Retire after no SDK composition code imports this hidden adapter module.",
        "Retired 2026-12-03; the SDK module is now a documented capability facade.",
    ),
    "sdk/rust/src/cache.rs": (
        "flektor-sdk",
        (r"cache\s*::\s*implementation",),
        "The documented `flektor_sdk::cache` connector facade.",
        "Retire after the facade no longer needs its implementation module.",
        "Retired 2026-12-03; the SDK module is now a documented connector facade.",
    ),
    "sdk/rust/src/dataframe.rs": (
        "flektor-sdk",
        (r"dataframe\s*::\s*implementation",),
        "The documented `flektor_sdk::dataframe` facade.",
        "Retire after the facade no longer needs its implementation module.",
        "Retired 2026-12-03; the SDK module is now a documented connector facade.",
    ),
    "sdk/rust/src/engine_core.rs": (
        "flektor-sdk",
        (r"engine_core\s*::\s*internal", r"engine_core\s*::\s*(?:adapters|application|contracts|core_runtime|domain|expressions)"),
        "Curated routes under `flektor_sdk::host`, `runtime`, `authoring`, `adapters`, and domain modules.",
        "Retire only after consumers no longer import these implementation source paths, public signatures use owned contract modules, and the execution bridge contract is published.",
        "Retired 2026-12-03; retained only as a crate-private SDK assembly bridge.",
    ),
    "sdk/rust/src/host.rs": (
        "flektor-sdk",
        (r"host\s*::\s*internal",),
        "Documented `flektor_sdk::host` types.",
        "Retire after consumers migrate and public API compatibility checks pass.",
        "Retired 2026-12-03; the SDK Host module now exposes curated facade items.",
    ),
    "sdk/rust/src/http.rs": (
        "flektor-sdk",
        (r"http\s*::\s*(?:internal|provider|implementation)",),
        "The documented HTTP connector facade and provider package.",
        "Retire after facade consumers use connector/provider owners and compatibility checks pass.",
        "Retired 2026-12-03; the SDK module now exposes a documented connector facade.",
    ),
    "sdk/rust/src/lib.rs": (
        "flektor-sdk",
        (r"(?<![A-Za-z0-9_])(?:domain_model|expression_engine|engine_core|contracts|core_runtime|application|protocol_impl|hosting|host_support|provider_[a-z_]+|secret_(?:env|file))\s*::",),
        "Documented SDK modules; package aliases remain assembler-only until source ownership changes.",
        "Retire each alias after assembly, consumer, public API, and feature-matrix checks prove it is unnecessary.",
        "Retired 2026-12-06; the SDK now depends directly on the six owner packages.",
    ),
    "sdk/rust/src/python.rs": (
        "flektor-sdk",
        (r"python\s*::\s*implementation",),
        "The documented Python connector facade.",
        "Retire after the facade no longer needs its implementation module.",
        "Retired 2026-12-03; the SDK module now exposes a documented connector facade.",
    ),
    "sdk/rust/src/runtime.rs": (
        "flektor-sdk",
        (r"runtime\s*::\s*RuntimeBuilder",),
        "The single SDK runtime builder re-export; use the documented runtime facade for workflow execution.",
        "Retire this hidden re-export after Host composition owns the builder and workspace consumers migrate.",
        "Retired 2026-12-03; the SDK runtime module exposes only its documented builder facade.",
    ),
    "sdk/rust/src/s3.rs": (
        "flektor-sdk",
        (r"s3\s*::\s*(?:provider|implementation|internal)",),
        "The documented S3 connector facade and provider package.",
        "Retire after the facade no longer needs provider/implementation bridges and compatibility checks pass.",
        "Retired 2026-12-03; the SDK module now exposes a documented connector facade.",
    ),
    "sdk/rust/src/sql.rs": (
        "flektor-sdk",
        (r"sql\s*::\s*implementation",),
        "The documented SQL connector facade.",
        "Retire after the facade no longer needs its implementation module.",
        "Retired 2026-12-03; the SDK module now exposes a documented connector facade.",
    ),
    "hosting/src/transport_impl/engine_service.rs": (
        "flektor-host",
        (
            r"(?:flektor_engine|flektor_control|flektor_runtime_control|flektor_execution|flektor_port_bridge)_v1",
            r"BrokerSelectionFixture",
        ),
        "Versioned transport contract modules and their generated protobuf owners.",
        "Retire only with an explicit protocol compatibility decision.",
        "Retained; transport protocol surface.",
    ),
    "hosting/src/transport_impl/mod.rs": (
        "flektor-host",
        (r"transport_io|panic_containment",),
        "The documented transport service and I/O boundaries.",
        "Retire after no transport consumer requires these implementation modules.",
        "Retained; transport composition routes remain.",
    ),
}

POLICIES = tuple(
    BridgePolicy(source_path, *values)
    for source_path, values in sorted(POLICY_ROWS.items())
)


class HiddenBridgeScanner:
    """Discover public internal hubs and validate their reviewed retirement policy."""

    def __init__(self, root: Path = REPOSITORY_ROOT, policies: tuple[BridgePolicy, ...] = POLICIES):
        self.root = root
        self.policies = {policy.key: policy for policy in policies}
        self._source_paths: list[Path] | None = None
        self._references: list[tuple[str, str]] | None = None

    def source_files(self) -> list[Path]:
        if self._source_paths is not None:
            return self._source_paths
        paths: set[Path] = set()
        for source_root in SOURCE_ROOTS:
            root = self.root / source_root
            if not root.exists():
                continue
            for directory, child_directories, filenames in os.walk(root):
                child_directories[:] = sorted(
                    name
                    for name in child_directories
                    if name not in {".git", "target", "tests", "fixtures", "vendor"}
                )
                if "src" not in Path(directory).relative_to(root).parts:
                    continue
                paths.update(
                    Path(directory) / filename
                    for filename in filenames
                    if filename.endswith(".rs")
                    and Path(filename).stem != "tests"
                    and not Path(filename).stem.endswith("_tests")
                )
        self._source_paths = sorted(paths)
        return self._source_paths

    def declarations(self, sources: dict[str, str] | None = None) -> list[BridgeDeclaration]:
        loaded = sources if sources is not None else {
            path.relative_to(self.root).as_posix(): path.read_text(encoding="utf-8")
            for path in self.source_files()
        }
        declarations: dict[str, BridgeDeclaration] = {}
        for source_path, source in sorted(loaded.items()):
            if "#[doc" not in source and "pub mod internal" not in source:
                continue
            lines = RustSource.production_code(source).splitlines()
            labels: list[str] = []
            line_numbers: list[int] = []
            index = 0
            while index < len(lines):
                match = PUBLIC_DECLARATION.match(lines[index])
                if match is None:
                    index += 1
                    continue
                kind, suffix = match.groups()
                declaration_lines = [lines[index]]
                end = index
                if kind == "use":
                    while ";" not in declaration_lines[-1] and end + 1 < len(lines):
                        end += 1
                        declaration_lines.append(lines[end])
                declaration = " ".join(" ".join(declaration_lines).split())
                hidden = self._has_hidden_attribute(lines, index)
                module_match = MODULE_NAME.match(suffix) if kind == "mod" else None
                module_name = module_match.group(1) if module_match else ""
                internal_alias = kind == "use" and self._is_internal_alias(declaration)
                if hidden or module_name == "internal" or internal_alias:
                    labels.append(self._declaration_label(kind, declaration, module_name))
                    line_numbers.append(index + 1)
                index = end + 1
            if labels:
                declarations[source_path] = BridgeDeclaration(
                    source_path, min(line_numbers), tuple(labels)
                )
        return sorted(declarations.values(), key=lambda item: item.key)

    @staticmethod
    def _has_hidden_attribute(lines: list[str], index: int) -> bool:
        cursor = index - 1
        while cursor >= 0:
            line = lines[cursor].strip()
            if not line:
                cursor -= 1
                continue
            if not line.startswith("#"):
                cursor = HiddenBridgeScanner._attribute_start(lines, cursor)
                if cursor is None:
                    return False
                line = lines[cursor].strip()
            if re.search(r"#\s*\[\s*doc\s*\(\s*hidden\s*\)\s*\]", line):
                return True
            cursor -= 1
        return False

    @staticmethod
    def _attribute_start(lines: list[str], cursor: int) -> int | None:
        """Return the first line of a multi-line attribute that ends at `cursor`, if any.

        Attributes such as `#[allow(lint, reason = "...")]` span several lines; the declaration's
        `#[doc(hidden)]` can sit above them.
        """
        if not lines[cursor].strip().endswith("]"):
            return None
        depth = 0
        while cursor >= 0:
            line = lines[cursor].strip()
            depth += line.count("]") - line.count("[")
            if depth <= 0 and line.startswith("#"):
                return cursor
            if line.endswith((";", "{", "}")):
                return None
            cursor -= 1
        return None

    @staticmethod
    def _is_internal_alias(declaration: str) -> bool:
        use_tree = declaration.removeprefix("pub use ").removesuffix(";").strip()
        head = use_tree.split("{", 1)[0].strip()
        return head.endswith("::internal") and " as " not in head

    @staticmethod
    def _declaration_label(kind: str, declaration: str, module_name: str) -> str:
        if kind == "mod":
            return f"`pub mod {module_name}`"
        if " as " in declaration and "{" not in declaration:
            alias = declaration.split(" as ", 1)[1].removesuffix(";").strip()
            return f"`{alias}` ← `{declaration.removeprefix('pub use ').removesuffix(';').strip()}`"
        if len(declaration) <= 160:
            return f"`{declaration}`"
        prefix = declaration.split("{", 1)[0].strip().rstrip(":")
        item_count = declaration.count(",") + 1
        digest = hashlib.sha256(declaration.encode("utf-8")).hexdigest()[:12]
        return f"`{prefix} {{…}}` ({item_count} items; source digest `{digest}`)"

    def consumers(self, policy: BridgePolicy) -> list[str]:
        patterns = tuple(re.compile(pattern) for pattern in policy.route_patterns)
        owners: set[str] = set()
        for relative, reference in self.references():
            if any(pattern.search(reference) for pattern in patterns):
                owner = self._package_owner(relative)
                owners.add(owner)
        owners.discard(policy.owner)
        return sorted(owners)

    def references(self) -> list[tuple[str, str]]:
        if self._references is not None:
            return self._references
        references = []
        for path in self.source_files():
            source = path.read_text(encoding="utf-8")
            relative = path.relative_to(self.root).as_posix()
            for line in source.splitlines():
                if line.lstrip().startswith("//"):
                    continue
                code = line.split("//", 1)[0]
                if code.strip():
                    references.append((relative, code))
            references.extend(
                (relative, match.group(0))
                for match in re.finditer(r"\b(?:pub\s+)?use\s+[^;]+;", source, re.DOTALL)
            )
        self._references = references
        return self._references

    @staticmethod
    def _package_owner(relative_path: str) -> str:
        parts = Path(relative_path).parts
        source_index = parts.index("src")
        return "/".join(parts[:source_index])

    def errors(self, sources: dict[str, str] | None = None) -> list[str]:
        declarations = {declaration.key for declaration in self.declarations(sources)}
        errors: list[str] = []
        for key in sorted(declarations - self.policies.keys()):
            errors.append(f"hidden bridge has no reviewed inventory row: {key}")
        for key, policy in sorted(self.policies.items()):
            if key not in declarations and not policy.status.startswith("Retired"):
                errors.append(f"active hidden bridge is missing from source: {key}")
            if not all((policy.owner, policy.replacement, policy.retirement_condition, policy.status)):
                errors.append(f"hidden bridge policy is incomplete: {key}")
        return errors

    def render(self) -> str:
        declarations = {declaration.key: declaration for declaration in self.declarations()}
        rows = []
        for key, policy in sorted(self.policies.items()):
            declaration = declarations.get(key)
            line = declaration.line if declaration else "—"
            consumers = ", ".join(self.consumers(policy)) or "None found by source scan"
            rows.append(
                f"| `{key}` (line {line}) | `{policy.owner}` | {consumers} | "
                f"{policy.replacement} | {policy.retirement_condition} | {policy.status} |"
            )
        declaration_sections = []
        for key, declaration in sorted(declarations.items()):
            labels = "\n".join(f"- {label}" for label in declaration.labels)
            declaration_sections.extend((f"### `{key}`", "", labels, ""))
        return "\n".join(
            (
                "# Hidden bridge inventory",
                "",
                "Generated by `python3 scripts/internal/hidden_bridges.py --write`; "
                "source scanning finds `#[doc(hidden)] pub mod/use` declarations, public `internal` "
                "modules, and aliases to `internal`. Consumer owners are inferred from production "
                "Rust imports and qualified references and should be reviewed with each change.",
                "",
                "| Source bridge group | Owner | Consumers | Supported replacement route | Retirement condition | Status |",
                "|---|---|---|---|---|---|",
                *rows,
                "",
                "## Declarations by source group",
                "",
                *declaration_sections,
            )
        )

    def check(self) -> int:
        errors = self.errors()
        if errors:
            print("\n".join(errors), file=sys.stderr)
            return 1
        actual = OUTPUT_PATH.read_text(encoding="utf-8") if OUTPUT_PATH.exists() else ""
        expected = self.render()
        if actual != expected:
            print(f"{OUTPUT_PATH.relative_to(self.root)} is stale; run with --write", file=sys.stderr)
            return 1
        return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true", help="fail when the checked-in inventory is stale")
    mode.add_argument("--write", action="store_true", help="write the generated inventory")
    arguments = parser.parse_args()
    scanner = HiddenBridgeScanner()
    errors = scanner.errors()
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    if arguments.write:
        OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
        OUTPUT_PATH.write_text(scanner.render(), encoding="utf-8")
        return 0
    return scanner.check()


if __name__ == "__main__":
    raise SystemExit(main())
