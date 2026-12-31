#!/usr/bin/env python3
"""Generate typed SDK HostOptions sections from the versioned HostOptions schema."""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from host_options_type_renderers import HostOptionsTypeRenderers


ROOT = Path(__file__).resolve().parents[2]
SCHEMA = ROOT / "contracts/1.0.0/schemas/host-options.schema.json"
INVENTORY = ROOT / "sdk/metadata/inventory/host-options-inventory.json"
SECTIONS = (
    "hostProfile",
    "durability",
    "secrets",
    "coordination",
    "jobQueue",
    "eventSources",
    "objectStorage",
    "httpIngress",
    "businessAudit",
    "visibility",
    "deployments",
    "identity",
    "runtime",
    "worker",
    "queue",
    "caches",
    "casRetry",
    "listener",
    "security",
    "limits",
    "retention",
    "observability",
    "audit",
    "server",
    "sessions",
    "admin",
    "capacity",
)
LANGUAGES = ("typescript",)
PUBLIC_SECTION_TYPES = {
    "hostProfile": "HostProfileSelection",
    "durability": "HostDurabilityOptions",
    "secrets": "HostSecretsOptions",
    "coordination": "HostCoordinationOptions",
    "jobQueue": "HostJobQueueOptions",
    "eventSources": "HostEventSourceOptions",
    "objectStorage": "HostObjectStorageOptions",
    "httpIngress": "HostHttpIngressOptions",
    "businessAudit": "HostBusinessAuditOptions",
    "visibility": "HostVisibilityOptions",
    "deployments": "HostDeploymentsOptions",
    "identity": "HostIdentityOptions",
    "runtime": "HostRuntimeOptions",
    "worker": "HostWorkerOptions",
    "queue": "HostQueueOptions",
    "caches": "HostCacheOptions",
    "casRetry": "HostCasRetryOptions",
    "listener": "HostListenerOptions",
    "security": "HostSecurityOptions",
    "limits": "HostLimitsOptions",
    "retention": "HostRetentionOptions",
    "observability": "HostObservabilityOptions",
    "audit": "HostAuditOptions",
    "server": "HostServerOptions",
    "sessions": "HostSessionOptions",
    "admin": "HostAdminOptions",
    "capacity": "HostCapacityOptions",
}
PUBLIC_REF_TYPES = {
    "adminRole": "AdminRole",
    "runtimeConfig": "HostRuntimeOptions",
    "hostWorkerOptions": "HostWorkerOptions",
    "cacheCapacities": "HostCacheOptions",
    "casRetryOptions": "HostCasRetryOptions",
    "listener": "HostListenerOptions",
    "limitSet": "HostLimitsOptions",
    "retentionPolicy": "HostRetentionOptions",
    "observabilityOptions": "HostObservabilityOptions",
    "auditOptions": "HostAuditOptions",
    "serverLimits": "HostServerOptions",
    "sessionLimits": "HostSessionOptions",
    "hostAdminOptions": "HostAdminOptions",
    "hostKafkaSecurity": "HostKafkaSecurity",
    "hostKafkaTopology": "HostKafkaTopology",
    "hostEventSourceScope": "HostEventSourceScope",
}


@dataclass(frozen=True)
class TypeDefinition:
    key: str
    name: str
    schema: dict[str, Any]
    path: str


class HostOptionsTypeGenerator(HostOptionsTypeRenderers):
    def __init__(self, schema: dict[str, Any]) -> None:
        self.schema = schema
        self.definitions: OrderedDict[str, TypeDefinition] = OrderedDict()
        self.names: dict[str, str] = {}
        self.visiting: set[str] = set()
        host_config = schema["$defs"]["hostConfig"]["properties"]
        for section in SECTIONS:
            self._register_section(section, host_config[section])

    @staticmethod
    def pascal(value: str) -> str:
        words = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", value)
        return "".join(word[:1].upper() + word[1:] for word in re.split(r"[^A-Za-z0-9]+", words) if word)

    def _register_section(self, section: str, node: dict[str, Any]) -> None:
        candidates = self._non_null_variants(node)
        if len(candidates) != 1:
            raise ValueError(f"HostOptions section {section} must have one non-null schema")
        self._register(candidates[0], section, PUBLIC_SECTION_TYPES[section])

    def _register(self, node: dict[str, Any], path: str, preferred_name: str | None = None) -> str | None:
        reference = node.get("$ref")
        if reference is not None:
            name = reference.rsplit("/", 1)[1]
            key = f"ref:{name}"
            type_name = preferred_name or PUBLIC_REF_TYPES.get(name, f"HostSchema{self.pascal(name)}")
            definition = self.schema["$defs"][name]
            self.names[key] = type_name
            if key in self.visiting or key in self.definitions:
                return type_name
            self.visiting.add(key)
            self.definitions[key] = TypeDefinition(key, type_name, definition, f"schema.{name}")
            self._register_children(definition, f"schema.{name}")
            self.visiting.remove(key)
            return type_name

        if node.get("enum") is not None:
            key = f"enum:{path}"
            type_name = preferred_name or f"HostSchema{self.pascal(path)}"
            self.names[key] = type_name
            self.definitions.setdefault(key, TypeDefinition(key, type_name, node, path))
            return type_name

        if node.get("oneOf"):
            for index, choice in enumerate(node["oneOf"]):
                self._register(choice, f"{path}.variant{index}")
            return None

        if "object" in self._schema_types(node):
            properties = node.get("properties", {})
            additional = node.get("additionalProperties", True)
            if not properties and additional is not False and node.get("maxProperties") != 0:
                if isinstance(additional, dict):
                    self._register(additional, f"{path}.value")
                return None
            key = f"inline:{path}"
            type_name = preferred_name or f"HostSchema{self.pascal(path)}"
            self.names[key] = type_name
            if key not in self.definitions:
                self.definitions[key] = TypeDefinition(key, type_name, node, path)
                self._register_children(node, path)
            return type_name

        if node.get("items") is not None:
            self._register(node["items"], f"{path}.item")
        return None

    def _register_children(self, node: dict[str, Any], path: str) -> None:
        for name, child in node.get("properties", {}).items():
            self._register(child, f"{path}.{name}")
        if node.get("items") is not None:
            self._register(node["items"], f"{path}.item")
        additional = node.get("additionalProperties")
        if isinstance(additional, dict):
            self._register(additional, f"{path}.value")
        for index, choice in enumerate(node.get("oneOf", [])):
            self._register(choice, f"{path}.variant{index}")

    @staticmethod
    def _schema_types(node: dict[str, Any]) -> set[str]:
        value = node.get("type", [])
        if isinstance(value, str):
            return {value}
        if isinstance(value, list):
            return {item for item in value if isinstance(item, str)}
        return set()

    def _non_null_variants(self, node: dict[str, Any]) -> list[dict[str, Any]]:
        choices = node.get("oneOf", [])
        if choices:
            return [choice for choice in choices if "null" not in self._schema_types(choice)]
        types = self._schema_types(node)
        return [node] if "null" not in types else []

    def _ref_name(self, node: dict[str, Any]) -> str:
        name = node["$ref"].rsplit("/", 1)[1]
        return self.names.get(f"ref:{name}", PUBLIC_REF_TYPES.get(name, f"HostSchema{self.pascal(name)}"))

    def _inline_name(self, path: str) -> str:
        return self.names.get(f"inline:{path}", f"HostSchema{self.pascal(path)}")

    def _enum_name(self, path: str) -> str:
        return self.names.get(f"enum:{path}", f"HostSchema{self.pascal(path)}")

    def _type_expression(self, node: dict[str, Any], path: str) -> str:
        if "$ref" in node:
            return self._ref_name(node)

        if node.get("oneOf"):
            variants = node["oneOf"]
            values = [
                self._type_expression(item, f"{path}.variant{index}")
                for index, item in enumerate(variants)
                if "null" not in self._schema_types(item)
            ]
            expression = self._join_union(values) if values else "unknown"
            return f"{expression} | null" if any(
                "null" in self._schema_types(item) for item in variants
            ) else expression

        if node.get("enum") is not None:
            return self._enum_name(path)

        types = self._schema_types(node)
        nullable = "null" in types
        non_null_types = types - {"null"}
        if len(non_null_types) > 1:
            expression = self._join_union(
                [self._primitive_type(value) for value in sorted(non_null_types)]
            )
            return f"{expression} | null" if nullable else expression
        if not non_null_types:
            return "unknown"

        kind = next(iter(non_null_types))
        if kind == "object":
            if (
                node.get("properties")
                or node.get("additionalProperties", True) is False
                or node.get("maxProperties") == 0
            ):
                expression = self._inline_name(path)
            else:
                additional = node.get("additionalProperties")
                value_type = (
                    self._type_expression(additional, f"{path}.value")
                    if isinstance(additional, dict)
                    else "unknown"
                )
                expression = f"Readonly<Record<string, {value_type}>>"
        elif kind == "array":
            if node.get("prefixItems"):
                items = [
                    self._type_expression(item, f"{path}[{index}]")
                    for index, item in enumerate(node["prefixItems"])
                ]
                expression = f"readonly [{', '.join(items)}]"
            else:
                item = self._type_expression(node.get("items", {}), f"{path}.item")
                expression = f"readonly {item}[]"
        else:
            expression = self._primitive_type(kind)
        return f"{expression} | null" if nullable else expression

    @staticmethod
    def _primitive_type(kind: str) -> str:
        return {
            "string": "string",
            "integer": "number",
            "number": "number",
            "boolean": "boolean",
            "null": "null",
        }[kind]

    @staticmethod
    def _join_union(values: list[str]) -> str:
        values = list(dict.fromkeys(values))
        return " | ".join(values) if values else "unknown"

    def _ranges(self) -> list[tuple[str, int, str]]:
        values: dict[tuple[str, str], int] = {}

        def visit(node: dict[str, Any], path: str, active_refs: frozenset[str]) -> None:
            if "$ref" in node:
                reference = node["$ref"].rsplit("/", 1)[1]
                if reference not in active_refs:
                    visit(self.schema["$defs"][reference], path, active_refs | {reference})
                return
            for key, suffix in (("minimum", "MINIMUM"), ("maximum", "MAXIMUM")):
                if isinstance(node.get(key), int):
                    values[(path, suffix)] = node[key]
            for choice in node.get("oneOf", []):
                visit(choice, path, active_refs)
            for key, child in node.get("properties", {}).items():
                visit(child, f"{path}.{key}", active_refs)
            if node.get("items") is not None:
                visit(node["items"], f"{path}[]", active_refs)

        host_config = self.schema["$defs"]["hostConfig"]["properties"]
        for section in SECTIONS:
            visit(host_config[section], section, frozenset())
        output = []
        for (path, suffix), value in values.items():
            name = re.sub(r"[^A-Za-z0-9]+", "_", path).strip("_").upper()
            output.append((f"HOST_OPTIONS_{name}", value, suffix))
        return output

    def _range_constraints(self) -> list[dict[str, int | str | bool]]:
        values: dict[str, dict[str, int | str | bool]] = {}

        def visit(node: dict[str, Any], path: str, active_refs: frozenset[str]) -> None:
            if "$ref" in node:
                reference = node["$ref"].rsplit("/", 1)[1]
                if reference not in active_refs:
                    visit(self.schema["$defs"][reference], path, active_refs | {reference})
                return
            constraint = values.setdefault(path, {"path": path})
            for key in ("minimum", "maximum"):
                if isinstance(node.get(key), int):
                    constraint[key] = node[key]
                    constraint["integer"] = node.get("type") == "integer"
            for choice in node.get("oneOf", []):
                visit(choice, path, active_refs)
            for name, child in node.get("properties", {}).items():
                visit(child, f"{path}.{name}", active_refs)
            if node.get("items") is not None:
                visit(node["items"], f"{path}[]", active_refs)
            for index, child in enumerate(node.get("prefixItems", [])):
                visit(child, f"{path}[{index}]", active_refs)

        host_config = self.schema["$defs"]["hostConfig"]["properties"]
        for section in SECTIONS:
            visit(host_config[section], section, frozenset())
        return [value for value in values.values() if "minimum" in value or "maximum" in value]

    def _is_nullable(self, node: dict[str, Any]) -> bool:
        if "null" in self._schema_types(node):
            return True
        return any("null" in self._schema_types(choice) for choice in node.get("oneOf", []))

    def _keys(self, section: str, node: dict[str, Any], path: str, active_refs: frozenset[str]) -> list[str]:
        reference = node.get("$ref")
        if reference:
            name = reference.rsplit("/", 1)[1]
            if name in active_refs:
                return []
            return self._keys(section, self.schema["$defs"][name], path, active_refs | {name})
        keys = [path] if path else []
        for name, child in node.get("properties", {}).items():
            keys.extend(self._keys(section, child, f"{path}.{name}" if path else name, active_refs))
        for choice in node.get("oneOf", []):
            keys.extend(self._keys(section, choice, path, active_refs))
        if node.get("items") is not None:
            keys.extend(self._keys(section, node["items"], f"{path}[]", active_refs))
        return list(dict.fromkeys(keys))

    def inventory(self) -> dict[str, Any]:
        host_config = self.schema["$defs"]["hostConfig"]["properties"]
        keys = {
            section: self._keys(section, host_config[section], section, frozenset())
            for section in SECTIONS
        }
        registry_keys = [
            path
            for section, node in host_config.items()
            if section in SECTIONS
            for path in self._annotated_paths(node, section, frozenset())
        ]
        return {
            "schemaVersion": 1,
            "sections": list(SECTIONS),
            "keys": keys,
            "registryKeys": list(dict.fromkeys(registry_keys)),
            "languages": {language: keys for language in LANGUAGES},
        }

    def _annotated_paths(self, node: dict[str, Any], path: str, active_refs: frozenset[str]) -> list[str]:
        if "$ref" in node:
            name = node["$ref"].rsplit("/", 1)[1]
            if name in active_refs:
                return []
            return self._annotated_paths(self.schema["$defs"][name], path, active_refs | {name})
        output = [path] if any(key.startswith("x-flektor-") for key in node) else []
        for key, child in node.get("properties", {}).items():
            output.extend(self._annotated_paths(child, f"{path}.{key}", active_refs))
        for choice in node.get("oneOf", []):
            output.extend(self._annotated_paths(choice, path, active_refs))
        if node.get("items") is not None:
            output.extend(self._annotated_paths(node["items"], f"{path}[]", active_refs))
        return output

    def outputs(self) -> dict[Path, str]:
        return {
            ROOT / "sdk/typescript/packages/sdk/src/host-options-types.generated.ts": self._render_typescript(),
            INVENTORY: json.dumps(self.inventory(), ensure_ascii=False, indent=2) + "\n",
        }

    def write(self) -> None:
        for path, content in self.outputs().items():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")

    def check(self) -> bool:
        stale = [path.relative_to(ROOT) for path, content in self.outputs().items() if not path.exists() or path.read_text(encoding="utf-8") != content]
        if stale:
            print("stale HostOptions type artifacts:", file=sys.stderr)
            for path in stale:
                print(f"  {path}", file=sys.stderr)
            return False
        return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true")
    mode.add_argument("--check", action="store_true")
    args = parser.parse_args()
    try:
        schema = json.loads(SCHEMA.read_text(encoding="utf-8"))
        generator = HostOptionsTypeGenerator(schema)
        if args.write:
            generator.write()
            print("Generated HostOptions SDK types and parity inventory.")
            return 0
        return 0 if generator.check() else 1
    except (OSError, KeyError, TypeError, ValueError) as error:
        print(str(error), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
