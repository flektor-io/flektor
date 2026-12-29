#!/usr/bin/env python3
"""Generate configuration schema annotations from the Rust runtime key registry."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
HOST_OPTIONS_SOURCE = ROOT / "scripts/schemas/host-options.schema.json"
RUNTIME_CONFIG_SOURCE = ROOT / "scripts/schemas/runtime-config.schema.json"
HOST_OPTIONS_OUTPUT = ROOT / "contracts/1.0.0/schemas/host-options.schema.json"
RUNTIME_CONFIG_OUTPUT = ROOT / "contracts/1.0.0/schemas/runtime-config.schema.json"
REGISTRY_EXAMPLE = "export_runtime_config_registry"


class SchemaGenerator:
    def __init__(self) -> None:
        self.registry = self.load_registry()

    @staticmethod
    def load_registry() -> list[dict[str, Any]]:
        result = subprocess.run(
            [
                "cargo",
                "run",
                "--quiet",
                "--locked",
                "-p",
                "flektor-runtime",
                "--example",
                REGISTRY_EXAMPLE,
            ],
            cwd=ROOT,
            check=True,
            capture_output=True,
            text=True,
        )
        exported = json.loads(result.stdout)
        if exported.get("schemaVersion") != 1 or not isinstance(exported.get("keys"), list):
            raise ValueError("Rust runtime registry export has an unsupported shape")
        return exported["keys"]

    @staticmethod
    def load_json(path: Path) -> dict[str, Any]:
        return json.loads(path.read_text(encoding="utf-8"))

    @staticmethod
    def resolve(schema: dict[str, Any], node: dict[str, Any]) -> dict[str, Any]:
        reference = node.get("$ref")
        if reference is None:
            return node
        if not reference.startswith("#/$defs/"):
            raise ValueError(f"unsupported schema reference: {reference}")
        resolved: dict[str, Any] = schema
        for segment in reference.removeprefix("#/").split("/"):
            resolved = resolved[segment]
        return resolved

    @classmethod
    def property_at(
        cls,
        schema: dict[str, Any],
        start: dict[str, Any],
        path: str,
    ) -> dict[str, Any]:
        current = start
        for segment in path.split("."):
            current = cls.resolve(schema, current)
            if "properties" not in current:
                current = next(
                    (
                        candidate
                        for option in current.get("oneOf", [])
                        if isinstance(option, dict)
                        for candidate in [cls.resolve(schema, option)]
                        if candidate.get("type") == "object"
                    ),
                    current,
                )
            properties = current.get("properties", {})
            if segment not in properties:
                raise ValueError(f"schema is missing registry key {path}")
            current = properties[segment]
        return cls.resolve(schema, current)

    @staticmethod
    def schema_types(node: dict[str, Any]) -> set[str]:
        types = node.get("type", [])
        if isinstance(types, str):
            return {types}
        if isinstance(types, list) and types:
            return {value for value in types if isinstance(value, str)}
        choices = node.get("oneOf", [])
        return {
            value
            for choice in choices
            if isinstance(choice, dict)
            for value in SchemaGenerator.schema_types(choice)
        }

    @classmethod
    def alternatives(cls, node: dict[str, Any]) -> list[dict[str, Any]]:
        choices = node.get("oneOf", [])
        if choices:
            return [
                alternative
                for choice in choices
                if isinstance(choice, dict)
                for alternative in cls.alternatives(choice)
            ]
        return [node]

    @classmethod
    def verify_shape(cls, node: dict[str, Any], key: dict[str, Any]) -> None:
        kind = key["kind"]
        schema_types = cls.schema_types(node)
        expected_type = "object" if kind["type"] == "section" else kind["type"]
        if expected_type == "collection":
            matches = bool(schema_types & {"array", "object"})
        else:
            matches = expected_type in schema_types
        if not matches:
            raise ValueError(f"schema type differs from registry for {key['path']}")
        alternatives = cls.alternatives(node)
        if expected_type == "integer" and not any(
            alternative.get("type") == "integer"
            and alternative.get("minimum") == kind["minimum"]
            and alternative.get("maximum") == kind["maximum"]
            for alternative in alternatives
        ):
            raise ValueError(f"schema range differs from registry for {key['path']}")
        if expected_type == "string" and not any(
            "string" in cls.schema_types(alternative)
            and alternative.get("minLength") == kind["minLength"]
            for alternative in alternatives
        ):
            raise ValueError(f"schema minimum length differs from registry for {key['path']}")

    @staticmethod
    def annotations(key: dict[str, Any]) -> dict[str, Any]:
        annotations = {
            "x-flektor-mutability": key["mutability"],
            "x-flektor-process-scoped": key["processScoped"],
            "x-flektor-class": key["class"],
            "x-flektor-perf-type": key["perfType"],
            "x-flektor-level": key["level"],
            "x-flektor-formula": key["formula"],
            "x-flektor-invariants": key["invariants"],
            "x-flektor-adaptive": key["adaptive"],
        }
        return annotations

    def runtime_config_schema(self) -> dict[str, Any]:
        schema = self.load_json(RUNTIME_CONFIG_SOURCE)
        values = schema["properties"]["values"]
        for key in self.registry:
            node = self.property_at(schema, values, key["path"])
            self.verify_shape(node, key)
            node.update(self.annotations(key))
        return schema

    def host_options_schema(self) -> dict[str, Any]:
        schema = self.load_json(HOST_OPTIONS_SOURCE)
        schema["x-flektor-schema-version"] = 1
        properties = schema["properties"]
        if "storage" in properties:
            raise ValueError("HostOptions schema cannot advertise unsupported storage")
        if "hostConfig" not in properties:
            raise ValueError("HostConfig bridge envelope must remain in the wire schema")
        max_startup_timeout = next(
            limit["value"]
            for limit in self.load_json(ROOT / "contracts/1.0.0/limits.json")["limits"]
            if limit["id"] == "loopback.maxStartupTimeoutMs"
        )
        properties["startupTimeoutMs"] = {
            "description": "Maximum time the managed Host waits for startup; defaults to 30000 ms.",
            "type": "integer",
            "minimum": 1,
            "maximum": max_startup_timeout,
        }
        host_config = schema["$defs"]["hostConfig"]
        for key in self.registry:
            host_path = key.get("hostOptionsPath")
            if host_path is None and key["path"].split(".", 1)[0] in {"server", "sessions"}:
                host_path = key["path"]
            if host_path is None:
                continue
            node = self.property_at(schema, host_config, host_path)
            self.verify_shape(node, key)
            node.update(self.annotations(key))
        return schema

    @staticmethod
    def encode(schema: dict[str, Any]) -> str:
        return json.dumps(schema, ensure_ascii=False, indent=2) + "\n"

    def outputs(self) -> dict[Path, str]:
        return {
            HOST_OPTIONS_OUTPUT: self.encode(self.host_options_schema()),
            RUNTIME_CONFIG_OUTPUT: self.encode(self.runtime_config_schema()),
        }

    def write(self) -> None:
        for path, content in self.outputs().items():
            path.write_text(content, encoding="utf-8")

    def check(self) -> bool:
        stale = []
        for path, content in self.outputs().items():
            if path.read_text(encoding="utf-8") != content:
                stale.append(path.relative_to(ROOT))
        if stale:
            print("stale configuration schemas:", file=sys.stderr)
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
        generator = SchemaGenerator()
        if args.write:
            generator.write()
            print("Configuration schemas generated from the Rust key registry.")
            return 0
        return 0 if generator.check() else 1
    except (OSError, KeyError, ValueError, subprocess.CalledProcessError) as error:
        print(str(error), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
