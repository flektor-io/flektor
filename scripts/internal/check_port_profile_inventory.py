#!/usr/bin/env python3
"""Validate and render the reviewed Host port profile inventory."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
INVENTORY = ROOT / "engine/host-api/port-profile-inventory.json"
RUNTIME_DOC = ROOT / "docs/features/15-persistence-and-storage.md"
PROFILE_SOURCE = ROOT / "sdk/rust/src/host/profile.rs"
START = "<!-- port-profile-inventory:start -->"
END = "<!-- port-profile-inventory:end -->"
RUNTIME_STRUCT = "RuntimePorts"
EXTERNAL_PORTS = {
    "ExecutionStore",
    "JobQueue",
    "JobConsumer",
    "DurableActivationPort",
    "SnapshotRepositoryPort",
    "VQueuePort",
    "AuthorizationPort",
    "PlacementPort",
    "EngineMembershipPort",
}


class InventoryError(ValueError):
    pass


class PortProfileInventory:
    def __init__(self, document: dict[str, object]):
        self.document = document

    @classmethod
    def load(cls, path: Path = INVENTORY) -> PortProfileInventory:
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            raise InventoryError(f"cannot read port profile inventory: {error}") from error
        if document.get("schemaVersion") != 1:
            raise InventoryError("port profile inventory schemaVersion must be 1")
        return cls(document)

    def runtime_source(self) -> Path:
        return ROOT / "engine/host-api/src/ports" / self.document["runtimePortsSource"]

    def profile_authorities(self) -> list[tuple[str, str, str]]:
        source = PROFILE_SOURCE.read_text(encoding="utf-8")
        declarations = {"durable-production": "DURABLE_PRODUCTION_REQUIREMENTS"}
        authorities: list[tuple[str, str, str]] = []
        for profile, declaration in declarations.items():
            match = re.search(
                rf"const {declaration}:\s*&\[FamilyRequirement\]\s*=\s*&\[(?P<body>.*?)\n\];",
                source,
                re.S,
            )
            if match is None:
                raise InventoryError(f"profile requirements for {profile} were not found")
            entries = re.findall(r"FamilyRequirement\s*\{(?P<body>.*?)\}", match.group("body"), re.S)
            for entry in entries:
                family = re.search(r"family:\s*PortFamily::(\w+)", entry)
                provider = re.search(r'provider_id:\s*"([^"]+)"', entry)
                if family is None or provider is None:
                    raise InventoryError(f"profile {profile} has an incomplete family requirement")
                authorities.append((profile, family.group(1), provider.group(1)))

        declared = self.document.get("profileAuthorities", [])
        keys = [(row["profile"], row["family"]) for row in declared]
        if len(keys) != len(set(keys)):
            raise InventoryError("a profile declares duplicate authority providers for one family")
        expected = sorted((row["profile"], row["family"], row["provider"]) for row in declared)
        if sorted(authorities) != expected:
            raise InventoryError("profile authority inventory differs from HostProfile requirements")
        return authorities

    def validate_owner_dependencies(self, owner: Path, source: str) -> None:
        imports = re.findall(r"(?m)^\s*(?:pub\s+)?use\s+([^;]+);", source, re.S)
        forbidden = re.compile(
            r"\bcrate::(?:engine_core|runtime|adapters|connectors|application|composition)\b"
            r"|\bflektor_(?:runtime|adapters|application|composition|connector_[a-z0-9_]+)\b"
        )
        if any(forbidden.search(statement) for statement in imports):
            raise InventoryError(f"port owner {owner.as_posix()} imports an implementation layer")

    def runtime_fields(self) -> dict[str, str]:
        source = self.runtime_source().read_text(encoding="utf-8")
        match = re.search(r"pub struct RuntimePorts\s*\{(?P<body>.*?)\n\}", source, re.S)
        if match is None:
            raise InventoryError("RuntimePorts declaration was not found")
        fields: dict[str, str] = {}
        for line in match.group("body").splitlines():
            field = re.match(r"\s*pub\s+(\w+)\s*:\s*(.+?),\s*$", line)
            if field:
                fields[field.group(1)] = field.group(2).strip()
        return fields

    def trait_owners(self) -> dict[str, tuple[Path, str]]:
        declarations: dict[str, list[tuple[Path, str]]] = {}
        for owner_root in (
            ROOT / "engine/host-api/src",
        ):
            for path in owner_root.rglob("*.rs"):
                relative = path.relative_to(ROOT)
                source = path.read_text(encoding="utf-8")
                for match in re.finditer(r"(?:pub\s+)?trait\s+(\w+)\b[^\{]*\{", source):
                    trait = match.group(1)
                    opening = source.find("{", match.start())
                    depth = 1
                    closing = opening + 1
                    while closing < len(source) and depth:
                        if source[closing] == "{":
                            depth += 1
                        elif source[closing] == "}":
                            depth -= 1
                        closing += 1
                    body = source[opening + 1 : closing - 1]
                    operations = re.findall(r"\b(?:async\s+)?fn\s+(\w+)\s*\(", body)
                    declarations.setdefault(trait, []).append((relative, ", ".join(operations)))
        owners: dict[str, tuple[Path, str]] = {}
        for trait, matches in declarations.items():
            unique = {(path, operations) for path, operations in matches}
            if len(unique) == 1:
                owners[trait] = next(iter(unique))
        return owners

    def rows(self) -> list[dict[str, str]]:
        self.profile_authorities()
        fields = self.runtime_fields()
        rows: list[dict[str, str]] = []
        runtime_rows = self.document.get("runtimeFields", [])
        excluded = self.document.get("excludedRuntimeFields", {})
        listed_fields = [row["field"] for row in runtime_rows]
        if len(listed_fields) != len(set(listed_fields)):
            raise InventoryError("runtime field inventory contains duplicate field names")
        if set(listed_fields) & set(excluded):
            raise InventoryError("a RuntimePorts field is both inventoried and excluded")
        if set(fields) != set(listed_fields) | set(excluded):
            missing = sorted(set(fields) - set(listed_fields) - set(excluded))
            stale = sorted((set(listed_fields) | set(excluded)) - set(fields))
            raise InventoryError(f"RuntimePorts coverage mismatch; missing={missing}, stale={stale}")

        owners = self.trait_owners()
        evidence = self.document.get("conformanceEvidence", [])
        if not isinstance(evidence, list) or not evidence:
            raise InventoryError("conformance evidence must include a source or test reference")
        for reference in evidence:
            if not isinstance(reference, str):
                raise InventoryError("conformance evidence references must be strings")
            separator = "::" if "::" in reference else "#" if "#" in reference else None
            path = reference.split(separator, maxsplit=1)[0] if separator else ""
            if not path or not (ROOT / path).is_file():
                raise InventoryError(f"conformance evidence points to a missing source or test: {reference}")
        external = self.document.get("externalPorts", [])
        external_names = [row["trait"] for row in external]
        provider_evidence = self.provider_conformance(
            {row["trait"] for row in runtime_rows} | set(external_names)
        )
        for row in runtime_rows:
            field = row["field"]
            trait = row["trait"]
            actual_type = fields[field]
            if trait == "ConnectorEntry":
                valid = actual_type.startswith("BTreeMap<String, ConnectorEntry>")
                operations = "insert_connector, connector, insert_named_connector"
                owner = Path("engine/host-api/src/ports/runtime/port_set/runtime_ports/connections.rs")
            else:
                owner_info = owners.get(trait)
                if owner_info is None:
                    raise InventoryError(f"trait {trait} does not have one unambiguous source owner")
                owner = owner_info[0]
                operations = owner_info[1]
            if trait == "ResourceLifecycle":
                valid = "ResourceLifecycle" in actual_type
            elif trait != "ConnectorEntry":
                valid = bool(re.fullmatch(r"Option\s*<\s*Arc\s*<\s*dyn\s+" + re.escape(trait) + r"\s*>\s*>", actual_type))
            else:
                valid = True
            if not valid:
                raise InventoryError(f"RuntimePorts.{field} no longer matches inventoried trait {trait}")
            self.validate_owner_dependencies(owner, (ROOT / owner).read_text(encoding="utf-8"))
            self._validate_assignment(row, field)
            rows.append(self._row(row, field, owner, operations, provider_evidence))

        if set(external_names) != EXTERNAL_PORTS or len(external_names) != len(EXTERNAL_PORTS):
            raise InventoryError("external port inventory must cover all nine external ports")
        for row in external:
            trait = row["trait"]
            owner_info = owners.get(trait)
            if owner_info is None:
                raise InventoryError(f"external trait {trait} does not have one unambiguous source owner")
            self.validate_owner_dependencies(owner_info[0], (ROOT / owner_info[0]).read_text(encoding="utf-8"))
            self._validate_assignment(row, trait)
            rows.append(
                self._row(row, "External", owner_info[0], owner_info[1], provider_evidence)
            )

        graph = set(self.document.get("excludedTraits", []))
        if not {"GraphNodePort", "Registry"}.issubset(graph):
            raise InventoryError("Graph infrastructure exclusions are missing")
        inventoried_traits = {row["trait"] for row in runtime_rows} | set(external_names)
        if inventoried_traits & graph:
            raise InventoryError("Graph ports must not be listed as Host infrastructure ports")
        return sorted(rows, key=lambda row: (row["field"] == "External", row["field"]))

    def _validate_assignment(self, row: dict[str, object], name: str) -> None:
        profiles = {"stateless", "durable-production"}
        required = row.get("requiredBy", [])
        optional = row.get("optionalFor", [])
        if not isinstance(row.get("family"), str) or not row["family"].strip():
            raise InventoryError(f"port {name} has no owner family")
        if not isinstance(required, list) or not isinstance(optional, list):
            raise InventoryError(f"port {name} has invalid profile assignments")
        if not required and not optional:
            raise InventoryError(f"port {name} has no profile assignment")
        if set(required) - profiles or set(optional) - profiles or set(required) & set(optional):
            raise InventoryError(f"port {name} has conflicting or unknown profile assignments")

    def provider_conformance(self, inventoried_traits: set[str]) -> dict[str, str]:
        source = self.document.get("providerCapabilitySource", "")
        if not source or not (ROOT / source).is_file():
            raise InventoryError("provider capability source must reference a local file")
        source_text = (ROOT / source).read_text(encoding="utf-8")
        declared_traits = set(re.findall(r'port:\s*"([A-Za-z0-9_]+)"', source_text))
        declared_traits.discard("BlobReferenceRegistry")
        entries = self.document.get("providerConformance", [])
        by_trait: dict[str, str] = {}
        for entry in entries:
            provider = entry.get("provider")
            trait = entry.get("trait")
            evidence = entry.get("evidence")
            if provider != "postgresql" or trait not in inventoried_traits:
                raise InventoryError("provider conformance references an unknown provider or port")
            if trait in by_trait:
                raise InventoryError(f"duplicate PostgreSQL conformance evidence for {trait}")
            if not isinstance(evidence, list) or not evidence:
                raise InventoryError(f"PostgreSQL conformance evidence is missing for {trait}")
            checked: list[str] = []
            for item in evidence:
                if not isinstance(item, str) or "::" not in item:
                    raise InventoryError(f"invalid PostgreSQL conformance evidence for {trait}")
                path_text, symbol = item.split("::", maxsplit=1)
                path = ROOT / path_text
                if not symbol or not path.is_file() or symbol not in path.read_text(encoding="utf-8"):
                    raise InventoryError(f"unverified PostgreSQL conformance evidence for {trait}: {item}")
                checked.append(item)
            by_trait[trait] = ", ".join(checked)
        missing = sorted(declared_traits - by_trait.keys())
        if missing:
            raise InventoryError(f"PostgreSQL port capabilities lack conformance evidence: {missing}")
        return by_trait

    def _row(
        self,
        row: dict[str, object],
        field: str,
        owner: Path,
        operations: str,
        provider_evidence: dict[str, str],
    ) -> dict[str, str]:
        required = ", ".join(row.get("requiredBy", [])) or "—"
        optional = ", ".join(row.get("optionalFor", [])) or "—"
        evidence = "; ".join(self.document["conformanceEvidence"])
        provider = provider_evidence.get(row["trait"])
        if provider:
            evidence += f"; PostgreSQL: {self.document['providerCapabilitySource']} [{provider}]"
        return {
            "field": field,
            "trait": row["trait"],
            "operations": operations or "—",
            "owner": owner.as_posix(),
            "profiles": f"Required: {required}; optional: {optional}",
            "evidence": evidence,
        }

    def render(self) -> str:
        lines = [
            "| Field | Trait | Operations | Owner | Profile | Conformance evidence |",
            "| --- | --- | --- | --- | --- | --- |",
        ]
        for row in self.rows():
            values = [row[key].replace("|", "\\|") for key in ("field", "trait", "operations", "owner", "profiles", "evidence")]
            lines.append("| " + " | ".join(f"`{value}`" for value in values) + " |")
        return "\n".join(lines)


def update_document(inventory: PortProfileInventory, write: bool) -> bool:
    source = RUNTIME_DOC.read_text(encoding="utf-8")
    pattern = re.compile(re.escape(START) + r".*?" + re.escape(END), re.S)
    replacement = f"{START}\n{inventory.render()}\n{END}"
    if pattern.search(source) is None:
        raise InventoryError("port inventory markers are missing from feature 15")
    updated = pattern.sub(replacement, source, count=1)
    if updated == source:
        return True
    if write:
        RUNTIME_DOC.write_text(updated, encoding="utf-8")
        return True
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true", help="render the reviewed inventory into feature 15")
    mode.add_argument("--check", action="store_true", help="check inventory coverage and generated documentation")
    args = parser.parse_args()
    try:
        inventory = PortProfileInventory.load()
        count = len(inventory.rows())
        current = update_document(inventory, args.write)
    except (InventoryError, KeyError, TypeError) as error:
        print(f"port profile inventory: {error}", file=sys.stderr)
        return 1
    if not current:
        print("port profile inventory: feature 15 is stale; run with --write", file=sys.stderr)
        return 1
    print(f"Port profile inventory: {count} runtime and external ports verified.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
