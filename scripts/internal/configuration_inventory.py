from __future__ import annotations

import json
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from rust_production_scanner import ScannedConstant

ROOT = Path(__file__).resolve().parents[2]
RUNTIME_SCHEMA_PATH = ROOT / "contracts/1.0.0/schemas/runtime-config.schema.json"
ROW_FIELDS = {
    "id",
    "path",
    "name",
    "value",
    "class",
    "perfType",
    "level",
    "key",
    "reason",
    "status",
    "owner",
}
CLASSES = {"A", "B", "C", "D", "S", "X", "I", "M"}
PERF_TYPES = {f"T{value}" for value in range(1, 8)}
LEVELS = {"L0", "L1", "L2", "L3"}
TEST_REFERENCE = re.compile(r"test:([A-Za-z0-9_./-]+)::([A-Za-z_][A-Za-z0-9_]*)")

class InventoryError(ValueError):
    """The inventory file does not follow the versioned schema."""


@dataclass(frozen=True)
class InventoryRow:
    id: str
    path: str
    name: str
    value: str
    klass: str
    perf_type: str | None
    level: str
    key: str | None
    reason: str | None
    status: str
    owner: str | None

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> InventoryRow:
        if not isinstance(value, dict):
            raise InventoryError("each inventory row must be an object")
        if set(value) != ROW_FIELDS:
            missing = sorted(ROW_FIELDS - set(value))
            extra = sorted(set(value) - ROW_FIELDS)
            raise InventoryError(f"row fields differ; missing={missing}, extra={extra}")
        required_strings = ("id", "path", "name", "value")
        if any(not isinstance(value[field], str) or not value[field] for field in required_strings):
            raise InventoryError("row id, path, name, and value must be non-empty strings")
        if not isinstance(value["class"], str) or value["class"] not in CLASSES:
            raise InventoryError(f"invalid class for {value['id']}: {value['class']!r}")
        if value["perfType"] is not None and (
            not isinstance(value["perfType"], str) or value["perfType"] not in PERF_TYPES
        ):
            raise InventoryError(f"invalid perfType for {value['id']}: {value['perfType']!r}")
        if not isinstance(value["level"], str) or value["level"] not in LEVELS:
            raise InventoryError(f"invalid level for {value['id']}: {value['level']!r}")
        if not isinstance(value["status"], str) or value["status"] not in {
            "heuristic",
            "reviewed",
        }:
            raise InventoryError(f"invalid status for {value['id']}: {value['status']!r}")
        for field in ("key", "reason", "owner"):
            if value[field] is not None and not isinstance(value[field], str):
                raise InventoryError(f"{field} must be a string or null for {value['id']}")
        if value["class"] in {"C", "S", "X", "I"} and not value["reason"]:
            raise InventoryError(f"reason is required for class {value['class']} row {value['id']}")
        if value["class"] in {"A", "B", "D"} and value["key"] is None and not value["reason"]:
            raise InventoryError(f"reason is required for unkeyed operational row {value['id']}")
        return cls(
            id=value["id"],
            path=value["path"],
            name=value["name"],
            value=value["value"],
            klass=value["class"],
            perf_type=value["perfType"],
            level=value["level"],
            key=value["key"],
            reason=value["reason"],
            status=value["status"],
            owner=value["owner"],
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "path": self.path,
            "name": self.name,
            "value": self.value,
            "class": self.klass,
            "perfType": self.perf_type,
            "level": self.level,
            "key": self.key,
            "reason": self.reason,
            "status": self.status,
            "owner": self.owner,
        }


class ConfigurationInventory:
    """Versioned inventory with validation rules for scanned and registry rows."""

    def __init__(self, rows: list[InventoryRow]):
        self._rows = rows

    @classmethod
    def load(cls, path: Path) -> ConfigurationInventory:
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            raise InventoryError(f"cannot read inventory {path}: {error}") from error
        return cls.from_document(document)

    @classmethod
    def from_document(cls, document: Any) -> ConfigurationInventory:
        if not isinstance(document, dict) or set(document) != {"schemaVersion", "rows"}:
            raise InventoryError("inventory must contain exactly schemaVersion and rows")
        if document["schemaVersion"] != 1 or not isinstance(document["rows"], list):
            raise InventoryError("inventory schemaVersion must be 1 and rows must be an array")
        rows = [InventoryRow.from_dict(row) for row in document["rows"]]
        ids = [row.id for row in rows]
        if len(ids) != len(set(ids)):
            raise InventoryError("inventory row ids must be unique")
        return cls(rows)

    def rows(self) -> list[InventoryRow]:
        return list(self._rows)

    def heuristic_count(self) -> int:
        return sum(row.status == "heuristic" for row in self._rows)

    def check(
        self,
        scanned: list[ScannedConstant],
        *,
        registry_keys: set[str] | None = None,
        registry_metadata: dict[str, dict[str, str]] | None = None,
        previous_rows: list[InventoryRow] | None = None,
        evidence_sources: dict[str, str] | None = None,
        changed_paths: set[str] | None = None,
    ) -> list[str]:
        errors: list[str] = []
        rows_by_id = {row.id: row for row in self._rows}
        previous_by_id = {row.id: row for row in previous_rows or []}
        scanned_ids = {item.id for item in scanned}
        for item in scanned:
            row = rows_by_id.get(item.id)
            if row is None:
                errors.append(
                    f"unclassified {item.name} in {item.path}:{item.line}; add an inventory row"
                )
            elif row.value != item.value:
                errors.append(
                    f"inventory value for {item.name} in {item.path} is {row.value!r}; "
                    f"source is {item.value!r}; update the inventory"
                )
            elif row.path != item.path or row.name != item.name:
                errors.append(
                    f"inventory identity for {item.name} in {item.path} does not match its source"
                )
        for row in self._rows:
            if row.key is None and row.id not in scanned_ids:
                errors.append(f"stale inventory row {row.name} in {row.path}; remove or rescan it")
            if row.level == "L3":
                errors.append(f"L3 rows are not supported today: {row.name} in {row.path}")
            if (
                row.status == "heuristic"
                and previous_rows is not None
                and row.id not in previous_by_id
            ):
                errors.append(f"new row {row.name} in {row.path} must be reviewed before merging")
            if row.klass in {"A", "B", "D"} and row.key is None:
                if not row.reason or len(row.reason.strip()) < 16:
                    errors.append(f"{row.name} in {row.path} needs a concise behavior-based reason")
            if row.level == "L2":
                self._has_test_reference(row, evidence_sources, errors, "application")
            if row.klass == "X":
                self._has_test_reference(row, evidence_sources, errors, "digest")
            previous = previous_by_id.get(row.id)
            if previous and previous.klass != row.klass:
                if row.status != "reviewed" or row.reason == previous.reason:
                    errors.append(
                        f"class change for {row.name} in {row.path} needs review and a new reason"
                    )
            digest_value_changed = previous and previous.value != row.value and (
                row.klass == "X" or previous.klass == "X"
            )
            if digest_value_changed:
                self._has_test_reference(row, evidence_sources, errors, "digest")
                references = TEST_REFERENCE.findall(row.reason or "")
                if not any(path in (changed_paths or set()) for path, _ in references):
                    errors.append(
                        f"changed digest value {row.name} in {row.path} "
                        "requires an updated digest test"
                    )
        if previous_rows is not None and self.heuristic_count() > sum(
            row.status == "heuristic" for row in previous_rows
        ):
            errors.append(
                "heuristic rows increased: "
                f"{self.heuristic_count()} current vs "
                f"{sum(row.status == 'heuristic' for row in previous_rows)} previous"
            )
        if registry_keys is not None:
            keyed_rows = [row for row in self._rows if row.key is not None]
            rows_by_key = {row.key: row for row in keyed_rows}
            for key, count in Counter(row.key for row in keyed_rows).items():
                if count > 1:
                    errors.append(
                        f"runtime registry key {key} has {count} inventory rows; keep one"
                    )
            for key in sorted(registry_keys - set(rows_by_key)):
                errors.append(f"runtime registry key {key} has no inventory row")
            for key in sorted(set(rows_by_key) - registry_keys):
                errors.append(
                    f"inventory row {rows_by_key[key].name} references unknown registry key {key}"
                )
        if registry_metadata is not None:
            for row in (item for item in self._rows if item.key is not None):
                expected = registry_metadata.get(row.key)
                if expected and (
                    row.klass != expected["class"]
                    or row.perf_type != expected["perfType"]
                    or row.level != expected["level"]
                ):
                    errors.append(
                        f"inventory metadata for registry key {row.key} "
                        "differs from the runtime schema"
                    )
        return errors

    @staticmethod
    def _has_test_reference(
        row: InventoryRow,
        evidence_sources: dict[str, str] | None,
        errors: list[str],
        evidence_kind: str,
    ) -> bool:
        references = TEST_REFERENCE.findall(row.reason or "")
        if evidence_kind == "digest" and not re.search(
            r"digest|wire", row.reason or "", re.IGNORECASE
        ):
            errors.append(f"{row.name} in {row.path} needs digest or wire evidence in reason")
            return False
        if not references:
            errors.append(
                f"{row.name} in {row.path} needs a {evidence_kind} test reference in reason"
            )
            return False
        sources = evidence_sources or {}
        verified = False
        for path, name in references:
            source = sources.get(path)
            if source and re.search(rf"\bfn\s+{re.escape(name)}\b", source):
                verified = True
            else:
                errors.append(f"{row.name} references missing test {path}::{name}")
        return verified


def runtime_registry_keys(schema_path: Path = RUNTIME_SCHEMA_PATH) -> set[str]:
    return set(runtime_registry_entries(schema_path))


def runtime_registry_entries(schema_path: Path = RUNTIME_SCHEMA_PATH) -> dict[str, dict[str, str]]:
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    values = schema.get("properties", {}).get("values", {})
    entries: dict[str, dict[str, str]] = {}

    def visit(node: dict[str, Any], prefix: str = "") -> None:
        for name, value in node.get("properties", {}).items():
            path = f"{prefix}.{name}" if prefix else name
            if "x-flektor-mutability" in value:
                entries[path] = {
                    "class": value["x-flektor-class"],
                    "perfType": value["x-flektor-perf-type"],
                    "level": "L2" if value["x-flektor-level"] == "reloadable" else "L1",
                    "mutability": value["x-flektor-mutability"],
                }
            if isinstance(value, dict) and isinstance(value.get("properties"), dict):
                visit(value, path)

    visit(values)
    return entries
