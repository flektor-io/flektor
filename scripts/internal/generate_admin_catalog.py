#!/usr/bin/env python3
"""Generate Host Admin permission and operation catalogs for the active SDKs."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "contracts/1.0.0/operations.json"


class AdminCatalogGenerator:
    def __init__(self, source: Path = SOURCE) -> None:
        self.source = source

    def catalog(self) -> dict[str, Any]:
        catalog = json.loads(self.source.read_text(encoding="utf-8"))
        permissions = catalog.get("adminPermissions")
        workflow_permissions = catalog.get("workflowPermissions")
        roles = catalog.get("adminRoles")
        operations = catalog.get("hostAdminOperations")
        if (
            not isinstance(permissions, list)
            or not isinstance(workflow_permissions, list)
            or not isinstance(roles, list)
            or not isinstance(operations, list)
        ):
            raise ValueError("operations.json must define the Host Admin catalog")
        permission_names = [entry["name"] for entry in permissions]
        operation_names = [entry["name"] for entry in operations]
        role_names = [entry["name"] for entry in roles]
        if len(permission_names) != len(set(permission_names)):
            raise ValueError("admin permission names must be unique")
        if len(operation_names) != len(set(operation_names)):
            raise ValueError("Host Admin operation names must be unique")
        if len(role_names) != len(set(role_names)):
            raise ValueError("admin role names must be unique")
        known_permissions = set(permission_names) | set(workflow_permissions)
        if any(
            permission not in known_permissions
            for role in roles
            for permission in role["permissions"]
        ):
            raise ValueError("admin role references an unknown permission")
        if set(role_names) != {
            "workflow_user",
            "tenant_operator",
            "migration_operator",
            "host_administrator",
        }:
            raise ValueError("operations.json must define the fixed admin roles")
        expected_role_permissions = {
            "workflow_user": set(workflow_permissions),
            "tenant_operator": {
                "host.status.read",
                "host.admission.control",
                "registry.tag.move",
                "registry.version.disable",
                "ingress.reprocess",
                "deployment.read",
                "deployment.rollout",
            },
            "migration_operator": {
                "execution.migrate.plan",
                "execution.migrate.apply",
                "execution.migrate.read",
                "execution.repin",
            },
            "host_administrator": set(permission_names) - {"execution.migrate.plan"},
        }
        if set(workflow_permissions) != {
            "workflow.start",
            "workflow.read",
            "workflow.control",
        } or any(
            set(role["permissions"]) != expected_role_permissions[role["name"]]
            for role in roles
        ):
            raise ValueError("operations.json must preserve the fixed role permission sets")
        if any(entry["permission"] not in permission_names for entry in operations):
            raise ValueError("Host Admin operation references an unknown permission")
        if any(
            entry["stability"] not in {"stable", "experimental"}
            or not isinstance(entry.get("nature"), list)
            or not entry["nature"]
            or len(entry["nature"]) != len(set(entry["nature"]))
            or not set(entry["nature"]) <= {"local", "remote", "external"}
            for entry in operations
        ):
            raise ValueError("Host Admin operations need stability and nature metadata")
        return catalog

    @staticmethod
    def authorization_variant(value: str) -> str:
        return "".join(part.capitalize() for part in re.split(r"[._-]+", value))

    @staticmethod
    def rust_role_variant(value: str) -> str:
        return {
            "workflow_user": "WorkflowUser",
            "tenant_operator": "TenantOperator",
            "migration_operator": "MigrationOperator",
            "host_administrator": "HostAdministrator",
        }[value]

    def typescript(self, catalog: dict[str, Any]) -> str:
        permissions = ",\n".join(
            f"  {json.dumps(entry['name'])}" for entry in catalog["adminPermissions"]
        )
        roles = ",\n".join(
            f"  {json.dumps(entry['name'])}" for entry in catalog["adminRoles"]
        )
        role_permissions = ",\n".join(
            f"  {json.dumps(entry['name'])}: Object.freeze([{', '.join(json.dumps(permission) for permission in entry['permissions'])}])"
            for entry in catalog["adminRoles"]
        )
        operations = ",\n".join(
            "  { "
            + ", ".join(
                f"{key}: {json.dumps(entry[key])}"
                for key in ("name", "permission", "stability", "changeClass", "rollback", "auditPolicy", "nature")
            )
            + " }"
            for entry in catalog["hostAdminOperations"]
        )
        return (
            "/** Generated from contracts/1.0.0/operations.json. Do not edit. */\n\n"
            f"export const ADMIN_PERMISSIONS = Object.freeze([\n{permissions}\n] as const);\n"
            "export type AdminPermission = (typeof ADMIN_PERMISSIONS)[number];\n\n"
            f"export const ADMIN_ROLES = Object.freeze([\n{roles}\n] as const);\n"
            "export type AdminRoleName = (typeof ADMIN_ROLES)[number];\n"
            f"export const ADMIN_ROLE_PERMISSIONS = Object.freeze({{\n{role_permissions}\n}} as const);\n\n"
            f"export const HOST_ADMIN_OPERATIONS = Object.freeze([\n{operations}\n] as const);\n"
            "export type HostAdminOperation = (typeof HOST_ADMIN_OPERATIONS)[number];\n"
        )

    def rust(self, catalog: dict[str, Any]) -> str:
        roles = catalog["adminRoles"]
        variants = {entry["name"]: self.rust_role_variant(entry["name"]) for entry in roles}
        role_descriptions = {
            "workflow_user": "Starts, reads, and controls workflows within the caller's scope.",
            "tenant_operator": "Operates tenant-scoped Host, registry, ingress, and deployment controls.",
            "migration_operator": "Plans and applies execution migrations and repinning operations.",
            "host_administrator": "Administers Host configuration, operations, and lifecycle controls.",
        }
        role_variants = "\n".join(
            f"    /// {role_descriptions[entry['name']]}\n    {variants[entry['name']]},"
            for entry in roles
        )
        role_values = ", ".join(f"Self::{variant}" for variant in variants.values())
        role_names = ",\n".join(f"    {json.dumps(entry['name'])}" for entry in roles)
        role_name_match = "\n".join(
            f"            Self::{variants[entry['name']]} => {json.dumps(entry['name'])},"
            for entry in roles
        )
        role_permission_match = "\n".join(
            f"            Self::{variants[entry['name']]} => &["
            + ", ".join(
                f"AuthorizationPermission::{self.authorization_variant(permission)}"
                for permission in entry["permissions"]
            )
            + "],"
            for entry in roles
        )
        permission_names = ",\n".join(
            f"    {json.dumps(entry['name'])}" for entry in catalog["adminPermissions"]
        )
        role_permission_rows = ",\n".join(
            f"    ({json.dumps(entry['name'])}, &["
            + ", ".join(json.dumps(permission) for permission in entry["permissions"])
            + "])"
            for entry in roles
        )
        operation_rows = ",\n".join(
            "    HostAdminOperationDescriptor {\n"
            f"        name: {json.dumps(entry['name'])},\n"
            "        permission: AuthorizationPermission::"
            + self.authorization_variant(entry["permission"])
            + ",\n"
            f"        stability: {json.dumps(entry['stability'])},\n"
            f"        change_class: {json.dumps(entry['changeClass'])},\n"
            f"        rollback: {json.dumps(entry['rollback'])},\n"
            f"        audit_policy: {json.dumps(entry['auditPolicy'])},\n"
            "        nature: &["
            + ", ".join(json.dumps(item) for item in entry["nature"])
            + "],\n    }"
            for entry in catalog["hostAdminOperations"]
        )
        return (
            "use serde::{Deserialize, Serialize};\n\n"
            "use super::AuthorizationPermission;\n\n"
            "#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]\n"
            "#[serde(rename_all = \"snake_case\")]\n"
            "/// Built-in role whose permissions are enforced by Host authorization.\n"
            "pub enum AdminRole {\n"
            f"{role_variants}\n"
            "}\n\n"
            "impl AdminRole {\n"
            "    /// All built-in roles in stable catalog order.\n"
            f"    pub const ALL: [Self; {len(roles)}] = [{role_values}];\n\n"
            "    /// Returns the stable snake_case role name.\n"
            "    pub const fn as_str(self) -> &'static str {\n"
            "        match self {\n"
            f"{role_name_match}\n"
            "        }\n"
            "    }\n\n"
            "    /// Returns the permissions granted by this built-in role.\n"
            "    pub const fn permissions(self) -> &'static [AuthorizationPermission] {\n"
            "        match self {\n"
            f"{role_permission_match}\n"
            "        }\n"
            "    }\n"
            "}\n\n"
            "/// Stable names for built-in Host Admin roles.\n"
            f"pub const ADMIN_ROLE_NAMES: [&str; {len(roles)}] = [\n{role_names}\n];\n\n"
            "/// Stable permission identifiers in the Host Admin catalog.\n"
            f"pub const ADMIN_PERMISSION_NAMES: [&str; {len(catalog['adminPermissions'])}] = [\n{permission_names}\n];\n\n"
            "/// Permission identifiers granted to each role, in stable role order.\n"
            "pub const ADMIN_ROLE_PERMISSIONS: [(&str, &[&str]); "
            f"{len(roles)}] = [\n{role_permission_rows}\n];\n\n"
            "#[derive(Clone, Copy, Debug, PartialEq, Eq)]\n"
            "/// Describes one versioned Host Admin operation.\n"
            "pub struct HostAdminOperationDescriptor {\n"
            "    /// Stable operation identifier.\n"
            "    pub name: &'static str,\n"
            "    /// Permission required to invoke the operation.\n"
            "    pub permission: AuthorizationPermission,\n"
            "    /// Release stability classification.\n"
            "    pub stability: &'static str,\n"
            "    /// Change class used for compatibility review.\n"
            "    pub change_class: &'static str,\n"
            "    /// Rollback behavior documented for the operation.\n"
            "    pub rollback: &'static str,\n"
            "    /// Audit policy applied when the operation runs.\n"
            "    pub audit_policy: &'static str,\n"
            "    /// Execution locations required by the operation.\n"
            "    pub nature: &'static [&'static str],\n"
            "}\n\n"
            "/// Host Admin operations and their versioned authorization metadata.\n"
            "pub const HOST_ADMIN_OPERATIONS: [HostAdminOperationDescriptor; "
            f"{len(catalog['hostAdminOperations'])}] = [\n{operation_rows}\n];\n"
        )

    def outputs(self, catalog: dict[str, Any]) -> dict[Path, str]:
        outputs = {
            ROOT / "engine/host-api/src/ports/admin_roles_generated.rs": self.rust(catalog),
            ROOT / "sdk/typescript/packages/client/src/admin-catalog.generated.ts": self.typescript(catalog),
        }
        rust_output = ROOT / "engine/host-api/src/ports/admin_roles_generated.rs"
        outputs[rust_output] = subprocess.run(
            ["rustfmt", "--edition", "2024"],
            input=outputs[rust_output],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        return outputs

    def run(self, check: bool) -> None:
        catalog = self.catalog()
        outputs = self.outputs(catalog)
        stale = [path for path, content in outputs.items() if not path.exists() or path.read_text(encoding="utf-8") != content]
        if check:
            if stale:
                raise ValueError("admin catalog artifacts are stale: " + ", ".join(str(path.relative_to(ROOT)) for path in stale))
            return
        for path, content in outputs.items():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--write", action="store_true")
    modes.add_argument("--check", action="store_true")
    arguments = parser.parse_args()
    try:
        AdminCatalogGenerator().run(arguments.check)
    except (OSError, ValueError, KeyError, json.JSONDecodeError) as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
