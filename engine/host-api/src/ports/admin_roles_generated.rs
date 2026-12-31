use serde::{Deserialize, Serialize};

use super::AuthorizationPermission;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Built-in role whose permissions are enforced by Host authorization.
pub enum AdminRole {
    /// Starts, reads, and controls workflows within the caller's scope.
    WorkflowUser,
    /// Operates tenant-scoped Host, registry, ingress, and deployment controls.
    TenantOperator,
    /// Plans and applies execution migrations and repinning operations.
    MigrationOperator,
    /// Administers Host configuration, operations, and lifecycle controls.
    HostAdministrator,
}

impl AdminRole {
    /// All built-in roles in stable catalog order.
    pub const ALL: [Self; 4] = [
        Self::WorkflowUser,
        Self::TenantOperator,
        Self::MigrationOperator,
        Self::HostAdministrator,
    ];

    /// Returns the stable snake_case role name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WorkflowUser => "workflow_user",
            Self::TenantOperator => "tenant_operator",
            Self::MigrationOperator => "migration_operator",
            Self::HostAdministrator => "host_administrator",
        }
    }

    /// Returns the permissions granted by this built-in role.
    pub const fn permissions(self) -> &'static [AuthorizationPermission] {
        match self {
            Self::WorkflowUser => &[
                AuthorizationPermission::WorkflowStart,
                AuthorizationPermission::WorkflowRead,
                AuthorizationPermission::WorkflowControl,
            ],
            Self::TenantOperator => &[
                AuthorizationPermission::HostStatusRead,
                AuthorizationPermission::HostAdmissionControl,
                AuthorizationPermission::RegistryTagMove,
                AuthorizationPermission::RegistryVersionDisable,
                AuthorizationPermission::IngressReprocess,
                AuthorizationPermission::DeploymentRead,
                AuthorizationPermission::DeploymentRollout,
            ],
            Self::MigrationOperator => &[
                AuthorizationPermission::ExecutionMigrateApply,
                AuthorizationPermission::ExecutionMigratePlan,
                AuthorizationPermission::ExecutionMigrateRead,
                AuthorizationPermission::ExecutionRepin,
            ],
            Self::HostAdministrator => &[
                AuthorizationPermission::ConfigApply,
                AuthorizationPermission::CredentialRotate,
                AuthorizationPermission::DeploymentRead,
                AuthorizationPermission::DeploymentRollout,
                AuthorizationPermission::EgressControl,
                AuthorizationPermission::ExecutionMigrateApply,
                AuthorizationPermission::ExecutionMigrateRead,
                AuthorizationPermission::ExecutionRepin,
                AuthorizationPermission::HostAdmissionControl,
                AuthorizationPermission::HostDrain,
                AuthorizationPermission::HostOrganizationOffboard,
                AuthorizationPermission::HostQuotaConfigure,
                AuthorizationPermission::HostStatusRead,
                AuthorizationPermission::IngressReprocess,
                AuthorizationPermission::PluginActivate,
                AuthorizationPermission::PluginRetire,
                AuthorizationPermission::ExecutionBulk,
                AuthorizationPermission::ExecutionTerminate,
                AuthorizationPermission::RegistryTagMove,
                AuthorizationPermission::RegistryVersionDisable,
                AuthorizationPermission::RegistryVersionsRead,
                AuthorizationPermission::ScheduleBackfill,
                AuthorizationPermission::ScheduleControl,
                AuthorizationPermission::WorkerDrain,
            ],
        }
    }
}

/// Stable names for built-in Host Admin roles.
pub const ADMIN_ROLE_NAMES: [&str; 4] = [
    "workflow_user",
    "tenant_operator",
    "migration_operator",
    "host_administrator",
];

/// Stable permission identifiers in the Host Admin catalog.
pub const ADMIN_PERMISSION_NAMES: [&str; 25] = [
    "host.status.read",
    "host.admission.control",
    "host.drain",
    "host.quota.configure",
    "host.organization.offboard",
    "config.apply",
    "registry.tag.move",
    "registry.version.disable",
    "registry.versions.read",
    "worker.drain",
    "plugin.activate",
    "plugin.retire",
    "credential.rotate",
    "egress.control",
    "schedule.control",
    "schedule.backfill",
    "ingress.reprocess",
    "deployment.read",
    "deployment.rollout",
    "execution.migrate.plan",
    "execution.migrate.apply",
    "execution.migrate.read",
    "execution.repin",
    "execution.bulk",
    "execution.terminate",
];

/// Permission identifiers granted to each role, in stable role order.
pub const ADMIN_ROLE_PERMISSIONS: [(&str, &[&str]); 4] = [
    (
        "workflow_user",
        &["workflow.start", "workflow.read", "workflow.control"],
    ),
    (
        "tenant_operator",
        &[
            "host.status.read",
            "host.admission.control",
            "registry.tag.move",
            "registry.version.disable",
            "ingress.reprocess",
            "deployment.read",
            "deployment.rollout",
        ],
    ),
    (
        "migration_operator",
        &[
            "execution.migrate.apply",
            "execution.migrate.plan",
            "execution.migrate.read",
            "execution.repin",
        ],
    ),
    (
        "host_administrator",
        &[
            "config.apply",
            "credential.rotate",
            "deployment.read",
            "deployment.rollout",
            "egress.control",
            "execution.migrate.apply",
            "execution.migrate.read",
            "execution.repin",
            "host.admission.control",
            "host.drain",
            "host.organization.offboard",
            "host.quota.configure",
            "host.status.read",
            "ingress.reprocess",
            "plugin.activate",
            "plugin.retire",
            "execution.bulk",
            "execution.terminate",
            "registry.tag.move",
            "registry.version.disable",
            "registry.versions.read",
            "schedule.backfill",
            "schedule.control",
            "worker.drain",
        ],
    ),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Describes one versioned Host Admin operation.
pub struct HostAdminOperationDescriptor {
    /// Stable operation identifier.
    pub name: &'static str,
    /// Permission required to invoke the operation.
    pub permission: AuthorizationPermission,
    /// Release stability classification.
    pub stability: &'static str,
    /// Change class used for compatibility review.
    pub change_class: &'static str,
    /// Rollback behavior documented for the operation.
    pub rollback: &'static str,
    /// Audit policy applied when the operation runs.
    pub audit_policy: &'static str,
    /// Execution locations required by the operation.
    pub nature: &'static [&'static str],
}

/// Host Admin operations and their versioned authorization metadata.
pub const HOST_ADMIN_OPERATIONS: [HostAdminOperationDescriptor; 35] = [
    HostAdminOperationDescriptor {
        name: "host.admin_receipt.read",
        permission: AuthorizationPermission::HostStatusRead,
        stability: "stable",
        change_class: "read_only",
        rollback: "not_applicable",
        audit_policy: "best_effort",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.admission.pause",
        permission: AuthorizationPermission::HostAdmissionControl,
        stability: "stable",
        change_class: "reversible_containment",
        rollback: "resume_admission",
        audit_policy: "best_effort",
        nature: &["local", "remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.admission.resume",
        permission: AuthorizationPermission::HostAdmissionControl,
        stability: "stable",
        change_class: "reversible_containment",
        rollback: "pause_admission",
        audit_policy: "best_effort",
        nature: &["local", "remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.config.apply",
        permission: AuthorizationPermission::ConfigApply,
        stability: "experimental",
        change_class: "reversible_containment",
        rollback: "rollback_config",
        audit_policy: "required",
        nature: &["local", "remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.config.rollback",
        permission: AuthorizationPermission::ConfigApply,
        stability: "experimental",
        change_class: "reversible_containment",
        rollback: "apply_config",
        audit_policy: "required",
        nature: &["local", "remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.quota.set",
        permission: AuthorizationPermission::HostQuotaConfigure,
        stability: "experimental",
        change_class: "registry",
        rollback: "not_applicable",
        audit_policy: "required",
        nature: &["local", "remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.usage.read",
        permission: AuthorizationPermission::HostStatusRead,
        stability: "experimental",
        change_class: "read_only",
        rollback: "not_applicable",
        audit_policy: "best_effort",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.organization.offboard.preview",
        permission: AuthorizationPermission::HostOrganizationOffboard,
        stability: "experimental",
        change_class: "destructive",
        rollback: "not_applicable",
        audit_policy: "required",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.organization.offboard.apply",
        permission: AuthorizationPermission::HostOrganizationOffboard,
        stability: "experimental",
        change_class: "destructive",
        rollback: "not_applicable",
        audit_policy: "required",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.organization.offboard.receipt.read",
        permission: AuthorizationPermission::HostOrganizationOffboard,
        stability: "experimental",
        change_class: "read_only",
        rollback: "not_applicable",
        audit_policy: "required",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.credential.session.revoke",
        permission: AuthorizationPermission::CredentialRotate,
        stability: "experimental",
        change_class: "reversible_containment",
        rollback: "not_applicable",
        audit_policy: "required",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.credential.token.set_accepted",
        permission: AuthorizationPermission::CredentialRotate,
        stability: "experimental",
        change_class: "reversible_containment",
        rollback: "set_accepted_tokens",
        audit_policy: "required",
        nature: &["local", "remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.deployment.build.set_state",
        permission: AuthorizationPermission::DeploymentRollout,
        stability: "experimental",
        change_class: "registry",
        rollback: "not_applicable",
        audit_policy: "required",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.deployment.read",
        permission: AuthorizationPermission::DeploymentRead,
        stability: "stable",
        change_class: "read_only",
        rollback: "not_applicable",
        audit_policy: "best_effort",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.deployment.rollout.set_policy",
        permission: AuthorizationPermission::DeploymentRollout,
        stability: "stable",
        change_class: "registry",
        rollback: "not_applicable",
        audit_policy: "required",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.drain",
        permission: AuthorizationPermission::HostDrain,
        stability: "stable",
        change_class: "reversible_containment",
        rollback: "resume_admission",
        audit_policy: "best_effort",
        nature: &["local", "remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.egress.policy.apply",
        permission: AuthorizationPermission::EgressControl,
        stability: "experimental",
        change_class: "reversible_containment",
        rollback: "apply_previous_policy",
        audit_policy: "required",
        nature: &["local", "remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.egress.policy.read",
        permission: AuthorizationPermission::HostStatusRead,
        stability: "experimental",
        change_class: "read_only",
        rollback: "not_applicable",
        audit_policy: "best_effort",
        nature: &["local", "remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.operators.allow_set.read",
        permission: AuthorizationPermission::HostStatusRead,
        stability: "experimental",
        change_class: "read_only",
        rollback: "not_applicable",
        audit_policy: "best_effort",
        nature: &["local", "remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.operators.allow",
        permission: AuthorizationPermission::PluginActivate,
        stability: "experimental",
        change_class: "registry",
        rollback: "not_applicable",
        audit_policy: "required",
        nature: &["local", "remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.ingress.quarantine.list",
        permission: AuthorizationPermission::IngressReprocess,
        stability: "experimental",
        change_class: "read_only",
        rollback: "not_applicable",
        audit_policy: "best_effort",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.ingress.quarantine.reprocess",
        permission: AuthorizationPermission::IngressReprocess,
        stability: "experimental",
        change_class: "reversible_containment",
        rollback: "not_applicable",
        audit_policy: "required",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.schedule.backfill",
        permission: AuthorizationPermission::ScheduleBackfill,
        stability: "experimental",
        change_class: "reversible_containment",
        rollback: "not_applicable",
        audit_policy: "required",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.schedule.trigger",
        permission: AuthorizationPermission::ScheduleControl,
        stability: "experimental",
        change_class: "reversible_containment",
        rollback: "not_applicable",
        audit_policy: "required",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.status",
        permission: AuthorizationPermission::HostStatusRead,
        stability: "stable",
        change_class: "read_only",
        rollback: "not_applicable",
        audit_policy: "best_effort",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.workers.list",
        permission: AuthorizationPermission::HostStatusRead,
        stability: "experimental",
        change_class: "read_only",
        rollback: "not_applicable",
        audit_policy: "best_effort",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.workflow.tag.move",
        permission: AuthorizationPermission::RegistryTagMove,
        stability: "stable",
        change_class: "registry",
        rollback: "restore_previous_tag",
        audit_policy: "required",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.workflow.tag_history.read",
        permission: AuthorizationPermission::HostStatusRead,
        stability: "stable",
        change_class: "read_only",
        rollback: "not_applicable",
        audit_policy: "best_effort",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.workflow.version.disable",
        permission: AuthorizationPermission::RegistryVersionDisable,
        stability: "experimental",
        change_class: "reversible_containment",
        rollback: "enable_version",
        audit_policy: "best_effort",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.workflow.version.enable",
        permission: AuthorizationPermission::RegistryVersionDisable,
        stability: "experimental",
        change_class: "registry",
        rollback: "disable_version",
        audit_policy: "best_effort",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.workflow.versions.read",
        permission: AuthorizationPermission::RegistryVersionsRead,
        stability: "stable",
        change_class: "read_only",
        rollback: "not_applicable",
        audit_policy: "best_effort",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.execution.migration.apply",
        permission: AuthorizationPermission::ExecutionMigrateApply,
        stability: "experimental",
        change_class: "registry",
        rollback: "not_applicable",
        audit_policy: "required",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.execution.pins.repin",
        permission: AuthorizationPermission::ExecutionRepin,
        stability: "experimental",
        change_class: "registry",
        rollback: "not_applicable",
        audit_policy: "required",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.execution.migration.receipt.read",
        permission: AuthorizationPermission::ExecutionMigrateRead,
        stability: "experimental",
        change_class: "read_only",
        rollback: "not_applicable",
        audit_policy: "best_effort",
        nature: &["remote"],
    },
    HostAdminOperationDescriptor {
        name: "host.execution.migration.plan",
        permission: AuthorizationPermission::ExecutionMigratePlan,
        stability: "experimental",
        change_class: "read_only",
        rollback: "not_applicable",
        audit_policy: "best_effort",
        nature: &["remote"],
    },
];
