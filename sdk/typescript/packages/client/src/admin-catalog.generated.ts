/** Generated from contracts/1.0.0/operations.json. Do not edit. */

export const ADMIN_PERMISSIONS = Object.freeze([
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
  "execution.terminate"
] as const);
export type AdminPermission = (typeof ADMIN_PERMISSIONS)[number];

export const ADMIN_ROLES = Object.freeze([
  "workflow_user",
  "tenant_operator",
  "migration_operator",
  "host_administrator"
] as const);
export type AdminRoleName = (typeof ADMIN_ROLES)[number];
export const ADMIN_ROLE_PERMISSIONS = Object.freeze({
  "workflow_user": Object.freeze(["workflow.start", "workflow.read", "workflow.control"]),
  "tenant_operator": Object.freeze(["host.status.read", "host.admission.control", "registry.tag.move", "registry.version.disable", "ingress.reprocess", "deployment.read", "deployment.rollout"]),
  "migration_operator": Object.freeze(["execution.migrate.apply", "execution.migrate.plan", "execution.migrate.read", "execution.repin"]),
  "host_administrator": Object.freeze(["config.apply", "credential.rotate", "deployment.read", "deployment.rollout", "egress.control", "execution.migrate.apply", "execution.migrate.read", "execution.repin", "host.admission.control", "host.drain", "host.organization.offboard", "host.quota.configure", "host.status.read", "ingress.reprocess", "plugin.activate", "plugin.retire", "execution.bulk", "execution.terminate", "registry.tag.move", "registry.version.disable", "registry.versions.read", "schedule.backfill", "schedule.control", "worker.drain"])
} as const);

export const HOST_ADMIN_OPERATIONS = Object.freeze([
  { name: "host.admin_receipt.read", permission: "host.status.read", stability: "stable", changeClass: "read_only", rollback: "not_applicable", auditPolicy: "best_effort", nature: ["remote"] },
  { name: "host.admission.pause", permission: "host.admission.control", stability: "stable", changeClass: "reversible_containment", rollback: "resume_admission", auditPolicy: "best_effort", nature: ["local", "remote"] },
  { name: "host.admission.resume", permission: "host.admission.control", stability: "stable", changeClass: "reversible_containment", rollback: "pause_admission", auditPolicy: "best_effort", nature: ["local", "remote"] },
  { name: "host.config.apply", permission: "config.apply", stability: "experimental", changeClass: "reversible_containment", rollback: "rollback_config", auditPolicy: "required", nature: ["local", "remote"] },
  { name: "host.config.rollback", permission: "config.apply", stability: "experimental", changeClass: "reversible_containment", rollback: "apply_config", auditPolicy: "required", nature: ["local", "remote"] },
  { name: "host.quota.set", permission: "host.quota.configure", stability: "experimental", changeClass: "registry", rollback: "not_applicable", auditPolicy: "required", nature: ["local", "remote"] },
  { name: "host.usage.read", permission: "host.status.read", stability: "experimental", changeClass: "read_only", rollback: "not_applicable", auditPolicy: "best_effort", nature: ["remote"] },
  { name: "host.organization.offboard.preview", permission: "host.organization.offboard", stability: "experimental", changeClass: "destructive", rollback: "not_applicable", auditPolicy: "required", nature: ["remote"] },
  { name: "host.organization.offboard.apply", permission: "host.organization.offboard", stability: "experimental", changeClass: "destructive", rollback: "not_applicable", auditPolicy: "required", nature: ["remote"] },
  { name: "host.organization.offboard.receipt.read", permission: "host.organization.offboard", stability: "experimental", changeClass: "read_only", rollback: "not_applicable", auditPolicy: "required", nature: ["remote"] },
  { name: "host.credential.session.revoke", permission: "credential.rotate", stability: "experimental", changeClass: "reversible_containment", rollback: "not_applicable", auditPolicy: "required", nature: ["remote"] },
  { name: "host.credential.token.set_accepted", permission: "credential.rotate", stability: "experimental", changeClass: "reversible_containment", rollback: "set_accepted_tokens", auditPolicy: "required", nature: ["local", "remote"] },
  { name: "host.deployment.build.set_state", permission: "deployment.rollout", stability: "experimental", changeClass: "registry", rollback: "not_applicable", auditPolicy: "required", nature: ["remote"] },
  { name: "host.deployment.read", permission: "deployment.read", stability: "stable", changeClass: "read_only", rollback: "not_applicable", auditPolicy: "best_effort", nature: ["remote"] },
  { name: "host.deployment.rollout.set_policy", permission: "deployment.rollout", stability: "stable", changeClass: "registry", rollback: "not_applicable", auditPolicy: "required", nature: ["remote"] },
  { name: "host.drain", permission: "host.drain", stability: "stable", changeClass: "reversible_containment", rollback: "resume_admission", auditPolicy: "best_effort", nature: ["local", "remote"] },
  { name: "host.egress.policy.apply", permission: "egress.control", stability: "experimental", changeClass: "reversible_containment", rollback: "apply_previous_policy", auditPolicy: "required", nature: ["local", "remote"] },
  { name: "host.egress.policy.read", permission: "host.status.read", stability: "experimental", changeClass: "read_only", rollback: "not_applicable", auditPolicy: "best_effort", nature: ["local", "remote"] },
  { name: "host.operators.allow_set.read", permission: "host.status.read", stability: "experimental", changeClass: "read_only", rollback: "not_applicable", auditPolicy: "best_effort", nature: ["local", "remote"] },
  { name: "host.operators.allow", permission: "plugin.activate", stability: "experimental", changeClass: "registry", rollback: "not_applicable", auditPolicy: "required", nature: ["local", "remote"] },
  { name: "host.ingress.quarantine.list", permission: "ingress.reprocess", stability: "experimental", changeClass: "read_only", rollback: "not_applicable", auditPolicy: "best_effort", nature: ["remote"] },
  { name: "host.ingress.quarantine.reprocess", permission: "ingress.reprocess", stability: "experimental", changeClass: "reversible_containment", rollback: "not_applicable", auditPolicy: "required", nature: ["remote"] },
  { name: "host.schedule.backfill", permission: "schedule.backfill", stability: "experimental", changeClass: "reversible_containment", rollback: "not_applicable", auditPolicy: "required", nature: ["remote"] },
  { name: "host.schedule.trigger", permission: "schedule.control", stability: "experimental", changeClass: "reversible_containment", rollback: "not_applicable", auditPolicy: "required", nature: ["remote"] },
  { name: "host.status", permission: "host.status.read", stability: "stable", changeClass: "read_only", rollback: "not_applicable", auditPolicy: "best_effort", nature: ["remote"] },
  { name: "host.workers.list", permission: "host.status.read", stability: "experimental", changeClass: "read_only", rollback: "not_applicable", auditPolicy: "best_effort", nature: ["remote"] },
  { name: "host.workflow.tag.move", permission: "registry.tag.move", stability: "stable", changeClass: "registry", rollback: "restore_previous_tag", auditPolicy: "required", nature: ["remote"] },
  { name: "host.workflow.tag_history.read", permission: "host.status.read", stability: "stable", changeClass: "read_only", rollback: "not_applicable", auditPolicy: "best_effort", nature: ["remote"] },
  { name: "host.workflow.version.disable", permission: "registry.version.disable", stability: "experimental", changeClass: "reversible_containment", rollback: "enable_version", auditPolicy: "best_effort", nature: ["remote"] },
  { name: "host.workflow.version.enable", permission: "registry.version.disable", stability: "experimental", changeClass: "registry", rollback: "disable_version", auditPolicy: "best_effort", nature: ["remote"] },
  { name: "host.workflow.versions.read", permission: "registry.versions.read", stability: "stable", changeClass: "read_only", rollback: "not_applicable", auditPolicy: "best_effort", nature: ["remote"] },
  { name: "host.execution.migration.apply", permission: "execution.migrate.apply", stability: "experimental", changeClass: "registry", rollback: "not_applicable", auditPolicy: "required", nature: ["remote"] },
  { name: "host.execution.pins.repin", permission: "execution.repin", stability: "experimental", changeClass: "registry", rollback: "not_applicable", auditPolicy: "required", nature: ["remote"] },
  { name: "host.execution.migration.receipt.read", permission: "execution.migrate.read", stability: "experimental", changeClass: "read_only", rollback: "not_applicable", auditPolicy: "best_effort", nature: ["remote"] },
  { name: "host.execution.migration.plan", permission: "execution.migrate.plan", stability: "experimental", changeClass: "read_only", rollback: "not_applicable", auditPolicy: "best_effort", nature: ["remote"] }
] as const);
export type HostAdminOperation = (typeof HOST_ADMIN_OPERATIONS)[number];
