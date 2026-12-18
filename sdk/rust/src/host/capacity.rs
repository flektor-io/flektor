#[cfg(target_os = "linux")]
use std::fs;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::core_runtime::internal::{
    EngineRuntimeConfig, MAX_RUNTIME_CACHE_CAPACITY, MAX_RUNTIME_WORKER_CONCURRENCY,
};
use crate::host::config::HostConfigError;

const POISSON_P999_SIGMAS: f64 = 3.09;
const FILE_DESCRIPTOR_MARGIN: f64 = 32.0;
const MIN_CLAIM_RENEWAL_MS: u64 = 10;

/// Startup behavior when a declared load estimate produces a warning.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum CapacityEnforcement {
    #[default]
    /// Keep startup findings visible as warnings while allowing startup to continue.
    Warn,
    /// Treat warning findings as startup blockers.
    Fail,
}

/// Workload class used to decide whether worker concurrency needs a blocking-load check.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum CapacityServiceKind {
    /// Work whose service time is dominated by blocking waits.
    Blocking,
    /// Timer-driven work with externally determined completion time.
    Timer,
    /// CPU-bound work that consumes an execution slot while processing.
    Cpu,
    /// Workload combining blocking, timer, or CPU-bound behavior.
    Mixed,
}

/// Optional, declarative workload estimate checked during Host startup.
///
/// The checker uses `mean_service_ms` for Little's Law sizing. `std_service_ms` remains part of
/// the shared workload description and is validated, but is not used by the startup formulas.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct CapacityProfile {
    /// Expected mean number of activation starts per second.
    pub expected_starts_per_second: f64,
    /// Mean service duration used for Little's Law worker sizing.
    pub mean_service_ms: f64,
    /// Standard deviation of service duration, validated but not used by startup formulas.
    pub std_service_ms: f64,
    /// Workload class used to select capacity checks.
    pub service_kind: CapacityServiceKind,
    /// Optional memory ceiling for estimated in-flight work, in mebibytes.
    pub memory_budget_mib: Option<u64>,
    #[serde(default)]
    /// Optional estimated bytes retained for each in-flight activation.
    pub bytes_per_inflight: Option<u64>,
    #[serde(default)]
    /// Optional p99.9 activation start delay used for queue capacity estimates.
    pub start_delay_p999_ms: Option<u64>,
    #[serde(default)]
    /// Policy applied to warning-level startup findings.
    pub enforcement: CapacityEnforcement,
}

impl CapacityProfile {
    pub(crate) fn validate(&self) -> Result<(), HostConfigError> {
        let valid = self.expected_starts_per_second.is_finite()
            && self.expected_starts_per_second > 0.0
            && self.mean_service_ms.is_finite()
            && self.mean_service_ms > 0.0
            && self.std_service_ms.is_finite()
            && self.std_service_ms >= 0.0
            && self.memory_budget_mib.is_none_or(|value| value > 0)
            && self.bytes_per_inflight.is_none_or(|value| value > 0)
            && self.start_delay_p999_ms.is_none_or(|value| value > 0)
            && (self.expected_starts_per_second * (self.mean_service_ms / 1_000.0)).is_finite();
        if valid {
            Ok(())
        } else {
            Err(HostConfigError::invalid("hostConfig.capacity"))
        }
    }

    pub(crate) fn enforcement(&self) -> CapacityEnforcement {
        self.enforcement
    }
}

/// Whether a startup finding is informational, a warning, or a structural error.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum CapacityFindingSeverity {
    /// The configuration violates a structural capacity invariant.
    Error,
    /// The estimate indicates a likely capacity shortfall.
    Warning,
    /// The estimate provides informational guidance.
    Info,
}

/// Safe description of a capacity rule result; contains rule and option paths, never values.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct CapacityFinding {
    /// Stable identifier of the capacity rule that produced the finding.
    pub rule: String,
    /// Configuration paths relevant to the finding.
    pub keys: Vec<String>,
    /// Safe, value-free explanation of the finding.
    pub message: String,
    /// Whether the finding blocks startup under the selected policy.
    pub severity: CapacityFindingSeverity,
}

impl CapacityFinding {
    fn new(
        rule: &'static str,
        keys: &[&'static str],
        message: &'static str,
        severity: CapacityFindingSeverity,
    ) -> Self {
        Self {
            rule: rule.to_owned(),
            keys: keys.iter().map(|key| (*key).to_owned()).collect(),
            message: message.to_owned(),
            severity,
        }
    }

    pub(crate) fn blocks_startup(&self, enforcement: CapacityEnforcement) -> bool {
        match self.severity {
            CapacityFindingSeverity::Error => true,
            CapacityFindingSeverity::Warning => enforcement == CapacityEnforcement::Fail,
            CapacityFindingSeverity::Info => false,
        }
    }

    /// Returns the finding in its stable JSON representation.
    pub fn as_json(&self) -> Value {
        json!({
            "rule": self.rule,
            "keys": self.keys,
            "message": self.message,
            "severity": self.severity,
        })
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct CapacityCheckOptions {
    pub result_reservation_ms: u64,
}

pub(crate) struct CapacityInvariantChecker;

impl CapacityInvariantChecker {
    pub(crate) fn check(
        config: &EngineRuntimeConfig,
        profile: Option<&CapacityProfile>,
        options: CapacityCheckOptions,
    ) -> Vec<CapacityFinding> {
        Self::check_with_descriptor_limit(config, profile, options, Self::descriptor_limit())
    }

    fn check_with_descriptor_limit(
        config: &EngineRuntimeConfig,
        profile: Option<&CapacityProfile>,
        options: CapacityCheckOptions,
        descriptor_limit: Option<u64>,
    ) -> Vec<CapacityFinding> {
        let mut findings = Vec::new();
        Self::check_structural(config, &mut findings);
        if let Some(profile) = profile {
            Self::check_declared_capacity(
                config,
                profile,
                options,
                descriptor_limit,
                &mut findings,
            );
        }
        findings
    }

    fn check_structural(config: &EngineRuntimeConfig, findings: &mut Vec<CapacityFinding>) {
        let checks = [
            (
                config.cas_retry_policy.base_delay_ms <= config.cas_retry_policy.max_delay_ms,
                "cas_retry_delay_order",
                &["casRetry.baseDelayMs", "casRetry.maxDelayMs"][..],
                "CAS retry base delay must not exceed its maximum.",
            ),
            (
                config.sessions.terminal_monitor.retry_initial_ms
                    <= config.sessions.terminal_monitor.retry_max_ms,
                "terminal_monitor_retry_order",
                &[
                    "sessions.terminalMonitor.retryInitialMs",
                    "sessions.terminalMonitor.retryMaxMs",
                ][..],
                "Terminal monitor initial retry delay must not exceed its maximum.",
            ),
            (
                config.worker.claim_lease_ms >= 3 * MIN_CLAIM_RENEWAL_MS,
                "worker_claim_lease_renewal",
                &["worker.claimLeaseMs"][..],
                "Worker claim lease must cover three renewal intervals.",
            ),
            (
                config.server.max_request_bytes >= config.limits.transport_bytes as u64,
                "server_transport_bytes",
                &["server.maxRequestBytes", "limits.transportBytes"][..],
                "Server request limit must cover the configured transport limit.",
            ),
            (
                config.worker.concurrency <= MAX_RUNTIME_WORKER_CONCURRENCY,
                "worker_concurrency_ceiling",
                &["worker.concurrency"][..],
                "Worker concurrency exceeds its registry ceiling.",
            ),
            (
                config.workflow_compiler_capacity <= MAX_RUNTIME_CACHE_CAPACITY
                    && config.validated_document_capacity <= MAX_RUNTIME_CACHE_CAPACITY
                    && config.redaction_plan_capacity <= MAX_RUNTIME_CACHE_CAPACITY,
                "cache_capacity_ceiling",
                &[
                    "caches.workflowCompilerCapacity",
                    "caches.validatedDocumentCapacity",
                    "caches.redactionPlanCapacity",
                ][..],
                "A cache capacity exceeds its registry ceiling.",
            ),
            (
                config.sessions.max_result_sessions >= 1,
                "result_sessions_minimum",
                &["sessions.maxResultSessions"][..],
                "At least one result session must be available.",
            ),
        ];
        for (valid, rule, keys, message) in checks {
            if !valid {
                findings.push(CapacityFinding::new(
                    rule,
                    keys,
                    message,
                    CapacityFindingSeverity::Error,
                ));
            }
        }
    }

    fn check_declared_capacity(
        config: &EngineRuntimeConfig,
        profile: &CapacityProfile,
        options: CapacityCheckOptions,
        descriptor_limit: Option<u64>,
        findings: &mut Vec<CapacityFinding>,
    ) {
        let mean_inflight =
            profile.expected_starts_per_second * (profile.mean_service_ms / 1_000.0);
        let p999_inflight = mean_inflight + POISSON_P999_SIGMAS * mean_inflight.sqrt();
        let required_sessions = (1.25 * p999_inflight).ceil();
        if (config.sessions.max_result_sessions as f64) < required_sessions {
            findings.push(CapacityFinding::new(
                "sessions_capacity",
                &[
                    "sessions.maxResultSessions",
                    "capacity.expectedStartsPerSecond",
                    "capacity.meanServiceMs",
                ],
                "Configured result sessions are below the declared load estimate.",
                CapacityFindingSeverity::Warning,
            ));
        }
        if profile.service_kind == CapacityServiceKind::Blocking
            && (config.worker.concurrency as f64) < (1.1 * p999_inflight).ceil()
        {
            findings.push(CapacityFinding::new(
                "blocking_worker_concurrency",
                &[
                    "worker.concurrency",
                    "capacity.expectedStartsPerSecond",
                    "capacity.meanServiceMs",
                ],
                "Worker concurrency is below the declared blocking-load estimate.",
                CapacityFindingSeverity::Warning,
            ));
        }
        if let Some(start_delay_ms) = profile.start_delay_p999_ms
            && (options.result_reservation_ms as f64) < (2.0 * start_delay_ms as f64)
        {
            findings.push(CapacityFinding::new(
                "result_reservation_start_delay",
                &["resultReservationMs", "capacity.startDelayP999Ms"],
                "Result reservation is shorter than twice the declared start delay.",
                CapacityFindingSeverity::Warning,
            ));
        }
        Self::check_memory(profile, p999_inflight, findings);
        Self::check_descriptors(p999_inflight, descriptor_limit, findings);
    }

    fn check_memory(
        profile: &CapacityProfile,
        p999_inflight: f64,
        findings: &mut Vec<CapacityFinding>,
    ) {
        if let (Some(memory_budget_mib), Some(bytes_per_inflight)) =
            (profile.memory_budget_mib, profile.bytes_per_inflight)
            && p999_inflight * bytes_per_inflight as f64
                > memory_budget_mib as f64 * 1024.0 * 1024.0
        {
            findings.push(CapacityFinding::new(
                "memory_budget",
                &["capacity.memoryBudgetMiB", "capacity.bytesPerInflight"],
                "Declared in-flight memory exceeds the configured budget.",
                CapacityFindingSeverity::Warning,
            ));
        }
    }

    fn check_descriptors(
        p999_inflight: f64,
        descriptor_limit: Option<u64>,
        findings: &mut Vec<CapacityFinding>,
    ) {
        let required = (2.0 * p999_inflight + FILE_DESCRIPTOR_MARGIN).ceil();
        match descriptor_limit {
            Some(limit) if (limit as f64) < required => findings.push(CapacityFinding::new(
                "file_descriptor_limit",
                &["capacity.expectedStartsPerSecond", "capacity.meanServiceMs"],
                "The process file descriptor limit is below the declared load estimate.",
                CapacityFindingSeverity::Warning,
            )),
            Some(_) => {}
            None => findings.push(CapacityFinding::new(
                "file_descriptor_limit",
                &["capacity.expectedStartsPerSecond", "capacity.meanServiceMs"],
                "The process file descriptor limit could not be verified on this platform.",
                CapacityFindingSeverity::Info,
            )),
        }
    }

    fn descriptor_limit() -> Option<u64> {
        #[cfg(target_os = "linux")]
        {
            let limits = fs::read_to_string("/proc/self/limits").ok()?;
            Self::parse_descriptor_limit(&limits)
        }
        #[cfg(not(target_os = "linux"))]
        {
            None
        }
    }

    #[cfg(any(target_os = "linux", test))]
    fn parse_descriptor_limit(limits: &str) -> Option<u64> {
        let (_, row) = limits
            .lines()
            .find_map(|line| line.split_once("Max open files"))?;
        let soft_limit = row.split_whitespace().next()?;
        soft_limit.parse().ok()
    }
}

#[cfg(test)]
#[path = "capacity/tests/mod.rs"]
mod tests;
