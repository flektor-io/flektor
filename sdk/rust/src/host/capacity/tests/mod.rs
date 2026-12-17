use serde_json::{Value, json};

use crate::contracts::domain::workflow::LimitSet;
use crate::core_runtime::internal::{EngineRuntimeConfig, MAX_RUNTIME_WORKER_CONCURRENCY};
use crate::host::config::{HostConfigEnvelope, HostConfigInputs, HostConfigNormalizer};

use super::{
    CapacityCheckOptions, CapacityEnforcement, CapacityFindingSeverity, CapacityInvariantChecker,
    CapacityProfile, CapacityServiceKind,
};

fn profile() -> CapacityProfile {
    CapacityProfile {
        expected_starts_per_second: 1.0,
        mean_service_ms: 1_000.0,
        std_service_ms: 100.0,
        service_kind: CapacityServiceKind::Blocking,
        memory_budget_mib: None,
        bytes_per_inflight: None,
        start_delay_p999_ms: None,
        enforcement: CapacityEnforcement::Warn,
    }
}

mod load;
mod startup;
mod structural;
