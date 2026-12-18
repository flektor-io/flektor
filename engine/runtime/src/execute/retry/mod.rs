pub(crate) mod attempts;
pub(crate) mod backoff;
mod core;
pub(crate) mod decision;
pub(crate) mod execution;
pub(crate) mod policy;
#[cfg(test)]
mod tests;

pub use attempts::{AttemptResult, FailureResolution};
pub use backoff::{backoff, backoff_ceiling};
pub use core::{ErrorClass, Policy, RetryFailure, RetryInputs, RetryOn};
pub use decision::{code_for, default_classifier_message, should_retry};
pub(crate) use execution::run_with_inputs_on_platform;
#[cfg(test)]
use execution::{Budget, retry_admitted, time_budget};
pub use execution::{DEADLINE_EXPIRED, run, run_with_inputs};
pub use policy::{default_policy, normalize_policy, policy_from_map, policy_from_node};
