pub mod boundary;
pub mod preview;
pub mod reuse;

mod core;

pub use boundary::{
    BoundaryFacts, DurableSeed, JournalRange, JournalSequence, PrefixRejection, PrefixVerdict,
    validate_prefix,
};
pub(crate) use core::RestartAsNewSeed;
pub use core::{
    RestartAsNewSelector, RestartReceipt, RestartReceiptOutcome, RestartRequest, link,
    restart_as_new_key, restart_key,
};
pub use preview::{
    DEFAULT_PREVIEW_TTL_SECONDS, PreviewInputs, PreviewToken, RestartPreview, issue_token,
    preview_digest,
};
pub use reuse::{
    MigrationDecision, MigrationEntry, MigrationPreview, MigrationState, Occurrence,
    REUSE_POLICY_VERSION, RestartBlocker, RestartWarning, ReuseDecision, ReuseEntry, ReuseInputs,
    ReusePlan, ReuseReason, build_plan, derive_occurrences, output_fingerprint, preview_migration,
    preview_migration_state,
};

#[cfg(test)]
mod preview_tests;
#[cfg(test)]
mod reuse_tests;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;
