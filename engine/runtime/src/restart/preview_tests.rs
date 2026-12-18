#![cfg(test)]

use chrono::{Duration, Utc};

use super::reuse::RestartBlocker;
use crate::domain::error::CoreError;
use crate::domain::error::RestartRemedy;
use crate::domain::state::{ExecutionPins, ExecutionView, RetentionMarks};
use crate::domain::utils::ENGINE_SEMANTICS_VERSION;
use crate::restart::boundary::{DurableSeed, JournalRange, JournalSequence};
use crate::restart::reuse::ReuseReason;
use crate::restart::test_support;
use crate::restart::{PreviewInputs, PreviewToken, ReusePlan, preview_digest};

fn plan() -> ReusePlan {
    ReusePlan {
        source_execution: test_support::execution(),
        source_definition_fingerprint: "source".into(),
        target_definition_fingerprint: "target".into(),
        prefix: JournalRange {
            first_sequence: JournalSequence(0),
            last_sequence: JournalSequence(3),
        },
        seed: DurableSeed(7),
        entries: Vec::new(),
        blockers: Vec::new(),
        warnings: Vec::new(),
    }
}

fn boundary() -> ExecutionView {
    let mut view = test_support::view();
    view.revision = 4;
    view
}

fn digest_with(
    mutate: impl FnOnce(&mut ReusePlan, &mut ExecutionView, &mut Option<RetentionMarks>),
) -> String {
    let mut plan = plan();
    let mut boundary = boundary();
    let mut retention = None;
    mutate(&mut plan, &mut boundary, &mut retention);
    preview_digest(&PreviewInputs {
        plan: &plan,
        boundary: &boundary,
        retention: retention.as_ref(),
        pins: &ExecutionPins::default(),
        target_version: None,
        target_profile: None,
        engine_semantics: ENGINE_SEMANTICS_VERSION,
    })
}

#[test]
fn the_same_system_produces_the_same_digest() {
    assert_eq!(digest_with(|_, _, _| {}), digest_with(|_, _, _| {}));
}

#[test]
fn a_changed_target_definition_invalidates_the_token() {
    let before = digest_with(|_, _, _| {});
    let after = digest_with(|plan, _, _| {
        plan.target_definition_fingerprint = "otra-definicion".into();
    });

    assert_ne!(before, after);
}

#[test]
fn changed_retention_invalidates_the_token() {
    let before = digest_with(|_, _, _| {});
    let after = digest_with(|_, _, retention| {
        *retention = Some(RetentionMarks {
            result_expires_at: Some(Utc::now()),
            journal_expires_at: None,
            snapshots_expire_at: None,
            idempotency_expires_at: None,
            metadata_expires_at: None,
        });
    });

    assert_ne!(before, after);
}

#[test]
fn a_different_boundary_state_invalidates_the_token() {
    let before = digest_with(|_, _, _| {});
    let after = digest_with(|_, boundary, _| boundary.revision = 99);

    assert_ne!(before, after);
}

#[test]
fn new_blockers_invalidate_the_token() {
    let before = digest_with(|_, _, _| {});
    let after = digest_with(|plan, _, _| {
        plan.blockers.push(RestartBlocker::OutputNotRetained {
            node: "Fetch".into(),
            occurrence: 0,
        });
    });

    assert_ne!(before, after);
}

#[test]
fn verification_rejects_a_stale_digest_and_an_expired_window() {
    let now = Utc::now();
    let token = PreviewToken {
        digest: "sha256:abc".into(),
        expires_at: now + Duration::seconds(60),
    };

    assert!(token.verify("sha256:abc", now).is_ok());

    let stale = token.verify("sha256:other", now).expect_err("must reject");
    assert!(matches!(stale, CoreError::PreviewExpired { .. }));
    assert_eq!(stale.restart_remedy(), Some(RestartRemedy::NewPreview));

    let late = token
        .verify("sha256:abc", now + Duration::seconds(120))
        .expect_err("the window was closed");
    assert!(matches!(late, CoreError::PreviewExpired { .. }));
}

#[test]
fn an_empty_plan_is_launchable() {
    let plan = plan();
    assert!(plan.is_launchable());
    assert!(plan.first_non_reusable().is_none());
    assert_ne!(
        ReuseReason::DefinitionUnchanged,
        ReuseReason::DefinitionChanged
    );
}
