use std::time::Duration;

use serde_json::json;

use crate::contracts::ports::DurablePromisePort;
use crate::domain::{
    context::NodeContext,
    error::{CoreError, ErrorCode, ErrorPhase},
    node::PromiseRef,
    state::{ErrorEvent, PromiseState, PromiseToken},
};

/// Exercises the durable promise contract against a fresh provider scope and execution.
///
/// The scenario checks creation, waiter delivery, duplicate settlement, conflicting settlement,
/// rejection, cancellation, token isolation, and scope isolation. The caller supplies a fresh
/// execution so each promise identity is unused before the suite runs.
pub async fn assert_durable_promise_conformance(
    provider: &dyn DurablePromisePort,
    context: &NodeContext,
) {
    // Arrange
    let execution = context
        .execution
        .execution_ref()
        .expect("valid execution context");
    let resolved = PromiseRef::new(execution.clone(), "conformance-resolved")
        .expect("resolved promise reference");
    let rejected =
        PromiseRef::new(execution.clone(), "conformance-rejected").expect("rejected promise");
    let cancelled_promise =
        PromiseRef::new(execution, "conformance-cancelled").expect("cancelled promise reference");
    let mut waiter_context = context.detached();
    waiter_context.execution.invocation_id = "conformance-waiter".into();
    let (created, token) = provider
        .create(context, resolved.clone(), Some(Duration::from_secs(60)))
        .await
        .expect("create promise");
    let token = token.expect("new promise returns its bearer once");
    assert!(matches!(created.state, PromiseState::Pending { .. }));
    provider
        .await_promise(&waiter_context, &resolved, None)
        .await
        .expect("register waiter");

    // Act
    let value = json!({"result": "resolved"});
    let first = provider
        .resolve(context, &token, value.clone())
        .await
        .expect("resolve promise");
    let duplicate = provider
        .resolve(context, &token, value.clone())
        .await
        .expect("repeat identical settlement");
    let conflict = provider
        .resolve(context, &token, json!({"result": "different"}))
        .await;
    let resolved_view = provider
        .peek(context, &resolved)
        .await
        .expect("peek resolved promise");
    let (_, rejected_token) = provider
        .create(context, rejected.clone(), Some(Duration::from_secs(60)))
        .await
        .expect("create rejected promise");
    let rejected_receipt = provider
        .reject(
            context,
            &rejected_token.expect("new promise returns its bearer once"),
            ErrorEvent {
                code: ErrorCode::Internal,
                phase: ErrorPhase::NodeRun,
                message: "conformance rejection".into(),
                attempt: 1,
                behavior: None,
                next_attempt_at: None,
                details: Default::default(),
            },
        )
        .await
        .expect("reject promise");
    let (_, _) = provider
        .create(
            context,
            cancelled_promise.clone(),
            Some(Duration::from_secs(60)),
        )
        .await
        .expect("create cancellable promise");
    let cancellation = provider
        .cancel(context, &cancelled_promise, "conformance cancellation")
        .await;
    let foreign_context = {
        let mut foreign = context.detached();
        foreign.execution.scope.organization_id = "conformance-foreign-scope".into();
        foreign
    };
    let foreign = provider
        .resolve(&foreign_context, &token, value.clone())
        .await;
    let invalid = provider
        .resolve(context, &PromiseToken::generate(), value)
        .await;
    let rejected_view = provider
        .peek(context, &rejected)
        .await
        .expect("peek rejected promise");
    let cancelled_view = provider
        .peek(context, &cancelled_promise)
        .await
        .expect("peek cancelled promise");

    // Assert
    assert!(!first.duplicate);
    assert!(duplicate.duplicate);
    assert_eq!(first.promise, duplicate.promise);
    assert_eq!(first.waiters.len(), 1);
    assert_eq!(first.waiters[0].invocation_id, "conformance-waiter");
    assert!(duplicate.waiters.is_empty());
    assert_eq!(conflict, Err(CoreError::PromiseConflict));
    assert!(matches!(
        resolved_view.expect("resolved promise exists").state,
        PromiseState::Resolved { value: stored, .. } if stored == json!({"result": "resolved"})
    ));
    assert_eq!(rejected_receipt.promise, rejected);
    assert!(matches!(
        rejected_view.expect("rejected promise exists").state,
        PromiseState::Rejected { .. }
    ));
    assert!(cancellation.expect("cancel promise"));
    assert!(matches!(
        cancelled_view.expect("cancelled promise exists").state,
        PromiseState::Cancelled { .. }
    ));
    assert_eq!(foreign, Err(CoreError::PromiseUnauthorized));
    assert_eq!(invalid, Err(CoreError::PromiseUnauthorized));
}
