use crate::domain::state::{
    BTreeMap, BTreeSet, CombinatorLeaf, CombinatorLimits, CombinatorOutcome, CompositionMode,
    CoreError, DateTime, DurablePromise, Duration, ErrorCode, ErrorEvent, ErrorPhase, ExecutionRef,
    PROMISE_SCHEMA_VERSION, PromiseCombinator, PromiseComposition, PromiseRef, PromiseState,
    PromiseToken, PromiseView, Promises, SettleOutcome, SuspensionCause, Utc, Value, Waiter,
};
use chrono::TimeZone;
use proptest::collection::vec as CollectionVec;
use proptest::prelude::{any, prop_assert_eq, proptest};
use serde_json::json;
use std::collections::HashSet;

fn at(second: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(second, 0).single().unwrap()
}

fn promise() -> PromiseRef {
    PromiseRef::new(ExecutionRef::new("exec", "run").unwrap(), "approval").unwrap()
}

fn named_promise(name: &str) -> PromiseRef {
    PromiseRef::new(ExecutionRef::new("exec", "run").unwrap(), name).unwrap()
}

fn resolved(value: Value, settled_at: i64) -> SettleOutcome {
    SettleOutcome::Resolved {
        value,
        settled_at: at(settled_at),
    }
}

fn timer(second: i64) -> PromiseCombinator {
    PromiseCombinator::Timer {
        wake_at: at(second),
    }
}

#[test]
fn a_well_formed_quorum_validates_its_members() {
    // Arrange
    let composition = PromiseCombinator::Quorum {
        n: 2,
        members: vec![
            PromiseCombinator::Promise(promise()),
            PromiseCombinator::Promise(named_promise("second")),
        ],
    };

    // Act
    let result = composition.validate(&CombinatorLimits::default());

    // Assert
    assert!(result.is_ok());
}

#[test]
fn a_quorum_that_asks_for_more_than_it_has_is_rejected_immediately() {
    // Arrange
    let composition = PromiseCombinator::Quorum {
        n: 3,
        members: vec![PromiseCombinator::Promise(promise())],
    };

    // Act
    let outcome = composition.evaluate(&BTreeMap::new(), at(1));
    let validated = composition.validate(&CombinatorLimits::default());

    // Assert
    assert!(matches!(outcome, CombinatorOutcome::Rejected { .. }));
    assert!(validated.is_err());
}

#[test]
fn a_resolved_outcome_read_as_a_rejection_reports_an_invalid_combinator() {
    // Arrange
    let outcome = SettleOutcome::Resolved {
        value: json!(1),
        settled_at: at(1),
    };

    // Act
    let error = PromiseCombinator::outcome_error(&outcome);

    // Assert
    assert_eq!(error.code, ErrorCode::CombinatorInvalid);
}

#[test]
fn a_promise_value_over_the_state_limit_is_rejected() {
    // Arrange
    let big = json!({"blob": "x".repeat(512 * 1024)});

    // Act
    let result = DurablePromise::validate_value(&big);

    // Assert
    assert!(matches!(result, Err(CoreError::PayloadTooLarge { .. })));
}

#[test]
fn a_quorum_that_becomes_unsatisfiable_is_rejected_before_every_member_settles() {
    // Arrange
    let composition = PromiseCombinator::Quorum {
        n: 2,
        members: vec![
            PromiseCombinator::Promise(promise()),
            PromiseCombinator::Promise(named_promise("second")),
            PromiseCombinator::Promise(named_promise("third")),
        ],
    };
    let settled = BTreeMap::from([
        (promise(), rejected("boom", 1)),
        (named_promise("second"), rejected("boom", 2)),
    ]);

    // Act
    let outcome = composition.evaluate(&settled, at(3));

    // Assert
    assert!(matches!(outcome, CombinatorOutcome::Rejected { .. }));
}

#[test]
fn every_terminal_settle_outcome_maps_to_a_combinator_error() {
    // Arrange
    let composition = PromiseCombinator::Promise(promise());
    let expired = BTreeMap::from([(promise(), SettleOutcome::Expired { settled_at: at(1) })]);
    let cancelled = BTreeMap::from([(
        promise(),
        SettleOutcome::Cancelled {
            reason: "stop".into(),
            settled_at: at(1),
        },
    )]);

    // Act
    let expired_outcome = composition.evaluate(&expired, at(2));
    let cancelled_outcome = composition.evaluate(&cancelled, at(2));

    // Assert
    assert!(matches!(
        expired_outcome,
        CombinatorOutcome::Rejected { .. }
    ));
    assert!(matches!(
        cancelled_outcome,
        CombinatorOutcome::Rejected { .. }
    ));
}

#[test]
fn a_deeply_nested_composition_is_validated_through_its_stack() {
    // Arrange
    let composition = PromiseCombinator::All(vec![PromiseCombinator::Any(vec![
        PromiseCombinator::FirstSuccess(vec![PromiseCombinator::Promise(promise())]),
    ])]);
    let limits = CombinatorLimits {
        max_leaves: 8,
        max_depth: 8,
    };

    // Act
    let result = composition.validate(&limits);
    let leaves = composition.leaves();

    // Assert
    assert!(result.is_ok());
    assert_eq!(leaves.len(), 1);
}

#[test]
fn a_pending_member_keeps_an_any_combinator_pending() {
    // Arrange
    let composition = PromiseCombinator::Any(vec![
        PromiseCombinator::Promise(promise()),
        PromiseCombinator::Promise(named_promise("second")),
    ]);

    // Act
    let outcome = composition.evaluate(&BTreeMap::new(), at(1));

    // Assert
    assert!(matches!(outcome, CombinatorOutcome::Pending));
}

#[test]
fn a_first_success_combinator_without_members_is_rejected_on_evaluation() {
    // Arrange
    let composition = PromiseCombinator::FirstSuccess(Vec::new());

    // Act
    let outcome = composition.evaluate(&BTreeMap::new(), at(1));

    // Assert
    assert!(matches!(outcome, CombinatorOutcome::Rejected { .. }));
}

#[test]
fn a_quorum_that_can_no_longer_be_met_is_rejected() {
    // Arrange
    let composition = PromiseCombinator::Quorum {
        n: 2,
        members: vec![
            PromiseCombinator::Promise(promise()),
            PromiseCombinator::Promise(named_promise("second")),
        ],
    };
    let settled = BTreeMap::from([
        (promise(), rejected("boom", 1)),
        (named_promise("second"), rejected("boom", 2)),
    ]);

    // Act
    let outcome = composition.evaluate(&settled, at(3));

    // Assert
    assert!(matches!(outcome, CombinatorOutcome::Rejected { .. }));
}

#[test]
fn an_all_combinator_reports_the_earliest_rejection() {
    // Arrange
    let composition = PromiseCombinator::All(vec![
        PromiseCombinator::Promise(promise()),
        PromiseCombinator::Promise(named_promise("second")),
    ]);
    let settled = BTreeMap::from([
        (promise(), rejected("late", 5)),
        (named_promise("second"), rejected("early", 1)),
    ]);

    // Act
    let outcome = composition.evaluate(&settled, at(6));

    // Assert
    assert!(matches!(outcome, CombinatorOutcome::Rejected { .. }));
}

#[test]
fn a_nested_composition_is_validated_down_to_its_leaves() {
    // Arrange
    let deep = PromiseCombinator::All(vec![PromiseCombinator::Any(vec![
        PromiseCombinator::Promise(promise()),
    ])]);
    let limits = CombinatorLimits {
        max_leaves: 8,
        max_depth: 4,
    };

    // Act
    let result = deep.validate(&limits);

    // Assert
    assert!(result.is_ok());
}

#[test]
fn a_settle_outcome_reports_when_it_was_settled() {
    // Arrange
    let outcomes = [
        resolved(json!(1), 1),
        rejected("boom", 2),
        SettleOutcome::Expired { settled_at: at(3) },
        SettleOutcome::Cancelled {
            reason: "stop".into(),
            settled_at: at(4),
        },
    ];

    // Act
    let settled: Vec<DateTime<Utc>> = outcomes.iter().map(SettleOutcome::settled_at).collect();

    // Assert
    assert_eq!(settled, vec![at(1), at(2), at(3), at(4)]);
}

#[test]
fn the_leaves_of_a_composition_include_its_timers() {
    // Arrange
    let composition = PromiseCombinator::All(vec![
        PromiseCombinator::Promise(promise()),
        timer(10),
        PromiseCombinator::Any(vec![PromiseCombinator::Promise(named_promise("second"))]),
    ]);

    // Act
    let leaves = composition.leaves();

    // Assert
    assert_eq!(leaves.len(), 3);
    assert!(leaves.contains(&CombinatorLeaf::Timer { wake_at: at(10) }));
}

#[test]
fn a_composition_with_a_repeated_timer_is_rejected() {
    // Arrange
    let composition = PromiseCombinator::All(vec![timer(10), timer(10)]);

    // Act
    let result = composition.validate(&CombinatorLimits::default());

    // Assert
    assert!(matches!(result, Err(CoreError::CombinatorInvalid { .. })));
}

#[test]
fn a_composition_with_a_single_timer_validates() {
    // Arrange
    let composition =
        PromiseCombinator::All(vec![timer(10), PromiseCombinator::Promise(promise())]);

    // Act
    let result = composition.validate(&CombinatorLimits::default());

    // Assert
    assert!(result.is_ok());
}

#[test]
fn an_empty_combinator_is_rejected() {
    // Arrange
    let composition = PromiseCombinator::All(Vec::new());

    // Act
    let result = composition.validate(&CombinatorLimits::default());

    // Assert
    assert!(matches!(result, Err(CoreError::CombinatorInvalid { .. })));
}

#[test]
fn a_composition_over_the_leaf_limit_is_rejected() {
    // Arrange
    let members: Vec<PromiseCombinator> = (0..5)
        .map(|index| PromiseCombinator::Promise(named_promise(&format!("p{index}"))))
        .collect();
    let composition = PromiseCombinator::All(members);
    let limits = CombinatorLimits {
        max_leaves: 2,
        max_depth: 4,
    };

    // Act
    let result = composition.validate(&limits);

    // Assert
    assert!(matches!(result, Err(CoreError::CombinatorTooLarge { .. })));
}

#[test]
fn every_composite_shape_reports_its_suspension_cause() {
    // Arrange
    let compositions = [
        PromiseCombinator::All(vec![PromiseCombinator::Promise(promise())]),
        PromiseCombinator::Any(vec![PromiseCombinator::Promise(promise())]),
        PromiseCombinator::FirstSuccess(vec![PromiseCombinator::Promise(promise())]),
        PromiseCombinator::Quorum {
            n: 1,
            members: vec![PromiseCombinator::Promise(promise())],
        },
        timer(5),
    ];

    // Act
    let causes: Vec<SuspensionCause> = compositions
        .iter()
        .map(PromiseCombinator::suspension_cause)
        .collect();

    // Assert
    assert!(matches!(
        causes[0],
        SuspensionCause::Composite {
            mode: CompositionMode::All,
            ..
        }
    ));
    assert!(matches!(
        causes[1],
        SuspensionCause::Composite {
            mode: CompositionMode::Any,
            ..
        }
    ));
    assert!(matches!(
        causes[2],
        SuspensionCause::Composite {
            mode: CompositionMode::FirstSuccess,
            ..
        }
    ));
    assert!(matches!(
        causes[3],
        SuspensionCause::Composite {
            mode: CompositionMode::Quorum,
            ..
        }
    ));
    assert!(matches!(causes[4], SuspensionCause::Timer { .. }));
}

#[test]
fn a_rejected_promise_reports_its_settle_outcome() {
    // Arrange
    let mut durable = DurablePromise::new(promise(), &token(), at(0), None).expect("promise");
    let error = rejection_error("boom");
    durable.reject(error, at(1)).expect("rejects");

    // Act
    let outcome = durable.settle_outcome();

    // Assert
    assert!(matches!(outcome, Some(SettleOutcome::Rejected { .. })));
}

#[test]
fn a_new_composition_starts_pending_with_its_digest() {
    // Arrange
    let composition = PromiseCombinator::All(vec![PromiseCombinator::Promise(promise())]);

    // Act
    let record = PromiseComposition::new(composition.clone(), at(0));

    // Assert
    assert_eq!(record.schema_version, PromiseComposition::SCHEMA_VERSION);
    assert_eq!(
        record.digest,
        PromiseCombinator::composition_digest(&composition)
    );
    assert!(record.is_pending());
    assert_eq!(record.pending_wake_count(), 0);
    assert!(matches!(
        record.suspension_cause(),
        SuspensionCause::Composite { .. }
    ));
}

#[test]
fn a_composition_registers_each_waiter_once() {
    // Arrange
    let mut record = PromiseComposition::new(
        PromiseCombinator::All(vec![PromiseCombinator::Promise(promise())]),
        at(0),
    );

    // Act
    record.add_waiter(waiter("a"), at(1));
    record.add_waiter(waiter("a"), at(2));
    record.add_waiter(waiter("b"), at(3));

    // Assert
    assert_eq!(record.waiters.len(), 2);
    assert_eq!(record.waiters[0].registered_at, Some(at(1)));
}

#[test]
fn a_composition_hands_over_and_restores_its_pending_wakes() {
    // Arrange
    let mut record = PromiseComposition::new(
        PromiseCombinator::All(vec![PromiseCombinator::Promise(promise())]),
        at(0),
    );
    record.add_waiter(waiter("a"), at(0));
    record.reevaluate(BTreeMap::from([(promise(), resolved(json!(1), 1))]), at(1));

    // Act
    let taken = record.take_pending_wakes();
    record.restore_pending_wakes(taken.clone());

    // Assert
    assert_eq!(taken.len(), 1);
    assert_eq!(record.pending_wake_count(), 1);
}

#[test]
fn reevaluating_a_composition_settles_it_once_every_member_is_known() {
    // Arrange
    let mut record = PromiseComposition::new(
        PromiseCombinator::All(vec![
            PromiseCombinator::Promise(promise()),
            PromiseCombinator::Promise(named_promise("second")),
        ]),
        at(0),
    );

    // Act
    let still_pending =
        record.reevaluate(BTreeMap::from([(promise(), resolved(json!(1), 1))]), at(1));
    let settled = record.reevaluate(
        BTreeMap::from([
            (promise(), resolved(json!(1), 1)),
            (named_promise("second"), resolved(json!(2), 2)),
        ]),
        at(2),
    );
    let again = record.reevaluate(BTreeMap::new(), at(3));

    // Assert
    assert!(!still_pending);
    assert!(settled);
    assert!(!again);
    assert!(!record.is_pending());
    assert!(matches!(record.outcome, CombinatorOutcome::Resolved { .. }));
}

#[test]
fn settling_a_composition_records_the_leaves_that_never_ran() {
    // Arrange
    let mut record = PromiseComposition::new(
        PromiseCombinator::Any(vec![
            PromiseCombinator::Promise(promise()),
            PromiseCombinator::Promise(named_promise("second")),
            timer(100),
        ]),
        at(0),
    );

    // Act
    let settled = record.reevaluate(BTreeMap::from([(promise(), resolved(json!(1), 1))]), at(1));

    // Assert
    assert!(settled);
    assert_eq!(record.cancelled_leaves.len(), 2);
    assert!(
        record
            .cancelled_leaves
            .contains(&CombinatorLeaf::Timer { wake_at: at(100) })
    );
}

#[test]
fn a_composition_round_trips_through_json_and_omits_its_empty_collections() {
    // Arrange
    let record = PromiseComposition::new(
        PromiseCombinator::All(vec![PromiseCombinator::Promise(promise())]),
        at(0),
    );

    // Act
    let encoded = serde_json::to_value(&record).expect("serialize");
    let decoded: PromiseComposition = serde_json::from_value(encoded.clone()).expect("deserialize");

    // Assert
    assert_eq!(decoded.digest, record.digest);
    assert!(encoded.get("pending_wakes").is_none());
    assert!(encoded.get("cancelled_leaves").is_none());
}

fn token() -> PromiseToken {
    PromiseToken::parse("a".repeat(64)).expect("valid token")
}

fn waiter(node: &str) -> Waiter {
    Waiter::from_parts(
        ExecutionRef::new("exec", "run").expect("execution"),
        "inv".into(),
        node.into(),
        None,
    )
}

#[test]
fn a_generated_token_is_lower_case_hex_and_hides_its_value() {
    // Arrange
    let token = PromiseToken::generate();

    // Act
    let text = token.as_str().to_string();
    let debug = format!("{token:?}");
    let display = token.to_string();

    // Assert
    assert_eq!(text.len(), PromiseToken::BYTES * 2);
    assert!(text.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert_eq!(debug, "PromiseToken(*****)");
    assert_eq!(display, "*****");
}

#[test]
fn a_token_is_parsed_only_from_lower_case_hex_of_the_right_length() {
    // Arrange
    let valid = "a".repeat(64);
    let short = "a".repeat(63);
    let upper = "A".repeat(64);
    let non_hex = "z".repeat(64);

    // Act
    let valid_result = PromiseToken::parse(&valid);
    let short_result = PromiseToken::parse(&short);
    let upper_result = PromiseToken::parse(&upper);
    let non_hex_result = PromiseToken::parse(&non_hex);
    let parsed: Result<PromiseToken, CoreError> = valid.parse();

    // Assert
    assert!(valid_result.is_ok());
    assert_eq!(short_result, Err(CoreError::PromiseUnauthorized));
    assert_eq!(upper_result, Err(CoreError::PromiseUnauthorized));
    assert_eq!(non_hex_result, Err(CoreError::PromiseUnauthorized));
    assert!(parsed.is_ok());
}

#[test]
fn tokens_compare_clone_and_hash_by_their_value() {
    // Arrange
    let token = token();

    // Act
    let cloned = token.clone();
    let other = PromiseToken::parse("b".repeat(64)).expect("valid token");
    let set: HashSet<PromiseToken> = [token.clone(), cloned.clone()].into_iter().collect();

    // Assert
    assert_eq!(cloned, token);
    assert_ne!(other, token);
    assert_eq!(set.len(), 1);
}

#[test]
fn the_token_digest_is_stable_and_prefixed() {
    // Arrange
    let token = token();

    // Act
    let digest = token.digest();

    // Assert
    assert_eq!(digest, token.clone().digest());
    assert!(digest.starts_with("sha256:"));
}

#[test]
fn a_new_promise_starts_pending_and_may_carry_an_expiry() {
    // Arrange
    let token = token();

    // Act
    let open = DurablePromise::new(promise(), &token, at(0), None).expect("promise");
    let bounded = DurablePromise::new(promise(), &token, at(0), Some(Duration::from_secs(30)))
        .expect("promise");

    // Assert
    assert_eq!(open.schema_version, PROMISE_SCHEMA_VERSION);
    assert!(open.state.is_pending());
    assert_eq!(open.expires_at, None);
    assert_eq!(bounded.expires_at, Some(at(30)));
    assert_eq!(open.token_digest, token.digest());
}

#[test]
fn a_promise_with_an_invalid_reference_is_rejected() {
    // Arrange
    let reference = PromiseRef {
        execution: ExecutionRef::new("exec", "run").expect("execution"),
        name: "  ".into(),
    };

    // Act
    let result = DurablePromise::new(reference, &token(), at(0), None);

    // Assert
    assert!(result.is_err());
}

#[test]
fn a_promise_view_mirrors_its_durable_state() {
    // Arrange
    let durable = DurablePromise::new(promise(), &token(), at(0), None).expect("promise");

    // Act
    let view = durable.view();

    // Assert
    assert_eq!(view.promise, durable.promise);
    assert_eq!(view.state, durable.state);
    assert_eq!(view.created_at, at(0));
    assert_eq!(view.expires_at, None);
}

#[test]
fn a_waiter_is_registered_once_and_stamped_with_the_time() {
    // Arrange
    let mut durable = DurablePromise::new(promise(), &token(), at(0), None).expect("promise");

    // Act
    durable.add_waiter(waiter("a"), at(5)).expect("registers");
    durable.add_waiter(waiter("a"), at(6)).expect("idempotent");
    durable.add_waiter(waiter("b"), at(7)).expect("registers");

    // Assert
    assert_eq!(durable.state.waiters().len(), 2);
    assert_eq!(durable.state.waiters()[0].registered_at, Some(at(5)));
}

#[test]
fn a_waiter_on_a_settled_promise_is_rejected() {
    // Arrange
    let mut durable = DurablePromise::new(promise(), &token(), at(0), None).expect("promise");
    durable.resolve(json!(1), at(1)).expect("resolves");

    // Act
    let result = durable.add_waiter(waiter("a"), at(2));

    // Assert
    assert!(result.is_err());
}

#[test]
fn a_waiter_on_an_expired_promise_expires_it_and_is_rejected() {
    // Arrange
    let mut durable = DurablePromise::new(promise(), &token(), at(0), Some(Duration::from_secs(1)))
        .expect("promise");

    // Act
    let result = durable.add_waiter(waiter("a"), at(10));

    // Assert
    assert_eq!(result, Err(CoreError::PromiseExpired));
    assert!(matches!(durable.state, PromiseState::Expired { .. }));
}

#[test]
fn settlement_after_the_durable_expiry_is_rejected_and_persisted_as_expired() {
    // Arrange
    let mut durable = DurablePromise::new(promise(), &token(), at(0), Some(Duration::from_secs(1)))
        .expect("promise");

    // Act
    let resolved = durable.resolve(json!(1), at(2));

    // Assert
    assert_eq!(resolved, Err(CoreError::PromiseExpired));
    assert!(matches!(durable.state, PromiseState::Expired { .. }));
}

#[test]
fn resolving_twice_with_the_same_value_is_a_duplicate_and_with_another_is_a_conflict() {
    // Arrange
    let mut durable = DurablePromise::new(promise(), &token(), at(0), None).expect("promise");
    durable.add_waiter(waiter("a"), at(0)).expect("registers");

    // Act
    let first = durable
        .resolve(json!({"ok": true}), at(1))
        .expect("resolves");
    let duplicate = durable
        .resolve(json!({"ok": true}), at(2))
        .expect("duplicate");
    let conflict = durable.resolve(json!({"ok": false}), at(3));

    // Assert
    assert!(!first.duplicate);
    assert_eq!(first.waiters.len(), 1);
    assert!(duplicate.duplicate);
    assert!(duplicate.waiters.is_empty());
    assert_eq!(conflict, Err(CoreError::PromiseConflict));
}

#[test]
fn a_value_that_is_too_deep_or_too_large_is_rejected() {
    // Arrange
    let mut deep = json!(1);
    for _ in 0..80 {
        deep = json!({"a": deep});
    }
    let mut durable = DurablePromise::new(promise(), &token(), at(0), None).expect("promise");

    // Act
    let result = durable.resolve(deep, at(1));

    // Assert
    assert!(result.is_err());
}

#[test]
fn rejecting_moves_the_promise_to_its_rejected_state_and_wakes_its_waiters() {
    // Arrange
    let mut durable = DurablePromise::new(promise(), &token(), at(0), None).expect("promise");
    durable.add_waiter(waiter("a"), at(0)).expect("registers");
    let error = rejection_error("boom");

    // Act
    let receipt = durable.reject(error, at(1)).expect("rejects");
    let again = durable.reject(
        ErrorEvent {
            code: ErrorCode::NodeFailed,
            phase: ErrorPhase::NodeRun,
            message: "again".into(),
            attempt: 1,
            behavior: None,
            next_attempt_at: None,
            details: Default::default(),
        },
        at(2),
    );

    // Assert
    assert_eq!(receipt.waiters.len(), 1);
    assert!(matches!(durable.state, PromiseState::Rejected { .. }));
    assert!(again.is_err());
}

#[test]
fn owner_rejection_replay_is_idempotent_but_a_different_failure_conflicts() {
    // Arrange
    let mut durable = DurablePromise::new(promise(), &token(), at(0), None).expect("promise");
    let error = rejection_error("owned failure");

    // Act
    let first = durable
        .reject_idempotent(error.clone(), at(1))
        .expect("first rejection");
    let replay = durable
        .reject_idempotent(error, at(2))
        .expect("same rejection replay");
    let conflict = durable.reject_idempotent(rejection_error("different failure"), at(3));

    // Assert
    assert!(!first.duplicate);
    assert!(replay.duplicate);
    assert!(replay.waiters.is_empty());
    assert_eq!(conflict, Err(CoreError::PromiseConflict));
}

#[test]
fn expiring_and_cancelling_only_apply_to_a_pending_promise() {
    // Arrange
    let mut expiring = DurablePromise::new(promise(), &token(), at(0), None).expect("promise");
    expiring.add_waiter(waiter("a"), at(0)).expect("registers");
    let mut cancelling = DurablePromise::new(promise(), &token(), at(0), None).expect("promise");

    // Act
    let expired = expiring.expire(at(1));
    let expired_again = expiring.expire(at(2));
    let cancelled = cancelling.cancel("stop", at(1));
    let cancelled_again = cancelling.cancel("stop", at(2));

    // Assert
    assert_eq!(expired.map(|waiters| waiters.len()), Some(1));
    assert!(expired_again.is_none());
    assert!(cancelled);
    assert!(!cancelled_again);
    assert!(matches!(cancelling.state, PromiseState::Cancelled { .. }));
}

#[test]
fn pending_wakes_are_taken_and_can_be_restored_in_order() {
    // Arrange
    let mut durable = DurablePromise::new(promise(), &token(), at(0), None).expect("promise");
    durable.add_waiter(waiter("a"), at(0)).expect("registers");
    durable.resolve(json!(1), at(1)).expect("resolves");

    // Act
    let count_before = durable.pending_wake_count();
    let taken = durable.take_pending_wakes();
    let count_after = durable.pending_wake_count();
    durable.restore_pending_wakes(taken.clone());

    // Assert
    assert_eq!(count_before, 1);
    assert_eq!(taken.len(), 1);
    assert_eq!(count_after, 0);
    assert_eq!(durable.pending_wake_count(), 1);
}

#[test]
fn the_settle_outcome_reflects_every_terminal_state() {
    // Arrange
    let mut pending = DurablePromise::new(promise(), &token(), at(0), None).expect("promise");
    let mut resolved_promise =
        DurablePromise::new(promise(), &token(), at(0), None).expect("promise");
    resolved_promise.resolve(json!(1), at(1)).expect("resolves");
    let mut expired = DurablePromise::new(promise(), &token(), at(0), None).expect("promise");
    expired.expire(at(1));
    let mut cancelled = DurablePromise::new(promise(), &token(), at(0), None).expect("promise");
    cancelled.cancel("stop", at(1));

    // Act
    let outcomes = [
        pending.settle_outcome(),
        resolved_promise.settle_outcome(),
        expired.settle_outcome(),
        cancelled.settle_outcome(),
    ];

    // Assert
    assert!(outcomes[0].is_none());
    assert!(matches!(outcomes[1], Some(SettleOutcome::Resolved { .. })));
    assert!(matches!(outcomes[2], Some(SettleOutcome::Expired { .. })));
    assert!(matches!(outcomes[3], Some(SettleOutcome::Cancelled { .. })));
    pending.expire(at(2));
}

#[test]
fn a_pending_state_reports_its_waiters_and_can_hand_them_over() {
    // Arrange
    let mut state = PromiseState::pending();

    // Act
    let empty = state.waiters().len();
    if let PromiseState::Pending { waiters } = &mut state {
        waiters.push(waiter("a"));
    }
    let taken = state.take_waiters();
    let terminal = PromiseState::Expired { expired_at: at(1) };

    // Assert
    assert_eq!(empty, 0);
    assert_eq!(taken.len(), 1);
    assert!(state.is_pending());
    assert!(!state.is_terminal());
    assert!(terminal.is_terminal());
    assert!(terminal.waiters().is_empty());
    assert!(terminal.clone().take_waiters().is_empty());
}

#[test]
fn the_registry_creates_promises_idempotently_and_enforces_its_limit() {
    // Arrange
    let mut promises = Promises::default();

    // Act
    let (first, created) = promises
        .create(promise(), &token(), at(0), None, 2)
        .expect("creates");
    let (again, created_again) = promises
        .create(promise(), &token(), at(0), None, 2)
        .expect("idempotent");
    promises
        .create(named_promise("second"), &token(), at(0), None, 2)
        .expect("creates");
    let over_limit = promises.create(named_promise("third"), &token(), at(0), None, 2);

    // Assert
    assert!(created);
    assert!(!created_again);
    assert_eq!(first.promise, again.promise);
    assert!(matches!(
        over_limit,
        Err(CoreError::PromiseLimitExceeded { max: 2 })
    ));
}

#[test]
fn the_registry_looks_promises_up_by_reference_and_by_token_digest() {
    // Arrange
    let mut promises = Promises::default();
    let token = token();
    promises
        .create(promise(), &token, at(0), None, 4)
        .expect("creates");

    // Act
    let found = promises.get(&promise()).cloned();
    let missing = promises.get(&named_promise("nope")).is_none();
    let by_digest = promises.by_token_digest_mut(&token.digest()).is_some();
    let unknown_digest = promises.by_token_digest_mut("sha256:nope").is_none();
    let mutable = promises.get_mut(&promise()).is_some();

    // Assert
    assert!(found.is_some());
    assert!(missing);
    assert!(by_digest);
    assert!(unknown_digest);
    assert!(mutable);
}

#[test]
fn the_registry_reports_its_size_and_how_many_promises_are_still_open() {
    // Arrange
    let mut promises = Promises::default();
    promises
        .create(promise(), &token(), at(0), None, 4)
        .expect("creates");
    promises
        .create(named_promise("second"), &token(), at(0), None, 4)
        .expect("creates");

    // Act
    let before = promises.active_count();
    promises.entries_mut()[0].cancel("stop", at(1));
    let after = promises.active_count();

    // Assert
    assert_eq!(promises.len(), 2);
    assert!(!promises.is_empty());
    assert_eq!(promises.entries().len(), 2);
    assert_eq!(before, 2);
    assert_eq!(after, 1);
    assert!(Promises::default().is_empty());
}

#[test]
fn the_registry_expires_every_pending_promise_and_reports_their_waiters() {
    // Arrange
    let mut promises = Promises::default();
    promises
        .create(promise(), &token(), at(0), Some(Duration::from_secs(1)), 4)
        .expect("creates");
    promises
        .create(named_promise("open"), &token(), at(0), None, 4)
        .expect("creates");
    promises.entries_mut()[0]
        .add_waiter(waiter("a"), at(0))
        .expect("registers");

    // Act
    let expired = promises.expire_due(at(10));

    // Assert
    assert_eq!(expired.len(), 2);
    assert_eq!(expired[0].0, promise());
    assert_eq!(expired[0].1.len(), 1);
    assert!(expired[1].1.is_empty());
}

#[test]
fn a_waiter_and_a_view_round_trip_through_camel_case_json() {
    // Arrange
    let durable = DurablePromise::new(promise(), &token(), at(0), None).expect("promise");

    // Act
    let encoded = serde_json::to_value(durable.view()).expect("serialize");
    let decoded: PromiseView = serde_json::from_value(encoded.clone()).expect("deserialize");
    let waiter_encoded = serde_json::to_value(waiter("a")).expect("serialize");
    let waiter_decoded: Waiter = serde_json::from_value(waiter_encoded).expect("deserialize");

    // Assert
    assert_eq!(decoded, durable.view());
    assert_eq!(waiter_decoded, waiter("a"));
    assert!(encoded.get("expiresAt").is_some());
}

fn rejection_error(message: &str) -> ErrorEvent {
    ErrorEvent {
        code: ErrorCode::NodeFailed,
        phase: ErrorPhase::NodeRun,
        message: message.into(),
        attempt: 1,
        behavior: None,
        next_attempt_at: None,
        details: Default::default(),
    }
}

fn rejected(message: &str, settled_at: i64) -> SettleOutcome {
    SettleOutcome::Rejected {
        error: ErrorEvent {
            code: ErrorCode::NodeFailed,
            phase: ErrorPhase::NodeRun,
            message: message.into(),
            attempt: 1,
            behavior: None,
            next_attempt_at: None,
            details: Default::default(),
        },
        settled_at: at(settled_at),
    }
}

#[test]
fn token_is_opaque_and_only_its_digest_is_persistable() {
    // Arrange
    let token = PromiseToken::generate();

    // Act
    let serialized = format!(
        "{token:?} {}",
        serde_json::to_string(&token.as_str()).unwrap()
    );

    // Assert
    assert!(!format!("{token:?}").contains(token.as_str()));
    assert!(token.digest().starts_with("sha256:"));
    assert!(serialized.contains(token.as_str()));
    let durable = DurablePromise::new(promise(), &token, at(1), None).unwrap();
    assert!(
        serde_json::to_string(&durable)
            .unwrap()
            .contains(&durable.token_digest)
    );
    assert!(
        !serde_json::to_string(&durable)
            .unwrap()
            .contains(token.as_str())
    );
}

#[test]
fn resolving_twice_with_the_same_canonical_value_is_idempotent() {
    // Arrange
    let token = PromiseToken::generate();
    let mut promise = DurablePromise::new(promise(), &token, at(1), None).unwrap();
    let first = promise.resolve(json!({"b": 2, "a": 1}), at(2)).unwrap();

    // Act
    let second = promise.resolve(json!({"a": 1, "b": 2}), at(3)).unwrap();

    // Assert
    assert!(!first.duplicate);
    assert!(second.duplicate);
    assert!(second.waiters.is_empty());
}

#[test]
fn resolving_with_a_different_value_conflicts_without_mutating_state() {
    // Arrange
    let token = PromiseToken::generate();
    let mut promise = DurablePromise::new(promise(), &token, at(1), None).unwrap();
    promise.resolve(json!(1), at(2)).unwrap();

    // Act
    let before = promise.clone();

    // Assert
    assert_eq!(
        promise.resolve(json!(2), at(3)),
        Err(CoreError::PromiseConflict)
    );
    assert_eq!(promise, before);
}

#[test]
fn external_resolution_keeps_the_first_settlement_for_every_later_value() {
    let token = PromiseToken::generate();
    let mut promise = DurablePromise::new(promise(), &token, at(1), None).unwrap();

    let first = promise.resolve_external(json!(1), at(2)).unwrap();
    let second = promise.resolve_external(json!(2), at(3)).unwrap();

    assert!(!first.duplicate);
    assert!(second.duplicate);
    assert!(matches!(promise.state, PromiseState::Resolved { value, .. } if value == json!(1)));
}

#[test]
fn external_rejection_is_idempotent_after_an_initial_rejection() {
    let token = PromiseToken::generate();
    let mut promise = DurablePromise::new(promise(), &token, at(1), None).unwrap();
    let error = ErrorEvent {
        code: ErrorCode::NodeFailed,
        phase: ErrorPhase::NodeRun,
        message: "denied".into(),
        attempt: 1,
        behavior: None,
        next_attempt_at: None,
        details: Default::default(),
    };

    let first = promise.reject_external(error.clone(), at(2)).unwrap();
    let second = promise
        .reject_external(
            ErrorEvent {
                message: "different".into(),
                ..error
            },
            at(3),
        )
        .unwrap();

    assert!(!first.duplicate);
    assert!(second.duplicate);
    assert!(
        matches!(promise.state, PromiseState::Rejected { error, .. } if error.message == "denied")
    );
}

#[test]
fn external_settlement_of_an_expired_promise_is_rejected_without_mutation() {
    let token = PromiseToken::generate();
    let mut promise =
        DurablePromise::new(promise(), &token, at(1), Some(Duration::from_secs(1))).unwrap();
    promise.expire(at(2));
    let before = promise.clone();

    let result = promise.resolve_external(json!(1), at(3));

    assert_eq!(result, Err(CoreError::PromiseExpired));
    assert_eq!(promise, before);
}

#[test]
fn a_promise_can_only_transition_out_of_pending_once() {
    // Arrange
    let token = PromiseToken::generate();
    let mut promise = DurablePromise::new(promise(), &token, at(1), None).unwrap();
    let error = ErrorEvent {
        code: ErrorCode::NodeFailed,
        phase: ErrorPhase::NodeRun,
        message: "denied".into(),
        attempt: 1,
        behavior: None,
        next_attempt_at: None,
        details: Default::default(),
    };

    // Act
    promise.reject(error, at(2)).unwrap();

    // Assert
    assert_eq!(
        promise.resolve(json!(true), at(3)),
        Err(CoreError::PromiseAlreadySettled)
    );
}

#[test]
fn expired_promises_release_their_waiters() {
    // Arrange
    let token = PromiseToken::generate();
    let mut promise =
        DurablePromise::new(promise(), &token, at(1), Some(Duration::from_secs(10))).unwrap();
    promise
        .add_waiter(
            Waiter {
                node: "approve".into(),
                ..Waiter::default()
            },
            at(2),
        )
        // Act
        .unwrap();

    // Assert
    assert_eq!(promise.expire(at(11)).unwrap().len(), 1);
    assert_eq!(
        promise.resolve(json!(true), at(12)),
        Err(CoreError::PromiseExpired)
    );
}

#[test]
fn combinators_cover_success_failure_timer_and_quorum_truth_tables() {
    // Arrange
    let a = named_promise("a");
    let b = named_promise("b");
    let c = named_promise("c");
    let mut settled = BTreeMap::new();

    // Act
    let all = PromiseCombinator::All(vec![
        PromiseCombinator::Promise(a.clone()),
        PromiseCombinator::Promise(b.clone()),
    ]);

    // Assert
    assert_eq!(all.evaluate(&settled, at(10)), CombinatorOutcome::Pending);
    settled.insert(a.clone(), resolved(json!("a"), 1));
    assert_eq!(all.evaluate(&settled, at(10)), CombinatorOutcome::Pending);
    settled.insert(b.clone(), resolved(json!("b"), 2));
    assert!(matches!(
        all.evaluate(&settled, at(10)),
        CombinatorOutcome::Resolved { values, decided_by }
            if values.len() == 2 && decided_by == vec![a.clone(), b.clone()]
    ));

    let any = PromiseCombinator::Any(vec![
        PromiseCombinator::Promise(a.clone()),
        PromiseCombinator::Promise(b.clone()),
    ]);
    settled.insert(a.clone(), rejected("first", 3));
    settled.insert(b.clone(), resolved(json!("b"), 4));
    assert!(matches!(
        any.evaluate(&settled, at(10)),
        CombinatorOutcome::Rejected { error } if error.message == "first"
    ));

    let first_success = PromiseCombinator::FirstSuccess(vec![
        PromiseCombinator::Promise(a.clone()),
        PromiseCombinator::Promise(b.clone()),
    ]);
    let only_rejection = BTreeMap::from([(a.clone(), rejected("not yet", 1))]);
    assert_eq!(
        first_success.evaluate(&only_rejection, at(10)),
        CombinatorOutcome::Pending
    );
    assert!(matches!(
        first_success.evaluate(&settled, at(10)),
        CombinatorOutcome::Resolved { decided_by, .. } if decided_by == vec![b.clone()]
    ));
    let all_rejected = BTreeMap::from([
        (a.clone(), rejected("a rejected", 1)),
        (b.clone(), rejected("b rejected", 2)),
    ]);
    assert!(matches!(
        first_success.evaluate(&all_rejected, at(10)),
        CombinatorOutcome::Rejected { error } if error.message == "a rejected"
    ));

    let quorum = PromiseCombinator::Quorum {
        n: 2,
        members: vec![
            PromiseCombinator::Promise(a.clone()),
            PromiseCombinator::Promise(b.clone()),
            PromiseCombinator::Promise(c.clone()),
        ],
    };
    let impossible = BTreeMap::from([
        (a.clone(), rejected("a rejected", 1)),
        (b.clone(), rejected("b rejected", 2)),
    ]);
    assert!(matches!(
        quorum.evaluate(&impossible, at(10)),
        CombinatorOutcome::Rejected { error } if error.message == "a rejected"
    ));
    let quorum_success = BTreeMap::from([
        (a.clone(), resolved(json!("a"), 3)),
        (b.clone(), resolved(json!("b"), 1)),
        (c.clone(), resolved(json!("c"), 4)),
    ]);
    assert!(matches!(
        quorum.evaluate(&quorum_success, at(10)),
        CombinatorOutcome::Resolved { decided_by, .. } if decided_by == vec![b, a]
    ));

    let nested_timer = PromiseCombinator::Any(vec![
        PromiseCombinator::FirstSuccess(vec![PromiseCombinator::Promise(c)]),
        PromiseCombinator::Timer { wake_at: at(20) },
    ]);
    assert_eq!(
        nested_timer.evaluate(&BTreeMap::new(), at(19)),
        CombinatorOutcome::Pending
    );
    assert!(matches!(
        nested_timer.evaluate(&BTreeMap::new(), at(20)),
        CombinatorOutcome::Resolved { values, decided_by }
            if values.is_empty() && decided_by.is_empty()
    ));
}

#[test]
fn combinator_validation_is_iterative_and_cause_is_typed() {
    // Arrange
    let leaf = PromiseCombinator::Promise(named_promise("leaf"));

    // Act
    let too_many = PromiseCombinator::All(vec![leaf.clone(), leaf.clone()]);

    // Assert
    assert!(matches!(
        too_many.validate(&CombinatorLimits {
            max_leaves: 1,
            max_depth: 4,
        }),
        Err(CoreError::CombinatorTooLarge { max: 1, actual: 2 })
    ));
    let too_deep =
        PromiseCombinator::All(vec![PromiseCombinator::All(vec![PromiseCombinator::All(
            vec![leaf.clone()],
        )])]);
    assert!(matches!(
        too_deep.validate(&CombinatorLimits {
            max_leaves: 64,
            max_depth: 1,
        }),
        Err(CoreError::CombinatorTooDeep { max: 1 })
    ));
    let invalid_quorum = PromiseCombinator::Quorum {
        n: 2,
        members: vec![leaf.clone()],
    };
    assert!(matches!(
        invalid_quorum.validate(&CombinatorLimits::default()),
        Err(CoreError::CombinatorInvalid { .. })
    ));
    let cause = PromiseCombinator::Any(vec![leaf, PromiseCombinator::Timer { wake_at: at(30) }])
        .suspension_cause();
    assert!(matches!(
        cause,
        SuspensionCause::Composite {
            mode: CompositionMode::Any,
            members,
        } if members.len() == 2
    ));
}

proptest! {
    #[test]
    fn combinator_evaluation_is_independent_from_settle_insertion_order(
        resolved_flags in CollectionVec(any::<bool>(), 3),
        values in CollectionVec(any::<i64>(), 3),
        settled_at in CollectionVec(0i64..1_000, 3),
    ) {
        let promises = [named_promise("a"), named_promise("b"), named_promise("c")];
        let composition = PromiseCombinator::Quorum {
            n: 2,
            members: promises
                .iter()
                .cloned()
                .map(PromiseCombinator::Promise)
                .collect(),
        };
        let entries = promises
            .iter()
            .enumerate()
            .filter(|(index, _)| resolved_flags[*index])
            .map(|(index, promise)| {
                (promise.clone(), resolved(json!(values[index]), settled_at[index]))
            })
            .collect::<Vec<_>>();
        let forward = entries.iter().cloned().collect::<BTreeMap<_, _>>();
        let reverse = entries.iter().rev().cloned().collect::<BTreeMap<_, _>>();
        prop_assert_eq!(
            composition.evaluate(&forward, at(1_000)),
            composition.evaluate(&reverse, at(1_000)),
        );
        let leaves = composition.leaves();
        prop_assert_eq!(leaves.len(), 3);
        prop_assert_eq!(leaves.iter().collect::<BTreeSet<_>>().len(), 3);
    }
}
