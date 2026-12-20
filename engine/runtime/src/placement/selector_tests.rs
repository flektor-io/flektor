use crate::domain::context::MAX_CAPABILITY_BYTES;
use crate::domain::context::{Capability, WorkerDescriptor, WorkerState};
use crate::domain::utils::{Version, VersionRange};
use crate::placement::selector::{
    Duration, LimitSource, MAX_NAMED_QUEUE_ID_BYTES, NamedQueue, PlacementConfig,
    QueueLimitDecision, Scope, WorkerSelector, combine_concurrency,
};

use chrono::Utc;
use std::collections::{BTreeMap, BTreeSet};

fn descriptor(worker_id: &str, labels: &[(&str, &str)], capabilities: &[&str]) -> WorkerDescriptor {
    let mut label_map = BTreeMap::new();
    for (key, value) in labels {
        label_map.insert((*key).to_string(), (*value).to_string());
    }
    let mut capability_set = BTreeSet::new();
    for capability in capabilities {
        capability_set.insert(Capability::new(*capability).unwrap());
    }
    WorkerDescriptor {
        worker_id: worker_id.into(),
        generation: 1,
        engine_instance_id: None,
        engine_epoch: None,
        build_id: "build-1".into(),
        available_slots: 2,
        active_leases: 0,
        labels: label_map,
        capabilities: capability_set,
        ports: BTreeSet::new(),
        protocol_range: VersionRange::default(),
        scopes: BTreeSet::from([Scope::new("prod").unwrap()]),
        capacity_class: "default".into(),
        last_observed_at: Utc::now(),
        state: WorkerState::Active,
    }
}

#[test]
fn max_worker_slots_defaults_to_host_concurrency() {
    // Arrange
    let placement = PlacementConfig::default();
    let host_concurrency = 32;

    // Act
    let effective = placement.effective_worker_slots(host_concurrency);

    // Assert
    assert_eq!(effective, 32);
}

#[test]
fn configured_max_worker_slots_overrides_host_concurrency() {
    // Arrange
    let placement = PlacementConfig {
        max_worker_slots: Some(8),
        ..PlacementConfig::default()
    };

    // Act
    let effective = placement.effective_worker_slots(32);

    // Assert
    assert_eq!(effective, 8);
}

#[test]
fn zero_max_worker_slots_is_rejected() {
    // Arrange
    let placement = PlacementConfig {
        max_worker_slots: Some(0),
        ..PlacementConfig::default()
    };

    // Act
    let result = placement.validate();

    // Assert
    assert!(result.is_err());
}

fn selector(required: &[(&str, &str)], capabilities: &[&str]) -> WorkerSelector {
    let mut required_labels = BTreeMap::new();
    for (key, value) in required {
        required_labels.insert((*key).to_string(), (*value).to_string());
    }
    let mut required_capabilities = BTreeSet::new();
    for capability in capabilities {
        required_capabilities.insert(Capability::new(*capability).unwrap());
    }
    WorkerSelector {
        required_labels,
        required_capabilities,
        ..WorkerSelector::default()
    }
}

#[test]
fn an_empty_selector_matches_any_active_worker() {
    let arrange = (WorkerSelector::default(), descriptor("w1", &[], &[]));
    let act = WorkerSelector::match_selector(&arrange.0, &arrange.1);
    let assert = (act.matched, act.missing_labels, act.missing_capabilities);

    assert!(assert.0);
    assert!(assert.1.is_empty());
    assert!(assert.2.is_empty());
}

#[test]
fn exact_label_matching_reports_the_missing_key() {
    let arrange = (
        selector(&[("gpu", "nvidia-a100")], &[]),
        descriptor("w1", &[("os", "linux")], &[]),
    );
    let act = WorkerSelector::match_selector(&arrange.0, &arrange.1);
    let assert = (act.matched, act.missing_labels);

    assert!(!assert.0);
    assert_eq!(assert.1, BTreeSet::from(["gpu".to_string()]));
}

#[test]
fn missing_capability_is_reported_and_aggregated() {
    let arrange = (
        selector(&[], &["linux", "gpu"]),
        descriptor("w1", &[], &["linux", "docker"]),
    );
    let act = WorkerSelector::match_selector(&arrange.0, &arrange.1);
    let missing = act.missing();
    let assert = (act.matched, act.missing_capabilities, missing);

    assert!(!assert.0);
    assert_eq!(assert.1, BTreeSet::from([Capability::new("gpu").unwrap()]));
    assert!(assert.2.0.is_empty());
    assert_eq!(assert.2.1.len(), 1);
}

#[test]
fn a_draining_worker_is_never_eligible() {
    let arrange = (
        WorkerSelector::default(),
        descriptor("w1", &[], &[]).with_state(WorkerState::Draining),
    );
    let act = WorkerSelector::match_selector(&arrange.0, &arrange.1);
    let assert = act.matched;

    assert!(!assert);
}

#[test]
fn a_stale_worker_is_never_eligible() {
    let arrange = (
        WorkerSelector::default(),
        descriptor("w1", &[], &[]).with_state(WorkerState::Stale),
    );
    let act = WorkerSelector::match_selector(&arrange.0, &arrange.1);
    let assert = act.matched;

    assert!(!assert);
}

#[test]
fn forbidden_label_rejects_even_with_all_requirements_met() {
    let arrange = {
        let worker = descriptor("w1", &[("env", "dev")], &[]);
        let mut selector = selector(&[], &[]);
        selector.forbidden_labels = Some(BTreeMap::from([("env".into(), "dev".into())]));
        (selector, worker)
    };
    let act = WorkerSelector::match_selector(&arrange.0, &arrange.1);
    let assert = (act.matched, act.rejected_by_forbidden_label);

    assert!(!assert.0);
    assert!(assert.1);
}

#[test]
fn scope_mismatch_rejects() {
    let arrange = {
        let mut worker = descriptor("w1", &[], &[]);
        worker.scopes = BTreeSet::from([Scope::new("staging").unwrap()]);
        let mut selector = selector(&[], &[]);
        selector.scope = Some(Scope::new("prod").unwrap());
        (selector, worker)
    };
    let act = WorkerSelector::match_selector(&arrange.0, &arrange.1);
    let assert = (act.matched, act.out_of_scope);

    assert!(!assert.0);
    assert!(assert.1);
}

#[test]
fn first_compatible_aggregates_missing_across_candidates() {
    let arrange = (
        selector(&[], &["gpu"]),
        descriptor("gpu", &[], &["gpu"]),
        descriptor("plain", &[], &[]),
    );
    let act = WorkerSelector::first_compatible(&arrange.0, [&arrange.1, &arrange.2]);
    let assert = {
        let (worker, result) = act.expect("gpu worker matches");
        (
            worker.worker_id.clone(),
            result
                .missing_capabilities
                .contains(&Capability::new("gpu").unwrap()),
        )
    };

    assert_eq!(assert.0, "gpu");
    assert!(assert.1);
}

#[test]
fn selector_fingerprint_is_stable_and_order_dependent() {
    let arrange = (
        selector(&[("a", "1")], &["gpu"]),
        selector(&[("a", "1")], &["gpu"]),
        selector(&[("a", "2")], &["gpu"]),
    );
    let act = (
        arrange.0.fingerprint(),
        arrange.1.fingerprint(),
        arrange.2.fingerprint(),
    );
    let assert = (act.0 == act.1, act.0 != act.2);

    assert!(assert.0);
    assert!(assert.1);
}

#[test]
fn a_permissive_selector_is_flagged() {
    let arrange = (WorkerSelector::default(), selector(&[("a", "1")], &[]));
    let act = (arrange.0.is_permissive(), arrange.1.is_permissive());
    let assert = act;

    assert!(assert.0);
    assert!(!assert.1);
}

#[test]
fn named_queue_combines_with_the_rule_book_taking_the_most_restrictive() {
    let arrange = [(10, Some(4)), (10, Some(20)), (10, None), (10, Some(10))];
    let act = arrange
        .iter()
        .map(|(queue, rule_book)| combine_concurrency(*queue, *rule_book))
        .collect::<Vec<_>>();
    let assert = act;

    assert_eq!(
        assert[0],
        QueueLimitDecision {
            concurrency_limit: 4,
            source: LimitSource::RuleBook,
        }
    );
    assert_eq!(
        assert[1],
        QueueLimitDecision {
            concurrency_limit: 10,
            source: LimitSource::Queue,
        }
    );
    assert_eq!(
        assert[2],
        QueueLimitDecision {
            concurrency_limit: 10,
            source: LimitSource::Queue,
        }
    );
    assert_eq!(
        assert[3],
        QueueLimitDecision {
            concurrency_limit: 10,
            source: LimitSource::Equal,
        }
    );
}

#[test]
fn validation_rejects_bounded_component_overflows() {
    let arrange = "x".repeat(MAX_CAPABILITY_BYTES + 1);
    let act = Capability::new(arrange);
    let assert = act.is_err();

    assert!(assert);
}

#[test]
fn protocol_incompatibility_is_flagged_separately() {
    let arrange = {
        let mut worker = descriptor("w1", &[], &[]);
        worker.protocol_range = VersionRange::new(Version::new(99, 0, 0), Version::new(99, 1, 0));
        (selector(&[], &[]), worker)
    };
    let act = WorkerSelector::match_selector(&arrange.0, &arrange.1);
    let assert = (act.matched, act.incompatible_protocol);

    assert!(!assert.0);
    assert!(assert.1);
}

#[test]
fn named_queue_validation_and_acceptance_cover_optional_selector_fields() {
    let arrange = {
        let queue = NamedQueue {
            queue_id: "payments".into(),
            concurrency_limit: 4,
            selector: Some(selector(&[("region", "ar")], &["gpu"])),
            default_priority: Some(3),
            scope: Some(Scope::new("prod").unwrap()),
            version: 1,
        };
        let invalid_concurrency = NamedQueue {
            concurrency_limit: 0,
            ..queue.clone()
        };
        let invalid_id = NamedQueue {
            queue_id: "x".repeat(MAX_NAMED_QUEUE_ID_BYTES + 1),
            ..queue.clone()
        };
        let config = PlacementConfig::default();
        (queue, invalid_concurrency, invalid_id, config)
    };
    let act = (
        arrange.0.accepts_workflow_queue(Some("payments")),
        arrange.0.accepts_workflow_queue(Some("other")),
        arrange.0.accepts_workflow_queue(None),
        arrange.0.validate(),
        arrange.1.validate(),
        arrange.2.validate(),
        arrange.0.vqueue_id().to_string(),
        arrange.3.validate(),
        arrange.3.stale_after(),
        PlacementConfig {
            stale_after_ms: 0,
            ..arrange.3.clone()
        }
        .validate(),
    );
    let assert = (
        act.0,
        act.1,
        act.2,
        act.3.is_ok(),
        act.4.is_err(),
        act.5.is_err(),
        act.6,
        act.7.is_ok(),
        act.8,
        act.9.is_err(),
    );

    assert!(assert.0);
    assert!(!assert.1);
    assert!(!assert.2);
    assert!(assert.3);
    assert!(assert.4);
    assert!(assert.5);
    assert_eq!(assert.6, "vq:named:payments");
    assert!(assert.7);
    assert_eq!(assert.8, Duration::from_millis(60_000));
    assert!(assert.9);
}
