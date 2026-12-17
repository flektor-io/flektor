//! Worker hello, activation, and flow-control records for streamed execution.
//!
//! These contracts bound protocol data and make routing and reachability
//! decisions explicit at the worker boundary.

pub const STREAM_ACTIVATION_CAPABILITY: &str = "stream-activation-v1";
pub const MAX_BUILD_ID_BYTES: usize = 128;
pub const MAX_QUEUE_NAME_BYTES: usize = 128;
pub const MAX_QUEUES: usize = 128;
pub const MAX_WORKER_CAPABILITIES: usize = 128;
pub const MAX_WORKER_PORTS: usize = 256;
pub const MAX_ACTIVATION_TASK_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_ACTIVATION_RESULT_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_LEASE_TOKEN_BYTES: usize = 256;
pub const TOTAL_ROUTING_BASIS_POINTS: u16 = 10_000;

mod activation;
mod handshake;
mod routing;

pub use activation::*;
pub use handshake::*;
pub use routing::*;

#[cfg(test)]
mod tests {
    use crate::domain::context::ProductScope;
    use crate::domain::context::{Capability, Locality};
    use crate::domain::utils::VersionRange;
    use chrono::Utc;

    use crate::domain::context::{WorkerDescriptor, WorkerSelector, WorkerState};
    use crate::domain::deployment::BuildState;
    use crate::domain::error::{CoreError, ErrorCode, ErrorPhase, FlektorError};
    use crate::ports::OperatorManifest;
    use crate::ports::worker_stream::{
        Activation, ActivationCompletion, ActivationOutcome, ActivationWindow, BuildRoutingRule,
        BuildRoutingTable, FlowControl, MAX_ACTIVATION_RESULT_BYTES, MAX_ACTIVATION_TASK_BYTES,
        MAX_BUILD_ID_BYTES, MAX_QUEUE_NAME_BYTES, MAX_QUEUES, MAX_WORKER_CAPABILITIES,
        MAX_WORKER_PORTS, OnUnreachable, Reachability, STREAM_ACTIVATION_CAPABILITY,
        StreamWorkerAdmission, WorkerActivationReference, WorkerActivationSession, WorkerHello,
    };
    use std::collections::BTreeSet;

    fn activation(token: &str) -> Activation {
        Activation {
            activation_id: token.into(),
            delivery_attempt: 1,
            idempotency_key: token.into(),
            lease_token: token.into(),
            task: vec![1, 2, 3],
            fence: 7,
            lease_expires_at: Utc::now() + chrono::Duration::minutes(1),
        }
    }

    fn hello() -> WorkerHello {
        WorkerHello {
            worker_id: "worker-1".into(),
            build_id: "build-1".into(),
            deployment: None,
            worker_instance_id: String::new(),
            session_id: String::new(),
            contract_digest: String::new(),
            capabilities: BTreeSet::from([STREAM_ACTIVATION_CAPABILITY.into()]),
            available_slots: 2,
            queues: BTreeSet::from(["payments".into()]),
            protocol_min: 1,
            protocol_max: 1,
            operator_manifests: vec![],
            workflow_manifests: vec![],
            ports: BTreeSet::new(),
            draining: false,
            reconnect_manifest: vec![],
        }
    }

    fn worker(state: WorkerState) -> WorkerDescriptor {
        WorkerDescriptor {
            worker_id: "worker-1".into(),
            generation: 1,
            build_id: String::new(),
            available_slots: 1,
            active_leases: 0,
            labels: Default::default(),
            capabilities: Default::default(),
            ports: Default::default(),
            protocol_range: VersionRange::default(),
            scopes: Default::default(),
            capacity_class: "default".into(),
            engine_instance_id: None,
            engine_epoch: None,
            last_observed_at: Utc::now(),
            state,
        }
    }

    #[test]
    fn a_hello_that_advertises_too_much_is_rejected() {
        // Arrange
        let too_many_capabilities = WorkerHello {
            capabilities: (0..=MAX_WORKER_CAPABILITIES)
                .map(|index| format!("cap-{index}"))
                .collect(),
            ..hello()
        };
        let too_many_queues = WorkerHello {
            queues: (0..=MAX_QUEUES).map(|index| format!("q-{index}")).collect(),
            ..hello()
        };
        let long_queue = WorkerHello {
            queues: BTreeSet::from(["x".repeat(MAX_QUEUE_NAME_BYTES + 1)]),
            ..hello()
        };
        let long_build = WorkerHello {
            deployment: None,
            build_id: "x".repeat(MAX_BUILD_ID_BYTES + 1),
            ..hello()
        };
        let too_many_ports = WorkerHello {
            ports: (0..=MAX_WORKER_PORTS)
                .map(|index| format!("port-{index}"))
                .collect(),
            ..hello()
        };

        // Act
        let accepted = hello().validate();
        let rejected = [
            too_many_capabilities.validate(),
            too_many_queues.validate(),
            long_queue.validate(),
            long_build.validate(),
            too_many_ports.validate(),
        ];

        // Assert
        assert!(accepted.is_ok());
        assert!(rejected.iter().all(Result::is_err));
    }

    #[test]
    fn a_hello_rejects_invalid_operator_manifest_digests() {
        let arrange = OperatorManifest {
            kind: "acme.data:normalize".into(),
            name: "normalize".into(),
            version: "1.0.0".into(),
            package_id: "acme.data".into(),
            package_version: "1.0.0".into(),
            input_schema: serde_json::json!({"type": "object"}),
            output_schema: serde_json::json!({"type": "object"}),
            resource_limits: serde_json::Value::Null,
            schema_version: "1.0.0".into(),
            ..OperatorManifest::default()
        };
        let digest = arrange.computed_digest().expect("digest");
        let valid = serde_json::to_value(OperatorManifest {
            manifest_digest: Some(digest.clone()),
            ..arrange.clone()
        })
        .expect("manifest");
        let invalid = serde_json::to_value(OperatorManifest {
            manifest_digest: Some("sha256:invalid".into()),
            ..arrange
        })
        .expect("manifest");
        let valid_hello = WorkerHello {
            operator_manifests: vec![valid],
            ..hello()
        };
        let invalid_hello = WorkerHello {
            operator_manifests: vec![invalid],
            ..hello()
        };

        let act = (valid_hello.validate(), invalid_hello.validate());

        assert_eq!(
            digest,
            "sha256:d5dc40faf280d1b663aea5147fec74e7f0aa1aaa37eb6ff90532c8177768bdcb"
        );
        assert!(act.0.is_ok());
        assert!(act.1.is_err());
    }

    #[test]
    fn a_draining_or_unavailable_worker_receives_no_new_activation() {
        // Arrange
        let hello = hello();
        let selector = WorkerSelector::default();

        // Act
        let states = [
            WorkerState::Active,
            WorkerState::Draining,
            WorkerState::Unavailable,
            WorkerState::Stale,
        ]
        .map(|state| {
            hello
                .admit_against(&selector, &worker(state), "payments")
                .expect("admission")
                .is_some()
        });

        // Assert
        assert_eq!(states, [true, false, false, false]);
    }

    #[test]
    fn an_activation_payload_over_the_transport_limit_is_rejected() {
        // Arrange
        let activation = Activation {
            activation_id: "activation-1".into(),
            delivery_attempt: 1,
            idempotency_key: "activation-1".into(),
            lease_token: "lease-1".into(),
            task: vec![0; MAX_ACTIVATION_TASK_BYTES + 1],
            fence: 1,
            lease_expires_at: Utc::now() + chrono::Duration::minutes(1),
        };
        let completion = ActivationCompletion {
            activation_id: "activation-1".into(),
            session_id: "session-1".into(),
            lease_token: "lease-1".into(),
            fence: 1,
            outcome: ActivationOutcome::Succeeded(vec![0; MAX_ACTIVATION_RESULT_BYTES + 1]),
        };
        let oversized_details = serde_json::json!({
            "sample": vec![0; MAX_ACTIVATION_RESULT_BYTES + 1],
        });
        let oversized_error = ActivationCompletion {
            outcome: ActivationOutcome::Failed(Box::new(
                FlektorError::new(
                    ErrorCode::Internal,
                    ErrorPhase::Dispatch,
                    "bounded error message",
                )
                .with_details_object(oversized_details),
            )),
            ..completion.clone()
        };

        // Act
        let task = activation.validate();
        let result = completion.validate();
        let error = oversized_error.validate();

        // Assert
        assert!(task.is_err());
        assert!(result.is_err());
        assert!(error.is_err());
    }

    #[test]
    fn an_activation_window_reports_and_updates_its_flow_control() {
        // Arrange
        let mut window = ActivationWindow::new(2);

        // Act
        let initial = window.flow_control();
        window.admit(&activation("lease-1")).expect("admits");
        let duplicated = window.admit(&activation("lease-1"));
        let widened = window.update(FlowControl { available_slots: 4 });
        let exact_snapshot = window.update(FlowControl { available_slots: 1 });
        let after = window.flow_control();

        // Assert
        assert_eq!(initial.available_slots, 2);
        assert!(duplicated.is_err());
        assert!(widened.is_ok());
        assert!(exact_snapshot.is_ok());
        assert_eq!(after.available_slots, 1);
    }

    #[test]
    fn a_zero_slot_session_can_reconnect_but_cannot_accept_new_work() {
        // Arrange
        let unreachable = StreamWorkerAdmission {
            worker_id: "worker-1".into(),
            build_id: "build-1".into(),
            queues: BTreeSet::new(),
            available_slots: 1,
            reachability: Reachability::Unreachable,
        };
        let without_slots = StreamWorkerAdmission {
            available_slots: 0,
            reachability: Reachability::Reachable,
            ..unreachable.clone()
        };
        let eligible = StreamWorkerAdmission {
            reachability: Reachability::Reachable,
            ..unreachable.clone()
        };

        // Act
        let refused = WorkerActivationSession::open(unreachable);
        let mut no_slots = WorkerActivationSession::open(without_slots).expect("reconnect session");
        let session = WorkerActivationSession::open(eligible).expect("session");
        let new_work = no_slots.admit(&activation("lease-1"));

        // Assert
        assert!(refused.is_err());
        assert!(new_work.is_err());
        assert_eq!(no_slots.flow_control().available_slots, 0);
        assert_eq!(no_slots.in_flight(), 0);
        assert_eq!(session.admission().worker_id, "worker-1");
        assert_eq!(session.flow_control().available_slots, 1);
        assert_eq!(session.in_flight(), 0);
    }

    #[test]
    fn a_disconnected_session_refuses_to_update_its_flow_control() {
        // Arrange
        let mut session = WorkerActivationSession::open(StreamWorkerAdmission {
            worker_id: "worker-1".into(),
            build_id: "build-1".into(),
            queues: BTreeSet::new(),
            available_slots: 1,
            reachability: Reachability::Reachable,
        })
        .expect("session");
        session.disconnect();

        // Act
        let result = session.update_flow_control(FlowControl { available_slots: 2 });

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn a_routing_table_needs_rules_that_are_unique_and_add_up() {
        // Arrange
        let empty = BuildRoutingTable { rules: Vec::new() };
        let over_weight = BuildRoutingTable {
            rules: vec![BuildRoutingRule {
                build_id: "build-a".into(),
                compatible_builds: BTreeSet::new(),
                weight_basis_points: 10_001,
            }],
        };
        let duplicated = BuildRoutingTable {
            rules: vec![
                BuildRoutingRule {
                    build_id: "build-a".into(),
                    compatible_builds: BTreeSet::new(),
                    weight_basis_points: 5_000,
                },
                BuildRoutingRule {
                    build_id: "build-a".into(),
                    compatible_builds: BTreeSet::new(),
                    weight_basis_points: 5_000,
                },
            ],
        };
        let short = BuildRoutingTable {
            rules: vec![BuildRoutingRule {
                build_id: "build-a".into(),
                compatible_builds: BTreeSet::new(),
                weight_basis_points: 9_999,
            }],
        };
        let long_compatible = BuildRoutingTable {
            rules: vec![BuildRoutingRule {
                build_id: "build-a".into(),
                compatible_builds: BTreeSet::from(["x".repeat(MAX_BUILD_ID_BYTES + 1)]),
                weight_basis_points: 10_000,
            }],
        };

        // Act
        let results = [
            empty.validate(),
            over_weight.validate(),
            duplicated.validate(),
            short.validate(),
            long_compatible.validate(),
        ];

        // Assert
        assert!(results.iter().all(Result::is_err));
    }

    #[test]
    fn a_build_is_compatible_with_itself_and_with_what_it_declares() {
        // Arrange
        let table = BuildRoutingTable {
            rules: vec![BuildRoutingRule {
                build_id: "build-a".into(),
                compatible_builds: BTreeSet::from(["build-b".to_string()]),
                weight_basis_points: 10_000,
            }],
        };

        // Act
        let itself = table.is_compatible("build-a", "build-a");
        let declared = table.is_compatible("build-a", "build-b");
        let foreign = table.is_compatible("build-a", "build-c");
        let unknown = table.is_compatible("build-z", "build-a");

        // Assert
        assert!(itself);
        assert!(declared);
        assert!(!foreign);
        assert!(!unknown);
    }

    #[test]
    fn an_unreachable_pinned_build_fails_when_the_policy_says_so() {
        // Arrange
        let table = BuildRoutingTable {
            rules: vec![BuildRoutingRule {
                build_id: "build-a".into(),
                compatible_builds: BTreeSet::new(),
                weight_basis_points: 10_000,
            }],
        };

        // Act
        let failed = table.select_for_attempt(
            "execution-1",
            "node-1",
            2,
            Some("build-a"),
            Reachability::Unreachable,
            OnUnreachable::Fail,
        );

        // Assert
        assert!(failed.is_err_and(|error| {
            matches!(error, CoreError::InvalidCommand { reason: message } if message.contains("unreachable"))
        }));
    }

    #[test]
    fn the_activation_window_never_exceeds_the_worker_slots() {
        // Arrange
        let mut window = ActivationWindow::new(1);

        // Act
        let first = window.admit(&activation("lease-1"));
        let over_capacity = window.admit(&activation("lease-2"));
        let in_flight = window.in_flight();
        let completed = window.complete("lease-1");
        let after_completion = window.admit(&activation("lease-2"));

        // Assert
        assert!(first.is_ok());
        assert!(over_capacity.is_err());
        assert_eq!(in_flight, 1);
        assert!(completed);
        assert!(after_completion.is_ok());
    }

    #[test]
    fn routing_is_deterministic_and_needs_the_full_weight() {
        // Arrange
        let table = BuildRoutingTable {
            rules: vec![
                BuildRoutingRule {
                    build_id: "build-a".into(),
                    compatible_builds: BTreeSet::new(),
                    weight_basis_points: 7_500,
                },
                BuildRoutingRule {
                    build_id: "build-b".into(),
                    compatible_builds: BTreeSet::new(),
                    weight_basis_points: 2_500,
                },
            ],
        };

        // Act
        let first = table
            .select_build("execution-1", "node-1", 0)
            .expect("build");
        let again = table
            .select_build("execution-1", "node-1", 0)
            .expect("build");
        let validated = table.validate();
        let pinned = table
            .select_for_attempt(
                "execution-1",
                "node-1",
                1,
                Some("build-a"),
                Reachability::Reachable,
                OnUnreachable::Fail,
            )
            .expect("build");

        // Assert
        assert_eq!(first, again);
        assert!(validated.is_ok());
        assert_eq!(pinned, "build-a");
    }

    #[test]
    fn a_hello_needs_the_stream_capability_to_be_pushed_to() {
        // Arrange
        let mut hello = WorkerHello {
            worker_id: "worker-1".into(),
            build_id: "build-1".into(),
            deployment: None,
            worker_instance_id: String::new(),
            session_id: String::new(),
            contract_digest: String::new(),
            capabilities: BTreeSet::new(),
            available_slots: 4,
            queues: BTreeSet::new(),
            protocol_min: 1,
            protocol_max: 1,
            operator_manifests: vec![],
            workflow_manifests: vec![],
            ports: BTreeSet::new(),
            draining: false,
            reconnect_manifest: vec![],
        };

        // Act
        let without = hello.supports_stream_activation();
        hello
            .capabilities
            .insert(STREAM_ACTIVATION_CAPABILITY.into());
        let with = hello.supports_stream_activation();

        // Assert
        assert!(!without);
        assert!(with);
    }

    #[test]
    fn deployment_build_uses_optional_name_and_validates_its_immutable_manifest() {
        // Arrange
        let mut hello = hello();
        hello.contract_digest = format!("sha256:{}", "a".repeat(64));
        hello.workflow_manifests = vec![serde_json::json!({
            "id": "payments",
            "version": "1.2.3",
            "manifestDigest": format!("sha256:{}", "b".repeat(64))
        })];
        let scope = ProductScope::new("org", "payments", "prod").expect("scope");

        // Act
        let default_deployment = hello
            .deployment_build(scope.clone(), Utc::now())
            .expect("default deployment build");
        hello.deployment = Some("canary".into());
        let canary = hello
            .deployment_build(scope, Utc::now())
            .expect("named deployment build");
        let mut invalid = hello;
        invalid.contract_digest.clear();
        let missing_digest = invalid.deployment_build(
            ProductScope::new("org", "payments", "prod").expect("scope"),
            Utc::now(),
        );

        // Assert
        assert_eq!(default_deployment.deployment.name, "default");
        assert_eq!(default_deployment.state, BuildState::Registered);
        assert_eq!(default_deployment.workflows[0].workflow_id, "payments");
        assert_eq!(canary.deployment.name, "canary");
        assert!(missing_digest.is_err());
    }

    #[test]
    fn a_hello_is_admitted_only_by_an_active_matching_placement() {
        // Arrange
        let mut hello = WorkerHello {
            worker_id: "worker-1".into(),
            build_id: "build-1".into(),
            deployment: None,
            worker_instance_id: String::new(),
            session_id: String::new(),
            contract_digest: String::new(),
            capabilities: BTreeSet::from([STREAM_ACTIVATION_CAPABILITY.into()]),
            available_slots: 2,
            queues: BTreeSet::from(["payments".into()]),
            protocol_min: 1,
            protocol_max: 1,
            operator_manifests: vec![],
            workflow_manifests: vec![],
            ports: BTreeSet::new(),
            draining: false,
            reconnect_manifest: vec![],
        };
        let worker = WorkerDescriptor {
            worker_id: "worker-1".into(),
            generation: 1,
            build_id: "build-1".into(),
            available_slots: 2,
            active_leases: 0,
            labels: Default::default(),
            capabilities: BTreeSet::from([Capability::new("payments").unwrap()]),
            ports: Default::default(),
            protocol_range: VersionRange::default(),
            scopes: Default::default(),
            capacity_class: "default".into(),
            engine_instance_id: None,
            engine_epoch: None,
            last_observed_at: Utc::now(),
            state: WorkerState::Active,
        };
        let selector = WorkerSelector {
            required_capabilities: BTreeSet::from([Capability::new("payments").unwrap()]),
            locality: Locality::Any,
            ..WorkerSelector::default()
        };

        // Act
        let admission = hello
            .admit_against(&selector, &worker, "payments")
            .expect("admission")
            .expect("active matching worker should be admitted");
        hello.queues.clear();
        let without_queue = hello
            .admit_against(&selector, &worker, "payments")
            .expect("admission");
        let without_filter = hello
            .admit_against(&selector, &worker, "")
            .expect("admission");

        // Assert
        assert_eq!(admission.build_id, "build-1");
        assert!(without_queue.is_none());
        assert!(without_filter.is_some());
    }

    #[test]
    fn a_hello_is_refused_when_the_worker_or_the_slots_do_not_match() {
        // Arrange
        let selector = WorkerSelector::default();
        let base = WorkerDescriptor {
            worker_id: "worker-1".into(),
            generation: 1,
            build_id: "build-1".into(),
            available_slots: 1,
            active_leases: 0,
            labels: Default::default(),
            capabilities: Default::default(),
            ports: Default::default(),
            protocol_range: VersionRange::default(),
            scopes: Default::default(),
            capacity_class: "default".into(),
            engine_instance_id: None,
            engine_epoch: None,
            last_observed_at: Utc::now(),
            state: WorkerState::Active,
        };
        let hello = WorkerHello {
            worker_id: "worker-1".into(),
            build_id: "build-1".into(),
            deployment: None,
            worker_instance_id: String::new(),
            session_id: String::new(),
            contract_digest: String::new(),
            capabilities: BTreeSet::from([STREAM_ACTIVATION_CAPABILITY.into()]),
            available_slots: 1,
            queues: BTreeSet::from(["payments".into()]),
            protocol_min: 1,
            protocol_max: 1,
            operator_manifests: vec![],
            workflow_manifests: vec![],
            ports: BTreeSet::new(),
            draining: false,
            reconnect_manifest: vec![],
        };
        let mut no_capability = hello.clone();
        no_capability.capabilities.clear();
        let mut no_slots = hello.clone();
        no_slots.available_slots = 0;

        // Act
        let inactive = [WorkerState::Draining, WorkerState::Stale].map(|state| {
            hello
                .admit_against(&selector, &base.clone().with_state(state), "payments")
                .expect("admission")
        });
        let without_capability = no_capability
            .admit_against(&selector, &base, "payments")
            .expect("admission");
        let without_slots = no_slots
            .admit_against(&selector, &base, "payments")
            .expect("admission");
        let worker = WorkerDescriptor {
            worker_id: "worker-1".into(),
            ..base
        };
        let other_queue = hello
            .admit_against(&selector, &worker, "other")
            .expect("admission");

        // Assert
        assert!(inactive.iter().all(Option::is_none));
        assert!(without_capability.is_none());
        assert!(without_slots.is_none());
        assert!(other_queue.is_none());
    }

    #[test]
    fn an_activation_session_enforces_its_slots_and_its_disconnect() {
        // Arrange
        let admission = StreamWorkerAdmission {
            worker_id: "worker-1".into(),
            build_id: "build-1".into(),
            queues: BTreeSet::new(),
            available_slots: 1,
            reachability: Reachability::Reachable,
        };
        let mut session = WorkerActivationSession::open(admission).expect("session");

        // Act
        let first = session.admit(&activation("lease-1"));
        let over_capacity = session.admit(&activation("lease-2"));
        let completed = session.complete("lease-1");
        let after_completion = session.admit(&activation("lease-2"));
        session.disconnect();
        let connected = session.is_connected();
        let after_disconnect = session.admit(&activation("lease-3"));
        let completed_after_disconnect = session.complete("lease-2");

        // Assert
        assert!(first.is_ok());
        assert!(over_capacity.is_err());
        assert!(completed);
        assert!(after_completion.is_ok());
        assert!(!connected);
        assert!(after_disconnect.is_err());
        assert!(!completed_after_disconnect);
    }

    #[test]
    fn a_reconnect_manifest_rehydrates_active_activation_ids() {
        let admission = StreamWorkerAdmission {
            worker_id: "worker-1".into(),
            build_id: "build-1".into(),
            queues: BTreeSet::new(),
            available_slots: 1,
            reachability: Reachability::Reachable,
        };
        let mut session = WorkerActivationSession::open(admission).expect("session");
        let references = vec![WorkerActivationReference {
            activation_id: "activation-1".into(),
            lease_token: "lease-1".into(),
            fence: 1,
        }];

        let act = (
            session.reconcile(&references),
            session.flow_control(),
            session.in_flight(),
            session.complete("activation-1"),
        );

        assert!(act.0.is_ok());
        assert_eq!(act.1.available_slots, 1);
        assert_eq!(act.2, 1);
        assert!(act.3);
    }

    #[test]
    fn a_worker_with_zero_free_slots_can_reconcile_its_active_lease() {
        let mut session = WorkerActivationSession::open(StreamWorkerAdmission {
            worker_id: "worker-1".into(),
            build_id: "build-1".into(),
            queues: BTreeSet::new(),
            available_slots: 0,
            reachability: Reachability::Reachable,
        })
        .expect("session with no free slots");
        let references = vec![WorkerActivationReference {
            activation_id: "activation-1".into(),
            lease_token: "lease-1".into(),
            fence: 1,
        }];

        session
            .reconcile(&references)
            .expect("reconcile active lease");

        assert_eq!(session.flow_control().available_slots, 0);
        assert_eq!(session.in_flight(), 1);
    }

    #[test]
    fn flow_control_tracks_worker_available_slots_while_activations_are_in_flight() {
        // Arrange
        let mut session = WorkerActivationSession::open(StreamWorkerAdmission {
            worker_id: "worker-1".into(),
            build_id: "build-1".into(),
            queues: BTreeSet::new(),
            available_slots: 2,
            reachability: Reachability::Reachable,
        })
        .expect("session");
        session.admit(&activation("lease-1")).expect("admits");

        // Act
        let shrunk = session.update_flow_control(FlowControl { available_slots: 0 });
        let available_after_update = session.flow_control().available_slots;
        let completion = ActivationCompletion {
            activation_id: "activation-1".into(),
            session_id: "session-1".into(),
            lease_token: "lease-1".into(),
            fence: 3,
            outcome: ActivationOutcome::Succeeded(vec![1]),
        }
        .validate();

        // Assert
        assert!(shrunk.is_ok());
        assert_eq!(available_after_update, 0);
        assert!(completion.is_ok());
    }

    #[test]
    fn worker_free_slot_snapshot_is_not_subtracted_again_by_the_server_window() {
        let mut session = WorkerActivationSession::open(StreamWorkerAdmission {
            worker_id: "worker-1".into(),
            build_id: "build-1".into(),
            queues: BTreeSet::new(),
            available_slots: 2,
            reachability: Reachability::Reachable,
        })
        .expect("session");
        session
            .admit(&activation("activation-1"))
            .expect("first activation");

        session
            .update_flow_control(FlowControl { available_slots: 1 })
            .expect("worker reports one free slot");
        let second = session.admit(&activation("activation-2"));

        assert!(second.is_ok());
        assert_eq!(session.flow_control().available_slots, 0);
        assert_eq!(session.in_flight(), 2);
    }

    #[test]
    fn a_retry_keeps_its_pinned_build_unless_rerouting_is_explicit() {
        // Arrange
        let table = BuildRoutingTable {
            rules: vec![
                BuildRoutingRule {
                    build_id: "build-a".into(),
                    compatible_builds: BTreeSet::new(),
                    weight_basis_points: 5_000,
                },
                BuildRoutingRule {
                    build_id: "build-b".into(),
                    compatible_builds: BTreeSet::new(),
                    weight_basis_points: 5_000,
                },
            ],
        };

        // Act
        let reachable = table
            .select_for_attempt(
                "execution-1",
                "node-1",
                2,
                Some("build-a"),
                Reachability::Reachable,
                OnUnreachable::Reroute,
            )
            .expect("build");
        let paused = table.select_for_attempt(
            "execution-1",
            "node-1",
            2,
            Some("build-a"),
            Reachability::Unreachable,
            OnUnreachable::Pause,
        );
        let rerouted = table
            .select_for_attempt(
                "execution-1",
                "node-1",
                2,
                Some("build-a"),
                Reachability::Unreachable,
                OnUnreachable::Reroute,
            )
            .expect("build");

        // Assert
        assert_eq!(reachable, "build-a");
        assert!(paused.is_err());
        assert!(matches!(rerouted.as_str(), "build-a" | "build-b"));
    }
}
