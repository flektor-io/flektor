use std::slice::from_ref as SliceFromRef;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use crate::code::code_contracts::{
    CodeBoundaryOutcome, CodeInvocationIdentity, CodePayload, CodeProgress, CodeVersionDecision,
};
use crate::code::code_runtime::{
    CodeContext, CodeError, CodeFuture, CombinatorError, ResolveError,
};
use crate::code::shared_core::internal::Progress;
use crate::code::shared_core::{CoreVm, TakeOutput, VmError, VmOptions};
use flektor_contracts::domain::context::ExecutionRef;
use flektor_contracts::domain::context::ProductScope;
use flektor_contracts::domain::runtime::{PinnedProtocol, ProtocolVersion};
use flektor_contracts::domain::workflow::WorkflowRef;
use flektor_contracts::ports::LogLevel;
use flektor_core::engine_api::service::{
    Command, CommandMessage, DurableFuture, Failure, FrameCodec,
    InvocationTarget as ServiceInvocationTarget, NotificationMessage, ServiceFrame, ServiceLimits,
    StartMessage, StateEntry, ValueOrFailure,
};
use sha2::{Digest, Sha256};

use super::replay_code;
use crate::code::code_runtime::{MAX_FUTURE_DEPTH, resolve};

fn start() -> StartMessage {
    StartMessage {
        invocation_id: "inv".into(),
        debug_id: "debug".into(),
        target: ServiceInvocationTarget {
            namespace: "default".into(),
            environment: None,
            workflow: "demo".into(),
            version: "1.0.0".into(),
            version_tag: None,
            key: "key".into(),
            handler: "run".into(),
        },
        key: "key".into(),
        known_entries: 0,
        state: vec![StateEntry {
            key: b"input".to_vec(),
            value: b"value".to_vec(),
            content_type: "text/plain".into(),
        }],
        partial_state: false,
        random_seed: 7,
        idempotency_key: "id".into(),
        protocol: PinnedProtocol::new(ProtocolVersion::V1, Default::default()),
        code_revision: "rev".into(),
        deployment_id: None,
        now: chrono::DateTime::from_timestamp(1_767_262_080, 0).expect("timestamp"),
    }
}

fn ctx() -> CodeContext {
    CodeContext::new(CoreVm::new(
        start(),
        Vec::new(),
        Vec::new(),
        VmOptions::default(),
    ))
}

fn ctx_with_journal(journal: Vec<CommandMessage>) -> CodeContext {
    let options = VmOptions {
        strict_fingerprints: false,
        ..VmOptions::default()
    };
    CodeContext::new(CoreVm::new(start(), journal, Vec::new(), options))
}

fn journal_entry(command: Command) -> CommandMessage {
    CommandMessage {
        index: 0,
        fingerprint: command.fingerprint(),
        command,
    }
}

#[tokio::test]
async fn version_first_use_selects_max_and_repeated_ids_keep_the_first_value() {
    let mut context = ctx();

    let first = context
        .version("new-check", 1, 2)
        .await
        .expect("first version");
    let repeated = context
        .version("new-check", 1, 3)
        .await
        .expect("repeated version");
    let batch = context
        .into_command_batch(
            0,
            0,
            CodeProgress::completed(CodePayload::inline_json(&serde_json::Value::Null).unwrap()),
        )
        .expect("batch");

    assert_eq!(first, 2);
    assert_eq!(repeated, 2);
    assert_eq!(batch.commands.len(), 0);
    assert_eq!(batch.version_decisions.len(), 1);
    assert_eq!(batch.version_decisions[0].version, 2);
}

#[tokio::test]
async fn version_uses_min_before_an_old_command_and_max_after_it() {
    let old = journal_entry(Command::Sleep {
        duration_ms: 10,
        completion_id: 1,
        name: None,
    });
    let mut before = ctx_with_journal(vec![old.clone()]);
    let before_version = before
        .version("insert-before", 1, 2)
        .await
        .expect("version");

    let mut after = ctx_with_journal(vec![old]);
    after.run("old-command").expect("replay old command");
    let after_version = after.version("insert-after", 1, 2).await.expect("version");

    assert_eq!(before_version, 1);
    assert_eq!(after_version, 2);
}

#[tokio::test]
async fn version_replays_a_decision_and_rejects_an_unsupported_journaled_value() {
    let history = [CodeVersionDecision {
        change_id: "retired-branch".into(),
        version: 1,
        command_index: 0,
    }];
    let mut replay = ctx()
        .with_version_history(history.clone())
        .expect("history");
    assert_eq!(
        replay
            .version("retired-branch", 1, 2)
            .await
            .expect("replay"),
        1
    );
    assert_eq!(
        replay
            .version("retired-branch", 1, 2)
            .await
            .expect("repeat"),
        1
    );

    let mut unsupported = ctx().with_version_history(history).expect("history");
    let result = unsupported.version("retired-branch", 2, 2).await;

    assert!(matches!(
        result,
        Err(CodeError::VersionUnsupported {
            journaled: 1,
            min_supported: 2,
            max_supported: 2,
            ..
        })
    ));
}

#[test]
fn workflow_target_builds_a_run_invocation() {
    // Arrange
    let target = WorkflowRef::in_scope("prod", "staging", "orders", "2.0.0");

    // Act
    let invocation = ctx().workflow_ref(target).invocation_target();

    // Assert
    assert_eq!(invocation.namespace, "prod");
    assert_eq!(invocation.environment.as_deref(), Some("staging"));
    assert_eq!(invocation.workflow, "orders");
    assert_eq!(invocation.version, "2.0.0");
    assert_eq!(invocation.handler, "run");
    assert!(invocation.key.is_empty());
}

#[test]
fn workflow_client_records_calls_with_a_scoped_version_tag() {
    // Arrange
    let mut context = ctx();
    let target = WorkflowRef::in_scope_by_tag("billing", "staging", "charge", "stable");

    // Act
    let future = context
        .workflow_ref(target)
        .run(b"{}".to_vec(), "application/json")
        .expect("workflow call");
    let journal = context.into_vm().journal_snapshot();
    let command = serde_json::to_value(&journal[0].command).expect("command JSON");

    // Assert
    assert_eq!(future.tree, DurableFuture::Completion { id: 1 });
    assert_eq!(command["command"], "call");
    assert_eq!(command["target"]["namespace"], "billing");
    assert_eq!(command["target"]["environment"], "staging");
    assert_eq!(command["target"]["workflow"], "charge");
    assert_eq!(command["target"]["versionTag"], "stable");
}

#[test]
fn workflow_client_derives_or_preserves_idempotency_keys_for_async_calls() {
    // Arrange
    let mut context = ctx();

    // Act
    let mut client = context.workflow("orders", "2.0.0");
    client
        .call_async(b"first".to_vec(), "text/plain", "")
        .expect("derived idempotency key");
    client
        .call_async(b"second".to_vec(), "text/plain", "manual-key")
        .expect("explicit idempotency key");
    drop(client);
    let journal = context.into_vm().journal_snapshot();
    let derived = serde_json::to_value(&journal[0].command).expect("derived command");
    let explicit = serde_json::to_value(&journal[1].command).expect("explicit command");

    // Assert
    assert_eq!(derived["idempotency_key"], "workflow-call/inv/orders/2.0.0");
    assert_eq!(explicit["idempotency_key"], "manual-key");
}

#[test]
fn workflow_client_attaches_and_reads_child_execution_output() {
    // Arrange
    let mut context = ctx();
    let execution = ExecutionRef::new("child", "run").expect("execution reference");

    // Act
    let mut client = context.workflow("parent", "1.0.0");
    let attached = client.attach(execution.clone()).expect("attach child");
    let output = client.output(execution).expect("read child output");
    drop(client);
    let journal = context.into_vm().journal_snapshot();
    let commands = journal
        .iter()
        .map(|entry| serde_json::to_value(&entry.command).expect("command JSON"))
        .collect::<Vec<_>>();

    // Assert
    assert_eq!(attached.tree, DurableFuture::Completion { id: 1 });
    assert_eq!(output.tree, DurableFuture::Completion { id: 2 });
    assert_eq!(commands[0]["command"], "attach");
    assert_eq!(commands[1]["command"], "get_output");
}

#[tokio::test]
async fn code_boundaries_record_and_replay_committed_results() {
    // Arrange
    let identity = CodeInvocationIdentity::new(
        ProductScope::default(),
        ExecutionRef::new("boundary-run", "main").expect("execution reference"),
        "main",
        1,
    )
    .expect("invocation identity");
    let mut context = ctx()
        .with_boundary_history(identity.clone(), Vec::new())
        .expect("empty history");

    // Act
    let result = context
        .boundary(
            "charge-card",
            serde_json::json!({"amount": 10}),
            |value| async move { Ok(value) },
        )
        .await
        .expect("execute boundary");
    let batch = context
        .into_command_batch(
            0,
            0,
            CodeProgress::completed(CodePayload::inline_json(&result).expect("progress payload")),
        )
        .expect("command batch");

    let committed = CodeBoundaryOutcome::success(
        "charge-card",
        identity
            .boundary_id("charge-card")
            .expect("stable boundary identity"),
        CodePayload::inline_json(&serde_json::json!({"charged": true})).expect("committed payload"),
    )
    .expect("committed boundary");
    let mut replay = ctx()
        .with_boundary_history(identity, [committed])
        .expect("committed history");
    let replayed = replay
        .boundary("charge-card", serde_json::Value::Null, |_| async {
            panic!("replay must not invoke the boundary handler")
        })
        .await
        .expect("replayed boundary");

    // Assert
    assert_eq!(result, serde_json::json!({"amount": 10}));
    assert_eq!(batch.boundaries.len(), 1);
    assert_eq!(replayed, serde_json::json!({"charged": true}));
}

#[test]
fn code_errors_preserve_their_stable_display_messages() {
    // Arrange
    let failure = Failure {
        code: "payment_declined".into(),
        message: "card rejected".into(),
        retryable: false,
    };

    // Act
    let messages = [
        CombinatorError::EmptyCombinator.to_string(),
        CombinatorError::FutureDepthExceeded { depth: 65, max: 64 }.to_string(),
        CombinatorError::InvalidQuorum {
            required: 3,
            children: 2,
        }
        .to_string(),
        ResolveError::DeadlineExceeded.to_string(),
        ResolveError::Pending.to_string(),
        ResolveError::Failed(failure).to_string(),
        CodeError::from(VmError::ProtocolViolation("bad frame".into())).to_string(),
    ];

    // Assert
    assert_eq!(messages[0], "empty_combinator");
    assert_eq!(messages[1], "future_depth_exceeded depth 65 max 64");
    assert_eq!(messages[2], "invalid_quorum required 3 children 2");
    assert_eq!(messages[3], "deadline_exceeded");
    assert_eq!(messages[4], "future_pending");
    assert_eq!(messages[5], "payment_declined: <redacted>");
    assert_eq!(messages[6], "service protocol violation: <redacted>");
    assert!(matches!(
        CodeError::from(CombinatorError::EmptyCombinator),
        CodeError::Combinator(CombinatorError::EmptyCombinator)
    ));
    assert!(matches!(
        CodeError::from(ResolveError::Pending),
        CodeError::Resolve(ResolveError::Pending)
    ));
}

#[test]
fn durable_steps_emit_stable_run_commands_and_reject_invalid_names() {
    // Arrange
    let mut context = ctx();

    // Act
    let future = context.step("charge-card").expect("step");
    let blank = context.step(" ");
    let commands = context.into_vm().journal_snapshot();

    // Assert
    assert!(matches!(future.tree, DurableFuture::Completion { .. }));
    assert!(matches!(
        blank,
        Err(CodeError::Vm(VmError::ProtocolViolation(message)))
            if message.contains("durable step name")
    ));
    assert_eq!(commands.len(), 1);
}

#[test]
fn durable_state_set_and_clear_emit_ordered_commands() {
    // Arrange
    let mut context = ctx();

    // Act
    context
        .state_set(
            b"greeting".to_vec(),
            b"\"hello\"".to_vec(),
            "application/json".into(),
        )
        .expect("state set");
    context
        .state_clear(b"greeting".to_vec())
        .expect("state clear");
    let journal = context.into_vm().journal_snapshot();
    let wire = serde_json::to_value(&journal).expect("journal JSON");

    // Assert
    assert_eq!(journal.len(), 2);
    assert_eq!(wire[0]["command"]["command"], "set_state");
    assert_eq!(wire[1]["command"]["command"], "clear_state");
    assert_eq!(
        wire[1]["command"]["key"],
        serde_json::json!([103, 114, 101, 101, 116, 105, 110, 103])
    );
}

#[test]
fn exposes_the_durable_transition_time() {
    // Arrange
    let context = ctx();

    // Act
    let now = context.now();

    // Assert
    assert_eq!(
        now,
        chrono::DateTime::from_timestamp(1_767_262_080, 0).expect("timestamp")
    );
}

#[test]
fn replay_code_keeps_durable_time_and_emits_the_recorded_command() {
    // Arrange
    let expected = chrono::DateTime::from_timestamp(1_767_262_080, 0).expect("timestamp");

    // Act
    let trace = replay_code(
        |context, _| {
            assert_eq!(context.now(), expected);
            context
                .call(target("checkout"), b"payload".to_vec(), ct())
                .map(|_| ())
        },
        None,
        7,
    )
    .expect("replay trace");

    // Assert
    assert_eq!(trace.commands.len(), 1);
    assert!(trace.digest.starts_with("1:"));
}

#[test]
fn creates_an_awakeable_with_a_durable_ttl_without_journalizing_a_token() {
    let mut context = ctx();

    let future = context
        .promise_create_awakeable("approval".into(), Some(60_000))
        .expect("awakeable");
    let vm = context.into_vm();
    let journal = vm.journal_snapshot();
    let command = serde_json::to_value(&journal[0].command).expect("command json");

    assert_eq!(future.tree, DurableFuture::Completion { id: 1 });
    assert_eq!(command["command"], "create_awakeable");
    assert_eq!(command["ttl_ms"], 60_000);
    assert!(
        serde_json::to_string(&journal)
            .expect("journal json")
            .find(&"a".repeat(64))
            .is_none()
    );
}

#[test]
fn logs_are_redacted_best_effort_and_never_journalized() {
    // Arrange
    let records = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&records);
    let context = ctx()
        .with_log_sink(Arc::new(move |record| {
            captured.lock().expect("records lock").push(record);
        }))
        .with_sensitive_data(vec!["customer.document".into()]);

    // Act
    context.log(
        LogLevel::Info,
        "accepted",
        serde_json::json!({
            "password": "secret",
            "customer": {"document": "123", "name": "Ada"},
            "visible": "ok"
        })
        .as_object()
        .cloned()
        .expect("fields"),
        false,
    );
    let vm = context.into_vm();
    let captured_records = records.lock().expect("records lock").clone();
    let journal = vm.journal_snapshot();

    // Assert
    assert_eq!(captured_records.len(), 1);
    assert_eq!(
        captured_records[0].fields["password"],
        serde_json::json!("••••")
    );
    assert_eq!(
        captured_records[0].fields["customer"]["document"],
        serde_json::json!("••••")
    );
    assert_eq!(
        captured_records[0].fields["customer"]["name"],
        serde_json::json!("Ada")
    );
    assert!(journal.is_empty());
}

fn target(workflow: &str) -> ServiceInvocationTarget {
    ServiceInvocationTarget {
        namespace: "default".into(),
        environment: None,
        workflow: workflow.into(),
        version: "1.0.0".into(),
        version_tag: None,
        key: "order-42".into(),
        handler: "run".into(),
    }
}

fn value(bytes: &[u8]) -> ValueOrFailure {
    ValueOrFailure::Value {
        bytes: bytes.to_vec(),
        content_type: "application/octet-stream".into(),
    }
}

fn failure(code: &str) -> ValueOrFailure {
    ValueOrFailure::Failure(Failure {
        code: code.into(),
        message: "boom".into(),
        retryable: false,
    })
}

#[test]
fn reduction_is_deterministic_for_supported_combinators() {
    // Arrange
    let build = || {
        let mut context = ctx();
        let first = context
            .call(target("checkout"), b"payload".to_vec(), ct())
            .unwrap();
        let second = context
            .call(target("history"), b"payload".to_vec(), ct())
            .unwrap();
        let all = context.all(&[first.clone(), second.clone()]).unwrap();
        let any = context.any(&[first.clone(), second.clone()]).unwrap();
        let race = context.race(&[first, second]).unwrap();

        let mut three = ctx();
        let first = three
            .call(target("checkout"), b"payload".to_vec(), ct())
            .unwrap();
        let second = three
            .call(target("history"), b"payload".to_vec(), ct())
            .unwrap();
        let third = three
            .call(target("ledger"), b"payload".to_vec(), ct())
            .unwrap();
        let quorum = three.quorum(2, &[first, second, third]).unwrap();

        let mut timed = ctx();
        let pending = timed
            .call(target("checkout"), b"payload".to_vec(), ct())
            .unwrap();
        let timeout = timed.timeout(&pending, 30_000).unwrap();

        let mut nested = ctx();
        let first = nested
            .call(target("checkout"), b"payload".to_vec(), ct())
            .unwrap();
        let second = nested
            .call(target("history"), b"payload".to_vec(), ct())
            .unwrap();
        let third = nested
            .call(target("ledger"), b"payload".to_vec(), ct())
            .unwrap();
        let fourth = nested
            .call(target("archive"), b"payload".to_vec(), ct())
            .unwrap();
        let nested_tree = nested
            .all(&[
                nested.any(&[first, second]).unwrap(),
                nested.race(&[third, fourth]).unwrap(),
            ])
            .unwrap();

        let mut composed = ctx();
        let first = composed
            .call(target("checkout"), b"payload".to_vec(), ct())
            .unwrap();
        let second = composed
            .call(target("history"), b"payload".to_vec(), ct())
            .unwrap();
        let composed_tree = composed.all(&[first, second]).unwrap();
        let composed_timeout = composed.timeout(&composed_tree, 30_000).unwrap();

        [
            all.tree,
            any.tree,
            race.tree,
            quorum.tree,
            timeout.tree,
            nested_tree.tree,
            composed_timeout.tree,
        ]
        .into_iter()
        .map(|tree| serde_json::to_vec(&tree).unwrap())
        .collect::<Vec<_>>()
    };

    // Act
    let first = build();
    let second = build();

    // Assert
    assert_eq!(first, second);
}

fn ct() -> String {
    "application/octet-stream".into()
}

#[test]
fn empty_combinators_and_invalid_quorum_fail_at_construction() {
    // Arrange
    let mut vm = ctx();

    // Act
    let all_error = vm.all(&[]).unwrap_err();
    let any_error = vm.any(&[]).unwrap_err();
    let race_error = vm.race(&[]).unwrap_err();
    let leaf = vm
        .call(target("checkout"), b"payload".to_vec(), ct())
        .unwrap();
    let zero_quorum_error = vm.quorum(0, SliceFromRef(&leaf)).unwrap_err();
    let excessive_quorum_error = vm.quorum(2, SliceFromRef(&leaf)).unwrap_err();

    // Assert
    assert_eq!(all_error, CombinatorError::EmptyCombinator);
    assert_eq!(any_error, CombinatorError::EmptyCombinator);
    assert_eq!(race_error, CombinatorError::EmptyCombinator);
    assert_eq!(
        zero_quorum_error,
        CombinatorError::InvalidQuorum {
            required: 0,
            children: 1
        }
    );
    assert_eq!(
        excessive_quorum_error,
        CombinatorError::InvalidQuorum {
            required: 2,
            children: 1
        }
    );
}

#[test]
fn excessive_nesting_fails_at_construction_with_depth_and_max() {
    // Arrange
    let mut vm = ctx();
    let mut tree = vm
        .call(target("checkout"), b"payload".to_vec(), ct())
        .unwrap();

    // Act
    let (reached, observed_depth, observed_max) = {
        let mut reached = 1;
        loop {
            match vm.all(&[tree]) {
                Ok(next) => {
                    tree = next;
                    reached += 1;
                }
                Err(CombinatorError::FutureDepthExceeded { depth, max }) => {
                    break (reached, depth, max);
                }
                Err(other) => panic!("unexpected error {other:?}"),
            }
        }
    };

    // Assert
    assert_eq!(observed_max, MAX_FUTURE_DEPTH);
    assert_eq!(observed_depth, reached);
    assert_eq!(reached, MAX_FUTURE_DEPTH + 1);
}

#[test]
fn all2_and_all3_reduce_to_the_same_all_wire() {
    // Arrange
    let mut vm = ctx();

    // Act
    let a = vm
        .call(target("checkout"), b"payload".to_vec(), ct())
        .unwrap();
    let b = vm
        .call(target("history"), b"payload".to_vec(), ct())
        .unwrap();
    let c = vm
        .call(target("ledger"), b"payload".to_vec(), ct())
        .unwrap();
    let all = vm.all(&[a.clone(), b.clone()]).unwrap();
    let all2 = vm.all2(&a, &b).unwrap();
    let all3 = vm.all3(&a, &b, &c).unwrap();
    let three = vm.all(&[a, b, c]).unwrap();

    // Assert
    assert_eq!(all2.tree, all.tree);
    assert_eq!(all3.tree, three.tree);
}

#[test]
fn any_and_race_differ_when_a_leaf_fails_first() {
    // Arrange
    let mut vm = ctx();
    let failing = vm
        .call(target("checkout"), b"payload".to_vec(), ct())
        .unwrap();
    let succeeding = vm
        .call(target("history"), b"payload".to_vec(), ct())
        .unwrap();
    let mut completions = BTreeMap::new();
    completions.insert(1, failure("PROVIDER_DECLINED"));
    completions.insert(2, value(b"offer"));

    // Act
    let any_tree = vm.any(&[failing.clone(), succeeding.clone()]).unwrap();
    let any_result = resolve(&any_tree, &completions);
    let race_tree = vm.race(&[failing, succeeding]).unwrap();
    let race_result = resolve(&race_tree, &completions);

    // Assert
    assert_eq!(any_result.unwrap(), vec![value(b"offer")]);
    assert_eq!(
        race_result.unwrap_err(),
        ResolveError::Failed(Failure {
            code: "PROVIDER_DECLINED".into(),
            message: "boom".into(),
            retryable: false
        })
    );
}

#[test]
fn quorum_completes_with_required_and_ignores_the_rest() {
    // Arrange
    let mut vm = ctx();
    let a = vm
        .call(target("checkout"), b"payload".to_vec(), ct())
        .unwrap();
    let b = vm
        .call(target("history"), b"payload".to_vec(), ct())
        .unwrap();
    let c = vm
        .call(target("ledger"), b"payload".to_vec(), ct())
        .unwrap();
    let tree = vm.quorum(2, &[a, b, c]).unwrap();
    let mut completions = BTreeMap::new();
    completions.insert(1, value(b"a"));
    completions.insert(2, value(b"b"));

    // Act
    let result = resolve(&tree, &completions);

    // Assert
    assert_eq!(result.unwrap(), vec![value(b"a"), value(b"b")]);
}

#[test]
fn timeout_deadline_is_a_typed_failure_and_a_raced_sleep_is_not() {
    // Arrange
    let mut vm = ctx();
    let pending = vm
        .call(target("checkout"), b"payload".to_vec(), ct())
        .unwrap();
    let timed = vm.timeout(&pending, 30_000).unwrap();
    let mut completions = BTreeMap::new();
    completions.insert(2, ValueOrFailure::Void);

    // Act
    let deadline_result = resolve(&timed, &completions);
    completions.insert(1, value(b"fast"));
    let fast_result = resolve(&timed, &completions);

    let mut race_vm = ctx();
    let pending = race_vm
        .call(target("checkout"), b"payload".to_vec(), ct())
        .unwrap();
    let sleep = race_vm.sleep(10, None).unwrap();
    let raced = race_vm.race(&[pending, sleep]).unwrap();
    let mut completions = BTreeMap::new();
    completions.insert(2, ValueOrFailure::Void);
    let raced_result = resolve(&raced, &completions);

    // Assert
    assert_eq!(deadline_result.unwrap_err(), ResolveError::DeadlineExceeded);
    assert_eq!(fast_result.unwrap(), vec![value(b"fast")]);
    assert_eq!(raced_result.unwrap(), vec![ValueOrFailure::Void]);
}

#[test]
fn replayed_futures_resolve_from_vm_notifications() {
    let mut first_attempt = ctx();
    let future = first_attempt.sleep(10, Some("pause")).expect("sleep");
    let journal = first_attempt.into_vm().journal_snapshot();
    let notification = NotificationMessage {
        completion_id: 1,
        result: value(b"resumed"),
    };
    let mut replay = CodeContext::new(CoreVm::new(
        start(),
        journal,
        vec![notification],
        VmOptions::default(),
    ));
    let replayed_future = replay.sleep(10, Some("pause")).expect("replayed sleep");

    assert_eq!(replayed_future, future);
    assert_eq!(
        replay.resolve(&replayed_future).expect("resolved future"),
        vec![value(b"resumed")]
    );
}

#[test]
fn a_losing_branch_completes_later_and_its_result_survives_replay() {
    // Arrange
    let mut vm = CoreVm::new(start(), Vec::new(), Vec::new(), VmOptions::default());

    // Act
    let first = vm
        .call(target("checkout"), b"payload".to_vec(), ct())
        .unwrap();
    let second = vm
        .call(target("history"), b"payload".to_vec(), ct())
        .unwrap();
    let journal = vm.journal_snapshot();
    vm.deliver_completion(second, value(b"decided")).unwrap();
    let decided = vm.completion(second).unwrap();
    let mut replayed = CoreVm::new(start(), journal, Vec::new(), VmOptions::default());
    let replayed_first = replayed
        .call(target("checkout"), b"payload".to_vec(), ct())
        .unwrap();
    let replayed_second = replayed
        .call(target("history"), b"payload".to_vec(), ct())
        .unwrap();
    replayed.deliver_completion(first, value(b"late")).unwrap();
    let late = replayed.completion(first).unwrap();

    // Assert
    assert_eq!(decided, Some(&value(b"decided")));
    assert_eq!(replayed_first, first);
    assert_eq!(replayed_second, second);
    assert_eq!(late, Some(&value(b"late")));
}

fn command_digest(vm: &mut CoreVm) -> String {
    let codec = FrameCodec::new(ServiceLimits::default());
    let mut digest = Sha256::new();
    let mut commands = 0;
    loop {
        match vm.take_output() {
            TakeOutput::Buffer(frame) => {
                let ServiceFrame::Command(message) = codec.decode(&frame).expect("frame") else {
                    continue;
                };
                digest.update(
                    serde_json::to_string(&message.command)
                        .expect("command json")
                        .as_bytes(),
                );
                digest.update([0]);
                commands += 1;
            }
            TakeOutput::Empty => break,
            TakeOutput::Closed => break,
        }
    }
    format!("{commands}:{}", hex::encode(digest.finalize()))
}

#[test]
fn the_composed_script_matches_the_pinned_command_digest() {
    // Arrange
    let mut vm = ctx();

    // Act
    let rows = vm
        .call(target("checkout"), b"payload".to_vec(), ct())
        .unwrap();
    let meta = vm
        .call(target("history"), b"payload".to_vec(), ct())
        .unwrap();
    let tree = vm.all(&[rows, meta]).unwrap();
    let root = vm.timeout(&tree, 30_000).unwrap();
    let progress = vm.progress(Some(&root.tree)).unwrap();
    let mut vm = vm.into_vm();
    let digest = command_digest(&mut vm);

    // Assert
    assert!(matches!(progress, Progress::Idle));
    assert_eq!(
        digest,
        "3:650c56454ccbe5fb3d7d01c6b5ae6cf5845a408ea68a9eb5a9c057bceeb1abc4"
    );
}

fn run_fixture_case(case: &serde_json::Value) -> String {
    let steps = case["script"]["steps"].as_array().expect("steps");
    let mut vm = ctx();
    let mut futures: Vec<CodeFuture> = Vec::new();
    for step in steps.iter() {
        let primitive = step["primitive"].as_str().expect("primitive");
        match primitive {
            "sleep" => {
                futures.push(
                    vm.sleep(step["durationMs"].as_u64().expect("duration"), None)
                        .unwrap(),
                );
            }
            "stateSet" => {
                vm.state_set(
                    step["key"].as_str().expect("key").as_bytes().to_vec(),
                    step["value"].as_str().expect("value").as_bytes().to_vec(),
                    step["contentType"]
                        .as_str()
                        .expect("content type")
                        .to_string(),
                )
                .unwrap();
            }
            "call" => {
                futures.push(
                    vm.call(
                        target(step["target"]["workflow"].as_str().expect("workflow")),
                        step["payload"]
                            .as_str()
                            .expect("payload")
                            .as_bytes()
                            .to_vec(),
                        step["contentType"]
                            .as_str()
                            .expect("content type")
                            .to_string(),
                    )
                    .unwrap(),
                );
            }
            "promiseGet" => {
                futures.push(
                    vm.promise_get(step["name"].as_str().expect("name").to_string())
                        .unwrap(),
                );
            }
            "promiseComplete" => {
                vm.promise_complete(
                    step["name"].as_str().expect("name").to_string(),
                    ValueOrFailure::Value {
                        bytes: step["value"].as_str().expect("value").as_bytes().to_vec(),
                        content_type: step["contentType"]
                            .as_str()
                            .expect("content type")
                            .to_string(),
                    },
                )
                .unwrap();
            }
            "run" => {
                futures.push(vm.run(step["name"].as_str().expect("name")).unwrap());
            }
            "all" => {
                let children = step["children"]
                    .as_array()
                    .expect("children")
                    .iter()
                    .map(|child| futures[child.as_u64().expect("index") as usize].clone())
                    .collect::<Vec<_>>();
                futures.push(vm.all(&children).unwrap());
            }
            "timeout" => {
                let index = step["future"].as_u64().expect("future index") as usize;
                let duration = step["durationMs"].as_u64().expect("duration");
                futures.push(vm.timeout(&futures[index], duration).unwrap());
            }
            "progress" => {
                let index = step["awaiting"].as_u64().expect("awaiting index") as usize;
                let progress = vm.progress(Some(&futures[index].tree)).unwrap();
                assert!(matches!(progress, Progress::Idle));
            }
            other => panic!("unsupported primitive: {other}"),
        }
    }
    let mut vm = vm.into_vm();
    command_digest(&mut vm)
}

fn code_fixture_cases() -> Vec<serde_json::Value> {
    vec![
        serde_json::json!({
            "id": "sleep-state-call",
            "script": {"steps": [
                {"primitive": "sleep", "durationMs": 100},
                {"primitive": "stateSet", "key": "k", "value": "v", "contentType": "text/plain"},
                {"primitive": "call", "target": {"workflow": "child"}, "payload": "payload", "contentType": "text/plain"}
            ]},
            "commandsDigest": "3:314c75651eca9029cc878db7a9524f26936677dde03846abc25a76ab3ae379ba"
        }),
        serde_json::json!({
            "id": "timeout-de-all",
            "script": {"steps": [
                {"primitive": "call", "target": {"workflow": "first"}, "payload": "one", "contentType": "text/plain"},
                {"primitive": "call", "target": {"workflow": "second"}, "payload": "two", "contentType": "text/plain"},
                {"primitive": "all", "children": [0, 1]},
                {"primitive": "timeout", "future": 2, "durationMs": 100}
            ]},
            "commandsDigest": "3:fece9d5ad1215b79d58eb3d6aa5b7d45c011c70cfeaff97ec912531737edf46d"
        }),
        serde_json::json!({
            "id": "aprobacion-compensada",
            "script": {"steps": [
                {"primitive": "promiseGet", "name": "approval"},
                {"primitive": "promiseComplete", "name": "approval", "value": "approved", "contentType": "text/plain"},
                {"primitive": "run", "name": "compensation"}
            ]},
            "commandsDigest": "3:f665ccdb77824a7237c00349786952683af366a63139bb121db16c66461deda4"
        }),
    ]
}

#[test]
fn code_fixture_cases_match_the_pinned_command_digests() {
    // Arrange
    let cases = code_fixture_cases();

    // Act
    let ids = cases
        .iter()
        .map(|case| case["id"].as_str().expect("case id"))
        .collect::<Vec<_>>();
    let digests = cases
        .iter()
        .map(|case| {
            (
                case["id"].as_str().expect("case id"),
                run_fixture_case(case),
                case["commandsDigest"].as_str().expect("commands digest"),
            )
        })
        .collect::<Vec<_>>();

    // Assert
    assert_eq!(
        ids,
        vec![
            "sleep-state-call",
            "timeout-de-all",
            "aprobacion-compensada"
        ]
    );
    for (id, digest, expected) in digests {
        assert_eq!(digest, expected, "case {id}");
    }
}
