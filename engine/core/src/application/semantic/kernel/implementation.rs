use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::semantic::compiler::CompiledWorkflow;
use crate::semantic::contracts::ResourceLimits;

use crate::semantic::kernel::effects::{EffectDispatchError, EffectDispatcher};
use crate::semantic::kernel::journal::{AppendResult, ExecutionJournal, ExecutionJournalError};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandEnvelope {
    pub execution_id: String,
    pub command_id: String,
    pub expected_sequence: u64,
    pub command: ExecutionCommand,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "type")]
pub enum ExecutionCommand {
    Start,
    CompleteOperation {
        node: String,
        output: Value,
    },
    FailOperation {
        node: String,
        code: String,
        retryable: bool,
    },
    RegisterWait {
        node: String,
    },
    ResolveWait {
        node: String,
        output: Value,
    },
    Pause,
    Resume,
    Cancel,
    Terminate,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "type")]
pub enum Fact {
    ExecutionStarted,
    NodeReady {
        node: String,
    },
    NodeDispatched {
        node: String,
    },
    NodeSucceeded {
        node: String,
        output: Value,
    },
    NodeFailed {
        node: String,
        code: String,
        retryable: bool,
    },
    WaitRegistered {
        node: String,
    },
    WaitResolved {
        node: String,
        output: Value,
    },
    ExecutionPaused,
    ExecutionResumed,
    ExecutionCancelled,
    ExecutionTerminated,
    ExecutionCompleted,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FactEnvelope {
    pub sequence: u64,
    pub fact: Fact,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "type")]
pub enum EffectIntent {
    DispatchOperation { effect_id: String, node: String },
    RegisterWait { effect_id: String, node: String },
    NotifyLifecycle { effect_id: String, event: String },
}

impl EffectIntent {
    pub fn id(&self) -> &str {
        match self {
            Self::DispatchOperation { effect_id, .. }
            | Self::RegisterWait { effect_id, .. }
            | Self::NotifyLifecycle { effect_id, .. } => effect_id,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionState {
    pub sequence: u64,
    pub started: bool,
    pub paused: bool,
    pub terminal: bool,
    pub ready: BTreeSet<String>,
    pub waiting: BTreeSet<String>,
    pub failed: BTreeMap<String, String>,
    pub outputs: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Snapshot {
    pub through_sequence: u64,
    pub prefix_digest: String,
    pub state_version: u16,
    pub size_bytes: usize,
    pub state: ExecutionState,
}

impl Snapshot {
    pub fn new(
        through_sequence: u64,
        prefix_digest: impl Into<String>,
        state: ExecutionState,
    ) -> Self {
        let size_bytes = serde_json::to_vec(&state).map_or(0, |bytes| bytes.len());
        Self {
            through_sequence,
            prefix_digest: prefix_digest.into(),
            state_version: 1,
            size_bytes,
            state,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JournalSlice {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<Snapshot>,
    #[serde(default)]
    pub tail: Vec<FactEnvelope>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Decision {
    pub facts: Vec<Fact>,
    pub effects: Vec<EffectIntent>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KernelRejection {
    SequenceConflict { expected: u64, actual: u64 },
    InvalidCommand(String),
    LimitExceeded(String),
}

pub struct Kernel;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KernelInvocationFailure {
    Journal(ExecutionJournalError),
    Rejection(KernelRejection),
    Dispatcher(EffectDispatchError),
}

impl Kernel {
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn decide(
        program: &CompiledWorkflow,
        state: &ExecutionState,
        envelope: CommandEnvelope,
    ) -> Result<Decision, KernelRejection> {
        Self::decide_with_limits(program, state, &envelope, ResourceLimits::default())
    }

    pub fn decide_with_limits(
        program: &CompiledWorkflow,
        state: &ExecutionState,
        envelope: &CommandEnvelope,
        limits: ResourceLimits,
    ) -> Result<Decision, KernelRejection> {
        if envelope.expected_sequence != state.sequence {
            return Err(KernelRejection::SequenceConflict {
                expected: envelope.expected_sequence,
                actual: state.sequence,
            });
        }
        if state.terminal {
            return Err(KernelRejection::InvalidCommand("execution_terminal".into()));
        }
        let decision = match &envelope.command {
            ExecutionCommand::Start if state.started => {
                return Err(KernelRejection::InvalidCommand(
                    "execution_already_started".into(),
                ));
            }
            ExecutionCommand::Start => {
                let mut facts = vec![Fact::ExecutionStarted];
                let mut effects = Vec::new();
                for id in &program.entry {
                    let node = &program.nodes[id.index()].name;
                    facts.push(Fact::NodeReady { node: node.clone() });
                    effects.push(Self::dispatch_effect(envelope, node));
                }
                Decision { facts, effects }
            }
            ExecutionCommand::CompleteOperation { node, output }
            | ExecutionCommand::ResolveWait { node, output } => {
                if !state.started {
                    return Err(KernelRejection::InvalidCommand(
                        "execution_not_started".into(),
                    ));
                }
                if state.paused {
                    return Err(KernelRejection::InvalidCommand("execution_paused".into()));
                }
                if !program.by_name.contains_key(node) {
                    return Err(KernelRejection::InvalidCommand("unknown_node".into()));
                }
                let waiting = matches!(envelope.command, ExecutionCommand::ResolveWait { .. });
                if (!waiting && !state.ready.contains(node))
                    || (waiting && !state.waiting.contains(node))
                {
                    return Err(KernelRejection::InvalidCommand("node_not_ready".into()));
                }
                let fact = if waiting {
                    Fact::WaitResolved {
                        node: node.clone(),
                        output: output.clone(),
                    }
                } else {
                    Fact::NodeSucceeded {
                        node: node.clone(),
                        output: output.clone(),
                    }
                };
                let mut facts = vec![fact];
                let mut effects = Vec::new();
                for candidate in &program.nodes {
                    if candidate.dependencies.iter().all(|dependency| {
                        let dependency = &program.nodes[dependency.index()].name;
                        dependency == node || state.outputs.contains_key(dependency)
                    }) && !state.outputs.contains_key(&candidate.name)
                        && candidate.name != *node
                    {
                        facts.push(Fact::NodeReady {
                            node: candidate.name.clone(),
                        });
                        effects.push(Self::dispatch_effect(envelope, &candidate.name));
                    }
                }
                if facts.len() == 1 && state.ready.len() <= 1 {
                    facts.push(Fact::ExecutionCompleted);
                }
                Decision { facts, effects }
            }
            ExecutionCommand::FailOperation {
                node,
                code,
                retryable,
            } => {
                if !state.started {
                    return Err(KernelRejection::InvalidCommand(
                        "execution_not_started".into(),
                    ));
                }
                if state.paused {
                    return Err(KernelRejection::InvalidCommand("execution_paused".into()));
                }
                if !program.by_name.contains_key(node) || !state.ready.contains(node) {
                    return Err(KernelRejection::InvalidCommand("node_not_ready".into()));
                }
                Decision {
                    facts: vec![Fact::NodeFailed {
                        node: node.clone(),
                        code: code.clone(),
                        retryable: *retryable,
                    }],
                    effects: Vec::new(),
                }
            }
            ExecutionCommand::RegisterWait { node } => {
                if !state.started {
                    return Err(KernelRejection::InvalidCommand(
                        "execution_not_started".into(),
                    ));
                }
                if state.paused {
                    return Err(KernelRejection::InvalidCommand("execution_paused".into()));
                }
                if !program.by_name.contains_key(node) || !state.ready.contains(node) {
                    return Err(KernelRejection::InvalidCommand("node_not_ready".into()));
                }
                Decision {
                    facts: vec![Fact::WaitRegistered { node: node.clone() }],
                    effects: vec![EffectIntent::RegisterWait {
                        effect_id: Self::effect_id(envelope, node),
                        node: node.clone(),
                    }],
                }
            }
            ExecutionCommand::Pause if state.paused => {
                return Err(KernelRejection::InvalidCommand(
                    "execution_already_paused".into(),
                ));
            }
            ExecutionCommand::Pause => Decision {
                facts: vec![Fact::ExecutionPaused],
                effects: Vec::new(),
            },
            ExecutionCommand::Resume if !state.paused => {
                return Err(KernelRejection::InvalidCommand(
                    "execution_not_paused".into(),
                ));
            }
            ExecutionCommand::Resume => Decision {
                facts: vec![Fact::ExecutionResumed],
                effects: Vec::new(),
            },
            ExecutionCommand::Cancel => Decision {
                facts: vec![Fact::ExecutionCancelled],
                effects: vec![EffectIntent::NotifyLifecycle {
                    effect_id: Self::effect_id(envelope, "cancelled"),
                    event: "execution.cancelled".into(),
                }],
            },
            ExecutionCommand::Terminate => Decision {
                facts: vec![Fact::ExecutionTerminated],
                effects: vec![EffectIntent::NotifyLifecycle {
                    effect_id: Self::effect_id(envelope, "terminated"),
                    event: "execution.terminated".into(),
                }],
            },
        };
        Self::validate_decision(&decision, limits)?;
        Ok(decision)
    }
}

impl Kernel {
    pub fn reduce(
        slice: &JournalSlice,
        limits: ResourceLimits,
    ) -> Result<ExecutionState, KernelRejection> {
        Self::validate_slice(slice, limits)?;
        let mut state = slice
            .snapshot
            .as_ref()
            .filter(|snapshot| Self::valid_snapshot(snapshot, limits))
            .map_or_else(ExecutionState::default, |snapshot| snapshot.state.clone());
        for (expected, entry) in (state.sequence + 1..).zip(&slice.tail) {
            if entry.sequence != expected {
                return Err(KernelRejection::InvalidCommand(
                    "journal_sequence_invalid".into(),
                ));
            }
            Self::apply_fact(&mut state, &entry.fact);
            state.sequence = entry.sequence;
        }
        Ok(state)
    }

    pub fn decide_append_dispatch(
        program: &CompiledWorkflow,
        journal: &dyn ExecutionJournal,
        dispatcher: &dyn EffectDispatcher,
        envelope: &CommandEnvelope,
        limits: ResourceLimits,
    ) -> Result<AppendResult, KernelInvocationFailure> {
        if let Some(existing) = journal
            .command_result(&envelope.execution_id, &envelope.command_id)
            .map_err(KernelInvocationFailure::Journal)?
        {
            return Ok(AppendResult {
                sequence: existing.sequence,
                decision: existing.decision,
                duplicate: true,
            });
        }
        let slice = journal
            .load(&envelope.execution_id)
            .map_err(KernelInvocationFailure::Journal)?;
        let state = Self::reduce(&slice, limits).map_err(KernelInvocationFailure::Rejection)?;
        let decision = Kernel::decide_with_limits(program, &state, envelope, limits)
            .map_err(KernelInvocationFailure::Rejection)?;
        let result = journal
            .append(envelope, decision)
            .map_err(KernelInvocationFailure::Journal)?;
        if !result.duplicate {
            for effect in &result.decision.effects {
                dispatcher
                    .dispatch(effect.clone())
                    .map_err(KernelInvocationFailure::Dispatcher)?;
            }
        }
        Ok(result)
    }
}

impl Kernel {
    fn apply_fact(state: &mut ExecutionState, fact: &Fact) {
        match fact {
            Fact::ExecutionStarted => state.started = true,
            Fact::NodeReady { node } => {
                state.ready.insert(node.clone());
            }
            Fact::NodeDispatched { node } => {
                state.ready.remove(node);
            }
            Fact::NodeSucceeded { node, output } | Fact::WaitResolved { node, output } => {
                state.ready.remove(node);
                state.waiting.remove(node);
                state.outputs.insert(node.clone(), output.clone());
            }
            Fact::NodeFailed { node, code, .. } => {
                state.ready.remove(node);
                state.waiting.remove(node);
                state.failed.insert(node.clone(), code.clone());
            }
            Fact::WaitRegistered { node } => {
                state.ready.remove(node);
                state.waiting.insert(node.clone());
            }
            Fact::ExecutionPaused => state.paused = true,
            Fact::ExecutionResumed => state.paused = false,
            Fact::ExecutionCancelled | Fact::ExecutionTerminated | Fact::ExecutionCompleted => {
                state.terminal = true
            }
        }
    }

    fn dispatch_effect(envelope: &CommandEnvelope, node: &str) -> EffectIntent {
        EffectIntent::DispatchOperation {
            effect_id: Self::effect_id(envelope, node),
            node: node.into(),
        }
    }

    fn effect_id(envelope: &CommandEnvelope, suffix: &str) -> String {
        format!(
            "{}:{}:{}",
            envelope.execution_id, envelope.command_id, suffix
        )
    }

    fn validate_decision(
        decision: &Decision,
        limits: ResourceLimits,
    ) -> Result<(), KernelRejection> {
        if decision.facts.len() > limits.max_journal_facts {
            return Err(KernelRejection::LimitExceeded("journal_fact_limit".into()));
        }
        if decision.effects.len() > limits.max_effects {
            return Err(KernelRejection::LimitExceeded("effect_limit".into()));
        }
        if serde_json::to_vec(decision).map_or(true, |bytes| bytes.len() > limits.max_journal_bytes)
        {
            return Err(KernelRejection::LimitExceeded("journal_bytes_limit".into()));
        }
        if decision.effects.iter().any(|effect| {
            serde_json::to_vec(effect).map_or(true, |bytes| bytes.len() > limits.max_effect_bytes)
        }) {
            return Err(KernelRejection::LimitExceeded("effect_bytes_limit".into()));
        }
        Ok(())
    }

    fn validate_slice(slice: &JournalSlice, limits: ResourceLimits) -> Result<(), KernelRejection> {
        if slice.tail.len() > limits.max_journal_facts {
            return Err(KernelRejection::LimitExceeded("journal_tail_limit".into()));
        }
        if serde_json::to_vec(slice).map_or(true, |bytes| bytes.len() > limits.max_journal_bytes) {
            return Err(KernelRejection::LimitExceeded("journal_bytes_limit".into()));
        }
        Ok(())
    }

    fn valid_snapshot(snapshot: &Snapshot, limits: ResourceLimits) -> bool {
        snapshot.state_version == 1
            && snapshot.through_sequence == snapshot.state.sequence
            && !snapshot.prefix_digest.is_empty()
            && snapshot.size_bytes <= limits.max_journal_bytes
            && serde_json::to_vec(&snapshot.state)
                .is_ok_and(|bytes| bytes.len() == snapshot.size_bytes)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::thread::spawn as ThreadSpawn;

    use serde_json::json;

    use crate::domain::workflow::{Edge, Endpoint};
    use crate::semantic::kernel::implementation::{
        CommandEnvelope, CompiledWorkflow, Decision, EffectIntent, ExecutionCommand,
        ExecutionState, JournalSlice, Kernel, KernelRejection, ResourceLimits, Snapshot,
    };
    use crate::semantic::kernel::{
        EffectDispatchError, ExecutionJournalError, InMemoryEffectDispatcher, InMemoryJournal,
    };
    use crate::semantic::{
        AppendResult, EffectDispatcher, ExecutionJournal, Fact, FactEnvelope,
        KernelInvocationFailure,
    };
    use crate::semantic::{
        authoring::{AUTHORING_API_VERSION, AuthoringNode, AuthoringWorkflow, WorkflowMetadata},
        catalog::{OperationCatalog, OperationEntry, OperationLimits},
        compiler::SemanticCompiler,
    };

    use serde_json::Value;

    fn reduce(
        slice: &JournalSlice,
        limits: ResourceLimits,
    ) -> Result<ExecutionState, KernelRejection> {
        Kernel::reduce(slice, limits)
    }

    fn decide_append_dispatch(
        program: &CompiledWorkflow,
        journal: &dyn ExecutionJournal,
        dispatcher: &dyn EffectDispatcher,
        envelope: &CommandEnvelope,
        limits: ResourceLimits,
    ) -> Result<AppendResult, KernelInvocationFailure> {
        Kernel::decide_append_dispatch(program, journal, dispatcher, envelope, limits)
    }

    fn program() -> CompiledWorkflow {
        SemanticCompiler::compile(
            AuthoringWorkflow {
                api_version: AUTHORING_API_VERSION.into(),
                workflow: WorkflowMetadata {
                    id: "example".into(),
                    entry: vec!["one".into()],
                    ..Default::default()
                },
                event_catalog: None,
                consts: None,
                lets: Vec::new(),
                includes: Vec::new(),
                fragments: Default::default(),
                tools: Default::default(),
                functions: Vec::new(),
                defers: Vec::new(),
                handlers: Vec::new(),
                retry_profiles: Default::default(),
                edges: Vec::new(),
                edges_exhaustive: None,
                nodes: vec![AuthoringNode {
                    id: "one".into(),
                    operation: "core.mapping".into(),
                    input: json!({}),
                    ..Default::default()
                }],
            },
            &OperationCatalog::new(
                "1.0.0",
                vec![OperationEntry {
                    name: "core.mapping".into(),
                    input_schema: json!({}),
                    output_schema: json!({}),
                    capabilities: BTreeSet::new(),
                    effect: None,
                    effect_variants: Default::default(),
                    limits: OperationLimits::engine_defaults(),
                }],
            ),
        )
        .expect("program")
    }

    fn two_node_program() -> CompiledWorkflow {
        SemanticCompiler::compile(
            AuthoringWorkflow {
                api_version: AUTHORING_API_VERSION.into(),
                workflow: WorkflowMetadata {
                    id: "example".into(),
                    entry: vec!["one".into()],
                    ..Default::default()
                },
                event_catalog: None,
                consts: None,
                lets: Vec::new(),
                includes: Vec::new(),
                fragments: Default::default(),
                tools: Default::default(),
                functions: Vec::new(),
                defers: Vec::new(),
                handlers: Vec::new(),
                retry_profiles: Default::default(),
                edges: vec![Edge {
                    from: Endpoint::node("one"),
                    to: Endpoint::node("two"),
                    on: None,
                    when: None,
                    error: None,
                }],
                edges_exhaustive: None,
                nodes: vec![
                    AuthoringNode {
                        id: "one".into(),
                        operation: "core.mapping".into(),
                        input: json!({"value": 1}),
                        ..Default::default()
                    },
                    AuthoringNode {
                        id: "two".into(),
                        operation: "core.mapping".into(),
                        input: json!({"value": "@node.one.output.value"}),
                        ..Default::default()
                    },
                ],
            },
            &OperationCatalog::new(
                "1.0.0",
                vec![OperationEntry {
                    name: "core.mapping".into(),
                    input_schema: json!({}),
                    output_schema: json!({}),
                    capabilities: BTreeSet::new(),
                    effect: None,
                    effect_variants: Default::default(),
                    limits: OperationLimits::engine_defaults(),
                }],
            ),
        )
        .expect("program")
    }

    fn command(command_id: &str, command: ExecutionCommand) -> CommandEnvelope {
        CommandEnvelope {
            execution_id: "execution".into(),
            command_id: command_id.into(),
            expected_sequence: 0,
            command,
        }
    }

    struct FailingJournal {
        failure: &'static str,
    }

    impl ExecutionJournal for FailingJournal {
        fn load(&self, _execution_id: &str) -> Result<JournalSlice, ExecutionJournalError> {
            if self.failure == "load" {
                Err("load failed".into())
            } else {
                Ok(JournalSlice::default())
            }
        }

        fn command_result(
            &self,
            _execution_id: &str,
            _command_id: &str,
        ) -> Result<Option<AppendResult>, ExecutionJournalError> {
            if self.failure == "command" {
                Err("command lookup failed".into())
            } else {
                Ok(None)
            }
        }

        fn append(
            &self,
            _envelope: &CommandEnvelope,
            _decision: Decision,
        ) -> Result<AppendResult, ExecutionJournalError> {
            Err("append failed".into())
        }
    }

    struct FailingDispatcher;

    impl EffectDispatcher for FailingDispatcher {
        fn dispatch(&self, _effect: EffectIntent) -> Result<(), EffectDispatchError> {
            Err("dispatch failed".into())
        }
    }

    #[test]
    fn append_is_idempotent_and_effects_are_deterministic() {
        // Arrange
        let envelope = CommandEnvelope {
            execution_id: "execution".into(),
            command_id: "start".into(),
            expected_sequence: 0,
            command: ExecutionCommand::Start,
        };
        let decision = Kernel::decide_with_limits(
            &program(),
            &ExecutionState::default(),
            &envelope,
            ResourceLimits::default(),
        )
        .expect("decision");
        let journal = InMemoryJournal::default();
        let first = journal.append(&envelope, decision.clone()).expect("append");
        // Act
        let duplicate = journal.append(&envelope, decision).expect("duplicate");
        // Assert
        assert!(!first.duplicate);
        assert!(duplicate.duplicate);
        assert_eq!(first.decision.effects[0].id(), "execution:start:one");
        let state = reduce(
            &journal.load("execution").expect("load"),
            ResourceLimits::default(),
        )
        .expect("reduce");
        assert!(state.started);
        assert!(state.ready.contains("one"));
    }

    #[test]
    fn a_slice_over_the_tail_limit_is_rejected() {
        // Arrange
        let slice = JournalSlice {
            snapshot: None,
            tail: vec![FactEnvelope {
                sequence: 1,
                fact: Fact::ExecutionStarted,
            }],
        };
        let limits = ResourceLimits {
            max_journal_facts: 0,
            ..ResourceLimits::default()
        };

        // Act
        let result = reduce(&slice, limits);

        // Assert
        assert_eq!(
            result,
            Err(KernelRejection::LimitExceeded("journal_tail_limit".into()))
        );
    }

    #[test]
    fn invalid_snapshot_is_discarded_and_replayed_from_the_tail() {
        // Arrange
        let state = ExecutionState {
            sequence: 1,
            started: true,
            ..ExecutionState::default()
        };
        let mut snapshot = Snapshot::new(1, "sha256:prefix", state);
        snapshot.size_bytes += 1;
        let slice = JournalSlice {
            snapshot: Some(snapshot),
            tail: vec![FactEnvelope {
                sequence: 1,
                fact: Fact::ExecutionStarted,
            }],
        };
        // Act
        let reduced = reduce(&slice, ResourceLimits::default()).expect("replay");
        // Assert
        assert!(reduced.started);
        assert_eq!(reduced.sequence, 1);
    }

    #[test]
    fn effects_are_dispatched_only_after_a_successful_append() {
        // Arrange
        let envelope = CommandEnvelope {
            execution_id: "execution".into(),
            command_id: "start".into(),
            expected_sequence: 0,
            command: ExecutionCommand::Start,
        };
        let journal = InMemoryJournal::default();
        let dispatcher = InMemoryEffectDispatcher::default();
        // Act
        let result = decide_append_dispatch(
            &program(),
            &journal,
            &dispatcher,
            &envelope,
            ResourceLimits::default(),
        )
        .expect("execute");
        // Assert
        assert_eq!(result.sequence, 2);
        assert_eq!(dispatcher.effects().expect("effects").len(), 1);
        let duplicate = decide_append_dispatch(
            &program(),
            &journal,
            &dispatcher,
            &envelope,
            ResourceLimits::default(),
        )
        .expect("duplicate");
        assert!(duplicate.duplicate);
        assert_eq!(dispatcher.effects().expect("effects").len(), 1);
    }

    #[test]
    fn redelivery_keeps_effect_id_and_is_idempotent() {
        // Arrange
        let dispatcher = InMemoryEffectDispatcher::default();
        let effect = EffectIntent::NotifyLifecycle {
            effect_id: "execution:command:cancelled".into(),
            event: "execution.cancelled".into(),
        };
        dispatcher.dispatch(effect.clone()).expect("first delivery");
        dispatcher.dispatch(effect).expect("redelivery");
        // Act
        let effects = dispatcher.effects().expect("effects");
        // Assert
        assert_eq!(effects.len(), 1);
        assert_eq!(effects[0].id(), "execution:command:cancelled");
    }

    #[test]
    fn completion_requires_a_started_ready_node_and_completes_the_workflow() {
        // Arrange
        let journal = InMemoryJournal::default();
        let dispatcher = InMemoryEffectDispatcher::default();
        let completion = CommandEnvelope {
            execution_id: "execution".into(),
            command_id: "complete".into(),
            expected_sequence: 0,
            command: ExecutionCommand::CompleteOperation {
                node: "one".into(),
                output: json!({"ok": true}),
            },
        };
        // Act
        let error = decide_append_dispatch(
            &program(),
            &journal,
            &dispatcher,
            &completion,
            ResourceLimits::default(),
        )
        .expect_err("a node cannot complete before start");
        // Assert
        assert_eq!(
            error,
            KernelInvocationFailure::Rejection(KernelRejection::InvalidCommand(
                "execution_not_started".into()
            ))
        );
        let start = CommandEnvelope {
            command_id: "start".into(),
            command: ExecutionCommand::Start,
            ..completion.clone()
        };
        let started = decide_append_dispatch(
            &program(),
            &journal,
            &dispatcher,
            &start,
            ResourceLimits::default(),
        )
        .expect("start");
        let completed = decide_append_dispatch(
            &program(),
            &journal,
            &dispatcher,
            &CommandEnvelope {
                expected_sequence: started.sequence,
                ..completion
            },
            ResourceLimits::default(),
        )
        .expect("complete");
        assert!(completed.decision.facts.contains(&Fact::ExecutionCompleted));
        // Act
        let state = reduce(
            &journal.load("execution").expect("load"),
            ResourceLimits::default(),
        )
        .expect("reduce");
        assert!(state.terminal);
        assert_eq!(state.outputs["one"], json!({"ok": true}));
    }

    #[test]
    fn waits_are_registered_and_resolved_as_distinct_facts() {
        // Arrange
        let journal = InMemoryJournal::default();
        let dispatcher = InMemoryEffectDispatcher::default();
        let start = CommandEnvelope {
            execution_id: "execution".into(),
            command_id: "start".into(),
            expected_sequence: 0,
            command: ExecutionCommand::Start,
        };
        let started = decide_append_dispatch(
            &program(),
            &journal,
            &dispatcher,
            &start,
            ResourceLimits::default(),
        )
        .expect("start");
        let registered = decide_append_dispatch(
            &program(),
            &journal,
            &dispatcher,
            &CommandEnvelope {
                command_id: "wait".into(),
                expected_sequence: started.sequence,
                command: ExecutionCommand::RegisterWait { node: "one".into() },
                ..start.clone()
            },
            ResourceLimits::default(),
        )
        .expect("register wait");
        let state = reduce(
            &journal.load("execution").expect("load"),
            ResourceLimits::default(),
        )
        .expect("state");
        // Assert
        assert!(state.waiting.contains("one"));
        let resolved = decide_append_dispatch(
            &program(),
            &journal,
            &dispatcher,
            &CommandEnvelope {
                command_id: "resolve".into(),
                expected_sequence: registered.sequence,
                command: ExecutionCommand::ResolveWait {
                    node: "one".into(),
                    output: json!({"ok": true}),
                },
                ..start
            },
            ResourceLimits::default(),
        )
        .expect("resolve wait");
        let state = reduce(
            &journal.load("execution").expect("load"),
            ResourceLimits::default(),
        )
        .expect("state");
        assert!(state.outputs.contains_key("one"));
        assert!(state.terminal);
        assert_eq!(resolved.sequence, registered.sequence + 2);
    }

    #[test]
    fn kernel_decisions_cover_lifecycle_commands_and_reducers() {
        // Arrange
        let program = program();
        let envelope = |command_id: &str, command: ExecutionCommand| CommandEnvelope {
            execution_id: "execution".into(),
            command_id: command_id.into(),
            expected_sequence: 0,
            command,
        };
        let started = ExecutionState {
            started: true,
            ready: ["one".into()].into_iter().collect(),
            ..Default::default()
        };

        let failed = Kernel::decide(
            &program,
            &started,
            envelope(
                "fail",
                ExecutionCommand::FailOperation {
                    node: "one".into(),
                    code: "bad".into(),
                    retryable: true,
                },
            ),
        )
        .expect("failure decision");
        let registered = Kernel::decide(
            &program,
            &started,
            envelope(
                "wait",
                ExecutionCommand::RegisterWait { node: "one".into() },
            ),
        )
        .expect("wait decision");
        let paused = Kernel::decide(
            &program,
            &started,
            envelope("pause", ExecutionCommand::Pause),
        )
        .expect("pause decision");
        let mut paused_state = started.clone();
        paused_state.paused = true;
        let resumed = Kernel::decide(
            &program,
            &paused_state,
            envelope("resume", ExecutionCommand::Resume),
        )
        .expect("resume decision");
        let cancelled = Kernel::decide(
            &program,
            &started,
            envelope("cancel", ExecutionCommand::Cancel),
        )
        .expect("cancel decision");
        let terminated = Kernel::decide(
            &program,
            &started,
            envelope("terminate", ExecutionCommand::Terminate),
        )
        .expect("terminate decision");
        // Act
        let reduced = reduce(
            &JournalSlice {
                tail: vec![
                    FactEnvelope {
                        sequence: 1,
                        fact: Fact::ExecutionStarted,
                    },
                    FactEnvelope {
                        sequence: 2,
                        fact: Fact::NodeReady { node: "one".into() },
                    },
                    FactEnvelope {
                        sequence: 3,
                        fact: Fact::NodeDispatched { node: "one".into() },
                    },
                    FactEnvelope {
                        sequence: 4,
                        fact: Fact::WaitRegistered { node: "one".into() },
                    },
                    FactEnvelope {
                        sequence: 5,
                        fact: Fact::WaitResolved {
                            node: "one".into(),
                            output: json!(1),
                        },
                    },
                    FactEnvelope {
                        sequence: 6,
                        fact: Fact::NodeFailed {
                            node: "other".into(),
                            code: "bad".into(),
                            retryable: false,
                        },
                    },
                    FactEnvelope {
                        sequence: 7,
                        fact: Fact::ExecutionPaused,
                    },
                    FactEnvelope {
                        sequence: 8,
                        fact: Fact::ExecutionResumed,
                    },
                    FactEnvelope {
                        sequence: 9,
                        fact: Fact::ExecutionCompleted,
                    },
                ],
                ..Default::default()
            },
            ResourceLimits::default(),
        )
        .expect("reduce facts");

        // Assert
        assert!(matches!(
            failed.facts[0],
            Fact::NodeFailed {
                retryable: true,
                ..
            }
        ));
        assert!(matches!(
            registered.effects[0],
            EffectIntent::RegisterWait { .. }
        ));
        assert_eq!(paused.facts, vec![Fact::ExecutionPaused]);
        assert_eq!(resumed.facts, vec![Fact::ExecutionResumed]);
        assert!(matches!(
            cancelled.effects[0],
            EffectIntent::NotifyLifecycle { .. }
        ));
        assert!(matches!(
            terminated.effects[0],
            EffectIntent::NotifyLifecycle { .. }
        ));
        assert!(reduced.terminal);
        assert_eq!(reduced.outputs.get("one"), Some(&json!(1)));
        assert_eq!(reduced.failed.get("other"), Some(&"bad".into()));
    }

    #[test]
    fn lifecycle_and_node_rejections_report_the_specific_reason() {
        // Arrange
        let program = program();
        let started = ExecutionState {
            started: true,
            ready: ["one".into()].into_iter().collect(),
            ..Default::default()
        };
        let paused = ExecutionState {
            paused: true,
            ..started.clone()
        };
        let waiting = ExecutionState {
            waiting: ["one".into()].into_iter().collect(),
            ready: Default::default(),
            ..started.clone()
        };
        let cases = [
            (
                started.clone(),
                command("start-again", ExecutionCommand::Start),
                "execution_already_started",
            ),
            (
                ExecutionState {
                    terminal: true,
                    ..Default::default()
                },
                command("terminal", ExecutionCommand::Pause),
                "execution_terminal",
            ),
            (
                started.clone(),
                command(
                    "unknown",
                    ExecutionCommand::CompleteOperation {
                        node: "missing".into(),
                        output: Value::Null,
                    },
                ),
                "unknown_node",
            ),
            (
                started.clone(),
                command(
                    "not-ready",
                    ExecutionCommand::CompleteOperation {
                        node: "missing".into(),
                        output: Value::Null,
                    },
                ),
                "unknown_node",
            ),
            (
                started.clone(),
                command(
                    "failed-not-ready",
                    ExecutionCommand::FailOperation {
                        node: "missing".into(),
                        code: "bad".into(),
                        retryable: false,
                    },
                ),
                "node_not_ready",
            ),
            (
                paused.clone(),
                command("already-paused", ExecutionCommand::Pause),
                "execution_already_paused",
            ),
            (
                paused,
                command(
                    "paused-complete",
                    ExecutionCommand::CompleteOperation {
                        node: "one".into(),
                        output: Value::Null,
                    },
                ),
                "execution_paused",
            ),
            (
                started.clone(),
                command("resume", ExecutionCommand::Resume),
                "execution_not_paused",
            ),
            (
                started.clone(),
                command(
                    "wait-not-ready",
                    ExecutionCommand::RegisterWait { node: "two".into() },
                ),
                "node_not_ready",
            ),
            (
                started.clone(),
                command(
                    "resolve-not-waiting",
                    ExecutionCommand::ResolveWait {
                        node: "one".into(),
                        output: Value::Null,
                    },
                ),
                "node_not_ready",
            ),
            (
                waiting,
                command(
                    "complete-waiting",
                    ExecutionCommand::CompleteOperation {
                        node: "one".into(),
                        output: Value::Null,
                    },
                ),
                "node_not_ready",
            ),
        ];

        // Act
        let errors = cases
            .into_iter()
            .map(|(state, envelope, expected)| {
                (Kernel::decide(&program, &state, envelope), expected)
            })
            .collect::<Vec<_>>();

        // Assert
        for (result, expected) in errors {
            assert_eq!(
                result,
                Err(KernelRejection::InvalidCommand(expected.into()))
            );
        }
        assert_eq!(
            Kernel::decide(
                &program,
                &started,
                CommandEnvelope {
                    expected_sequence: 1,
                    ..command("sequence", ExecutionCommand::Pause)
                }
            ),
            Err(KernelRejection::SequenceConflict {
                expected: 1,
                actual: 0
            })
        );
    }

    #[test]
    fn completion_releases_dependent_nodes_and_wait_commands_use_their_own_state() {
        // Arrange
        let program = two_node_program();
        let state = ExecutionState {
            started: true,
            ready: ["one".into()].into_iter().collect(),
            ..Default::default()
        };
        let completion = command(
            "complete-one",
            ExecutionCommand::CompleteOperation {
                node: "one".into(),
                output: json!({"value": 1}),
            },
        );

        // Act
        let decision = Kernel::decide(&program, &state, completion).expect("completion");

        // Assert
        assert_eq!(
            decision.facts[0],
            Fact::NodeSucceeded {
                node: "one".into(),
                output: json!({"value": 1}),
            }
        );
        assert!(
            decision
                .facts
                .contains(&Fact::NodeReady { node: "two".into() })
        );
        assert!(decision.effects.iter().any(|effect| {
            matches!(effect, EffectIntent::DispatchOperation { node, .. } if node == "two")
        }));
    }

    #[test]
    fn decision_and_journal_limits_reject_zero_capacity_boundaries() {
        // Arrange
        let start = command("start", ExecutionCommand::Start);
        let decision = Kernel::decide(&program(), &ExecutionState::default(), start.clone())
            .expect("decision");
        let fact_limits = ResourceLimits {
            max_journal_facts: 0,
            ..ResourceLimits::default()
        };
        let effect_limits = ResourceLimits {
            max_effects: 0,
            ..ResourceLimits::default()
        };
        let journal_bytes_limits = ResourceLimits {
            max_journal_bytes: 0,
            ..ResourceLimits::default()
        };
        let effect_bytes_limits = ResourceLimits {
            max_effect_bytes: 0,
            ..ResourceLimits::default()
        };

        // Act
        let fact_error =
            Kernel::decide_with_limits(&program(), &ExecutionState::default(), &start, fact_limits);
        let effect_error = Kernel::decide_with_limits(
            &program(),
            &ExecutionState::default(),
            &start,
            effect_limits,
        );
        let journal_bytes_error = Kernel::decide_with_limits(
            &program(),
            &ExecutionState::default(),
            &start,
            journal_bytes_limits,
        );
        let effect_bytes_error = Kernel::decide_with_limits(
            &program(),
            &ExecutionState::default(),
            &start,
            effect_bytes_limits,
        );
        let slice_bytes_error = reduce(
            &JournalSlice {
                tail: vec![FactEnvelope {
                    sequence: 1,
                    fact: Fact::ExecutionStarted,
                }],
                ..Default::default()
            },
            ResourceLimits {
                max_journal_bytes: 0,
                ..ResourceLimits::default()
            },
        );
        let gap_error = reduce(
            &JournalSlice {
                tail: vec![FactEnvelope {
                    sequence: 2,
                    fact: Fact::ExecutionStarted,
                }],
                ..Default::default()
            },
            ResourceLimits::default(),
        );

        // Assert
        assert!(
            matches!(fact_error, Err(KernelRejection::LimitExceeded(code)) if code == "journal_fact_limit")
        );
        assert!(
            matches!(effect_error, Err(KernelRejection::LimitExceeded(code)) if code == "effect_limit")
        );
        assert!(
            matches!(journal_bytes_error, Err(KernelRejection::LimitExceeded(code)) if code == "journal_bytes_limit")
        );
        assert!(
            matches!(effect_bytes_error, Err(KernelRejection::LimitExceeded(code)) if code == "effect_bytes_limit")
        );
        assert!(
            matches!(slice_bytes_error, Err(KernelRejection::LimitExceeded(code)) if code == "journal_bytes_limit")
        );
        assert_eq!(
            gap_error,
            Err(KernelRejection::InvalidCommand(
                "journal_sequence_invalid".into()
            ))
        );
        assert!(!decision.facts.is_empty());
    }

    #[test]
    fn snapshots_accept_valid_state_and_discard_each_invalid_shape() {
        // Arrange
        let state = ExecutionState {
            sequence: 2,
            started: true,
            ..Default::default()
        };
        let valid = Snapshot::new(2, "sha256:prefix", state);

        // Act
        let reduced = reduce(
            &JournalSlice {
                snapshot: Some(valid.clone()),
                ..Default::default()
            },
            ResourceLimits::default(),
        )
        .expect("valid snapshot");
        let mut invalid_version = valid.clone();
        invalid_version.state_version = 2;
        let mut invalid_sequence = valid.clone();
        invalid_sequence.through_sequence = 1;
        let mut invalid_digest = valid.clone();
        invalid_digest.prefix_digest.clear();
        let mut oversized = valid.clone();
        oversized.size_bytes = ResourceLimits::default().max_journal_bytes + 1;
        let mut mismatched_size = valid;
        mismatched_size.size_bytes += 1;

        // Assert
        assert_eq!(reduced.sequence, 2);
        for snapshot in [
            invalid_version,
            invalid_sequence,
            invalid_digest,
            oversized,
            mismatched_size,
        ] {
            let state = reduce(
                &JournalSlice {
                    snapshot: Some(snapshot),
                    ..Default::default()
                },
                ResourceLimits::default(),
            )
            .expect("invalid snapshot is ignored");
            assert_eq!(state, ExecutionState::default());
        }
    }

    #[test]
    fn journal_and_dispatcher_failures_are_classified_and_poisoned_guards_are_preserved() {
        // Arrange
        let envelope = command("start", ExecutionCommand::Start);
        let dispatcher = InMemoryEffectDispatcher::default();
        let command_error = decide_append_dispatch(
            &program(),
            &FailingJournal { failure: "command" },
            &dispatcher,
            &envelope,
            ResourceLimits::default(),
        );
        let load_error = decide_append_dispatch(
            &program(),
            &FailingJournal { failure: "load" },
            &dispatcher,
            &envelope,
            ResourceLimits::default(),
        );
        let append_error = decide_append_dispatch(
            &program(),
            &FailingJournal { failure: "append" },
            &dispatcher,
            &envelope,
            ResourceLimits::default(),
        );
        let dispatch_error = decide_append_dispatch(
            &program(),
            &InMemoryJournal::default(),
            &FailingDispatcher,
            &envelope,
            ResourceLimits::default(),
        );
        let conflict = InMemoryJournal::default();
        let conflict_result = conflict.append(
            &CommandEnvelope {
                expected_sequence: 1,
                ..envelope
            },
            Decision {
                facts: vec![],
                effects: vec![],
            },
        );
        let journal = Arc::new(InMemoryJournal::default());
        let poisoned_journal = Arc::clone(&journal);
        let _ = ThreadSpawn(move || {
            let _guard = poisoned_journal.executions.lock().expect("lock");
            panic!("poison journal");
        })
        .join();
        let dispatcher = Arc::new(InMemoryEffectDispatcher::default());
        let poisoned_dispatcher = Arc::clone(&dispatcher);
        let _ = ThreadSpawn(move || {
            let _guard = poisoned_dispatcher.effects.lock().expect("lock");
            panic!("poison dispatcher");
        })
        .join();

        // Act
        let journal_guard = journal.load("execution");
        let dispatcher_guard = dispatcher.effects();

        // Assert
        assert_eq!(
            command_error,
            Err(KernelInvocationFailure::Journal(
                "command lookup failed".into()
            ))
        );
        assert_eq!(
            load_error,
            Err(KernelInvocationFailure::Journal("load failed".into()))
        );
        assert_eq!(
            append_error,
            Err(KernelInvocationFailure::Journal("append failed".into()))
        );
        assert_eq!(
            dispatch_error,
            Err(KernelInvocationFailure::Dispatcher(
                "dispatch failed".into()
            ))
        );
        assert_eq!(
            conflict_result,
            Err(ExecutionJournalError::SequenceConflict)
        );
        assert_eq!(journal_guard, Err(ExecutionJournalError::LockPoisoned));
        assert_eq!(dispatcher_guard, Err(EffectDispatchError::LockPoisoned));
    }
}
