use crate::contracts::ports::{
    EffectClass, EffectDeclaration, NodeFactory, NodeOperator, OperatorDescriptor,
    OperatorRegistration,
};
use crate::domain::utils::JsonMap;
use crate::operators::executors::{
    Assert, Delay, End, EntityCall, Log, Mapping, Patch, Set, State, WaitEvent, WorkflowCall,
};
use crate::operators::schema::OperatorSchemaBuilder;
use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};

static BUILTIN_DESCRIPTORS: OnceLock<Vec<OperatorDescriptor>> = OnceLock::new();
static BUILTIN_DEFINITIONS: OnceLock<Vec<OperatorRegistration>> = OnceLock::new();

pub struct DescriptorBuilder;

struct BuiltinDescriptorSpec<'a> {
    kind: &'a str,
    label: &'a str,
    description: &'a str,
    category: &'a str,
    capabilities: &'a [&'a str],
    required_ports: &'a [&'a str],
    config_schema: JsonMap,
    graph_rules: JsonMap,
}

impl DescriptorBuilder {
    fn definition(descriptor: OperatorDescriptor, factory: NodeFactory) -> OperatorRegistration {
        OperatorRegistration {
            descriptor,
            factory,
        }
    }

    fn factory<F>(build: F) -> NodeFactory
    where
        F: Fn() -> Box<dyn NodeOperator> + Send + Sync + 'static,
    {
        Arc::new(build)
    }

    fn output_schema(kind: &str) -> JsonMap {
        let closed = matches!(
            kind,
            "ASSERT"
                | "LOG"
                | "DELAY"
                | "PATCH"
                | "STATE"
                | "WAIT_EVENT"
                | "ENTITY_CALL"
                | "MATCH"
                | "BATCH"
                | "WAIT_CALLBACK"
                | "PUBLISH_EVENT"
        );
        let properties = match kind {
            "ASSERT" => serde_json::json!({"passed":{"type":"boolean"}}),
            "LOG" => {
                serde_json::json!({"level":{"type":"string"},"message":{"type":"string"},"fields":{"type":"object"}})
            }
            "PATCH" => serde_json::json!({"value":{}}),
            "MATCH" => {
                serde_json::json!({"matchedCaseId":{"type":"string"},"branch":{"type":"string"},"defaulted":{"type":"boolean"}})
            }
            "BATCH" => {
                serde_json::json!({"results":{"type":"array"},"failed":{"type":"array"},"completed":{"type":"integer"}})
            }
            "WAIT_CALLBACK" => {
                serde_json::json!({"payload":{},"timedOut":{"type":"boolean"}})
            }
            "PUBLISH_EVENT" => {
                serde_json::json!({"published":{"type":"boolean"},"id":{"type":"string"},"effectKey":{"type":"string"},"destination":{"type":"string"},"type":{"type":"string"},"payload":{},"key":{},"headers":{"type":"object"}})
            }
            "DELAY" => serde_json::json!({"waitedMs":{"type":"integer"}}),
            "WAIT_EVENT" => {
                serde_json::json!({"matched":{"type":"boolean"},"timedOut":{"type":"boolean"},"reason":{"type":"string"},"event":{"type":"object"},"eventName":{"type":"string"},"correlationKey":{"type":"string"},"correlationDigest":{"type":"string"}})
            }
            "WORKFLOW_CALL" => {
                serde_json::json!({
                    "workflowId":{"type":"string"},
                    "executionId":{"type":"string"},
                    "runId":{"type":"string"},
                    "version":{"type":"string"},
                    "workflowStatus":{"type":"string"},
                    "variables":{"type":"object"},
                    "receiptOutcome":{}
                })
            }
            "ENTITY_CALL" => {
                serde_json::json!({"status":{"type":"string"},"revision":{"type":"integer"},"output":{},"commandId":{"type":"string"}})
            }
            "STATE" => {
                serde_json::json!({"found":{"type":"boolean"},"value":{},"revision":{"type":"integer"},"key":{"type":"string"},"created":{"type":"boolean"},"deleted":{"type":"boolean"},"keys":{"type":"array","items":{"type":"string"}},"values":{"type":"object"},"changed":{"type":"boolean"},"previous":{}})
            }
            _ => serde_json::json!({}),
        };
        serde_json::json!({"type":"object","properties":properties,"additionalProperties":!closed})
            .as_object()
            .cloned()
            .unwrap_or_default()
    }

    fn builtin(spec: BuiltinDescriptorSpec<'_>) -> OperatorDescriptor {
        OperatorDescriptor {
            kind: spec.kind.into(),
            schema_version: Self::schema_version(spec.kind),
            label: spec.label.into(),
            description: spec.description.into(),
            category: spec.category.into(),
            icon: String::new(),
            config_schema: spec.config_schema,
            output_schema: Self::output_schema(spec.kind),
            graph_rules: spec.graph_rules,
            capabilities: spec
                .capabilities
                .iter()
                .map(|value| (*value).into())
                .collect(),
            required_ports: spec
                .required_ports
                .iter()
                .map(|value| (*value).into())
                .collect(),
            required_assets: Vec::new(),
            effect: Self::effect_declaration(spec.kind),
            effect_variants: Default::default(),
        }
    }

    fn effect_declaration(kind: &str) -> Option<EffectDeclaration> {
        let class = Self::effect_class(kind)?;
        Some(match kind {
            "SIGNAL" => EffectDeclaration {
                class: Some(class),
                key_placement: Some("durable signal identity".into()),
                ..Default::default()
            },
            "PUBLISH_EVENT" => EffectDeclaration {
                class: Some(class),
                key_placement: Some("outbox event identity".into()),
                ..Default::default()
            },
            _ => EffectDeclaration::fixed(class),
        })
    }

    fn effect_class(kind: &str) -> Option<EffectClass> {
        Some(match kind {
            "MAPPING" | "ASSERT" | "PATCH" | "END" | "MATCH" | "LOG" => EffectClass::Pure,
            "SIGNAL" => EffectClass::IdempotentByKey,
            "PUBLISH_EVENT" => EffectClass::AtLeastOnce,
            "SET" | "STATE" | "WORKFLOW_CALL" | "ENTITY_CALL" | "DELAY" | "WAIT_EVENT" | "LOCK"
            | "PROMISE" | "FOR_EACH" | "WHILE" | "TRY" | "CONTINUE_AS_NEW" | "HUMAN_TASK"
            | "BATCH" | "WAIT_CALLBACK" => EffectClass::Idempotent,
            _ => return None,
        })
    }

    fn schema_version(kind: &str) -> i32 {
        match kind {
            "HUMAN_TASK" | "WAIT_CALLBACK" | "WAIT_EVENT" => 4,
            "BATCH" | "CONTINUE_AS_NEW" | "DELAY" | "END" | "FOR_EACH" | "LOCK" | "PROMISE"
            | "PUBLISH_EVENT" | "TRY" | "WORKFLOW_CALL" => 3,
            _ => 2,
        }
    }

    pub(crate) fn builtin_descriptors() -> Vec<OperatorDescriptor> {
        Self::builtin_descriptors_ref().clone()
    }

    pub fn descriptors() -> Vec<OperatorDescriptor> {
        Self::builtin_descriptors()
    }

    pub(crate) fn builtin_definitions() -> Vec<OperatorRegistration> {
        Self::builtin_definitions_ref().clone()
    }

    pub(crate) fn builtin_definition_for_kind(kind: &str) -> Option<OperatorRegistration> {
        let normalized = OperatorDescriptor::normalize_kind(kind).into_owned();
        if normalized.is_empty() {
            return None;
        }
        let descriptor = Self::builtin_descriptors_ref()
            .iter()
            .find(|descriptor| OperatorDescriptor::normalize_kind(&descriptor.kind) == normalized)?
            .clone();
        let factory = Self::factory_for_kind(&normalized)?;
        Some(Self::definition(descriptor, factory))
    }

    pub fn builtin_kinds() -> BTreeSet<String> {
        Self::builtin_descriptors()
            .into_iter()
            .map(|descriptor| OperatorDescriptor::normalize_kind(&descriptor.kind).into_owned())
            .collect()
    }

    fn builtin_descriptors_ref() -> &'static Vec<OperatorDescriptor> {
        BUILTIN_DESCRIPTORS.get_or_init(Self::build_builtin_descriptors)
    }

    fn builtin_definitions_ref() -> &'static Vec<OperatorRegistration> {
        BUILTIN_DEFINITIONS.get_or_init(Self::build_builtin_definitions)
    }

    fn factory_for_kind(kind: &str) -> Option<NodeFactory> {
        Some(match kind {
            "MAPPING" => Self::factory(|| Box::new(Mapping::new(None))),
            "ASSERT" => Self::factory(|| Box::new(Assert::new(None))),
            "SET" => Self::factory(|| Box::new(Set::new(None))),
            "PATCH" => Self::factory(|| Box::new(Patch::new(None))),
            "STATE" => Self::factory(|| Box::new(State::new(None))),
            "END" => Self::factory(|| Box::new(End::new(None))),
            "WORKFLOW_CALL" => Self::factory(|| Box::new(WorkflowCall::new(None))),
            "ENTITY_CALL" => Self::factory(|| Box::new(EntityCall::new(None))),
            "LOG" => Self::factory(|| Box::new(Log::new(None))),
            "DELAY" => Self::factory(|| Box::new(Delay::new(None))),
            "WAIT_EVENT" => Self::factory(|| Box::new(WaitEvent::new(None))),
            _ => return None,
        })
    }

    fn build_builtin_definitions() -> Vec<OperatorRegistration> {
        Self::builtin_descriptors_ref()
            .iter()
            .filter_map(|descriptor| {
                let kind = OperatorDescriptor::normalize_kind(&descriptor.kind);
                Some(Self::definition(
                    descriptor.clone(),
                    Self::factory_for_kind(&kind)?,
                ))
            })
            .collect()
    }

    fn build_builtin_descriptors() -> Vec<OperatorDescriptor> {
        macro_rules! builtin {
            (
                $kind:expr,
                $label:expr,
                $description:expr,
                $category:expr,
                $capabilities:expr,
                $required_ports:expr,
                $config_schema:expr,
                $graph_rules:expr $(,)?
            ) => {
                Self::builtin(BuiltinDescriptorSpec {
                    kind: $kind,
                    label: $label,
                    description: $description,
                    category: $category,
                    capabilities: $capabilities,
                    required_ports: $required_ports,
                    config_schema: $config_schema,
                    graph_rules: $graph_rules,
                })
            };
        }
        vec![
            builtin!(
                "MAPPING",
                "Mapping",
                "Transforms data inside the engine.",
                "core",
                &["internal"],
                &[],
                OperatorSchemaBuilder::object_schema(true),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "SET",
                "Set variables",
                "Updates or removes host-owned workflow variables.",
                "core",
                &["variables", "deterministic"],
                &[],
                OperatorSchemaBuilder::set_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "ASSERT",
                "Assert",
                "Checks a deterministic condition and fails with a stable code when it does not hold.",
                "core",
                &["deterministic"],
                &[],
                OperatorSchemaBuilder::assert_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "PATCH",
                "Patch",
                "Applies a JSON Patch (RFC 6902) or a Merge Patch (RFC 7396).",
                "core",
                &["deterministic"],
                &[],
                OperatorSchemaBuilder::patch_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "STATE",
                "State",
                "Reads and changes durable state in the same commit as the node.",
                "core",
                &["durable_state", "optimistic_concurrency"],
                &["state"],
                OperatorSchemaBuilder::state_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "END",
                "End",
                "Ends the workflow and sets its result.",
                "core",
                &["terminal"],
                &[],
                OperatorSchemaBuilder::end_schema(),
                OperatorSchemaBuilder::task_rules(true),
            ),
            builtin!(
                "WORKFLOW_CALL",
                "Workflow call",
                "Calls another workflow.",
                "orchestration",
                &["orchestration", "cross_workflow"],
                &["workflow"],
                OperatorSchemaBuilder::workflow_call_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "ENTITY_CALL",
                "Entity call",
                "Calls a durable entity handler.",
                "orchestration",
                &["orchestration", "entity"],
                &["entity_invocation"],
                OperatorSchemaBuilder::entity_call_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "LOG",
                "Log",
                "Writes a record to the log sink. It has no effect on the workflow result.",
                "core",
                &["observability"],
                &[],
                OperatorSchemaBuilder::log_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "DELAY",
                "Delay",
                "Waits for a duration or until a timestamp.",
                "orchestration",
                &["timer"],
                &["scheduler"],
                OperatorSchemaBuilder::delay_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "WAIT_EVENT",
                "Wait event",
                "Waits for a correlated event.",
                "orchestration",
                &["event_wait"],
                &["events"],
                OperatorSchemaBuilder::wait_event_schema(),
                OperatorSchemaBuilder::task_rules_with_timed_out(),
            ),
            builtin!(
                "LOCK",
                "Lock",
                "Acquires, releases or renews a durable lock.",
                "orchestration",
                &["lock"],
                &["lock"],
                OperatorSchemaBuilder::lock_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "SIGNAL",
                "Signal",
                "Sends a signal to another execution.",
                "orchestration",
                &["orchestration"],
                &["control"],
                OperatorSchemaBuilder::signal_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "PROMISE",
                "Promise",
                "Creates, awaits or resolves a durable promise.",
                "orchestration",
                &["orchestration"],
                &["promises"],
                OperatorSchemaBuilder::promise_schema(),
                OperatorSchemaBuilder::task_rules_with_timed_out(),
            ),
            builtin!(
                "FOR_EACH",
                "For each",
                "Runs a body for each item of a collection, with bounded concurrency.",
                "orchestration",
                &["orchestration", "durable_state"],
                &["state"],
                OperatorSchemaBuilder::for_each_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "WHILE",
                "While",
                "Runs a sequential body with a durable condition and iteration limit.",
                "orchestration",
                &["orchestration", "durable_state"],
                &["state", "scheduler"],
                OperatorSchemaBuilder::while_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "TRY",
                "Try",
                "Runs a block and compensates its completed steps when it fails.",
                "orchestration",
                &["orchestration"],
                &[],
                OperatorSchemaBuilder::try_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "CONTINUE_AS_NEW",
                "Continue as new",
                "Continues an execution as a new generation.",
                "orchestration",
                &["orchestration", "durable_state"],
                &["state"],
                OperatorSchemaBuilder::continue_as_new_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "HUMAN_TASK",
                "Human task",
                "Waits for a person to complete a task.",
                "orchestration",
                &["orchestration", "human_task"],
                &["human_tasks"],
                OperatorSchemaBuilder::human_task_schema(),
                OperatorSchemaBuilder::task_rules_with_timed_out(),
            ),
            builtin!(
                "MATCH",
                "Match",
                "Selects exactly one branch with ordered deterministic predicates.",
                "orchestration",
                &["orchestration", "deterministic"],
                &[],
                OperatorSchemaBuilder::match_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "BATCH",
                "Batch",
                "Groups a collection into batches and runs a body for each one, with bounded concurrency.",
                "orchestration",
                &["orchestration", "durable_state"],
                &["state"],
                OperatorSchemaBuilder::batch_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "WAIT_CALLBACK",
                "Wait callback",
                "Waits for an external callback.",
                "orchestration",
                &["orchestration", "external_awakeable"],
                &["promises"],
                OperatorSchemaBuilder::wait_callback_schema(),
                OperatorSchemaBuilder::task_rules_with_timed_out(),
            ),
            builtin!(
                "PUBLISH_EVENT",
                "Publish event",
                "Publishes an external event after the commit, through the durable outbox.",
                "orchestration",
                &["orchestration", "events"],
                &["events"],
                OperatorSchemaBuilder::publish_event_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
        ]
    }
}
