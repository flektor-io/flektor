use crate::contracts::ports::{
    EffectClass, EffectDeclaration, NodeFactory, NodeOperator, OperatorDescriptor,
    OperatorRegistration,
};
use crate::domain::utils::JsonMap;
use crate::operators::executors::{
    Assert, Delay, End, EntityCall, Mapping, Patch, Set, State, WaitEvent, WorkflowCall,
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
            "PATCH" => serde_json::json!({"value":{}}),
            "MATCH" => {
                serde_json::json!({"matchedCaseId":{"type":"string"},"branch":{"type":"string"},"defaulted":{"type":"boolean"}})
            }
            "BATCH" => {
                serde_json::json!({"results":{"type":"array"},"failed":{"type":"array"},"completed":{"type":"integer"}})
            }
            "WAIT_CALLBACK" => {
                serde_json::json!({"payload":{},"receivedAt":{"type":"string"},"tokenDigest":{"type":"string"}})
            }
            "PUBLISH_EVENT" => {
                serde_json::json!({"published":{"type":"boolean"},"id":{"type":"string"},"effectKey":{"type":"string"}})
            }
            "DELAY" => serde_json::json!({"waitedMs":{"type":"integer"}}),
            "WAIT_EVENT" => {
                serde_json::json!({"matched":{"type":"boolean"},"reason":{"type":"string"},"event":{"type":"object"},"eventName":{"type":"string"},"correlationKey":{"type":"string"}})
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
            "MAPPING" | "ASSERT" | "PATCH" | "END" | "MATCH" => EffectClass::Pure,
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
            "DELAY" | "END" | "HUMAN_TASK" | "PROMISE" | "WAIT_CALLBACK" | "WAIT_EVENT"
            | "WORKFLOW_CALL" => 3,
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
                "Nodo interna de transformación.",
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
                "Verifica una condición determinista y falla con un código estable si no se cumple.",
                "core",
                &["deterministic"],
                &[],
                OperatorSchemaBuilder::assert_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "PATCH",
                "Patch",
                "Aplica JSON Patch RFC 6902 o Merge Patch RFC 7396 de forma determinista.",
                "core",
                &["deterministic"],
                &[],
                OperatorSchemaBuilder::patch_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "STATE",
                "State",
                "Lee y muta estado durable en el mismo commit que la nodo.",
                "core",
                &["durable_state", "optimistic_concurrency"],
                &["state"],
                OperatorSchemaBuilder::state_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "END",
                "End",
                "Nodo terminal del workflow.",
                "core",
                &["terminal"],
                &[],
                OperatorSchemaBuilder::end_schema(),
                OperatorSchemaBuilder::task_rules(true),
            ),
            builtin!(
                "WORKFLOW_CALL",
                "Workflow call",
                "Invoca otro workflow.",
                "orchestration",
                &["orchestration", "cross_workflow"],
                &["workflow"],
                OperatorSchemaBuilder::workflow_call_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "ENTITY_CALL",
                "Entity call",
                "Invoca un handler durable de entidad.",
                "orchestration",
                &["orchestration", "entity"],
                &["entity_invocation"],
                OperatorSchemaBuilder::entity_call_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "DELAY",
                "Delay",
                "Espera una duración o timestamp.",
                "orchestration",
                &["timer"],
                &["scheduler"],
                OperatorSchemaBuilder::delay_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "WAIT_EVENT",
                "Wait event",
                "Espera un evento correlacionado.",
                "orchestration",
                &["event_wait"],
                &["events"],
                OperatorSchemaBuilder::wait_event_schema(),
                OperatorSchemaBuilder::task_rules_with_timed_out(),
            ),
            builtin!(
                "LOCK",
                "Lock",
                "Adquiere, libera o renueva un lock durable.",
                "orchestration",
                &["lock"],
                &["lock"],
                OperatorSchemaBuilder::lock_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "SIGNAL",
                "Signal",
                "Envía una señal a otra ejecución.",
                "orchestration",
                &["orchestration"],
                &["control"],
                OperatorSchemaBuilder::signal_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "PROMISE",
                "Promise",
                "Crea, espera o resuelve una promesa durable.",
                "orchestration",
                &["orchestration"],
                &["promises"],
                OperatorSchemaBuilder::promise_schema(),
                OperatorSchemaBuilder::task_rules_with_timed_out(),
            ),
            builtin!(
                "FOR_EACH",
                "For each",
                "Procesa una colección con ejecución durable y acotada.",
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
                "Ejecuta un bloque con compensación durable.",
                "orchestration",
                &["orchestration"],
                &[],
                OperatorSchemaBuilder::try_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "CONTINUE_AS_NEW",
                "Continue as new",
                "Continúa una ejecución como una nueva generación.",
                "orchestration",
                &["orchestration", "durable_state"],
                &["state"],
                OperatorSchemaBuilder::continue_as_new_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "HUMAN_TASK",
                "Human task",
                "Espera la resolución de una tarea humana durable.",
                "orchestration",
                &["orchestration", "human_task"],
                &["human_tasks"],
                OperatorSchemaBuilder::human_task_schema(),
                OperatorSchemaBuilder::task_rules_with_timed_out(),
            ),
            builtin!(
                "MATCH",
                "Match",
                "Selecciona exactamente una rama según predicados deterministas ordenados.",
                "orchestration",
                &["orchestration", "deterministic"],
                &[],
                OperatorSchemaBuilder::match_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "BATCH",
                "Batch",
                "Agrupa una colección en lotes deterministas con concurrencia acotada.",
                "orchestration",
                &["orchestration", "durable_state"],
                &["state"],
                OperatorSchemaBuilder::batch_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
            builtin!(
                "WAIT_CALLBACK",
                "Wait callback",
                "Espera un callback externo mediante el camino durable de awakeables.",
                "orchestration",
                &["orchestration", "external_awakeable"],
                &["promises"],
                OperatorSchemaBuilder::wait_callback_schema(),
                OperatorSchemaBuilder::task_rules_with_timed_out(),
            ),
            builtin!(
                "PUBLISH_EVENT",
                "Publish event",
                "Publica un evento externo después del commit mediante el outbox durable.",
                "orchestration",
                &["orchestration", "events"],
                &["events"],
                OperatorSchemaBuilder::publish_event_schema(),
                OperatorSchemaBuilder::task_rules(false),
            ),
        ]
    }
}
