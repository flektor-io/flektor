use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::contracts::ports::{Error, NodeOperator, NodeRuntime, StateStorePort};
use crate::domain::context::NodeContext;
use crate::domain::error::{CoreError, ErrorCode, FailureBehavior, NodeFailure};
use crate::domain::node::{NodeDefinition, Output, ResolvedInput, RunOutcome};
use crate::domain::state::{
    NamespaceStateScope, StateDiff, StateHydration, StateKey, StateMutation, StateNamespace,
    StateOperation, StateScope, StateScopeSelector, WorkflowStateScope,
};
use crate::domain::utils::JsonMap;

use crate::operators::executors::ExecutorSupport;
pub struct State {
    spec: NodeDefinition,
}

impl State {
    pub fn new(input: Option<JsonMap>) -> Self {
        Self {
            spec: ExecutorSupport::task_spec("STATE", input),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Operation {
    #[default]
    Get,
    Set,
    Delete,
    List,
    Diff,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Config {
    #[serde(default)]
    op: Operation,
    scope: StateScopeSelector,
    #[serde(default)]
    namespace: Option<String>,
    #[serde(default)]
    key: Option<String>,
    #[serde(default)]
    default: Option<Value>,
    #[serde(default)]
    required: bool,
    #[serde(default)]
    value: Option<Value>,
    #[serde(default)]
    expected_revision: Option<i64>,
    #[serde(default)]
    create_only: bool,
    #[serde(default)]
    prefix: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    include_values: bool,
    #[serde(default = "default_update")]
    update: bool,
}

fn default_update() -> bool {
    true
}

impl Config {
    fn key(&self) -> Result<StateKey, CoreError> {
        StateKey::user(
            self.key
                .as_deref()
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "STATE operation requires key".into(),
                })?,
        )
    }

    fn value(&self) -> Result<&Value, CoreError> {
        self.value
            .as_ref()
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "STATE operation requires value".into(),
            })
    }
}

impl State {
    fn scope(context: &NodeContext, config: &Config) -> Result<StateScope, CoreError> {
        let execution = &context.execution;
        match config.scope {
            StateScopeSelector::Execution => Ok(StateScope::Execution(execution.execution.clone())),
            StateScopeSelector::RootExecution => Ok(StateScope::RootExecution(
                execution
                    .root_execution
                    .clone()
                    .unwrap_or_else(|| execution.execution.clone()),
            )),
            StateScopeSelector::Entity => execution
                .entity
                .clone()
                .map(StateScope::Entity)
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "STATE entity scope requires entity context".into(),
                }),
            StateScopeSelector::Workflow => Ok(StateScope::Workflow(WorkflowStateScope {
                namespace: execution.namespace.clone(),
                environment: execution.environment.clone(),
                workflow_id: execution.workflow_id.clone(),
            })),
            StateScopeSelector::Namespace => Ok(StateScope::Namespace(NamespaceStateScope {
                namespace: execution.namespace.clone(),
                environment: execution.environment.clone(),
                name: config
                    .namespace
                    .clone()
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "STATE namespace scope requires namespace".into(),
                    })?,
            })),
        }
    }

    fn mutation(
        context: &NodeContext,
        scope: StateScope,
        operation: StateOperation,
    ) -> Result<StateMutation, CoreError> {
        let fencing_token = scope
            .entity()
            .is_some()
            .then(|| context.execution.entity_fencing_token.clone())
            .flatten();
        let mutation = StateMutation {
            scope,
            operations: vec![operation],
            fencing_token,
        };
        mutation.validate()?;
        Ok(mutation)
    }

    /// Fails the node when the workflow expects a revision that the key does not have.
    fn check_revision(expected: Option<i64>, observed: i64) -> Result<(), Error> {
        if expected.is_none_or(|expected| expected == observed) {
            return Ok(());
        }
        Err(Error::Classified(Box::new(NodeFailure::new(
            ErrorCode::StateConflict,
            "state key does not have the expected revision",
            FailureBehavior::Fail,
        ))))
    }

    fn finish(values: JsonMap, state_mutation: Option<StateMutation>) -> RunOutcome {
        match state_mutation {
            Some(state_mutation) => RunOutcome::CompleteWithState {
                output: Output {
                    values,
                    ..Output::default()
                },
                state_mutation,
            },
            None => Output {
                values,
                ..Output::default()
            }
            .into_outcome(),
        }
    }

    fn check_retention(runtime: &NodeRuntime, scope: &StateScope) -> Result<(), CoreError> {
        let durable = runtime.durable_ports()?;
        if scope.is_shared()
            && durable.retention().shared_state.is_none()
            && !durable.retention().shared_state_permanent
        {
            return Err(CoreError::InvalidCommand { reason: "STATE workflow and namespace scopes require shared_state retention or explicit permanence".into(), });
        }
        Ok(())
    }
}

#[async_trait]
impl NodeOperator for State {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    fn validate(&self) -> Result<(), CoreError> {
        ExecutorSupport::validate_spec(&self.spec, "STATE")
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        self.validate().map_err(ExecutorSupport::core_err_to_node)?;
        let config: Config = serde_json::from_value(Value::Object(input.values))
            .map_err(|error| Error::Message(format!("invalid STATE config: {error}")))?;
        let scope = Self::scope(context, &config).map_err(ExecutorSupport::core_err_to_node)?;
        scope
            .validate()
            .map_err(ExecutorSupport::core_err_to_node)?;
        Self::check_retention(runtime, &scope).map_err(ExecutorSupport::core_err_to_node)?;
        let store = runtime
            .ports
            .state
            .as_ref()
            .ok_or_else(|| Error::Message("STATE requires StateStorePort".into()))?;

        match config.op {
            Operation::Get => Self::run_get(context, store.as_ref(), &scope, &config).await,
            Operation::Set => Self::run_set(context, store.as_ref(), &scope, &config).await,
            Operation::Delete => Self::run_delete(context, store.as_ref(), scope, &config).await,
            Operation::Diff => Self::run_diff(context, store.as_ref(), scope, &config).await,
            Operation::List => Self::run_list(context, store.as_ref(), &scope, &config).await,
        }
    }
}

impl State {
    async fn run_get(
        context: &NodeContext,
        store: &dyn StateStorePort,
        scope: &StateScope,
        config: &Config,
    ) -> Result<RunOutcome, Error> {
        let key = config.key().map_err(ExecutorSupport::core_err_to_node)?;
        let entry = store
            .get(context, scope, &key)
            .await
            .map_err(ExecutorSupport::core_err_to_node)?;
        if config.required && entry.is_none() {
            return Err(Error::Message("STATE required key is absent".into()));
        }
        let mut values = JsonMap::from_iter([
            ("found".into(), Value::Bool(entry.is_some())),
            (
                "value".into(),
                entry
                    .as_ref()
                    .map(|entry| entry.value.clone())
                    .or(config.default.clone())
                    .unwrap_or(Value::Null),
            ),
            (
                "revision".into(),
                json!(entry.as_ref().map_or(0, |entry| entry.revision)),
            ),
        ]);
        values.insert("key".into(), Value::String(key.name));
        Ok(Self::finish(values, None))
    }

    async fn run_set(
        context: &NodeContext,
        store: &dyn StateStorePort,
        scope: &StateScope,
        config: &Config,
    ) -> Result<RunOutcome, Error> {
        let key = config.key().map_err(ExecutorSupport::core_err_to_node)?;
        let current = store
            .get(context, scope, &key)
            .await
            .map_err(ExecutorSupport::core_err_to_node)?;
        let observed_revision = current.as_ref().map_or(0, |entry| entry.revision);
        let expected_revision = if config.create_only {
            if config.expected_revision.is_some() {
                return Err(Error::Message(
                    "STATE create_only cannot combine expectedRevision".into(),
                ));
            }
            Some(0)
        } else {
            config.expected_revision.or(Some(observed_revision))
        };
        Self::check_revision(expected_revision, observed_revision)?;
        let next_revision = current
            .as_ref()
            .map_or(1, |entry| entry.revision.saturating_add(1));
        let value = config
            .value()
            .map_err(ExecutorSupport::core_err_to_node)?
            .clone();
        let mutation = Self::mutation(
            context,
            scope.clone(),
            StateOperation::Set {
                key: key.clone(),
                value: value.clone(),
                expected_revision,
            },
        )
        .map_err(ExecutorSupport::core_err_to_node)?;
        Ok(Self::finish(
            JsonMap::from_iter([
                ("key".into(), Value::String(key.name)),
                ("value".into(), value),
                ("revision".into(), json!(next_revision)),
                ("created".into(), Value::Bool(current.is_none())),
            ]),
            Some(mutation),
        ))
    }

    async fn run_delete(
        context: &NodeContext,
        store: &dyn StateStorePort,
        scope: StateScope,
        config: &Config,
    ) -> Result<RunOutcome, Error> {
        let key = config.key().map_err(ExecutorSupport::core_err_to_node)?;
        let current = store
            .get(context, &scope, &key)
            .await
            .map_err(ExecutorSupport::core_err_to_node)?;
        let next_revision = current
            .as_ref()
            .map_or(1, |entry| entry.revision.saturating_add(1));
        let observed_revision = current.as_ref().map_or(0, |entry| entry.revision);
        let expected_revision = config.expected_revision.or(Some(observed_revision));
        Self::check_revision(expected_revision, observed_revision)?;
        let mutation = Self::mutation(
            context,
            scope,
            StateOperation::Clear {
                key: key.clone(),
                expected_revision,
            },
        )
        .map_err(ExecutorSupport::core_err_to_node)?;
        Ok(Self::finish(
            JsonMap::from_iter([
                ("key".into(), Value::String(key.name)),
                ("deleted".into(), Value::Bool(current.is_some())),
                ("revision".into(), json!(next_revision)),
            ]),
            Some(mutation),
        ))
    }

    async fn run_diff(
        context: &NodeContext,
        store: &dyn StateStorePort,
        scope: StateScope,
        config: &Config,
    ) -> Result<RunOutcome, Error> {
        let key = config.key().map_err(ExecutorSupport::core_err_to_node)?;
        let value = config
            .value()
            .map_err(ExecutorSupport::core_err_to_node)?
            .clone();
        let diff: StateDiff = store
            .diff(context, &scope, &key, &value)
            .await
            .map_err(ExecutorSupport::core_err_to_node)?;
        let mutation = (diff.changed && config.update)
            .then(|| {
                Self::mutation(
                    context,
                    scope,
                    StateOperation::Set {
                        key: key.clone(),
                        value,
                        expected_revision: Some(diff.revision),
                    },
                )
            })
            .transpose()
            .map_err(ExecutorSupport::core_err_to_node)?;
        Ok(Self::finish(
            JsonMap::from_iter([
                ("changed".into(), Value::Bool(diff.changed)),
                ("previous".into(), diff.previous.unwrap_or(Value::Null)),
                (
                    "revision".into(),
                    json!(if mutation.is_some() {
                        diff.revision.saturating_add(1)
                    } else {
                        diff.revision
                    }),
                ),
            ]),
            mutation,
        ))
    }

    async fn run_list(
        context: &NodeContext,
        store: &dyn StateStorePort,
        scope: &StateScope,
        config: &Config,
    ) -> Result<RunOutcome, Error> {
        let limit = config.limit.unwrap_or(100);
        if limit == 0 || limit > 1_024 {
            return Err(Error::Message(
                "STATE list limit must be between 1 and 1024".into(),
            ));
        }
        let prefix = config.prefix.clone().unwrap_or_default();
        let hydrated = store
            .load_state(context, scope, StateHydration::Eager)
            .await
            .map_err(ExecutorSupport::core_err_to_node)?;
        let entries = hydrated
            .values()
            .iter()
            .filter(|(key, _)| {
                key.namespace == StateNamespace::User && key.name.starts_with(&prefix)
            })
            .take(limit)
            .collect::<Vec<_>>();
        let keys = entries
            .iter()
            .map(|(key, _)| Value::String(key.name.clone()))
            .collect::<Vec<_>>();
        let mut values = JsonMap::from_iter([("keys".into(), Value::Array(keys))]);
        if config.include_values {
            let values_by_key = entries
                .into_iter()
                .map(|(key, entry)| (key.name.clone(), entry.value.clone()))
                .collect::<JsonMap>();
            values.insert("values".into(), Value::Object(values_by_key));
        }
        Ok(Self::finish(values, None))
    }
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use serde_json::json;
    use std::collections::{BTreeMap, BTreeSet};

    use crate::operators::executors::state::{
        Config, CoreError, JsonMap, NodeOperator, NodeRuntime, Operation, State, StateStorePort,
    };

    use crate::contracts::ports::{Error, RuntimePorts};
    use crate::domain::context::NodeContext;
    use crate::domain::context::{EntityKey, EntityRef, ExecutionRef};
    use crate::domain::error::ErrorCode;
    use crate::domain::node::{ResolvedInput, RunOutcome};
    use crate::domain::state::{
        FencingToken, HydratedState, RetentionPolicy, StateCommit, StateEntry, StateHydration,
        StateKey, StateKeyPage, StateLookup,
    };
    use crate::domain::state::{StateMutation, StateOperation, StateScope, StateScopeSelector};
    use std::sync::Arc;
    use std::time::Duration;

    struct Store {
        entry: Option<StateEntry>,
        hydrated: HydratedState,
        get_error: bool,
        load_error: bool,
    }

    #[async_trait]
    impl StateStorePort for Store {
        async fn load_state(
            &self,
            _ctx: &NodeContext,
            _scope: &StateScope,
            _hydration: StateHydration,
        ) -> Result<HydratedState, CoreError> {
            if self.load_error {
                return Err(CoreError::Message {
                    message: "load failed".into(),
                });
            }
            Ok(self.hydrated.clone())
        }

        async fn fetch(
            &self,
            _ctx: &NodeContext,
            _scope: &StateScope,
            _key: &StateKey,
            _revision: i64,
        ) -> Result<StateLookup, CoreError> {
            if self.get_error {
                return Err(CoreError::Message {
                    message: "get failed".into(),
                });
            }
            Ok(self.entry.clone())
        }

        async fn get(
            &self,
            _ctx: &NodeContext,
            _scope: &StateScope,
            _key: &StateKey,
        ) -> Result<StateLookup, CoreError> {
            if self.get_error {
                return Err(CoreError::Message {
                    message: "get failed".into(),
                });
            }
            Ok(self.entry.clone())
        }

        async fn get_many(
            &self,
            _ctx: &NodeContext,
            _scope: &StateScope,
            _keys: &[StateKey],
        ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
            Err(CoreError::Message {
                message: "not configured".into(),
            })
        }

        async fn list_keys(
            &self,
            _ctx: &NodeContext,
            _scope: &StateScope,
            _after: Option<&StateKey>,
            _limit: usize,
        ) -> Result<StateKeyPage, CoreError> {
            Err(CoreError::Message {
                message: "not configured".into(),
            })
        }

        async fn apply(
            &self,
            _ctx: &NodeContext,
            _mutation: StateMutation,
        ) -> Result<StateCommit, CoreError> {
            Err(CoreError::Message {
                message: "not configured".into(),
            })
        }
    }

    #[test]
    fn state_config_requires_keys_and_values_for_keyed_operations() {
        // Arrange
        let get: Config = serde_json::from_value(serde_json::json!({
            "scope": "execution",
            "key": "answer"
        }))
        .expect("get config");
        let set: Config = serde_json::from_value(serde_json::json!({
            "op": "set",
            "scope": "execution",
            "key": "answer",
            "value": 42
        }))
        .expect("set config");
        let missing: Config = serde_json::from_value(serde_json::json!({
            "scope": "execution"
        }))
        .expect("missing config");

        let get_key = get.key();
        let set_value = set.value();
        // Act
        let missing_key = missing.key();

        // Assert
        assert_eq!(get_key.expect("key").name, "answer");
        assert_eq!(set_value.expect("value"), &serde_json::json!(42));
        assert!(missing_key.is_err());
    }

    #[test]
    fn state_scope_resolution_covers_execution_workflow_and_namespace_requirements() {
        // Arrange
        let mut context = NodeContext::new();
        context.execution.namespace = "namespace".into();
        context.execution.environment = "test".into();
        context.execution.workflow_id = "workflow".into();
        let execution_config = Config {
            op: Operation::Get,
            scope: StateScopeSelector::Execution,
            namespace: None,
            key: Some("key".into()),
            default: None,
            required: false,
            value: None,
            expected_revision: None,
            create_only: false,
            prefix: None,
            limit: None,
            include_values: false,
            update: true,
        };
        let workflow_config: Config = serde_json::from_value(serde_json::json!({
            "scope": "workflow",
            "key": "key"
        }))
        .expect("workflow config");
        let namespace_config: Config = serde_json::from_value(serde_json::json!({
            "scope": "namespace",
            "namespace": "shared",
            "key": "key"
        }))
        .expect("namespace config");

        let execution = State::scope(&context, &execution_config).expect("execution scope");
        let workflow = State::scope(&context, &workflow_config).expect("workflow scope");
        let namespace = State::scope(&context, &namespace_config).expect("namespace scope");
        // Act
        let missing_namespace = State::scope(
            &context,
            &Config {
                namespace: None,
                ..namespace_config
            },
        );

        // Assert
        assert!(matches!(execution, StateScope::Execution(_)));
        assert!(matches!(workflow, StateScope::Workflow(_)));
        assert!(matches!(namespace, StateScope::Namespace(_)));
        assert!(missing_namespace.is_err());
    }

    #[test]
    fn finish_keeps_state_mutations_distinct_from_plain_completion() {
        // Arrange
        let values = JsonMap::from_iter([("changed".into(), serde_json::json!(true))]);
        let mut context = NodeContext::new();
        context.execution.execution = ExecutionRef::new("execution", "run").expect("execution");
        let scope = StateScope::Execution(context.execution.execution.clone());
        let key = StateKey::user("answer").expect("key");
        let operation = StateOperation::Set {
            key,
            value: serde_json::json!(42),
            expected_revision: Some(0),
        };

        // Act
        let plain = State::finish(values.clone(), None);
        let mutated = State::finish(
            values,
            Some(State::mutation(&context, scope, operation).expect("mutation")),
        );

        // Assert
        assert!(
            plain
                .as_complete()
                .expect("plain")
                .values
                .contains_key("changed")
        );
        assert!(matches!(mutated, RunOutcome::CompleteWithState { .. }));
    }

    #[test]
    fn state_scope_and_retention_helpers_cover_root_defaults_and_shared_policy() {
        // Arrange
        let mut context = NodeContext::new();
        context.execution.execution = ExecutionRef::new("execution", "run").expect("execution");
        context.execution.root_execution =
            Some(ExecutionRef::new("root", "run-0").expect("root execution"));
        let root_config: Config = serde_json::from_value(serde_json::json!({
            "scope": "root_execution"
        }))
        .expect("root config");
        let workflow_config: Config = serde_json::from_value(serde_json::json!({
            "scope": "workflow"
        }))
        .expect("workflow config");

        let root = State::scope(&context, &root_config).expect("root scope");
        let shared = State::scope(&context, &workflow_config).expect("workflow scope");
        let rejected = State::check_retention(&NodeRuntime::default(), &shared);
        let mut runtime = NodeRuntime::with_ports(RuntimePorts {
            retention: RetentionPolicy {
                shared_state_permanent: true,
                ..Default::default()
            },
            ..RuntimePorts::default()
        });
        let accepted = State::check_retention(&runtime, &shared);
        // Act
        runtime.ports.retention.shared_state_permanent = false;

        // Assert
        assert!(matches!(root, StateScope::RootExecution(_)));
        assert!(rejected.is_err());
        assert!(accepted.is_ok());
        assert!(!runtime.ports.retention.shared_state_permanent);
    }

    #[tokio::test]
    async fn state_operations_cover_get_set_delete_diff_and_list_outputs() {
        // Arrange
        let key = StateKey::user("answer").expect("key");
        let entry = StateEntry {
            value: json!(41),
            revision: 3,
            updated_at: chrono::Utc::now(),
        };
        let values = BTreeMap::from([(key.clone(), entry.clone())]);
        let hydrated =
            HydratedState::from_parts(values, BTreeSet::from([key.clone()]), false, false, 3)
                .expect("hydrated state");
        let store = Store {
            entry: Some(entry),
            hydrated,
            get_error: false,
            load_error: false,
        };
        let context = NodeContext::new();
        let scope =
            StateScope::Execution(ExecutionRef::new("execution", "run").expect("execution"));
        let get: Config =
            serde_json::from_value(json!({"scope": "execution", "key": "answer"})).expect("get");
        let set: Config = serde_json::from_value(
            json!({"scope": "execution", "key": "answer", "value": 42, "expectedRevision": 3}),
        )
        .expect("set");
        let delete: Config =
            serde_json::from_value(json!({"scope": "execution", "key": "answer"})).expect("delete");
        let diff: Config = serde_json::from_value(
            json!({"scope": "execution", "key": "answer", "value": 42, "update": false}),
        )
        .expect("diff");
        let list: Config = serde_json::from_value(
            json!({"scope": "execution", "prefix": "ans", "limit": 10, "includeValues": true}),
        )
        .expect("list");

        let got = State::run_get(&context, &store, &scope, &get)
            .await
            .expect("get");
        let set_result = State::run_set(&context, &store, &scope, &set)
            .await
            .expect("set");
        let deleted = State::run_delete(&context, &store, scope.clone(), &delete)
            .await
            .expect("delete");
        let diff_result = State::run_diff(&context, &store, scope.clone(), &diff)
            .await
            .expect("diff");
        let listed = State::run_list(&context, &store, &scope, &list)
            .await
            .expect("list");

        let required: Config = serde_json::from_value(json!({
            "scope": "execution",
            "key": "missing",
            "required": true
        }))
        .expect("required");
        let create_only: Config = serde_json::from_value(json!({
            "scope": "execution",
            "key": "answer",
            "value": 42,
            "createOnly": true,
            "expectedRevision": 3
        }))
        .expect("create only");
        let invalid_list: Config =
            serde_json::from_value(json!({"scope": "execution", "limit": 0}))
                .expect("invalid list");
        let missing_store = Store {
            entry: None,
            hydrated: HydratedState::from_parts(BTreeMap::new(), BTreeSet::new(), false, false, 0)
                .expect("empty state"),
            get_error: false,
            load_error: false,
        };
        let required_error = State::run_get(&context, &missing_store, &scope, &required).await;
        let create_only_error = State::run_set(&context, &store, &scope, &create_only).await;
        let stale_set: Config = serde_json::from_value(json!({
            "scope": "execution", "key": "answer", "value": 42, "expectedRevision": 9
        }))
        .expect("stale set");
        let stale_delete: Config = serde_json::from_value(json!({
            "scope": "execution", "key": "answer", "expectedRevision": 9
        }))
        .expect("stale delete");
        let existing: Config = serde_json::from_value(json!({
            "scope": "execution", "key": "answer", "value": 42, "createOnly": true
        }))
        .expect("existing key");
        let conflicts = [
            State::run_set(&context, &store, &scope, &stale_set).await,
            State::run_set(&context, &store, &scope, &existing).await,
            State::run_delete(&context, &store, scope.clone(), &stale_delete).await,
        ];
        // Act
        let list_error = State::run_list(&context, &store, &scope, &invalid_list).await;

        // Assert
        assert_eq!(got.as_complete().expect("get output").values["revision"], 3);
        assert!(matches!(set_result, RunOutcome::CompleteWithState { .. }));
        assert!(matches!(deleted, RunOutcome::CompleteWithState { .. }));
        assert_eq!(
            diff_result.as_complete().expect("diff output").values["changed"],
            true
        );
        let listed = listed.as_complete().expect("list output");
        assert_eq!(listed.values["keys"], json!(["answer"]));
        assert_eq!(listed.values["values"]["answer"], 41);
        assert!(required_error.is_err());
        assert!(create_only_error.is_err());
        assert!(conflicts.iter().all(|result| matches!(
            result,
            Err(Error::Classified(failure)) if failure.code == ErrorCode::StateConflict
        )));
        assert!(list_error.is_err());
    }

    fn runtime(store: Option<Arc<dyn StateStorePort>>, retention: RetentionPolicy) -> NodeRuntime {
        NodeRuntime::with_ports(RuntimePorts {
            state: store,
            retention,
            ..Default::default()
        })
    }

    fn valid_context() -> NodeContext {
        let mut context = NodeContext::new();
        context.execution.execution = ExecutionRef::new("execution", "run").expect("execution");
        context.execution.namespace = "namespace".into();
        context.execution.environment = "test".into();
        context.execution.workflow_id = "workflow".into();
        context
    }

    fn empty_store() -> Store {
        Store {
            entry: None,
            hydrated: HydratedState::from_parts(BTreeMap::new(), BTreeSet::new(), false, false, 0)
                .expect("empty state"),
            get_error: false,
            load_error: false,
        }
    }

    #[tokio::test]
    async fn state_run_validates_config_ports_scopes_and_retention() {
        // Arrange
        let state = State::new(None);
        let context = valid_context();
        let store = Arc::new(empty_store());
        let retained = RetentionPolicy {
            shared_state: Some(Duration::from_secs(60)),
            ..Default::default()
        };
        let execution = runtime(Some(store.clone()), RetentionPolicy::default());
        let workflow = runtime(Some(store.clone()), retained.clone());

        // Act
        let get = state
            .run(
                &context,
                ResolvedInput {
                    values: JsonMap::from_iter([
                        ("scope".into(), json!("execution")),
                        ("key".into(), json!("answer")),
                    ]),
                    ..Default::default()
                },
                &execution,
            )
            .await;
        let shared = state
            .run(
                &context,
                ResolvedInput {
                    values: JsonMap::from_iter([
                        ("op".into(), json!("get")),
                        ("scope".into(), json!("workflow")),
                        ("key".into(), json!("answer")),
                    ]),
                    ..Default::default()
                },
                &workflow,
            )
            .await;
        let malformed = state
            .run(
                &context,
                ResolvedInput {
                    values: JsonMap::from_iter([
                        ("op".into(), json!("unknown")),
                        ("scope".into(), json!("execution")),
                    ]),
                    ..Default::default()
                },
                &execution,
            )
            .await;
        let missing_port = state
            .run(
                &context,
                ResolvedInput {
                    values: JsonMap::from_iter([
                        ("scope".into(), json!("execution")),
                        ("key".into(), json!("answer")),
                    ]),
                    ..Default::default()
                },
                &runtime(None, RetentionPolicy::default()),
            )
            .await;
        let missing_namespace = state
            .run(
                &context,
                ResolvedInput {
                    values: JsonMap::from_iter([
                        ("scope".into(), json!("namespace")),
                        ("key".into(), json!("answer")),
                    ]),
                    ..Default::default()
                },
                &workflow,
            )
            .await;
        let entity_scope = state
            .run(
                &context,
                ResolvedInput {
                    values: JsonMap::from_iter([
                        ("scope".into(), json!("entity")),
                        ("key".into(), json!("answer")),
                    ]),
                    ..Default::default()
                },
                &execution,
            )
            .await;

        // Assert
        assert!(get.is_ok());
        assert!(shared.is_ok());
        assert!(malformed.is_err());
        assert!(missing_port.is_err());
        assert!(missing_namespace.is_err());
        assert!(entity_scope.is_err());
    }

    #[tokio::test]
    async fn state_run_covers_entity_fencing_defaults_revisions_and_store_errors() {
        // Arrange
        let state = State::new(None);
        let mut context = valid_context();
        context.execution.entity = Some(
            EntityRef::new(
                "org",
                "project",
                "namespace",
                "test",
                "service",
                EntityKey::new("entity").expect("entity key"),
            )
            .expect("entity"),
        );
        context.execution.entity_fencing_token = Some(FencingToken(7));
        let store = Arc::new(empty_store());
        let node_runtime = runtime(Some(store.clone()), RetentionPolicy::default());

        // Act
        let entity_set = state
            .run(
                &context,
                ResolvedInput {
                    values: JsonMap::from_iter([
                        ("op".into(), json!("set")),
                        ("scope".into(), json!("entity")),
                        ("key".into(), json!("answer")),
                        ("value".into(), json!(42)),
                        ("createOnly".into(), json!(true)),
                    ]),
                    ..Default::default()
                },
                &node_runtime,
            )
            .await
            .expect("entity set");
        let missing_value = state
            .run(
                &context,
                ResolvedInput {
                    values: JsonMap::from_iter([
                        ("op".into(), json!("set")),
                        ("scope".into(), json!("execution")),
                        ("key".into(), json!("answer")),
                    ]),
                    ..Default::default()
                },
                &node_runtime,
            )
            .await;
        let absent_default = state
            .run(
                &context,
                ResolvedInput {
                    values: JsonMap::from_iter([
                        ("scope".into(), json!("execution")),
                        ("key".into(), json!("missing")),
                        ("default".into(), json!("fallback")),
                    ]),
                    ..Default::default()
                },
                &node_runtime,
            )
            .await
            .expect("default get");
        let required = state
            .run(
                &context,
                ResolvedInput {
                    values: JsonMap::from_iter([
                        ("scope".into(), json!("execution")),
                        ("key".into(), json!("missing")),
                        ("required".into(), json!(true)),
                    ]),
                    ..Default::default()
                },
                &node_runtime,
            )
            .await;
        let failing_get = Arc::new(Store {
            get_error: true,
            ..empty_store()
        });
        let store_error = state
            .run(
                &context,
                ResolvedInput {
                    values: JsonMap::from_iter([
                        ("scope".into(), json!("execution")),
                        ("key".into(), json!("answer")),
                    ]),
                    ..Default::default()
                },
                &runtime(Some(failing_get), RetentionPolicy::default()),
            )
            .await;

        // Assert
        let RunOutcome::CompleteWithState { state_mutation, .. } = entity_set else {
            panic!("entity state mutation expected")
        };
        assert_eq!(state_mutation.fencing_token, Some(FencingToken(7)));
        assert!(missing_value.is_err());
        assert_eq!(
            absent_default.as_complete().expect("default output").values["value"],
            "fallback"
        );
        assert!(required.is_err());
        assert!(store_error.is_err());
    }

    #[tokio::test]
    async fn state_diff_and_list_cover_noop_updates_filters_limits_and_load_errors() {
        // Arrange
        let key = StateKey::user("answer").expect("key");
        let entry = StateEntry {
            value: json!(41),
            revision: 3,
            updated_at: chrono::Utc::now(),
        };
        let hydrated = HydratedState::from_parts(
            BTreeMap::from([(key.clone(), entry.clone())]),
            BTreeSet::from([key]),
            false,
            false,
            3,
        )
        .expect("hydrated state");
        let store = Arc::new(Store {
            entry: Some(entry),
            hydrated,
            get_error: false,
            load_error: false,
        });
        let context = valid_context();
        let scope = StateScope::Execution(context.execution.execution.clone());
        let unchanged: Config = serde_json::from_value(json!({
            "scope": "execution",
            "key": "answer",
            "value": 41,
            "update": true
        }))
        .expect("unchanged");
        let changed: Config = serde_json::from_value(json!({
            "scope": "execution",
            "key": "answer",
            "value": 42,
            "update": true
        }))
        .expect("changed");
        let invalid_limits = [0, 1025]
            .into_iter()
            .map(|limit| {
                serde_json::from_value(json!({"scope":"execution", "limit": limit}))
                    .expect("list config")
            })
            .collect::<Vec<Config>>();
        let failing_store = Arc::new(Store {
            entry: None,
            hydrated: HydratedState::from_parts(BTreeMap::new(), BTreeSet::new(), false, false, 0)
                .expect("empty"),
            get_error: false,
            load_error: true,
        });

        // Act
        let no_change = State::run_diff(&context, store.as_ref(), scope.clone(), &unchanged)
            .await
            .expect("no-op diff");
        let update = State::run_diff(&context, store.as_ref(), scope.clone(), &changed)
            .await
            .expect("changed diff");
        let zero_limit =
            State::run_list(&context, store.as_ref(), &scope, &invalid_limits[0]).await;
        let high_limit =
            State::run_list(&context, store.as_ref(), &scope, &invalid_limits[1]).await;
        let load_error = State::run_list(
            &context,
            failing_store.as_ref(),
            &scope,
            &serde_json::from_value(json!({"scope":"execution"})).expect("default list"),
        )
        .await;

        // Assert
        assert!(matches!(no_change, RunOutcome::Complete { .. }));
        assert!(matches!(update, RunOutcome::CompleteWithState { .. }));
        assert!(zero_limit.is_err());
        assert!(high_limit.is_err());
        assert!(load_error.is_err());
    }
}
