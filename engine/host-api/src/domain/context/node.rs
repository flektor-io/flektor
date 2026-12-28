use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

use crate::domain::context::{
    ExecutionContext, ExecutionRef, ExecutorSlot, HOST_EXECUTION_AUTHORITY_METADATA_KEY,
    ProductScope,
};
use crate::domain::state::{FeatureDecisionError, FeatureDecisionSnapshot, FeatureDecisionType};

pub trait Clock: Send + Sync {
    /// Returns the current authority clock time.
    fn now(&self) -> DateTime<Utc>;
}

struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Fenced control-command receipt data available to an executing node.
pub struct ControlReceiptContext {
    /// Product scope that owns the control command.
    pub scope: ProductScope,
    /// Execution targeted by the command.
    pub execution: ExecutionRef,
    /// Stable identifier of the accepted command.
    pub command_id: String,
    /// Digest binding the receipt to the command payload.
    pub fingerprint: String,
    /// Execution revision that the command expected to update.
    pub expected_revision: i64,
    /// Owner identity that holds the command fence.
    pub owner_id: String,
    /// Monotonic fencing value for the command owner.
    pub fence: u64,
    /// Expiration time after which this receipt is no longer valid.
    pub expires_at: DateTime<Utc>,
    /// Serialized receipt template used when producing the command result.
    pub receipt_template: Vec<u8>,
}

#[derive(Clone)]
/// Execution metadata and cancellation controls passed to a node invocation.
pub struct NodeContext {
    /// Child cancellation token scoped to this node invocation.
    pub cancellation: CancellationToken,
    /// Workflow execution identity, timing, tracing, and input metadata.
    pub execution: ExecutionContext,
    /// Clock used to resolve authority time when no execution time is pinned.
    pub clock: Arc<dyn Clock>,
    /// Fenced control receipt associated with this invocation, if any.
    pub control_receipt: Option<ControlReceiptContext>,
    /// Executor slot used to suspend and reacquire worker capacity.
    pub executor_slot: Option<Arc<dyn ExecutorSlot>>,
}

impl NodeContext {
    /// Creates a context with fresh cancellation and default execution metadata.
    pub fn new() -> Self {
        Self {
            cancellation: CancellationToken::new(),
            execution: ExecutionContext::default(),
            clock: Arc::new(SystemClock),
            control_receipt: None,
            executor_slot: None,
        }
    }

    /// Returns the context of a step that runs inside this node.
    ///
    /// The step gets an invocation and an idempotency key of its own. Two steps, or two passes
    /// over the same step, are different effects for an external system.
    pub fn nested(&self, step: &str) -> Self {
        let mut nested = self.clone();
        nested.execution.invocation_id = format!("{}:{step}", self.execution.invocation_id);
        if !self.execution.idempotency_key.is_empty() {
            let mut digest = Sha256::new();
            digest.update(self.execution.idempotency_key.as_bytes());
            digest.update([0]);
            digest.update(step.as_bytes());
            nested.execution.idempotency_key = format!("sha256:{}", hex::encode(digest.finalize()));
        }
        nested
    }

    /// Creates a child invocation context while preserving inherited authority and tracing data.
    pub fn with_execution(
        &self,
        execution: &ExecutionRef,
        invocation_id: impl AsRef<str>,
        metadata: &ExecutionContext,
    ) -> Self {
        let mut execution_metadata = metadata.metadata.clone();
        execution_metadata.remove(HOST_EXECUTION_AUTHORITY_METADATA_KEY);
        if let Some(authority) = self
            .execution
            .metadata
            .get(HOST_EXECUTION_AUTHORITY_METADATA_KEY)
        {
            execution_metadata.insert(
                HOST_EXECUTION_AUTHORITY_METADATA_KEY.into(),
                authority.clone(),
            );
        }
        Self {
            cancellation: self.cancellation.child_token(),
            execution: ExecutionContext {
                include_node_outputs: false,
                capture_outputs_since: metadata.capture_outputs_since,
                capture_failed_attempt_inputs: metadata.capture_failed_attempt_inputs,
                trace_capture_budget_bytes: metadata.trace_capture_budget_bytes,
                trace_capture_budget_bytes_used: metadata.trace_capture_budget_bytes_used,
                execution: execution.clone(),
                invocation_id: invocation_id.as_ref().to_owned(),
                hermetic: metadata.hermetic,
                restarted_from: metadata.restarted_from.clone(),
                workflow_id: metadata.workflow_id.clone(),
                version: metadata.version.clone(),
                scope: metadata.scope.clone(),
                namespace: metadata.namespace.clone(),
                environment: metadata.environment.clone(),
                root_execution: metadata.root_execution.clone(),
                parent_execution: metadata.parent_execution.clone(),
                workflow_call_depth: metadata.workflow_call_depth,
                runtime_profile: metadata.runtime_profile.clone(),
                entity: metadata.entity.clone(),
                entity_fencing_token: metadata.entity_fencing_token.clone(),
                trace_id: metadata.trace_id.clone(),
                span_id: metadata.span_id.clone(),
                tracestate: metadata.tracestate.clone(),
                idempotency_key: metadata.idempotency_key.clone(),
                started_at: metadata.started_at,
                now: metadata.now,
                attempt: metadata.attempt,
                deadline_at: metadata.deadline_at,
                workflow_timeout_at: metadata.workflow_timeout_at,
                budget_reserve_ms: metadata.budget_reserve_ms,
                random_seed: metadata.random_seed,
                principal: metadata.principal.clone(),
                baggage: metadata.baggage.clone(),
                header_allowlist: metadata.header_allowlist.clone(),
                propagated_headers: metadata.propagated_headers.clone(),
                metadata: execution_metadata,
                visibility_attributes: Default::default(),
                feature_decision_catalog_digest: metadata.feature_decision_catalog_digest.clone(),
                feature_decision_snapshot: Arc::clone(&metadata.feature_decision_snapshot),
            },
            clock: Arc::clone(&self.clock),
            control_receipt: self.control_receipt.clone(),
            executor_slot: self.executor_slot.clone(),
        }
    }

    /// Creates a copy with independent cancellation for detached work.
    pub fn detached(&self) -> Self {
        Self {
            cancellation: CancellationToken::new(),
            execution: self.execution.clone(),
            clock: Arc::clone(&self.clock),
            control_receipt: self.control_receipt.clone(),
            executor_slot: self.executor_slot.clone(),
        }
    }

    /// Attaches the fenced receipt for the control command being executed.
    pub fn with_control_receipt(mut self, receipt: ControlReceiptContext) -> Self {
        self.control_receipt = Some(receipt);
        self
    }

    /// Returns the pinned workflow time, falling back to the configured clock.
    pub fn now(&self) -> DateTime<Utc> {
        self.execution.now.unwrap_or_else(|| self.clock.now())
    }

    /// Returns the current authority time without using a pinned workflow timestamp.
    pub fn authority_now(&self) -> DateTime<Utc> {
        self.clock.now()
    }

    /// Marks this execution context as hermetic or updates its current flag.
    pub fn with_hermetic(mut self, hermetic: bool) -> Self {
        self.execution.hermetic = hermetic;
        self
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: product scope serializes."
    )]
    /// Returns a JSON-safe projection of execution metadata for extension contexts.
    pub fn metadata_value(&self) -> Value {
        let mut value = Map::new();
        value.insert(
            "executionId".into(),
            Value::String(self.execution.execution.execution_id.to_string()),
        );
        value.insert(
            "runId".into(),
            Value::String(self.execution.execution.run_id.to_string()),
        );
        value.insert(
            "invocationId".into(),
            self.execution.invocation_id.clone().into(),
        );
        if let Some(seed) = self.execution.random_seed {
            value.insert("randomSeed".into(), seed.into());
        }
        value.insert(
            "workflowId".into(),
            self.execution.workflow_id.clone().into(),
        );
        value.insert("version".into(), self.execution.version.clone().into());
        value.insert(
            "scope".into(),
            serde_json::to_value(&self.execution.scope).expect("product scope serializes"),
        );
        value.insert("namespace".into(), self.execution.namespace.clone().into());
        value.insert(
            "environment".into(),
            self.execution.environment.clone().into(),
        );
        if self.execution.hermetic {
            value.insert("hermetic".into(), true.into());
        }
        value.insert("traceId".into(), self.execution.trace_id.clone().into());
        value.insert(
            "principal".into(),
            serde_json::json!({
                "subject": self.execution.principal.subject,
                "kind": self.execution.principal.kind,
            }),
        );
        value.insert("baggageEntries".into(), self.execution.baggage.len().into());
        value.insert(
            "idempotencyKey".into(),
            self.execution.idempotency_key.clone().into(),
        );
        if let Some(deadline_at) = self.execution.deadline_at {
            value.insert("deadlineAt".into(), deadline_at.to_rfc3339().into());
        }
        value.insert(
            "metadata".into(),
            Value::Object(self.execution.metadata.clone()),
        );
        value.insert("cancellationRequested".into(), self.is_cancelled().into());
        Value::Object(value)
    }

    /// Reports whether cancellation has been requested for this invocation.
    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    /// Returns the immutable feature decision snapshot captured for this execution.
    pub fn feature_decision_snapshot(&self) -> &FeatureDecisionSnapshot {
        &self.execution.feature_decision_snapshot
    }

    /// Looks up a feature decision while requiring its declared value type.
    pub fn feature_decision(
        &self,
        key: &str,
        value_type: FeatureDecisionType,
    ) -> Result<Option<&serde_json::Value>, FeatureDecisionError> {
        self.feature_decision_snapshot().lookup(key, value_type)
    }

    /// Reads a boolean feature decision, returning `None` when the key is absent.
    pub fn feature_decision_bool(&self, key: &str) -> Result<Option<bool>, FeatureDecisionError> {
        self.feature_decision_snapshot().bool(key)
    }

    /// Reads a string feature decision, returning `None` when the key is absent.
    pub fn feature_decision_string(&self, key: &str) -> Result<Option<&str>, FeatureDecisionError> {
        self.feature_decision_snapshot().string(key)
    }
}

impl Default for NodeContext {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{
        Baggage, ExecutorSlot, HOST_EXECUTION_AUTHORITY_METADATA_KEY, HeaderAllowlist,
    };
    use crate::domain::context::{
        Clock, DateTime, ExecutionContext, ExecutionRef, NodeContext, Utc,
    };
    use std::future::{Future, ready};
    use std::pin::Pin;
    use std::sync::Arc;

    #[test]
    fn each_nested_step_is_a_different_effect_with_a_stable_identity() {
        // Arrange
        let mut node = NodeContext::new();
        node.execution.invocation_id = "inv-1".into();
        node.execution.idempotency_key = "effect".into();

        // Act
        let first = node.nested("for_each:0").nested("charge");
        let second = node.nested("for_each:1").nested("charge");
        let repeated = node.nested("for_each:0").nested("charge");

        // Assert
        assert_eq!(first.execution.invocation_id, "inv-1:for_each:0:charge");
        assert_ne!(
            first.execution.idempotency_key,
            second.execution.idempotency_key
        );
        assert_ne!(first.execution.idempotency_key, "effect");
        assert_eq!(
            first.execution.idempotency_key,
            repeated.execution.idempotency_key
        );
        assert!(
            NodeContext::new()
                .nested("a")
                .execution
                .idempotency_key
                .is_empty()
        );
    }

    struct NoopSlot;

    impl ExecutorSlot for NoopSlot {
        fn suspend(&self) {}

        fn resume(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(ready(()))
        }

        fn ensure_held(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(ready(()))
        }
    }

    struct FixedClock(DateTime<Utc>);

    impl Clock for FixedClock {
        fn now(&self) -> DateTime<Utc> {
            self.0
        }
    }

    #[test]
    fn the_default_context_uses_the_system_clock() {
        // Arrange
        let context = NodeContext::default();
        let before = chrono::Utc::now();

        // Act
        let now = context.now();

        // Assert
        assert!(now >= before - chrono::Duration::seconds(5));
    }

    #[test]
    fn authority_time_advances_independently_from_the_transition_timestamp() {
        // Arrange
        let transition_now = DateTime::<Utc>::from_timestamp(100, 0).expect("timestamp");
        let authority_now = DateTime::<Utc>::from_timestamp(200, 0).expect("timestamp");
        let mut context = NodeContext::new();
        context.clock = Arc::new(FixedClock(authority_now));
        context.execution.now = Some(transition_now);

        // Act
        let durable_now = context.now();
        let live_now = context.authority_now();

        // Assert
        assert_eq!(durable_now, transition_now);
        assert_eq!(live_now, authority_now);
    }

    #[test]
    fn the_metadata_value_reports_a_declared_deadline() {
        // Arrange
        let mut context = NodeContext::new();
        context.execution.deadline_at =
            Some(DateTime::<Utc>::from_timestamp(60, 0).expect("timestamp"));

        // Act
        let metadata = context.metadata_value();

        // Assert
        assert!(metadata.get("deadlineAt").is_some());
    }

    #[test]
    fn node_context_propagates_execution_metadata_headers_and_cancellation() {
        // Arrange
        let execution = ExecutionRef::new("execution", "run-1").expect("execution");
        let mut metadata = ExecutionContext {
            execution: execution.clone(),
            workflow_id: "workflow".into(),
            version: "1.0.0".into(),
            hermetic: true,
            namespace: "namespace".into(),
            environment: "test".into(),
            random_seed: Some(7),
            baggage: Baggage::bounded([(String::from("trace"), String::from("value"))]).0,
            ..ExecutionContext::default()
        };
        metadata
            .metadata
            .insert("tenant".into(), serde_json::json!("acme"));
        let context = NodeContext::new();
        let propagated = context.with_execution(&execution, "invocation", &metadata);
        let allowlist = HeaderAllowlist::new(["x-request"]);
        let mut propagated = propagated;
        propagated.execution.with_headers(
            [(String::from("x-request"), String::from("request"))],
            &allowlist,
        );

        // Act
        let headers = propagated.execution.outgoing_headers("child");
        let metadata_value = propagated.metadata_value();
        let detached = propagated.detached();
        propagated.cancellation.cancel();

        // Assert
        assert_eq!(propagated.execution.invocation_id, "invocation");
        assert!(propagated.execution.hermetic);
        assert_eq!(propagated.execution.workflow_id, "workflow");
        assert_eq!(headers["x-request"], "request");
        assert_eq!(headers["baggage"], "trace=value");
        assert_eq!(metadata_value["executionId"], "execution");
        assert_eq!(metadata_value["randomSeed"], 7);
        assert_eq!(metadata_value["hermetic"], true);
        assert_eq!(metadata_value["metadata"]["tenant"], "acme");
        assert!(
            !metadata_value["cancellationRequested"]
                .as_bool()
                .unwrap_or(true)
        );
        assert!(!detached.is_cancelled());
        assert!(propagated.is_cancelled());
    }

    #[test]
    fn node_context_preserves_only_host_supplied_execution_authority() {
        // Arrange
        let execution = ExecutionRef::new("execution", "run-1").expect("execution");
        let mut host_context = NodeContext::new();
        host_context.execution.metadata.insert(
            HOST_EXECUTION_AUTHORITY_METADATA_KEY.into(),
            serde_json::json!("volatile"),
        );
        let mut supplied = ExecutionContext::default();
        supplied.metadata.insert(
            HOST_EXECUTION_AUTHORITY_METADATA_KEY.into(),
            serde_json::json!("durable"),
        );

        // Act
        let trusted = host_context.with_execution(&execution, "trusted", &supplied);
        let untrusted = NodeContext::new().with_execution(&execution, "untrusted", &supplied);

        // Assert
        assert_eq!(
            trusted
                .execution
                .metadata
                .get(HOST_EXECUTION_AUTHORITY_METADATA_KEY),
            Some(&serde_json::json!("volatile"))
        );
        assert!(
            !untrusted
                .execution
                .metadata
                .contains_key(HOST_EXECUTION_AUTHORITY_METADATA_KEY)
        );
    }

    #[test]
    fn derived_contexts_keep_the_executor_slot() {
        // Arrange
        let execution = ExecutionRef::new("execution", "run-1").expect("execution");
        let slot: Arc<dyn ExecutorSlot> = Arc::new(NoopSlot);
        let mut context = NodeContext::new();
        context.executor_slot = Some(Arc::clone(&slot));

        // Act
        let derived =
            context.with_execution(&execution, "invocation", &ExecutionContext::default());
        let detached = context.detached();

        // Assert
        assert!(NodeContext::new().executor_slot.is_none());
        assert!(Arc::ptr_eq(
            derived.executor_slot.as_ref().expect("derived slot"),
            &slot
        ));
        assert!(Arc::ptr_eq(
            detached.executor_slot.as_ref().expect("detached slot"),
            &slot
        ));
    }
}
