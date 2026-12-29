use crate::contracts::ports::{StreamEndpoint, StreamLimits, StreamMode};
use crate::domain::context::ExecutionRef;
use crate::domain::node::{PromiseCombinator, PromiseRef};
use crate::domain::state::HumanTaskSpec;
use serde_json::Value;
use thiserror::Error;

pub const MAX_FOR_EACH_CONCURRENCY: u64 = 256;
/// Items run one at a time unless the author asks for more.
pub const DEFAULT_CONCURRENCY: u64 = 1;
/// The name of the current item in the body of a `for_each` that does not choose one.
pub const DEFAULT_ITEM_BINDING: &str = "item";
pub const MAX_WHILE_ITERATIONS: u64 = 10_000;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ControlPlanError {
    #[error("node is not a kernel control node")]
    NotControlNode,
    #[error("control input `{0}` is required")]
    Missing(&'static str),
    #[error("control input `{0}` has the wrong type")]
    InvalidType(&'static str),
    #[error("control input `{0}` has an invalid value")]
    InvalidValue(&'static str),
    #[error("nested for_each concurrency exceeds {MAX_FOR_EACH_CONCURRENCY}")]
    NestedConcurrency,
    #[error("for_each combinations exceed {MAX_FOR_EACH_CONCURRENCY} branches")]
    CombinationOverflow,
    #[error("lock expected_revision {expected} does not match observed revision {observed}")]
    LockRevisionConflict { expected: i64, observed: i64 },
    #[error("invalid human_task: <redacted>")]
    InvalidHumanTask(String),
    #[error("nested BATCH plans are not supported")]
    NestedBatch,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ControlPlan {
    Lock(LockPlan),
    Signal(SignalPlan),
    Promise(PromisePlan),
    ForEach(ForEachPlan),
    While(WhilePlan),
    Try(TryPlan),
    ContinueAsNew(ContinueAsNewPlan),
    HumanTask(HumanTaskPlan),
    Match(MatchPlan),
    Batch(BatchPlan),
    WaitCallback(WaitCallbackPlan),
    PublishEvent(PublishEventPlan),
    Stream(StreamPlan),
}

#[derive(Clone, Debug, PartialEq)]
pub struct MatchPlan {
    pub selector: Option<Value>,
    pub cases: Vec<MatchCasePlan>,
    pub default: Option<MatchDefaultPlan>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MatchCasePlan {
    pub id: String,
    pub when: Option<Value>,
    pub equals: Option<Value>,
    pub branch: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MatchDefaultPlan {
    pub id: String,
    pub branch: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BatchPlan {
    pub items: Value,
    pub batch_size: u64,
    pub max_concurrency: u64,
    pub failure_policy: BatchFailurePolicy,
    pub aggregation: BatchAggregation,
    pub body: Vec<Value>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchFailurePolicy {
    FailFast,
    Collect,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchAggregation {
    OrderedResults,
    None,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaitCallbackPlan {
    pub timeout_ms: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PublishEventPlan {
    pub destination: String,
    pub event_type: String,
    pub payload: Value,
    pub key: Option<Value>,
    pub headers: serde_json::Map<String, Value>,
    pub idempotency: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct StreamPlan {
    pub mode: StreamMode,
    pub source: StreamEndpoint,
    pub destination: StreamEndpoint,
    pub limits: StreamLimits,
    pub body: Vec<Value>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LockPlan {
    pub key: String,
    pub mode: LockMode,
    pub ttl_ms: Option<u64>,
    pub wait_ms: Option<u64>,
    pub expected_revision: Option<i64>,
    pub fencing_token: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LockMode {
    Acquire,
    Release,
}

impl LockPlan {
    pub fn check_revision(&self, observed: i64) -> Result<(), ControlPlanError> {
        if let Some(expected) = self.expected_revision
            && expected != observed
        {
            return Err(ControlPlanError::LockRevisionConflict { expected, observed });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct SignalPlan {
    pub target: Value,
    pub name: String,
    pub payload: Value,
    pub on_conflict: SignalConflict,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SignalConflict {
    #[default]
    Overwrite,
    Ignore,
    Enqueue,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PromisePlan {
    pub mode: PromiseMode,
    pub name: Option<String>,
    pub ttl_ms: Option<u64>,
    pub timeout_ms: Option<u64>,
    pub combinator: Option<PromiseCombinatorSpec>,
    pub token: Option<String>,
    pub value: Option<Value>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PromiseMode {
    Create,
    Await,
    Resolve,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromiseCombinatorSpec {
    pub mode: PromiseCombinatorMode,
    pub names: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PromiseCombinatorMode {
    All,
    Any,
    Race,
}

impl PromiseCombinatorSpec {
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn build(&self, execution: ExecutionRef) -> Result<PromiseCombinator, ControlPlanError> {
        if self.names.is_empty() {
            return Err(ControlPlanError::InvalidValue("of"));
        }
        let mut leaves = Vec::with_capacity(self.names.len());
        for name in &self.names {
            let promise = PromiseRef::new(execution.clone(), name.clone())
                .map_err(|_| ControlPlanError::InvalidValue("of"))?;
            leaves.push(PromiseCombinator::Promise(promise));
        }
        Ok(match self.mode {
            PromiseCombinatorMode::All => PromiseCombinator::All(leaves),
            PromiseCombinatorMode::Any => PromiseCombinator::Any(leaves),
            PromiseCombinatorMode::Race => PromiseCombinator::FirstSuccess(leaves),
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ForEachPlan {
    pub items: Value,
    pub binding: String,
    pub max_concurrency: u64,
    pub on_error: ForEachErrorMode,
    pub body: Vec<Value>,
    pub aggregate: Option<ForEachAggregate>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForEachAggregate {
    pub mode: ForEachAggregateMode,
    pub source: ForEachAggregateSource,
    pub index: Option<usize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForEachAggregateMode {
    Concat,
    Join,
    Pick,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForEachAggregateSource {
    Results,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForEachErrorMode {
    FailFast,
    Collect,
}

impl ForEachPlan {
    pub fn validate_nested_limit(&self, child_limits: &[u64]) -> Result<(), ControlPlanError> {
        let mut product = self.max_concurrency;
        for child in child_limits {
            product = product
                .checked_mul(*child)
                .ok_or(ControlPlanError::NestedConcurrency)?;
            if product > MAX_FOR_EACH_CONCURRENCY {
                return Err(ControlPlanError::NestedConcurrency);
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct WhilePlan {
    pub condition: Value,
    pub body: Vec<Value>,
    pub limit: u64,
    pub on_limit: WhileLimit,
    pub interval_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WhileLimit {
    Fail,
    Complete,
    Pause,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TryPlan {
    pub body: Vec<Value>,
    pub compensate: Vec<Value>,
    pub finally: Vec<Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ContinueAsNewPlan {
    pub event: Value,
    pub carry_state: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct HumanTaskPlan {
    pub spec: HumanTaskSpec,
}
