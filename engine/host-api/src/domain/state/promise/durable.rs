use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::mem::take as MemTake;
use std::time::Duration;

use crate::domain::context::ExecutionRef;
use crate::domain::error::{CoreError, ErrorCode, ErrorPhase};
use crate::domain::node::{CombinatorLeaf, CombinatorLimits, PromiseCombinator, PromiseRef};
use crate::domain::state::PromiseToken;
use crate::domain::state::{ControlWake, ErrorEvent};
use crate::domain::utils::CanonicalJson;
use crate::domain::workflow::{CompositionMode, LimitMode, LimitSet, SuspensionCause};

/// Current persisted schema version for durable promises.
pub const PROMISE_SCHEMA_VERSION: i32 = 1;
/// Default limit for simultaneously active durable promises per execution.
pub const DEFAULT_MAX_PROMISES: usize = 256;
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "camelCase")]
/// Terminal result and settlement time for a promise.
#[allow(missing_docs)]
pub enum SettleOutcome {
    /// The promise settled with a value.
    Resolved {
        value: Value,
        settled_at: DateTime<Utc>,
    },
    /// The promise settled with an error.
    Rejected {
        error: ErrorEvent,
        settled_at: DateTime<Utc>,
    },
    /// The promise reached its expiration deadline.
    Expired { settled_at: DateTime<Utc> },
    /// The promise was cancelled with a reason.
    Cancelled {
        reason: String,
        settled_at: DateTime<Utc>,
    },
}

impl SettleOutcome {
    fn settled_at(&self) -> DateTime<Utc> {
        match self {
            Self::Resolved { settled_at, .. }
            | Self::Rejected { settled_at, .. }
            | Self::Expired { settled_at }
            | Self::Cancelled { settled_at, .. } => *settled_at,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "camelCase")]
/// Evaluation state of a durable promise composition.
#[allow(missing_docs)]
pub enum CombinatorOutcome {
    #[default]
    /// The composition has not reached a terminal result.
    Pending,
    /// The selected promises produced a value according to the composition rule.
    Resolved {
        values: Vec<CombinatorValue>,
        decided_by: Vec<PromiseRef>,
    },
    /// The composition failed with an error.
    Rejected { error: ErrorEvent },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Value from a promise that contributed to a resolved composition.
#[allow(missing_docs)]
pub struct CombinatorValue {
    pub promise: PromiseRef,
    pub value: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Terminal result for one promise leaf in a durable composition.
#[allow(missing_docs)]
pub struct SettledPromise {
    pub promise: PromiseRef,
    pub outcome: SettleOutcome,
}

#[derive(Clone, Debug)]
enum EvaluatedCombinator {
    Pending,
    Resolved {
        values: BTreeMap<PromiseRef, Value>,
        decided_by: Vec<PromiseRef>,
        decided_at: DateTime<Utc>,
    },
    Rejected {
        error: ErrorEvent,
        decided_at: DateTime<Utc>,
    },
}

impl PromiseCombinator {
    /// Returns all promise and timer leaves in deterministic traversal order.
    pub fn leaves(&self) -> Vec<CombinatorLeaf> {
        let mut stack = vec![self];
        let mut leaves = Vec::new();
        while let Some(node) = stack.pop() {
            match node {
                Self::Promise(promise) => leaves.push(CombinatorLeaf::Promise(promise.clone())),
                Self::Timer { wake_at } => leaves.push(CombinatorLeaf::Timer { wake_at: *wake_at }),
                Self::All(members) | Self::Any(members) | Self::FirstSuccess(members) => {
                    stack.extend(members.iter().rev());
                }
                Self::Quorum { members, .. } => stack.extend(members.iter().rev()),
            }
        }
        leaves
    }

    /// Validates composition depth, size, quorum, and unique leaf constraints.
    pub fn validate(&self, limits: &CombinatorLimits) -> Result<(), CoreError> {
        let mut stack = vec![(self, 0usize)];
        let mut leaves = 0usize;
        let mut seen = BTreeSet::new();
        while let Some((node, depth)) = stack.pop() {
            if depth > limits.max_depth {
                return Err(CoreError::CombinatorTooDeep {
                    max: limits.max_depth,
                });
            }
            match node {
                Self::Promise(promise) => {
                    promise.validate()?;
                    PromiseCombinator::validate_leaf(
                        &mut leaves,
                        &mut seen,
                        limits.max_leaves,
                        CombinatorLeaf::Promise(promise.clone()),
                        "a promise may appear only once in a composition",
                    )?;
                }
                Self::Timer { wake_at } => {
                    PromiseCombinator::validate_leaf(
                        &mut leaves,
                        &mut seen,
                        limits.max_leaves,
                        CombinatorLeaf::Timer { wake_at: *wake_at },
                        "a timer may appear only once in a composition",
                    )?;
                }
                Self::All(members) | Self::Any(members) | Self::FirstSuccess(members) => {
                    if members.is_empty() {
                        return Err(CoreError::CombinatorInvalid {
                            reason: "a combinator must contain at least one member".into(),
                        });
                    }
                    stack.extend(members.iter().rev().map(|member| (member, depth + 1)));
                }
                Self::Quorum { n, members } => {
                    if *n == 0 || *n > members.len() {
                        return Err(CoreError::CombinatorInvalid {
                            reason: "quorum n must be between one and the member count".into(),
                        });
                    }
                    stack.extend(members.iter().rev().map(|member| (member, depth + 1)));
                }
            }
        }
        Ok(())
    }

    /// Evaluates the composition from settled leaves at the supplied logical time.
    pub fn evaluate(
        &self,
        settled: &BTreeMap<PromiseRef, SettleOutcome>,
        now: DateTime<Utc>,
    ) -> CombinatorOutcome {
        match self.evaluate_inner(settled, now) {
            EvaluatedCombinator::Pending => CombinatorOutcome::Pending,
            EvaluatedCombinator::Resolved {
                values, decided_by, ..
            } => CombinatorOutcome::Resolved {
                values: PromiseCombinator::combinator_values(values),
                decided_by,
            },
            EvaluatedCombinator::Rejected { error, .. } => CombinatorOutcome::Rejected { error },
        }
    }

    /// Converts the composition into the suspension cause used by workflow execution.
    pub fn suspension_cause(&self) -> SuspensionCause {
        match self {
            Self::Promise(promise) => SuspensionCause::Promise {
                promise_ref: promise.clone(),
                expires_at: None,
            },
            Self::Timer { wake_at } => SuspensionCause::Timer { wake_at: *wake_at },
            Self::All(members) => PromiseCombinator::composite_cause(members, CompositionMode::All),
            Self::Any(members) => PromiseCombinator::composite_cause(members, CompositionMode::Any),
            Self::FirstSuccess(members) => {
                PromiseCombinator::composite_cause(members, CompositionMode::FirstSuccess)
            }
            Self::Quorum { members, .. } => {
                PromiseCombinator::composite_cause(members, CompositionMode::Quorum)
            }
        }
    }

    fn evaluate_inner(
        &self,
        settled: &BTreeMap<PromiseRef, SettleOutcome>,
        now: DateTime<Utc>,
    ) -> EvaluatedCombinator {
        match self {
            Self::Promise(promise) => PromiseCombinator::evaluate_promise(promise, settled),
            Self::Timer { wake_at } => PromiseCombinator::evaluate_timer(*wake_at, now),
            Self::All(members) => PromiseCombinator::evaluate_all_members(members, settled, now),
            Self::Any(members) => PromiseCombinator::evaluate_any_members(members, settled, now),
            Self::FirstSuccess(members) => {
                PromiseCombinator::evaluate_first_success(members, settled, now)
            }
            Self::Quorum { n, members } => {
                PromiseCombinator::evaluate_quorum(*n, members, settled, now)
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Workflow activation waiting for a promise, with registration and expiration times.
#[allow(missing_docs)]
pub struct Waiter {
    pub execution: ExecutionRef,
    pub invocation_id: String,
    pub node: String,
    #[serde(default)]
    pub registered_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub expires_at: Option<DateTime<Utc>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_wake: Option<ControlWake>,
}

impl Waiter {
    /// Creates a waiter from execution, invocation, node, and optional control-wake identity.
    pub fn from_parts(
        execution: ExecutionRef,
        invocation_id: String,
        node: String,
        control_wake: Option<ControlWake>,
    ) -> Self {
        Self {
            execution,
            invocation_id,
            node,
            registered_at: None,
            expires_at: None,
            control_wake,
        }
    }
}

impl Default for Waiter {
    fn default() -> Self {
        Self {
            execution: ExecutionRef::unassigned(),
            invocation_id: Default::default(),
            node: Default::default(),
            registered_at: Default::default(),
            expires_at: Default::default(),
            control_wake: Default::default(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase")]
/// Current lifecycle state of a durable promise.
#[allow(missing_docs)]
pub enum PromiseState {
    /// The promise is unresolved and retains its active waiters.
    Pending { waiters: Vec<Waiter> },
    /// The promise resolved with a value and canonical value fingerprint.
    Resolved {
        value: Value,
        resolved_at: DateTime<Utc>,
        fingerprint: String,
    },
    /// The promise rejected with a structured error.
    Rejected {
        error: ErrorEvent,
        rejected_at: DateTime<Utc>,
    },
    /// The promise expired before resolution.
    Expired { expired_at: DateTime<Utc> },
    /// The promise was cancelled before resolution.
    Cancelled {
        reason: String,
        cancelled_at: DateTime<Utc>,
    },
}

impl PromiseState {
    /// Creates an unresolved promise state with no waiters.
    pub fn pending() -> Self {
        Self::Pending {
            waiters: Vec::new(),
        }
    }

    /// Returns whether the promise is unresolved.
    pub const fn is_pending(&self) -> bool {
        matches!(self, Self::Pending { .. })
    }

    /// Returns whether the promise has resolved, rejected, expired, or been cancelled.
    pub const fn is_terminal(&self) -> bool {
        !self.is_pending()
    }

    /// Borrows the active waiters, or an empty slice for terminal states.
    pub fn waiters(&self) -> &[Waiter] {
        match self {
            Self::Pending { waiters } => waiters,
            _ => &[],
        }
    }

    /// Removes and returns all active waiters.
    pub fn take_waiters(&mut self) -> Vec<Waiter> {
        match self {
            Self::Pending { waiters } => MemTake(waiters),
            _ => Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Durable state machine for a promise and its pending waiters.
///
/// A promise transitions from pending to exactly one terminal outcome. A
/// repeated resolution with the same value is idempotent; a different value is
/// a conflict. Waiters are moved into [`PromiseReceipt`] when the promise is
/// settled so wake delivery can be retried without replaying the transition.
#[allow(missing_docs)]
pub struct DurablePromise {
    pub schema_version: i32,
    pub promise: PromiseRef,
    pub token_digest: String,
    pub state: PromiseState,
    pub created_at: DateTime<Utc>,
    #[serde(default)]
    pub expires_at: Option<DateTime<Utc>>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pending_wakes: Vec<Waiter>,
}

impl DurablePromise {
    /// Creates a pending promise with a one-way token digest and optional expiry.
    pub fn new(
        promise: PromiseRef,
        token: &PromiseToken,
        created_at: DateTime<Utc>,
        expires_in: Option<Duration>,
    ) -> Result<Self, CoreError> {
        promise.validate()?;
        let expires_at = expires_in.and_then(|duration| {
            chrono::Duration::from_std(duration)
                .ok()
                .and_then(|delta| created_at.checked_add_signed(delta))
        });
        Ok(Self {
            schema_version: PROMISE_SCHEMA_VERSION,
            promise,
            token_digest: token.digest(),
            state: PromiseState::pending(),
            created_at,
            expires_at,
            pending_wakes: Vec::new(),
        })
    }

    /// Returns a public snapshot of the promise state.
    pub fn view(&self) -> PromiseView {
        PromiseView {
            promise: self.promise.clone(),
            state: self.state.clone(),
            created_at: self.created_at,
            expires_at: self.expires_at,
        }
    }

    /// Rebinds the promise and its pending waiters to a new execution reference.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn rebind_execution(&mut self, execution: ExecutionRef) -> Result<(), CoreError> {
        execution.validate()?;
        self.promise.execution = execution.clone();
        if let PromiseState::Pending { waiters } = &mut self.state {
            for waiter in waiters {
                waiter.execution = execution.clone();
            }
        }
        self.pending_wakes.clear();
        Ok(())
    }

    /// Adds a unique waiter while the promise remains pending and unexpired.
    pub fn add_waiter(&mut self, mut waiter: Waiter, now: DateTime<Utc>) -> Result<(), CoreError> {
        if !self.state.is_pending() {
            return Err(DurablePromise::settled_error(&self.state));
        }
        if self.expires_at.is_some_and(|deadline| deadline <= now) {
            self.expire(now);
            return Err(CoreError::PromiseExpired);
        }
        waiter.registered_at.get_or_insert(now);
        if !self.state.waiters().iter().any(|existing| {
            existing.execution == waiter.execution
                && existing.invocation_id == waiter.invocation_id
                && existing.node == waiter.node
        }) && let PromiseState::Pending { waiters } = &mut self.state
        {
            waiters.push(waiter);
        }
        Ok(())
    }

    /// Resolves a pending promise and returns the wake receipt.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError`] when the value is invalid, the promise has
    /// expired, or the existing terminal outcome conflicts with this value.
    ///
    /// # Panics
    ///
    /// This method does not panic for valid [`serde_json::Value`] inputs.
    ///
    /// # Examples
    ///
    /// ```
    /// use chrono::{DateTime, Utc};
    /// use flektor_contracts::domain::{
    ///     context::ExecutionRef,
    ///     node::PromiseRef,
    ///     state::{DurablePromise, PromiseToken},
    /// };
    /// use serde_json::json;
    ///
    /// let execution = ExecutionRef::new("execution-1", "run-1").unwrap();
    /// let promise = PromiseRef::new(execution, "completed").unwrap();
    /// let token = PromiseToken::generate();
    /// let now = DateTime::<Utc>::from_timestamp(1, 0).unwrap();
    /// let mut durable = DurablePromise::new(promise, &token, now, None).unwrap();
    ///
    /// let first = durable.resolve(json!({"ok": true}), now).unwrap();
    /// let duplicate = durable.resolve(json!({"ok": true}), now).unwrap();
    ///
    /// assert!(!first.duplicate);
    /// assert!(duplicate.duplicate);
    /// ```
    pub fn resolve(
        &mut self,
        value: Value,
        resolved_at: DateTime<Utc>,
    ) -> Result<PromiseReceipt, CoreError> {
        DurablePromise::validate_value(&value)?;
        if self
            .expires_at
            .is_some_and(|deadline| deadline <= resolved_at)
        {
            self.expire(resolved_at);
            return Err(CoreError::PromiseExpired);
        }
        let fingerprint = DurablePromise::value_fingerprint(&value);
        match &self.state {
            PromiseState::Pending { .. } => {
                // Move waiters out before publishing the terminal state. The
                // receipt can then be retried independently without allowing a
                // second transition to re-emit the same wake set.
                let waiters = self.state.take_waiters();
                self.pending_wakes.extend(waiters.iter().cloned());
                self.state = PromiseState::Resolved {
                    value,
                    resolved_at,
                    fingerprint,
                };
                Ok(PromiseReceipt {
                    promise: self.promise.clone(),
                    duplicate: false,
                    waiters,
                })
            }
            PromiseState::Resolved {
                fingerprint: existing,
                ..
            } if existing == &fingerprint => Ok(PromiseReceipt {
                // Same-value settlement is intentionally idempotent. A caller
                // retrying after a transport failure must not be treated as a
                // conflicting durable transition.
                promise: self.promise.clone(),
                duplicate: true,
                waiters: Vec::new(),
            }),
            PromiseState::Resolved { .. } => Err(CoreError::PromiseConflict),
            state => Err(DurablePromise::settled_error(state)),
        }
    }

    /// Applies an external resolution idempotently after the first terminal settlement.
    pub fn resolve_external(
        &mut self,
        value: Value,
        resolved_at: DateTime<Utc>,
    ) -> Result<PromiseReceipt, CoreError> {
        if self.state.is_pending() {
            return self.resolve(value, resolved_at);
        }
        match &self.state {
            PromiseState::Expired { .. } => Err(CoreError::PromiseExpired),
            _ => Ok(self.duplicate_receipt()),
        }
    }

    /// Rejects a pending promise and returns its wake receipt.
    pub fn reject(
        &mut self,
        error: ErrorEvent,
        rejected_at: DateTime<Utc>,
    ) -> Result<PromiseReceipt, CoreError> {
        if self
            .expires_at
            .is_some_and(|deadline| deadline <= rejected_at)
        {
            self.expire(rejected_at);
            return Err(CoreError::PromiseExpired);
        }
        if !self.state.is_pending() {
            return Err(DurablePromise::settled_error(&self.state));
        }
        let waiters = self.state.take_waiters();
        self.pending_wakes.extend(waiters.iter().cloned());
        self.state = PromiseState::Rejected { error, rejected_at };
        Ok(PromiseReceipt {
            promise: self.promise.clone(),
            duplicate: false,
            waiters,
        })
    }

    /// Rejects a promise with retry-safe idempotency for an owner-authenticated effect.
    ///
    /// Replaying the same rejection returns a duplicate receipt. A different terminal
    /// outcome remains a conflict and never overwrites the first committed settlement.
    pub fn reject_idempotent(
        &mut self,
        error: ErrorEvent,
        rejected_at: DateTime<Utc>,
    ) -> Result<PromiseReceipt, CoreError> {
        if self
            .expires_at
            .is_some_and(|deadline| deadline <= rejected_at)
        {
            self.expire(rejected_at);
            return Err(CoreError::PromiseExpired);
        }
        match &self.state {
            PromiseState::Pending { .. } => self.reject(error, rejected_at),
            PromiseState::Rejected {
                error: existing, ..
            } => {
                if existing == &error {
                    Ok(self.duplicate_receipt())
                } else {
                    Err(CoreError::PromiseConflict)
                }
            }
            state => Err(DurablePromise::settled_error(state)),
        }
    }

    /// Applies an external rejection idempotently after the first terminal settlement.
    pub fn reject_external(
        &mut self,
        error: ErrorEvent,
        rejected_at: DateTime<Utc>,
    ) -> Result<PromiseReceipt, CoreError> {
        if self.state.is_pending() {
            return self.reject(error, rejected_at);
        }
        match &self.state {
            PromiseState::Expired { .. } => Err(CoreError::PromiseExpired),
            _ => Ok(self.duplicate_receipt()),
        }
    }

    /// Expires a pending promise and returns its waiters for wake delivery.
    pub fn expire(&mut self, expired_at: DateTime<Utc>) -> Option<Vec<Waiter>> {
        if !self.state.is_pending() {
            return None;
        }
        let waiters = self.state.take_waiters();
        self.pending_wakes.extend(waiters.iter().cloned());
        self.state = PromiseState::Expired { expired_at };
        Some(waiters)
    }

    /// Cancels a pending promise and reports whether the state changed.
    pub fn cancel(&mut self, reason: impl Into<String>, cancelled_at: DateTime<Utc>) -> bool {
        if !self.state.is_pending() {
            return false;
        }
        let waiters = self.state.take_waiters();
        self.pending_wakes.extend(waiters);
        self.state = PromiseState::Cancelled {
            reason: reason.into(),
            cancelled_at,
        };
        true
    }

    /// Removes and returns wake deliveries that have not yet been acknowledged.
    pub fn take_pending_wakes(&mut self) -> Vec<Waiter> {
        MemTake(&mut self.pending_wakes)
    }

    /// Restores wake deliveries after a persistence or delivery retry.
    pub fn restore_pending_wakes(&mut self, waiters: impl IntoIterator<Item = Waiter>) {
        let mut waiters = waiters.into_iter().collect::<Vec<_>>();
        waiters.extend(MemTake(&mut self.pending_wakes));
        self.pending_wakes = waiters;
    }

    /// Returns the number of wake deliveries awaiting acknowledgement.
    pub fn pending_wake_count(&self) -> usize {
        self.pending_wakes.len()
    }

    /// Returns the terminal result, or `None` while the promise is pending.
    pub fn settle_outcome(&self) -> Option<SettleOutcome> {
        match &self.state {
            PromiseState::Pending { .. } => None,
            PromiseState::Resolved {
                value, resolved_at, ..
            } => Some(SettleOutcome::Resolved {
                value: value.clone(),
                settled_at: *resolved_at,
            }),
            PromiseState::Rejected { error, rejected_at } => Some(SettleOutcome::Rejected {
                error: error.clone(),
                settled_at: *rejected_at,
            }),
            PromiseState::Expired { expired_at } => Some(SettleOutcome::Expired {
                settled_at: *expired_at,
            }),
            PromiseState::Cancelled {
                reason,
                cancelled_at,
            } => Some(SettleOutcome::Cancelled {
                reason: reason.clone(),
                settled_at: *cancelled_at,
            }),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Read-only promise identity, state, and lifecycle timestamps.
#[allow(missing_docs)]
pub struct PromiseView {
    pub promise: PromiseRef,
    pub state: PromiseState,
    pub created_at: DateTime<Utc>,
    #[serde(default)]
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Settlement receipt carrying waiters that must be woken after commit.
#[allow(missing_docs)]
pub struct PromiseReceipt {
    pub promise: PromiseRef,
    pub duplicate: bool,
    #[serde(default)]
    pub waiters: Vec<Waiter>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Durable aggregate state for a promise combinator and its settled leaves.
#[allow(missing_docs)]
pub struct PromiseComposition {
    pub schema_version: i32,
    pub digest: String,
    pub composition: PromiseCombinator,
    #[serde(default)]
    pub settled: Vec<SettledPromise>,
    #[serde(default)]
    pub outcome: CombinatorOutcome,
    #[serde(default)]
    pub waiters: Vec<Waiter>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_wakes: Vec<Waiter>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cancelled_leaves: Vec<CombinatorLeaf>,
    pub created_at: DateTime<Utc>,
}

impl PromiseComposition {
    /// Schema version used to persist this composition format.
    pub const SCHEMA_VERSION: i32 = 1;

    /// Creates a pending composition and records its stable digest.
    pub fn new(composition: PromiseCombinator, created_at: DateTime<Utc>) -> Self {
        Self {
            schema_version: Self::SCHEMA_VERSION,
            digest: PromiseCombinator::composition_digest(&composition),
            composition,
            settled: Vec::new(),
            outcome: CombinatorOutcome::Pending,
            waiters: Vec::new(),
            pending_wakes: Vec::new(),
            cancelled_leaves: Vec::new(),
            created_at,
        }
    }

    /// Returns whether the composition is still unresolved.
    pub fn is_pending(&self) -> bool {
        matches!(self.outcome, CombinatorOutcome::Pending)
    }

    /// Returns the workflow suspension cause represented by the composition.
    pub fn suspension_cause(&self) -> SuspensionCause {
        self.composition.suspension_cause()
    }

    /// Returns how many wake deliveries remain unacknowledged.
    pub fn pending_wake_count(&self) -> usize {
        self.pending_wakes.len()
    }

    /// Adds a unique workflow activation waiter.
    pub fn add_waiter(&mut self, mut waiter: Waiter, now: DateTime<Utc>) {
        waiter.registered_at.get_or_insert(now);
        if !self.waiters.iter().any(|existing| {
            existing.execution == waiter.execution
                && existing.invocation_id == waiter.invocation_id
                && existing.node == waiter.node
        }) {
            self.waiters.push(waiter);
        }
    }

    /// Removes and returns pending wake deliveries.
    pub fn take_pending_wakes(&mut self) -> Vec<Waiter> {
        MemTake(&mut self.pending_wakes)
    }

    /// Restores wake deliveries after an interrupted delivery attempt.
    pub fn restore_pending_wakes(&mut self, waiters: impl IntoIterator<Item = Waiter>) {
        let mut waiters = waiters.into_iter().collect::<Vec<_>>();
        waiters.extend(MemTake(&mut self.pending_wakes));
        self.pending_wakes = waiters;
    }

    /// Re-evaluates the composition and returns whether it reached a terminal outcome.
    pub fn reevaluate(
        &mut self,
        settled: BTreeMap<PromiseRef, SettleOutcome>,
        now: DateTime<Utc>,
    ) -> bool {
        self.settled = settled
            .into_iter()
            .map(|(promise, outcome)| SettledPromise { promise, outcome })
            .collect();
        if !self.is_pending() {
            return false;
        }
        let settled = self
            .settled
            .iter()
            .map(|entry| (entry.promise.clone(), entry.outcome.clone()))
            .collect::<BTreeMap<_, _>>();
        let outcome = self.composition.evaluate(&settled, now);
        if matches!(outcome, CombinatorOutcome::Pending) {
            return false;
        }
        self.cancelled_leaves = self
            .composition
            .leaves()
            .into_iter()
            .filter(|leaf| match leaf {
                CombinatorLeaf::Promise(promise) => {
                    !self.settled.iter().any(|entry| entry.promise == *promise)
                }
                CombinatorLeaf::Timer { wake_at } => *wake_at > now,
            })
            .collect();
        self.pending_wakes.extend(MemTake(&mut self.waiters));
        self.outcome = outcome;
        true
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
/// Collection of durable promises associated with an execution.
pub struct Promises {
    entries: Vec<DurablePromise>,
}

impl Promises {
    /// Borrows all stored promises in insertion order.
    pub fn entries(&self) -> &[DurablePromise] {
        &self.entries
    }

    /// Mutably borrows all stored promises in insertion order.
    pub fn entries_mut(&mut self) -> &mut [DurablePromise] {
        &mut self.entries
    }

    /// Retains only the promises accepted by the predicate.
    pub fn retain(&mut self, predicate: impl FnMut(&DurablePromise) -> bool) {
        self.entries.retain(predicate);
    }

    /// Returns the number of stored promises, including terminal promises.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns whether the collection contains no promises.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns the number of promises that have not reached a terminal state.
    pub fn active_count(&self) -> usize {
        self.entries
            .iter()
            .filter(|promise| promise.state.is_pending())
            .count()
    }

    /// Returns a promise by its stable reference.
    pub fn get(&self, promise: &PromiseRef) -> Option<&DurablePromise> {
        self.entries.iter().find(|item| &item.promise == promise)
    }

    /// Returns a mutable promise by its stable reference.
    pub fn get_mut(&mut self, promise: &PromiseRef) -> Option<&mut DurablePromise> {
        self.entries
            .iter_mut()
            .find(|item| &item.promise == promise)
    }

    /// Returns a mutable promise by its token digest.
    pub fn by_token_digest_mut(&mut self, digest: &str) -> Option<&mut DurablePromise> {
        self.entries
            .iter_mut()
            .find(|item| item.token_digest == digest)
    }

    /// Creates a promise unless its reference already exists or the active limit is reached.
    pub fn create(
        &mut self,
        promise: PromiseRef,
        token: &PromiseToken,
        now: DateTime<Utc>,
        expires_in: Option<Duration>,
        max_promises: usize,
    ) -> Result<(DurablePromise, bool), CoreError> {
        promise.validate()?;
        if let Some(existing) = self.get(&promise) {
            return Ok((existing.clone(), false));
        }
        if self.active_count() >= max_promises {
            return Err(CoreError::PromiseLimitExceeded { max: max_promises });
        }
        let created = DurablePromise::new(promise, token, now, expires_in)?;
        self.entries.push(created.clone());
        Ok((created, true))
    }

    /// Expires all due promises and returns their wake receipts.
    pub fn expire_due(&mut self, now: DateTime<Utc>) -> Vec<(PromiseRef, Vec<Waiter>)> {
        self.entries
            .iter_mut()
            .filter_map(|promise| {
                let waiters = promise.expire(now)?;
                Some((promise.promise.clone(), waiters))
            })
            .collect()
    }
}

impl PromiseCombinator {
    fn validate_leaf(
        leaves: &mut usize,
        seen: &mut BTreeSet<CombinatorLeaf>,
        max_leaves: usize,
        leaf: CombinatorLeaf,
        duplicate_message: &str,
    ) -> Result<(), CoreError> {
        *leaves += 1;
        if *leaves > max_leaves {
            return Err(CoreError::CombinatorTooLarge {
                max: max_leaves,
                actual: *leaves,
            });
        }
        if !seen.insert(leaf) {
            return Err(CoreError::CombinatorInvalid {
                reason: duplicate_message.into(),
            });
        }
        Ok(())
    }

    fn evaluate_promise(
        promise: &PromiseRef,
        settled: &BTreeMap<PromiseRef, SettleOutcome>,
    ) -> EvaluatedCombinator {
        match settled.get(promise) {
            None => EvaluatedCombinator::Pending,
            Some(SettleOutcome::Resolved { value, settled_at }) => EvaluatedCombinator::Resolved {
                values: BTreeMap::from([(promise.clone(), value.clone())]),
                decided_by: vec![promise.clone()],
                decided_at: *settled_at,
            },
            Some(outcome) => EvaluatedCombinator::Rejected {
                error: PromiseCombinator::outcome_error(outcome),
                decided_at: outcome.settled_at(),
            },
        }
    }

    fn evaluate_timer(wake_at: DateTime<Utc>, now: DateTime<Utc>) -> EvaluatedCombinator {
        if now < wake_at {
            EvaluatedCombinator::Pending
        } else {
            EvaluatedCombinator::Resolved {
                values: BTreeMap::new(),
                decided_by: Vec::new(),
                decided_at: wake_at,
            }
        }
    }

    fn evaluate_all_members(
        members: &[PromiseCombinator],
        settled: &BTreeMap<PromiseRef, SettleOutcome>,
        now: DateTime<Utc>,
    ) -> EvaluatedCombinator {
        let evaluated = members
            .iter()
            .map(|member| member.evaluate_inner(settled, now))
            .collect::<Vec<_>>();
        if let Some(rejected) = PromiseCombinator::earliest_rejection(&evaluated) {
            return rejected;
        }
        if evaluated
            .iter()
            .any(|member| matches!(member, EvaluatedCombinator::Pending))
        {
            return EvaluatedCombinator::Pending;
        }
        let mut values = BTreeMap::new();
        let mut decided_by = Vec::new();
        let mut decided_at = now;
        for member in evaluated {
            if let EvaluatedCombinator::Resolved {
                values: member_values,
                decided_by: member_decided_by,
                decided_at: member_decided_at,
            } = member
            {
                values.extend(member_values);
                decided_by.extend(member_decided_by);
                decided_at = decided_at.max(member_decided_at);
            }
        }
        EvaluatedCombinator::Resolved {
            values,
            decided_by,
            decided_at,
        }
    }

    fn evaluate_any_members(
        members: &[PromiseCombinator],
        settled: &BTreeMap<PromiseRef, SettleOutcome>,
        now: DateTime<Utc>,
    ) -> EvaluatedCombinator {
        let evaluated = members
            .iter()
            .map(|member| member.evaluate_inner(settled, now))
            .collect::<Vec<_>>();
        PromiseCombinator::earliest_terminal(&evaluated).unwrap_or(EvaluatedCombinator::Pending)
    }

    fn evaluate_first_success(
        members: &[PromiseCombinator],
        settled: &BTreeMap<PromiseRef, SettleOutcome>,
        now: DateTime<Utc>,
    ) -> EvaluatedCombinator {
        let evaluated = members
            .iter()
            .map(|member| member.evaluate_inner(settled, now))
            .collect::<Vec<_>>();
        let successes = evaluated
            .iter()
            .enumerate()
            .filter_map(|(index, member)| match member {
                EvaluatedCombinator::Resolved { decided_at, .. } => Some((index, *decided_at)),
                _ => None,
            })
            .min_by_key(|(index, decided_at)| (*decided_at, *index));
        if let Some((index, _)) = successes {
            return evaluated[index].clone();
        }
        if evaluated
            .iter()
            .all(|member| matches!(member, EvaluatedCombinator::Rejected { .. }))
        {
            return PromiseCombinator::earliest_rejection(&evaluated).unwrap_or_else(|| {
                EvaluatedCombinator::Rejected {
                    error: PromiseCombinator::combinator_error(
                        ErrorCode::CombinatorInvalid,
                        "first-success has no members",
                    ),
                    decided_at: now,
                }
            });
        }
        EvaluatedCombinator::Pending
    }

    fn evaluate_quorum(
        n: usize,
        members: &[PromiseCombinator],
        settled: &BTreeMap<PromiseRef, SettleOutcome>,
        now: DateTime<Utc>,
    ) -> EvaluatedCombinator {
        let evaluated = members
            .iter()
            .map(|member| member.evaluate_inner(settled, now))
            .collect::<Vec<_>>();
        let mut successes = evaluated
            .iter()
            .enumerate()
            .filter_map(|(index, member)| match member {
                EvaluatedCombinator::Resolved { decided_at, .. } => Some((index, *decided_at)),
                _ => None,
            })
            .collect::<Vec<_>>();
        successes.sort_by_key(|(index, decided_at)| (*decided_at, *index));
        if successes.len() >= n {
            let selected = successes.into_iter().take(n).collect::<Vec<_>>();
            let mut values = BTreeMap::new();
            let mut decided_by = Vec::new();
            let mut decided_at = now;
            for (index, _) in selected {
                if let EvaluatedCombinator::Resolved {
                    values: member_values,
                    decided_by: member_decided_by,
                    decided_at: member_decided_at,
                } = evaluated[index].clone()
                {
                    values.extend(member_values);
                    decided_by.extend(member_decided_by);
                    decided_at = decided_at.max(member_decided_at);
                }
            }
            return EvaluatedCombinator::Resolved {
                values,
                decided_by,
                decided_at,
            };
        }
        let rejected = evaluated
            .iter()
            .filter(|member| matches!(member, EvaluatedCombinator::Rejected { .. }))
            .count();
        if members.len().saturating_sub(rejected) < n {
            return PromiseCombinator::earliest_rejection(&evaluated).unwrap_or_else(|| {
                EvaluatedCombinator::Rejected {
                    error: PromiseCombinator::combinator_error(
                        ErrorCode::CombinatorInvalid,
                        "quorum can no longer be satisfied",
                    ),
                    decided_at: now,
                }
            });
        }
        EvaluatedCombinator::Pending
    }

    fn combinator_values(values: BTreeMap<PromiseRef, Value>) -> Vec<CombinatorValue> {
        values
            .into_iter()
            .map(|(promise, value)| CombinatorValue { promise, value })
            .collect()
    }

    fn composite_cause(members: &[PromiseCombinator], mode: CompositionMode) -> SuspensionCause {
        SuspensionCause::Composite {
            members: members
                .iter()
                .map(PromiseCombinator::suspension_cause)
                .collect(),
            mode,
        }
    }

    fn earliest_terminal(evaluated: &[EvaluatedCombinator]) -> Option<EvaluatedCombinator> {
        evaluated
            .iter()
            .filter_map(|member| match member {
                EvaluatedCombinator::Resolved { decided_at, .. }
                | EvaluatedCombinator::Rejected { decided_at, .. } => Some((*decided_at, member)),
                EvaluatedCombinator::Pending => None,
            })
            .min_by_key(|(decided_at, _)| *decided_at)
            .map(|(_, member)| member.clone())
    }

    fn earliest_rejection(evaluated: &[EvaluatedCombinator]) -> Option<EvaluatedCombinator> {
        evaluated
            .iter()
            .filter_map(|member| match member {
                EvaluatedCombinator::Rejected { decided_at, .. } => Some((*decided_at, member)),
                _ => None,
            })
            .min_by_key(|(decided_at, _)| *decided_at)
            .map(|(_, member)| member.clone())
    }

    fn outcome_error(outcome: &SettleOutcome) -> ErrorEvent {
        match outcome {
            SettleOutcome::Rejected { error, .. } => error.clone(),
            SettleOutcome::Expired { .. } => {
                PromiseCombinator::combinator_error(ErrorCode::PromiseExpired, "promise expired")
            }
            SettleOutcome::Cancelled { reason, .. } => {
                PromiseCombinator::combinator_error(ErrorCode::Cancelled, reason)
            }
            SettleOutcome::Resolved { .. } => PromiseCombinator::combinator_error(
                ErrorCode::CombinatorInvalid,
                "a resolved promise was evaluated as a rejection",
            ),
        }
    }

    fn combinator_error(code: ErrorCode, message: &str) -> ErrorEvent {
        ErrorEvent {
            code,
            phase: ErrorPhase::NodeRun,
            message: message.into(),
            attempt: 0,
            behavior: None,
            next_attempt_at: None,
            details: Default::default(),
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: promise combinators are serializable."
    )]
    /// Computes the stable digest for a serialized promise composition.
    pub fn composition_digest(composition: &PromiseCombinator) -> String {
        let encoded =
            serde_json::to_vec(composition).expect("promise combinators are serializable");
        format!("sha256:{}", hex::encode(Sha256::digest(encoded)))
    }
}

impl DurablePromise {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: JSON values are serializable."
    )]
    /// Computes a stable fingerprint from the canonical JSON representation of a value.
    pub fn value_fingerprint(value: &Value) -> String {
        let canonical = CanonicalJson::canonicalize(value);
        let encoded = serde_json::to_vec(&canonical).expect("JSON values are serializable");
        format!("sha256:{}", hex::encode(Sha256::digest(encoded)))
    }

    /// Checks that a resolved JSON value fits the default persisted state-value limits.
    pub fn validate_value(value: &Value) -> Result<(), CoreError> {
        let limits = LimitSet::default().with_mode(LimitMode::Enforce);
        let measured = LimitSet::measure(value, &limits)?;
        if measured.bytes > limits.state_value_bytes {
            return Err(CoreError::PayloadTooLarge {
                limit: "promise.valueBytes".into(),
                measured: measured.bytes,
                max: limits.state_value_bytes,
                offloadable: false,
            });
        }
        Ok(())
    }

    fn settled_error(state: &PromiseState) -> CoreError {
        match state {
            PromiseState::Expired { .. } => CoreError::PromiseExpired,
            _ => CoreError::PromiseAlreadySettled,
        }
    }

    fn duplicate_receipt(&self) -> PromiseReceipt {
        PromiseReceipt {
            promise: self.promise.clone(),
            duplicate: true,
            waiters: Vec::new(),
        }
    }
}

#[cfg(test)]
#[path = "durable_tests.rs"]
mod tests;
