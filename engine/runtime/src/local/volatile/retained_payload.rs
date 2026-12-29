//! Logical byte accounting for payloads retained by the volatile Host stores.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde::Serialize;

use crate::contracts::ports::TransitionProjection;
use crate::domain::error::CoreError;
use crate::domain::extension::WorkflowExtensionJournal;
use crate::domain::state::{ExecutionView, Job, NodeState, StateEntry, StateKey};
use crate::domain::utils::JsonMap;
use crate::telemetry::Metrics;

/// Tracks serialized payload bytes rather than allocator or process resident memory.
pub(super) struct RetainedPayloadBudget {
    current: AtomicUsize,
    limit: AtomicUsize,
}

impl RetainedPayloadBudget {
    pub(super) fn new(limit: Option<usize>) -> Arc<Self> {
        Arc::new(Self {
            current: AtomicUsize::new(0),
            limit: AtomicUsize::new(limit.unwrap_or(0)),
        })
    }

    pub(super) fn current(&self) -> usize {
        self.current.load(Ordering::Acquire)
    }

    pub(super) fn limit(&self) -> Option<usize> {
        match self.limit.load(Ordering::Acquire) {
            0 => None,
            limit => Some(limit),
        }
    }

    pub(super) fn set_limit(&self, limit: Option<usize>) {
        self.limit.store(limit.unwrap_or(0), Ordering::Release);
        self.record_gauges();
    }

    pub(super) fn reserve(self: &Arc<Self>, bytes: usize) -> Result<BudgetReservation, CoreError> {
        let limit = self.limit.load(Ordering::Acquire);
        let mut current = self.current.load(Ordering::Acquire);
        loop {
            let next = current.saturating_add(bytes);
            if limit != 0 && next > limit {
                return Err(CoreError::HostMemoryPressure {
                    retained_payload_bytes: current,
                    limit,
                });
            }
            match self.current.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.record_gauges();
                    return Ok(BudgetReservation {
                        budget: Arc::clone(self),
                        bytes,
                        committed: false,
                    });
                }
                Err(observed) => current = observed,
            }
        }
    }

    // Keep fetch_update until the workspace MSRV includes its replacement, try_update.
    #[allow(
        deprecated,
        reason = "fetch_update is required for the declared Rust 1.95 MSRV"
    )]
    pub(super) fn add(&self, bytes: usize) {
        let _ = self
            .current
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                Some(current.saturating_add(bytes))
            });
        self.record_gauges();
    }

    // Keep fetch_update until the workspace MSRV includes its replacement, try_update.
    #[allow(
        deprecated,
        reason = "fetch_update is required for the declared Rust 1.95 MSRV"
    )]
    pub(super) fn release(&self, bytes: usize) {
        let _ = self
            .current
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                Some(current.saturating_sub(bytes))
            });
        self.record_gauges();
    }

    pub(super) fn replace(&self, old_bytes: usize, new_bytes: usize) {
        if new_bytes >= old_bytes {
            self.add(new_bytes - old_bytes);
        } else {
            self.release(old_bytes - new_bytes);
        }
    }

    fn record_gauges(&self) {
        Metrics::host_retained_payload_bytes(self.current(), self.limit());
    }
}

pub(super) struct BudgetReservation {
    budget: Arc<RetainedPayloadBudget>,
    bytes: usize,
    committed: bool,
}

impl BudgetReservation {
    pub(super) fn commit(mut self) {
        self.committed = true;
    }
}

impl Drop for BudgetReservation {
    fn drop(&mut self) {
        if !self.committed {
            self.budget.release(self.bytes);
        }
    }
}

/// The serialized parts of a view that count against the retained-payload budget.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Payload<'a> {
    event: &'a JsonMap,
    context: &'a JsonMap,
    config: &'a JsonMap,
    variables: &'a JsonMap,
    state: &'a JsonMap,
    kv_state: &'a BTreeMap<StateKey, StateEntry>,
    extensions_state: &'a BTreeMap<String, JsonMap>,
    workflow_extension_state: &'a BTreeMap<String, WorkflowExtensionJournal>,
    nodes: &'a BTreeMap<String, NodeState>,
}

impl<'a> From<&'a ExecutionView> for Payload<'a> {
    fn from(view: &'a ExecutionView) -> Self {
        Self {
            event: &view.event,
            context: &view.context,
            config: &view.config,
            variables: &view.variables,
            state: &view.state,
            kv_state: &view.kv_state,
            extensions_state: &view.extensions_state,
            workflow_extension_state: &view.workflow_extension_state,
            nodes: &view.nodes,
        }
    }
}

pub(super) fn execution_payload_bytes(view: &ExecutionView) -> usize {
    serialized_size(&Payload::from(view))
}

/// Serialized sizes of the view fields that a commit can carry over instead of measuring again.
///
/// Claims and pending gates change the stored view's state in place, so state and the other small
/// fields are measured on every commit. Nodes, the event, the context, and the configuration
/// change only through commits.
#[derive(Clone, Copy, Debug)]
pub(super) struct RetainedViewSizes {
    event: usize,
    context: usize,
    config: usize,
    /// Sum of every node entry, without the map's braces and separators.
    node_entries: usize,
}

/// The sizes that stay valid while one delta is applied, and the nodes that it can change.
pub(super) struct CommitSizes {
    event: Option<usize>,
    context: Option<usize>,
    config: Option<usize>,
    untouched_node_entries: Option<usize>,
    touched_nodes: BTreeSet<String>,
}

impl RetainedViewSizes {
    /// The payload object without its nine field values.
    const ENVELOPE: &'static str = concat!(
        r#"{"event":,"context":,"config":,"variables":,"state":,"kvState":,"#,
        r#""extensionsState":,"workflowExtensionState":,"nodes":}"#
    );

    fn node_entry(name: &str, node: &NodeState) -> Option<usize> {
        measured_size(name)?
            .checked_add(1)?
            .checked_add(measured_size(node)?)
    }

    fn total(&self, view: &ExecutionView) -> Option<usize> {
        let separators = view.nodes.len().saturating_sub(1);
        [
            Self::ENVELOPE.len(),
            self.event,
            self.context,
            self.config,
            measured_size(&view.variables)?,
            measured_size(&view.state)?,
            measured_size(&view.kv_state)?,
            measured_size(&view.extensions_state)?,
            measured_size(&view.workflow_extension_state)?,
            "{}".len(),
            separators,
            self.node_entries,
        ]
        .into_iter()
        .try_fold(0usize, usize::checked_add)
    }
}

impl CommitSizes {
    /// Captures what `projection` leaves unchanged in `before`, given its last known sizes.
    pub(super) fn before(
        sizes: Option<RetainedViewSizes>,
        before: &ExecutionView,
        projection: &TransitionProjection,
    ) -> Self {
        let touched_nodes = projection
            .nodes
            .remove
            .iter()
            .chain(projection.nodes.set.iter().map(|(name, _)| name))
            .cloned()
            .collect::<BTreeSet<_>>();
        let kept = |size: fn(&RetainedViewSizes) -> usize, unchanged: bool| {
            sizes.as_ref().filter(|_| unchanged).map(size)
        };
        Self {
            event: kept(
                |sizes| sizes.event,
                Arc::ptr_eq(&before.event, &projection.event),
            ),
            context: kept(
                |sizes| sizes.context,
                Arc::ptr_eq(&before.context, &projection.context),
            ),
            config: kept(
                |sizes| sizes.config,
                Arc::ptr_eq(&before.config, &projection.config),
            ),
            untouched_node_entries: sizes.and_then(|sizes| {
                touched_nodes
                    .iter()
                    .filter_map(|name| before.nodes.get_key_value(name))
                    .try_fold(sizes.node_entries, |total, (name, node)| {
                        total.checked_sub(RetainedViewSizes::node_entry(name, node)?)
                    })
            }),
            touched_nodes,
        }
    }

    /// Measures the changed parts of the committed view and returns its payload bytes.
    ///
    /// Without usable sizes the whole view is measured, so the result always equals
    /// `execution_payload_bytes`.
    pub(super) fn after(self, view: &ExecutionView) -> (usize, Option<RetainedViewSizes>) {
        let measured = self.measure(view).and_then(|sizes| {
            let total = sizes.total(view)?;
            Some((total, Some(sizes)))
        });
        let (bytes, sizes) = measured.unwrap_or_else(|| (execution_payload_bytes(view), None));
        debug_assert_eq!(bytes, execution_payload_bytes(view));
        (bytes, sizes)
    }

    fn measure(self, view: &ExecutionView) -> Option<RetainedViewSizes> {
        let node_entries = match self.untouched_node_entries {
            Some(untouched) => self
                .touched_nodes
                .iter()
                .filter_map(|name| view.nodes.get_key_value(name))
                .try_fold(untouched, |total, (name, node)| {
                    total.checked_add(RetainedViewSizes::node_entry(name, node)?)
                }),
            None => view.nodes.iter().try_fold(0usize, |total, (name, node)| {
                total.checked_add(RetainedViewSizes::node_entry(name, node)?)
            }),
        }?;
        Some(RetainedViewSizes {
            event: self.event.or_else(|| measured_size(&view.event))?,
            context: self.context.or_else(|| measured_size(&view.context))?,
            config: self.config.or_else(|| measured_size(&view.config))?,
            node_entries,
        })
    }
}

pub(super) fn job_payload_bytes(job: &Job) -> usize {
    serialized_size(job)
}

/// Retained-payload bytes charged for each job of one batch, in the batch's order.
#[derive(Default)]
pub(super) struct JobPayloadBytes {
    bytes: Vec<usize>,
}

impl JobPayloadBytes {
    pub(super) fn for_jobs(jobs: &[Job]) -> Self {
        Self {
            bytes: jobs.iter().map(job_payload_bytes).collect(),
        }
    }

    pub(super) fn total(&self) -> usize {
        self.bytes
            .iter()
            .fold(0usize, |total, bytes| total.saturating_add(*bytes))
    }

    pub(super) fn get(&self, index: usize) -> Option<usize> {
        self.bytes.get(index).copied()
    }
}

fn serialized_size(value: &impl Serialize) -> usize {
    measured_size(value).unwrap_or(usize::MAX)
}

fn measured_size(value: &(impl Serialize + ?Sized)) -> Option<usize> {
    #[derive(Default)]
    struct Counter(usize);

    impl Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len());
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut counter = Counter::default();
    serde_json::to_writer(&mut counter, value)
        .ok()
        .map(|()| counter.0)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::Utc;
    use serde_json::json;

    use super::{CommitSizes, RetainedPayloadBudget, RetainedViewSizes, execution_payload_bytes};
    use crate::contracts::ports::TransitionDelta;
    use crate::domain::state::{
        ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, NodeState,
    };
    use crate::domain::utils::JsonMap;

    fn view() -> ExecutionView {
        let snapshot =
            serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot");
        serde_json::from_value(json!({
            "schema_version": 1,
            "execution": {"executionId": "sizes", "runId": "run-0"},
            "definition": {
                "api_version": "1.0.0",
                "workflow": {"id": "sizes", "event_schema": {"type": "object"}},
                "nodes": []
            },
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": snapshot,
            "state": {},
            "metadata": {
                "now": "2026-01-02T03:04:05Z",
                "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
                "featureDecisionSnapshot": snapshot
            },
            "status": "running",
            "revision": 1,
            "pending_invocations": {},
            "timeline": [],
            "nodes": {}
        }))
        .expect("view")
    }

    fn output(value: &str) -> NodeState {
        NodeState {
            output: Arc::new(JsonMap::from_iter([("value".to_owned(), json!(value))])),
            ..NodeState::default()
        }
    }

    fn committed(
        sizes: Option<RetainedViewSizes>,
        before: &ExecutionView,
        change: impl FnOnce(&mut ExecutionView),
    ) -> (ExecutionView, usize, Option<RetainedViewSizes>) {
        let mut after = before.clone();
        after.revision += 1;
        after.metadata.now = Some(Utc::now());
        change(&mut after);
        let delta = TransitionDelta::from_transition(
            before,
            &after,
            format!("transition-{}", after.revision),
            before.execution.clone(),
            None,
            None,
            None,
        )
        .expect("delta");
        let commit = CommitSizes::before(sizes, before, &delta.projection);
        let view = delta.materialize_owned(before.clone()).expect("view");
        let (bytes, sizes) = commit.after(&view);
        (view, bytes, sizes)
    }

    #[test]
    fn incremental_sizes_match_full_serialization_after_every_change() {
        // Arrange
        let mut view = view();
        let mut sizes = None;
        let changes: Vec<fn(&mut ExecutionView)> = vec![
            |view| {
                view.nodes.insert("first".into(), output("a"));
            },
            |view| {
                view.nodes
                    .insert("with \"quotes\"\n".into(), output("\u{1f600} ñ \\"));
                view.nodes.insert("ünïcode".into(), output(""));
            },
            |view| {
                view.nodes
                    .insert("first".into(), output("a much longer replacement"));
            },
            |view| {
                view.nodes.remove("ünïcode");
            },
            |view| {
                view.event = Arc::new(JsonMap::from_iter([("id".to_owned(), json!(42))]));
                view.variables
                    .insert("total".into(), json!([1, 2, {"deep": null}]));
            },
            |view| view.nodes.clear(),
            |view| {
                view.nodes.insert("again".into(), output("z"));
            },
        ];

        for change in changes {
            // Act
            let (next, bytes, next_sizes) = committed(sizes, &view, change);

            // Assert
            assert_eq!(bytes, execution_payload_bytes(&next));
            assert!(next_sizes.is_some());
            view = next;
            sizes = next_sizes;
            view.state
                .insert("claims".into(), json!({"revision": view.revision}));
        }
    }

    #[test]
    fn admission_reservations_are_atomic_and_release_on_drop() {
        let budget = RetainedPayloadBudget::new(Some(10));
        let first = budget.reserve(6).expect("first reservation");

        assert_eq!(budget.current(), 6);
        assert!(budget.reserve(5).is_err());

        drop(first);
        assert_eq!(budget.current(), 0);
        budget
            .reserve(10)
            .expect("limit-sized reservation")
            .commit();
        assert_eq!(budget.current(), 10);
    }

    #[test]
    fn unbounded_budget_still_tracks_retained_bytes() {
        let budget = RetainedPayloadBudget::new(None);
        let reservation = budget.reserve(64).expect("unbounded reservation");

        assert_eq!(budget.current(), 64);
        reservation.commit();
        budget.replace(64, 32);
        assert_eq!(budget.current(), 32);
        budget.release(32);
        assert_eq!(budget.current(), 0);
    }
}
