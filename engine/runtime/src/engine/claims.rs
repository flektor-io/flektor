use crate::domain::context::{DefinitionHash, ExecutionRef, InvocationId, TransitionId};
use crate::domain::state::{JobNodeRef, NORMALIZED_SCHEMA_VERSION};

use crate::telemetry::Metrics;

use crate::application::plan::Planner;
use crate::application::plan::ScheduledNode;
use crate::contracts::platform::TaskHandle;
use crate::contracts::ports::{NodeClaimRelease, NodeClaimRenewal};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::node::HookMoment;
use crate::domain::node::NodeDefinition;
use crate::domain::state::FencingToken;
use crate::domain::state::{ExecutionView, Job, JobKind};
use crate::engine::Engine;
use crate::engine::core::hook_pending_key;
use crate::sync::{AtomicBool, Ordering};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

type ReleasedClaim = (
    ExecutionRef,
    String,
    Option<String>,
    Option<u64>,
    FencingToken,
);

pub(super) struct HookJobScope<'a> {
    pub execution: &'a ExecutionRef,
    pub generation: i64,
    pub definition_hash: &'a str,
    pub namespace: &'a str,
    pub environment: &'a str,
}

impl<'a> HookJobScope<'a> {
    /// Borrows the hook job identity of an execution view.
    pub(super) fn of(view: &'a ExecutionView) -> Self {
        Self {
            execution: &view.execution,
            generation: view.generation,
            definition_hash: &view.definition_hash,
            namespace: &view.metadata.namespace,
            environment: &view.metadata.environment,
        }
    }
}

/// Owned hook job identity, kept when the view it came from is consumed by a transition.
///
/// It copies only the identifiers a hook job needs, so a transition can move its base view into
/// the next snapshot instead of cloning the whole view to keep these fields readable.
pub(super) struct HookJobBase {
    execution: ExecutionRef,
    generation: i64,
    definition_hash: DefinitionHash,
    namespace: String,
    environment: String,
}

impl HookJobBase {
    pub(super) fn of(view: &ExecutionView) -> Self {
        Self {
            execution: view.execution.clone(),
            generation: view.generation,
            definition_hash: view.definition_hash.clone(),
            namespace: view.metadata.namespace.clone(),
            environment: view.metadata.environment.clone(),
        }
    }

    pub(super) fn scope(&self) -> HookJobScope<'_> {
        HookJobScope {
            execution: &self.execution,
            generation: self.generation,
            definition_hash: &self.definition_hash,
            namespace: &self.namespace,
            environment: &self.environment,
        }
    }
}

impl Engine {
    pub(super) fn hook_job_for(
        &self,
        scope: &HookJobScope<'_>,
        moment: HookMoment,
        node: &NodeDefinition,
    ) -> Result<(Job, String), CoreError> {
        let execution = scope.execution;
        let generation = scope.generation;
        let definition_hash = scope.definition_hash;
        let namespace = scope.namespace;
        let environment = scope.environment;
        let invocation_id = ExecutionView::invocation_id(
            &execution.execution_id,
            generation,
            &hook_pending_key(moment),
        );
        let job = Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: execution.clone(),
            namespace: namespace.to_string(),
            environment: environment.to_string(),
            enqueued_at: Some(self.clock.now()),
            transition_id: TransitionId::new(ExecutionView::transition_id(
                &execution.execution_id,
                generation,
                &invocation_id,
                &format!("hook-{moment:?}"),
            ))?,
            invocation_id: InvocationId::new(&invocation_id)?,
            generation,
            definition_hash: if definition_hash.is_empty() {
                DefinitionHash::legacy_empty()
            } else {
                DefinitionHash::new(definition_hash)?
            },
            node: JobNodeRef::try_from(node)?,
            kind: JobKind::Hook { moment },
        };
        Ok((job, invocation_id))
    }

    pub(super) async fn release_claim(
        &self,
        context: &NodeContext,
        snapshot: &ExecutionView,
        invocation_id: &str,
    ) -> Result<(), CoreError> {
        let key = (
            snapshot.execution.execution_id.to_string(),
            invocation_id.to_string(),
        );
        let claim = self
            .active_claims
            .with(&key, |claims| claims.remove(&key))
            .ok()
            .flatten();
        if let Some(claim) = claim {
            self.store
                .release_claim(
                    context,
                    NodeClaimRelease {
                        execution: snapshot.execution.clone(),
                        invocation_id: invocation_id.to_owned(),
                        owner_id: self.owner_id.clone(),
                        engine_instance_id: claim.engine_instance_id,
                        engine_epoch: claim.engine_epoch,
                        fencing_token: claim.fencing_token,
                    },
                )
                .await?;
        }
        Ok(())
    }

    pub(super) async fn release_job_claim(
        &self,
        context: &NodeContext,
        job: &Job,
    ) -> Result<(), CoreError> {
        let key = (
            job.execution.execution_id.to_string(),
            job.invocation_id.to_string(),
        );
        let claim = self
            .active_claims
            .with(&key, |claims| claims.remove(&key))
            .ok()
            .flatten();
        match claim {
            Some(claim) => {
                self.store
                    .release_claim(
                        context,
                        NodeClaimRelease {
                            execution: job.execution.clone(),
                            invocation_id: job.invocation_id.to_string(),
                            owner_id: self.owner_id.clone(),
                            engine_instance_id: claim.engine_instance_id,
                            engine_epoch: claim.engine_epoch,
                            fencing_token: claim.fencing_token,
                        },
                    )
                    .await
            }
            None => Ok(()),
        }
    }

    pub(crate) async fn release_all_claims(&self, context: &NodeContext) -> usize {
        let claims: Vec<ReleasedClaim> = match self.active_claims.drain_all() {
            Ok(claims) => claims
                .into_iter()
                .map(|((_execution_id, invocation_id), claim)| {
                    (
                        claim.execution,
                        invocation_id,
                        claim.engine_instance_id,
                        claim.engine_epoch,
                        claim.fencing_token,
                    )
                })
                .collect(),
            Err(()) => return 0,
        };

        let mut released = 0usize;
        for (execution, invocation_id, engine_instance_id, engine_epoch, token) in claims {
            if self
                .store
                .release_claim(
                    context,
                    NodeClaimRelease {
                        execution,
                        invocation_id,
                        owner_id: self.owner_id.clone(),
                        engine_instance_id,
                        engine_epoch,
                        fencing_token: token,
                    },
                )
                .await
                .is_ok()
            {
                released += 1;
            }
        }
        released
    }

    pub(super) async fn release_claim_id(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        invocation_id: &str,
    ) -> Result<(), CoreError> {
        let key = (
            execution.execution_id.to_string(),
            invocation_id.to_string(),
        );
        let claim = self
            .active_claims
            .with(&key, |claims| claims.remove(&key))
            .ok()
            .flatten();
        if let Some(claim) = claim {
            self.store
                .release_claim(
                    context,
                    NodeClaimRelease {
                        execution: execution.clone(),
                        invocation_id: invocation_id.to_owned(),
                        owner_id: self.owner_id.clone(),
                        engine_instance_id: claim.engine_instance_id,
                        engine_epoch: claim.engine_epoch,
                        fencing_token: claim.fencing_token,
                    },
                )
                .await?;
        }
        Ok(())
    }
}

impl Engine {
    pub(super) fn jobs_for(
        &self,
        execution: &ExecutionRef,
        generation: i64,
        planner: &Planner,
        scheduled: &[ScheduledNode],
        namespace: &str,
        environment: &str,
    ) -> Result<(Vec<Job>, BTreeMap<String, String>), CoreError> {
        let mut jobs = Vec::with_capacity(scheduled.len());
        let mut pending = BTreeMap::new();
        for item in scheduled {
            let name = &item.spec.id;
            let invocation_id =
                ExecutionView::invocation_id(&execution.execution_id, generation, name);
            pending.insert(name.clone(), invocation_id.clone());
            jobs.push(Job {
                schema_version: NORMALIZED_SCHEMA_VERSION,
                execution: execution.clone(),
                namespace: namespace.to_string(),
                environment: environment.to_string(),
                enqueued_at: Some(self.clock.now()),
                transition_id: TransitionId::new(ExecutionView::transition_id(
                    &execution.execution_id,
                    generation,
                    &invocation_id,
                    "run",
                ))?,
                invocation_id: InvocationId::new(&invocation_id)?,
                generation,
                definition_hash: DefinitionHash::new(planner.definition_hash())?,
                node: JobNodeRef::named(name)?,
                kind: JobKind::Run,
            });
        }
        Ok((jobs, pending))
    }

    pub(super) fn register_cancellation(
        &self,
        execution_id: &str,
        invocation_id: &str,
        token: &CancellationToken,
    ) {
        let key = execution_id.to_string();
        let _ = self.active_cancellations.with(&key, |active| {
            active
                .entry(key.clone())
                .or_default()
                .insert(invocation_id.to_string(), token.clone());
        });
    }

    pub(super) fn unregister_cancellation(&self, execution_id: &str, invocation_id: &str) {
        let key = execution_id.to_string();
        if let Ok(()) = self.active_cancellations.with(&key, |active| {
            if let Some(tokens) = active.get_mut(&key) {
                tokens.remove(invocation_id);
                if tokens.is_empty() {
                    active.remove(&key);
                }
            }
        }) {}
    }

    pub(super) fn start_heartbeat(
        &self,
        context: &NodeContext,
        job: &Job,
        stop: CancellationToken,
        ownership_lost: Arc<AtomicBool>,
    ) -> TaskHandle {
        let setup_started = self.execution_platform.monotonic_now();
        let store = self.store.clone();
        let context = context.clone();
        let clock = self.clock.clone();
        let execution_id = job.execution.execution_id.clone();
        let execution = job.execution.clone();
        let invocation_id = job.invocation_id.to_string();
        let owner_id = self.owner_id.clone();
        let engine_instance_id = self.membership.instance_id.clone();
        let engine_epoch = self.engine_epoch();
        let claim_key = (execution_id.to_string(), invocation_id.clone());
        let fencing_token = self
            .active_claims
            .with(&claim_key, |claims| {
                claims
                    .get(&claim_key)
                    .map(|claim| claim.fencing_token.clone())
            })
            .ok()
            .flatten();
        let interval = (self.claim_lease / 3).max(Duration::from_millis(10));
        let cancellation = context.cancellation.clone();
        let platform = Arc::clone(&self.execution_platform);
        let task_platform = Arc::clone(&platform);
        Metrics::heartbeat_setup_observed(setup_started.elapsed());
        platform.spawn(Box::pin(async move {
            let mut renew_immediately = true;
            loop {
                if !renew_immediately {
                    tokio::select! {
                        () = stop.cancelled() => break,
                        () = task_platform.sleep(interval) => {}
                    }
                }
                renew_immediately = false;
                if stop.is_cancelled() {
                    break;
                }
                let Some(fencing_token) = fencing_token.as_ref() else {
                    ownership_lost.store(true, Ordering::Release);
                    cancellation.cancel();
                    break;
                };
                if let Ok(Some(_)) = store
                    .renew_claim(
                        &context,
                        NodeClaimRenewal {
                            execution: execution.clone(),
                            invocation_id: invocation_id.clone(),
                            owner_id: owner_id.clone(),
                            engine_instance_id: engine_instance_id.clone(),
                            engine_epoch,
                            fencing_token: fencing_token.clone(),
                            now: clock.now(),
                            lease_duration: interval.saturating_mul(3),
                        },
                    )
                    .await
                {
                    Metrics::claim_observed(true);
                    Metrics::engine_claim("renewed");
                } else {
                    Metrics::engine_claim("lost");
                    ownership_lost.store(true, Ordering::Release);
                    cancellation.cancel();
                    break;
                }
            }
        }))
    }

    pub(super) fn cancel_active_execution(&self, execution_id: &str) {
        let key = execution_id.to_string();
        if let Ok(Some(tokens)) = self
            .active_cancellations
            .with(&key, |active| active.get(&key).cloned())
        {
            for token in tokens.values() {
                token.cancel();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{ExecutionContext, ExecutionRef};
    use crate::domain::node::Operation;
    use tokio::time::timeout as TimeTimeout;

    use crate::application::operators::BuiltinOperators;
    use crate::application::validate::ValidatedDocumentCache;
    use crate::contracts::ports::RuntimePorts;
    use crate::domain::state::{
        FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, NodeClaim,
    };
    use crate::domain::utils::Version;
    use crate::domain::workflow::{Workflow, WorkflowDocument};
    use crate::engine::Options;
    use crate::engine::claims::{
        Arc, AtomicBool, CancellationToken, Duration, Engine, FencingToken, HookJobScope,
        HookMoment, NodeContext, NodeDefinition, Ordering, Planner, ScheduledNode,
    };
    use crate::local::settle::Settle;
    use crate::local::volatile::{VolatileExecutionStore, VolatileJobQueue};
    use chrono::Utc;
    use serde_json::json;
    use tokio::sync::Barrier;

    fn engine() -> Engine {
        let queue = VolatileJobQueue::new(16);
        Engine::new(Options {
            store: VolatileExecutionStore::new(Some(queue.clone())),
            queue,
            registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
            cache: None,
            clock: None,
            id_gen: None,
            ports: RuntimePorts::default(),
            claim_lease: Duration::from_millis(20),
            owner_id: "claims-tests".into(),
            planner: Default::default(),
        })
        .expect("engine")
    }

    fn execution() -> ExecutionRef {
        ExecutionRef::new("claims-tests", "run-0").expect("execution")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn competing_claim_registrations_are_cancellable_and_releasable() {
        // Arrange
        let engine = Arc::new(engine());
        let start = Arc::new(Barrier::new(24));
        let mut tokens = Vec::with_capacity(24);
        let mut tasks = Vec::with_capacity(24);

        for index in 0..24 {
            let engine = Arc::clone(&engine);
            let start = Arc::clone(&start);
            let token = CancellationToken::new();
            tokens.push(token.clone());
            tasks.push(tokio::spawn(async move {
                start.wait().await;
                engine.register_cancellation(
                    "shared-execution",
                    &format!("invocation-{index}"),
                    &token,
                );
            }));
        }

        // Act
        for task in tasks {
            task.await.expect("claim registration");
        }
        engine.cancel_active_execution("shared-execution");
        let mut release_tasks = Vec::with_capacity(tokens.len());
        for index in 0..tokens.len() {
            let engine = Arc::clone(&engine);
            release_tasks.push(tokio::spawn(async move {
                engine.unregister_cancellation("shared-execution", &format!("invocation-{index}"));
            }));
        }
        for task in release_tasks {
            task.await.expect("claim release");
        }

        // Assert
        assert!(tokens.iter().all(CancellationToken::is_cancelled));
        assert_eq!(
            engine.active_cancellations.len().expect("claim registry"),
            0
        );
    }

    #[tokio::test]
    async fn claims_build_jobs_manage_cancellation_and_release_all() {
        // Arrange
        let engine = engine();
        let execution = execution();
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "claims-tests".into(),
                entry: vec!["node".into()],
                event_schema: Some(
                    serde_json::json!({"type": "object"})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
                ..Workflow::default()
            },
            vec![NodeDefinition {
                id: "node".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            }],
        );
        let validated = ValidatedDocumentCache::global()
            .get_or_validate(&document, engine.registry.as_operator_registry())
            .expect("validated");
        let planner = Planner::new(validated.as_ref(), Default::default(), Default::default())
            .expect("planner");
        let scheduled = vec![ScheduledNode {
            spec: Arc::new(NodeDefinition {
                id: "node".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            }),
            matched_trigger_rule_index: 0,
            matched_trigger: Default::default(),
        }];
        // Act
        let (jobs, pending) = engine
            .jobs_for(&execution, 2, &planner, &scheduled, "tenant", "prod")
            .expect("jobs");
        // Assert
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].namespace, "tenant");
        assert_eq!(jobs[0].environment, "prod");
        assert_eq!(pending["node"], jobs[0].invocation_id.as_ref());

        let (hook, hook_invocation) = engine
            .hook_job_for(
                &HookJobScope {
                    execution: &execution,
                    generation: 2,
                    definition_hash: "hash",
                    namespace: "tenant",
                    environment: "prod",
                },
                HookMoment::Init,
                &scheduled[0].spec,
            )
            .expect("hook job");
        assert_eq!(hook.invocation_id.as_ref(), hook_invocation);
        assert_eq!(hook.namespace, "tenant");

        let token = CancellationToken::new();
        engine.register_cancellation("claims-tests", "inv-0", &token);
        engine.cancel_active_execution("claims-tests");
        assert!(token.is_cancelled());
        engine.unregister_cancellation("claims-tests", "inv-0");

        let claim = NodeClaim {
            execution: execution.clone(),
            node: "node".into(),
            invocation_id: "inv-0".into(),
            generation: 0,
            owner_id: "claims-tests".into(),
            engine_instance_id: None,
            engine_epoch: None,
            fencing_token: FencingToken::INITIAL.next(),
            expires_at: Utc::now(),
        };
        let key = (
            execution.execution_id.to_string(),
            claim.invocation_id.clone(),
        );
        engine
            .active_claims
            .with(&key, |claims| {
                claims.insert(key.clone(), claim);
            })
            .expect("claim map");
        assert_eq!(engine.release_all_claims(&NodeContext::new()).await, 1);
        assert_eq!(engine.release_all_claims(&NodeContext::new()).await, 0);
        engine
            .release_job_claim(&NodeContext::new(), &jobs[0])
            .await
            .expect("missing job claim");
        engine
            .release_claim_id(&NodeContext::new(), &execution, "unknown")
            .await
            .expect("missing claim id");
        engine
            .release_claim(&NodeContext::new(), &serde_json::from_value(json!({
                "schema_version": 1,
                "execution": {"executionId": "claims-tests", "runId": "run-0"},
                "definition": {"api_version":"1.0.0", "workflow":{"id":"claims-tests"}, "nodes":[]},
                "event":{}, "context":{},
                "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
                "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
                "metadata": serde_json::to_value(ExecutionContext::default()).expect("execution metadata"),
                "state":{}, "status":"running", "revision":1,
                "pending_invocations":{}, "timeline":[], "nodes":{}
            })).expect("view"), "unknown")
            .await
            .expect("missing snapshot claim");

        let stop = CancellationToken::new();
        let ownership_lost = Arc::new(AtomicBool::new(false));
        let handle = engine.start_heartbeat(
            &NodeContext::new(),
            &jobs[0],
            stop.clone(),
            ownership_lost.clone(),
        );
        TimeTimeout(
            Duration::from_secs(5),
            Settle::until_true(|| async { ownership_lost.load(Ordering::Acquire) }),
        )
        .await
        .expect("the heartbeat reports the lost claim");
        stop.cancel();
        handle.wait().await;
        assert!(ownership_lost.load(Ordering::Acquire));
    }
}
