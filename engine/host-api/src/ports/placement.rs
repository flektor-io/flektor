use crate::domain::context::{
    NodeContext, Scope, SelectorFingerprint, WorkerDescriptor, WorkerSelector,
};
use crate::domain::error::CoreError;
use crate::ports::{StreamWorkerAdmission, WorkerHello};
use async_trait::async_trait;
use std::collections::BTreeSet;
use std::time::Duration;

#[async_trait]
pub trait PlacementPort: Send + Sync {
    async fn register(
        &self,
        context: &NodeContext,
        descriptor: WorkerDescriptor,
    ) -> Result<(), CoreError>;

    async fn register_hello(
        &self,
        context: &NodeContext,
        hello: &WorkerHello,
        scopes: &BTreeSet<Scope>,
    ) -> Result<(), CoreError> {
        let mut descriptor = hello.descriptor(chrono::Utc::now())?;
        descriptor.scopes.clone_from(scopes);
        self.register(context, descriptor).await
    }

    async fn register_hello_for_engine(
        &self,
        context: &NodeContext,
        hello: &WorkerHello,
        scopes: &BTreeSet<Scope>,
        engine_instance_id: &str,
        engine_epoch: u64,
    ) -> Result<(), CoreError> {
        let mut descriptor = hello.descriptor(chrono::Utc::now())?;
        descriptor.scopes.clone_from(scopes);
        descriptor.engine_instance_id = Some(engine_instance_id.to_owned());
        descriptor.engine_epoch = Some(engine_epoch);
        descriptor.validate()?;
        self.register(context, descriptor).await
    }

    async fn observe(
        &self,
        context: &NodeContext,
        worker_id: &str,
        at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), CoreError>;

    async fn observe_capacity(
        &self,
        context: &NodeContext,
        worker_id: &str,
        available_slots: u32,
        active_leases: u32,
        draining: bool,
        at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), CoreError> {
        let _ = available_slots;
        let _ = active_leases;
        self.observe(context, worker_id, at).await?;
        self.set_draining(context, worker_id, draining).await
    }

    async fn set_draining(
        &self,
        context: &NodeContext,
        worker_id: &str,
        draining: bool,
    ) -> Result<(), CoreError>;

    async fn candidates(
        &self,
        context: &NodeContext,
        selector: &WorkerSelector,
    ) -> Result<Vec<WorkerDescriptor>, CoreError>;

    async fn descriptor(
        &self,
        context: &NodeContext,
        worker_id: &str,
    ) -> Result<Option<WorkerDescriptor>, CoreError>;

    async fn admit_stream_worker(
        &self,
        context: &NodeContext,
        hello: &WorkerHello,
        selector: &WorkerSelector,
        queue: &str,
    ) -> Result<Option<StreamWorkerAdmission>, CoreError> {
        let Some(worker) = self.descriptor(context, &hello.worker_id).await? else {
            return Ok(None);
        };
        hello.admit_against(selector, &worker, queue)
    }

    async fn workers(&self, context: &NodeContext) -> Result<Vec<WorkerDescriptor>, CoreError>;

    async fn scan_stale(
        &self,
        context: &NodeContext,
        now: chrono::DateTime<chrono::Utc>,
        threshold: Duration,
    ) -> Result<Vec<WorkerDescriptor>, CoreError>;

    async fn recover_stale(
        &self,
        context: &NodeContext,
        worker_id: &str,
        expected_generation: u64,
        at: chrono::DateTime<chrono::Utc>,
    ) -> Result<WorkerDescriptor, CoreError>;

    async fn notify_on_compatible(
        &self,
        context: &NodeContext,
        fingerprint: &SelectorFingerprint,
        selector: &WorkerSelector,
    ) -> Result<(), CoreError>;
}

#[cfg(test)]
mod tests {
    use crate::domain::context::WorkerState;
    use crate::ports::STREAM_ACTIVATION_CAPABILITY;
    use crate::ports::placement::{
        CoreError, Duration, NodeContext, PlacementPort, SelectorFingerprint, WorkerDescriptor,
        WorkerHello, WorkerSelector,
    };
    use async_trait::async_trait;

    struct TestPlacement {
        worker: WorkerDescriptor,
    }

    #[async_trait]
    impl PlacementPort for TestPlacement {
        async fn register(
            &self,
            _context: &NodeContext,
            _descriptor: WorkerDescriptor,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        async fn observe(
            &self,
            _context: &NodeContext,
            _worker_id: &str,
            _at: chrono::DateTime<chrono::Utc>,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        async fn set_draining(
            &self,
            _context: &NodeContext,
            _worker_id: &str,
            _draining: bool,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        async fn candidates(
            &self,
            _context: &NodeContext,
            _selector: &WorkerSelector,
        ) -> Result<Vec<WorkerDescriptor>, CoreError> {
            Ok(vec![self.worker.clone()])
        }

        async fn descriptor(
            &self,
            _context: &NodeContext,
            _worker_id: &str,
        ) -> Result<Option<WorkerDescriptor>, CoreError> {
            Ok(Some(self.worker.clone()))
        }

        async fn workers(
            &self,
            _context: &NodeContext,
        ) -> Result<Vec<WorkerDescriptor>, CoreError> {
            Ok(vec![self.worker.clone()])
        }

        async fn scan_stale(
            &self,
            _context: &NodeContext,
            _now: chrono::DateTime<chrono::Utc>,
            _threshold: Duration,
        ) -> Result<Vec<WorkerDescriptor>, CoreError> {
            Ok(Vec::new())
        }

        async fn recover_stale(
            &self,
            _context: &NodeContext,
            _worker_id: &str,
            _expected_generation: u64,
            _at: chrono::DateTime<chrono::Utc>,
        ) -> Result<WorkerDescriptor, CoreError> {
            Ok(self.worker.clone())
        }

        async fn notify_on_compatible(
            &self,
            _context: &NodeContext,
            _fingerprint: &SelectorFingerprint,
            _selector: &WorkerSelector,
        ) -> Result<(), CoreError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn default_stream_admission_delegates_to_descriptor_and_selector() {
        let worker = WorkerDescriptor {
            worker_id: "worker".into(),
            generation: 1,
            last_observed_at: chrono::Utc::now(),
            state: WorkerState::Active,
            ..serde_json::from_value(serde_json::json!({
                "workerId": "worker",
                "generation": 1,
                "lastObservedAt": chrono::Utc::now()
            }))
            .expect("worker defaults")
        };
        let placement = TestPlacement { worker };
        let context = NodeContext::new();
        let hello = WorkerHello {
            worker_id: "worker".into(),
            build_id: "build".into(),
            deployment: None,
            worker_instance_id: String::new(),
            session_id: String::new(),
            contract_digest: String::new(),
            capabilities: [STREAM_ACTIVATION_CAPABILITY.into()].into_iter().collect(),
            available_slots: 1,
            queues: Default::default(),
            protocol_min: 1,
            protocol_max: 1,
            operator_manifests: vec![],
            workflow_manifests: vec![],
            ports: Default::default(),
            draining: false,
            reconnect_manifest: vec![],
        };
        let selector = WorkerSelector::default();

        let admission = placement
            .admit_stream_worker(&context, &hello, &selector, "")
            .await
            .expect("admission");
        placement
            .register(&context, placement.worker.clone())
            .await
            .expect("register");
        placement
            .observe(&context, "worker", chrono::Utc::now())
            .await
            .expect("observe");
        placement
            .set_draining(&context, "worker", false)
            .await
            .expect("draining");
        let candidates = placement
            .candidates(&context, &selector)
            .await
            .expect("candidates");
        let descriptor = placement
            .descriptor(&context, "worker")
            .await
            .expect("descriptor");
        let workers = placement.workers(&context).await.expect("workers");
        let stale = placement
            .scan_stale(&context, chrono::Utc::now(), Duration::from_secs(1))
            .await
            .expect("stale");
        let recovered = placement
            .recover_stale(&context, "worker", 1, chrono::Utc::now())
            .await
            .expect("recovered");
        placement
            .notify_on_compatible(&context, &selector.fingerprint(), &selector)
            .await
            .expect("notification");

        assert!(admission.is_some());
        assert_eq!(candidates.len(), 1);
        assert!(descriptor.is_some());
        assert_eq!(workers.len(), 1);
        assert!(stale.is_empty());
        assert_eq!(recovered.worker_id, "worker");
    }
}
