use crate::domain::context::ExecutorSlot;
use async_trait::async_trait;
use flektor_plugin_sdk::{
    CapabilityDescriptor, CapabilityInvocationRequest, CapabilityInvoker, CapabilityRequirement,
    OperatorError,
};
use serde_json::Value;
use std::future::Future;
use std::sync::Arc;

pub(crate) struct SlotReleasingCapabilities {
    inner: Arc<dyn CapabilityInvoker>,
    slot: Arc<dyn ExecutorSlot>,
}

impl SlotReleasingCapabilities {
    pub(crate) fn new(inner: Arc<dyn CapabilityInvoker>, slot: Arc<dyn ExecutorSlot>) -> Self {
        Self { inner, slot }
    }

    fn awaits_external(&self, capability: &str) -> bool {
        self.inner
            .capability_descriptor(capability)
            .is_some_and(|descriptor| descriptor.name == capability && descriptor.awaits_external)
    }

    async fn release_around<F>(&self, capability: &str, call: F) -> Result<Value, OperatorError>
    where
        F: Future<Output = Result<Value, OperatorError>>,
    {
        if !self.awaits_external(capability) {
            return call.await;
        }
        self.slot.suspend();
        let result = call.await;
        self.slot.resume().await;
        result
    }
}

#[async_trait]
impl CapabilityInvoker for SlotReleasingCapabilities {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        self.release_around(capability, self.inner.invoke(capability, input))
            .await
    }

    fn has_capability(&self, capability: &str) -> bool {
        self.inner.has_capability(capability)
    }

    fn capability_descriptor(&self, capability: &str) -> Option<&CapabilityDescriptor> {
        self.inner.capability_descriptor(capability)
    }

    fn max_in_flight(&self, capability: &str) -> Option<usize> {
        self.inner.max_in_flight(capability)
    }

    async fn invoke_with_context(
        &self,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        let capability = request.capability.clone();
        self.release_around(&capability, self.inner.invoke_with_context(request))
            .await
    }

    async fn invoke_required(
        &self,
        requirement: &CapabilityRequirement,
        input: Value,
    ) -> Result<Value, OperatorError> {
        self.release_around(
            &requirement.name,
            self.inner.invoke_required(requirement, input),
        )
        .await
    }

    async fn invoke_required_with_context(
        &self,
        requirement: &CapabilityRequirement,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        self.release_around(
            &requirement.name,
            self.inner
                .invoke_required_with_context(requirement, request),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use crate::adapters::plugin::slot_release::SlotReleasingCapabilities;
    use crate::domain::context::ExecutorSlot;
    use async_trait::async_trait;
    use flektor_plugin_sdk::{
        CAPABILITY_PROVIDER_CONTRACT_VERSION, CapabilityDescriptor, CapabilityInvoker,
        CapabilityRequirement, CapabilitySecretMode, OperatorError,
    };
    use serde_json::{Value, json};
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    #[derive(Default)]
    struct RecordingSlot {
        suspended: AtomicBool,
        suspends: AtomicUsize,
        resumes: AtomicUsize,
    }

    impl ExecutorSlot for RecordingSlot {
        fn suspend(&self) {
            self.suspends.fetch_add(1, Ordering::SeqCst);
            self.suspended.store(true, Ordering::SeqCst);
        }

        fn resume(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(async move {
                self.resumes.fetch_add(1, Ordering::SeqCst);
                self.suspended.store(false, Ordering::SeqCst);
            })
        }

        fn ensure_held(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(async {})
        }
    }

    struct ProbeInvoker {
        descriptor: Option<CapabilityDescriptor>,
        slot: Arc<RecordingSlot>,
        fail: bool,
        answers_any_name: bool,
    }

    #[async_trait]
    impl CapabilityInvoker for ProbeInvoker {
        async fn invoke(&self, _capability: &str, _input: Value) -> Result<Value, OperatorError> {
            if self.fail {
                return Err(OperatorError::new("PROBE.FAILED", "probe failure"));
            }
            Ok(json!({"suspendedDuringCall": self.slot.suspended.load(Ordering::SeqCst)}))
        }

        fn capability_descriptor(&self, capability: &str) -> Option<&CapabilityDescriptor> {
            self.descriptor
                .as_ref()
                .filter(|descriptor| self.answers_any_name || descriptor.name == capability)
        }

        fn max_in_flight(&self, _capability: &str) -> Option<usize> {
            Some(7)
        }

        async fn invoke_required(
            &self,
            requirement: &CapabilityRequirement,
            input: Value,
        ) -> Result<Value, OperatorError> {
            self.invoke(&requirement.name, input).await
        }
    }

    fn descriptor(awaits_external: bool) -> CapabilityDescriptor {
        CapabilityDescriptor {
            name: "probe.call.v1".into(),
            operation: "invoke".into(),
            descriptor_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
            label: "probe".into(),
            description: "probe descriptor".into(),
            owner: "test".into(),
            package_id: "test-provider".into(),
            request_schema: "request.json".into(),
            response_schema: "response.json".into(),
            request_schema_digest:
                "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
            response_schema_digest:
                "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
            secrets: CapabilitySecretMode::None,
            egress: false,
            awaits_external,
            retryable: false,
            cancellable: true,
            max_payload_bytes: 1024,
            digest: "sha256:0000000000000000000000000000000000000000000000000000000000000000"
                .into(),
            permissions: Default::default(),
            idempotency: "none".into(),
            redaction: "none".into(),
            persistence: "none".into(),
        }
    }

    fn decorated(
        descriptor: Option<CapabilityDescriptor>,
        fail: bool,
    ) -> (SlotReleasingCapabilities, Arc<RecordingSlot>) {
        decorated_with(descriptor, fail, false)
    }

    fn decorated_with(
        descriptor: Option<CapabilityDescriptor>,
        fail: bool,
        answers_any_name: bool,
    ) -> (SlotReleasingCapabilities, Arc<RecordingSlot>) {
        let slot = Arc::new(RecordingSlot::default());
        let inner = Arc::new(ProbeInvoker {
            descriptor,
            slot: Arc::clone(&slot),
            fail,
            answers_any_name,
        });
        let invoker = SlotReleasingCapabilities::new(inner, Arc::clone(&slot) as _);
        (invoker, slot)
    }

    #[tokio::test]
    async fn awaiting_capability_releases_the_slot_during_the_call() {
        // Arrange
        let (invoker, slot) = decorated(Some(descriptor(true)), false);

        // Act
        let output = invoker
            .invoke("probe.call.v1", json!({}))
            .await
            .expect("invoke");

        // Assert
        assert_eq!(output, json!({"suspendedDuringCall": true}));
        assert_eq!(slot.suspends.load(Ordering::SeqCst), 1);
        assert_eq!(slot.resumes.load(Ordering::SeqCst), 1);
        assert!(!slot.suspended.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn every_catalog_external_capability_releases_the_slot_during_the_call() {
        let catalog: Value = serde_json::from_str(include_str!(
            "../../../resources/capability-descriptors.json"
        ))
        .expect("capability catalog");
        let descriptors = catalog["capabilities"].as_array().expect("capability list");
        let mut external_count = 0usize;

        for value in descriptors {
            let descriptor: CapabilityDescriptor =
                serde_json::from_value(value.clone()).expect("capability descriptor");
            if !descriptor.awaits_external {
                continue;
            }
            external_count += 1;
            let capability = descriptor.name.clone();
            let (invoker, slot) = decorated(Some(descriptor), false);

            let output = invoker
                .invoke(&capability, json!({}))
                .await
                .expect("external capability invoke");

            assert_eq!(output, json!({"suspendedDuringCall": true}), "{capability}");
            assert_eq!(slot.suspends.load(Ordering::SeqCst), 1, "{capability}");
            assert_eq!(slot.resumes.load(Ordering::SeqCst), 1, "{capability}");
        }

        assert_eq!(external_count, 14);
    }

    #[tokio::test]
    async fn compute_capability_keeps_the_slot() {
        // Arrange
        let (invoker, slot) = decorated(Some(descriptor(false)), false);

        // Act
        let output = invoker
            .invoke("probe.call.v1", json!({}))
            .await
            .expect("invoke");

        // Assert
        assert_eq!(output, json!({"suspendedDuringCall": false}));
        assert_eq!(slot.suspends.load(Ordering::SeqCst), 0);
        assert_eq!(slot.resumes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn capability_without_descriptor_keeps_the_slot() {
        // Arrange
        let (invoker, slot) = decorated(None, false);

        // Act
        invoker
            .invoke("probe.call.v1", json!({}))
            .await
            .expect("invoke");

        // Assert
        assert_eq!(slot.suspends.load(Ordering::SeqCst), 0);
        assert_eq!(slot.resumes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn descriptor_for_another_capability_keeps_the_slot() {
        // Arrange
        let (invoker, slot) = decorated_with(Some(descriptor(true)), false, true);

        // Act
        let output = invoker.invoke("other.v1", json!({})).await.expect("invoke");

        // Assert
        assert_eq!(output, json!({"suspendedDuringCall": false}));
        assert_eq!(slot.suspends.load(Ordering::SeqCst), 0);
        assert_eq!(slot.resumes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn failed_call_still_resumes_the_slot() {
        // Arrange
        let (invoker, slot) = decorated(Some(descriptor(true)), true);

        // Act
        let error = invoker
            .invoke("probe.call.v1", json!({}))
            .await
            .expect_err("failure");

        // Assert
        assert_eq!(error.code, "PROBE.FAILED");
        assert_eq!(slot.suspends.load(Ordering::SeqCst), 1);
        assert_eq!(slot.resumes.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn required_invocation_releases_by_requirement_name() {
        // Arrange
        let (invoker, slot) = decorated(Some(descriptor(true)), false);
        let declared = descriptor(true);
        let requirement = CapabilityRequirement {
            name: declared.name,
            request_schema_digest: declared.request_schema_digest,
            response_schema_digest: declared.response_schema_digest,
        };

        // Act
        let result = invoker.invoke_required(&requirement, json!({})).await;

        // Assert
        assert_eq!(
            result.expect("required"),
            json!({"suspendedDuringCall": true})
        );
        assert_eq!(slot.suspends.load(Ordering::SeqCst), 1);
        assert_eq!(slot.resumes.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn metadata_queries_delegate_to_the_inner_invoker() {
        // Arrange
        let (invoker, _slot) = decorated(Some(descriptor(true)), false);

        // Act
        let in_flight = invoker.max_in_flight("probe.call.v1");

        // Assert
        assert_eq!(in_flight, Some(7));
        assert!(invoker.has_capability("probe.call.v1"));
        assert!(!invoker.has_capability("other.v1"));
    }
}
