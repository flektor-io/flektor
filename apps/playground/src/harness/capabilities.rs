use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use flektor_contracts::domain::utils::JsonMap;
use flektor_plugin_sdk::{
    ArtifactReadStream, CapabilityInvoker, ConnectorServices, OperatorError,
    PAYLOAD_HARD_MAX_BYTES, PayloadRef, ResourceResolver, SecretHandleResolver,
    StreamingArtifactStore, TelemetrySink, UploadSession, sha256_hex,
};
use futures::stream;
use serde_json::{Map, Value};

type TelemetryRecord = (String, Map<String, Value>);

#[derive(Clone, Default)]
pub struct MockCapabilityInvoker {
    responses: Arc<Mutex<BTreeMap<String, Value>>>,
    failures: Arc<Mutex<BTreeMap<String, Vec<OperatorError>>>>,
    calls: Arc<Mutex<Vec<(String, Value)>>>,
}

impl MockCapabilityInvoker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn respond(&self, capability: impl Into<String>, response: Value) {
        self.responses
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(capability.into(), response);
    }

    pub fn fail_once(&self, capability: impl Into<String>, error: OperatorError) {
        self.failures
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(capability.into())
            .or_default()
            .push(error);
    }

    pub fn calls(&self) -> Vec<(String, Value)> {
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

#[async_trait]
impl CapabilityInvoker for MockCapabilityInvoker {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((capability.to_string(), input));
        if let Some(failures) = self
            .failures
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(capability)
            && !failures.is_empty()
        {
            return Err(failures.remove(0));
        }
        self.responses
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(capability)
            .cloned()
            .ok_or_else(|| OperatorError::new("CAPABILITY_UNAVAILABLE", capability))
    }
}

#[derive(Clone, Default)]
pub struct InMemoryResources {
    values: Arc<Mutex<BTreeMap<String, Value>>>,
}

impl InMemoryResources {
    pub fn insert(&self, name: impl Into<String>, value: Value) {
        self.values
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name.into(), value);
    }
}

impl ResourceResolver for InMemoryResources {
    fn resolve(&self, resource: &str) -> Result<Value, OperatorError> {
        self.values
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(resource)
            .cloned()
            .ok_or_else(|| OperatorError::new("resource_not_found", resource))
    }
}

#[derive(Clone, Default)]
pub struct InMemorySecrets {
    values: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
}

impl InMemorySecrets {}

impl SecretHandleResolver for InMemorySecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        self.values
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(handle)
            .cloned()
            .ok_or_else(|| OperatorError::new("secret_not_found", handle))
    }
}

#[derive(Clone, Default)]
pub struct InMemoryTelemetry {
    pub records: Arc<Mutex<Vec<TelemetryRecord>>>,
}

impl TelemetrySink for InMemoryTelemetry {
    fn emit(&self, name: &str, fields: &JsonMap) {
        self.records
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((name.to_string(), fields.clone()));
    }
}

#[derive(Clone, Default)]
pub struct InMemoryArtifacts {
    values: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    sessions: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
}

#[async_trait]
impl StreamingArtifactStore for InMemoryArtifacts {
    async fn begin_upload(
        &self,
        media_type: Option<String>,
        size_hint: Option<u64>,
    ) -> Result<UploadSession, OperatorError> {
        let id = format!(
            "session-{}",
            self.sessions
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len()
        );
        self.sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id.clone(), Vec::new());
        Ok(UploadSession {
            id,
            media_type,
            size_hint,
            offset_bytes: 0,
            resume_token: None,
        })
    }

    async fn write_part(&self, session: &UploadSession, chunk: &[u8]) -> Result<(), OperatorError> {
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        let value = sessions.get_mut(&session.id).ok_or_else(|| {
            OperatorError::new("FLEKTOR.PAYLOAD.ABORTED", "upload session not found")
        })?;
        value.extend_from_slice(chunk);
        if value.len() as u64 > PAYLOAD_HARD_MAX_BYTES {
            return Err(OperatorError::new(
                "FLEKTOR.PAYLOAD.TOO_LARGE",
                "upload exceeds the hard payload limit",
            ));
        }
        Ok(())
    }

    async fn finish_upload(
        &self,
        session: &UploadSession,
        expected_digest: Option<&str>,
    ) -> Result<PayloadRef, OperatorError> {
        let bytes = self
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&session.id)
            .ok_or_else(|| {
                OperatorError::new("FLEKTOR.PAYLOAD.ABORTED", "upload session not found")
            })?;
        let digest = format!("sha256:{}", sha256_hex(&bytes));
        if expected_digest.is_some_and(|expected| expected != digest) {
            return Err(OperatorError::new(
                "FLEKTOR.PAYLOAD.INTEGRITY",
                "upload digest does not match the expected digest",
            ));
        }
        let size_bytes = bytes.len() as u64;
        self.values
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(session.id.clone(), bytes);
        Ok(PayloadRef::Artifact {
            reference: session.id.clone(),
            digest,
            size_bytes,
            media_type: session.media_type.clone(),
        })
    }

    async fn abort_upload(&self, session: &UploadSession) -> Result<(), OperatorError> {
        self.sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&session.id);
        Ok(())
    }

    async fn open_read(&self, reference: &str) -> Result<ArtifactReadStream, OperatorError> {
        let bytes = self
            .values
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(reference)
            .cloned()
            .ok_or_else(|| OperatorError::new("FLEKTOR.PAYLOAD.NOT_FOUND", reference))?;
        Ok(Box::pin(stream::once(async move { Ok(bytes) })))
    }
}

pub fn services(
    capabilities: Arc<dyn CapabilityInvoker>,
    resources: Arc<dyn ResourceResolver>,
    secrets: Arc<dyn SecretHandleResolver>,
) -> ConnectorServices {
    ConnectorServices {
        capabilities,
        resources,
        secrets,
        telemetry: Arc::new(InMemoryTelemetry::default()),
        artifacts: Arc::new(InMemoryArtifacts::default()),
        ..ConnectorServices::default()
    }
}
