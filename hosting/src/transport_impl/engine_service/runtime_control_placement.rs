use crate::engine_core::internal::{
    CoreError, NodeContext, PlacementPort, ProductScope, Scope, SelectorFingerprint,
    WorkerDescriptor, WorkerHello, WorkerSelector, WorkerState, match_selector,
};
use crate::transport_impl::flektor_runtime_control_v1::{
    JsonRequest, runtime_control_service_client::RuntimeControlServiceClient,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Value as JsonValue, json};
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::Mutex;
use tonic::{
    Request,
    transport::{Channel, Endpoint},
};

const ORGANIZATION_HEADER: &str = "x-flektor-organization-id";
const PROJECT_HEADER: &str = "x-flektor-project-id";
const ENVIRONMENT_HEADER: &str = "x-flektor-environment";

#[derive(Clone)]
pub struct RuntimeControlPlacementConfig {
    pub endpoint: String,
    pub tenant: ProductScope,

    pub authorization: Option<String>,
    pub timeout: Duration,
}

impl Default for RuntimeControlPlacementConfig {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            tenant: ProductScope::default(),
            authorization: None,
            timeout: Duration::from_secs(5),
        }
    }
}

#[derive(Clone)]
pub struct RuntimeControlGrpcClient {
    client: RuntimeControlServiceClient<Channel>,
    config: RuntimeControlPlacementConfig,
}

impl RuntimeControlGrpcClient {
    pub async fn connect(config: RuntimeControlPlacementConfig) -> Result<Self, CoreError> {
        config
            .tenant
            .validate()
            .map_err(|_error| CoreError::Store {
                reason: format!(
                    "invalid runtime-control tenant: {error}",
                    error = "<redacted>"
                ),
            })?;
        let endpoint = Endpoint::from_shared(config.endpoint.clone())
            .map_err(|_error| CoreError::Store {
                reason: format!(
                    "invalid runtime-control endpoint: {error}",
                    error = "<redacted>"
                ),
            })?
            .timeout(config.timeout);
        let channel = endpoint
            .connect()
            .await
            .map_err(|_error| CoreError::Store {
                reason: format!(
                    "runtime-control connect failed: {error}",
                    error = "<redacted>"
                ),
            })?;
        Ok(Self {
            client: RuntimeControlServiceClient::new(channel),
            config,
        })
    }

    async fn list_workers(&self) -> Result<Vec<JsonValue>, CoreError> {
        let reply = self
            .client
            .clone()
            .list_workers(self.request(json!({}))?)
            .await
            .map_err(|error| transport_error("ListWorkers", error))?
            .into_inner();
        let payload = decode_reply("ListWorkers", reply)?;
        let items = payload
            .get("items")
            .and_then(JsonValue::as_array)
            .ok_or_else(|| invalid_payload("ListWorkers payload.items must be an array"))?;
        Ok(items.clone())
    }

    async fn get_worker(&self, worker_id: &str) -> Result<JsonValue, CoreError> {
        let reply = self
            .client
            .clone()
            .get_worker(self.request(json!({"worker_id": worker_id}))?)
            .await
            .map_err(|error| transport_error("GetWorker", error))?
            .into_inner();
        let payload = decode_reply("GetWorker", reply)?;
        payload
            .get("worker")
            .cloned()
            .ok_or_else(|| invalid_payload("GetWorker payload.worker is required"))
    }

    async fn register_worker(
        &self,
        descriptor: &WorkerDescriptor,
        hello: Option<&WorkerHello>,
    ) -> Result<(JsonValue, String), CoreError> {
        let mut request = json!({
            "worker_id": descriptor.worker_id,
            "generation": descriptor.generation,
            "labels": descriptor.labels,
            "capabilities": descriptor.capabilities.iter().map(ToString::to_string).collect::<Vec<_>>(),
            "protocol_range": descriptor.protocol_range,
            "protocol_min": descriptor.protocol_range.min.major,
            "protocol_max": descriptor.protocol_range.max_exclusive.major.saturating_sub(1),
            "scopes": descriptor.scopes.iter().map(ToString::to_string).collect::<Vec<_>>(),
            "capacity_class": descriptor.capacity_class,
            "ports": descriptor.ports,
        });
        if let (Some(engine_instance_id), Some(engine_epoch)) = (
            descriptor.engine_instance_id.as_deref(),
            descriptor.engine_epoch,
        ) {
            request["engine_instance_id"] = json!(engine_instance_id);
            request["engine_epoch"] = json!(engine_epoch);
        }
        if let Some(hello) = hello {
            request["build_id"] = json!(hello.build_id);
            request["queues"] = json!(hello.queues);
            request["capabilities"] = json!(hello.capabilities);
            request["ports"] = json!(hello.ports);
            request["operator_manifests"] = json!(hello.operator_manifests);
            request["workflow_manifests"] = json!(hello.workflow_manifests);
            request["available_slots"] = json!(hello.available_slots);
            request["max_slots"] = json!(hello.available_slots);
            request["draining"] = json!(hello.draining);
        }
        let reply = self
            .client
            .clone()
            .register_worker(self.request(request)?)
            .await
            .map_err(|error| transport_error("RegisterWorker", error))?
            .into_inner();
        decode_mutation("RegisterWorker", reply)
    }

    async fn heartbeat_worker(
        &self,
        worker_id: &str,
        generation: u64,
        fencing_token: &str,
        available_slots: Option<u32>,
        active_leases: Option<u32>,
        draining: Option<bool>,
    ) -> Result<JsonValue, CoreError> {
        let mut payload = json!({
            "worker_id": worker_id,
            "generation": generation,
            "fencing_token": fencing_token,
        });
        if let Some(available_slots) = available_slots {
            payload["available_slots"] = json!(available_slots);
        }
        if let Some(active_leases) = active_leases {
            payload["active_leases"] = json!(active_leases);
        }
        if let Some(draining) = draining {
            payload["draining"] = json!(draining);
        }
        let reply = self
            .client
            .clone()
            .heartbeat_worker(self.request(payload)?)
            .await
            .map_err(|error| transport_error("HeartbeatWorker", error))?
            .into_inner();
        let payload = decode_reply("HeartbeatWorker", reply)?;
        payload
            .get("worker")
            .cloned()
            .ok_or_else(|| invalid_payload("HeartbeatWorker payload.worker is required"))
    }

    async fn set_worker_state(
        &self,
        operation: &'static str,
        worker_id: &str,
        fencing_token: &str,
    ) -> Result<JsonValue, CoreError> {
        let request = self.request(json!({
            "worker_id": worker_id,
            "fencing_token": fencing_token,
        }))?;
        let reply = match operation {
            "DrainWorker" => self.client.clone().drain_worker(request).await,
            "ResumeWorker" => self.client.clone().resume_worker(request).await,
            _ => return Err(invalid_payload("unsupported worker state operation")),
        }
        .map_err(|error| transport_error(operation, error))?
        .into_inner();
        let payload = decode_reply(operation, reply)?;
        payload
            .get("worker")
            .cloned()
            .ok_or_else(|| invalid_payload("worker state payload.worker is required"))
    }

    async fn recover_worker(
        &self,
        worker_id: &str,
        generation: u64,
    ) -> Result<(JsonValue, String), CoreError> {
        let reply = self
            .client
            .clone()
            .recover_stale_worker(self.request(json!({
                "worker_id": worker_id,
                "generation": generation,
            }))?)
            .await
            .map_err(|error| transport_error("RecoverStaleWorker", error))?
            .into_inner();
        decode_mutation("RecoverStaleWorker", reply)
    }

    fn request(&self, payload: JsonValue) -> Result<Request<JsonRequest>, CoreError> {
        let mut request = Request::new(JsonRequest {
            payload: Some(json_to_struct(payload)?),
        });
        let metadata = request.metadata_mut();
        metadata.insert(
            ORGANIZATION_HEADER,
            metadata_value(&self.config.tenant.organization_id)?,
        );
        metadata.insert(
            PROJECT_HEADER,
            metadata_value(&self.config.tenant.project_id)?,
        );
        metadata.insert(
            ENVIRONMENT_HEADER,
            metadata_value(&self.config.tenant.environment)?,
        );
        if let Some(authorization) = &self.config.authorization {
            metadata.insert("authorization", metadata_value(authorization)?);
        }
        Ok(request)
    }
}

struct WorkerLease {
    generation: u64,
    fencing_token: String,
}

pub struct RemotePlacementPort {
    client: RuntimeControlGrpcClient,
    leases: Mutex<HashMap<String, WorkerLease>>,
}

impl RemotePlacementPort {
    pub async fn connect(config: RuntimeControlPlacementConfig) -> Result<Arc<Self>, CoreError> {
        Ok(Arc::new(Self {
            client: RuntimeControlGrpcClient::connect(config).await?,
            leases: Mutex::new(HashMap::new()),
        }))
    }

    async fn lease(&self, worker_id: &str) -> Result<WorkerLease, CoreError> {
        self.leases
            .lock()
            .await
            .get(worker_id)
            .map(|lease| WorkerLease {
                generation: lease.generation,
                fencing_token: lease.fencing_token.clone(),
            })
            .ok_or(CoreError::InvalidFencing)
    }

    async fn save_lease(&self, worker_id: String, generation: u64, fencing_token: String) {
        self.leases.lock().await.insert(
            worker_id,
            WorkerLease {
                generation,
                fencing_token,
            },
        );
    }
}

#[async_trait]
impl PlacementPort for RemotePlacementPort {
    async fn register(
        &self,
        _context: &NodeContext,
        descriptor: WorkerDescriptor,
    ) -> Result<(), CoreError> {
        descriptor.validate()?;
        let (wire_worker, fencing_token) = self.client.register_worker(&descriptor, None).await?;
        let worker = descriptor_from_json(&wire_worker)?;
        if worker.worker_id != descriptor.worker_id || worker.generation != descriptor.generation {
            return Err(CoreError::InvalidFencing);
        }
        self.save_lease(worker.worker_id.clone(), worker.generation, fencing_token)
            .await;
        Ok(())
    }

    async fn register_hello(
        &self,
        _context: &NodeContext,
        hello: &WorkerHello,
        scopes: &CollectionsBTreeSet<Scope>,
    ) -> Result<(), CoreError> {
        hello.validate()?;
        let mut descriptor = hello.descriptor(Utc::now())?;
        descriptor.scopes.clone_from(scopes);
        let (wire_worker, fencing_token) = self
            .client
            .register_worker(&descriptor, Some(hello))
            .await?;
        let worker = descriptor_from_json(&wire_worker)?;
        if worker.worker_id != hello.worker_id {
            return Err(CoreError::InvalidFencing);
        }
        self.save_lease(worker.worker_id, worker.generation, fencing_token)
            .await;
        Ok(())
    }

    async fn register_hello_for_engine(
        &self,
        _context: &NodeContext,
        hello: &WorkerHello,
        scopes: &CollectionsBTreeSet<Scope>,
        engine_instance_id: &str,
        engine_epoch: u64,
    ) -> Result<(), CoreError> {
        hello.validate()?;
        let mut descriptor = hello.descriptor(Utc::now())?;
        descriptor.scopes.clone_from(scopes);
        descriptor.engine_instance_id = Some(engine_instance_id.to_owned());
        descriptor.engine_epoch = Some(engine_epoch);
        descriptor.validate()?;
        let (wire_worker, fencing_token) = self
            .client
            .register_worker(&descriptor, Some(hello))
            .await?;
        let worker = descriptor_from_json(&wire_worker)?;
        if worker.worker_id != hello.worker_id
            || worker.engine_instance_id.as_deref() != Some(engine_instance_id)
            || worker.engine_epoch != Some(engine_epoch)
        {
            return Err(CoreError::InvalidFencing);
        }
        self.save_lease(worker.worker_id, worker.generation, fencing_token)
            .await;
        Ok(())
    }

    async fn observe(
        &self,
        _context: &NodeContext,
        worker_id: &str,
        _at: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let lease = self.lease(worker_id).await?;
        let worker = self
            .client
            .heartbeat_worker(
                worker_id,
                lease.generation,
                &lease.fencing_token,
                None,
                None,
                None,
            )
            .await?;
        let observed = descriptor_from_json(&worker)?;
        if observed.worker_id != worker_id || observed.generation != lease.generation {
            return Err(CoreError::InvalidFencing);
        }
        Ok(())
    }

    async fn observe_capacity(
        &self,
        _context: &NodeContext,
        worker_id: &str,
        available_slots: u32,
        active_leases: u32,
        draining: bool,
        _at: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let lease = self.lease(worker_id).await?;
        let worker = self
            .client
            .heartbeat_worker(
                worker_id,
                lease.generation,
                &lease.fencing_token,
                Some(available_slots),
                Some(active_leases),
                Some(draining),
            )
            .await?;
        let observed = descriptor_from_json(&worker)?;
        if observed.worker_id != worker_id || observed.generation != lease.generation {
            return Err(CoreError::InvalidFencing);
        }
        Ok(())
    }

    async fn set_draining(
        &self,
        _context: &NodeContext,
        worker_id: &str,
        draining: bool,
    ) -> Result<(), CoreError> {
        let lease = self.lease(worker_id).await?;
        let operation = if draining {
            "DrainWorker"
        } else {
            "ResumeWorker"
        };
        let worker = self
            .client
            .set_worker_state(operation, worker_id, &lease.fencing_token)
            .await?;
        let worker = descriptor_from_json(&worker)?;
        if worker.worker_id != worker_id || worker.generation != lease.generation {
            return Err(CoreError::InvalidFencing);
        }
        Ok(())
    }

    async fn candidates(
        &self,
        _context: &NodeContext,
        selector: &WorkerSelector,
    ) -> Result<Vec<WorkerDescriptor>, CoreError> {
        let workers = self.client.list_workers().await?;
        workers
            .into_iter()
            .map(|worker| descriptor_from_json(&worker))
            .collect::<Result<Vec<_>, _>>()
            .map(|workers| {
                workers
                    .into_iter()
                    .filter(|worker| match_selector(selector, worker).matched)
                    .collect()
            })
    }

    async fn descriptor(
        &self,
        _context: &NodeContext,
        worker_id: &str,
    ) -> Result<Option<WorkerDescriptor>, CoreError> {
        match self.client.get_worker(worker_id).await {
            Ok(worker) => Ok(Some(descriptor_from_json(&worker)?)),
            Err(CoreError::ExecutionNotFound) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn workers(&self, _context: &NodeContext) -> Result<Vec<WorkerDescriptor>, CoreError> {
        self.client
            .list_workers()
            .await?
            .into_iter()
            .map(|worker| descriptor_from_json(&worker))
            .collect()
    }

    async fn scan_stale(
        &self,
        _context: &NodeContext,
        _now: DateTime<Utc>,
        _threshold: Duration,
    ) -> Result<Vec<WorkerDescriptor>, CoreError> {
        Ok(self
            .workers(_context)
            .await?
            .into_iter()
            .filter(|worker| worker.state == WorkerState::Stale)
            .collect())
    }

    async fn recover_stale(
        &self,
        _context: &NodeContext,
        worker_id: &str,
        expected_generation: u64,
        _at: DateTime<Utc>,
    ) -> Result<WorkerDescriptor, CoreError> {
        let (wire_worker, fencing_token) = self
            .client
            .recover_worker(worker_id, expected_generation)
            .await?;
        let worker = descriptor_from_json(&wire_worker)?;
        if worker.worker_id != worker_id || worker.generation <= expected_generation {
            return Err(CoreError::InvalidFencing);
        }
        self.save_lease(worker.worker_id.clone(), worker.generation, fencing_token)
            .await;
        Ok(worker)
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

pub(crate) mod codec;
use codec::*;

#[cfg(test)]
mod tests {
    use crate::transport_impl::flektor_runtime_control_v1::JsonReply;
    use std::collections::BTreeMap;
    use std::collections::HashMap as CollectionsHashMap;
    use std::time::Duration;
    use tokio::sync::Mutex as SyncMutex;

    use crate::domain::context::{ProductScope, WorkerState};
    use crate::domain::error::CoreError;
    use crate::transport_impl::flektor_runtime_control_v1::runtime_control_service_client::RuntimeControlServiceClient;
    use crate::transport_impl::runtime_control_placement::codec::{decode_mutation, decode_reply};
    use crate::transport_impl::runtime_control_placement::{
        RemotePlacementPort, RuntimeControlGrpcClient, RuntimeControlPlacementConfig,
        default_capacity_class, descriptor_from_json, json_to_struct, metadata_value,
        struct_to_json, transport_error,
    };
    use prost_types::{ListValue, Struct, Value, value::Kind};
    use serde_json::{Value as JsonValue, json};
    use tonic::transport::Endpoint;

    #[test]
    fn struct_codec_round_trips_runtime_control_payloads() {
        // Arrange
        let input = json!({
            "worker_id": "worker-a",
            "labels": {"region": "eu"},
            "capabilities": ["GPU"],
            "enabled": true,
            "empty": null,
        });

        // Act
        let encoded = json_to_struct(input.clone()).expect("struct encoding");
        let decoded = struct_to_json(encoded).expect("struct decoding");

        // Assert
        assert_eq!(decoded, input);
    }

    #[test]
    fn worker_projection_drops_fencing_and_maps_stale_state() {
        // Arrange
        let payload = json!({
            "workerId": "worker-a",
            "generation": 4,
            "state": "stale",
            "labels": {"region": "eu"},
            "capabilities": ["GPU"],
            "protocolRange": {},
            "scopes": ["prod"],
            "capacityClass": "large",
            "engineInstanceId": "engine-1/boot-1",
            "engineEpoch": 7,
            "fencingToken": "must-not-enter-descriptor",
            "lastHeartbeatAt": "2026-08-21T12:00:00Z",
            "registeredAt": "2026-08-21T11:00:00Z",
            "updatedAt": "2026-08-21T12:00:00Z"
        });

        // Act
        let worker = descriptor_from_json(&payload).expect("worker descriptor");

        // Assert
        assert_eq!(worker.worker_id, "worker-a");
        assert_eq!(worker.generation, 4);
        assert_eq!(worker.state, WorkerState::Stale);
        assert_eq!(worker.capabilities.len(), 1);
        assert_eq!(
            worker.engine_instance_id.as_deref(),
            Some("engine-1/boot-1")
        );
        assert_eq!(worker.engine_epoch, Some(7));
    }

    #[test]
    fn backend_aborted_status_is_a_fencing_failure() {
        // Arrange
        let status = tonic::Status::aborted("WORKER_HEARTBEAT_FENCED");

        // Act
        let error = transport_error("HeartbeatWorker", status);

        // Assert
        assert_eq!(error, CoreError::InvalidFencing);
    }

    #[test]
    fn reply_decoding_preserves_success_and_classifies_protocol_failures() {
        // Arrange
        let success = JsonReply {
            payload: Some(
                json_to_struct(json!({
                    "worker": {"workerId": "worker-a"},
                    "fencingToken": "token",
                }))
                .expect("payload"),
            ),
            error_code: String::new(),
            error_message: String::new(),
        };
        let missing_payload = JsonReply {
            payload: None,
            error_code: String::new(),
            error_message: String::new(),
        };
        let fenced = JsonReply {
            payload: None,
            error_code: "WORKER_FENCED".into(),
            error_message: "stale lease".into(),
        };
        let failed = JsonReply {
            payload: None,
            error_code: "INVALID_ARGUMENT".into(),
            error_message: "bad request".into(),
        };

        // Act
        let decoded = decode_reply("RegisterWorker", success.clone());
        let mutation = decode_mutation("RegisterWorker", success);
        let missing = decode_reply("ListWorkers", missing_payload);
        let fencing = decode_reply("HeartbeatWorker", fenced);
        let error = decode_reply("RegisterWorker", failed);

        // Assert
        assert_eq!(decoded.expect("reply")["worker"]["workerId"], "worker-a");
        assert_eq!(mutation.expect("mutation").1, "token");
        assert!(matches!(missing, Err(CoreError::InvalidCommand { .. })));
        assert_eq!(fencing, Err(CoreError::InvalidFencing));
        assert!(matches!(
            &error,
            Err(CoreError::Store { reason: message })
                if message.contains("INVALID_ARGUMENT") && !message.contains("bad request")
        ));
        assert_eq!(
            error.expect_err("remote error").to_string(),
            "store error: <redacted>"
        );
    }

    #[test]
    fn mutation_decoding_rejects_missing_worker_and_fencing_token() {
        // Arrange
        let cases = [
            json!({"fencingToken": "token"}),
            json!({"worker": {}, "fencingToken": ""}),
            json!({"worker": {"workerId": "worker-a"}}),
        ];

        // Act
        let errors = cases
            .into_iter()
            .map(|payload| {
                decode_mutation(
                    "RegisterWorker",
                    JsonReply {
                        payload: Some(json_to_struct(payload).expect("payload")),
                        error_code: String::new(),
                        error_message: String::new(),
                    },
                )
            })
            .collect::<Vec<_>>();

        // Assert
        assert!(
            errors
                .into_iter()
                .all(|result| matches!(result, Err(CoreError::InvalidCommand { .. })))
        );
    }

    #[test]
    fn protobuf_value_codec_handles_empty_and_nested_values() {
        // Arrange
        let value = Value { kind: None };
        let nested = Struct {
            fields: BTreeMap::from([
                ("none".into(), value),
                (
                    "list".into(),
                    Value {
                        kind: Some(Kind::ListValue(ListValue {
                            values: vec![
                                Value {
                                    kind: Some(Kind::BoolValue(true)),
                                },
                                Value {
                                    kind: Some(Kind::StructValue(Struct {
                                        fields: BTreeMap::from([(
                                            "text".into(),
                                            Value {
                                                kind: Some(Kind::StringValue("ok".into())),
                                            },
                                        )]),
                                    })),
                                },
                            ],
                        })),
                    },
                ),
            ]),
        };

        // Act
        let decoded = struct_to_json(nested).expect("nested protobuf value");

        // Assert
        assert_eq!(decoded["none"], JsonValue::Null);
        assert_eq!(decoded["list"][0], true);
        assert_eq!(decoded["list"][1]["text"], "ok");
    }

    #[tokio::test]
    async fn request_metadata_and_config_validation_follow_transport_contract() {
        // Arrange
        let config = RuntimeControlPlacementConfig {
            endpoint: "http://127.0.0.1:1".into(),
            tenant: ProductScope::default(),
            authorization: Some("Bearer token".into()),
            timeout: Duration::from_secs(2),
        };
        let client = RuntimeControlGrpcClient {
            client: RuntimeControlServiceClient::new(
                Endpoint::from_static("http://127.0.0.1:1").connect_lazy(),
            ),
            config,
        };

        // Act
        let request = client.request(json!({"ok": true})).expect("request");
        let invalid_metadata = metadata_value("bad\nvalue");
        let invalid_tenant = RuntimeControlGrpcClient::connect(RuntimeControlPlacementConfig {
            tenant: ProductScope {
                organization_id: String::new(),
                ..ProductScope::default()
            },
            ..RuntimeControlPlacementConfig::default()
        });

        // Assert
        assert_eq!(
            request.metadata().get("x-flektor-organization-id").unwrap(),
            "local"
        );
        assert_eq!(
            request.metadata().get("authorization").unwrap(),
            "Bearer token"
        );
        assert!(matches!(
            invalid_metadata,
            Err(CoreError::InvalidCommand { .. })
        ));
        assert!(matches!(invalid_tenant.await, Err(CoreError::Store { .. })));
    }

    #[tokio::test]
    async fn placement_leases_are_fenced_until_registered() {
        // Arrange
        let placement = RemotePlacementPort {
            client: RuntimeControlGrpcClient {
                client: RuntimeControlServiceClient::new(
                    Endpoint::from_static("http://127.0.0.1:1").connect_lazy(),
                ),
                config: RuntimeControlPlacementConfig::default(),
            },
            leases: SyncMutex::new(CollectionsHashMap::new()),
        };

        // Act
        let missing = placement.lease("worker-a").await;
        placement
            .save_lease("worker-a".into(), 7, "token".into())
            .await;
        let saved = placement.lease("worker-a").await;

        // Assert
        assert!(matches!(missing, Err(CoreError::InvalidFencing)));
        assert_eq!(saved.as_ref().expect("saved lease").generation, 7);
        assert_eq!(saved.expect("saved lease").fencing_token, "token");
    }

    #[test]
    fn descriptor_projection_rejects_invalid_wire_values_and_applies_defaults() {
        // Arrange
        let missing_optional = json!({
            "workerId": "worker-a",
            "generation": 1,
            "state": "active",
            "lastHeartbeatAt": "2026-08-21T12:00:00Z"
        });
        let invalid_state = json!({
            "workerId": "worker-a",
            "generation": 1,
            "state": "unknown",
            "lastHeartbeatAt": "2026-08-21T12:00:00Z"
        });
        let invalid_timestamp = json!({
            "workerId": "worker-a",
            "generation": 1,
            "state": "active",
            "lastHeartbeatAt": "not-a-date"
        });

        // Act
        let descriptor = descriptor_from_json(&missing_optional);
        let state_error = descriptor_from_json(&invalid_state);
        let timestamp_error = descriptor_from_json(&invalid_timestamp);

        // Assert
        assert_eq!(descriptor.expect("descriptor").capacity_class, "default");
        assert!(matches!(state_error, Err(CoreError::InvalidCommand { .. })));
        assert!(matches!(
            timestamp_error,
            Err(CoreError::InvalidCommand { .. })
        ));
        assert_eq!(default_capacity_class(), "default");
    }
}
