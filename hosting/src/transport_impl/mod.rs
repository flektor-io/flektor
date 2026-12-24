//! Authenticated transport adapters and worker streams for the Flektor engine.
//!
//! This crate is an internal part of `flektor-sdk`; the stable source contracts are the
//! versioned protobufs under `contracts/1.0.0/proto/`. `engine_service` owns the engine RPC
//! boundary and listener authentication, while its worker broker coordinates bounded activation
//! streams. `port_bridge` translates remote host ports and control-plane adapters translate at
//! the transport edge before delegating workflow rules to the engine facade.
//!
//! # Invariants
//!
//! Preserve protobuf field numbers, contract digests, typed error classifications, size limits,
//! trace and verified identity propagation, stream ordering and credit, explicit cancellation,
//! and bounded host startup. A non-loopback listener must be configured with an authenticator.

#![deny(clippy::disallowed_methods)]

#[cfg(feature = "host-support")]
pub mod audit_read;
pub mod capability_client;
pub mod capability_service;
pub mod connect_json;
pub(crate) mod contract_bundle;
pub mod engine_service;
pub(crate) mod identity;
pub mod node_test;
#[doc(hidden)]
pub mod panic_containment;
pub mod probes;
pub mod remote_operator;
#[doc(hidden)]
pub mod transport_io;

pub use engine_service::{
    AcceptedTokens, AcceptedTokensError, AcceptedTokensStatus, DirectWorkerAdmission,
    ENGINE_DESCRIPTOR_SET, ENGINE_PROTO_SOURCE, EXECUTION_OPERATIONS, EXECUTION_PROTOCOL,
    EngineAuthenticator, EngineCapabilities, EngineDispatcher, EngineDuplexCommands,
    EngineDuplexEvents, EngineDuplexStreamRequest, EngineGrpcService, EngineHealth,
    EngineServerOptions, EngineStream, EngineStreamChunk, EngineStreamCommand, EngineStreamEvent,
    EngineStreamRequest, EngineTraceContext, EngineWireRequest, EngineWireResult, ExecutionClient,
    ExecutionClientError, GraphNodeActivationBroker, HOST_ADMIN_AUDIENCE, HostAdminGrpcService,
    INVOCATION_OPERATIONS, IdentityAuthenticator, MAX_ACCEPTED_TOKEN_OVERLAP,
    MAX_HOST_ADMIN_COMMANDS_PER_SECOND, MAX_HOST_ADMIN_CREDENTIAL_LIFETIME,
    MAX_HOST_ADMIN_REQUEST_BYTES, PlacementWorkerAdmission, RemoteExecutionDispatcher,
    RequestMetadata, STATE_HYDRATION_OPERATIONS, ServeError, ServerTransportLimits,
    UnverifiedIdentity, WorkerActivationAdmission, WorkerActivationBinding, WorkerActivationBroker,
    WorkerActivationCommand, WorkerActivationCommands, WorkerActivationEvent,
    WorkerActivationEvents, WorkerActivationStream, WorkerActivationStreamRequest,
    WorkerStreamError, WorkerStreamErrorKind, control, engine, execution_client, flektor_admin_v1,
    flektor_control_v1, flektor_engine_v1, flektor_execution_v1, flektor_port_bridge_v1,
    flektor_runtime_control_v1, flektor_workflow_api_v1, port_bridge, runtime,
    runtime_control_placement, serve, serve_host_admin, serve_with_authenticator,
    serve_with_options, types, validate_listener,
};

pub use engine_service::port_bridge::{
    ConnectPortBridgeClient, PortBridgeStreamControl, PortBridgeStreamPolicy,
};

#[cfg(feature = "code")]
pub use engine_service::flektor_code_v1;

pub use capability_client::RemoteCapabilityInvoker;
pub use capability_service::{CapabilityGrpcService, flektor_capability_v1};
pub use contract_bundle::{
    CLIENT_CAPABILITIES, CONTRACT_DIGEST, CONTRACT_VERSION, FEATURE_DECISION_CAPABILITY,
    FEATURE_DECISION_CATALOG, FEATURE_DECISION_CATALOG_DIGEST,
};
pub use control::{
    CONTROL_PROTOCOL, ControlDiscovery, ControlGrpcService, ControlHost, control_router,
};
pub use engine_service::workflow_api::{
    WORKFLOW_API_VERSION, WorkflowApiGrpcService, WorkflowApiHost,
};
pub use identity::FileIdentitySigner;
pub use node_test::{DraftRevision, DraftRevisionError, DraftRevisionSource};
pub use probes::{HostProbes, ProbeStatus};
pub use remote_operator::RemoteOperatorClient;
