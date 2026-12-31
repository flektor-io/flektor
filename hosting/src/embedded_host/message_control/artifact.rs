//! The artifact operations of the control service.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{from_str, to_string};
use tokio::time::timeout;

use super::EmbeddedControlHost;
use crate::contracts::ports::AuthorizationPermission;
use crate::contracts::ports::{
    ArtifactManifest, ArtifactOwner, ArtifactRef, ArtifactScope, ArtifactStorePort,
    ArtifactWriteHandle, ArtifactWriteMetadata,
};
use crate::domain::context::NodeContext;
use crate::domain::error::{CoreError, ErrorPhase};
use crate::embedded_host::message_control::common::MAX_MESSAGE_DEADLINE_MS;
use crate::engine_core::internal::ControlScope;
use crate::protocol_impl::control::{ControlError, ControlErrorCode, ControlRequestContext};
use crate::protocol_impl::flektor_control_v1 as pb;

/// The most bytes that one read returns, so that a response fits in one message.
const MAX_READ_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BeginWrite {
    metadata: ArtifactWriteMetadata,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WriteSession {
    handle: ArtifactWriteHandle,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FinishWrite {
    handle: ArtifactWriteHandle,
    manifest: ArtifactManifest,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Referenced {
    reference: ArtifactRef,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ReadRange {
    reference: ArtifactRef,
    offset: u64,
    byte_count: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pinned {
    reference: ArtifactRef,
    owner: ArtifactOwner,
}

/// One request against the store, after its scope was authorized.
struct ArtifactCall {
    store: Arc<dyn ArtifactStorePort>,
    context: NodeContext,
    scope: ArtifactScope,
}

impl ArtifactCall {
    fn input<T: DeserializeOwned>(input_json: &str) -> Result<T, ControlError> {
        from_str(input_json).map_err(|_| ControlError::invalid("artifact input_json is invalid"))
    }

    fn output(value: &impl Serialize) -> Result<pb::ArtifactResponse, ControlError> {
        Ok(pb::ArtifactResponse {
            output_json: to_string(value).map_err(|_| {
                ControlError::new(
                    ControlErrorCode::Internal,
                    "artifact result could not be encoded",
                )
            })?,
            data: Vec::new(),
        })
    }

    fn failure(error: &CoreError) -> ControlError {
        ControlError::from_core(error, ErrorPhase::Dispatch)
    }

    /// A caller reaches only the artifacts of the scope that it was authorized for.
    fn require_scope(&self, scope: &ArtifactScope) -> Result<(), ControlError> {
        if *scope == self.scope {
            return Ok(());
        }
        Err(ControlError::invalid(
            "artifact scope does not match the request scope",
        ))
    }

    async fn run(
        &self,
        operation: &str,
        input: &str,
        data: Vec<u8>,
    ) -> Result<pb::ArtifactResponse, ControlError> {
        let store = self.store.as_ref();
        let context = &self.context;
        match operation {
            "beginWrite" => {
                let BeginWrite { metadata } = Self::input(input)?;
                self.require_scope(&metadata.scope)?;
                let handle = store
                    .begin_write(context, metadata)
                    .await
                    .map_err(|error| Self::failure(&error))?;
                Self::output(&handle)
            }
            "writePart" => {
                let WriteSession { handle } = Self::input(input)?;
                self.require_scope(&handle.scope)?;
                let part = store
                    .write_part(context, &handle, data)
                    .await
                    .map_err(|error| Self::failure(&error))?;
                Self::output(&part)
            }
            "finishWrite" => {
                let FinishWrite { handle, manifest } = Self::input(input)?;
                self.require_scope(&handle.scope)?;
                let reference = store
                    .finish_write(context, &handle, manifest)
                    .await
                    .map_err(|error| Self::failure(&error))?;
                Self::output(&reference)
            }
            "cancelWrite" => {
                let WriteSession { handle } = Self::input(input)?;
                self.require_scope(&handle.scope)?;
                store
                    .cancel_write(context, &handle)
                    .await
                    .map_err(|error| Self::failure(&error))?;
                Self::output(&())
            }
            "describe" => {
                let Referenced { reference } = Self::input(input)?;
                self.require_scope(&reference.scope)?;
                let described = store
                    .describe(context, &reference)
                    .await
                    .map_err(|error| Self::failure(&error))?;
                Self::output(&described)
            }
            "read" => {
                let ReadRange {
                    reference,
                    offset,
                    byte_count,
                } = Self::input(input)?;
                self.require_scope(&reference.scope)?;
                if byte_count > MAX_READ_BYTES {
                    return Err(ControlError::invalid("artifact read exceeds 8 MiB"));
                }
                let mut stream = store
                    .open_read_range(
                        context,
                        &reference,
                        offset,
                        byte_count,
                        MAX_READ_BYTES as usize,
                    )
                    .await
                    .map_err(|error| Self::failure(&error))?;
                let mut bytes = Vec::new();
                while let Some(chunk) = stream.next().await {
                    bytes.extend(chunk.map_err(|error| Self::failure(&error))?);
                }
                Ok(pb::ArtifactResponse {
                    output_json: String::new(),
                    data: bytes,
                })
            }
            "pin" | "release" => {
                let Pinned { reference, owner } = Self::input(input)?;
                self.require_scope(&reference.scope)?;
                if operation == "pin" {
                    store.pin(context, &reference, owner).await
                } else {
                    store.release(context, &reference, owner).await
                }
                .map_err(|error| Self::failure(&error))?;
                Self::output(&())
            }
            _ => Err(ControlError::invalid("artifact operation is unknown")),
        }
    }
}

impl EmbeddedControlHost {
    pub(in crate::embedded_host) async fn handle_invoke_artifact(
        &self,
        request_context: ControlRequestContext,
        request: pb::ArtifactRequest,
    ) -> Result<pb::ArtifactResponse, ControlError> {
        if request.deadline_ms > MAX_MESSAGE_DEADLINE_MS {
            return Err(ControlError::invalid("deadline_ms exceeds the limit"));
        }
        let deadline = Duration::from_millis(if request.deadline_ms == 0 {
            MAX_MESSAGE_DEADLINE_MS
        } else {
            request.deadline_ms
        });
        timeout(deadline, async {
            let scope = request
                .scope
                .ok_or_else(|| ControlError::invalid("scope is required"))?;
            let scope = ControlScope {
                organization: scope.organization,
                namespace: scope.project,
                environment: scope.environment,
            };
            scope.validate().map_err(Self::message_error)?;
            let permission = if matches!(request.operation.as_str(), "describe" | "read") {
                AuthorizationPermission::WorkflowRead
            } else {
                AuthorizationPermission::WorkflowControl
            };
            self.authorize_control_scope(&request_context, &scope, permission, "invoke_artifact")
                .await?;
            let store = {
                let runtime = self.runtime.read().await;
                runtime.host().ports().artifact_store.clone()
            }
            .ok_or_else(|| {
                ControlError::new(
                    ControlErrorCode::Unavailable,
                    "artifact storage is not configured on this Host",
                )
            })?;
            let mut context = NodeContext::new();
            context.execution.scope = Self::product_scope(&scope)?;
            let call = ArtifactCall {
                store,
                context,
                scope: ArtifactScope::new(scope.organization, scope.namespace)
                    .map_err(|error| ArtifactCall::failure(&error))?,
            };
            call.run(&request.operation, &request.input_json, request.data)
                .await
        })
        .await
        .map_err(|_| Self::deadline_error())?
    }
}
