//! Runtime primitives for durable Code workflows.
//!
//! The SDK exposes these types under `flektor_sdk::code::runtime`; Host registration types live
//! under `flektor_sdk::code::host`.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::sync::Arc;

use crate::code::code_contracts::{
    CODE_VERSION_CHANGE_ID_MAX_BYTES, CodeBoundaryOutcome, CodeCommand, CodeCommandBatch,
    CodeInvocationIdentity, CodePayload, CodeProgress, CodeVersionDecision,
};
use crate::code::shared_core::internal::{NotificationHandle, Progress, VmError};
use crate::code::shared_core::{CoreVm, InvocationPhase, TakeOutput, VmOptions};
use crate::domain::workflow::WorkflowRef;
use flektor_contracts::domain::context::ExecutionRef;
use flektor_contracts::domain::runtime::{PinnedProtocol, ProtocolVersion};
use flektor_contracts::domain::utils::JsonMap;
use flektor_contracts::ports::LogLevel;
pub use flektor_core::engine_api::service::ValueOrFailure;
use flektor_core::engine_api::service::{
    CommandMessage, DurableFuture, Failure, FrameCodec,
    InvocationTarget as ServiceInvocationTarget, ServiceFrame, ServiceLimits, StartMessage,
};
use flektor_runtime::internal::redact_for_log;

include!("future.rs");
include!("errors.rs");
include!("client.rs");
include!("logging.rs");
include!("context.rs");
include!("replay.rs");

#[cfg(test)]
mod tests;
