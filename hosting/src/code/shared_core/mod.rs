pub mod abi;
pub mod async_api;
pub(crate) mod core_vm;
pub mod envelope;

pub use abi::{AbiError, vm_invoke, vm_notify, vm_progress};
pub use async_api::{
    ASYNC_API_VERSION, AsyncError, CallPoll, CallSession, DurableStreamLog, Payload, StreamItem,
    StreamPoll, StreamSession,
};
pub use core_vm::{
    CoreVm, EffectContext, InvocationPhase, MAX_AWAKEABLE_TTL_MS, NotificationHandle, Progress,
    RunExit, SHARED_CORE_ABI_VERSION, TakeOutput, VmError, VmOptions,
};
pub use envelope::{
    ABI_MAJOR, ABI_MINOR, ABI_VERSION_STRING, ENVELOPE_VERSION, Envelope, EnvelopeCodec,
    EnvelopeError, EnvelopeField, EnvelopeKind, FieldSpec, PRIMITIVES, PrimitiveSpec,
    descriptor_json, envelope_fixtures, primitive_by_id, primitive_by_name,
};

#[doc(hidden)]
pub mod internal {
    pub use crate::code::shared_core::{
        ABI_MAJOR, ABI_MINOR, ABI_VERSION_STRING, ASYNC_API_VERSION, CallPoll, CallSession, CoreVm,
        DurableStreamLog, EffectContext, Envelope, EnvelopeCodec, EnvelopeError, EnvelopeField,
        EnvelopeKind, FieldSpec, InvocationPhase, MAX_AWAKEABLE_TTL_MS, NotificationHandle,
        Payload, PrimitiveSpec, Progress, RunExit, SHARED_CORE_ABI_VERSION, StreamItem, StreamPoll,
        StreamSession, TakeOutput, VmError, VmOptions, abi, async_api, descriptor_json, envelope,
        envelope_fixtures, primitive_by_id, primitive_by_name, vm_invoke, vm_notify, vm_progress,
    };
}
