//! Shared value objects, limits, versions, canonical fingerprints, and redaction.
//!
//! Utilities in this module are deliberately small and policy-oriented. They
//! centralize bounds and canonical representations used by multiple domain
//! subsystems.

mod canonical_json;
mod component;
mod consts;
mod decode_issue;
mod json_map;
mod json_ops;
mod misspelled_name;
mod range;
mod redact;
mod version;

pub use canonical_json::{CanonicalJson, CanonicalJsonError, MAX_SAFE_INTEGER};
pub use component::Component;
pub use consts::MAX_FLOW_CONTROL_KEY_BYTES;
pub use consts::{
    DEFAULT_DOCUMENT_BYTES, DEFAULT_EVENT_BYTES, DEFAULT_HYDRATED_OUTPUT_BYTES,
    DEFAULT_HYDRATED_OUTPUT_COUNT, DEFAULT_IN_FLIGHT_WORKING_SETS, DEFAULT_JOBS_PER_TRANSITION,
    DEFAULT_METADATA_BYTES, DEFAULT_METADATA_FIELDS, DEFAULT_REPLAY_PAGE_BYTES,
    DEFAULT_RESTART_EVENTS_EXAMINED, DEFAULT_RESTART_NODES_PROJECTED, DEFAULT_SECRET_COUNT,
    DEFAULT_SECRET_TOTAL_BYTES, DEFAULT_SECRET_VALUE_BYTES, DEFAULT_SHARED_STATE_KEYS,
    DEFAULT_SHARED_STATE_VALUE_BYTES, DEFAULT_STATE_BYTES, DEFAULT_STATE_KEYS,
    DEFAULT_STATE_VALUE_BYTES, DEFAULT_TIMELINE_APPEND_ENTRIES, DEFAULT_TIMELINE_ENTRY_BYTES,
    DEFAULT_TRACE_CAPTURE_BYTES, DEFAULT_TRANSPORT_BYTES, DEFAULT_VARIABLES_BYTES,
    DEFAULT_VIEW_BYTES, DURABLE_SCHEMA_VERSION, ENGINE_PROTOCOL, ENGINE_SEMANTICS_VERSION,
    ENGINE_VERSION, EVENT_SCHEMA_VERSION, FINGERPRINT_PREFIX, MAX_ARRAY_ITEMS, MAX_CONST_ENTRIES,
    MAX_CONST_NAME_LEN, MAX_DEPTH, MAX_DOCUMENT_BYTES, MAX_EDGES, MAX_NODES, MIGRATION_BARRIER,
    MIN_DURABLE_SCHEMA_VERSION, SUPPORTED_DSL_RANGE,
};
pub use decode_issue::DecodeIssue;
pub use json_map::JsonMap;
pub use json_ops::JsonOps;
pub use misspelled_name::MisspelledName;
pub use range::{DslVersionRange, VersionRange};
pub use redact::{MAX_BODY_CHARS, REDACTED, REDACTED_VALUE, redact_bytes, redact_text};
pub use version::{Version, VersionError, VersionRejection};

#[cfg(test)]
pub(crate) use std::cmp::Ordering;
