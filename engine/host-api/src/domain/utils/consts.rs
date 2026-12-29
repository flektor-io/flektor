use crate::domain::utils::{Version, VersionRange};

pub const MAX_DEPTH: usize = 64;
pub const MAX_ARRAY_ITEMS: usize = 10_000;
pub const DEFAULT_TRANSPORT_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_DOCUMENT_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_DOCUMENT_BYTES: usize = DEFAULT_DOCUMENT_BYTES;
pub const MAX_NODES: usize = 8_192;
pub const MAX_EDGES: usize = 65_536;
pub const DEFAULT_STATE_BYTES: usize = 4 * 1024 * 1024;
pub const DEFAULT_STATE_KEYS: usize = 1_024;
pub const DEFAULT_STATE_VALUE_BYTES: usize = 256 * 1024;
pub const DEFAULT_TRACE_CAPTURE_BYTES: usize = 256 * 1024;
pub const DEFAULT_SHARED_STATE_VALUE_BYTES: usize = 64 * 1024;
pub const DEFAULT_SHARED_STATE_KEYS: usize = 1_024;
pub const DEFAULT_VARIABLES_BYTES: usize = 1024 * 1024;
pub const DEFAULT_METADATA_BYTES: usize = 64 * 1024;
pub const DEFAULT_METADATA_FIELDS: usize = 128;
pub const DEFAULT_TIMELINE_ENTRY_BYTES: usize = 64 * 1024;
pub const DEFAULT_EVENT_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_REPLAY_PAGE_BYTES: usize = 8 * 1024 * 1024;

pub const DEFAULT_RESTART_EVENTS_EXAMINED: usize = 100_000;

pub const DEFAULT_RESTART_NODES_PROJECTED: usize = 10_000;

pub const DEFAULT_SECRET_COUNT: usize = 32;
pub const DEFAULT_SECRET_VALUE_BYTES: usize = 65_536;
pub const DEFAULT_SECRET_TOTAL_BYTES: usize = 262_144;
pub const DEFAULT_VIEW_BYTES: usize = 12 * 1024 * 1024;

pub const DEFAULT_HYDRATED_OUTPUT_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_HYDRATED_OUTPUT_COUNT: usize = 1_024;
pub const DEFAULT_JOBS_PER_TRANSITION: usize = 1_024;
pub const DEFAULT_TIMELINE_APPEND_ENTRIES: usize = 10_000;
pub const DEFAULT_IN_FLIGHT_WORKING_SETS: usize = 256;
pub const MAX_CONST_ENTRIES: usize = 128;
pub const MAX_CONST_NAME_LEN: usize = 64;
pub const ENGINE_PROTOCOL: &str = "flektor.engine.v1";
pub const ENGINE_VERSION: &str = "1.0.0";

pub const DURABLE_SCHEMA_VERSION: u32 = 2;
pub const MIN_DURABLE_SCHEMA_VERSION: u32 = 1;
pub const MIGRATION_BARRIER: u32 = 1;
pub const ENGINE_SEMANTICS_VERSION: Version = Version::new(1, 0, 1);
pub const EVENT_SCHEMA_VERSION: i32 = 1;

pub const SUPPORTED_DSL_RANGE: VersionRange =
    VersionRange::new(Version::new(1, 0, 0), Version::new(1, 1, 0));

pub const FINGERPRINT_PREFIX: &str = "sha256:";
#[doc(hidden)]
pub const MAX_FLOW_CONTROL_KEY_BYTES: usize = 1024;

#[cfg(test)]
mod tests {
    use crate::domain::utils::Version;
    use crate::domain::utils::{
        ENGINE_PROTOCOL, ENGINE_SEMANTICS_VERSION, ENGINE_VERSION, FINGERPRINT_PREFIX, MAX_DEPTH,
        MAX_EDGES, MAX_NODES, SUPPORTED_DSL_RANGE,
    };

    #[test]
    fn protocol_constants_are_stable() {
        // Arrange
        let dsl = Version::init();

        // Act
        let protocol = ENGINE_PROTOCOL;
        let version = ENGINE_VERSION;
        let semantics = ENGINE_SEMANTICS_VERSION;
        let dsl_supported = SUPPORTED_DSL_RANGE.contains(dsl);
        let latest_patch_supported = SUPPORTED_DSL_RANGE.contains(Version::new(1, 0, 999));
        let next_minor_rejected = !SUPPORTED_DSL_RANGE.contains(Version::new(1, 1, 0));

        // Assert
        assert_eq!(protocol, "flektor.engine.v1");
        assert_eq!(version, "1.0.0");
        assert_eq!(semantics, Version::new(1, 0, 1));
        assert!(dsl_supported);
        assert!(latest_patch_supported);
        assert!(next_minor_rejected);
        assert!(FINGERPRINT_PREFIX.starts_with("sha256"));
        assert_eq!(MAX_DEPTH, 64);
        assert_eq!(MAX_NODES, 8_192);
        assert_eq!(MAX_EDGES, 65_536);
    }
}
