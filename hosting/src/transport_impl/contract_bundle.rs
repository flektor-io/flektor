#[doc(hidden)]
pub const CONTRACT_VERSION: &str = "1.0.0";
/// SHA-256 digest of the versioned protocol contract bundle.
pub const CONTRACT_DIGEST: &str =
    "sha256:bf30e0378731d26c82b869dc97a45fb8ac2bb2ce4f21ff47a5f4e4b20e9fe50c";
pub const COMPATIBLE_CONTRACT_DIGESTS: &[&str] = &[
    "sha256:4920ce31cf1cd4b2b219c356b189dcd303a0702a782c8df1b702727d1d0d0d0b",
    "sha256:acf8d8bee9ce5df67650af10f56f340ef6220c6c3669be0e919511ef8fb6d1b4",
];
pub const CLIENT_CAPABILITIES: &[&str] = &[
    "batch-invoke",
    "streaming",
    "structured-errors",
    "state-partial-hydration",
    "signed-identity",
    "durable-random-seed",
    "stream-activation-v1",
    "durable-stream-v1",
    "duplex-stream-v1",
    "stream-ack-v1",
    "embedded-c-abi-v1",
    "deterministic-feature-decisions-v1",
];
pub const FEATURE_DECISION_CAPABILITY: &str = "deterministic-feature-decisions-v1";
pub const FEATURE_DECISION_CATALOG_DIGEST: &str =
    "sha256:ad689c6b4befef9f813477235c622932bb2455720dad9542d311a66dded98055";
pub const FEATURE_DECISION_CATALOG: &[(&str, &str)] = &[];
