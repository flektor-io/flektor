use chrono::{DateTime, Utc};
use serde::de::Error as DeError;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fmt::{Display, Formatter, Result as FmtResult};
use thiserror::Error;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u16)]
#[non_exhaustive]
pub enum ProtocolVersion {
    #[default]
    V1 = 1,
}

impl ProtocolVersion {
    pub const fn as_u16(self) -> u16 {
        self as u16
    }

    pub const fn from_u16(value: u16) -> Option<Self> {
        match value {
            1 => Some(Self::V1),
            _ => None,
        }
    }
}

impl Display for ProtocolVersion {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        write!(formatter, "{}", self.as_u16())
    }
}

impl Serialize for ProtocolVersion {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_u16(self.as_u16())
    }
}

impl<'de> Deserialize<'de> for ProtocolVersion {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let version = u16::deserialize(deserializer)?;
        Self::from_u16(version)
            .ok_or_else(|| DeError::custom(format!("unknown protocol version {version}")))
    }
}

/// Inclusive protocol-version range exchanged during negotiation.
///
/// Protocol ranges are distinct in meaning from the DSL's
/// `VersionRange`: protocol bounds are inclusive on both sides. The
/// `ProtocolVersionRange` alias makes that distinction
/// visible without changing the serialized representation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VersionRange {
    /// Lowest protocol version accepted by this range.
    pub min: ProtocolVersion,
    /// Highest protocol version accepted by this range.
    pub max: ProtocolVersion,
}

/// Contextual name for the inclusive protocol negotiation range.
pub type ProtocolVersionRange = VersionRange;

impl VersionRange {
    /// Creates an inclusive protocol version range.
    pub const fn new(min: ProtocolVersion, max: ProtocolVersion) -> Self {
        Self { min, max }
    }
    /// Returns the range containing only protocol version 1.
    pub const fn v1() -> Self {
        Self::new(ProtocolVersion::V1, ProtocolVersion::V1)
    }
    /// Reports whether the minimum version does not exceed the maximum.
    pub const fn is_valid(self) -> bool {
        self.min.as_u16() <= self.max.as_u16()
    }
    /// Reports whether a protocol version is within this inclusive range.
    pub const fn contains(self, version: ProtocolVersion) -> bool {
        version.as_u16() >= self.min.as_u16() && version.as_u16() <= self.max.as_u16()
    }
}

impl Display for VersionRange {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        write!(formatter, "{}..={}", self.min, self.max)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum ProtocolCapability {
    BatchInvoke,
    Streaming,
    StructuredErrors,
    StatePartialHydration,
    SignedIdentity,
    DurableRandomSeed,
    #[serde(rename = "stream-activation-v1")]
    StreamActivationV1,
    #[serde(rename = "durable-stream-v1")]
    DurableStreamV1,
    #[serde(rename = "duplex-stream-v1")]
    DuplexStreamV1,
    #[serde(rename = "stream-ack-v1")]
    StreamAckV1,
    #[serde(rename = "embedded-c-abi-v1")]
    EmbeddedCAbiV1,
    #[serde(rename = "deterministic-feature-decisions-v1")]
    DeterministicFeatureDecisionsV1,
    #[serde(rename = "execution-trace-v1")]
    ExecutionTraceV1,
}

impl ProtocolCapability {
    pub const ALL: [Self; 13] = [
        Self::BatchInvoke,
        Self::Streaming,
        Self::StructuredErrors,
        Self::StatePartialHydration,
        Self::SignedIdentity,
        Self::DurableRandomSeed,
        Self::StreamActivationV1,
        Self::DurableStreamV1,
        Self::DuplexStreamV1,
        Self::StreamAckV1,
        Self::EmbeddedCAbiV1,
        Self::DeterministicFeatureDecisionsV1,
        Self::ExecutionTraceV1,
    ];
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ProtocolCapabilityMask(u16);

impl ProtocolCapabilityMask {
    fn from_capabilities(capabilities: &BTreeSet<ProtocolCapability>) -> Self {
        Self(
            capabilities
                .iter()
                .fold(0, |bits, capability| bits | Self::bit(*capability)),
        )
    }

    fn intersection(self, other: Self) -> Self {
        Self(self.0 & other.0)
    }

    fn contains_all(self, required: Self) -> bool {
        self.0 & required.0 == required.0
    }

    fn into_capabilities(self) -> BTreeSet<ProtocolCapability> {
        ProtocolCapability::ALL
            .into_iter()
            .filter(|capability| self.0 & Self::bit(*capability) != 0)
            .collect()
    }

    const fn bit(capability: ProtocolCapability) -> u16 {
        match capability {
            ProtocolCapability::BatchInvoke => 1 << 0,
            ProtocolCapability::Streaming => 1 << 1,
            ProtocolCapability::StructuredErrors => 1 << 2,
            ProtocolCapability::StatePartialHydration => 1 << 3,
            ProtocolCapability::SignedIdentity => 1 << 4,
            ProtocolCapability::DurableRandomSeed => 1 << 5,
            ProtocolCapability::StreamActivationV1 => 1 << 6,
            ProtocolCapability::DurableStreamV1 => 1 << 7,
            ProtocolCapability::DuplexStreamV1 => 1 << 8,
            ProtocolCapability::StreamAckV1 => 1 << 9,
            ProtocolCapability::EmbeddedCAbiV1 => 1 << 10,
            ProtocolCapability::DeterministicFeatureDecisionsV1 => 1 << 11,
            ProtocolCapability::ExecutionTraceV1 => 1 << 12,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NegotiatedProtocol {
    pub version: ProtocolVersion,
    pub capabilities: BTreeSet<ProtocolCapability>,
    pub negotiated_at: DateTime<Utc>,
}

impl NegotiatedProtocol {
    pub fn new(version: ProtocolVersion, capabilities: BTreeSet<ProtocolCapability>) -> Self {
        Self {
            version,
            capabilities,
            negotiated_at: Utc::now(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PinnedProtocol {
    pub version: ProtocolVersion,
    #[serde(default)]
    pub capabilities: BTreeSet<ProtocolCapability>,
    #[serde(default)]
    pub engine_semantics: Option<String>,
}

impl PinnedProtocol {
    pub fn new(version: ProtocolVersion, capabilities: BTreeSet<ProtocolCapability>) -> Self {
        Self {
            version,
            capabilities,
            engine_semantics: None,
        }
    }

    pub fn has_all(&self, capabilities: &BTreeSet<ProtocolCapability>) -> bool {
        ProtocolCapabilityMask::from_capabilities(&self.capabilities)
            .contains_all(ProtocolCapabilityMask::from_capabilities(capabilities))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "policy", rename_all = "camelCase")]
pub enum ResumePolicy {
    #[default]
    KeepPinned,
    LatestCompatible,
    Exact {
        version: ProtocolVersion,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Error, Serialize, Deserialize)]
#[serde(tag = "code", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ProtocolError {
    #[error("client and server protocol ranges do not overlap: client {client}, server {server}")]
    IncompatibleProtocol {
        client: VersionRange,
        server: VersionRange,
    },
    #[error("protocol version {version} is retired for in-flight work; minimum is {min_inflight}")]
    ProtocolRetired {
        version: ProtocolVersion,
        min_inflight: ProtocolVersion,
    },
    #[error("resume would lose negotiated capability {capability:?}")]
    CapabilityLost { capability: ProtocolCapability },
    #[error("resume policy conflicts with the execution state")]
    ResumeConflict,
    #[error("pinned engine semantics are incompatible")]
    SemanticsIncompatible,
    #[error("unknown protocol message type {message_type}")]
    UnknownMessageType { message_type: u32 },
    #[error("invalid protocol version range")]
    InvalidRange,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum WireErrorCode {
    Known(String),
    Unknown(u32),
}

impl WireErrorCode {
    pub const fn raw_value(&self) -> Option<u32> {
        match self {
            Self::Unknown(value) => Some(*value),
            Self::Known(_) => None,
        }
    }
}

pub const MIN_NEGOTIABLE: ProtocolVersion = ProtocolVersion::V1;
pub const MAX_NEGOTIABLE: ProtocolVersion = ProtocolVersion::V1;
pub const MIN_INFLIGHT: ProtocolVersion = ProtocolVersion::V1;

impl NegotiatedProtocol {
    pub fn current_pinned_protocol() -> PinnedProtocol {
        PinnedProtocol::new(
            ProtocolVersion::V1,
            ProtocolCapability::ALL.into_iter().collect(),
        )
    }

    pub fn pick(
        client: VersionRange,
        server: VersionRange,
    ) -> Result<ProtocolVersion, ProtocolError> {
        if !client.is_valid() || !server.is_valid() {
            return Err(ProtocolError::InvalidRange);
        }
        let lower = client.min.as_u16().max(server.min.as_u16());
        let upper = client.max.as_u16().min(server.max.as_u16());
        (lower..=upper)
            .rev()
            .find_map(ProtocolVersion::from_u16)
            .ok_or(ProtocolError::IncompatibleProtocol { client, server })
    }

    pub fn negotiate(
        client: VersionRange,
        server: VersionRange,
        client_capabilities: &BTreeSet<ProtocolCapability>,
        server_capabilities: &BTreeSet<ProtocolCapability>,
    ) -> Result<NegotiatedProtocol, ProtocolError> {
        let version = NegotiatedProtocol::pick(client, server)?;
        let capabilities = ProtocolCapabilityMask::from_capabilities(client_capabilities)
            .intersection(ProtocolCapabilityMask::from_capabilities(
                server_capabilities,
            ))
            .into_capabilities();
        Ok(NegotiatedProtocol::new(version, capabilities))
    }
}

#[cfg(test)]
mod tests {
    use super::ProtocolCapabilityMask;
    use crate::domain::runtime::{
        BTreeSet, MAX_NEGOTIABLE, MIN_INFLIGHT, MIN_NEGOTIABLE, NegotiatedProtocol, PinnedProtocol,
        ProtocolCapability, ProtocolVersion, VersionRange, WireErrorCode,
    };
    use serde_json::{from_value, json, to_value};

    #[test]
    fn an_unknown_protocol_version_is_rejected_on_the_wire() {
        // Arrange
        let wire = json!(7);

        // Act
        let result = from_value::<ProtocolVersion>(wire);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn a_protocol_version_converts_to_and_from_its_wire_number() {
        // Arrange
        let version = ProtocolVersion::V1;

        // Act
        let raw = version.as_u16();
        let parsed = ProtocolVersion::from_u16(raw);
        let unknown = ProtocolVersion::from_u16(99);

        // Assert
        assert_eq!(raw, 1);
        assert_eq!(parsed, Some(version));
        assert!(unknown.is_none());
        assert_eq!(version.to_string(), "1");
    }

    #[test]
    fn a_version_range_renders_as_an_inclusive_interval() {
        // Arrange
        let range = VersionRange::v1();

        // Act
        let rendered = range.to_string();

        // Assert
        assert_eq!(rendered, "1..=1");
        assert!(range.is_valid());
        assert!(range.contains(ProtocolVersion::V1));
    }

    #[test]
    fn a_pinned_protocol_reports_whether_it_holds_every_capability() {
        // Arrange
        let pinned = NegotiatedProtocol::current_pinned_protocol();
        let subset: BTreeSet<ProtocolCapability> =
            [ProtocolCapability::Streaming].into_iter().collect();
        let empty = PinnedProtocol::new(ProtocolVersion::V1, BTreeSet::new());

        // Act
        let has_subset = pinned.has_all(&subset);
        let empty_has_subset = empty.has_all(&subset);

        // Assert
        assert!(has_subset);
        assert!(!empty_has_subset);
    }

    #[test]
    fn a_wire_error_code_reports_the_raw_value_only_when_it_is_unknown() {
        // Arrange
        let known = WireErrorCode::Known("INTERNAL".into());
        let unknown = WireErrorCode::Unknown(42);

        // Act
        let known_raw = known.raw_value();
        let unknown_raw = unknown.raw_value();

        // Assert
        assert!(known_raw.is_none());
        assert_eq!(unknown_raw, Some(42));
    }

    #[test]
    fn every_protocol_capability_round_trips_through_its_wire_name() {
        // Arrange
        let capabilities = ProtocolCapability::ALL;

        // Act
        let round_tripped: Vec<ProtocolCapability> = capabilities
            .iter()
            .map(|capability| {
                let encoded = to_value(capability).expect("serialize");
                from_value(encoded).expect("decode")
            })
            .collect();

        // Assert
        assert_eq!(round_tripped, capabilities.to_vec());
        assert_eq!(capabilities.len(), 13);
    }

    #[test]
    fn capability_masks_match_set_intersection_and_subset_semantics() {
        // Arrange
        let available = BTreeSet::from([
            ProtocolCapability::BatchInvoke,
            ProtocolCapability::Streaming,
            ProtocolCapability::DurableStreamV1,
        ]);
        let requested = BTreeSet::from([
            ProtocolCapability::Streaming,
            ProtocolCapability::DurableStreamV1,
        ]);
        let peer = BTreeSet::from([
            ProtocolCapability::Streaming,
            ProtocolCapability::StructuredErrors,
        ]);

        // Act
        let has_all = ProtocolCapabilityMask::from_capabilities(&available)
            .contains_all(ProtocolCapabilityMask::from_capabilities(&requested));
        let intersection = ProtocolCapabilityMask::from_capabilities(&available)
            .intersection(ProtocolCapabilityMask::from_capabilities(&peer))
            .into_capabilities();

        // Assert
        assert_eq!(has_all, requested.is_subset(&available));
        assert_eq!(
            intersection,
            available.intersection(&peer).copied().collect()
        );
    }

    #[test]
    fn pinned_protocol_capabilities_keep_their_wire_shape() {
        // Arrange
        let pinned = PinnedProtocol::new(
            ProtocolVersion::V1,
            BTreeSet::from([
                ProtocolCapability::BatchInvoke,
                ProtocolCapability::Streaming,
            ]),
        );

        // Act
        let wire = to_value(&pinned).expect("serializes");
        let restored: PinnedProtocol = from_value(wire).expect("deserializes");

        // Assert
        assert_eq!(restored, pinned);
    }

    #[test]
    fn the_negotiable_bounds_are_pinned_to_the_first_protocol() {
        // Arrange
        let bounds = [MIN_NEGOTIABLE, MAX_NEGOTIABLE, MIN_INFLIGHT];

        // Act
        let all_v1 = bounds.iter().all(|version| *version == ProtocolVersion::V1);

        // Assert
        assert!(all_v1);
    }

    #[test]
    fn negotiation_uses_highest_known_overlap() {
        // Arrange
        let client = VersionRange::v1();
        let server = VersionRange::v1();

        // Act
        let picked = NegotiatedProtocol::pick(client, server);

        // Assert
        assert_eq!(picked, Ok(ProtocolVersion::V1));
    }

    #[test]
    fn capabilities_are_intersected() {
        // Arrange
        let client = BTreeSet::from([ProtocolCapability::Streaming]);

        // Act
        let server = BTreeSet::from([
            ProtocolCapability::Streaming,
            ProtocolCapability::BatchInvoke,
        ]);

        // Assert
        assert_eq!(
            NegotiatedProtocol::negotiate(VersionRange::v1(), VersionRange::v1(), &client, &server)
                .unwrap()
                .capabilities,
            client
        );
    }
}
