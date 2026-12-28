use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fmt::{Display, Formatter, Result as FmtResult};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TraceError {
    #[error("traceparent must have 4 dash-separated fields, got {0}")]
    FieldCount(usize),
    #[error("traceparent field \"{field}\" must be {expected} hex chars, got {actual}")]
    FieldLength {
        field: &'static str,
        expected: usize,
        actual: usize,
    },
    #[error("traceparent field \"<redacted>\" is not hexadecimal")]
    NotHex(&'static str),
    #[error("traceparent version {0:#04x} is not supported")]
    UnsupportedVersion(u8),
    #[error("traceparent <redacted> cannot be all zeroes")]
    AllZeroes(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceParent {
    version: u8,
    trace_id: [u8; 16],
    parent_id: [u8; 8],
    flags: u8,
}

impl TraceParent {
    pub const FLAG_SAMPLED: u8 = 0x01;

    pub fn parse(header: &str) -> Result<Self, TraceError> {
        let fields: Vec<&str> = header.trim().split('-').collect();
        if fields.len() != 4 {
            return Err(TraceError::FieldCount(fields.len()));
        }

        let version = TraceParent::parse_hex_byte("version", fields[0])?;
        if version == 0 && fields[0] != "00" {
            return Err(TraceError::UnsupportedVersion(version));
        }
        if version == 0xff {
            return Err(TraceError::UnsupportedVersion(version));
        }

        let trace_id: [u8; 16] = TraceParent::parse_hex_array("trace_id", fields[1])?;
        if trace_id.iter().all(|byte| *byte == 0) {
            return Err(TraceError::AllZeroes("trace_id"));
        }
        let parent_id: [u8; 8] = TraceParent::parse_hex_array("parent_id", fields[2])?;
        if parent_id.iter().all(|byte| *byte == 0) {
            return Err(TraceError::AllZeroes("parent_id"));
        }
        let flags = TraceParent::parse_hex_byte("flags", fields[3])?;

        Ok(Self {
            version,
            trace_id,
            parent_id,
            flags,
        })
    }

    pub fn root(seed: &str) -> Self {
        let digest = TraceParent::digest_of(seed);
        let mut trace_id = [0u8; 16];
        trace_id.copy_from_slice(&digest[..16]);
        let mut parent_id = [0u8; 8];
        parent_id.copy_from_slice(&digest[16..24]);
        Self {
            version: 0,
            trace_id: TraceParent::non_zero(trace_id),
            parent_id: TraceParent::non_zero_8(parent_id),
            flags: Self::FLAG_SAMPLED,
        }
    }

    pub fn child(&self, seed: &str) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(self.trace_id);
        hasher.update(seed.as_bytes());
        let digest = hasher.finalize();
        let mut parent_id = [0u8; 8];
        parent_id.copy_from_slice(&digest[..8]);
        Self {
            parent_id: TraceParent::non_zero_8(parent_id),
            ..*self
        }
    }

    pub fn to_header(&self) -> String {
        format!(
            "{:02x}-{}-{}-{:02x}",
            self.version,
            hex::encode(self.trace_id),
            hex::encode(self.parent_id),
            self.flags
        )
    }

    pub fn trace_id(&self) -> String {
        hex::encode(self.trace_id)
    }

    pub fn span_id(&self) -> String {
        hex::encode(self.parent_id)
    }

    pub fn is_sampled(&self) -> bool {
        self.flags & Self::FLAG_SAMPLED != 0
    }
}

impl Display for TraceParent {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str(&self.to_header())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceContext {
    pub traceparent: TraceParent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tracestate: Option<String>,
}

impl TraceContext {
    pub fn adopt_or_start(traceparent: Option<&str>, tracestate: Option<&str>, seed: &str) -> Self {
        let traceparent = traceparent
            .and_then(|header| TraceParent::parse(header).ok())
            .unwrap_or_else(|| TraceParent::root(seed));
        Self {
            traceparent,
            tracestate: tracestate
                .map(str::to_string)
                .filter(|value| Self::valid_tracestate(value)),
        }
    }

    fn valid_tracestate(value: &str) -> bool {
        if value.is_empty() || value.len() > 512 {
            return false;
        }
        value.split(',').all(|member| {
            let Some((key, value)) = member.trim().split_once('=') else {
                return false;
            };
            !key.is_empty()
                && key.len() <= 256
                && key.bytes().all(|byte| {
                    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'*' | b'/')
                })
                && !value.is_empty()
                && value.len() <= 256
                && value
                    .bytes()
                    .all(|byte| !byte.is_ascii_control() && byte != b',')
        })
    }

    pub fn child(&self, seed: &str) -> Self {
        Self {
            traceparent: self.traceparent.child(seed),
            tracestate: self.tracestate.clone(),
        }
    }

    pub fn headers(&self) -> Vec<(&'static str, String)> {
        let mut out = vec![("traceparent", self.traceparent.to_header())];
        if let Some(state) = &self.tracestate {
            out.push(("tracestate", state.clone()));
        }
        out
    }
}

impl TraceParent {
    fn digest_of(seed: &str) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(seed.as_bytes());
        hasher.finalize().into()
    }

    fn non_zero(mut value: [u8; 16]) -> [u8; 16] {
        if value.iter().all(|byte| *byte == 0) {
            value[15] = 1;
        }
        value
    }

    fn non_zero_8(mut value: [u8; 8]) -> [u8; 8] {
        if value.iter().all(|byte| *byte == 0) {
            value[7] = 1;
        }
        value
    }

    fn parse_hex_byte(field: &'static str, raw: &str) -> Result<u8, TraceError> {
        if raw.len() != 2 {
            return Err(TraceError::FieldLength {
                field,
                expected: 2,
                actual: raw.len(),
            });
        }
        u8::from_str_radix(raw, 16).map_err(|_| TraceError::NotHex(field))
    }

    fn parse_hex_array<const N: usize>(
        field: &'static str,
        raw: &str,
    ) -> Result<[u8; N], TraceError> {
        if raw.len() != N * 2 {
            return Err(TraceError::FieldLength {
                field,
                expected: N * 2,
                actual: raw.len(),
            });
        }
        let mut out = [0u8; N];
        hex::decode_to_slice(raw, &mut out).map_err(|_| TraceError::NotHex(field))?;
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::runtime::{TraceContext, TraceError, TraceParent};

    const VALID: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    #[test]
    fn a_header_field_that_is_not_hexadecimal_is_rejected() {
        // Arrange
        let bad_trace = "00-zzf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let bad_parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-zzf067aa0ba902b7-01";

        // Act
        let trace_result = TraceParent::parse(bad_trace);
        let parent_result = TraceParent::parse(bad_parent);

        // Assert
        assert!(matches!(trace_result, Err(TraceError::NotHex(_))));
        assert!(matches!(parent_result, Err(TraceError::NotHex(_))));
    }

    #[test]
    fn a_trace_parent_displays_its_own_header() {
        // Arrange
        let parent = TraceParent::parse(VALID).expect("parses");

        // Act
        let rendered = parent.to_string();

        // Assert
        assert_eq!(rendered, VALID);
    }

    #[test]
    fn an_all_zero_identifier_is_nudged_off_zero() {
        // Arrange
        let zero_trace = [0_u8; 16];
        let zero_parent = [0_u8; 8];

        // Act
        let trace = TraceParent::non_zero(zero_trace);
        let parent = TraceParent::non_zero_8(zero_parent);

        // Assert
        assert_eq!(trace[15], 1);
        assert_eq!(parent[7], 1);
    }

    #[test]
    fn a_valid_header_round_trips() {
        // Arrange
        let raw = VALID;

        // Act
        let parsed = TraceParent::parse(raw).expect("valid");

        // Assert
        assert_eq!(parsed.to_header(), VALID);
        assert_eq!(parsed.trace_id(), "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(parsed.span_id(), "00f067aa0ba902b7");
        assert!(parsed.is_sampled());
    }

    #[test]
    fn an_invalid_parent_starts_a_deterministic_root_and_bad_state_is_dropped() {
        let first = TraceContext::adopt_or_start(
            Some("00-invalid-invalid-invalid"),
            Some("broken-state"),
            "execution-1",
        );
        let second = TraceContext::adopt_or_start(None, None, "execution-1");
        assert_eq!(first.traceparent, second.traceparent);
        assert!(first.tracestate.is_none());
    }

    #[test]
    fn conformance_rejects_the_malformed_shapes() {
        // Arrange
        let cases: [(&str, &str); 8] = [
            (
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7",
                "faltan campos",
            ),
            ("00-4bf9-00f067aa0ba902b7-01", "trace_id corto"),
            (
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f0-01",
                "parent_id corto",
            ),
            (
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0",
                "flags corto",
            ),
            (
                "zz-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                "version is not hexadecimal",
            ),
            (
                "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                "reserved version",
            ),
            (
                "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
                "trace_id a cero",
            ),
            (
                "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
                "parent_id a cero",
            ),
        ];

        // Act
        let rejected = cases.map(|(header, why)| (TraceParent::parse(header).is_err(), why));

        // Assert
        for (is_rejected, why) in rejected {
            assert!(is_rejected, "should reject: {why}");
        }
    }

    #[test]
    fn a_child_span_is_deterministic_and_keeps_the_trace() {
        // Arrange
        let root = TraceParent::parse(VALID).expect("valid");
        let first = root.child("inv-1");
        let second = root.child("inv-1");

        // Act

        assert_eq!(first, second, "same seed, same span");

        // Assert
        assert_eq!(first.trace_id(), root.trace_id(), "trace is preserved");
        assert_ne!(first.span_id(), root.span_id(), "span differs");
        assert_ne!(
            first.span_id(),
            root.child("inv-2").span_id(),
            "invocaciones distintas, spans distintos"
        );
    }

    #[test]
    fn a_root_trace_is_seeded_by_the_execution() {
        // Arrange
        let execution = "exec-1";

        // Act
        let one = TraceParent::root(execution);
        let again = TraceParent::root(execution);
        let other = TraceParent::root("exec-2");

        // Assert
        assert_eq!(one, again);
        assert_ne!(one.trace_id(), other.trace_id());
        assert_eq!(TraceParent::parse(&one.to_header()).expect("valid"), one);
    }

    #[test]
    fn the_host_context_is_adopted_when_it_is_valid() {
        // Arrange
        let execution = "exec-1";

        // Act
        let adopted = TraceContext::adopt_or_start(Some(VALID), Some("vendor=1"), execution);
        let started = TraceContext::adopt_or_start(Some("garbage"), None, execution);
        let blank = TraceContext::adopt_or_start(Some(VALID), Some(""), execution);

        // Assert
        assert_eq!(adopted.traceparent.to_header(), VALID);
        assert_eq!(adopted.tracestate.as_deref(), Some("vendor=1"));
        assert_eq!(started.traceparent, TraceParent::root(execution));
        assert_eq!(started.tracestate, None);
        assert_eq!(blank.tracestate, None);
        assert_eq!(blank.headers().len(), 1);
    }

    #[test]
    fn headers_carry_the_state_when_there_is_one() {
        // Arrange
        let context = TraceContext::adopt_or_start(Some(VALID), Some("vendor=1"), "exec-1");

        // Act
        let headers = context.headers();

        // Assert
        assert_eq!(
            headers,
            [
                ("traceparent", VALID.to_string()),
                ("tracestate", "vendor=1".to_string())
            ]
        );
    }
}
