use super::protocol::{
    CodecError, FRAME_HEADER_BYTES, FrameKind, SERVICE_SCHEMA_VERSION, ServiceFrame, ServiceLimits,
};

/// Encodes and decodes bounded service protocol frames.
///
/// The codec preserves the versioned frame header and JSON payload format used
/// by [`ServiceFrame`]. It validates the declared size, schema version, and
/// frame kind before returning a decoded payload.
///
/// # Invariants
///
/// - Encoded frames use the fixed header length in [`FRAME_HEADER_BYTES`].
/// - Payload length and total frame length must fit the configured
///   [`ServiceLimits`].
/// - The header frame kind must match the decoded payload variant.
/// - The schema version is the stable [`SERVICE_SCHEMA_VERSION`].
///
/// # Errors
///
/// Returns [`CodecError`] for malformed headers, unsupported versions,
/// truncated or oversized input, invalid JSON, or mismatched frame kinds.
///
/// # Panics
///
/// This type must not panic on malformed or untrusted frame bytes.
///
/// # Examples
///
/// ```
/// use flektor_sdk::adapters::service::{
///     EndMessage, FrameCodec, ServiceFrame, ValueOrFailure,
/// };
///
/// let codec = FrameCodec::default();
/// let frame = ServiceFrame::End(EndMessage { output: ValueOrFailure::Void });
/// let bytes = codec.encode(&frame).unwrap();
/// assert_eq!(codec.decode(&bytes).unwrap(), frame);
/// ```
#[derive(Clone, Debug)]
pub struct FrameCodec {
    limits: ServiceLimits,
}

impl Default for FrameCodec {
    fn default() -> Self {
        Self::new(ServiceLimits::default())
    }
}

impl FrameCodec {
    pub const MAGIC: [u8; 4] = *b"FLK1";

    pub fn new(limits: ServiceLimits) -> Self {
        Self { limits }
    }

    pub fn encode(&self, frame: &ServiceFrame) -> Result<Vec<u8>, CodecError> {
        let payload = serde_json::to_vec(frame)
            .map_err(|error| CodecError::InvalidPayload(error.to_string()))?;
        let frame_len = FRAME_HEADER_BYTES
            .checked_add(payload.len())
            .ok_or(CodecError::FrameTooLarge)?;
        if frame_len > self.limits.max_frame_bytes || payload.len() > self.limits.max_payload_bytes
        {
            return Err(CodecError::FrameTooLarge);
        }
        let length = u32::try_from(payload.len()).map_err(|_| CodecError::FrameTooLarge)?;
        let mut encoded = Vec::with_capacity(frame_len);
        encoded.extend_from_slice(&Self::MAGIC);
        encoded.extend_from_slice(&SERVICE_SCHEMA_VERSION.to_be_bytes());
        encoded.extend_from_slice(&(frame.kind() as u16).to_be_bytes());
        encoded.extend_from_slice(&length.to_be_bytes());
        encoded.extend_from_slice(&payload);
        Ok(encoded)
    }

    pub fn decode(&self, bytes: &[u8]) -> Result<ServiceFrame, CodecError> {
        if bytes.len() < FRAME_HEADER_BYTES {
            return Err(CodecError::Truncated);
        }
        if bytes[..4] != Self::MAGIC {
            return Err(CodecError::InvalidMagic);
        }
        let schema = u16::from_be_bytes([bytes[4], bytes[5]]);
        if schema != SERVICE_SCHEMA_VERSION {
            return Err(CodecError::UnsupportedSchema(schema));
        }
        let kind = u16::from_be_bytes([bytes[6], bytes[7]]);
        let payload_len = u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) as usize;
        let total = FRAME_HEADER_BYTES
            .checked_add(payload_len)
            .ok_or(CodecError::InvalidLength)?;
        if total > self.limits.max_frame_bytes {
            return Err(CodecError::FrameTooLarge);
        }
        if bytes.len() < total {
            return Err(CodecError::Truncated);
        }
        if bytes.len() != total {
            return Err(CodecError::InvalidLength);
        }
        let expected = FrameKind::try_from(kind)?;
        let frame: ServiceFrame = serde_json::from_slice(&bytes[FRAME_HEADER_BYTES..])
            .map_err(|error| CodecError::InvalidPayload(error.to_string()))?;
        if frame.kind() != expected {
            return Err(CodecError::InvalidPayload(
                "frame kind does not match payload".into(),
            ));
        }
        Ok(frame)
    }
}

/// Buffers partial input and yields complete frames through [`FrameCodec`].
///
/// # Invariants
///
/// A successful call returns only complete frames. Incomplete trailing bytes
/// are retained for the next call, and a frame exceeding the configured limit
/// clears the invalid buffered data and returns an error.
///
/// # Errors
///
/// Returns the same decoding errors as [`FrameCodec::decode`].
///
/// # Examples
///
/// ```
/// use flektor_sdk::adapters::service::{
///     EndMessage, FrameCodec, FrameDecoder, ServiceFrame, ValueOrFailure,
/// };
///
/// let codec = FrameCodec::default();
/// let frame = ServiceFrame::End(EndMessage { output: ValueOrFailure::Void });
/// let bytes = codec.encode(&frame).unwrap();
/// let mut decoder = FrameDecoder::new(codec);
/// assert!(decoder.push(&bytes[..4]).unwrap().is_empty());
/// assert_eq!(decoder.push(&bytes[4..]).unwrap(), vec![frame]);
/// ```
#[derive(Clone, Debug)]
pub struct FrameDecoder {
    codec: FrameCodec,
    buffer: Vec<u8>,
}

impl FrameDecoder {
    pub fn new(codec: FrameCodec) -> Self {
        Self {
            codec,
            buffer: Vec::new(),
        }
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<ServiceFrame>, CodecError> {
        self.buffer.extend_from_slice(bytes);
        let mut frames = Vec::new();
        loop {
            if self.buffer.len() < FRAME_HEADER_BYTES {
                break;
            }
            let payload_len = u32::from_be_bytes([
                self.buffer[8],
                self.buffer[9],
                self.buffer[10],
                self.buffer[11],
            ]) as usize;
            let total = FRAME_HEADER_BYTES
                .checked_add(payload_len)
                .ok_or(CodecError::InvalidLength)?;
            if total > self.codec.limits.max_frame_bytes {
                self.buffer.clear();
                return Err(CodecError::FrameTooLarge);
            }
            if self.buffer.len() < total {
                break;
            }
            let frame = self.codec.decode(&self.buffer[..total])?;
            self.buffer.drain(..total);
            frames.push(frame);
        }
        Ok(frames)
    }

    pub fn buffered_bytes(&self) -> usize {
        self.buffer.len()
    }
}
