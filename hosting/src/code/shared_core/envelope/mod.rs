use std::collections::BTreeSet;
use std::error::Error;
use std::fmt;
use std::str::from_utf8 as StrFromUtf8;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum EnvelopeKind {
    Unit = 0,
    Bool = 1,
    I64 = 2,
    F64 = 3,
    Utf8 = 4,
    Bytes = 5,
    Json = 6,
}

impl EnvelopeKind {
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Unit),
            1 => Some(Self::Bool),
            2 => Some(Self::I64),
            3 => Some(Self::F64),
            4 => Some(Self::Utf8),
            5 => Some(Self::Bytes),
            6 => Some(Self::Json),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Unit => "unit",
            Self::Bool => "bool",
            Self::I64 => "i64",
            Self::F64 => "f64",
            Self::Utf8 => "utf8",
            Self::Bytes => "bytes",
            Self::Json => "json",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnvelopeField {
    pub tag: u16,
    pub kind: EnvelopeKind,
    pub payload: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Envelope {
    pub abi: u16,
    pub primitive: u16,
    pub fields: Vec<EnvelopeField>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EnvelopeError {
    UnsupportedAbi {
        received: u16,
        supported: u16,
    },
    Truncated,
    TrailingBytes {
        count: usize,
    },
    TooLarge {
        measured: usize,
        maximum: usize,
    },
    DuplicateTag {
        tag: u16,
    },
    OutOfOrderTag {
        previous: u16,
        tag: u16,
    },
    UnknownPrimitive {
        primitive: u16,
    },
    UnknownTag {
        primitive: u16,
        tag: u16,
    },
    MissingTag {
        primitive: u16,
        tag: u16,
    },
    KindMismatch {
        primitive: u16,
        tag: u16,
        expected: EnvelopeKind,
        actual: EnvelopeKind,
    },
    InvalidUtf8 {
        tag: u16,
    },
    InvalidJson {
        tag: u16,
    },
    UnknownKind {
        kind: u8,
    },
}

impl EnvelopeError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::UnsupportedAbi { .. } => "envelope_unsupported_abi",
            Self::Truncated => "envelope_truncated",
            Self::TrailingBytes { .. } => "envelope_trailing_bytes",
            Self::TooLarge { .. } => "envelope_too_large",
            Self::DuplicateTag { .. } => "envelope_duplicate_tag",
            Self::OutOfOrderTag { .. } => "envelope_out_of_order",
            Self::UnknownPrimitive { .. } => "envelope_unknown_primitive",
            Self::UnknownTag { .. } => "envelope_unknown_tag",
            Self::MissingTag { .. } => "envelope_missing_tag",
            Self::KindMismatch { .. } => "envelope_kind_mismatch",
            Self::InvalidUtf8 { .. } => "envelope_invalid_utf8",
            Self::InvalidJson { .. } => "envelope_invalid_json",
            Self::UnknownKind { .. } => "envelope_unknown_kind",
        }
    }
}

impl fmt::Display for EnvelopeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.code())
    }
}

impl Error for EnvelopeError {}

pub struct EnvelopeCodec {
    max_encoded_bytes: usize,
}

impl EnvelopeCodec {
    pub fn new(max_encoded_bytes: usize) -> Self {
        Self { max_encoded_bytes }
    }

    pub fn encode(&self, envelope: &Envelope) -> Result<Vec<u8>, EnvelopeError> {
        if envelope.abi != ABI_MAJOR {
            return Err(EnvelopeError::UnsupportedAbi {
                received: envelope.abi,
                supported: ABI_MAJOR,
            });
        }
        if envelope.fields.len() > MAX_ENVELOPE_COUNT {
            return Err(EnvelopeError::TooLarge {
                measured: envelope.fields.len(),
                maximum: MAX_ENVELOPE_COUNT,
            });
        }
        let mut previous = None;
        for field in &envelope.fields {
            if previous.is_some_and(|previous| field.tag == previous) {
                return Err(EnvelopeError::DuplicateTag { tag: field.tag });
            }
            if previous.is_some_and(|previous| field.tag < previous) {
                return Err(EnvelopeError::OutOfOrderTag {
                    previous: previous.unwrap_or(0),
                    tag: field.tag,
                });
            }
            previous = Some(field.tag);
        }
        let mut encoded_bytes = 6usize;
        for field in &envelope.fields {
            if field.payload.len() > u32::MAX as usize {
                return Err(EnvelopeError::TooLarge {
                    measured: field.payload.len(),
                    maximum: u32::MAX as usize,
                });
            }
            encoded_bytes = encoded_bytes
                .checked_add(7)
                .and_then(|size| size.checked_add(field.payload.len()))
                .ok_or(EnvelopeError::TooLarge {
                    measured: usize::MAX,
                    maximum: self.max_encoded_bytes,
                })?;
        }
        if encoded_bytes > self.max_encoded_bytes {
            return Err(EnvelopeError::TooLarge {
                measured: encoded_bytes,
                maximum: self.max_encoded_bytes,
            });
        }
        let mut bytes = Vec::with_capacity(encoded_bytes);
        bytes.extend_from_slice(&envelope.abi.to_le_bytes());
        bytes.extend_from_slice(&envelope.primitive.to_le_bytes());
        let field_count =
            u16::try_from(envelope.fields.len()).map_err(|_| EnvelopeError::TooLarge {
                measured: envelope.fields.len(),
                maximum: u16::MAX as usize,
            })?;
        bytes.extend_from_slice(&field_count.to_le_bytes());
        for field in &envelope.fields {
            bytes.extend_from_slice(&field.tag.to_le_bytes());
            bytes.push(field.kind as u8);
            bytes.extend_from_slice(&(field.payload.len() as u32).to_le_bytes());
            bytes.extend_from_slice(&field.payload);
        }
        Ok(bytes)
    }

    pub fn decode(&self, bytes: &[u8]) -> Result<Envelope, EnvelopeError> {
        if bytes.len() > self.max_encoded_bytes {
            return Err(EnvelopeError::TooLarge {
                measured: bytes.len(),
                maximum: self.max_encoded_bytes,
            });
        }
        let mut cursor = 0usize;
        let take = |cursor: &mut usize, length: usize| -> Result<&[u8], EnvelopeError> {
            let end = cursor.checked_add(length).ok_or(EnvelopeError::Truncated)?;
            if end > bytes.len() {
                return Err(EnvelopeError::Truncated);
            }
            let slice = &bytes[*cursor..end];
            *cursor = end;
            Ok(slice)
        };
        let abi = u16::from_le_bytes(Envelope::fixed_bytes(take(&mut cursor, 2)?)?);
        if abi != ABI_MAJOR {
            return Err(EnvelopeError::UnsupportedAbi {
                received: abi,
                supported: ABI_MAJOR,
            });
        }
        let primitive = u16::from_le_bytes(Envelope::fixed_bytes(take(&mut cursor, 2)?)?);
        let count = u16::from_le_bytes(Envelope::fixed_bytes(take(&mut cursor, 2)?)?);
        if count as usize > MAX_ENVELOPE_COUNT {
            return Err(EnvelopeError::TooLarge {
                measured: count as usize,
                maximum: MAX_ENVELOPE_COUNT,
            });
        }
        let mut fields = Vec::with_capacity(count as usize);
        let mut previous: Option<u16> = None;
        for _ in 0..count {
            let tag = u16::from_le_bytes(Envelope::fixed_bytes(take(&mut cursor, 2)?)?);
            if previous.is_some_and(|previous| tag == previous) {
                return Err(EnvelopeError::DuplicateTag { tag });
            }
            if previous.is_some_and(|previous| tag < previous) {
                return Err(EnvelopeError::OutOfOrderTag {
                    previous: previous.unwrap_or(0),
                    tag,
                });
            }
            previous = Some(tag);
            let kind_byte = take(&mut cursor, 1)?[0];
            let kind = EnvelopeKind::from_u8(kind_byte)
                .ok_or(EnvelopeError::UnknownKind { kind: kind_byte })?;
            let length = u32::from_le_bytes(Envelope::fixed_bytes(take(&mut cursor, 4)?)?);
            let payload = take(&mut cursor, length as usize)?.to_vec();
            fields.push(EnvelopeField { tag, kind, payload });
        }
        if cursor != bytes.len() {
            return Err(EnvelopeError::TrailingBytes {
                count: bytes.len() - cursor,
            });
        }
        Ok(Envelope {
            abi,
            primitive,
            fields,
        })
    }
}

pub struct FieldValue {
    pub tag: u16,
    pub kind: EnvelopeKind,
    pub payload: Vec<u8>,
}

impl Envelope {
    fn fixed_bytes<const N: usize>(bytes: &[u8]) -> Result<[u8; N], EnvelopeError> {
        bytes.try_into().map_err(|_| EnvelopeError::Truncated)
    }

    pub fn get(&self, tag: u16) -> Option<&EnvelopeField> {
        self.fields.iter().find(|field| field.tag == tag)
    }

    pub fn take_bool(&self, tag: u16) -> Result<Option<bool>, EnvelopeError> {
        let Some(field) = self.get(tag) else {
            return Ok(None);
        };
        match field.kind {
            EnvelopeKind::Bool if field.payload.len() == 1 => Ok(Some(field.payload[0] != 0)),
            _ => Err(EnvelopeError::KindMismatch {
                primitive: self.primitive,
                tag,
                expected: EnvelopeKind::Bool,
                actual: field.kind,
            }),
        }
    }

    pub fn take_i64(&self, tag: u16) -> Result<Option<i64>, EnvelopeError> {
        let Some(field) = self.get(tag) else {
            return Ok(None);
        };
        match field.kind {
            EnvelopeKind::I64 if field.payload.len() == 8 => {
                Ok(Some(i64::from_le_bytes(Self::fixed_bytes(&field.payload)?)))
            }
            _ => Err(EnvelopeError::KindMismatch {
                primitive: self.primitive,
                tag,
                expected: EnvelopeKind::I64,
                actual: field.kind,
            }),
        }
    }

    pub fn take_utf8(&self, tag: u16) -> Result<Option<String>, EnvelopeError> {
        let Some(field) = self.get(tag) else {
            return Ok(None);
        };
        match field.kind {
            EnvelopeKind::Utf8 => {
                let text =
                    StrFromUtf8(&field.payload).map_err(|_| EnvelopeError::InvalidUtf8 { tag })?;
                if text.starts_with('\u{feff}') {
                    return Err(EnvelopeError::InvalidUtf8 { tag });
                }
                Ok(Some(text.to_string()))
            }
            EnvelopeKind::Json => {
                let text =
                    StrFromUtf8(&field.payload).map_err(|_| EnvelopeError::InvalidUtf8 { tag })?;
                Ok(Some(text.to_string()))
            }
            _ => Err(EnvelopeError::KindMismatch {
                primitive: self.primitive,
                tag,
                expected: EnvelopeKind::Utf8,
                actual: field.kind,
            }),
        }
    }

    pub fn take_bytes(&self, tag: u16) -> Result<Option<Vec<u8>>, EnvelopeError> {
        let Some(field) = self.get(tag) else {
            return Ok(None);
        };
        match field.kind {
            EnvelopeKind::Bytes => Ok(Some(field.payload.clone())),
            _ => Err(EnvelopeError::KindMismatch {
                primitive: self.primitive,
                tag,
                expected: EnvelopeKind::Bytes,
                actual: field.kind,
            }),
        }
    }

    pub fn require_utf8(&self, tag: u16) -> Result<String, EnvelopeError> {
        self.take_utf8(tag)?.ok_or(EnvelopeError::MissingTag {
            primitive: self.primitive,
            tag,
        })
    }

    pub fn require_bytes(&self, tag: u16) -> Result<Vec<u8>, EnvelopeError> {
        self.take_bytes(tag)?.ok_or(EnvelopeError::MissingTag {
            primitive: self.primitive,
            tag,
        })
    }

    pub fn require_i64(&self, tag: u16) -> Result<i64, EnvelopeError> {
        self.take_i64(tag)?.ok_or(EnvelopeError::MissingTag {
            primitive: self.primitive,
            tag,
        })
    }

    pub fn require_bool(&self, tag: u16) -> Result<bool, EnvelopeError> {
        self.take_bool(tag)?.ok_or(EnvelopeError::MissingTag {
            primitive: self.primitive,
            tag,
        })
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: declared tag."
    )]
    pub fn check_known_tags(&self, spec: &PrimitiveSpec) -> Result<(), EnvelopeError> {
        let mut seen = BTreeSet::new();
        for field in &self.fields {
            if !seen.insert(field.tag) {
                return Err(EnvelopeError::DuplicateTag { tag: field.tag });
            }
            if !spec.field_exists(field.tag) {
                return Err(EnvelopeError::UnknownTag {
                    primitive: self.primitive,
                    tag: field.tag,
                });
            }
            let expected = spec.kind_of(field.tag).expect("declared tag");
            if field.kind != expected {
                return Err(EnvelopeError::KindMismatch {
                    primitive: self.primitive,
                    tag: field.tag,
                    expected,
                    actual: field.kind,
                });
            }
            if matches!(field.kind, EnvelopeKind::Utf8 | EnvelopeKind::Json) {
                let text = StrFromUtf8(&field.payload)
                    .map_err(|_| EnvelopeError::InvalidUtf8 { tag: field.tag })?;
                if field.kind == EnvelopeKind::Utf8 && text.starts_with('\u{feff}') {
                    return Err(EnvelopeError::InvalidUtf8 { tag: field.tag });
                }
            }
            if field.kind == EnvelopeKind::Json {
                serde_json::from_slice::<serde_json::Value>(&field.payload)
                    .map_err(|_| EnvelopeError::InvalidJson { tag: field.tag })?;
            }
        }
        for tag in spec.required_tags() {
            if !seen.contains(&tag) {
                return Err(EnvelopeError::MissingTag {
                    primitive: self.primitive,
                    tag,
                });
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FieldSpec {
    pub tag: u16,
    pub kind: EnvelopeKind,
    pub required: bool,
    pub name: &'static str,
}

pub struct PrimitiveSpec {
    pub id: u16,
    pub name: &'static str,
    pub since: (u16, u16),
    pub fields: &'static [FieldSpec],
}

impl PrimitiveSpec {
    pub fn field_exists(&self, tag: u16) -> bool {
        self.fields.iter().any(|field| field.tag == tag)
    }

    pub fn kind_of(&self, tag: u16) -> Option<EnvelopeKind> {
        self.fields
            .iter()
            .find(|field| field.tag == tag)
            .map(|field| field.kind)
    }

    pub fn required_tags(&self) -> impl Iterator<Item = u16> + '_ {
        self.fields
            .iter()
            .filter(|field| field.required)
            .map(|field| field.tag)
    }
}

include!(concat!(env!("OUT_DIR"), "/abi_catalog.rs"));

mod fixtures;

pub use fixtures::{descriptor_json, envelope_fixtures};

#[cfg(test)]
mod tests {
    use crate::code::shared_core::envelope::{
        ABI_MAJOR, Envelope, EnvelopeCodec, EnvelopeError, EnvelopeField, EnvelopeKind,
    };

    #[test]
    fn codec_enforces_the_total_encoded_size_and_exact_consumption() {
        // Arrange
        let envelope = Envelope {
            abi: ABI_MAJOR,
            primitive: 1,
            fields: vec![EnvelopeField {
                tag: 1,
                kind: EnvelopeKind::Bytes,
                payload: vec![1, 2, 3],
            }],
        };
        let exact_codec = EnvelopeCodec::new(16);
        let short_codec = EnvelopeCodec::new(15);

        // Act
        let encoded = exact_codec
            .encode(&envelope)
            .expect("exact envelope budget");
        let decoded = exact_codec.decode(&encoded);
        let encode_too_large = short_codec.encode(&envelope);
        let mut trailing = encoded.clone();
        trailing.push(0xff);
        let decode_too_large = exact_codec.decode(&trailing);
        let decode_trailing = EnvelopeCodec::new(17).decode(&trailing);

        // Assert
        assert_eq!(decoded.unwrap(), envelope);
        assert!(matches!(
            encode_too_large,
            Err(EnvelopeError::TooLarge {
                measured: 16,
                maximum: 15
            })
        ));
        assert!(matches!(
            decode_trailing,
            Err(EnvelopeError::TrailingBytes { count: 1 })
        ));
        assert!(matches!(
            decode_too_large,
            Err(EnvelopeError::TooLarge {
                measured: 17,
                maximum: 16
            })
        ));
    }

    #[test]
    fn codec_rejects_excessive_counts_and_unknown_kinds() {
        // Arrange
        let too_many_fields = Envelope {
            abi: ABI_MAJOR,
            primitive: 1,
            fields: (0..65)
                .map(|tag| EnvelopeField {
                    tag,
                    kind: EnvelopeKind::Unit,
                    payload: Vec::new(),
                })
                .collect(),
        };
        let unknown_kind = [1, 0, 1, 0, 1, 0, 1, 0, 255, 0, 0, 0, 0];
        let codec = EnvelopeCodec::new(1024);

        // Act
        let count_result = codec.encode(&too_many_fields);
        let kind_result = codec.decode(&unknown_kind);

        // Assert
        assert!(matches!(
            count_result,
            Err(EnvelopeError::TooLarge {
                measured: 65,
                maximum: 64
            })
        ));
        assert!(matches!(
            kind_result,
            Err(EnvelopeError::UnknownKind { kind: 255 })
        ));
    }

    #[test]
    fn decoder_reports_truncated_external_input_as_a_typed_error() {
        // Arrange
        let codec = EnvelopeCodec::new(1024);
        let truncated = [ABI_MAJOR as u8];

        // Act
        let result = codec.decode(&truncated);

        // Assert
        assert_eq!(result, Err(EnvelopeError::Truncated));
    }
}
