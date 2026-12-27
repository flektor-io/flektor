use super::FieldSpec;
use crate::code::shared_core::envelope::{
    ABI_MAJOR, ABI_MINOR, ABI_VERSION_STRING, ENVELOPE_VERSION, Envelope, EnvelopeCodec,
    EnvelopeField, EnvelopeKind, KIND_BOOL, KIND_BYTES, KIND_F64, KIND_I64, KIND_JSON, KIND_UNIT,
    KIND_UTF8, NOTIFY_FIELDS, PRIMITIVE_ATTACH, PRIMITIVE_CALL, PRIMITIVE_END, PRIMITIVE_OUTPUT_OF,
    PRIMITIVE_PROGRESS, PRIMITIVE_RUN, PRIMITIVE_SLEEP, PRIMITIVE_STATE_SET, PRIMITIVES,
};

pub fn descriptor_json() -> String {
    let primitives = PRIMITIVES
        .iter()
        .map(|spec| {
            serde_json::json!({
                "id": spec.id,
                "name": spec.name,
                "since": {"major": spec.since.0, "minor": spec.since.1},
                "fields": spec
                    .fields
                    .iter()
                    .map(field_json)
                    .collect::<Vec<_>>(),
            })
        })
        .collect::<Vec<_>>();
    serde_json::json!({
        "version": ABI_VERSION_STRING,
        "abi": {"major": ABI_MAJOR, "minor": ABI_MINOR},
        "kinds": {
            "unit": KIND_UNIT,
            "bool": KIND_BOOL,
            "i64": KIND_I64,
            "f64": KIND_F64,
            "utf8": KIND_UTF8,
            "bytes": KIND_BYTES,
            "json": KIND_JSON,
        },
        "primitives": primitives,
        "notifyFields": NOTIFY_FIELDS.iter().map(field_json).collect::<Vec<_>>(),
        "envelopeVersion": ENVELOPE_VERSION,
    })
    .to_string()
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: fixture encodes."
)]
pub fn envelope_fixtures() -> Vec<(&'static str, Vec<u8>)> {
    let codec = EnvelopeCodec::new(usize::MAX);
    let fixture = |name: &'static str, envelope: Envelope| -> (&'static str, Vec<u8>) {
        (name, codec.encode(&envelope).expect("fixture encodes"))
    };
    vec![
        fixture(
            "sleep-1000",
            Envelope {
                abi: ABI_MAJOR,
                primitive: PRIMITIVE_SLEEP,
                fields: vec![
                    field(1, EnvelopeKind::I64, 1000i64.to_le_bytes().to_vec()),
                    field(2, EnvelopeKind::Utf8, b"pause".to_vec()),
                ],
            },
        ),
        fixture(
            "state-set",
            Envelope {
                abi: ABI_MAJOR,
                primitive: PRIMITIVE_STATE_SET,
                fields: vec![
                    field(1, EnvelopeKind::Bytes, b"key".to_vec()),
                    field(2, EnvelopeKind::Bytes, b"value".to_vec()),
                    field(3, EnvelopeKind::Utf8, b"text/plain".to_vec()),
                ],
            },
        ),
        fixture(
            "run",
            Envelope {
                abi: ABI_MAJOR,
                primitive: PRIMITIVE_RUN,
                fields: vec![field(1, EnvelopeKind::Utf8, b"side-effect".to_vec())],
            },
        ),
        fixture(
            "call-binary-payload",
            Envelope {
                abi: ABI_MAJOR,
                primitive: PRIMITIVE_CALL,
                fields: vec![
                    field(1, EnvelopeKind::Utf8, b"default".to_vec()),
                    field(2, EnvelopeKind::Utf8, b"checkout".to_vec()),
                    field(3, EnvelopeKind::Utf8, b"1.0.0".to_vec()),
                    field(4, EnvelopeKind::Utf8, b"order-42".to_vec()),
                    field(6, EnvelopeKind::Bytes, vec![0x00, 0x01, 0xff, 0x7f]),
                    field(7, EnvelopeKind::Utf8, b"application/octet-stream".to_vec()),
                    field(9, EnvelopeKind::Utf8, b"staging".to_vec()),
                ],
            },
        ),
        fixture(
            "attach-execution",
            Envelope {
                abi: ABI_MAJOR,
                primitive: PRIMITIVE_ATTACH,
                fields: vec![
                    field(1, EnvelopeKind::Utf8, b"workflow-run".to_vec()),
                    field(2, EnvelopeKind::Utf8, b"run-0".to_vec()),
                ],
            },
        ),
        fixture(
            "output-of-execution",
            Envelope {
                abi: ABI_MAJOR,
                primitive: PRIMITIVE_OUTPUT_OF,
                fields: vec![
                    field(1, EnvelopeKind::Utf8, b"workflow-run".to_vec()),
                    field(2, EnvelopeKind::Utf8, b"run-0".to_vec()),
                ],
            },
        ),
        fixture(
            "end",
            Envelope {
                abi: ABI_MAJOR,
                primitive: PRIMITIVE_END,
                fields: Vec::new(),
            },
        ),
        fixture(
            "progress-awaiting",
            Envelope {
                abi: ABI_MAJOR,
                primitive: PRIMITIVE_PROGRESS,
                fields: vec![field(
                    1,
                    EnvelopeKind::Json,
                    br#"{"future":"completion","id":7}"#.to_vec(),
                )],
            },
        ),
    ]
}

fn field(tag: u16, kind: EnvelopeKind, payload: Vec<u8>) -> EnvelopeField {
    EnvelopeField { tag, kind, payload }
}

fn field_json(field: &FieldSpec) -> serde_json::Value {
    serde_json::json!({
        "tag": field.tag,
        "kind": kind_name(field.kind),
        "required": field.required,
        "name": field.name,
    })
}

fn kind_name(kind: EnvelopeKind) -> &'static str {
    match kind {
        EnvelopeKind::Unit => "unit",
        EnvelopeKind::Bool => "bool",
        EnvelopeKind::I64 => "i64",
        EnvelopeKind::F64 => "f64",
        EnvelopeKind::Utf8 => "utf8",
        EnvelopeKind::Bytes => "bytes",
        EnvelopeKind::Json => "json",
    }
}
