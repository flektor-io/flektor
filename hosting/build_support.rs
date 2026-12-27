use std::collections::BTreeSet as CollectionsBTreeSet;
use serde::Deserialize;
use std::{env, fs, path::PathBuf};

#[derive(Debug, Deserialize)]
struct AbiDescriptor {
    version: String,
    envelope: EnvelopeDescriptor,
    #[serde(default)]
    #[serde(rename = "notifyFields")]
    notify_fields: Vec<FieldDescriptor>,
    primitives: Vec<PrimitiveDescriptor>,
}

#[derive(Debug, Deserialize)]
struct EnvelopeDescriptor {
    #[serde(rename = "abiMajor")]
    abi_major: u16,
    #[serde(rename = "abiMinor")]
    abi_minor: u16,
    #[serde(rename = "envelopeVersion")]
    envelope_version: u16,
    #[serde(rename = "maxFields")]
    max_fields: usize,
    kinds: Kinds,
}

#[derive(Debug, Deserialize)]
struct Kinds {
    unit: u8,
    #[serde(rename = "bool")]
    bool_kind: u8,
    i64: u8,
    f64: u8,
    utf8: u8,
    bytes: u8,
    json: u8,
}

#[derive(Debug, Deserialize)]
struct PrimitiveDescriptor {
    id: u16,
    name: String,
    since: Version,
    fields: Vec<FieldDescriptor>,
}

#[derive(Debug, Deserialize)]
struct FieldDescriptor {
    tag: u16,
    kind: String,
    required: bool,
    name: String,
}

#[derive(Debug, Deserialize)]
struct Version {
    major: u16,
    minor: u16,
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: manifest dir; OUT_DIR; write generated ABI catalog."
)]
pub fn generate() {
    let manifest_dir = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("manifest dir"));
    let source = [
        manifest_dir.join("code-contracts/sdk-abi.json"),
        manifest_dir.join("../contracts/1.0.0/sdk-abi.json"),
    ]
    .into_iter()
    .find(|path| path.exists())
    .unwrap_or_else(|| manifest_dir.join("contracts/1.0.0/sdk-abi.json"));
    println!("cargo:rerun-if-changed={}", source.display());
    let descriptor: AbiDescriptor = serde_json::from_slice(
        &fs::read(&source).unwrap_or_else(|error| panic!("{}: {error}", source.display())),
    )
    .unwrap_or_else(|error| panic!("{}: invalid ABI descriptor: {error}", source.display()));
    validate(&descriptor);

    let mut generated =
        String::from("// @generated from contracts/1.0.0/sdk-abi.json; do not edit manually.\n");
    generated.push_str(&format!(
        "pub const ABI_MAJOR: u16 = {};\npub const ABI_MINOR: u16 = {};\npub const ENVELOPE_VERSION: u16 = {};\npub const MAX_ENVELOPE_COUNT: usize = {};\npub const ABI_VERSION_STRING: &str = \"flektor-sdk-shared-core-v{}\";\n",
        descriptor.envelope.abi_major,
        descriptor.envelope.abi_minor,
        descriptor.envelope.envelope_version,
        descriptor.envelope.max_fields,
        descriptor.envelope.abi_major,
    ));
    generated.push_str(&format!(
        "pub const ABI_DESCRIPTOR_VERSION: &str = \"{}\";\n",
        descriptor.version
    ));
    generated.push_str(&format!(
        "pub const KIND_UNIT: u8 = {};\npub const KIND_BOOL: u8 = {};\npub const KIND_I64: u8 = {};\npub const KIND_F64: u8 = {};\npub const KIND_UTF8: u8 = {};\npub const KIND_BYTES: u8 = {};\npub const KIND_JSON: u8 = {};\n",
        descriptor.envelope.kinds.unit,
        descriptor.envelope.kinds.bool_kind,
        descriptor.envelope.kinds.i64,
        descriptor.envelope.kinds.f64,
        descriptor.envelope.kinds.utf8,
        descriptor.envelope.kinds.bytes,
        descriptor.envelope.kinds.json,
    ));

    for primitive in &descriptor.primitives {
        generated.push_str(&format!(
            "pub const PRIMITIVE_{}: u16 = {};\n",
            identifier(&primitive.name),
            primitive.id
        ));
    }
    for primitive in &descriptor.primitives {
        let name = identifier(&primitive.name);
        generated.push_str(&format!("static FIELDS_{name}: &[FieldSpec] = &[\n"));
        for field in &primitive.fields {
            generated.push_str(&format!(
                "    FieldSpec {{ tag: {}, kind: EnvelopeKind::{}, required: {}, name: \"{}\" }},\n",
                field.tag,
                kind_variant(&field.kind),
                field.required,
                field.name.replace('"', "\\\""),
            ));
        }
        generated.push_str("];\n");
    }
    generated.push_str(&format!(
        "pub static NOTIFY_FIELDS: [FieldSpec; {}] = [\n",
        descriptor.notify_fields.len()
    ));
    for field in &descriptor.notify_fields {
        generated.push_str(&format!(
            "    FieldSpec {{ tag: {}, kind: EnvelopeKind::{}, required: {}, name: \"{}\" }},\n",
            field.tag,
            kind_variant(&field.kind),
            field.required,
            field.name.replace('"', "\\\""),
        ));
    }
    generated.push_str("];\n");
    generated.push_str("pub static PRIMITIVES: &[PrimitiveSpec] = &[\n");
    for primitive in &descriptor.primitives {
        generated.push_str(&format!(
            "    PrimitiveSpec {{ id: PRIMITIVE_{}, name: \"{}\", since: ({}, {}), fields: FIELDS_{} }},\n",
            identifier(&primitive.name),
            primitive.name,
            primitive.since.major,
            primitive.since.minor,
            identifier(&primitive.name),
        ));
    }
    generated.push_str("];\n\n");
    generated.push_str(
        "pub fn primitive_by_id(id: u16) -> Option<&'static PrimitiveSpec> {\n    PRIMITIVES.iter().find(|spec| spec.id == id)\n}\n\npub fn primitive_by_name(name: &str) -> Option<&'static PrimitiveSpec> {\n    PRIMITIVES.iter().find(|spec| spec.name == name)\n}\n",
    );

    let output = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR"));
    fs::write(output.join("abi_catalog.rs"), generated).expect("write generated ABI catalog");
}

fn validate(descriptor: &AbiDescriptor) {
    assert_eq!(
        descriptor.version, "1.0.0",
        "unsupported ABI descriptor version"
    );
    assert_eq!(descriptor.envelope.abi_major, 1, "unsupported ABI major");
    assert_eq!(
        descriptor.envelope.envelope_version, 1,
        "unsupported envelope version"
    );
    assert!(descriptor.envelope.max_fields > 0, "ABI must allow fields");
    let kind_values = [
        descriptor.envelope.kinds.unit,
        descriptor.envelope.kinds.bool_kind,
        descriptor.envelope.kinds.i64,
        descriptor.envelope.kinds.f64,
        descriptor.envelope.kinds.utf8,
        descriptor.envelope.kinds.bytes,
        descriptor.envelope.kinds.json,
    ];
    assert!(
        kind_values.iter().all(|kind| *kind < 7)
            && kind_values
                .iter()
                .copied()
                .collect::<CollectionsBTreeSet<_>>()
                .len()
                == kind_values.len(),
        "ABI kind tags must be unique values from 0 through 6"
    );
    let mut ids = CollectionsBTreeSet::new();
    let mut names = CollectionsBTreeSet::new();
    let mut identifiers = CollectionsBTreeSet::new();
    assert!(
        !descriptor.notify_fields.is_empty(),
        "notify field descriptor is empty"
    );
    validate_fields(&descriptor.notify_fields, descriptor.envelope.max_fields);
    for primitive in &descriptor.primitives {
        assert!(ids.insert(primitive.id), "duplicate ABI primitive id");
        assert!(
            names.insert(&primitive.name),
            "duplicate ABI primitive name"
        );
        assert!(
            identifiers.insert(identifier(&primitive.name)),
            "ABI primitive names collide after normalization"
        );
        assert!(
            !primitive.name.trim().is_empty(),
            "ABI primitive name is empty"
        );
        validate_fields(&primitive.fields, descriptor.envelope.max_fields);
    }
}

fn validate_fields(fields: &[FieldDescriptor], maximum: usize) {
    assert!(fields.len() <= maximum);
    let mut tags = CollectionsBTreeSet::new();
    for field in fields {
        assert!(tags.insert(field.tag), "duplicate ABI field tag");
        assert!(!field.name.trim().is_empty(), "ABI field name is empty");
        assert!(matches!(
            field.kind.as_str(),
            "unit" | "bool" | "i64" | "f64" | "utf8" | "bytes" | "json"
        ));
    }
}

fn identifier(name: &str) -> String {
    let mut output = String::new();
    let mut previous_is_lower = false;
    for character in name.chars() {
        if character.is_ascii_alphanumeric() {
            if character.is_ascii_uppercase() && previous_is_lower {
                output.push('_');
            }
            output.push(character.to_ascii_uppercase());
            previous_is_lower = character.is_ascii_lowercase();
        } else {
            output.push('_');
            previous_is_lower = false;
        }
    }
    output
}

fn kind_variant(kind: &str) -> &'static str {
    match kind {
        "unit" => "Unit",
        "bool" => "Bool",
        "i64" => "I64",
        "f64" => "F64",
        "utf8" => "Utf8",
        "bytes" => "Bytes",
        "json" => "Json",
        other => panic!("unsupported ABI field kind: {other}"),
    }
}
