#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::iter;
use std::path::Path;

const LIMITS: &str = include_str!("../../../contracts/1.0.0/limits.json");

struct LimitsDocument {
    values: BTreeMap<String, u64>,
}

impl LimitsDocument {
    fn from_embedded() -> Self {
        let document: serde_json::Value = serde_json::from_str(LIMITS).expect("limits json");
        let entries = document["limits"].as_array().expect("limits");
        let mut values = BTreeMap::new();
        for entry in entries {
            values.insert(
                entry["id"].as_str().expect("limit id").to_owned(),
                entry["value"].as_u64().expect("limit value"),
            );
        }
        Self { values }
    }

    fn get(&self, id: &str) -> u64 {
        *self.values.get(id).expect("limit")
    }
}

const HEADER: &str = include_str!("../include/flektor_loopback_host.h");
const RUST_LIBRARY: &str = include_str!("../src/lib.rs");
const RUST_FFI: &str = include_str!("../src/ffi.rs");
const NATIVE_BRIDGE_ABI: &str = include_str!("../../../contracts/1.0.0/native-bridge-abi.json");
const FEATURE: &str = include_str!("../../../docs/features/33-native-core-bridge.md");

struct BridgeContract {
    header: &'static str,
    library: &'static str,
    ffi: &'static str,
    feature: &'static str,
}

impl BridgeContract {
    fn current() -> Self {
        Self {
            header: HEADER,
            library: RUST_LIBRARY,
            ffi: RUST_FFI,
            feature: FEATURE,
        }
    }

    fn numeric_constant(&self, name: &str) -> Option<u64> {
        let declaration = self
            .library
            .lines()
            .find(|line| line.trim_start().contains(&format!("const {name}:")))?;
        let expression = declaration.split_once('=')?.1.trim().trim_end_matches(';');
        expression.split('*').try_fold(1_u64, |product, term| {
            product.checked_mul(term.trim().replace('_', "").parse().ok()?)
        })
    }

    fn status_codes(&self) -> Vec<u64> {
        let mut codes = self
            .library
            .lines()
            .filter_map(|line| {
                let declaration = line.trim_start().strip_prefix("const STATUS_")?;
                let value = declaration.split_once('=')?.1.trim().trim_end_matches(';');
                value.parse().ok()
            })
            .collect::<Vec<_>>();
        codes.sort_unstable();
        codes
    }

    fn header_status_codes(&self) -> Vec<u64> {
        self.numbers_after("Status codes:")
    }

    fn feature_status_codes(&self) -> Vec<u64> {
        self.paragraph_containing("**Statuses**:")
            .map(|paragraph| {
                let statuses = paragraph
                    .split_once("**Statuses**:")
                    .map(|(_, statuses)| statuses)
                    .unwrap_or_default();
                let statuses = statuses
                    .split_once(". ")
                    .map_or(statuses, |(statuses, _)| statuses);
                Self::numbers_after_text(statuses, "")
            })
            .unwrap_or_default()
    }

    fn numbers_after(&self, marker: &str) -> Vec<u64> {
        let text = self
            .header
            .split_once(marker)
            .map(|(_, text)| text)
            .unwrap_or_default();
        let comment = text.split_once("*/").map_or(text, |(comment, _)| comment);
        let sentence = comment.split_once(". ").map_or(comment, |(first, _)| first);
        Self::numbers_after_text(sentence, "")
    }

    fn exported_functions(&self) -> BTreeSet<String> {
        rust_export_signatures(self.ffi).into_keys().collect()
    }

    fn header_functions(&self) -> BTreeMap<String, String> {
        header_export_signatures(self.header)
    }

    fn native_abi_functions(&self) -> BTreeMap<String, String> {
        let document: serde_json::Value =
            serde_json::from_str(NATIVE_BRIDGE_ABI).expect("native bridge ABI JSON");
        document["symbols"]
            .as_array()
            .expect("native bridge ABI symbols")
            .iter()
            .map(|symbol| {
                (
                    symbol["name"].as_str().expect("symbol name").to_owned(),
                    symbol["signature"]
                        .as_str()
                        .expect("symbol signature")
                        .to_owned(),
                )
            })
            .collect()
    }

    fn native_abi_buffer_fields(&self) -> Vec<(String, String)> {
        let document: serde_json::Value =
            serde_json::from_str(NATIVE_BRIDGE_ABI).expect("native bridge ABI JSON");
        document["types"]
            .as_array()
            .expect("native bridge ABI types")
            .iter()
            .find(|entry| entry["name"] == "FlektorLoopbackBuffer")
            .expect("buffer type")["fields"]
            .as_array()
            .expect("buffer fields")
            .iter()
            .map(|field| {
                (
                    field["name"].as_str().expect("field name").to_owned(),
                    field["type"].as_str().expect("field type").to_owned(),
                )
            })
            .collect()
    }

    fn header_buffer_fields(&self) -> Vec<(String, String)> {
        let body = self
            .header
            .split_once("typedef struct FlektorLoopbackBuffer {")
            .and_then(|(_, remainder)| remainder.split_once("} FlektorLoopbackBuffer;"))
            .map(|(body, _)| body)
            .expect("buffer struct in C header");
        body.lines()
            .filter_map(|line| c_field(line.trim().trim_end_matches(';')))
            .collect()
    }

    fn rust_buffer_fields(&self) -> Vec<(String, String)> {
        let body = self
            .ffi
            .split_once("pub struct FlektorLoopbackBuffer {")
            .and_then(|(_, remainder)| remainder.split_once("\n}"))
            .map(|(body, _)| body)
            .expect("buffer struct in Rust FFI");
        body.lines()
            .filter_map(|line| {
                let line = line.trim().strip_prefix("pub ")?;
                let (name, ty) = line.split_once(':')?;
                Some((
                    name.trim().to_owned(),
                    rust_type_as_c(ty.trim().trim_end_matches(','))?,
                ))
            })
            .collect()
    }

    fn has_documented_limit(&self, limit: &str) -> bool {
        self.feature
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .contains(limit)
    }

    fn paragraph_containing(&self, marker: &str) -> Option<&str> {
        self.feature
            .split("\n\n")
            .find(|paragraph| paragraph.contains(marker))
    }

    fn code_sources_contain_bridge_symbols(&self) -> bool {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../hosting/src/code");
        Self::rust_sources_contain(&root, "flektor_loopback_host_")
    }

    fn rust_sources_contain(root: &Path, needle: &str) -> bool {
        let Ok(entries) = fs::read_dir(root) else {
            return true;
        };
        entries.flatten().any(|entry| {
            let path = entry.path();
            if path.is_dir() {
                Self::rust_sources_contain(&path, needle)
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                fs::read_to_string(path)
                    .map(|source| source.contains(needle))
                    .unwrap_or(true)
            } else {
                false
            }
        })
    }

    fn numbers_after_text(text: &str, marker: &str) -> Vec<u64> {
        text.split_once(marker)
            .map(|(_, remainder)| {
                let mut numbers = Vec::new();
                let mut digits = String::new();
                for character in remainder.chars().chain(iter::once(' ')) {
                    if character.is_ascii_digit() {
                        digits.push(character);
                    } else if !digits.is_empty() {
                        if let Ok(value) = digits.parse() {
                            numbers.push(value);
                        }
                        digits.clear();
                    }
                }
                numbers
            })
            .unwrap_or_default()
    }
}

fn rust_export_signatures(source: &str) -> BTreeMap<String, String> {
    let mut signatures = BTreeMap::new();
    let marker = "extern \"C\" fn ";
    let mut remainder = source;
    while let Some((before_marker, after_marker)) = remainder.split_once(marker) {
        let function_start = before_marker.rfind('\n').map_or(0, |index| index + 1);
        let has_export_attribute = before_marker[..function_start]
            .lines()
            .rev()
            .find(|line| !line.trim().is_empty())
            .is_some_and(|line| line.trim() == "#[unsafe(no_mangle)]");
        let header_end = after_marker.find('{').unwrap_or(after_marker.len());
        let declaration = &after_marker[..header_end];
        remainder = &after_marker[header_end..];
        if !has_export_attribute {
            continue;
        }
        let Some((name, arguments_and_return)) = declaration.split_once('(') else {
            continue;
        };
        let name = name.split_whitespace().last().unwrap_or_default();
        if !name.starts_with("flektor_loopback_host_")
            && !name.starts_with("flektor_loopback_process_host_")
            && !name.starts_with("flektor_loopback_test_session_")
        {
            continue;
        }
        let Some((arguments, return_part)) = arguments_and_return.split_once(')') else {
            continue;
        };
        let return_type = return_part
            .trim()
            .strip_prefix("->")
            .map(str::trim)
            .unwrap_or("()");
        let return_type = rust_type_as_c(return_type).unwrap_or_else(|| "<unknown>".to_owned());
        let arguments = arguments
            .split(',')
            .filter_map(|argument| {
                let argument = argument.trim();
                if argument.is_empty() {
                    return None;
                }
                let (_, ty) = argument.split_once(':')?;
                Some(rust_type_as_c(ty.trim()).unwrap_or_else(|| "<unknown>".to_owned()))
            })
            .collect::<Vec<_>>();
        let parameters = if arguments.is_empty() {
            "void".to_owned()
        } else {
            arguments.join(", ")
        };
        signatures.insert(name.to_owned(), format!("{return_type}({parameters})"));
    }
    signatures
}

fn header_export_signatures(source: &str) -> BTreeMap<String, String> {
    let mut signatures = BTreeMap::new();
    let mut declaration = String::new();
    for line in source.lines() {
        let line = line.trim();
        if line.starts_with("uint32_t flektor_loopback_host_")
            || line.starts_with("int32_t flektor_loopback_host_")
            || line.starts_with("int32_t flektor_loopback_process_host_")
            || line.starts_with("void flektor_loopback_host_")
            || line.starts_with("int32_t flektor_loopback_test_session_")
            || line.starts_with("void flektor_loopback_test_session_")
        {
            declaration.clear();
            declaration.push_str(line);
        } else if !declaration.is_empty() {
            declaration.push(' ');
            declaration.push_str(line);
        }
        if !declaration.is_empty() && declaration.contains(';') {
            if let Some((return_and_name, arguments_and_end)) = declaration.split_once('(')
                && let Some((arguments, _)) = arguments_and_end.split_once(')')
            {
                let mut prefix = return_and_name.split_whitespace().collect::<Vec<_>>();
                let name = prefix.pop().unwrap_or_default();
                if name.starts_with("flektor_loopback_host_")
                    || name.starts_with("flektor_loopback_process_host_")
                    || name.starts_with("flektor_loopback_test_session_")
                {
                    let return_type = prefix.join(" ");
                    let parameters = if arguments.trim() == "void" || arguments.trim().is_empty() {
                        "void".to_owned()
                    } else {
                        arguments
                            .split(',')
                            .filter_map(|argument| c_field(argument.trim()).map(|(_, ty)| ty))
                            .collect::<Vec<_>>()
                            .join(", ")
                    };
                    signatures.insert(
                        name.to_owned(),
                        format!("{}({parameters})", normalize_c_type(&return_type)),
                    );
                }
            }
            declaration.clear();
        }
    }
    signatures
}

fn c_field(declaration: &str) -> Option<(String, String)> {
    let declaration = declaration.trim().trim_end_matches(';').trim();
    let bytes = declaration.as_bytes();
    let mut name_start = bytes.len();
    while name_start > 0
        && (bytes[name_start - 1].is_ascii_alphanumeric() || bytes[name_start - 1] == b'_')
    {
        name_start -= 1;
    }
    if name_start == bytes.len() {
        return None;
    }
    let name = declaration[name_start..].trim();
    let ty = declaration[..name_start].trim();
    if name.is_empty() || ty.is_empty() {
        return None;
    }
    Some((name.to_owned(), normalize_c_type(ty)))
}

fn normalize_c_type(raw: &str) -> String {
    let raw = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    let pointer_count = raw.chars().filter(|character| *character == '*').count();
    if pointer_count == 0 {
        raw
    } else {
        let base = raw.split('*').next().unwrap_or_default().trim();
        format!("{base} {}", "*".repeat(pointer_count))
    }
}

fn rust_type_as_c(raw: &str) -> Option<String> {
    match raw.trim().replace(' ', "").as_str() {
        "()" => Some("void".to_owned()),
        "u8" => Some("uint8_t".to_owned()),
        "u32" => Some("uint32_t".to_owned()),
        "u64" => Some("uint64_t".to_owned()),
        "i32" => Some("int32_t".to_owned()),
        "usize" => Some("size_t".to_owned()),
        "*constu8" => Some("const uint8_t *".to_owned()),
        "*mutu8" => Some("uint8_t *".to_owned()),
        "*constFlektorLoopbackHost" => Some("const FlektorLoopbackHost *".to_owned()),
        "*mutFlektorLoopbackBuffer" => Some("FlektorLoopbackBuffer *".to_owned()),
        "*mutFlektorLoopbackHost" => Some("FlektorLoopbackHost *".to_owned()),
        "*mut*mutFlektorLoopbackHost" => Some("FlektorLoopbackHost **".to_owned()),
        "*constFlektorTestSession" => Some("const FlektorTestSession *".to_owned()),
        "*mutFlektorTestSession" => Some("FlektorTestSession *".to_owned()),
        "*mut*mutFlektorTestSession" => Some("FlektorTestSession **".to_owned()),
        _ => None,
    }
}

#[test]
fn abi_version_matches_header_and_feature_document() {
    // Arrange
    let contract = BridgeContract::current();
    let limits = LimitsDocument::from_embedded();
    let source_version = contract.numeric_constant("FLEKTOR_LOOPBACK_HOST_ABI_VERSION");
    let source_minor = contract.numeric_constant("FLEKTOR_LOOPBACK_HOST_ABI_MINOR");
    let abi_component: serde_json::Value =
        serde_json::from_str(NATIVE_BRIDGE_ABI).expect("native bridge ABI JSON");

    // Act
    let header_version = contract.numbers_after("ABI major version (");
    let feature_version =
        BridgeContract::numbers_after_text(contract.feature, "ABI major version (");

    // Assert
    assert_eq!(source_version, Some(limits.get("bridge.abiMajor")));
    assert_eq!(header_version.first(), source_version.as_ref());
    assert_eq!(feature_version.first(), source_version.as_ref());
    assert_eq!(source_minor, abi_component["abiMinor"].as_u64());
    assert_eq!(source_version, abi_component["abiMajor"].as_u64());
    assert_eq!(Some(limits.get("bridge.abiMinor")), source_minor);
}

#[test]
fn status_codes_match_header_and_feature_document() {
    // Arrange
    let contract = BridgeContract::current();
    let limits = LimitsDocument::from_embedded();
    let shared = vec![
        limits.get("bridge.status.ok"),
        limits.get("bridge.status.invalidArgument"),
        limits.get("bridge.status.startFailed"),
        limits.get("bridge.status.stopFailed"),
        limits.get("bridge.status.panic"),
        limits.get("bridge.status.timeout"),
    ];

    // Act
    let source_codes = contract.status_codes();
    let header_codes = contract.header_status_codes();
    let feature_codes = contract.feature_status_codes();

    // Assert
    assert_eq!(source_codes, shared);
    assert_eq!(header_codes, source_codes);
    assert_eq!(feature_codes, source_codes);
}

#[test]
fn limits_match_feature_document() {
    // Arrange
    let contract = BridgeContract::current();
    let limits = LimitsDocument::from_embedded();

    // Act
    let options_limit = contract.numeric_constant("MAX_OPTIONS_BYTES");
    let default_stop_limit = contract.numeric_constant("DEFAULT_STOP_DEADLINE_MS");
    let max_stop_limit = contract.numeric_constant("MAX_STOP_DEADLINE_MS");

    // Assert
    assert_eq!(options_limit, Some(limits.get("loopback.maxOptionsBytes")));
    assert_eq!(
        default_stop_limit,
        Some(limits.get("loopback.defaultStopDeadlineMs"))
    );
    assert_eq!(
        max_stop_limit,
        Some(limits.get("loopback.maxStopDeadlineMs"))
    );
    assert!(contract.has_documented_limit("64 KiB"));
    assert!(contract.has_documented_limit("30,000"));
    assert!(contract.has_documented_limit("300,000"));
}

#[test]
fn exported_functions_match_the_canonical_header() {
    // Arrange
    let contract = BridgeContract::current();

    // Act
    let exported = contract.exported_functions();
    let declared = contract.header_functions();
    let registered = contract.native_abi_functions();

    // Assert
    assert_eq!(exported, declared.keys().cloned().collect());
    assert_eq!(rust_export_signatures(contract.ffi), declared);
    assert_eq!(declared, registered);
}

#[test]
fn native_bridge_signature_gate_detects_a_changed_export() {
    let changed = RUST_FFI.replace("options_len: usize", "options_len: u64");

    assert_ne!(
        rust_export_signatures(&changed),
        header_export_signatures(HEADER)
    );
}

#[test]
fn native_bridge_signature_gate_detects_a_changed_header() {
    let changed = HEADER.replace("size_t options_len", "uint64_t options_len");

    assert_ne!(
        header_export_signatures(&changed),
        rust_export_signatures(RUST_FFI)
    );
}

#[test]
fn native_bridge_signature_gate_detects_an_added_export() {
    let changed = format!(
        "{RUST_FFI}\n#[unsafe(no_mangle)]\npub extern \"C\" fn flektor_loopback_host_compat_probe() {{}}\n"
    );

    assert_ne!(
        rust_export_signatures(&changed),
        header_export_signatures(HEADER)
    );
}

#[test]
fn native_bridge_signature_gate_detects_a_missing_export_attribute() {
    let normalized_ffi = RUST_FFI.replace("\r\n", "\n");
    let changed = normalized_ffi.replacen(
        "#[unsafe(no_mangle)]\npub extern \"C\" fn flektor_loopback_host_abi_version",
        "pub extern \"C\" fn flektor_loopback_host_abi_version",
        1,
    );

    assert_ne!(
        rust_export_signatures(&changed),
        header_export_signatures(HEADER)
    );
}

#[test]
fn native_bridge_buffer_layout_matches_header_and_component() {
    let contract = BridgeContract::current();
    let rust_fields = contract.rust_buffer_fields();
    let header_fields = contract.header_buffer_fields();
    let registered_fields = contract.native_abi_buffer_fields();

    assert_eq!(rust_fields, header_fields);
    assert_eq!(header_fields, registered_fields);
    assert_eq!(
        header_fields[0],
        ("data".to_owned(), "uint8_t *".to_owned())
    );
    assert_eq!(header_fields[1], ("len".to_owned(), "size_t".to_owned()));
}

#[test]
fn native_bridge_c_declarator_parser_keeps_pointer_stars() {
    assert_eq!(
        c_field("uint8_t *data"),
        Some(("data".to_owned(), "uint8_t *".to_owned()))
    );
    assert_eq!(
        c_field("FlektorLoopbackBuffer *out_info"),
        Some(("out_info".to_owned(), "FlektorLoopbackBuffer *".to_owned(),))
    );
    assert_eq!(
        c_field("FlektorLoopbackHost **out_host"),
        Some(("out_host".to_owned(), "FlektorLoopbackHost **".to_owned(),))
    );
}

#[test]
fn bridge_symbols_do_not_leak_into_code_sources() {
    // Arrange
    let contract = BridgeContract::current();

    // Act
    let bridge_mentions_code_abi = contract.ffi.contains("flektor_c_abi");
    let code_sources_contain_bridge_symbols = contract.code_sources_contain_bridge_symbols();

    // Assert
    assert!(!bridge_mentions_code_abi);
    assert!(!code_sources_contain_bridge_symbols);
}
