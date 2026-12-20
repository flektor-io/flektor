use super::{
    DecoderCursor, LagPolicy, PgOutputChange, PgOutputDecoder, PostgresCdcProfile,
    PostgresConnectionProfile, PostgresDataPlaneSettings, PostgresIdentifier, PostgresSqlDataPlane,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn profile(dsn_secret_handle: &str) -> PostgresConnectionProfile {
    PostgresConnectionProfile {
        dsn_secret_handle: dsn_secret_handle.into(),
        ..Default::default()
    }
}

fn settings(dsn_secret_handle: &str) -> PostgresDataPlaneSettings {
    PostgresDataPlaneSettings {
        connection_profiles: BTreeMap::from([("source".into(), profile(dsn_secret_handle))]),
        cdc_profiles: BTreeMap::new(),
    }
}

fn u16_bytes(value: u16, output: &mut Vec<u8>) {
    output.extend_from_slice(&value.to_be_bytes());
}

fn u32_bytes(value: u32, output: &mut Vec<u8>) {
    output.extend_from_slice(&value.to_be_bytes());
}

fn u64_bytes(value: u64, output: &mut Vec<u8>) {
    output.extend_from_slice(&value.to_be_bytes());
}

fn i32_bytes(value: i32, output: &mut Vec<u8>) {
    output.extend_from_slice(&value.to_be_bytes());
}

fn i64_bytes(value: i64, output: &mut Vec<u8>) {
    output.extend_from_slice(&value.to_be_bytes());
}

fn cstring(value: &str, output: &mut Vec<u8>) {
    output.extend_from_slice(value.as_bytes());
    output.push(0);
}

fn tuple(value: &str, output: &mut Vec<u8>) {
    u16_bytes(1, output);
    output.push(b't');
    u32_bytes(value.len() as u32, output);
    output.extend_from_slice(value.as_bytes());
}

fn relation_message() -> Vec<u8> {
    let mut message = vec![b'R'];
    u32_bytes(42, &mut message);
    cstring("public", &mut message);
    cstring("orders", &mut message);
    message.push(b'd');
    u16_bytes(1, &mut message);
    message.push(0);
    cstring("id", &mut message);
    u32_bytes(23, &mut message);
    i32_bytes(-1, &mut message);
    message
}

fn typed_relation_message(type_oids: &[u32]) -> Vec<u8> {
    let mut message = vec![b'R'];
    u32_bytes(43, &mut message);
    cstring("public", &mut message);
    cstring("typed_values", &mut message);
    message.push(b'd');
    u16_bytes(type_oids.len() as u16, &mut message);
    for (index, type_oid) in type_oids.iter().enumerate() {
        message.push(0);
        cstring(&format!("value_{index}"), &mut message);
        u32_bytes(*type_oid, &mut message);
        i32_bytes(-1, &mut message);
    }
    message
}

fn insert_message(relation_id: u32, values: &[(u8, &[u8])]) -> Vec<u8> {
    let mut message = vec![b'I'];
    u32_bytes(relation_id, &mut message);
    message.push(b'N');
    u16_bytes(values.len() as u16, &mut message);
    for (kind, value) in values {
        message.push(*kind);
        if *kind == b't' {
            u32_bytes(value.len() as u32, &mut message);
            message.extend_from_slice(value);
        }
    }
    message
}

fn begin_message() -> Vec<u8> {
    let mut message = vec![b'B'];
    u64_bytes(100, &mut message);
    i64_bytes(1_000_000, &mut message);
    u32_bytes(9, &mut message);
    message
}

fn commit_message() -> Vec<u8> {
    let mut message = vec![b'C', 0];
    u64_bytes(110, &mut message);
    u64_bytes(120, &mut message);
    i64_bytes(1_000_000, &mut message);
    message
}

#[test]
fn settings_require_secret_handles_and_validate_cdc_bounds() {
    // Arrange
    let valid = settings("@secret.PG_SOURCE");
    let literal = settings("postgres://user:password@db.example/orders");

    // Act
    let valid_result = valid.validate();
    let literal_result = literal.validate();

    // Assert
    assert!(valid_result.is_ok());
    assert!(literal_result.is_err());
}

#[test]
fn settings_reject_empty_profiles_and_invalid_connection_bounds() {
    // Arrange
    let empty = PostgresDataPlaneSettings {
        connection_profiles: BTreeMap::new(),
        cdc_profiles: BTreeMap::new(),
    };
    let mut invalid = settings("@secret.PG_SOURCE");
    invalid
        .connection_profiles
        .get_mut("source")
        .expect("source profile")
        .max_connections = 0;
    let mut invalid_cdc = settings("@secret.PG_SOURCE");
    invalid_cdc.cdc_profiles.insert(
        "source".into(),
        PostgresCdcProfile {
            slot_name: "invalid;slot".into(),
            publication_name: "publication".into(),
            destination_profile: "source".into(),
            destination_table: "public.target".into(),
            ..Default::default()
        },
    );

    // Act
    let empty_result = empty.validate();
    let invalid_result = invalid.validate();
    let invalid_cdc_result = invalid_cdc.validate();

    // Assert
    assert!(empty_result.is_err());
    assert!(invalid_result.is_err());
    assert!(invalid_cdc_result.is_err());
}

#[test]
fn identifier_paths_quote_each_component_and_reject_sql_fragments() {
    // Arrange
    let valid = PostgresIdentifier::parse("analytics.orders");
    let invalid = PostgresIdentifier::parse("orders; DROP TABLE customers");

    // Act
    let quoted = valid.map(|identifier| identifier.quoted());

    // Assert
    assert_eq!(
        quoted.expect("quoted identifier"),
        "\"analytics\".\"orders\""
    );
    assert!(invalid.is_err());
    assert!(PostgresIdentifier::parse("_valid").is_ok());
    assert!(PostgresIdentifier::parse("schema.a$table").is_ok());
    assert!(PostgresIdentifier::parse("schema.").is_err());
    assert!(PostgresIdentifier::parse("one.two.three").is_err());
}

#[test]
fn pgoutput_decoder_reads_all_supported_change_kinds_and_commit_time() {
    // Arrange
    let mut insert = vec![b'I'];
    u32_bytes(42, &mut insert);
    insert.push(b'N');
    tuple("1", &mut insert);
    let mut update = vec![b'U'];
    u32_bytes(42, &mut update);
    update.push(b'K');
    tuple("1", &mut update);
    update.push(b'N');
    tuple("2", &mut update);
    let mut delete = vec![b'D'];
    u32_bytes(42, &mut delete);
    delete.push(b'O');
    tuple("2", &mut delete);
    let mut truncate = vec![b'T'];
    u32_bytes(1, &mut truncate);
    truncate.push(0x03);
    u32_bytes(42, &mut truncate);
    let messages = vec![
        begin_message(),
        relation_message(),
        insert,
        update,
        delete,
        truncate,
        commit_message(),
    ];
    let mut decoder = PgOutputDecoder::new(1024);

    // Act
    let changes = decoder.decode_window(&messages).expect("decode window");
    let schema_fingerprint = decoder.schema_fingerprint().expect("schema digest");

    // Assert
    assert!(matches!(changes[0], PgOutputChange::Insert { .. }));
    assert!(matches!(changes[1], PgOutputChange::Update { .. }));
    assert!(matches!(changes[2], PgOutputChange::Delete { .. }));
    assert!(matches!(changes[3], PgOutputChange::Truncate { .. }));
    assert_eq!(changes.len(), 4);
    let serialized = changes
        .iter()
        .map(|change| change.as_json(&BTreeMap::new())["operation"].clone())
        .collect::<Vec<_>>();
    assert_eq!(
        serialized,
        vec!["insert", "update", "delete", "truncate"]
            .into_iter()
            .map(Value::from)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        decoder.latest_commit_at().expect("commit time").timestamp(),
        946_684_801
    );
    assert!(schema_fingerprint.starts_with("sha256:"));
}

#[test]
fn pgoutput_decoder_normalizes_supported_postgres_text_types() {
    // Arrange
    let types = [16, 20, 23, 700, 701, 114, 3802, 999, 25, 25];
    let values: [(u8, &[u8]); 10] = [
        (b't', b"t"),
        (b't', b"9223372036854775808"),
        (b't', b"12"),
        (b't', b"NaN"),
        (b't', b"2.5"),
        (b't', br#"{"id":1}"#),
        (b't', b"not-json"),
        (b't', b"plain"),
        (b'n', b""),
        (b'u', b""),
    ];
    let messages = vec![
        begin_message(),
        typed_relation_message(&types),
        insert_message(43, &values),
        commit_message(),
    ];
    let mut decoder = PgOutputDecoder::new(1024);

    // Act
    let changes = decoder
        .decode_window(&messages)
        .expect("decode typed values");

    // Assert
    let PgOutputChange::Insert { new_tuple, .. } = &changes[0] else {
        panic!("expected an insert");
    };
    assert_eq!(new_tuple[0]["value"], json!(true));
    assert_eq!(new_tuple[1]["value"], json!("9223372036854775808"));
    assert_eq!(new_tuple[2]["value"], json!(12));
    assert_eq!(new_tuple[3]["value"], json!("NaN"));
    assert_eq!(new_tuple[4]["value"], json!(2.5));
    assert_eq!(new_tuple[5]["value"], json!({"id": 1}));
    assert_eq!(new_tuple[6]["value"], json!("not-json"));
    assert_eq!(new_tuple[7]["value"], json!("plain"));
    assert_eq!(new_tuple[8]["value"], Value::Null);
    assert_eq!(new_tuple[9]["value"], json!({"unchangedToast": true}));
}

#[test]
fn decoder_cursor_rejects_overflow_truncation_and_invalid_strings() {
    // Arrange
    let mut overflow = DecoderCursor {
        bytes: &[],
        offset: usize::MAX,
    };
    let mut truncated_u8 = DecoderCursor::new(&[]);
    let mut truncated_u16 = DecoderCursor::new(&[]);
    let mut truncated_u32 = DecoderCursor::new(&[]);
    let mut truncated_u64 = DecoderCursor::new(&[]);
    let mut truncated_i32 = DecoderCursor::new(&[]);
    let mut truncated_i64 = DecoderCursor::new(&[]);
    let mut unterminated = DecoderCursor::new(b"missing-null");
    let mut invalid_utf8 = DecoderCursor::new(&[0xff, 0]);
    let trailing = DecoderCursor::new(b"unread");

    // Act
    let overflow_result = overflow.bytes(1);
    let truncated_results = [
        truncated_u8.u8().map(|_| ()),
        truncated_u16.u16().map(|_| ()),
        truncated_u32.u32().map(|_| ()),
        truncated_u64.u64().map(|_| ()),
        truncated_i32.i32().map(|_| ()),
        truncated_i64.i64().map(|_| ()),
    ];
    let unterminated_result = unterminated.cstring();
    let invalid_utf8_result = invalid_utf8.cstring();
    let trailing_result = trailing.finish();

    // Assert
    assert!(overflow_result.is_err());
    assert!(truncated_results.into_iter().all(|result| result.is_err()));
    assert!(unterminated_result.is_err());
    assert!(invalid_utf8_result.is_err());
    assert!(trailing_result.is_err());
}

#[test]
fn invalid_postgres_commit_timestamps_and_non_object_cdc_rows_are_rejected() {
    // Arrange
    let invalid_timestamp = PgOutputDecoder::postgres_commit_time(i64::MAX);
    let invalid_row = PostgresSqlDataPlane::json_schema_fingerprint(&[json!(null)]);
    let mixed_kinds = PostgresSqlDataPlane::json_schema_fingerprint(&[
        json!({"id": 1, "active": true, "tags": ["new"], "meta": {"source": "cdc"}}),
        json!({"id": "1", "active": null, "tags": "new", "meta": null}),
    ]);

    // Act
    let mixed_kinds = mixed_kinds.expect("mixed CDC columns produce a stable fingerprint");

    // Assert
    assert!(invalid_timestamp.is_err());
    assert!(invalid_row.is_err());
    assert!(mixed_kinds.starts_with("sha256:"));
}

#[test]
fn pgoutput_decoder_rejects_malformed_transaction_and_tuple_shapes() {
    // Arrange
    let mut relation_without_columns = vec![b'R'];
    u32_bytes(43, &mut relation_without_columns);
    cstring("public", &mut relation_without_columns);
    cstring("empty", &mut relation_without_columns);
    relation_without_columns.push(b'd');
    u16_bytes(0, &mut relation_without_columns);

    let mut wrong_insert_marker = vec![b'I'];
    u32_bytes(43, &mut wrong_insert_marker);
    wrong_insert_marker.push(b'K');

    let mut tuple_count_mismatch = vec![b'I'];
    u32_bytes(43, &mut tuple_count_mismatch);
    tuple_count_mismatch.push(b'N');
    u16_bytes(1, &mut tuple_count_mismatch);
    tuple_count_mismatch.push(b'n');

    let mut unknown_tuple_kind = vec![b'I'];
    u32_bytes(42, &mut unknown_tuple_kind);
    unknown_tuple_kind.push(b'N');
    u16_bytes(1, &mut unknown_tuple_kind);
    unknown_tuple_kind.push(b'x');

    let mut invalid_utf8_value = vec![b'I'];
    u32_bytes(42, &mut invalid_utf8_value);
    invalid_utf8_value.push(b'N');
    u16_bytes(1, &mut invalid_utf8_value);
    invalid_utf8_value.push(b't');
    u32_bytes(1, &mut invalid_utf8_value);
    invalid_utf8_value.push(0xff);

    let mut invalid_relation_count = relation_without_columns.clone();
    invalid_relation_count.truncate(1 + 4 + 7 + 6 + 1);
    invalid_relation_count.extend_from_slice(&1665u16.to_be_bytes());

    let mut truncate_flags = vec![b'T'];
    u32_bytes(0, &mut truncate_flags);
    truncate_flags.push(0x80);

    let mut excessive_truncate_count = vec![b'T'];
    u32_bytes(65_536, &mut excessive_truncate_count);

    let nested_begin = begin_message();
    let mut malformed_update = vec![b'U'];
    u32_bytes(42, &mut malformed_update);
    malformed_update.push(b'?');
    let mut malformed_update_new_marker = vec![b'U'];
    u32_bytes(42, &mut malformed_update_new_marker);
    malformed_update_new_marker.push(b'K');
    tuple("1", &mut malformed_update_new_marker);
    malformed_update_new_marker.push(b'?');
    let mut malformed_delete = vec![b'D'];
    u32_bytes(42, &mut malformed_delete);
    malformed_delete.push(b'N');

    let cases = [
        vec![vec![]],
        vec![commit_message()],
        vec![begin_message(), nested_begin.clone()],
        vec![begin_message()],
        vec![wrong_insert_marker],
        vec![
            begin_message(),
            relation_without_columns,
            tuple_count_mismatch,
        ],
        vec![begin_message(), relation_message(), unknown_tuple_kind],
        vec![begin_message(), relation_message(), invalid_utf8_value],
        vec![invalid_relation_count],
        vec![begin_message(), malformed_update],
        vec![
            begin_message(),
            relation_message(),
            malformed_update_new_marker,
        ],
        vec![begin_message(), malformed_delete],
        vec![begin_message(), truncate_flags],
        vec![begin_message(), excessive_truncate_count],
    ];

    // Act
    let rejected = cases
        .into_iter()
        .all(|messages| PgOutputDecoder::new(4096).decode_window(&messages).is_err());
    let mut trailing = begin_message();
    trailing.push(0);
    let trailing_rejected = PgOutputDecoder::new(4096)
        .decode_window(&[trailing])
        .is_err();

    // Assert
    assert!(rejected);
    assert!(trailing_rejected);
}

#[test]
fn pgoutput_decoder_rejects_unknown_truncated_and_oversized_messages() {
    // Arrange
    let mut decoder = PgOutputDecoder::new(2);
    let unknown = vec![vec![b'X']];
    let truncated = vec![vec![b'B', 0]];
    let oversized = vec![vec![b'B', 0, 0]];

    // Act
    let unknown_result = decoder.decode_window(&unknown);
    let truncated_result = decoder.decode_window(&truncated);
    let oversized_result = decoder.decode_window(&oversized);

    // Assert
    assert!(unknown_result.is_err());
    assert!(truncated_result.is_err());
    assert!(oversized_result.is_err());
}

#[test]
fn postgres_lsn_and_commit_timestamps_are_parsed_with_checked_bounds() {
    // Arrange
    let valid_lsn = PgOutputDecoder::lsn_to_u64("16/B374D848");
    let invalid_lsn = PgOutputDecoder::lsn_to_u64("not-a-lsn");
    let commit_time = PgOutputDecoder::postgres_commit_time(0);

    // Act
    let timestamp = commit_time.expect("Postgres epoch");

    // Assert
    assert_eq!(valid_lsn, Some(0x16_B374_D848));
    assert_eq!(invalid_lsn, None);
    assert_eq!(timestamp.timestamp(), 946_684_800);
    assert_eq!(LagPolicy::Warn, LagPolicy::default());
}

#[test]
fn lag_policy_fails_only_after_the_configured_threshold() {
    // Arrange
    let warn = LagPolicy::Warn;
    let fail = LagPolicy::Fail;

    // Act
    let warn_over_limit = warn.exceeded(2_001, 2);
    let fail_at_limit = fail.exceeded(2_000, 2);
    let fail_over_limit = fail.exceeded(2_001, 2);

    // Assert
    assert!(!warn_over_limit);
    assert!(!fail_at_limit);
    assert!(fail_over_limit);
}

#[test]
fn snapshot_rows_have_a_stable_shape_fingerprint() {
    // Arrange
    let first = PostgresSqlDataPlane::json_schema_fingerprint(&[json!({"id": 1, "name": "order"})]);
    let same_shape =
        PostgresSqlDataPlane::json_schema_fingerprint(&[json!({"name": "other", "id": 2})]);
    let different_shape = PostgresSqlDataPlane::json_schema_fingerprint(&[json!({"id": "1"})]);

    // Act
    let first = first.expect("schema");
    let same_shape = same_shape.expect("same schema");
    let different_shape = different_shape.expect("different schema");

    // Assert
    assert_eq!(first, same_shape);
    assert_ne!(first, different_shape);
}
