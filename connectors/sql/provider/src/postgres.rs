use std::collections::BTreeMap;
use std::fmt::Write;
use std::net::IpAddr;
use std::time::Instant;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use flektor_plugin_sdk::{DataErrorClass, OperatorError};
use serde_json::{Map, Value, json, to_string};
use sqlx::error::DatabaseError;
use sqlx::postgres::{
    PgArguments, PgConnectOptions, PgQueryResult, PgRow, PgSslMode, PgValueRef, Postgres,
    types::PgInterval,
};
use sqlx::types::Json as SqlJson;
use sqlx::{
    Arguments, Column, Connection, Error as SqlxError, PgConnection, Row, Transaction, TypeInfo,
    ValueRef, query, query_scalar,
};

use crate::provider_sql::config::{DatabaseConfig, SqlDriver};
use crate::provider_sql::engine::{
    BoundValue, MAX_BYTES, SqlDialect, SqlEngine, SqlNameByte, SqlParameterValue, SqlResultRow,
};

pub type PostgresSqlProvider = SqlEngine<PostgresDialect>;

pub struct PostgresDialect;

impl BoundValue {
    fn cast(&self) -> &'static str {
        match self {
            Self::Null => "",
            Self::Boolean(_) => "::boolean",
            Self::Integer(_) => "::bigint",
            Self::Float(_) => "::double precision",
            Self::Decimal(_) => "::numeric",
            Self::Text(_) => "::text",
            Self::Bytes(_) => "::bytea",
            Self::Date(_) => "::date",
            Self::Timestamp(_) => "::timestamp",
            Self::Uuid(_) => "::uuid",
            Self::Time(_) => "::time",
            Self::TimestampTz(_) => "::timestamptz",
            Self::Interval(_) => "::interval",
            Self::Array { element_type, .. } => match element_type.as_str() {
                "boolean" => "::text[]::boolean[]",
                "integer" => "::text[]::bigint[]",
                "float" => "::text[]::double precision[]",
                "decimal" => "::text[]::numeric[]",
                "text" => "::text[]",
                "bytes" => "::text[]::bytea[]",
                "uuid" => "::text[]::uuid[]",
                "date" => "::text[]::date[]",
                "time" => "::text[]::time[]",
                "timestamp" => "::text[]::timestamp[]",
                "timestamp_tz" => "::text[]::timestamptz[]",
                "interval" => "::text[]::interval[]",
                "json" => "::text[]::jsonb[]",
                _ => "",
            },
            Self::Json(_) => "::jsonb",
        }
    }
}

enum SqlLexState {
    Normal,
    Single { backslash_escapes: bool },
    Double,
    LineComment,
    BlockComment(usize),
    DollarQuote(String),
}

impl SqlDialect for PostgresDialect {
    type Database = Postgres;
    type SessionId = i32;

    const URL_SCHEME: &'static str = "postgres";
    const CREDENTIAL_MESSAGE: &'static str = "SQL credentials were rejected";
    const FAILURE_MESSAGE: &'static str = "PostgreSQL operation failed";

    fn serves(driver: &SqlDriver) -> bool {
        matches!(driver, SqlDriver::Postgres)
    }

    fn verified_host(options: &PgConnectOptions) -> Option<(&str, u16)> {
        (options.get_socket().is_none() && matches!(options.get_ssl_mode(), PgSslMode::VerifyFull))
            .then(|| (options.get_host(), options.get_port()))
    }

    fn pin_address(
        options: PgConnectOptions,
        address: IpAddr,
        statement_cache_capacity: usize,
    ) -> PgConnectOptions {
        options
            .hostaddr(address)
            .statement_cache_capacity(statement_cache_capacity)
    }

    async fn session_id(connection: &mut PgConnection) -> Result<i32, SqlxError> {
        query_scalar("SELECT pg_backend_pid()")
            .fetch_one(connection)
            .await
    }

    async fn cancel_statement(
        connection: &mut PgConnection,
        session: i32,
    ) -> Result<(), SqlxError> {
        query("SELECT pg_cancel_backend($1)")
            .bind(session)
            .execute(connection)
            .await?;
        Ok(())
    }

    async fn begin<'c>(
        connection: &'c mut PgConnection,
        config: &DatabaseConfig,
        read_only: bool,
        deadline: Instant,
    ) -> Result<Transaction<'c, Postgres>, SqlxError> {
        let mut transaction = connection.begin().await?;
        for mode in Self::transaction_modes(config, read_only) {
            query(mode).execute(&mut *transaction).await?;
        }
        let remaining_ms = deadline
            .saturating_duration_since(Instant::now())
            .as_millis()
            .max(1);
        query("SELECT set_config('statement_timeout', $1, true)")
            .bind(format!("{remaining_ms}ms"))
            .execute(&mut *transaction)
            .await?;
        Ok(transaction)
    }

    fn bind_statement(
        statement: &str,
        style: &str,
        parameters: &[SqlParameterValue],
    ) -> Result<(String, Vec<usize>), OperatorError> {
        let named = parameters
            .iter()
            .enumerate()
            .map(|(index, parameter)| (parameter.name.as_str(), index))
            .collect::<BTreeMap<_, _>>();
        if named.len() != parameters.len() {
            return Err(DataErrorClass::Conflict.into_operator_error());
        }
        let mut output = String::with_capacity(statement.len());
        let mut bind_indexes = Vec::with_capacity(parameters.len());
        let mut assigned = BTreeMap::<usize, usize>::new();
        let mut used = BTreeMap::<usize, ()>::new();
        let mut copy_from = 0usize;
        let mut position = 0usize;
        let bytes = statement.as_bytes();
        let mut state = SqlLexState::Normal;
        let mut positional = 0usize;
        while position < bytes.len() {
            match &mut state {
                SqlLexState::Normal => {
                    if bytes[position] == b'\'' {
                        let backslash_escapes = position > 0
                            && matches!(bytes[position - 1], b'E' | b'e')
                            && (position < 2 || !bytes[position - 2].continues_name());
                        state = SqlLexState::Single { backslash_escapes };
                        position += 1;
                        continue;
                    }
                    if bytes[position] == b'"' {
                        state = SqlLexState::Double;
                        position += 1;
                        continue;
                    }
                    if bytes[position..].starts_with(b"--") {
                        state = SqlLexState::LineComment;
                        position += 2;
                        continue;
                    }
                    if bytes[position..].starts_with(b"/*") {
                        state = SqlLexState::BlockComment(1);
                        position += 2;
                        continue;
                    }
                    if bytes[position] == b'$'
                        && let Some((tag, end)) = Self::dollar_quote_tag(bytes, position)
                    {
                        state = SqlLexState::DollarQuote(tag);
                        position = end;
                        continue;
                    }
                    let placeholder = if style == "positional" && bytes[position] == b'?' {
                        let index = positional;
                        positional += 1;
                        Some((index, None, position + 1))
                    } else if style == "named_colon"
                        && bytes[position] == b':'
                        && bytes.get(position.wrapping_sub(1)) != Some(&b':')
                        && bytes.get(position + 1) != Some(&b':')
                        && bytes
                            .get(position + 1)
                            .is_some_and(|byte| byte.starts_name())
                    {
                        let name_start = position + 1;
                        let mut end = name_start + 1;
                        while bytes.get(end).is_some_and(|byte| byte.continues_name()) {
                            end += 1;
                        }
                        let name = statement
                            .get(name_start..end)
                            .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
                        let index = *named
                            .get(name)
                            .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
                        Some((index, Some(name), end))
                    } else if style.is_empty()
                        && (bytes[position] == b'?'
                            || (bytes[position] == b':'
                                && bytes.get(position.wrapping_sub(1)) != Some(&b':')
                                && bytes.get(position + 1) != Some(&b':')
                                && bytes
                                    .get(position + 1)
                                    .is_some_and(|byte| byte.starts_name())))
                    {
                        return Err(DataErrorClass::Unsupported.into_operator_error());
                    } else {
                        None
                    };
                    if let Some((parameter_index, _name, end)) = placeholder {
                        let parameter = parameters
                            .get(parameter_index)
                            .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
                        output.push_str(&statement[copy_from..position]);
                        used.insert(parameter_index, ());
                        if matches!(parameter.value, BoundValue::Null) {
                            output.push_str("NULL");
                        } else {
                            let bind_index = match assigned.get(&parameter_index) {
                                Some(bind_index) => *bind_index,
                                None => {
                                    bind_indexes.push(parameter_index);
                                    let bind_index = bind_indexes.len();
                                    assigned.insert(parameter_index, bind_index);
                                    bind_index
                                }
                            };
                            output.push('$');
                            output.push_str(&bind_index.to_string());
                            if !statement[end..].starts_with("::") {
                                output.push_str(parameter.value.cast());
                            }
                        }
                        position = end;
                        copy_from = end;
                        continue;
                    }
                    position += 1;
                }
                SqlLexState::Single { backslash_escapes } => {
                    if *backslash_escapes && bytes[position] == b'\\' {
                        position = (position + 2).min(bytes.len());
                    } else if bytes[position] == b'\'' {
                        if bytes.get(position + 1) == Some(&b'\'') {
                            position += 2;
                        } else {
                            state = SqlLexState::Normal;
                            position += 1;
                        }
                    } else {
                        position += 1;
                    }
                }
                SqlLexState::Double => {
                    if bytes[position] == b'"' {
                        if bytes.get(position + 1) == Some(&b'"') {
                            position += 2;
                        } else {
                            state = SqlLexState::Normal;
                            position += 1;
                        }
                    } else {
                        position += 1;
                    }
                }
                SqlLexState::LineComment => {
                    if bytes[position] == b'\n' {
                        state = SqlLexState::Normal;
                    }
                    position += 1;
                }
                SqlLexState::BlockComment(depth) => {
                    if bytes[position..].starts_with(b"/*") {
                        *depth += 1;
                        position += 2;
                    } else if bytes[position..].starts_with(b"*/") {
                        *depth -= 1;
                        position += 2;
                        if *depth == 0 {
                            state = SqlLexState::Normal;
                        }
                    } else {
                        position += 1;
                    }
                }
                SqlLexState::DollarQuote(tag) => {
                    if bytes[position..].starts_with(tag.as_bytes()) {
                        position += tag.len();
                        state = SqlLexState::Normal;
                    } else {
                        position += 1;
                    }
                }
            }
        }
        output.push_str(&statement[copy_from..]);
        if used.len() != parameters.len()
            || (style == "positional" && positional != parameters.len())
        {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        Ok((output, bind_indexes))
    }

    fn bind_values(
        parameters: &[SqlParameterValue],
        indices: &[usize],
    ) -> Result<PgArguments, OperatorError> {
        let mut arguments = PgArguments::default();
        for index in indices {
            let parameter = parameters
                .get(*index)
                .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
            let result = match &parameter.value {
                BoundValue::Null => continue,
                BoundValue::Boolean(value) => arguments.add(*value),
                BoundValue::Integer(value) => arguments.add(*value),
                BoundValue::Float(value) => arguments.add(value.clone()),
                BoundValue::Decimal(value)
                | BoundValue::Text(value)
                | BoundValue::Date(value)
                | BoundValue::Timestamp(value)
                | BoundValue::Uuid(value)
                | BoundValue::Time(value)
                | BoundValue::TimestampTz(value)
                | BoundValue::Interval(value) => arguments.add(value.clone()),
                BoundValue::Array { values, .. } => arguments.add(values.clone()),
                BoundValue::Bytes(value) => arguments.add(value.clone()),
                BoundValue::Json(value) => arguments.add(
                    to_string(value)
                        .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?,
                ),
            };
            result.map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
        }
        Ok(arguments)
    }

    fn array_bytes(bytes: &[u8]) -> String {
        bytea_text(bytes)
    }

    fn row_json(row: &PgRow, capture_bindings: bool) -> Result<SqlResultRow, OperatorError> {
        let mut object = Map::with_capacity(row.columns().len());
        let mut bindings = BTreeMap::new();
        for (index, column) in row.columns().iter().enumerate() {
            let name = column.name();
            if object.contains_key(name) {
                return Err(DataErrorClass::Unsupported.into_operator_error());
            }
            let raw = row
                .try_get_raw(index)
                .map_err(|_| DataErrorClass::Transient.into_operator_error())?;
            let (value, binding) = Self::row_column_json(
                row,
                index,
                &raw,
                column.type_info().name(),
                capture_bindings,
            )?;
            object.insert(name.to_owned(), value);
            if let Some(binding) = binding {
                bindings.insert(name.to_owned(), binding);
            }
        }
        Ok(SqlResultRow {
            json: Value::Object(object),
            bindings,
        })
    }

    fn rows_affected(result: &PgQueryResult) -> u64 {
        result.rows_affected()
    }

    fn classify(error: &dyn DatabaseError) -> DataErrorClass {
        match error.code().as_deref() {
            Some("40001" | "40P01" | "23505") => DataErrorClass::Conflict,
            Some("57014") => DataErrorClass::Timeout,
            Some("28000" | "28P01") => DataErrorClass::Credential,
            Some("22P02" | "25006") => DataErrorClass::Unsupported,
            _ => DataErrorClass::Transient,
        }
    }

    async fn reserve_effect(
        connection: &mut PgConnection,
        key: &str,
    ) -> Result<Option<Value>, SqlxError> {
        let inserted: Option<String> = query_scalar(
            "INSERT INTO flektor_sql_effects(effect_key, result) VALUES ($1, 'null'::jsonb) ON CONFLICT DO NOTHING RETURNING effect_key",
        )
        .bind(key)
        .fetch_optional(&mut *connection)
        .await?;
        if inserted.is_some() {
            return Ok(None);
        }
        let stored: Option<SqlJson<Value>> =
            query_scalar("SELECT result FROM flektor_sql_effects WHERE effect_key = $1")
                .bind(key)
                .fetch_optional(connection)
                .await?;
        Ok(stored.map(|stored| stored.0))
    }

    async fn store_effect(
        connection: &mut PgConnection,
        key: &str,
        result: &Value,
    ) -> Result<(), SqlxError> {
        query("UPDATE flektor_sql_effects SET result = $2 WHERE effect_key = $1")
            .bind(key)
            .bind(SqlJson(result))
            .execute(connection)
            .await?;
        Ok(())
    }
}

impl PostgresDialect {
    fn dollar_quote_tag(bytes: &[u8], start: usize) -> Option<(String, usize)> {
        if bytes
            .get(start.wrapping_sub(1))
            .is_some_and(|byte| byte.continues_name() || *byte == b'$')
        {
            return None;
        }
        let mut end = start + 1;
        if bytes.get(end) != Some(&b'$') {
            if !bytes.get(end).is_some_and(|byte| byte.starts_name()) {
                return None;
            }
            end += 1;
            while bytes.get(end).is_some_and(|byte| byte.continues_name()) {
                end += 1;
            }
        }
        if bytes.get(end) != Some(&b'$') {
            return None;
        }
        Some((
            String::from_utf8_lossy(&bytes[start..=end]).into_owned(),
            end + 1,
        ))
    }

    fn row_column_json(
        row: &PgRow,
        index: usize,
        raw: &PgValueRef<'_>,
        type_name: &str,
        capture_bindings: bool,
    ) -> Result<(Value, Option<BoundValue>), OperatorError> {
        if raw.is_null() {
            return Ok((Value::Null, capture_bindings.then_some(BoundValue::Null)));
        }
        if type_name.ends_with("[]") {
            Self::row_array_json(row, index, raw, type_name, capture_bindings)
        } else {
            Self::row_scalar_json(row, index, raw, type_name, capture_bindings)
        }
    }

    fn row_scalar_json(
        row: &PgRow,
        index: usize,
        raw: &PgValueRef<'_>,
        type_name: &str,
        capture_bindings: bool,
    ) -> Result<(Value, Option<BoundValue>), OperatorError> {
        Ok(match type_name {
            "BOOL" => {
                let value = row
                    .try_get::<bool, _>(index)
                    .map_err(|_| BoundValue::row_decode_error())?;
                (
                    json!(value),
                    capture_bindings.then_some(BoundValue::Boolean(value)),
                )
            }
            "INT2" => {
                let value = row
                    .try_get::<i16, _>(index)
                    .map_err(|_| BoundValue::row_decode_error())?;
                (
                    json!(value),
                    capture_bindings.then_some(BoundValue::Integer(i64::from(value))),
                )
            }
            "INT4" => {
                let value = row
                    .try_get::<i32, _>(index)
                    .map_err(|_| BoundValue::row_decode_error())?;
                (
                    json!(value),
                    capture_bindings.then_some(BoundValue::Integer(i64::from(value))),
                )
            }
            "INT8" => {
                let value = row
                    .try_get::<i64, _>(index)
                    .map_err(|_| BoundValue::row_decode_error())?;
                (
                    Value::String(value.to_string()),
                    capture_bindings.then_some(BoundValue::Integer(value)),
                )
            }
            "FLOAT4" => {
                let value = row
                    .try_get::<f32, _>(index)
                    .map_err(|_| BoundValue::row_decode_error())?;
                let json = serde_json::Number::from_f64(f64::from(value))
                    .map(Value::Number)
                    .unwrap_or_else(|| Value::String(value.to_string()));
                (
                    json,
                    capture_bindings.then(|| BoundValue::Float(value.to_string())),
                )
            }
            "FLOAT8" => {
                let value = row
                    .try_get::<f64, _>(index)
                    .map_err(|_| BoundValue::row_decode_error())?;
                let json = serde_json::Number::from_f64(value)
                    .map(Value::Number)
                    .unwrap_or_else(|| Value::String(value.to_string()));
                (
                    json,
                    capture_bindings.then(|| BoundValue::Float(value.to_string())),
                )
            }
            "NUMERIC" => {
                let value = Self::format_numeric(
                    raw.as_bytes().map_err(|_| BoundValue::row_decode_error())?,
                )?;
                BoundValue::capture_text(value, capture_bindings, BoundValue::Decimal)
            }
            "TEXT" | "VARCHAR" | "BPCHAR" | "NAME" | "CHAR" => {
                let value = row
                    .try_get::<String, _>(index)
                    .map_err(|_| BoundValue::row_decode_error())?;
                BoundValue::capture_text(value, capture_bindings, BoundValue::Text)
            }
            "BYTEA" => {
                let value = row
                    .try_get::<Vec<u8>, _>(index)
                    .map_err(|_| BoundValue::row_decode_error())?;
                let json = Value::String(BASE64_STANDARD.encode(&value));
                (json, capture_bindings.then_some(BoundValue::Bytes(value)))
            }
            "DATE" => {
                let value = row
                    .try_get::<NaiveDate, _>(index)
                    .map_err(|_| BoundValue::row_decode_error())?
                    .to_string();
                BoundValue::capture_text(value, capture_bindings, BoundValue::Date)
            }
            "TIME" => {
                let value = row
                    .try_get::<NaiveTime, _>(index)
                    .map_err(|_| BoundValue::row_decode_error())?
                    .to_string();
                BoundValue::capture_text(value, capture_bindings, BoundValue::Time)
            }
            "TIMESTAMP" => {
                let value = row
                    .try_get::<NaiveDateTime, _>(index)
                    .map_err(|_| BoundValue::row_decode_error())?
                    .to_string();
                BoundValue::capture_text(value, capture_bindings, BoundValue::Timestamp)
            }
            "TIMESTAMPTZ" => {
                let value = row
                    .try_get::<DateTime<Utc>, _>(index)
                    .map_err(|_| BoundValue::row_decode_error())?
                    .to_rfc3339();
                BoundValue::capture_text(value, capture_bindings, BoundValue::TimestampTz)
            }
            "UUID" => {
                let bytes = raw.as_bytes().map_err(|_| BoundValue::row_decode_error())?;
                if bytes.len() != 16 {
                    return Err(BoundValue::row_decode_error());
                }
                let mut compact = String::with_capacity(32);
                for byte in bytes {
                    write!(compact, "{byte:02x}").map_err(|_| BoundValue::row_decode_error())?;
                }
                let value = BoundValue::normalize_uuid(&compact)?;
                BoundValue::capture_text(value, capture_bindings, BoundValue::Uuid)
            }
            "INTERVAL" => {
                let value = row
                    .try_get::<PgInterval, _>(index)
                    .map_err(|_| BoundValue::row_decode_error())?;
                let value = format!(
                    "{} mons {} days {} microseconds",
                    value.months, value.days, value.microseconds
                );
                BoundValue::capture_text(value, capture_bindings, BoundValue::Interval)
            }
            "JSON" | "JSONB" => {
                let value = row
                    .try_get::<SqlJson<Value>, _>(index)
                    .map_err(|_| BoundValue::row_decode_error())?
                    .0;
                if capture_bindings {
                    (value.clone(), Some(BoundValue::Json(value)))
                } else {
                    (value, None)
                }
            }
            type_name => return Err(BoundValue::unmapped_column_error(type_name)),
        })
    }

    fn row_array_json(
        row: &PgRow,
        index: usize,
        raw: &PgValueRef<'_>,
        type_name: &str,
        capture_bindings: bool,
    ) -> Result<(Value, Option<BoundValue>), OperatorError> {
        macro_rules! text_array {
            ($column_index:expr, $rust_type:ty, $element_type:literal, $json_value:expr, $text_value:expr) => {{
                let decoded = row
                    .try_get::<Vec<Option<$rust_type>>, _>($column_index)
                    .map_err(|_| BoundValue::row_decode_error())?;
                let json_values = decoded
                    .iter()
                    .map(|value| value.as_ref().map($json_value).unwrap_or(Value::Null))
                    .collect();
                let bindings = capture_bindings.then(|| {
                    decoded
                        .into_iter()
                        .map(|value| value.map(|value| $text_value(&value)))
                        .collect()
                });
                (
                    Value::Array(json_values),
                    bindings.map(|values| BoundValue::Array {
                        element_type: $element_type.into(),
                        values,
                    }),
                )
            }};
        }
        Ok(match type_name {
            "BOOL[]" => text_array!(
                index,
                bool,
                "boolean",
                |value: &bool| json!(value),
                |value: &bool| value.to_string()
            ),
            "INT2[]" => text_array!(
                index,
                i16,
                "integer",
                |value: &i16| json!(value),
                |value: &i16| value.to_string()
            ),
            "INT4[]" => text_array!(
                index,
                i32,
                "integer",
                |value: &i32| json!(value),
                |value: &i32| value.to_string()
            ),
            "INT8[]" => text_array!(
                index,
                i64,
                "integer",
                |value: &i64| Value::String(value.to_string()),
                |value: &i64| value.to_string()
            ),
            "FLOAT4[]" => text_array!(
                index,
                f32,
                "float",
                |value: &f32| serde_json::Number::from_f64(f64::from(*value))
                    .map(Value::Number)
                    .unwrap_or_else(|| Value::String(value.to_string())),
                |value: &f32| value.to_string()
            ),
            "FLOAT8[]" => text_array!(
                index,
                f64,
                "float",
                |value: &f64| serde_json::Number::from_f64(*value)
                    .map(Value::Number)
                    .unwrap_or_else(|| Value::String(value.to_string())),
                |value: &f64| value.to_string()
            ),
            "TEXT[]" | "VARCHAR[]" | "BPCHAR[]" | "NAME[]" | "CHAR[]" => text_array!(
                index,
                String,
                "text",
                |value: &String| Value::String(value.clone()),
                |value: &String| value.clone()
            ),
            "DATE[]" => text_array!(
                index,
                NaiveDate,
                "date",
                |value: &NaiveDate| Value::String(value.to_string()),
                |value: &NaiveDate| value.to_string()
            ),
            "TIME[]" => text_array!(
                index,
                NaiveTime,
                "time",
                |value: &NaiveTime| Value::String(value.to_string()),
                |value: &NaiveTime| value.to_string()
            ),
            "TIMESTAMP[]" => text_array!(
                index,
                NaiveDateTime,
                "timestamp",
                |value: &NaiveDateTime| Value::String(value.to_string()),
                |value: &NaiveDateTime| value.to_string()
            ),
            "TIMESTAMPTZ[]" => text_array!(
                index,
                DateTime<Utc>,
                "timestamp_tz",
                |value: &DateTime<Utc>| Value::String(value.to_rfc3339()),
                |value: &DateTime<Utc>| value.to_rfc3339()
            ),
            "INTERVAL[]" => text_array!(
                index,
                PgInterval,
                "interval",
                |value: &PgInterval| Value::String(format_interval(value)),
                |value: &PgInterval| format_interval(value)
            ),
            "NUMERIC[]" => {
                let raw_bytes = raw.as_bytes().map_err(|_| BoundValue::row_decode_error())?;
                let items = Self::pg_array_items(raw_bytes, 1700)?;
                let values = items
                    .into_iter()
                    .map(|item| item.map(Self::format_numeric).transpose())
                    .collect::<Result<Vec<_>, _>>()?;
                if capture_bindings {
                    let json_values = values
                        .iter()
                        .map(|value| value.clone().map(Value::String).unwrap_or(Value::Null))
                        .collect();
                    (
                        Value::Array(json_values),
                        Some(BoundValue::Array {
                            element_type: "decimal".into(),
                            values,
                        }),
                    )
                } else {
                    let json_values = values
                        .into_iter()
                        .map(|value| value.map(Value::String).unwrap_or(Value::Null))
                        .collect();
                    (Value::Array(json_values), None)
                }
            }
            "UUID[]" => {
                let raw_bytes = raw.as_bytes().map_err(|_| BoundValue::row_decode_error())?;
                let items = Self::pg_array_items(raw_bytes, 2950)?;
                let values = items
                    .into_iter()
                    .map(|item| item.map(uuid_bytes).transpose())
                    .collect::<Result<Vec<_>, _>>()?;
                if capture_bindings {
                    let json_values = values
                        .iter()
                        .map(|value| value.clone().map(Value::String).unwrap_or(Value::Null))
                        .collect();
                    (
                        Value::Array(json_values),
                        Some(BoundValue::Array {
                            element_type: "uuid".into(),
                            values,
                        }),
                    )
                } else {
                    let json_values = values
                        .into_iter()
                        .map(|value| value.map(Value::String).unwrap_or(Value::Null))
                        .collect();
                    (Value::Array(json_values), None)
                }
            }
            "BYTEA[]" => {
                let raw_bytes = raw.as_bytes().map_err(|_| BoundValue::row_decode_error())?;
                let items = Self::pg_array_items(raw_bytes, 17)?;
                let mut values = capture_bindings.then(|| Vec::with_capacity(items.len()));
                let mut json_values = Vec::with_capacity(items.len());
                for item in items {
                    if let Some(bytes) = item {
                        if let Some(values) = values.as_mut() {
                            values.push(Some(bytea_text(bytes)));
                        }
                        json_values.push(Value::String(BASE64_STANDARD.encode(bytes)));
                    } else {
                        if let Some(values) = values.as_mut() {
                            values.push(None);
                        }
                        json_values.push(Value::Null);
                    }
                }
                (
                    Value::Array(json_values),
                    values.map(|values| BoundValue::Array {
                        element_type: "bytes".into(),
                        values,
                    }),
                )
            }
            "JSON[]" | "JSONB[]" => {
                let raw_bytes = raw.as_bytes().map_err(|_| BoundValue::row_decode_error())?;
                let oid = if type_name == "JSON[]" { 114 } else { 3802 };
                let items = Self::pg_array_items(raw_bytes, oid)?;
                let mut json_values = Vec::with_capacity(items.len());
                let mut bound_values = Vec::with_capacity(items.len());
                for item in items {
                    let Some(item) = item else {
                        json_values.push(Value::Null);
                        bound_values.push(None);
                        continue;
                    };
                    let item = if oid == 3802 {
                        item.strip_prefix(&[1])
                            .ok_or_else(BoundValue::row_decode_error)?
                    } else {
                        item
                    };
                    let value = serde_json::from_slice::<Value>(item)
                        .map_err(|_| BoundValue::row_decode_error())?;
                    if capture_bindings {
                        bound_values.push(Some(
                            to_string(&value).map_err(|_| BoundValue::row_decode_error())?,
                        ));
                    }
                    json_values.push(value);
                }
                (
                    Value::Array(json_values),
                    capture_bindings.then_some(BoundValue::Array {
                        element_type: "json".into(),
                        values: bound_values,
                    }),
                )
            }
            type_name => return Err(BoundValue::unmapped_column_error(type_name)),
        })
    }

    fn pg_array_items(
        bytes: &[u8],
        expected_element_oid: u32,
    ) -> Result<Vec<Option<&[u8]>>, OperatorError> {
        if bytes.len() > MAX_BYTES {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        fn read_i32(bytes: &[u8], offset: &mut usize) -> Result<i32, OperatorError> {
            let end = offset
                .checked_add(4)
                .filter(|end| *end <= bytes.len())
                .ok_or_else(BoundValue::row_decode_error)?;
            let value = i32::from_be_bytes(
                bytes[*offset..end]
                    .try_into()
                    .map_err(|_| BoundValue::row_decode_error())?,
            );
            *offset = end;
            Ok(value)
        }

        let mut offset = 0usize;
        let dimensions = read_i32(bytes, &mut offset)?;
        let has_null = read_i32(bytes, &mut offset)?;
        let oid_end = offset
            .checked_add(4)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(BoundValue::row_decode_error)?;
        let element_oid = u32::from_be_bytes(
            bytes[offset..oid_end]
                .try_into()
                .map_err(|_| BoundValue::row_decode_error())?,
        );
        offset = oid_end;
        if !(0..=1).contains(&has_null) || element_oid != expected_element_oid {
            return Err(BoundValue::row_decode_error());
        }
        if dimensions == 0 {
            return if offset == bytes.len() {
                Ok(Vec::new())
            } else {
                Err(BoundValue::row_decode_error())
            };
        }
        if dimensions != 1 {
            return Err(BoundValue::row_decode_error());
        }
        let count = read_i32(bytes, &mut offset)?;
        let _lower_bound = read_i32(bytes, &mut offset)?;
        if count < 0 || count as usize > 100_000 {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        let mut values = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let length = read_i32(bytes, &mut offset)?;
            if length == -1 {
                values.push(None);
                continue;
            }
            let length = usize::try_from(length).map_err(|_| BoundValue::row_decode_error())?;
            let end = offset
                .checked_add(length)
                .filter(|end| *end <= bytes.len())
                .ok_or_else(BoundValue::row_decode_error)?;
            values.push(Some(&bytes[offset..end]));
            offset = end;
        }
        if offset != bytes.len() {
            return Err(BoundValue::row_decode_error());
        }
        Ok(values)
    }

    fn format_numeric(bytes: &[u8]) -> Result<String, OperatorError> {
        if bytes.len() < 8 {
            return Err(BoundValue::row_decode_error());
        }
        let count = u16::from_be_bytes([bytes[0], bytes[1]]) as usize;
        let weight = i16::from_be_bytes([bytes[2], bytes[3]]) as isize;
        let sign = u16::from_be_bytes([bytes[4], bytes[5]]);
        let scale = u16::from_be_bytes([bytes[6], bytes[7]]) as usize;
        if bytes.len() != 8 + count * 2 || scale > MAX_BYTES {
            return Err(BoundValue::row_decode_error());
        }
        if sign == 0xC000 {
            return Ok("NaN".into());
        }
        if sign != 0 && sign != 0x4000 {
            return Err(BoundValue::row_decode_error());
        }
        let digits = bytes[8..]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|chunk| u16::from_be_bytes(*chunk) as usize)
            .collect::<Vec<_>>();
        if digits.iter().any(|digit| *digit >= 10_000) {
            return Err(BoundValue::row_decode_error());
        }
        let mut output = String::with_capacity(scale.saturating_add(count.saturating_mul(4)) + 4);
        if sign == 0x4000 && digits.iter().any(|digit| *digit != 0) {
            output.push('-');
        }
        if weight < 0 {
            output.push('0');
        } else {
            for index in 0..=weight as usize {
                let digit = digits.get(index).copied().unwrap_or_default();
                if index == 0 {
                    write!(output, "{digit}").map_err(|_| BoundValue::row_decode_error())?;
                } else {
                    write!(output, "{digit:04}").map_err(|_| BoundValue::row_decode_error())?;
                }
            }
        }
        if scale > 0 {
            output.push('.');
            let groups = scale.div_ceil(4);
            let mut fraction = String::with_capacity(groups * 4);
            for index in 0..groups {
                let digit_index = (weight + 1 + index as isize).max(0) as usize;
                let digit = if weight + 1 + (index as isize) < 0 {
                    0
                } else {
                    digits.get(digit_index).copied().unwrap_or_default()
                };
                write!(fraction, "{digit:04}").map_err(|_| BoundValue::row_decode_error())?;
            }
            output.push_str(&fraction[..scale]);
        }
        Ok(output)
    }
}

fn uuid_bytes(bytes: &[u8]) -> Result<String, OperatorError> {
    if bytes.len() != 16 {
        return Err(DataErrorClass::Unsupported.into_operator_error());
    }
    let mut compact = String::with_capacity(32);
    for byte in bytes {
        write!(compact, "{byte:02x}")
            .map_err(|_| DataErrorClass::Internal.into_operator_error())?;
    }
    BoundValue::normalize_uuid(&compact)
}

fn bytea_text(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(2 + bytes.len().saturating_mul(2));
    output.push_str("\\x");
    for byte in bytes {
        let _ = write!(output, "{byte:02x}");
    }
    output
}

fn format_interval(value: &PgInterval) -> String {
    format!(
        "{} mons {} days {} microseconds",
        value.months, value.days, value.microseconds
    )
}

#[cfg(test)]
mod tests {
    use super::{
        BoundValue, PostgresDialect, SqlDialect, SqlParameterValue, bytea_text, uuid_bytes,
    };

    #[test]
    fn named_parameters_bind_only_outside_sql_literals_comments_and_identifiers() {
        // Arrange
        let parameters = vec![SqlParameterValue {
            name: "value".into(),
            value: BoundValue::Text("'; DROP TABLE orders; --".into()),
        }];

        // Act
        let (statement, indices) = PostgresDialect::bind_statement(
            "SELECT ':value', \"quoted:name\", :value /* :value /* nested */ */ -- :value\n, $$:value$$",
            "named_colon",
            &parameters,
        )
        .expect("parameterized statement");

        // Assert
        assert!(statement.contains("SELECT ':value', \"quoted:name\", $1::text"));
        assert!(statement.contains("/* :value /* nested */ */ -- :value"));
        assert!(statement.contains("$$:value$$"));
        assert_eq!(indices, vec![0]);

        let (cast_statement, cast_indices) =
            PostgresDialect::bind_statement("SELECT :value::text", "named_colon", &parameters)
                .expect("cast statement");

        assert_eq!(cast_statement, "SELECT $1::text");
        assert_eq!(cast_indices, vec![0]);
    }

    #[test]
    fn lexer_respects_postgres_escape_strings_and_dollar_quote_tags() {
        // Arrange
        let parameters = vec![SqlParameterValue {
            name: "value".into(),
            value: BoundValue::Text("bound".into()),
        }];

        // Act
        let (escaped_string, _) = PostgresDialect::bind_statement(
            r#"SELECT E'escaped\':ignored', 'ordinary\', :value"#,
            "named_colon",
            &parameters,
        )
        .expect("escaped strings");
        let (dollar_quoted, _) = PostgresDialect::bind_statement(
            "SELECT $body$:ignored$body$, :value",
            "named_colon",
            &parameters,
        )
        .expect("dollar quoted body");
        let invalid_dollar_tag = PostgresDialect::dollar_quote_tag(b"$1$", 0);

        // Assert
        assert_eq!(
            escaped_string,
            r#"SELECT E'escaped\':ignored', 'ordinary\', $1::text"#
        );
        assert_eq!(dollar_quoted, "SELECT $body$:ignored$body$, $1::text");
        assert!(invalid_dollar_tag.is_none());
    }

    #[test]
    fn positional_parameters_preserve_order_and_reject_unused_values() {
        // Arrange
        let parameters = vec![
            SqlParameterValue {
                name: "first".into(),
                value: BoundValue::Integer(3),
            },
            SqlParameterValue {
                name: "second".into(),
                value: BoundValue::Boolean(true),
            },
        ];

        // Act
        let (statement, indices) =
            PostgresDialect::bind_statement("SELECT ?, ?", "positional", &parameters)
                .expect("bind");
        let invalid = PostgresDialect::bind_statement("SELECT ?", "positional", &parameters);

        // Assert
        assert_eq!(statement, "SELECT $1::bigint, $2::boolean");
        assert_eq!(indices, vec![0, 1]);
        assert!(invalid.is_err());
    }

    #[test]
    fn numeric_decoder_keeps_decimal_precision_and_scale() {
        // Arrange
        let bytes = [0, 2, 0, 0, 0, 0, 0, 4, 0, 12, 13, 72];

        // Act
        let decoded = PostgresDialect::format_numeric(&bytes);

        // Assert
        assert_eq!(decoded.expect("numeric"), "12.3400");
    }

    #[test]
    fn postgres_array_decoder_preserves_nulls_and_checks_element_type() {
        // Arrange
        let bytes = [
            0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 23, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0, 42,
            255, 255, 255, 255,
        ];

        // Act
        let values = PostgresDialect::pg_array_items(&bytes, 23).expect("int4 array");
        let wrong_type = PostgresDialect::pg_array_items(&bytes, 25);

        // Assert
        assert_eq!(values, [Some(&[0, 0, 0, 42][..]), None]);
        assert!(wrong_type.is_err());
    }

    #[test]
    fn uuid_and_bytea_have_stable_array_binding_encodings() {
        // Arrange
        let uuid = [
            0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc,
            0xde, 0xf0,
        ];
        let bytes = [0x00, 0x7f, 0xff];

        // Act
        let uuid_text = uuid_bytes(&uuid).expect("uuid value");
        let bytea = bytea_text(&bytes);

        // Assert
        assert_eq!(uuid_text, "12345678-9abc-def0-1234-56789abcdef0");
        assert_eq!(bytea, "\\x007fff");
    }
}
