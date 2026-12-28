use std::collections::BTreeMap;
use std::net::IpAddr;
use std::time::Instant;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use flektor_plugin_sdk::{DataErrorClass, OperatorError};
use serde_json::{Map, Value, from_str, json, to_string};
use sqlx::error::DatabaseError;
use sqlx::mysql::{
    MySql, MySqlArguments, MySqlConnectOptions, MySqlConnection, MySqlDatabaseError,
    MySqlQueryResult, MySqlRow, MySqlSslMode, types::MySqlTime,
};
use sqlx::types::Json as SqlJson;
use sqlx::{
    Arguments, AssertSqlSafe, Column, Connection, Error as SqlxError, Row, Transaction, TypeInfo,
    ValueRef, query, query_scalar,
};

use crate::provider_sql::config::{DatabaseConfig, SqlDriver};
use crate::provider_sql::engine::{
    BoundValue, SqlDialect, SqlEngine, SqlNameByte, SqlParameterValue, SqlResultRow,
};

pub type MySqlProvider = SqlEngine<MySqlDialect>;

pub struct MySqlDialect;

enum SqlLexState {
    Normal,
    Single { backslash_escapes: bool },
    Double,
    Backtick,
    LineComment,
    BlockComment(usize),
}

impl SqlDialect for MySqlDialect {
    type Database = MySql;
    type SessionId = u64;

    const URL_SCHEME: &'static str = "mysql";
    const CREDENTIAL_MESSAGE: &'static str = "SQL credentials or server identity were rejected";
    const FAILURE_MESSAGE: &'static str = "MySQL operation failed";

    fn serves(driver: &SqlDriver) -> bool {
        matches!(driver, SqlDriver::Mysql)
    }

    fn verified_host(options: &MySqlConnectOptions) -> Option<(&str, u16)> {
        (options.get_socket().is_none()
            && matches!(options.get_ssl_mode(), MySqlSslMode::VerifyIdentity))
        .then(|| (options.get_host(), options.get_port()))
    }

    fn pin_address(
        options: MySqlConnectOptions,
        address: IpAddr,
        statement_cache_capacity: usize,
    ) -> MySqlConnectOptions {
        let host = options.get_host().to_owned();
        options
            .host(&address.to_string())
            .tls_sni_servername(&host)
            .statement_cache_capacity(statement_cache_capacity)
    }

    async fn session_id(connection: &mut MySqlConnection) -> Result<u64, SqlxError> {
        query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(connection)
            .await
    }

    async fn cancel_statement(
        connection: &mut MySqlConnection,
        session: u64,
    ) -> Result<(), SqlxError> {
        query(AssertSqlSafe(format!("KILL QUERY {session}")))
            .execute(connection)
            .await?;
        Ok(())
    }

    /// MySQL applies these modes to the next transaction of the session, so they come first. The
    /// server has no statement timeout for writes; the caller enforces the deadline.
    async fn begin<'c>(
        connection: &'c mut MySqlConnection,
        config: &DatabaseConfig,
        read_only: bool,
        _deadline: Instant,
    ) -> Result<Transaction<'c, MySql>, SqlxError> {
        for mode in Self::transaction_modes(config, read_only) {
            query(mode).execute(&mut *connection).await?;
        }
        connection.begin().await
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
                        state = SqlLexState::Single {
                            backslash_escapes: true,
                        };
                        position += 1;
                        continue;
                    }
                    if bytes[position] == b'"' {
                        state = SqlLexState::Double;
                        position += 1;
                        continue;
                    }
                    if bytes[position] == b'`' {
                        state = SqlLexState::Backtick;
                        position += 1;
                        continue;
                    }
                    if bytes[position] == b'#' || bytes[position..].starts_with(b"--") {
                        state = SqlLexState::LineComment;
                        position += if bytes[position] == b'#' { 1 } else { 2 };
                        continue;
                    }
                    if bytes[position..].starts_with(b"/*") {
                        state = SqlLexState::BlockComment(1);
                        position += 2;
                        continue;
                    }
                    let placeholder = if style == "positional" && bytes[position] == b'?' {
                        let index = positional;
                        positional += 1;
                        Some((index, position + 1))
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
                        Some((index, end))
                    } else if style.is_empty()
                        && (bytes[position] == b'?' || bytes[position] == b':')
                    {
                        return Err(DataErrorClass::Unsupported.into_operator_error());
                    } else {
                        None
                    };
                    if let Some((parameter_index, end)) = placeholder {
                        let parameter = parameters
                            .get(parameter_index)
                            .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
                        output.push_str(&statement[copy_from..position]);
                        used.insert(parameter_index, ());
                        if matches!(parameter.value, BoundValue::Null) {
                            output.push_str("NULL");
                        } else {
                            bind_indexes.push(parameter_index);
                            output.push('?');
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
                    } else if bytes[position] == b'\\' {
                        position = (position + 2).min(bytes.len());
                    } else {
                        position += 1;
                    }
                }
                SqlLexState::Backtick => {
                    if bytes[position] == b'`' {
                        if bytes.get(position + 1) == Some(&b'`') {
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
    ) -> Result<MySqlArguments, OperatorError> {
        let mut arguments = MySqlArguments::default();
        for index in indices {
            let parameter = parameters
                .get(*index)
                .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
            let result = match &parameter.value {
                BoundValue::Null => arguments.add(Option::<String>::None),
                BoundValue::Boolean(value) => arguments.add(*value),
                BoundValue::Integer(value) => arguments.add(*value),
                BoundValue::Float(value)
                | BoundValue::Decimal(value)
                | BoundValue::Text(value)
                | BoundValue::Date(value)
                | BoundValue::Timestamp(value)
                | BoundValue::Uuid(value)
                | BoundValue::Time(value)
                | BoundValue::TimestampTz(value)
                | BoundValue::Interval(value) => arguments.add(value.clone()),
                BoundValue::Array {
                    element_type,
                    values,
                } => {
                    let values = values
                        .iter()
                        .map(|value| {
                            let Some(value) = value else {
                                return Value::Null;
                            };
                            match element_type.as_str() {
                                "boolean" => value.parse().map(Value::Bool).unwrap_or(Value::Null),
                                "integer" => value
                                    .parse::<i64>()
                                    .map(Value::from)
                                    .unwrap_or(Value::String(value.clone())),
                                "float" => value
                                    .parse::<f64>()
                                    .ok()
                                    .and_then(serde_json::Number::from_f64)
                                    .map(Value::Number)
                                    .unwrap_or(Value::String(value.clone())),
                                "json" => from_str(value).unwrap_or(Value::String(value.clone())),
                                "decimal" => Value::String(value.clone()),
                                _ => Value::String(value.clone()),
                            }
                        })
                        .collect::<Vec<_>>();
                    arguments.add(SqlJson(Value::Array(values)))
                }
                BoundValue::Bytes(value) => arguments.add(value.clone()),
                BoundValue::Json(value) => arguments.add(SqlJson(value.clone())),
            };
            result.map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
        }
        Ok(arguments)
    }

    fn array_bytes(bytes: &[u8]) -> String {
        BASE64_STANDARD.encode(bytes)
    }

    fn row_json(row: &MySqlRow, capture_bindings: bool) -> Result<SqlResultRow, OperatorError> {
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
            let (value, binding) = if raw.is_null() {
                (Value::Null, capture_bindings.then_some(BoundValue::Null))
            } else {
                match column.type_info().name() {
                    "BOOLEAN" => {
                        let value = row
                            .try_get::<bool, _>(index)
                            .map_err(|_| BoundValue::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Boolean(value)),
                        )
                    }
                    "TINYINT" => {
                        let value = row
                            .try_get::<i8, _>(index)
                            .map_err(|_| BoundValue::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Integer(i64::from(value))),
                        )
                    }
                    "TINYINT UNSIGNED" => {
                        let value = row
                            .try_get::<u8, _>(index)
                            .map_err(|_| BoundValue::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Integer(i64::from(value))),
                        )
                    }
                    "SMALLINT" => {
                        let value = row
                            .try_get::<i16, _>(index)
                            .map_err(|_| BoundValue::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Integer(i64::from(value))),
                        )
                    }
                    "SMALLINT UNSIGNED" => {
                        let value = row
                            .try_get::<u16, _>(index)
                            .map_err(|_| BoundValue::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Integer(i64::from(value))),
                        )
                    }
                    "MEDIUMINT" | "INT" => {
                        let value = row
                            .try_get::<i32, _>(index)
                            .map_err(|_| BoundValue::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Integer(i64::from(value))),
                        )
                    }
                    "MEDIUMINT UNSIGNED" | "INT UNSIGNED" => {
                        let value = row
                            .try_get::<u32, _>(index)
                            .map_err(|_| BoundValue::row_decode_error())?;
                        (
                            json!(value),
                            capture_bindings.then_some(BoundValue::Integer(i64::from(value))),
                        )
                    }
                    "BIGINT" => {
                        let value = row
                            .try_get::<i64, _>(index)
                            .map_err(|_| BoundValue::row_decode_error())?;
                        BoundValue::capture_text(
                            value.to_string(),
                            capture_bindings,
                            BoundValue::Decimal,
                        )
                    }
                    "BIGINT UNSIGNED" => {
                        let value = row
                            .try_get::<u64, _>(index)
                            .map_err(|_| BoundValue::row_decode_error())?;
                        BoundValue::capture_text(
                            value.to_string(),
                            capture_bindings,
                            BoundValue::Decimal,
                        )
                    }
                    "FLOAT" => {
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
                    "DOUBLE" => {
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
                    "DECIMAL" => {
                        let value = row
                            .try_get_unchecked::<String, _>(index)
                            .map_err(|_| BoundValue::row_decode_error())?;
                        BoundValue::capture_text(value, capture_bindings, BoundValue::Decimal)
                    }
                    "CHAR" | "VARCHAR" | "TINYTEXT" | "TEXT" | "MEDIUMTEXT" | "LONGTEXT"
                    | "ENUM" | "SET" => {
                        let value = row
                            .try_get::<String, _>(index)
                            .map_err(|_| BoundValue::row_decode_error())?;
                        BoundValue::capture_text(value, capture_bindings, BoundValue::Text)
                    }
                    "BINARY" | "VARBINARY" | "TINYBLOB" | "BLOB" | "MEDIUMBLOB" | "LONGBLOB" => {
                        let value = row
                            .try_get::<Vec<u8>, _>(index)
                            .map_err(|_| BoundValue::row_decode_error())?;
                        (
                            Value::String(BASE64_STANDARD.encode(&value)),
                            capture_bindings.then_some(BoundValue::Bytes(value)),
                        )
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
                            .try_get::<MySqlTime, _>(index)
                            .map_err(|_| BoundValue::row_decode_error())?;
                        let text = value.to_string();
                        if value.is_valid_time_of_day() {
                            BoundValue::capture_text(text, capture_bindings, BoundValue::Time)
                        } else {
                            BoundValue::capture_text(text, capture_bindings, BoundValue::Interval)
                        }
                    }
                    "DATETIME" => {
                        let value = row
                            .try_get::<NaiveDateTime, _>(index)
                            .map_err(|_| BoundValue::row_decode_error())?
                            .to_string();
                        BoundValue::capture_text(value, capture_bindings, BoundValue::Timestamp)
                    }
                    "TIMESTAMP" => {
                        let value = row
                            .try_get::<DateTime<Utc>, _>(index)
                            .map_err(|_| BoundValue::row_decode_error())?
                            .to_rfc3339();
                        BoundValue::capture_text(value, capture_bindings, BoundValue::TimestampTz)
                    }
                    "JSON" => {
                        let value = row
                            .try_get::<SqlJson<Value>, _>(index)
                            .map_err(|_| BoundValue::row_decode_error())?
                            .0;
                        if capture_bindings {
                            let binding = match &value {
                                Value::Array(items) => BoundValue::Array {
                                    element_type: "json".into(),
                                    values: items.iter().map(|item| to_string(item).ok()).collect(),
                                },
                                _ => BoundValue::Json(value.clone()),
                            };
                            (value, Some(binding))
                        } else {
                            (value, None)
                        }
                    }
                    type_name => return Err(BoundValue::unmapped_column_error(type_name)),
                }
            };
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

    fn rows_affected(result: &MySqlQueryResult) -> u64 {
        result.rows_affected()
    }

    fn classify(error: &dyn DatabaseError) -> DataErrorClass {
        match error
            .try_downcast_ref::<MySqlDatabaseError>()
            .map(MySqlDatabaseError::number)
        {
            Some(1062 | 1205 | 1213) => DataErrorClass::Conflict,
            Some(1317 | 3024) => DataErrorClass::Timeout,
            Some(1044 | 1045 | 1698) => DataErrorClass::Credential,
            Some(1264 | 1292 | 1366 | 1406) => DataErrorClass::Unsupported,
            _ => DataErrorClass::Transient,
        }
    }

    async fn reserve_effect(
        connection: &mut MySqlConnection,
        key: &str,
    ) -> Result<Option<Value>, SqlxError> {
        let inserted = query(
            "INSERT IGNORE INTO flektor_sql_effects(effect_key, result) VALUES (?, JSON_ARRAY())",
        )
        .bind(key)
        .execute(&mut *connection)
        .await?;
        if inserted.rows_affected() == 1 {
            return Ok(None);
        }
        let stored: Option<SqlJson<Value>> =
            query_scalar("SELECT result FROM flektor_sql_effects WHERE effect_key = ?")
                .bind(key)
                .fetch_optional(connection)
                .await?;
        Ok(stored.map(|stored| stored.0))
    }

    async fn store_effect(
        connection: &mut MySqlConnection,
        key: &str,
        result: &Value,
    ) -> Result<(), SqlxError> {
        query("UPDATE flektor_sql_effects SET result = CAST(? AS JSON) WHERE effect_key = ?")
            .bind(result.to_string())
            .bind(key)
            .execute(connection)
            .await?;
        Ok(())
    }
}
