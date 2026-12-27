use std::collections::BTreeMap;

use flektor_plugin_sdk::{ConnectorErrorKind, DataErrorClass, OperatorError, PayloadRef};
use serde::{Deserialize, Serialize};
use serde_json::Value;

const MAX_SQL_ARRAY_PARAMETER_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SqlDriver {
    Postgres,
    Mysql,
    Snowflake,
    Duckdb,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DatabaseOperation {
    #[default]
    Query,
    Execute,
    Batch,
    Transaction,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum SqlValue {
    Null,
    Boolean {
        value: bool,
    },
    Integer {
        value: String,
    },
    Float {
        value: String,
    },
    Decimal {
        value: String,
    },
    Text {
        value: String,
    },
    Bytes {
        value: PayloadRef,
    },
    Date {
        value: String,
    },
    Timestamp {
        value: String,
    },
    Uuid {
        value: String,
    },
    Time {
        value: String,
    },
    TimestampTz {
        value: String,
    },
    Interval {
        value: String,
    },
    Array {
        element_type: String,
        values: Vec<SqlValue>,
    },
    Json {
        value: Value,
    },
    Reference {
        statement_index: usize,
        row_index: usize,
        column_name: String,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub struct SqlParameter {
    pub name: String,
    pub value: SqlValue,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub struct SqlResultConfig {
    #[serde(default = "default_result_mode")]
    pub mode: String,
    #[serde(default = "default_row_format")]
    pub row_format: String,
    #[serde(default = "default_max_rows")]
    pub max_rows: usize,
    #[serde(default = "default_max_bytes")]
    pub max_bytes: usize,
}

fn default_result_mode() -> String {
    "inline".into()
}

fn default_row_format() -> String {
    "jsonl".into()
}

fn default_max_rows() -> usize {
    100_000
}

fn default_max_bytes() -> usize {
    64 * 1024 * 1024
}

impl Default for SqlResultConfig {
    fn default() -> Self {
        Self {
            mode: default_result_mode(),
            row_format: default_row_format(),
            max_rows: default_max_rows(),
            max_bytes: default_max_bytes(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub struct SqlTransactionConfig {
    #[serde(default)]
    pub mode: String,
    #[serde(default)]
    pub isolation: Option<String>,
    #[serde(default, rename = "readOnly")]
    pub read_only: bool,
}

impl Default for SqlTransactionConfig {
    fn default() -> Self {
        Self {
            mode: "none".into(),
            isolation: None,
            read_only: false,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SqlTransactionStatement {
    pub statement: String,
    #[serde(default)]
    pub params: Vec<SqlParameter>,
    #[serde(default)]
    pub result: SqlResultConfig,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct DatabaseLimits {
    pub max_rows: usize,
    pub max_bytes: usize,
    pub timeout: u64,
    pub page_size: Option<usize>,
    pub max_connections: u32,
    pub min_connections: u32,
    pub acquire_timeout: u64,
    pub idle_timeout: u64,
}

impl Default for DatabaseLimits {
    fn default() -> Self {
        Self {
            max_rows: 100_000,
            max_bytes: 64 * 1024 * 1024,
            timeout: 30_000,
            page_size: None,
            max_connections: 10,
            min_connections: 0,
            acquire_timeout: 5_000,
            idle_timeout: 300_000,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct DatabaseConfig {
    pub connection_profile: String,
    pub driver_profile: Option<SqlDriver>,
    #[serde(default)]
    pub operation: DatabaseOperation,
    #[serde(default)]
    pub statement: String,
    #[serde(default)]
    pub statements: Vec<SqlTransactionStatement>,
    #[serde(default)]
    pub statement_timeout_ms: Option<u64>,
    #[serde(default)]
    pub placeholder_style: String,
    #[serde(default)]
    pub params: Vec<SqlParameter>,
    #[serde(default)]
    pub parameter_sets: Vec<BTreeMap<String, SqlValue>>,
    #[serde(default)]
    pub result: SqlResultConfig,
    #[serde(default)]
    pub transaction: SqlTransactionConfig,
    #[serde(default = "default_idempotency_mode")]
    pub idempotency_mode: String,
}

fn default_idempotency_mode() -> String {
    "unsafe".into()
}

impl DatabaseConfig {
    pub fn validate(&self) -> Result<(), OperatorError> {
        if self.connection_profile.trim().is_empty() {
            return Err(OperatorError::invalid("SQL requires connection_profile"));
        }
        if self.connection_profile.len() > 256
            || self.connection_profile.contains(['\0', '/', '\\'])
        {
            return Err(OperatorError::invalid("SQL connection_profile is invalid"));
        }
        if !matches!(
            &self.driver_profile,
            Some(SqlDriver::Postgres | SqlDriver::Mysql)
        ) {
            return Err(OperatorError::new(
                DataErrorClass::Unsupported.code(),
                "SQL driver is not operational; select postgres or mysql",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        if self
            .statement_timeout_ms
            .is_some_and(|timeout| timeout == 0 || timeout > 300_000)
        {
            return Err(OperatorError::invalid("SQL operation timeout is invalid"));
        }
        let valid_statement = |statement: &str| {
            !statement.trim().is_empty()
                && statement.len() <= 64 * 1024
                && !statement.contains("{{")
        };
        match &self.operation {
            DatabaseOperation::Transaction => {
                if !self.statement.is_empty()
                    || self.statements.is_empty()
                    || self.statements.len() > 64
                {
                    return Err(OperatorError::invalid(
                        "SQL transaction must contain 1 to 64 statements",
                    ));
                }
                for (index, statement) in self.statements.iter().enumerate() {
                    if !valid_statement(&statement.statement)
                        || statement.params.len() > 1_000
                        || !matches!(statement.result.mode.as_str(), "inline" | "artifact")
                        || statement.result.row_format != "jsonl"
                        || statement.result.max_rows == 0
                        || statement.result.max_rows > 1_000_000
                        || statement.result.max_bytes == 0
                        || statement.result.max_bytes > 512 * 1024 * 1024
                    {
                        return Err(OperatorError::invalid(
                            "SQL transaction statement is outside the bounded contract",
                        ));
                    }
                    for parameter in &statement.params {
                        parameter.value.validate()?;
                        if let SqlValue::Reference {
                            statement_index,
                            column_name,
                            ..
                        } = &parameter.value
                            && (*statement_index >= index || column_name.trim().is_empty())
                        {
                            return Err(OperatorError::invalid(
                                "SQL transaction reference must name an earlier result column",
                            ));
                        }
                    }
                }
            }
            _ if !valid_statement(&self.statement) || !self.statements.is_empty() => {
                return Err(OperatorError::invalid(
                    "SQL statement is outside the bounded parameterized contract",
                ));
            }
            _ => {}
        }
        if !matches!(
            self.placeholder_style.as_str(),
            "" | "named_colon" | "positional"
        ) {
            return Err(OperatorError::invalid("SQL placeholder_style is invalid"));
        }
        if self.params.len() > 1_000 || self.parameter_sets.len() > 1_000 {
            return Err(OperatorError::invalid("SQL parameter bounds are invalid"));
        }
        if !matches!(self.idempotency_mode.as_str(), "unsafe" | "ledger")
            || (matches!(&self.operation, DatabaseOperation::Query)
                && self.idempotency_mode != "unsafe")
        {
            return Err(OperatorError::invalid(
                "SQL write idempotency mode is invalid",
            ));
        }
        let mut names = BTreeMap::new();
        for parameter in &self.params {
            if parameter.name.trim().is_empty()
                || names.insert(parameter.name.clone(), ()).is_some()
            {
                return Err(OperatorError::new(
                    "FLEKTOR.SQL.DUPLICATE_PARAMETER",
                    "SQL parameter names must be unique",
                )
                .with_kind(ConnectorErrorKind::Conflict));
            }
            if matches!(&parameter.value, SqlValue::Reference { .. })
                && !matches!(&self.operation, DatabaseOperation::Transaction)
            {
                return Err(OperatorError::invalid(
                    "SQL result references are only valid inside a transaction",
                ));
            }
            parameter.value.validate()?;
        }
        for set in &self.parameter_sets {
            if set.is_empty() || set.len() > 256 {
                return Err(OperatorError::invalid("SQL parameter set is invalid"));
            }
            for value in set.values() {
                value.validate()?;
            }
        }
        if !matches!(self.result.mode.as_str(), "inline" | "artifact")
            || self.result.row_format != "jsonl"
            || self.result.max_rows == 0
            || self.result.max_rows > 1_000_000
            || self.result.max_bytes == 0
            || self.result.max_bytes > 512 * 1024 * 1024
        {
            return Err(OperatorError::invalid("SQL result bounds are invalid"));
        }
        if !matches!(self.transaction.mode.as_str(), "" | "none" | "required")
            || self.transaction.isolation.as_deref().is_some_and(|value| {
                !matches!(value, "read_committed" | "repeatable_read" | "serializable")
            })
        {
            return Err(OperatorError::invalid("SQL transaction scope is invalid"));
        }
        if !self.params.is_empty() && matches!(&self.operation, DatabaseOperation::Transaction) {
            return Err(OperatorError::invalid(
                "SQL transaction parameters belong to individual statements",
            ));
        }
        Ok(())
    }
}

impl SqlValue {
    fn validate(&self) -> Result<(), OperatorError> {
        match self {
            Self::Integer { value } | Self::Decimal { value }
                if value.len() > 256 || value.trim().is_empty() =>
            {
                Err(OperatorError::invalid("SQL numeric value is invalid"))
            }
            Self::Float { value }
                if value.len() > 256
                    || value.trim().is_empty()
                    || value.parse::<f64>().is_err() =>
            {
                Err(OperatorError::invalid(
                    "SQL floating point value is invalid",
                ))
            }
            Self::Bytes { value } => value.validate(),
            Self::Text { value }
            | Self::Date { value }
            | Self::Timestamp { value }
            | Self::Uuid { value }
            | Self::Time { value }
            | Self::TimestampTz { value }
            | Self::Interval { value }
                if value.len() > 16 * 1024 || value.is_empty() =>
            {
                Err(OperatorError::invalid("SQL scalar value is invalid"))
            }
            Self::Json { value }
                if serde_json::to_vec(value).map_or(true, |bytes| bytes.len() > 256 * 1024) =>
            {
                Err(OperatorError::invalid("SQL JSON value is too large"))
            }
            Self::Array {
                element_type,
                values,
            } if values.len() > 100_000
                || !matches!(
                    element_type.as_str(),
                    "boolean"
                        | "integer"
                        | "float"
                        | "decimal"
                        | "text"
                        | "bytes"
                        | "uuid"
                        | "date"
                        | "time"
                        | "timestamp"
                        | "timestamp_tz"
                        | "interval"
                        | "json"
                )
                || values
                    .iter()
                    .map(Self::estimated_bytes)
                    .fold(0usize, usize::saturating_add)
                    > MAX_SQL_ARRAY_PARAMETER_BYTES
                || values.iter().any(|value| {
                    !matches!(value, Self::Null) && !value.matches_array_type(element_type)
                }) =>
            {
                Err(OperatorError::invalid("SQL array value is invalid"))
            }
            Self::Reference { column_name, .. }
                if column_name.trim().is_empty() || column_name.len() > 256 =>
            {
                Err(OperatorError::invalid("SQL result reference is invalid"))
            }
            _ => Ok(()),
        }
    }

    fn matches_array_type(&self, element_type: &str) -> bool {
        matches!(
            (element_type, self),
            ("boolean", Self::Boolean { .. })
                | ("integer", Self::Integer { .. })
                | ("float", Self::Float { .. })
                | ("decimal", Self::Decimal { .. })
                | ("text", Self::Text { .. })
                | ("bytes", Self::Bytes { .. })
                | ("uuid", Self::Uuid { .. })
                | ("date", Self::Date { .. })
                | ("time", Self::Time { .. })
                | ("timestamp", Self::Timestamp { .. })
                | ("timestamp_tz", Self::TimestampTz { .. })
                | ("interval", Self::Interval { .. })
                | ("json", Self::Json { .. })
        )
    }

    fn estimated_bytes(&self) -> usize {
        match self {
            Self::Null => 0,
            Self::Boolean { .. } => 1,
            Self::Integer { value }
            | Self::Float { value }
            | Self::Decimal { value }
            | Self::Text { value }
            | Self::Date { value }
            | Self::Timestamp { value }
            | Self::Uuid { value }
            | Self::Time { value }
            | Self::TimestampTz { value }
            | Self::Interval { value } => value.len(),
            Self::Bytes { value } => match value {
                PayloadRef::Inline { value } => serde_json::to_vec(value)
                    .map(|bytes| bytes.len())
                    .unwrap_or(usize::MAX),
                PayloadRef::Artifact { size_bytes, .. } => {
                    usize::try_from(*size_bytes).unwrap_or(usize::MAX)
                }
                // An unknown payload kind counts as over every limit.
                _ => usize::MAX,
            },
            Self::Json { value } => serde_json::to_vec(value)
                .map(|bytes| bytes.len())
                .unwrap_or(usize::MAX),
            Self::Array { values, .. } => values
                .iter()
                .map(Self::estimated_bytes)
                .fold(0usize, usize::saturating_add),
            Self::Reference { column_name, .. } => column_name.len(),
        }
    }
}

#[cfg(test)]
mod tests {
    use flektor_plugin_sdk::DataErrorClass;
    use serde_json::json;

    use crate::sql::config::{
        DatabaseConfig, DatabaseOperation, SqlDriver, SqlResultConfig, SqlTransactionConfig,
    };

    #[test]
    fn validation_accepts_bounded_sql_configuration() {
        // Arrange
        let config = DatabaseConfig {
            connection_profile: "database:orders".into(),
            driver_profile: Some(SqlDriver::Postgres),
            statement: "select 1".into(),
            statements: Vec::new(),
            statement_timeout_ms: None,
            operation: DatabaseOperation::Query,
            placeholder_style: String::new(),
            params: Vec::new(),
            parameter_sets: Vec::new(),
            result: SqlResultConfig::default(),
            transaction: SqlTransactionConfig::default(),
            idempotency_mode: "unsafe".into(),
        };

        // Act
        let result = config.validate();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn validation_preserves_sql_error_codes() {
        // Arrange
        let config = DatabaseConfig {
            connection_profile: "database:orders".into(),
            driver_profile: Some(SqlDriver::Snowflake),
            statement: "select 1".into(),
            statements: Vec::new(),
            statement_timeout_ms: None,
            operation: DatabaseOperation::Query,
            placeholder_style: String::new(),
            params: Vec::new(),
            parameter_sets: Vec::new(),
            result: SqlResultConfig::default(),
            transaction: SqlTransactionConfig::default(),
            idempotency_mode: "unsafe".into(),
        };

        // Act
        let result = config.validate();

        // Assert
        assert_eq!(
            result.expect_err("unsupported driver").code,
            DataErrorClass::Unsupported.code()
        );
    }

    #[test]
    fn driver_must_be_explicit_and_operational_drivers_are_accepted() {
        // Arrange
        let missing_driver: DatabaseConfig = serde_json::from_value(json!({
            "connectionProfile": "orders",
            "statement": "SELECT 1"
        }))
        .expect("config without a driver parses");
        let sqlite_error = serde_json::from_value::<DatabaseConfig>(json!({
            "connectionProfile": "orders",
            "driverProfile": "sqlite",
            "statement": "SELECT 1"
        }))
        .expect_err("removed SQLite driver must be rejected during deserialization");
        let mysql_driver: DatabaseConfig = serde_json::from_value(json!({
            "connectionProfile": "orders",
            "driverProfile": "mysql",
            "statement": "SELECT 1"
        }))
        .expect("MySQL config parses");

        // Act
        let missing_error = missing_driver
            .validate()
            .expect_err("a driver must be named explicitly");
        let mysql_result = mysql_driver.validate();

        // Assert
        assert_eq!(missing_error.code, DataErrorClass::Unsupported.code());
        assert!(missing_error.message.contains("not operational"));
        assert!(mysql_result.is_ok());
        assert!(sqlite_error.to_string().contains("sqlite"));
    }

    #[test]
    fn transaction_accepts_only_references_to_earlier_result_rows() {
        // Arrange
        let valid: DatabaseConfig = serde_json::from_value(json!({
            "connectionProfile": "orders",
            "driverProfile": "postgres",
            "operation": "transaction",
            "transaction": {"mode": "required", "readOnly": false},
            "statements": [
                {"statement": "SELECT 42 AS order_id"},
                {
                    "statement": "UPDATE orders SET seen = true WHERE id = :id",
                    "params": [{
                        "name": "id",
                        "value": {
                            "type": "reference",
                            "statement_index": 0,
                            "row_index": 0,
                            "column_name": "order_id"
                        }
                    }]
                }
            ]
        }))
        .expect("transaction config parses");
        let forward: DatabaseConfig = serde_json::from_value(json!({
            "connectionProfile": "orders",
            "driverProfile": "postgres",
            "operation": "transaction",
            "statements": [
                {"statement": "SELECT 42"},
                {
                    "statement": "SELECT :id",
                    "params": [{
                        "name": "id",
                        "value": {
                            "type": "reference",
                            "statement_index": 1,
                            "row_index": 0,
                            "column_name": "id"
                        }
                    }]
                }
            ]
        }))
        .expect("transaction config parses before validation");

        // Act
        let valid_result = valid.validate();
        let forward_result = forward.validate();

        // Assert
        assert!(valid_result.is_ok());
        assert!(forward_result.is_err());
    }
}
