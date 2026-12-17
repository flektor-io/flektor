#![allow(unexpected_cfgs)]

extern crate self as provider_sql;

pub use flektor_sql::{config, contract, definition};

mod provider;

#[cfg(any(feature = "sql-postgres", feature = "sql-mysql"))]
pub(crate) mod router;

#[cfg(feature = "sql-postgres")]
pub(crate) mod postgres;

#[cfg(feature = "sql-mysql")]
pub(crate) mod mysql;

#[cfg(any(feature = "sql-postgres", feature = "sql-mysql"))]
pub use router::SqlCapabilityRouter;

#[cfg(feature = "sql-postgres")]
pub use postgres::{PostgresSqlProvider, SqlBinding, SqlPostgresSettings};

#[cfg(feature = "sql-mysql")]
pub use mysql::{MySqlProvider, SqlBinding as MySqlBinding, SqlMysqlSettings};

pub use config::{
    DatabaseConfig, DatabaseLimits, DatabaseOperation, SqlDriver, SqlParameter, SqlResultConfig,
    SqlTransactionConfig, SqlTransactionStatement, SqlValue,
};
pub use contract::{SqlInfrastructure, SqlInvocationContext, SqlRequest, SqlResponse};
pub use definition::{
    BATCH_CAPABILITY, BATCH_KIND, EXECUTE_CAPABILITY, EXECUTE_KIND, KIND, OWNER, QUERY_CAPABILITY,
    SqlConnector,
};
pub use provider::{Database, SqlPoolManager, SqlPoolPermit, SqlProvider};
