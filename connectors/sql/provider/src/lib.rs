#![allow(unexpected_cfgs)]

extern crate self as provider_sql;

pub use flektor_sql::{config, contract, definition};

mod provider;

#[cfg(any(feature = "sql-postgres", feature = "sql-mysql"))]
pub(crate) mod router;

#[cfg(any(feature = "sql-postgres", feature = "sql-mysql"))]
pub(crate) mod engine;

#[cfg(feature = "sql-postgres")]
pub(crate) mod postgres;

#[cfg(feature = "sql-mysql")]
pub(crate) mod mysql;

#[cfg(any(feature = "sql-postgres", feature = "sql-mysql"))]
pub use router::SqlCapabilityRouter;

#[cfg(feature = "sql-postgres")]
pub use engine::{SqlBinding, SqlSettings as SqlPostgresSettings};

#[cfg(feature = "sql-postgres")]
pub use postgres::PostgresSqlProvider;

#[cfg(feature = "sql-mysql")]
pub use engine::{SqlBinding as MySqlBinding, SqlSettings as SqlMysqlSettings};

#[cfg(feature = "sql-mysql")]
pub use mysql::MySqlProvider;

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
