#![allow(unexpected_cfgs)]

extern crate self as provider_dataframe;

pub use flektor_dataframe::{config, contract, definition};

mod provider;

#[cfg(feature = "dataframe")]
mod polars_engine;

pub use config::{DataFrameConfig, DataFrameError};
pub use contract::{
    DataFrameInfrastructure, DataFrameInvocationContext, DataFrameRequest, DataFrameResponse,
};
pub use definition::{CAPABILITY, DataframeConnector, KIND, OWNER, SQL_QUERY_CAPABILITY};
pub use provider::DataFrameProvider;
