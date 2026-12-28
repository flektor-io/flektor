use std::error::Error;

use flektor_sdk::client::{HostOptions, StorageOptions};
use flektor_sdk::host::{
    HostDurabilityOptions, HostExecutionOptions, HostStorage, HostWorkerOptions,
};
use serde_json::json;

/// Stores executions in the PostgreSQL database of `FLEKTOR_DATABASE_URL`.
pub async fn postgres_options() -> Result<HostOptions, Box<dyn Error>> {
    let durability: HostDurabilityOptions = serde_json::from_value(json!({
        "backend": "postgres",
        "connection": { "type": "secret_ref", "ref": "env:FLEKTOR_DATABASE_URL" },
        "schema": "flektor",
        "modules": ["schedules"]
    }))?;

    // Creates the tables that are missing. A production deployment does this before it starts.
    HostStorage::migrate(&durability, None).await?;

    let storage = StorageOptions::default().with_durability(
        durability,
        HostWorkerOptions::default(),
        HostExecutionOptions::default(),
    );

    Ok(HostOptions::builder().storage(storage).build()?)
}
