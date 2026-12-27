//! Opt-in, provisioning and completion records of the PostgreSQL service tests.

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::{var as EnvVar, var_os as EnvVarOs};
use std::fs::write as WriteFile;
use std::path::PathBuf;
use std::process::Command;

use flektor_host::storage_postgres_implementation::PostgresStorage;

/// Reports whether this run requested services. An opt-out is a skip.
///
/// # Panics
///
/// Panics when services are requested and the Docker daemon is unavailable. The message omits the
/// Docker output, which can name hosts and credentials.
pub(crate) fn services_requested(suite: &str) -> bool {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP {suite}: set FLEKTOR_TEST_SERVICES=1 to run services");
        return false;
    }
    let docker_available = Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success());
    assert!(
        docker_available,
        "{suite}: services were requested, but `docker info` failed"
    );
    true
}

/// Records that `case` passed its assertions, with the version of the database that served it.
///
/// Does nothing unless `FLEKTOR_TEST_RECEIPT_DIR` names a directory.
pub(crate) async fn record_completion(case: &str, storage: &PostgresStorage) {
    let Some(directory) = EnvVarOs("FLEKTOR_TEST_RECEIPT_DIR") else {
        return;
    };
    let version: String = sqlx::query_scalar("SHOW server_version")
        .fetch_one(storage.pool())
        .await
        .expect("database version");
    WriteFile(PathBuf::from(directory).join(case), version).expect("write completion record");
}
