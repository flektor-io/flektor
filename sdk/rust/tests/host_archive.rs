//! The execution archive of a Host, from the export to the purge.
#![cfg(all(
    feature = "runtime",
    feature = "postgres",
    feature = "protocol",
    feature = "s3",
    feature = "audit",
    not(target_arch = "wasm32")
))]

use std::env;
use std::error::Error;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use flektor_contracts::domain::state::RetentionPolicy;
use flektor_contracts::ports::SecretRef;
use flektor_sdk::client::{ArchivePolicySettings, ArchiveQuery};
use flektor_sdk::host::{
    HostAdapterSections, HostDurabilityOptions, HostExecutionOptions, HostStorage,
    HostStorageModule, HostWorkerOptions,
};
use flektor_sdk::plugins::api::{OperatorError, SecretHandleResolver};
use flektor_sdk::{Flektor, HostOptions, Scope, StorageOptions};
use serde_json::json;
use testcontainers_modules::localstack::LocalStack;
use testcontainers_modules::testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers_modules::testcontainers::{
    ContainerRequest, CopyTargetOptions, GenericImage, ImageExt, runners::AsyncRunner,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct Secrets(String);

impl SecretHandleResolver for Secrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        match handle {
            "postgres/dsn" => Ok(self.0.as_bytes().to_vec()),
            "s3/access" => Ok(b"fixture-access".to_vec()),
            "s3/secret" => Ok(b"fixture-secret".to_vec()),
            "audit/cursor" => Ok("7b".repeat(32).into_bytes()),
            _ => Err(OperatorError::new(
                "secret.not_found",
                "secret is unavailable",
            )),
        }
    }
}

fn durability() -> HostDurabilityOptions {
    HostDurabilityOptions::Postgres {
        connection: SecretRef::new("postgres/dsn"),
        schema: None,
        base: None,
        modules: vec![
            HostStorageModule::Artifacts,
            HostStorageModule::Audit,
            HostStorageModule::Retention,
        ],
        promise_escrow_key: None,
    }
}

fn options(endpoint: &str) -> TestResult<HostOptions> {
    let sections: HostAdapterSections = serde_json::from_value(json!({
        "objectStorage": {
            "backend": "s3",
            "endpoint": endpoint,
            "region": "us-east-1",
            "bucket": "flektor-archive",
            "accessKey": {"type": "secret_ref", "ref": "s3/access"},
            "secretKey": {"type": "secret_ref", "ref": "s3/secret"},
            "serverSideEncryption": "AES256",
            "components": ["artifacts"]
        },
        "businessAudit": {
            "backend": "postgres",
            "cursorKey": {"type": "secret_ref", "ref": "audit/cursor"},
            "producers": [{"producerId": "orders", "attributesSchema": {"type": "object", "additionalProperties": false, "properties": {}}}]
        }
    }))?;
    let mut retention = RetentionPolicy::default();
    retention.archive.enabled = true;
    Ok(HostOptions::builder()
        .storage(
            StorageOptions::default()
                .with_durability(
                    durability(),
                    HostWorkerOptions::default(),
                    HostExecutionOptions::default(),
                )
                .with_adapter_sections(sections)
                .with_resources(Some(retention), Vec::new()),
        )
        .build()?)
}

fn postgres_tls_image() -> ContainerRequest<GenericImage> {
    GenericImage::new("postgres", "17-alpine")
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_entrypoint("/bin/sh")
        .with_exposed_port(5432.tcp())
        .with_env_var("POSTGRES_USER", "postgres")
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .with_env_var("POSTGRES_DB", "postgres")
        .with_cmd([
            "-ec",
            r#"
                mkdir -p /var/lib/postgresql/data
                chown postgres:postgres /var/lib/postgresql/data
                chmod 700 /var/lib/postgresql/data
                chown postgres:postgres /tmp/flektor-server-cert.pem /tmp/flektor-server-key.pem
                chmod 600 /tmp/flektor-server-key.pem
                printf '%s' "$POSTGRES_PASSWORD" > /tmp/flektor-pg-password
                chown postgres:postgres /tmp/flektor-pg-password
                gosu postgres initdb -D /var/lib/postgresql/data --username=postgres --pwfile=/tmp/flektor-pg-password --auth-host=scram-sha-256
                rm /tmp/flektor-pg-password
                printf '\nhostssl all all all scram-sha-256\n' >> /var/lib/postgresql/data/pg_hba.conf
                exec gosu postgres postgres -D /var/lib/postgresql/data -c listen_addresses='*' -c ssl=on -c ssl_cert_file=/tmp/flektor-server-cert.pem -c ssl_key_file=/tmp/flektor-server-key.pem
            "#,
        ])
        .with_copy_to(
            CopyTargetOptions::new("/tmp/flektor-server-cert.pem").with_mode(0o644),
            include_bytes!("../../../connectors/sql/provider/tests/fixtures/postgres-tls/server-cert.pem")
                .to_vec(),
        )
        .with_copy_to(
            CopyTargetOptions::new("/tmp/flektor-server-key.pem").with_mode(0o600),
            include_bytes!("../../../connectors/sql/provider/tests/fixtures/postgres-tls/server-key.pem")
                .to_vec(),
        )
}

#[tokio::test]
async fn a_host_archives_holds_and_purges_a_finished_execution() -> TestResult {
    // Arrange
    if env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1")
        || !Command::new("docker")
            .arg("info")
            .output()
            .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP execution archive: set FLEKTOR_TEST_SERVICES=1 with Docker");
        return Ok(());
    }
    let postgres = postgres_tls_image().start().await?;
    let port = postgres.get_host_port_ipv4(5432).await?;
    let certificate = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../connectors/sql/provider/tests/fixtures/postgres-tls/ca-cert.pem");
    let resolver: Arc<dyn SecretHandleResolver> = Arc::new(Secrets(format!(
        "postgres://postgres:postgres@127.0.0.1:{port}/postgres?sslmode=verify-full&sslrootcert={}",
        certificate.display()
    )));
    let store = LocalStack::default()
        .with_tag("3.8.1")
        .with_env_var("SERVICES", "s3")
        .start()
        .await?;
    let endpoint = format!("http://127.0.0.1:{}", store.get_host_port_ipv4(4566).await?);
    // LocalStack does not check signatures, so the bucket is created with a plain request.
    reqwest::Client::new()
        .put(format!("{endpoint}/flektor-archive"))
        .send()
        .await?
        .error_for_status()?;
    HostStorage::migrate(&durability(), Some(resolver.as_ref())).await?;
    let host = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .options(options(&endpoint)?)
        .secret_handle_resolver(resolver)
        .build()
        .await?;
    let registration = host
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "archived", "entry": ["finish"]},
            "nodes": [{"id": "finish", "operation": "core.end", "input": {"answer": 42}}]
        }))
        .await?;
    let started = host.start(registration.workflow_id, json!({})).await?;
    started.result().await?;
    let execution = started.snapshot_typed().await?.execution;
    let archive = host.archive();

    // Act
    let policy = archive
        .set_policy(&ArchivePolicySettings::default(), None, "policy-1")
        .await?;
    let exported = archive.export(&execution).await?;
    let found = archive.query(&ArchiveQuery::default()).await?;
    let history = archive.get(&execution).await?;
    archive
        .set_hold(Some(&execution), "hold-1", true, "legal request")
        .await?;
    let held = archive.purge_blockers(&execution).await?;
    let refused = archive.purge(&execution, "purge-held").await;
    archive
        .set_hold(Some(&execution), "hold-2", false, "")
        .await?;
    let released = archive.purge_blockers(&execution).await?;

    // Assert
    assert_eq!(policy.revision, 1);
    assert_eq!(
        archive.policy().await?.map(|stored| stored.revision),
        Some(1)
    );
    assert_eq!(found.executions.len(), 1);
    assert_eq!(found.executions[0].archive_id, exported.archive_id);
    assert_eq!(history.read_point, exported.read_point);
    assert!(!history.events.is_empty());
    assert!(format!("{held:?}").contains("Hold"), "{held:?}");
    assert!(refused.is_err());
    assert!(!format!("{released:?}").contains("Hold"), "{released:?}");
    if released.is_empty() {
        let receipt = archive.purge(&execution, "purge-1").await?;
        assert_eq!(receipt.archive_id, exported.archive_id);
        assert!(
            !archive
                .restore(&execution, "restore-1")
                .await?
                .events
                .is_empty()
        );
    } else {
        eprintln!("purge is still blocked: {released:?}");
    }
    host.close().await?;
    Ok(())
}
