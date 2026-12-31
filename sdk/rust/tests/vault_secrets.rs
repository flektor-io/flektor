//! A Host that reads its PostgreSQL connection from Vault.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var;
use std::path::Path;

use flektor_contracts::ports::SecretRef;
use flektor_sdk::host::{HostDurabilityOptions, HostStorage};
use flektor_sdk::plugins::api::{OperatorError, SecretHandleResolver};
use flektor_sdk::{Flektor, HostOptions, Scope};
use reqwest::Client;
use serde_json::{Value, json};
use testcontainers_modules::hashicorp_vault::HashicorpVault;
use testcontainers_modules::testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{
    ContainerRequest, CopyTargetOptions, GenericImage, ImageExt,
};

/// Cargo sets this variable for every test, so the test needs no other setup.
const TOKEN_VARIABLE: &str = "CARGO_PKG_NAME";

/// Schema migrations run before the Host and use the DSN of the operator.
struct MigrationDsn(String);

impl SecretHandleResolver for MigrationDsn {
    fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
        Ok(self.0.clone().into_bytes())
    }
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

fn options(address: &str, connection: &str) -> HostOptions {
    let reference = |name: &str| json!({ "type": "secret_ref", "ref": name });
    let options: Value = json!({
        "secrets": {
            "backend": "vault",
            "address": address,
            "authentication": {
                "method": "token",
                "token": reference(&format!("env:{TOKEN_VARIABLE}")),
            },
        },
        "durability": { "backend": "postgres", "connection": reference(connection) },
    });
    serde_json::from_value(options).expect("Host options")
}

#[tokio::test]
async fn a_host_connects_with_the_dsn_that_vault_holds() {
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP Vault Host test: set FLEKTOR_TEST_SERVICES=1 to run services");
        return;
    }

    // Arrange
    let token = var(TOKEN_VARIABLE).expect("Cargo package name");
    let postgres = postgres_tls_image()
        .start()
        .await
        .expect("start PostgreSQL");
    let database = postgres
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let vault = HashicorpVault::default()
        .with_env_var("VAULT_DEV_ROOT_TOKEN_ID", &token)
        .start()
        .await
        .expect("start Vault");
    let port = vault
        .get_host_port_ipv4(8200)
        .await
        .expect("mapped Vault port");
    let address = format!("http://127.0.0.1:{port}");
    let certificate = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../connectors/sql/provider/tests/fixtures/postgres-tls/ca-cert.pem");
    let dsn = format!(
        "postgres://postgres:postgres@127.0.0.1:{database}/postgres?sslmode=verify-full&sslrootcert={}",
        certificate.display()
    );
    let seeded = Client::new()
        .post(format!("{address}/v1/secret/data/host"))
        .header("X-Vault-Token", &token)
        .json(&json!({ "data": { "dsn": &dsn } }))
        .send()
        .await
        .expect("seed the DSN");
    assert!(seeded.status().is_success());
    let durability = HostDurabilityOptions::Postgres {
        connection: SecretRef::new("env:DSN"),
        schema: None,
        base: Default::default(),
        modules: Vec::new(),
        promise_escrow_key: None,
    };
    HostStorage::migrate(&durability, Some(&MigrationDsn(dsn.clone())))
        .await
        .expect("migrate the schema");
    let scope = || Scope::new("test-org", "vault-project", "test");

    // Act
    let started = Flektor::builder(scope())
        .options(options(&address, "vault:host#dsn"))
        .build()
        .await;
    let missing = Flektor::builder(scope())
        .options(options(&address, "vault:host#absent"))
        .build()
        .await;

    // Assert
    let started = started.map(drop);
    assert!(started.is_ok(), "{started:?}");
    let missing = missing
        .map(drop)
        .expect_err("an absent secret stops startup");
    assert!(!format!("{missing:?}").contains("postgres:postgres"));
}
