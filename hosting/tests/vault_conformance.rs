#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::process::Command as ProcessCommand;
use std::sync::Arc;
use std::time::{Duration, Instant};
use testcontainers_modules::testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{GenericImage, ImageExt};

use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::ports::{SecretError, SecretProvider, SecretStorePort, SecretString};
use reqwest::Client;
use serde_json::{Value, json};
use testcontainers_modules::hashicorp_vault::HashicorpVault;
use url::Url;

use flektor_contracts::tls;
use flektor_host::secrets::vault::{
    VaultAuthentication, VaultOptions, VaultSecretProvider, VaultSecretStore,
};

struct RootToken;

#[async_trait::async_trait]
impl SecretProvider for RootToken {
    async fn resolve(&self, name: &str) -> Result<SecretString, SecretError> {
        if name == "test:vault-root" {
            Ok(SecretString::new("myroot"))
        } else {
            Err(SecretError::NotFound(String::new()))
        }
    }
}

#[tokio::test]
async fn vault_kv2_provider_and_store_conform_against_development_server() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP Vault conformance: set FLEKTOR_TEST_SERVICES=1 to run services");
        return;
    }
    if !ProcessCommand::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP Vault conformance: Docker is unavailable");
        return;
    }

    // Arrange
    let container = HashicorpVault::default()
        .start()
        .await
        .expect("start Vault development server");
    let port = container
        .get_host_port_ipv4(8200)
        .await
        .expect("mapped Vault port");
    let address = format!("http://127.0.0.1:{port}");
    tls::initialize_tls_provider().expect("install the TLS provider");
    let client = Client::new();
    let seed = client
        .post(format!("{address}/v1/secret/data/flektor-conformance"))
        .header("X-Vault-Token", "myroot")
        .json(&json!({"data": {"api_key": "development-secret"}, "options": {"cas": 0}}))
        .send()
        .await
        .expect("seed KV v2 secret");
    assert!(
        seed.status().is_success(),
        "Vault KV v2 is mounted in dev mode"
    );
    let next = client
        .post(format!("{address}/v1/secret/data/flektor-conformance"))
        .header("X-Vault-Token", "myroot")
        .json(&json!({"data": {"api_key": "rotated-secret"}}))
        .send()
        .await
        .expect("write next KV v2 version");
    assert!(next.status().is_success(), "write next KV v2 version");
    let metadata = client
        .post(format!("{address}/v1/secret/metadata/flektor-conformance"))
        .header("X-Vault-Token", "myroot")
        .json(&json!({
            "custom_metadata": {
                "flektor_current_version": "1",
                "flektor_next_version": "2"
            }
        }))
        .send()
        .await
        .expect("set Vault rotation pointers");
    assert!(
        metadata.status().is_success(),
        "set Vault rotation pointers"
    );
    let options = VaultOptions::new(
        Url::parse(&address).expect("Vault URL"),
        "secret",
        VaultAuthentication::Token {
            token_handle: "test:vault-root".into(),
        },
    );
    let provider =
        Arc::new(VaultSecretProvider::new(options, Arc::new(RootToken)).expect("Vault provider"));
    let store = VaultSecretStore::new(&provider);
    let context = NodeContext::new();

    // Act
    let window = provider
        .rotation("flektor-conformance#api_key")
        .await
        .expect("read KV v2 rotation metadata");
    let in_flight = provider
        .resolve(&window.current.reference)
        .await
        .expect("resolve pinned current version");
    let next_secret = provider
        .resolve(
            &window
                .next
                .as_ref()
                .expect("configured next version")
                .reference,
        )
        .await
        .expect("resolve pinned next version");
    let first = store
        .put(
            &context,
            "conformance-key",
            SecretString::new("stored-value"),
        )
        .await
        .expect("store with CAS");
    let repeated = store
        .put(
            &context,
            "conformance-key",
            SecretString::new("stored-value"),
        )
        .await
        .expect("repeat idempotent store");
    let conflict = store
        .put(
            &context,
            "conformance-key",
            SecretString::new("other-value"),
        )
        .await;
    let resolved = store
        .resolve(&context, &first)
        .await
        .expect("resolve stored secret");

    // Assert
    assert_eq!(
        window.current.reference,
        "vault:secret/flektor-conformance#api_key?version=1"
    );
    assert_eq!(in_flight.expose(), "development-secret");
    assert_eq!(next_secret.expose(), "rotated-secret");
    assert_eq!(in_flight.expose(), "development-secret");
    assert_eq!(first, repeated);
    assert!(matches!(conflict, Err(SecretError::Provider(_))));
    assert_eq!(resolved.expose(), "stored-value");
    drop(container);
}

/// PERF-19 WP2: the latency of one warm resolution against a Vault development server, the cost a
/// remote secret backend adds each time a resolution reaches it.
#[tokio::test]
#[ignore = "measurement: run with FLEKTOR_TEST_SERVICES=1 in the release profile and --nocapture"]
async fn vault_warm_resolution_latency() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP Vault measurement: set FLEKTOR_TEST_SERVICES=1 to run services");
        return;
    }

    // Arrange
    let container = HashicorpVault::default()
        .start()
        .await
        .expect("start Vault development server");
    let port = container
        .get_host_port_ipv4(8200)
        .await
        .expect("mapped Vault port");
    let address = format!("http://127.0.0.1:{port}");
    tls::initialize_tls_provider().expect("install the TLS provider");
    let seed = Client::new()
        .post(format!("{address}/v1/secret/data/flektor-measurement"))
        .header("X-Vault-Token", "myroot")
        .json(&json!({"data": {"dsn": "postgres://user:password@database:5432/app?sslmode=require&application_name=flektor"}}))
        .send()
        .await
        .expect("seed KV v2 secret");
    assert!(seed.status().is_success(), "seed KV v2 secret");
    let provider = VaultSecretProvider::new(
        VaultOptions::new(
            Url::parse(&address).expect("Vault URL"),
            "secret",
            VaultAuthentication::Token {
                token_handle: "test:vault-root".into(),
            },
        ),
        Arc::new(RootToken),
    )
    .expect("Vault provider");
    for _ in 0..20 {
        provider
            .resolve("flektor-measurement#dsn")
            .await
            .expect("warm resolution");
    }
    let mut vault = Vec::with_capacity(500);
    let mut in_memory = Vec::with_capacity(500);

    // Act
    for _ in 0..500 {
        let started = Instant::now();
        let secret = provider
            .resolve("flektor-measurement#dsn")
            .await
            .expect("Vault resolution");
        vault.push(started.elapsed());
        assert!(!secret.expose().is_empty());
        let started = Instant::now();
        RootToken
            .resolve("test:vault-root")
            .await
            .expect("in-memory resolution");
        in_memory.push(started.elapsed());
    }

    // Assert
    vault.sort_unstable();
    in_memory.sort_unstable();
    let micros = |samples: &[Duration], percent: usize| {
        samples[(samples.len() - 1) * percent / 100].as_secs_f64() * 1e6
    };
    println!(
        "{}",
        json!({
            "lane": "perf19_wp2_vault_resolution",
            "samples": vault.len(),
            "vaultMicrosP50": micros(&vault, 50),
            "vaultMicrosP90": micros(&vault, 90),
            "vaultMicrosP99": micros(&vault, 99),
            "inMemoryMicrosP50": micros(&in_memory, 50),
        })
    );
    assert!(micros(&vault, 50) > micros(&in_memory, 50));
    drop(container);
}

/// Vault and OpenBao answer the same API, so one scenario covers both.
#[tokio::test]
async fn vault_and_openbao_serve_app_role_deny_other_paths_and_report_an_outage() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP Vault conformance: set FLEKTOR_TEST_SERVICES=1 to run services");
        return;
    }
    tls::initialize_tls_provider().expect("install the TLS provider");
    for (image, tag, token_variable) in [
        ("hashicorp/vault", "1.20", "VAULT_DEV_ROOT_TOKEN_ID"),
        ("openbao/openbao", "2.4", "BAO_DEV_ROOT_TOKEN_ID"),
    ] {
        // Arrange
        let container = GenericImage::new(image, tag)
            .with_exposed_port(8200.tcp())
            .with_wait_for(WaitFor::seconds(3))
            .with_env_var(token_variable, "myroot")
            .start()
            .await
            .expect("start development server");
        let port = container
            .get_host_port_ipv4(8200)
            .await
            .expect("mapped port");
        let address = format!("http://127.0.0.1:{port}");
        let server = DevServer {
            client: Client::new(),
            address: address.clone(),
        };
        server
            .post("secret/data/allowed", json!({"data": {"value": "granted"}}))
            .await;
        server
            .post(
                "secret/data/forbidden",
                json!({"data": {"value": "hidden"}}),
            )
            .await;
        server
            .post("sys/auth/approle", json!({"type": "approle"}))
            .await;
        server
            .post(
                "sys/policies/acl/reader",
                json!({"policy": "path \"secret/data/allowed\" { capabilities = [\"read\"] }"}),
            )
            .await;
        server
            .post(
                "auth/approle/role/host",
                json!({"token_policies": "reader"}),
            )
            .await;
        let role_id = server.get("auth/approle/role/host/role-id").await;
        let secret_id = server
            .post("auth/approle/role/host/secret-id", json!({}))
            .await;
        let credentials = AppRoleCredentials {
            role_id: role_id["data"]["role_id"].as_str().expect("role id").into(),
            secret_id: secret_id["data"]["secret_id"]
                .as_str()
                .expect("secret id")
                .into(),
        };
        let mut options = VaultOptions::new(
            Url::parse(&address).expect("URL"),
            "secret",
            VaultAuthentication::AppRole {
                role_id_handle: "test:role-id".into(),
                secret_id_handle: "test:secret-id".into(),
                mount: "approle".into(),
            },
        );
        options.request_timeout = Duration::from_secs(1);
        options.max_retries = 0;
        let provider =
            VaultSecretProvider::new(options, Arc::new(credentials)).expect("Vault provider");

        // Act
        let allowed = provider.resolve("allowed#value").await;
        let forbidden = provider.resolve("forbidden#value").await;
        drop(container);
        let outage = provider.resolve("allowed#value").await;

        // Assert
        assert_eq!(allowed.expect("granted secret").expose(), "granted");
        assert!(matches!(forbidden, Err(SecretError::Denied)), "{image}");
        let outage = outage.expect_err("the server is gone");
        assert!(matches!(outage, SecretError::Unavailable(_)), "{image}");
        assert!(!outage.to_string().contains(&address), "{image}");
    }
}

struct DevServer {
    client: Client,
    address: String,
}

impl DevServer {
    async fn post(&self, path: &str, body: Value) -> Value {
        let response = self
            .client
            .post(format!("{}/v1/{path}", self.address))
            .header("X-Vault-Token", "myroot")
            .json(&body)
            .send()
            .await
            .expect("configure the server");
        assert!(response.status().is_success(), "{path}");
        let text = response.text().await.expect("response body");
        serde_json::from_str(&text).unwrap_or(Value::Null)
    }

    async fn get(&self, path: &str) -> Value {
        let response = self
            .client
            .get(format!("{}/v1/{path}", self.address))
            .header("X-Vault-Token", "myroot")
            .send()
            .await
            .expect("read the server");
        assert!(response.status().is_success(), "{path}");
        let text = response.text().await.expect("response body");
        serde_json::from_str(&text).expect("JSON response")
    }
}

struct AppRoleCredentials {
    role_id: String,
    secret_id: String,
}

#[async_trait::async_trait]
impl SecretProvider for AppRoleCredentials {
    async fn resolve(&self, name: &str) -> Result<SecretString, SecretError> {
        match name {
            "test:role-id" => Ok(SecretString::new(&self.role_id)),
            "test:secret-id" => Ok(SecretString::new(&self.secret_id)),
            _ => Err(SecretError::NotFound(String::new())),
        }
    }
}
