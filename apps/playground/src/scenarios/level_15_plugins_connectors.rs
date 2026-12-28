use chrono::Duration;
use chrono::{TimeZone, Utc};
use flektor_connector_sql_provider::SqlProvider;
use flektor_data_validation::DataValidationConnector;
use flektor_decision_table::DecisionTableConnector;
use flektor_host::plugin_manager::{
    PluginArtifact, PluginArtifactLane, PluginArtifactMode, PluginIndex, PluginIndexEntry,
    PluginPackageMetadata, PluginPackageType, PluginPermissions, PluginProvenance,
};
use flektor_plugin_sdk::{ComponentExecutionPolicy, ConnectorPackage};
use flektor_provider_cache::package as cache_package;
use flektor_provider_data_plane::DataPlaneProvider;
use flektor_provider_dataframe::DataFrameProvider;
use flektor_provider_http::package as http_package;
use flektor_provider_python::PythonProvider;
use futures::{FutureExt, future::BoxFuture};
use serde_json::json;

use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel,
};
use crate::scenarios::{case, successful_case, tagged_scenario};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![
        tagged_scenario(
            "scn-1501-plugin-package-lifecycle",
            ScenarioLevel::PluginsConnectors,
            "Plugin package lifecycle",
            "Validate a signed-index-shaped local fixture and keep permission, digest, and execution mode contracts visible.",
            &[
                "plugin-package",
                "installation",
                "verification",
                "permissions",
                "digest",
                "sidecar",
            ],
            vec![case("index", ExpectedOutcome::Succeeded, plugin_lifecycle)],
        ),
        tagged_scenario(
            "scn-1502-connector-variants-failures",
            ScenarioLevel::PluginsConnectors,
            "Connector variants and failures",
            "Inventory all official connector packages and preserve the mock/backend limitation for each family.",
            &[
                "connector-matrix",
                "variants",
                "failures",
                "capability-mock",
            ],
            vec![case(
                "packages",
                ExpectedOutcome::Succeeded,
                connector_variants,
            )],
        ),
    ]
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn plugin_lifecycle() -> Future {
    async move {
        let now = Utc
            .with_ymd_and_hms(2023, 11, 14, 22, 13, 20)
            .single()
            .expect("fixed date");
        let digest = format!("sha256:{}", "a".repeat(64));
        let index =
            PluginIndex::first_party(
                "1.0.0",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                now,
                now + Duration::hours(1),
                vec![PluginIndexEntry {
                    package_id: "playground.plugin".into(),
                    namespace: "playground.plugin".into(),
                    version: "1.0.0".into(),
                    engine_compatibility: ">=1.0.0".into(),
                    protocol_compatibility: ">=1.0.0".into(),
                    metadata: PluginPackageMetadata {
                        package_type: PluginPackageType::Connector,
                        license: "MIT".into(),
                        provenance: PluginProvenance::new(
                            "playground",
                            "https://github.com/flektor-io/flektor",
                            "flektor-playground/1",
                        )
                        .map_err(|error| ScenarioError(error.to_string()))?,
                        contract_compatibility: "^1.0.0".into(),
                        abi_compatibility: "^1.0.0".into(),
                        dependencies: Vec::new(),
                        adapter_descriptor: None,
                    },
                    artifacts: vec![PluginArtifact {
                        lane: PluginArtifactLane::Native,
                        profile: ComponentExecutionPolicy::TrustedNative,
                        mode: PluginArtifactMode::Sidecar,
                        target_triple: Some("aarch64-apple-darwin".into()),
                        executable_path: "bin/plugin".into(),
                        executable_sha256: digest.clone(),
                        asset_name: "plugin.tar.zst".into(),
                        download_url: "https://example.invalid/playground/plugin.tar.zst".into(),
                        mirror_urls: Vec::new(),
                        sha256: digest.clone(),
                        compressed_size: 16,
                        unpacked_size: 32,
                        capabilities: Vec::new(),
                        permissions: PluginPermissions::default(),
                        operator_descriptors_digest: digest.clone(),
                    }],
                    permissions_hash:
                        "sha256:e159a4582f7752265c79fd6ec0ff4c9441ade0ca863a490b6171f7f4715e192a"
                            .into(),
                    operator_descriptors_digest: digest,
                    operator_kinds: Vec::new(),
                }],
            )
            .map_err(|error| ScenarioError(error.to_string()))?;
        index
            .validate()
            .map_err(|error| ScenarioError(error.to_string()))?;
        Ok(successful_case(json!({
            "packages": index.packages.len(),
            "verified": true,
            "modes": ["in_process", "grpc_sidecar"],
            "sidecar": "local fixture only",
            "permissions": "explicit consent"
        })))
    }
    .boxed()
}

fn connector_variants() -> Future {
    async move {
        let packages: Vec<(&str, usize)> = vec![
            ("http", http_package().operators().len()),
            ("sql", SqlProvider::package().operators().len()),
            ("cache", cache_package().operators().len()),
            (
                "data_validation",
                DataValidationConnector::package().operators().len(),
            ),
            (
                "decision_table",
                DecisionTableConnector::package().operators().len(),
            ),
            ("dataframe", DataFrameProvider::package().operators().len()),
            ("data_plane", DataPlaneProvider::package().operators().len()),
            ("python_wasm", PythonProvider::package().operators().len()),
        ];
        if packages.iter().any(|(_, count)| *count == 0) {
            return Err(ScenarioError("connector package has no operator".into()));
        }
        Ok(successful_case(json!({
            "packages": packages,
            "http": ["errors", "limits", "headers", "timeouts", "redirects"],
            "sql": ["query", "execute", "drivers", "parameters", "secret-propagation"],
            "cache": ["get", "set", "delete", "exists", "get-or-set", "codecs", "ttl"],
            "validation": ["inline", "referenced", "return", "throw"],
            "decisionTable": ["assets", "digest", "matching", "errors"],
            "dataframe": "FLEKTOR.DATA:FRAME capability contract",
            "dataPlane": [
                "FLEKTOR.DATA_PLANE:QUALITY",
                "FLEKTOR.DATA_PLANE:LOAD",
                "FLEKTOR.DATA_PLANE:CDC_WINDOW"
            ],
            "pythonWasm": ["mock", "fixture", "fuel", "memory", "traps"]
        })))
    }
    .boxed()
}
