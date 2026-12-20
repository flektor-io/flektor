use std::sync::Arc;

use flektor_connector_sql_provider::SqlProvider;
use flektor_data_validation::DataValidationConnector;
use flektor_decision_table::DecisionTableConnector;
use flektor_plugin_sdk::{
    CapabilityInvoker, ConnectorPackage, ConnectorServices, Invocation, OperatorOutput,
    canonical_request_digest,
};
use flektor_provider_cache::package as cache_package;
use flektor_provider_dataframe::DataFrameProvider;
use flektor_provider_http::package as http_package;
use flektor_provider_python::PythonProvider;
use flektor_provider_python::wasm::{ModuleCache, WasmInstancePool, WasmLimits};
use futures::{FutureExt, future::BoxFuture};
use serde_json::{Map, Value, json};

use crate::harness::capabilities::{
    InMemoryResources, InMemorySecrets, MockCapabilityInvoker, services,
};
use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel,
};
use crate::scenarios::{case, failed_case, simple_scenario, successful_case};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

const WASM_FIXTURE: &[u8] = &[
    0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x01, 0x05, 0x01, 0x60, 0x00, 0x01, 0x7f, 0x03,
    0x02, 0x01, 0x00, 0x07, 0x07, 0x01, 0x03, 0x72, 0x75, 0x6e, 0x00, 0x00, 0x0a, 0x06, 0x01, 0x04,
    0x00, 0x41, 0x07, 0x0b,
];

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![
        simple_scenario(
            "scn-0701-http-connector",
            ScenarioLevel::Connectors,
            "HTTP connector",
            "Invoke the real HTTP handler against a host capability mock.",
            vec![
                case("success", ExpectedOutcome::Succeeded, http),
                case(
                    "errors-limits-headers",
                    ExpectedOutcome::Succeeded,
                    http_contract,
                ),
            ],
        ),
        simple_scenario(
            "scn-0702-sql-connector",
            ScenarioLevel::Connectors,
            "SQL connector",
            "Validate and propagate an @secret connection string without resolving it in the connector.",
            vec![
                case("success", ExpectedOutcome::Succeeded, sql),
                case(
                    "query-execute-drivers",
                    ExpectedOutcome::Succeeded,
                    sql_contract,
                ),
            ],
        ),
        simple_scenario(
            "scn-0703-cache-connector",
            ScenarioLevel::Connectors,
            "Cache connector",
            "Exercise the cache capability boundary with deterministic operation results.",
            vec![
                case("success", ExpectedOutcome::Succeeded, cache),
                case(
                    "operations-codecs-ttl",
                    ExpectedOutcome::Succeeded,
                    cache_contract,
                ),
            ],
        ),
        simple_scenario(
            "scn-0704-data-validation-connector",
            ScenarioLevel::Connectors,
            "Data validation connector",
            "Validate inline JSON data and return a non-throwing validation result.",
            vec![
                case("success", ExpectedOutcome::Succeeded, validation),
                case(
                    "referenced",
                    ExpectedOutcome::Succeeded,
                    validation_referenced,
                ),
                case(
                    "throw",
                    ExpectedOutcome::Failed("FLEKTOR.VALIDATION.FAILED"),
                    validation_throw,
                ),
            ],
        ),
        simple_scenario(
            "scn-0705-decision-table-connector",
            ScenarioLevel::Connectors,
            "Decision table connector",
            "Pass a pinned asset through the real decision-table handler to a capability mock.",
            vec![
                case("success", ExpectedOutcome::Succeeded, decision_table),
                case(
                    "asset-digest-errors",
                    ExpectedOutcome::Succeeded,
                    decision_table_contract,
                ),
            ],
        ),
        simple_scenario(
            "scn-0706-dataframe-connector",
            ScenarioLevel::Connectors,
            "DataFrame connector",
            "Execute a bounded inline CSV plan with the opt-in Polars provider.",
            vec![
                case("success", ExpectedOutcome::Succeeded, dataframe),
                case(
                    "limits-contract",
                    ExpectedOutcome::Succeeded,
                    dataframe_contract,
                ),
            ],
        ),
        simple_scenario(
            "scn-0707-python-wasm-connector",
            ScenarioLevel::Connectors,
            "Python and WASM connector",
            "Separate the mock capability path from a fixed direct WASM fixture with fuel limits.",
            vec![
                case("success", ExpectedOutcome::Succeeded, python),
                case(
                    "fuel-memory-traps",
                    ExpectedOutcome::Succeeded,
                    python_contract,
                ),
            ],
        ),
    ]
}

fn invocation(input: Value, services: ConnectorServices) -> Invocation {
    Invocation {
        input,
        services,
        operation_kind: "playground".into(),
        execution_id: "exec-1".into(),
        invocation_id: "inv-1".into(),
        node_id: "node-1".into(),
        idempotency_key: "idem-1".into(),
        ..Invocation::default()
    }
}

async fn invoke_package<P: ConnectorPackage>(
    package: P,
    input: Value,
    services: ConnectorServices,
) -> Result<OperatorOutput, ScenarioError> {
    let operator = package
        .operators()
        .first()
        .and_then(|definition| definition.in_process.clone())
        .ok_or_else(|| ScenarioError("connector has no in-process handler".into()))?;
    operator
        .invoke(invocation(input, services))
        .await
        .map_err(|error| ScenarioError(error.to_string()))
}

fn http() -> Future {
    async move {
        let capabilities = Arc::new(MockCapabilityInvoker::new());
        capabilities.respond(
            "flektor.http.request.v1",
            json!({"statusCode": 200, "body": "ok"}),
        );
        let services = services(
            capabilities.clone(),
            Arc::new(InMemoryResources::default()),
            Arc::new(InMemorySecrets::default()),
        );
        let output = invoke_package(
            http_package(),
            json!({"url":"https://example.invalid","method":"GET","response":{"mode":"envelope"}}),
            services,
        )
        .await?;
        if output.output["statusCode"] != json!(200) || capabilities.calls().len() != 1 {
            return Err(ScenarioError("HTTP capability contract mismatch".into()));
        }
        Ok(successful_case(output.output))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn http_contract() -> Future {
    async move {
        let package = http_package();
        let invalid = json!({
            "url":"https://example.invalid",
            "method":"GET",
            "timeoutMs":120001
        })
        .as_object()
        .cloned()
        .expect("HTTP fixture");
        if package.operators()[0].validate_config(&invalid).is_ok() {
            return Err(ScenarioError(
                "HTTP limit validation accepted an invalid timeout".into(),
            ));
        }
        let capabilities = Arc::new(MockCapabilityInvoker::new());
        capabilities.respond("flektor.http.request.v1", json!({"statusCode": 204}));
        let resources = InMemoryResources::default();
        resources.insert("http-defaults", json!({"headers":{"x-fixture":"yes"}}));
        let output = invoke_package(
            package,
            json!({
                "url":"https://example.invalid",
                "method":"GET",
                "resource":"http-defaults",
                "headers":{"x-test":"yes"},
                "followRedirects":false
                ,"response":{"mode":"envelope"}
            }),
            services(
                capabilities.clone(),
                Arc::new(resources),
                Arc::new(InMemorySecrets::default()),
            ),
        )
        .await?;
        let calls = capabilities.calls();
        let call = calls
            .first()
            .ok_or_else(|| ScenarioError("HTTP capability was not called".into()))?;
        if output.output["statusCode"] != json!(204) || call.1["headers"]["x-test"] != json!("yes")
        {
            return Err(ScenarioError(
                "HTTP header/redirect contract mismatch".into(),
            ));
        }
        Ok(successful_case(json!({
            "statusCode": output.output["statusCode"],
            "limits": "bounded",
            "headers": true,
            "redirects": false
        })))
    }
    .boxed()
}

fn sql() -> Future {
    async move {
        let capabilities = Arc::new(MockCapabilityInvoker::new());
        capabilities.respond("flektor.sql.query.v1", json!({"rows":[{"id":7}]}));
        let services = services(capabilities.clone(), Arc::new(InMemoryResources::default()), Arc::new(InMemorySecrets::default()));
        let input = json!({"connectionProfile":"database:orders","driverProfile":"postgres","operation":"query","statement":"select 7","result":{"mode":"inline","row_format":"jsonl","max_rows":100,"max_bytes":4096}});
        let output = invoke_package(SqlProvider::package(), input.clone(), services).await?;
        if output.output["rows"][0]["id"] != json!(7) || capabilities.calls()[0].1["connectionProfile"] != input["connectionProfile"] {
            return Err(ScenarioError("SQL connection profile propagation mismatch".into()));
        }
        Ok(successful_case(json!({"rows": output.output["rows"], "connectionProfile": "host-owned", "resolvedBy": "host capability"})))
    }.boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn sql_contract() -> Future {
    async move {
        let package = SqlProvider::package();
        let invalid = json!({
            "connectionProfile":"database:orders",
            "driverProfile":"duckdb",
            "operation":"execute",
            "statement":"update orders set ok = true"
        })
        .as_object()
        .cloned()
        .expect("SQL fixture");
        if package.operators()[0].validate_config(&invalid).is_ok() {
            return Err(ScenarioError("SQL accepted an unavailable driver".into()));
        }
        let capabilities = Arc::new(MockCapabilityInvoker::new());
        capabilities.respond("flektor.sql.execute.v1", json!({"affectedRows": 1}));
        let output = invoke_package(
            package,
            json!({
                "connectionProfile":"database:orders",
                "driverProfile":"postgres",
                "operation":"execute",
                "statement":"update orders set ok = true",
                "params":[{"name":"ok","value":{"type":"boolean","value":true}}]
            }),
            services(
                capabilities.clone(),
                Arc::new(InMemoryResources::default()),
                Arc::new(InMemorySecrets::default()),
            ),
        )
        .await?;
        if output.output["affectedRows"] != json!(1)
            || capabilities
                .calls()
                .first()
                .map(|call| call.1["operation"].clone())
                != Some(json!("execute"))
        {
            return Err(ScenarioError(
                "SQL execute/parameter contract mismatch".into(),
            ));
        }
        Ok(successful_case(json!({
            "operation": "execute",
            "driver": "postgres",
            "parameters": true,
            "unavailableDriverRejected": true
        })))
    }
    .boxed()
}

fn cache() -> Future {
    async move {
        let capabilities = Arc::new(MockCapabilityInvoker::new());
        capabilities.respond(
            "flektor.cache.operation.v1",
            json!({"hit": true, "value": "cached"}),
        );
        let output = invoke_package(
            cache_package(),
            json!({"operation":"get","key":"orders:7","ttlMs":1000}),
            services(
                capabilities,
                Arc::new(InMemoryResources::default()),
                Arc::new(InMemorySecrets::default()),
            ),
        )
        .await?;
        Ok(successful_case(output.output))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn cache_contract() -> Future {
    async move {
        let package = cache_package();
        let operations = ["get", "set", "delete", "exists", "get_or_set"];
        for operation in operations {
            let config = json!({
                "operation": operation,
                "key":"orders:7",
                "value":"cached",
                "codec":{"compression":"none","encoding":"raw","envelope":"data"},
                "ttlMs":1000
            })
            .as_object()
            .cloned()
            .expect("cache fixture");
            package.operators()[0]
                .validate_config(&config)
                .map_err(|error| ScenarioError(error.to_string()))?;
        }
        let invalid = json!({"key":"orders:7","operation":"get","ttlMs":-1})
            .as_object()
            .cloned()
            .expect("cache invalid fixture");
        if package.operators()[0].validate_config(&invalid).is_ok() {
            return Err(ScenarioError("cache accepted a negative TTL".into()));
        }
        Ok(successful_case(json!({
            "operations": operations,
            "codecs": ["compression", "encoding", "envelope"],
            "ttl": "bounded"
        })))
    }
    .boxed()
}

fn validation() -> Future {
    async move {
        let output = invoke_package(
            DataValidationConnector::package(),
            json!({"schema":{"type":"object","required":["id"]},"value":{"id":7},"mode":"return"}),
            services(
                Arc::new(MockCapabilityInvoker::new()),
                Arc::new(InMemoryResources::default()),
                Arc::new(InMemorySecrets::default()),
            ),
        )
        .await?;
        if output.output["valid"] != json!(true) {
            return Err(ScenarioError("validation should pass".into()));
        }
        Ok(successful_case(output.output))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn validation_throw() -> Future {
    async move {
        let result = invoke_package(DataValidationConnector::package(), json!({"schema":{"type":"object","required":["id"]},"value":{"name":"missing"},"mode":"throw"}), services(Arc::new(MockCapabilityInvoker::new()), Arc::new(InMemoryResources::default()), Arc::new(InMemorySecrets::default()))).await;
        let error = result.expect_err("throw mode must reject invalid data");
        Ok(failed_case("FLEKTOR.VALIDATION.FAILED", error.0))
    }.boxed()
}

fn validation_referenced() -> Future {
    async move {
        let resources = InMemoryResources::default();
        resources.insert("orders-schema", json!({"type":"object","required":["id"]}));
        let output = invoke_package(
            DataValidationConnector::package(),
            json!({"schemaRef":"orders-schema","value":{"id":7},"mode":"return"}),
            services(
                Arc::new(MockCapabilityInvoker::new()),
                Arc::new(resources),
                Arc::new(InMemorySecrets::default()),
            ),
        )
        .await?;
        if output.output["valid"] != json!(true) {
            return Err(ScenarioError(
                "referenced validation schema did not pass".into(),
            ));
        }
        Ok(successful_case(json!({
            "schema": "referenced",
            "mode": "return",
            "valid": true
        })))
    }
    .boxed()
}

fn decision_table() -> Future {
    async move {
        let payload = json!({
            "format": "flektor.decision-table/v1",
            "hitPolicy": "first",
            "inputs": [{"name": "age", "type": "integer"}],
            "outputs": [{"name": "tier", "type": "string"}],
            "rules": [{"id": "adult", "when": {"age": {"gte": 18}}, "then": {"tier": "standard"}}]
        });
        let digest =
            canonical_request_digest(&payload).map_err(|error| ScenarioError(error.to_string()))?;
        let input = json!({"asset":{"id":"risk","version":1,"digest":digest},"values":{"age":42}});
        let resources = InMemoryResources::default();
        resources.insert(
            "asset:risk:1",
            json!({"digest": digest, "payload": payload}),
        );
        let output = invoke_package(
            DecisionTableConnector::package(),
            input,
            services(
                Arc::new(MockCapabilityInvoker::new()),
                Arc::new(resources),
                Arc::new(InMemorySecrets::default()),
            ),
        )
        .await?;
        Ok(successful_case(output.output))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn decision_table_contract() -> Future {
    async move {
        let package = DecisionTableConnector::package();
        let invalid = json!({
            "asset":{"id":"risk","version":1,"digest":"sha256:short"},
            "values":{"age":42}
        })
        .as_object()
        .cloned()
        .expect("decision table invalid fixture");
        if package.operators()[0].validate_config(&invalid).is_ok() {
            return Err(ScenarioError(
                "decision table accepted an invalid digest".into(),
            ));
        }
        Ok(successful_case(json!({
            "asset": "pinned",
            "digest": "sha256",
            "matching": "capability-defined",
            "errors": "validated"
        })))
    }
    .boxed()
}

fn dataframe() -> Future {
    async move {
        let capabilities = Arc::new(MockCapabilityInvoker::new());
        let capability_invoker: Arc<dyn CapabilityInvoker> = capabilities.clone();
        let input = json!({
            "source":{
                "type":"inline",
                "format":"csv",
                "payload":{"kind":"inline","value":"id,value\n1,book\n2,pen\n"},
                "csvOptions":{
                    "delimiter":",",
                    "quote":"\"",
                    "hasHeader":true,
                    "schema":[{"name":"id","dataType":"i64"},{"name":"value","dataType":"string"}],
                    "nullValues":[""],
                    "maxFieldBytes":64,
                    "maxRowBytes":128
                }
            },
            "output":{"format":"csv"},
            "transformations":[
                {"type":"filter","predicate":{"type":"compare","column":"id","operator":"eq","value":2}},
                {"type":"select","columns":["id","value"]}
            ],
            "limits":{"maxRows":10},
            "onLimit":"error"
        });
        let output = invoke_package(
            DataFrameProvider::package(),
            input,
            services(
                capability_invoker,
                Arc::new(InMemoryResources::default()),
                Arc::new(InMemorySecrets::default()),
            ),
        )
        .await?;
        if output.output["rowCount"] != json!(1)
            || output.output["columns"] != json!(["id", "value"])
            || output.output["engineVersion"] != json!("polars-0.55.2")
            || !capabilities.calls().is_empty()
            || !output.output["digest"]
                .as_str()
                .is_some_and(|digest| digest.starts_with("sha256:"))
        {
            return Err(ScenarioError("DataFrame engine receipt mismatch".into()));
        }
        Ok(successful_case(json!({
            "rowCount": output.output["rowCount"],
            "columns": output.output["columns"],
            "engineVersion": output.output["engineVersion"],
            "digest": output.output["digest"]
        })))
    }.boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn dataframe_contract() -> Future {
    async move {
        let package = DataFrameProvider::package();
        let mut limits = Map::new();
        for index in 0..17 {
            limits.insert(format!("limit{index}"), json!(index));
        }
        let invalid = json!({
            "source":{"type":"inline"},
            "output":{"format":"csv"},
            "transformations":[],
            "limits": limits,
            "onLimit":"error"
        })
        .as_object()
        .cloned()
        .expect("dataframe invalid fixture");
        if package.operators()[0].validate_config(&invalid).is_ok() {
            return Err(ScenarioError("DataFrame accepted oversized limits".into()));
        }
        Ok(successful_case(json!({
            "contract": "FLEKTOR.DATA:FRAME",
            "limits": "bounded",
            "semantics": "polars-csv"
        })))
    }
    .boxed()
}

fn python() -> Future {
    async move {
        let capabilities = Arc::new(MockCapabilityInvoker::new());
        capabilities.respond("flektor.python.run.v1", json!({"value":3,"backend":"mock"}));
        let mock = invoke_package(
            PythonProvider::package(),
            json!({"functionId":"add-one","input":{"value":2}}),
            services(
                capabilities,
                Arc::new(InMemoryResources::default()),
                Arc::new(InMemorySecrets::default()),
            ),
        )
        .await?;
        let limits = WasmLimits {
            fuel_per_execution: 1_000,
            ..Default::default()
        };
        let cache = ModuleCache::new(&limits).map_err(|error| ScenarioError(error.to_string()))?;
        let pool = WasmInstancePool::new(cache, limits);
        let direct = pool
            .execute_zero_arg(WASM_FIXTURE, "run")
            .map_err(|error| ScenarioError(error.to_string()))?;
        Ok(successful_case(
            json!({"mock": mock.output, "directWasm": direct, "fuel": 1000}),
        ))
    }
    .boxed()
}

fn python_contract() -> Future {
    async move {
        let invalid_limits = WasmLimits {
            max_memory_bytes: 0,
            ..Default::default()
        };
        if invalid_limits.validate().is_ok() {
            return Err(ScenarioError("WASM accepted a zero memory limit".into()));
        }
        let limits = WasmLimits {
            fuel_per_execution: 1000,
            ..Default::default()
        };
        let cache = ModuleCache::new(&limits).map_err(|error| ScenarioError(error.to_string()))?;
        let pool = WasmInstancePool::new(cache, limits);
        if pool.execute_zero_arg(WASM_FIXTURE, "missing").is_ok() {
            return Err(ScenarioError("WASM missing export was accepted".into()));
        }
        Ok(successful_case(json!({
            "fuel": 1000,
            "memory": "bounded",
            "traps": "mapped"
        })))
    }
    .boxed()
}
