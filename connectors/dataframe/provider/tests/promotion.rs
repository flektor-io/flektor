#![cfg(feature = "dataframe")]

use flektor_connector_dataframe_provider::DataFrameProvider;
use flektor_hosting_testkit::DataProviderHarness;
use flektor_plugin_sdk::{ConnectorPackage, Invocation};
use serde_json::json;

#[tokio::test]
async fn registered_dataframe_operation_redacts_malformed_csv_payloads() {
    // Arrange
    let package = DataFrameProvider::package();
    let handler = package.operators()[0]
        .in_process
        .as_ref()
        .expect("in-process DataFrame handler");
    let fault_kit = DataProviderHarness::new(1, 0x38_170).expect("provider fault kit");
    let redaction_probe = fault_kit.redaction_probe(["promotion-secret-sentinel"]);
    let input = json!({
        "source": {
            "type": "inline",
            "format": "csv",
            "payload": {
                "kind": "inline",
                "value": "id,value\n1,promotion-secret-sentinel\"x\n"
            },
            "csvOptions": {
                "delimiter": ",",
                "quote": "\"",
                "hasHeader": true,
                "schema": [
                    {"name": "id", "dataType": "i64"},
                    {"name": "value", "dataType": "string"}
                ],
                "nullValues": [""],
                "maxFieldBytes": 64,
                "maxRowBytes": 128
            }
        },
        "output": {"format": "csv"},
        "transformations": [],
        "limits": {"maxRows": 100_000}
    });

    // Act
    let error = handler
        .invoke(Invocation {
            operation_kind: "FLEKTOR.DATA:FRAME".into(),
            input,
            ..Default::default()
        })
        .await
        .expect_err("malformed CSV must fail closed");

    // Assert
    redaction_probe
        .assert_absent(&error)
        .expect("diagnostics do not expose the source row");
}
