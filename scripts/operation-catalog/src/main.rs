use flektor_cache::definition::descriptor as cache_descriptor;
use flektor_core::application::operators::DescriptorBuilder;
use flektor_core::application::semantic::catalog::{OperationCatalog, OperationLimits};
use flektor_data_plane::{
    CDC_WINDOW_CAPABILITY, CDC_WINDOW_KIND, LOAD_CAPABILITY, LOAD_KIND, QUALITY_CAPABILITY,
    QUALITY_KIND, descriptor as data_plane_descriptor,
};
use flektor_data_validation::definition::descriptor as data_validation_descriptor;
use flektor_dataframe::definition::descriptor as dataframe_descriptor;
use flektor_decision_table::definition::descriptor as decision_table_descriptor;
use flektor_docker::descriptor as docker_descriptor;
use flektor_http::internal::{descriptor as http_descriptor, graphql_descriptor};
use flektor_kubernetes::descriptor as kubernetes_descriptor;
use flektor_messaging::{
    ack_descriptor, consume_descriptor, publish_batch_descriptor, publish_descriptor,
};
use flektor_python::definition::descriptor as python_descriptor;
use flektor_reconcile::definition::descriptor as reconcile_descriptor;
use flektor_s3::internal::{Operation as S3Operation, descriptor as s3_descriptor};
use flektor_shell::descriptor as shell_descriptor;
use flektor_sql::definition::{
    BATCH_CAPABILITY, BATCH_KIND, EXECUTE_CAPABILITY, EXECUTE_KIND, KIND as SQL_QUERY_KIND,
    QUERY_CAPABILITY, descriptor as sql_descriptor,
};
use flektor_ssh::{run_descriptor as ssh_run_descriptor, sftp_descriptor as ssh_sftp_descriptor};
use serde_json::{Value, json};
use std::error::Error;

fn main() -> Result<(), Box<dyn Error>> {
    let core = DescriptorBuilder::descriptors()
        .into_iter()
        .map(|descriptor| {
            Ok(json!({
                "name": OperationCatalog::document_operation_name(&descriptor.kind),
                "descriptor": serde_json::to_value(descriptor)?,
            }))
        })
        .collect::<Result<Vec<Value>, serde_json::Error>>()?;

    let connectors = vec![
        serde_json::to_value(http_descriptor())?,
        serde_json::to_value(graphql_descriptor())?,
        serde_json::to_value(s3_descriptor(S3Operation::Get))?,
        serde_json::to_value(s3_descriptor(S3Operation::Put))?,
        serde_json::to_value(sql_descriptor(SQL_QUERY_KIND, QUERY_CAPABILITY))?,
        serde_json::to_value(sql_descriptor(EXECUTE_KIND, EXECUTE_CAPABILITY))?,
        serde_json::to_value(sql_descriptor(BATCH_KIND, BATCH_CAPABILITY))?,
        serde_json::to_value(shell_descriptor())?,
        serde_json::to_value(docker_descriptor())?,
        serde_json::to_value(kubernetes_descriptor())?,
        serde_json::to_value(ssh_run_descriptor())?,
        serde_json::to_value(ssh_sftp_descriptor())?,
        serde_json::to_value(python_descriptor())?,
        serde_json::to_value(dataframe_descriptor())?,
        serde_json::to_value(data_validation_descriptor())?,
        serde_json::to_value(decision_table_descriptor())?,
        serde_json::to_value(reconcile_descriptor())?,
        serde_json::to_value(publish_descriptor())?,
        serde_json::to_value(publish_batch_descriptor())?,
        serde_json::to_value(consume_descriptor())?,
        serde_json::to_value(ack_descriptor())?,
        serde_json::to_value(cache_descriptor())?,
        serde_json::to_value(data_plane_descriptor(
            QUALITY_KIND,
            "Data quality",
            "Validates source data against a declared schema.",
            QUALITY_CAPABILITY,
        ))?,
        serde_json::to_value(data_plane_descriptor(
            LOAD_KIND,
            "Data load",
            "Loads a bounded data batch into its configured destination.",
            LOAD_CAPABILITY,
        ))?,
        serde_json::to_value(data_plane_descriptor(
            CDC_WINDOW_KIND,
            "CDC window",
            "Reads a bounded change-data-capture window.",
            CDC_WINDOW_CAPABILITY,
        ))?,
    ];

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "core": core,
            "connectors": connectors,
            "engineLimits": OperationLimits::engine_defaults(),
        }))?
    );
    Ok(())
}
