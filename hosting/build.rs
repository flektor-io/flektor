use std::env;
use std::error::Error;
use std::fs::read_to_string as FsReadToString;
use std::path::PathBuf;

mod abi_catalog {
    include!("build_support.rs");
}

fn main() -> Result<(), Box<dyn Error>> {
    println!("cargo:rustc-check-cfg=cfg(flektor_host_composition)");
    println!("cargo:rustc-check-cfg=cfg(flektor_host_s3)");
    println!("cargo:rerun-if-changed=../../Cargo.toml");
    if env::var_os("CARGO_FEATURE_PLUGIN_WASM").is_some() {
        let workspace_manifest =
            PathBuf::from(env::var("CARGO_MANIFEST_DIR")?).join("../Cargo.toml");
        let workspace_manifest_contents = FsReadToString(workspace_manifest)?;
        let wasmtime_version = workspace_manifest_contents
            .lines()
            .find(|line| line.trim_start().starts_with("wasmtime = { version = \"="))
            .and_then(|line| line.split_once("version = \"="))
            .and_then(|(_, version)| version.split_once('\"'))
            .map(|(version, _)| version)
            .filter(|version| !version.is_empty())
            .ok_or("workspace Wasmtime dependency must be pinned to an exact version")?;
        println!("cargo:rustc-env=FLEKTOR_WASMTIME_VERSION={wasmtime_version}");
        println!(
            "cargo:rustc-env=FLEKTOR_BUILD_TARGET={}",
            env::var("TARGET")?
        );
    }
    if env::var_os("CARGO_FEATURE_HOST").is_some() {
        println!("cargo:rustc-cfg=flektor_host_composition");
    }
    if env::var_os("CARGO_FEATURE_ARCHIVE_S3").is_some() {
        println!("cargo:rustc-cfg=flektor_host_s3");
    }
    if env::var_os("CARGO_FEATURE_PLUGIN_HOST").is_some() {
        let package_root = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
        let plugin_proto = package_root.join("proto/plugin/flektor_plugin_v1.proto");
        let plugin_proto_root = package_root.join("proto/plugin");
        println!("cargo:rerun-if-changed={}", plugin_proto.display());
        tonic_prost_build::configure()
            .build_server(true)
            .build_client(true)
            .compile_protos(&[plugin_proto], &[plugin_proto_root])?;
    }
    if env::var_os("CARGO_FEATURE_PROTOCOL").is_none() {
        if env::var_os("CARGO_FEATURE_CODE").is_some() {
            abi_catalog::generate();
        }
        return Ok(());
    }

    let package_root = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let proto_root = package_root.join("proto");
    let contracts_proto = proto_root.join("contracts");
    let transport_proto = proto_root.join("transport/proto");
    let mut protocol_protos = vec![
        contracts_proto.join("flektor_engine_v1.proto"),
        contracts_proto.join("flektor_admin_v1.proto"),
        transport_proto.join("flektor_control_v1.proto"),
        transport_proto.join("flektor_runtime_control_v1.proto"),
        transport_proto.join("flektor_port_bridge_v1.proto"),
        transport_proto.join("flektor_capability_v1.proto"),
        contracts_proto.join("flektor_execution_v1.proto"),
        contracts_proto.join("flektor_workflow_api_v1.proto"),
    ];
    let mut include_paths = vec![proto_root];
    if env::var_os("CARGO_FEATURE_CODE").is_some() {
        let code_proto = package_root.join("code-contracts/proto");
        let code_service = code_proto.join("flektor_code_v1.proto");
        println!("cargo:rerun-if-changed={}", code_service.display());
        protocol_protos.push(code_service);
        include_paths.push(code_proto);
    }
    for proto in &protocol_protos {
        println!("cargo:rerun-if-changed={}", proto.display());
    }
    let descriptor_path =
        PathBuf::from(env::var("OUT_DIR")?).join("flektor_engine_v1_descriptor.bin");
    let builder = tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .file_descriptor_set_path(descriptor_path)
        .type_attribute(
            ".flektor.control.v1",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .type_attribute(
            ".flektor.api.v1",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .type_attribute(
            ".flektor.engine.v1",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .type_attribute(
            ".flektor.control.v1.ExecutionEvent.event",
            "#[allow(clippy::large_enum_variant)]",
        )
        .boxed(".flektor.engine.v1.StreamCommand.command")
        .boxed(".flektor.engine.v1.InvokeResponse.outcome.error")
        .boxed(".flektor.engine.v1.WireResult.outcome.error")
        .boxed(".flektor.engine.v1.StreamChunk.outcome.error")
        .boxed(".flektor.engine.v1.ActivationReceipt.error")
        .boxed(".flektor.port_bridge.v1.BlobTransferCommand.command")
        .boxed(".flektor.port_bridge.v1.PortStreamCommand.command")
        .field_attribute(
            ".flektor.control.v1.ListTimelineRequest.node_ids",
            "#[serde(default)]",
        )
        .field_attribute(
            ".flektor.control.v1.ListTimelineRequest.event_kinds",
            "#[serde(default)]",
        )
        .field_attribute(
            ".flektor.control.v1.WatchExecutionRequest.node_ids",
            "#[serde(default)]",
        )
        .field_attribute(
            ".flektor.control.v1.WatchExecutionRequest.event_kinds",
            "#[serde(default)]",
        );
    let builder = if env::var_os("CARGO_FEATURE_CODE").is_some() {
        builder.type_attribute(
            ".flektor.code.v1",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
    } else {
        builder
    };
    builder.compile_protos(&protocol_protos, &include_paths)?;
    if env::var_os("CARGO_FEATURE_CODE").is_some() {
        abi_catalog::generate();
    }
    Ok(())
}
