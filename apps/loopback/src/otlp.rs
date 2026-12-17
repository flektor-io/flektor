//! Managed OTLP export for the loopback `service` Host.

use std::sync::Arc;
use std::time::Duration;

use flektor_contracts::domain::error::CoreError;
use flektor_contracts::telemetry::MetricViews;
use flektor_host::host::ObservabilityBundle;
use flektor_infrastructure_telemetry::{
    ExportProfile, OtlpOptions, SecretString, TelemetryProfile,
};
use flektor_plugin_sdk::SecretHandleResolver;
use flektor_sdk::host::{HostOtlpOptions, OtlpExportProfile, OtlpSignalKind};
use flektor_sdk::runtime::RuntimeBuilder;

/// Enables per-Host OTLP export from normalized options and the Host secret handle resolver.
///
/// The options were validated when the Host configuration was normalized.
pub(crate) fn install(
    builder: RuntimeBuilder,
    options: HostOtlpOptions,
    views: MetricViews,
    secrets: &dyn SecretHandleResolver,
) -> Result<RuntimeBuilder, CoreError> {
    let profile = match options.export_profile.unwrap_or_default() {
        OtlpExportProfile::Full => ExportProfile::Full,
        OtlpExportProfile::Lifecycle => ExportProfile::Lifecycle,
        OtlpExportProfile::Summary => ExportProfile::Summary,
        _ => {
            return Err(CoreError::InvalidCommand {
                reason: "unsupported OTLP event profile".into(),
            });
        }
    };
    let mut exporter = OtlpOptions::new(options.endpoint)
        .export_profile(profile)
        .metric_views(views)
        .gzip(options.gzip.unwrap_or(false));
    if let Some(bytes) = options.max_event_record_bytes {
        exporter = exporter.max_event_record_bytes(bytes);
    }
    if let Some(timeout) = options.export_timeout_ms {
        exporter = exporter.timeout(Duration::from_millis(timeout));
    }
    exporter
        .resource_attributes
        .extend(options.resource_attributes);
    if let Some(service_name) = options.service_name {
        exporter
            .resource_attributes
            .insert("service.name".into(), service_name);
    }
    for (name, secret) in options.headers {
        let value = secrets
            .resolve(&secret.reference)
            .ok()
            .and_then(|value| String::from_utf8(value).ok())
            .ok_or_else(|| CoreError::CapabilityUnavailable {
                capability: "OTLP header secret".into(),
            })?;
        exporter = exporter.header(name, SecretString::new(value));
    }
    let telemetry = TelemetryProfile::otlp(exporter).map_err(|_| CoreError::InvalidCommand {
        reason: "OTLP exporter configuration is invalid".into(),
    })?;
    let signals = options.signals;
    let enabled = |signal| {
        signals
            .as_ref()
            .is_none_or(|signals| signals.contains(&signal))
    };
    let logs_enabled = enabled(OtlpSignalKind::Logs);
    if enabled(OtlpSignalKind::Metrics)
        && let Some(recorder) = telemetry.recorder()
    {
        recorder.install_global_or_report();
    }
    let bundle = ObservabilityBundle {
        logs: logs_enabled.then(|| telemetry.logs()).flatten(),
        events: logs_enabled.then(|| telemetry.events()).flatten(),
        spans: enabled(OtlpSignalKind::Traces)
            .then(|| telemetry.spans())
            .flatten(),
        decisions: None,
        metrics: enabled(OtlpSignalKind::Metrics)
            .then(|| telemetry.metrics())
            .flatten(),
    };
    Ok(builder
        .with_observability(bundle)
        .with_resource(Arc::new(telemetry)))
}

#[cfg(test)]
mod tests {
    use flektor_contracts::telemetry::{MetricViews, Metrics};
    use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
    use flektor_sdk::host::HostOtlpOptions;
    use flektor_sdk::runtime::RuntimeBuilder;
    use serde_json::{Value, json};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    use super::install;

    struct NoSecrets;

    impl SecretHandleResolver for NoSecrets {
        fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
            Err(OperatorError::capability_unauthorized("test secret"))
        }
    }

    #[tokio::test]
    async fn metrics_signal_exports_catalog_series_and_counts_recorder_conflicts() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind collector");
        let address = listener.local_addr().expect("collector address");
        let collector = tokio::spawn(async move {
            let mut node_seen = false;
            let mut conflict_seen = false;
            while !node_seen || !conflict_seen {
                let (mut stream, _) = listener.accept().await.expect("accept");
                let mut request = Vec::new();
                let mut chunk = [0; 4096];
                loop {
                    let read = stream.read(&mut chunk).await.expect("read");
                    assert_ne!(read, 0);
                    request.extend_from_slice(&chunk[..read]);
                    if let Some(end) = request.windows(4).position(|part| part == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&request[..end]).to_ascii_lowercase();
                        let length = headers
                            .lines()
                            .find_map(|line| {
                                line.strip_prefix("content-length: ")?.parse::<usize>().ok()
                            })
                            .expect("content length");
                        if request.len() >= end + 4 + length {
                            let body: Value =
                                serde_json::from_slice(&request[end + 4..end + 4 + length])
                                    .expect("OTLP JSON");
                            let encoded = body.to_string();
                            node_seen |= encoded.contains("flektor_node_duration_seconds");
                            conflict_seen |= encoded.contains("flektor_telemetry_dropped_total")
                                && encoded.contains("recorder_installed");
                            break;
                        }
                    }
                }
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await
                    .expect("respond");
            }
        });
        let options = || -> HostOtlpOptions {
            serde_json::from_value(json!({
                "endpoint": format!("http://{address}"),
                "signals": ["metrics"]
            }))
            .expect("options")
        };
        let views = MetricViews {
            interval_ms: 25,
            ..MetricViews::default()
        };
        let _first = install(RuntimeBuilder::new(), options(), views.clone(), &NoSecrets)
            .expect("install metrics");
        let _second = install(RuntimeBuilder::new(), options(), views, &NoSecrets)
            .expect("retain first recorder");
        Metrics::node_finished("core.mapping", "succeeded", 0.1, 1);
        timeout(Duration::from_secs(30), collector)
            .await
            .expect("collector timeout")
            .expect("collector task");
    }
}
