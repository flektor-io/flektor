use flektor_sdk::client::EffectiveConfig;
use flektor_sdk::{HostDrainOutcomeStatus, HostStatus, HostStatusObservation, HostWorkerStatus};

#[test]
fn worker_status_decodes_the_credit_stalled_stream_count() {
    let response = serde_json::json!({
        "lifecycle": "running",
        "inFlight": 2,
        "concurrencyEffective": 8,
        "concurrencyAvailable": true,
        "creditStalledStreams": 1
    });

    let status: HostWorkerStatus = serde_json::from_value(response).expect("worker status JSON");

    assert_eq!(status.credit_stalled_streams, 1);
}

#[test]
fn host_status_observation_decodes_freshness_metadata() {
    let response = serde_json::json!({
        "observedAt": "2026-11-18T12:00:00Z",
        "source": "process_local",
        "maxAgeMs": 5000
    });

    let observation: HostStatusObservation =
        serde_json::from_value(response).expect("observation JSON");

    assert_eq!(observation.observed_at, "2026-11-18T12:00:00Z");
    assert_eq!(observation.source, "process_local");
    assert_eq!(observation.max_age_ms, Some(5000));
}

#[test]
fn host_drain_outcome_decodes_counts_and_observation() {
    let response = serde_json::json!({
        "outcome": "forced",
        "deadlineMs": 30000,
        "pending": 4,
        "aborted": 2,
        "finishedAt": "2026-11-18T12:00:00Z",
        "observation": {"observedAt": "2026-11-18T12:00:01Z", "source": "live"}
    });

    let status: HostDrainOutcomeStatus =
        serde_json::from_value(response).expect("last drain status JSON");

    assert_eq!(status.outcome, "forced");
    assert_eq!(status.deadline_ms, 30_000);
    assert_eq!(status.pending, 4);
    assert_eq!(status.aborted, 2);
    assert_eq!(status.observation.expect("observation").source, "live");
}

#[test]
fn host_status_decodes_section_observations_and_generated_time() {
    let response = serde_json::json!({
        "generatedAt": "2026-11-18T12:00:01Z",
        "lifecycle": "started",
        "lifecycleObservation": {"observedAt": "2026-11-18T12:00:00Z", "source": "process_local"},
        "admission": "open",
        "admissionObservation": {"observedAt": "2026-11-18T12:00:00Z", "source": "process_local"},
        "config": {
            "revision": "r1",
            "fingerprint": "sha256:config",
            "loadedAt": "",
            "desiredRevision": "",
            "pendingRestartPaths": [],
            "reloadsApplied": 0,
            "reloadsRejected": 0,
            "lastErrorCode": "",
            "lastErrorField": "",
            "observation": {"observedAt": "2026-11-18T12:00:00Z", "source": "process_local"}
        },
        "registry": {
            "catalogFingerprint": "sha256:catalog",
            "workflowTags": [],
            "workflowTagsTruncated": false,
            "workflowUsage": [],
            "packageUsage": [],
            "usageApproximate": true,
            "usageTruncated": false,
            "observation": {"observedAt": "2026-11-18T11:59:00Z", "source": "process_local"},
            "workflowTagsObservation": {"observedAt": "2026-11-18T11:59:00Z", "source": "process_local"},
            "usageObservation": {"observedAt": "2026-11-18T12:00:00Z", "source": "live"}
        },
        "worker": {"lifecycle": "running", "inFlight": 0, "concurrencyEffective": 8, "concurrencyAvailable": true, "creditStalledStreams": 1},
        "membership": {"configured": false, "state": "unconfigured", "epoch": 0, "epochAvailable": false},
        "readiness": {"ready": true, "reasons": [], "listenerConnections": {}},
        "packages": [],
        "packagesTruncated": false,
        "pluginPackages": [],
        "pluginPackagesTruncated": false,
        "processScopedKeys": [],
        "lastDrain": {
            "outcome": "completed",
            "deadlineMs": 30000,
            "pending": 0,
            "aborted": 0,
            "finishedAt": "2026-11-18T12:00:00Z",
            "observation": {"observedAt": "2026-11-18T12:00:01Z", "source": "live"}
        },
        "schedules": {"durable": false, "active": 0, "paused": 0, "nextOccurrenceAt": "", "truncated": false}
    });

    let status: HostStatus = serde_json::from_value(response).expect("Host status JSON");

    assert_eq!(status.generated_at, "2026-11-18T12:00:01Z");
    assert_eq!(status.worker.credit_stalled_streams, 1);
    assert_eq!(
        status.last_drain.as_ref().expect("last drain").outcome,
        "completed"
    );
    assert_eq!(
        status
            .registry
            .workflow_tags_observation
            .as_ref()
            .expect("tag observation")
            .source,
        "process_local"
    );
}

#[test]
fn effective_config_ignores_unknown_observation_metadata_from_newer_server() {
    let response = serde_json::json!({
        "generatedAt": "2026-11-18T12:00:01Z",
        "observation": {"observedAt": "2026-11-18T12:00:00Z", "source": "process_local"},
        "revision": "r1",
        "fingerprint": "sha256:config",
        "entries": [{
            "path": "worker.concurrency",
            "valueJson": "8",
            "origin": "default",
            "mutability": "dynamic",
            "observation": {"observedAt": "2026-11-18T12:00:00Z", "source": "process_local"}
        }]
    });

    let config: EffectiveConfig = serde_json::from_value(response).expect("effective config JSON");

    assert_eq!(config.revision, "r1");
    assert_eq!(config.entries[0].path, "worker.concurrency");
    assert_eq!(config.pending_restart_paths, Vec::<String>::new());
}
