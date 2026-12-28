use crate::{
    CoreError, FixtureProvider, InProcessBlobStore, InProcessTransport, LaneContext, MemorySampler,
    OFFLOAD_THRESHOLD_BYTES, ProcessMeter, QUEUE_JOBS, STREAM_ITEM_BYTES, STREAM_ITEMS,
    TimingMetadata, TransportCounters, UNARY_PAYLOADS, UnaryTiming, blob_config,
    blob_hydration_measurement, blob_offload_measurement, command_output, decode_payload_reply,
    git_metadata, is_transport_message_limit_error, iterations_for, measure_concurrent,
    measure_queue_lane, measure_remote_blob_lanes, measure_unary_lane, payload, payload_name,
    percentile, profile_name, profile_remote_blob_lane, profile_streaming_lane, profile_unary_lane,
    report_profile_progress, selected_concurrency, selected_lane, selected_payload,
    spawn_connect_server, spawn_tonic_server, stream_request, target_triple, timing_json,
    tonic_message_limit_probe, unary_request,
};

use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::port_bridge::PortBridgeTransport;
use flektor_contracts::ports::{BlobInput, BlobRef, BlobStorePort, JobConsumer};
use flektor_host::protocol_impl::flektor_port_bridge_v1 as pb;
use flektor_host::protocol_impl::port_bridge::{
    ConnectPortBridgeClient, PortBridgeClient, PortBridgeStreamEvent, PortBridgeStreamPolicy,
};
use flektor_runtime::composition::internal::{
    FixtureConsumer, fixture_job, materialize_output_value, offload_output_value,
};
use futures::StreamExt;
use serde_json::{Value, json};

use flektor_sdk::adapters::remote::RemoteBlobStorePort;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

#[test]
fn percentile_is_deterministic_at_boundaries() {
    let mut samples = [10, 20, 30, 40];

    assert_eq!(percentile(&mut samples, 0), 10);
    assert_eq!(percentile(&mut samples, 50), 30);
    assert_eq!(percentile(&mut samples, 100), 40);
}

#[test]
fn payloads_have_the_declared_serialized_sizes() {
    for size in UNARY_PAYLOADS {
        let bytes = serde_json::to_vec(&payload(size)).expect("serialize");
        assert_eq!(bytes.len(), size, "payload must match its declared size");
    }
}

#[test]
fn unary_measurement_schema_describes_workload_and_scope() {
    let timing = UnaryTiming {
        samples: vec![1_000_000; 10],
        time_to_first: Duration::from_micros(1),
        time_to_last: Duration::from_micros(2),
    };
    let result = timing_json(
        json!({
            "payload": "1_kib",
            "payloadBytes": 1024,
            "concurrency": 8,
            "attemptedOperations": 8,
            "completedOperations": 8,
            "serverRequests": 8,
        }),
        &timing,
        &TimingMetadata {
            lane: "tonic_http2_unary",
            boundary: "real loopback Tonic HTTP/2 unary port invocation",
            throughput: 1_000.0,
            cpu: 3.0,
            rss: 4_000,
            peak_rss: 5_000,
            cache_state: "warmed process",
        },
    );

    assert_eq!(result["lane"], "tonic_http2_unary");
    assert_eq!(result["payloadBytes"], 1024);
    assert_eq!(result["serverRequests"], 8);
    assert_eq!(result["providerIncluded"], true);
    assert_eq!(result["clockRefreshesExcluded"], true);
    assert!(result["p50Micros"].is_number());
    assert!(result["p95Micros"].is_number());
    assert!(result["throughputOpsPerSecond"].is_number());
    assert!(result["boundary"].is_string());
    assert!(result["cacheState"].is_string());
}

#[tokio::test]
async fn the_in_process_transport_observes_every_request() {
    let counters = Arc::new(TransportCounters::default());
    let transport = InProcessTransport {
        counters: counters.clone(),
        provider: FixtureProvider::default(),
    };

    for port in ["blobStorePort", "executionStore"] {
        for operation in ["putIfAbsent", "load"] {
            let reply = transport
                .invoke(unary_request(port, operation, payload(1_024)))
                .await
                .expect("invoke");
            assert!(reply.is_object());
        }
    }

    assert_eq!(counters.requests.load(Ordering::Relaxed), 4);
    assert!(counters.request_bytes.load(Ordering::Relaxed) > 0);
    assert!(counters.reply_bytes.load(Ordering::Relaxed) > 0);
}

#[tokio::test]
async fn the_connect_http11_transport_observes_a_unary_request() {
    let counters = Arc::new(TransportCounters::default());
    let (endpoint, server) = spawn_connect_server(counters.clone())
        .await
        .expect("server");
    let client = ConnectPortBridgeClient::connect(endpoint).expect("client");

    client.health().await.expect("health");
    counters.reset();
    let transport: Arc<dyn PortBridgeTransport> = Arc::new(client);
    let request = unary_request("bench.port", "invoke", payload(1_024));
    for _ in 0..100 {
        transport.invoke(request.clone()).await.expect("invoke");
    }
    server.abort();

    assert_eq!(counters.requests.load(Ordering::Relaxed), 100);
    assert!(counters.request_bytes.load(Ordering::Relaxed) > 0);
    assert!(counters.reply_bytes.load(Ordering::Relaxed) > 0);
}

#[tokio::test]
async fn the_in_process_blob_store_observes_exact_offloaded_bytes() {
    let store = InProcessBlobStore::new();
    let context = NodeContext::new();
    let config = blob_config();
    let value = payload(OFFLOAD_THRESHOLD_BYTES + 1);

    let reference_value = offload_output_value(&*store, &context, &value, &config)
        .await
        .expect("offload");
    let reference = BlobRef::from_value(&reference_value)
        .expect("marker")
        .expect("reference");
    let mut hydrated_bytes = 0usize;
    let restored = materialize_output_value(
        &*store,
        &context,
        &reference_value,
        &config,
        &mut hydrated_bytes,
    )
    .await
    .expect("materialize");

    assert_eq!(store.puts.load(Ordering::Relaxed), 1);
    assert_eq!(store.gets.load(Ordering::Relaxed), 1);
    assert_eq!(
        store.put_bytes.load(Ordering::Relaxed),
        reference.size as usize
    );
    assert_eq!(
        store.get_bytes.load(Ordering::Relaxed),
        reference.size as usize
    );
    assert_eq!(restored, value);
    assert_eq!(hydrated_bytes, reference.size as usize);
}

#[tokio::test]
async fn the_remote_blob_lane_crosses_a_real_server_that_observes_requests() {
    let counters = Arc::new(TransportCounters::default());
    let (endpoint, server) = spawn_tonic_server(counters.clone()).await.expect("server");
    let client = PortBridgeClient::connect(endpoint).await.expect("client");
    counters.reset();
    let store = RemoteBlobStorePort::new(Arc::new(client));
    let context = NodeContext::new();
    let config = blob_config();
    let value = payload(OFFLOAD_THRESHOLD_BYTES + 1);

    let reference_value = offload_output_value(&store, &context, &value, &config)
        .await
        .expect("remote offload");
    let mut hydrated_bytes = 0usize;
    let restored = materialize_output_value(
        &store,
        &context,
        &reference_value,
        &config,
        &mut hydrated_bytes,
    )
    .await
    .expect("remote materialize");
    server.abort();

    assert_eq!(
        counters.requests.load(Ordering::Relaxed),
        2,
        "blob puts={}, gets={}, clock calls={}",
        counters.blob_puts.load(Ordering::Relaxed),
        counters.blob_gets.load(Ordering::Relaxed),
        counters.clock_calls.load(Ordering::Relaxed),
    );
    assert_eq!(restored, value);
    assert_eq!(
        hydrated_bytes,
        serde_json::to_vec(&value).expect("size").len()
    );
}

#[tokio::test]
async fn a_large_tonic_blob_uses_chunk_transfer_and_round_trips() {
    let counters = Arc::new(TransportCounters::default());
    let (endpoint, server) = spawn_tonic_server(counters.clone()).await.expect("server");
    let client = PortBridgeClient::connect(endpoint).await.expect("client");
    let store = RemoteBlobStorePort::new(Arc::new(client));
    let context = NodeContext::new();
    let config = blob_config();
    let value = payload(1_048_576);

    let reference = offload_output_value(&store, &context, &value, &config)
        .await
        .expect("remote offload");
    let mut hydrated_bytes = 0usize;
    let restored =
        materialize_output_value(&store, &context, &reference, &config, &mut hydrated_bytes)
            .await
            .expect("remote materialize");
    server.abort();

    assert_eq!(restored, value);
    assert_eq!(
        hydrated_bytes,
        serde_json::to_vec(&value).expect("size").len()
    );
    assert_eq!(counters.requests.load(Ordering::Relaxed), 0);
    assert_eq!(counters.blob_transfer_starts.load(Ordering::Relaxed), 2);
    assert!(counters.blob_chunks.load(Ordering::Relaxed) >= 8);
    assert_eq!(
        counters.blob_chunk_bytes.load(Ordering::Relaxed),
        hydrated_bytes * 2
    );
    assert_eq!(
        counters.blob_transfer_completions.load(Ordering::Relaxed),
        1
    );
}

#[tokio::test]
async fn a_large_connect_blob_uses_unary_chunk_transfer_and_round_trips() {
    let counters = Arc::new(TransportCounters::default());
    let (endpoint, server) = spawn_connect_server(counters.clone())
        .await
        .expect("server");
    let client = ConnectPortBridgeClient::connect(endpoint).expect("client");
    let store = RemoteBlobStorePort::new(Arc::new(client));
    let context = NodeContext::new();
    let config = blob_config();
    let value = payload(1_048_576);

    let reference = offload_output_value(&store, &context, &value, &config)
        .await
        .expect("remote offload");
    let mut hydrated_bytes = 0usize;
    let restored =
        materialize_output_value(&store, &context, &reference, &config, &mut hydrated_bytes)
            .await
            .expect("remote materialize");
    server.abort();

    assert_eq!(restored, value);
    assert_eq!(
        hydrated_bytes,
        serde_json::to_vec(&value).expect("size").len()
    );
    assert_eq!(counters.requests.load(Ordering::Relaxed), 0);
    assert_eq!(counters.blob_transfer_starts.load(Ordering::Relaxed), 2);
    assert!(counters.blob_chunks.load(Ordering::Relaxed) >= 8);
    assert_eq!(
        counters.blob_chunk_bytes.load(Ordering::Relaxed),
        hydrated_bytes * 2
    );
    assert_eq!(
        counters.blob_transfer_completions.load(Ordering::Relaxed),
        2
    );
}

#[tokio::test]
async fn a_zero_credit_stream_delivers_nothing_until_credit_is_granted() {
    let counters = Arc::new(TransportCounters::default());
    let (endpoint, server) = spawn_tonic_server(counters.clone()).await.expect("server");
    let client = PortBridgeClient::connect(endpoint).await.expect("client");
    let request = stream_request("bench.port", "stream", payload(STREAM_ITEM_BYTES));
    let (mut stream, control) = client
        .open_stream_with_policy(
            request,
            0,
            PortBridgeStreamPolicy {
                auto_credit: false,
                auto_ack: false,
            },
        )
        .await
        .expect("open stream");
    let opened = stream.next().await.expect("opened event").expect("event");
    assert!(matches!(opened, PortBridgeStreamEvent::Opened { .. }));
    assert_eq!(counters.items_sent.load(Ordering::Relaxed), 0);
    control.credit(1).await.expect("credit");
    let event = stream.next().await.expect("next event").expect("event");
    match event {
        PortBridgeStreamEvent::Item { sequence, .. } => assert_eq!(sequence, 1),
        other => panic!("expected the first item after credit: {other:?}"),
    }
    control.cancel("fixture test done").await.expect("cancel");
    server.abort();
}

#[tokio::test]
async fn a_closed_stream_terminates_in_sequence_order() {
    let counters = Arc::new(TransportCounters::default());
    let (endpoint, server) = spawn_tonic_server(counters.clone()).await.expect("server");
    let client = PortBridgeClient::connect(endpoint).await.expect("client");
    let request = stream_request("bench.port", "stream", payload(STREAM_ITEM_BYTES));
    let (mut stream, control) = client
        .open_stream_with_policy(
            request,
            1_024,
            PortBridgeStreamPolicy {
                auto_credit: false,
                auto_ack: false,
            },
        )
        .await
        .expect("open stream");
    let mut last_sequence = 0u64;
    let mut completed = None;
    let mut bytes = 0usize;
    while let Some(event) = stream.next().await {
        let event = event.expect("event");
        match event {
            PortBridgeStreamEvent::Opened { .. } => {}
            PortBridgeStreamEvent::Item { sequence, payload } => {
                assert_eq!(sequence, last_sequence + 1);
                last_sequence = sequence;
                bytes += serde_json::to_vec(&payload).expect("payload").len();
                if sequence == STREAM_ITEMS {
                    control.close().await.expect("close");
                }
            }
            PortBridgeStreamEvent::Completed { sequence } => {
                completed = Some(sequence);
                break;
            }
            PortBridgeStreamEvent::Error(error) => panic!("stream error: {error:?}"),
        }
    }
    server.abort();

    assert_eq!(completed, Some(STREAM_ITEMS));
    assert_eq!(last_sequence, STREAM_ITEMS);
    assert_eq!(
        counters.items_sent.load(Ordering::Relaxed),
        STREAM_ITEMS as usize
    );
    assert!(bytes >= STREAM_ITEMS as usize * STREAM_ITEM_BYTES);
}

#[tokio::test]
async fn a_slow_consumer_stalls_the_stream_at_its_credit_bound() {
    let counters = Arc::new(TransportCounters::default());
    let (endpoint, server) = spawn_tonic_server(counters.clone()).await.expect("server");
    let client = PortBridgeClient::connect(endpoint).await.expect("client");
    let request = stream_request("bench.port", "stream", payload(STREAM_ITEM_BYTES));
    let (mut stream, control) = client
        .open_stream_with_policy(
            request,
            4,
            PortBridgeStreamPolicy {
                auto_credit: false,
                auto_ack: false,
            },
        )
        .await
        .expect("open stream");
    let opened = stream.next().await.expect("opened event").expect("event");
    assert!(matches!(opened, PortBridgeStreamEvent::Opened { .. }));
    let mut items = 0u64;
    for _ in 0..4 {
        let event = stream.next().await.expect("item").expect("event");
        match event {
            PortBridgeStreamEvent::Item { .. } => items += 1,
            other => panic!("expected an item within credit: {other:?}"),
        }
    }
    assert_eq!(counters.items_sent.load(Ordering::Relaxed), 4);
    control.credit(4).await.expect("credit");
    for _ in 0..4 {
        let event = stream.next().await.expect("item").expect("event");
        match event {
            PortBridgeStreamEvent::Item { .. } => items += 1,
            other => panic!("expected an item after credit: {other:?}"),
        }
    }
    control.cancel("fixture test done").await.expect("cancel");
    server.abort();

    assert_eq!(items, 8);
    assert_eq!(counters.credits_received.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn cancellation_stops_the_stream_with_an_error_event() {
    let counters = Arc::new(TransportCounters::default());
    let (endpoint, server) = spawn_tonic_server(counters.clone()).await.expect("server");
    let client = PortBridgeClient::connect(endpoint).await.expect("client");
    let request = stream_request("bench.port", "stream", payload(STREAM_ITEM_BYTES));
    let (mut stream, control) = client
        .open_stream_with_policy(
            request,
            4,
            PortBridgeStreamPolicy {
                auto_credit: false,
                auto_ack: false,
            },
        )
        .await
        .expect("open stream");
    let mut items = 0u64;
    loop {
        let event = stream.next().await.expect("event").expect("event");
        match event {
            PortBridgeStreamEvent::Opened { .. } => {}
            PortBridgeStreamEvent::Item { .. } => {
                items += 1;
                if items == 4 {
                    control.cancel("fixture cancel").await.expect("cancel");
                }
            }
            PortBridgeStreamEvent::Error(error) => {
                assert_eq!(error.code, "CANCELLED");
                break;
            }
            other => panic!("unexpected cancellation event: {other:?}"),
        }
    }
    server.abort();

    assert!(items < 16, "cancellation must stop further items");
}

#[tokio::test]
async fn queue_fixtures_return_exact_limits_and_unique_delivery_identity() {
    for limit in [1usize, 4, 8, 32] {
        let consumer = FixtureConsumer::new((0..limit as u64 * 2).map(fixture_job).collect());
        let mut batch = consumer
            .receive_batch(&NodeContext::new(), limit)
            .await
            .expect("batch");
        assert_eq!(batch.len(), limit, "limit {limit}");
        let first: Vec<String> = batch
            .iter()
            .map(|delivery| delivery.job.invocation_id.to_string())
            .collect();
        let mut second = consumer
            .receive_batch(&NodeContext::new(), limit)
            .await
            .expect("batch");
        let after: Vec<String> = second
            .iter()
            .map(|delivery| delivery.job.invocation_id.to_string())
            .collect();
        let empty = consumer
            .receive_batch(&NodeContext::new(), limit)
            .await
            .expect("batch");
        batch.clear();
        second.clear();
        assert!(after.iter().all(|id| !first.contains(id)), "limit {limit}");
        assert!(empty.is_empty(), "limit {limit}");
        assert_eq!(consumer.deliveries_granted(), limit * 2, "limit {limit}");
    }
}

#[test]
fn benchmark_helpers_cover_selection_metadata_and_fixture_boundaries() {
    // Arrange
    let mut samples = vec![3, 1, 2];
    let counters = TransportCounters::default();
    let request = pb::PortRequest {
        port: "blobStorePort".into(),
        operation: "putIfAbsent".into(),
        ..Default::default()
    };
    let provider = FixtureProvider::default();
    let invalid_request = pb::PortRequest {
        args_json: b"not-json".to_vec(),
        ..request.clone()
    };
    let unknown_request = pb::PortRequest {
        port: "unknown".into(),
        operation: "unknown".into(),
        args_json: b"[]".to_vec(),
        ..request.clone()
    };

    // Act
    counters.record_operation(&request);
    counters.record_operation(&pb::PortRequest {
        operation: "get".into(),
        ..request.clone()
    });
    counters.record_operation(&pb::PortRequest {
        port: "clock".into(),
        operation: "now".into(),
        ..Default::default()
    });
    let invalid_reply = provider.reply(&invalid_request);
    let unknown_reply = provider.reply(&unknown_request);
    let blob_reply = provider.reply(&pb::PortRequest {
        args_json: serde_json::to_vec(&json!([{
            "bytes": [1, 2, 3],
            "contentType": "application/octet-stream"
        }]))
        .expect("blob args"),
        ..request.clone()
    });
    let blob_payload = match blob_reply.outcome {
        Some(pb::port_reply::Outcome::PayloadJson(payload)) => payload,
        _ => panic!("expected blob payload"),
    };
    let blob_hash = serde_json::from_slice::<Value>(&blob_payload)
        .expect("blob payload")
        .get("hash")
        .and_then(Value::as_str)
        .expect("blob hash")
        .to_owned();
    let get_reply = provider.reply(&pb::PortRequest {
        operation: "get".into(),
        args_json: serde_json::to_vec(&json!([{"hash": blob_hash}])).expect("get args"),
        ..request
    });
    let decoded_error = decode_payload_reply(invalid_reply);
    let decoded_unknown = decode_payload_reply(unknown_reply);
    let decoded_get = decode_payload_reply(get_reply);
    let target = target_triple();
    let metadata = git_metadata();
    let profile = profile_name();
    let custom_name = payload_name(17);
    let iterations = [
        iterations_for(1_024),
        iterations_for(1_048_576),
        iterations_for(16_777_216),
    ];
    let command = command_output("rustc", &["--version"]);
    let missing_command = command_output("flektor-program-that-does-not-exist", &[]);
    let transport_limit_error = is_transport_message_limit_error(
        &CoreError::Store {
            reason: "redacted transport error".into(),
        },
        0,
    );
    let serviced_error = is_transport_message_limit_error(
        &CoreError::Store {
            reason: "redacted transport error".into(),
        },
        1,
    );
    let application_error = is_transport_message_limit_error(
        &CoreError::Message {
            message: "error".into(),
        },
        0,
    );
    counters.reset();
    let percentile_value = percentile(&mut samples, 50);

    // Assert
    assert!(selected_lane("benchmark"));
    assert!(selected_payload(1_024));
    assert!(selected_concurrency(1));
    assert_eq!(payload_name(17), "custom");
    assert_eq!(custom_name, "custom");
    assert_eq!(iterations, [400, 100, 12]);
    assert_eq!(percentile_value, 2);
    assert!(command.is_some());
    assert!(missing_command.is_none());
    assert!(target.is_some());
    assert!(metadata.get("dirty").is_some());
    assert!(matches!(profile, "debug" | "release" | "profiling"));
    assert!(transport_limit_error);
    assert!(!serviced_error);
    assert!(!application_error);
    assert!(decoded_error.is_err());
    assert!(decoded_unknown.is_ok());
    assert_eq!(decoded_get.expect("stored bytes"), json!([1, 2, 3]));
    assert_eq!(counters.blob_puts.load(Ordering::Relaxed), 0);
    assert_eq!(counters.blob_gets.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn benchmark_measurement_lanes_cover_bounded_in_process_workloads() {
    // Arrange
    let lane = LaneContext::in_process();
    let mut meter = None;
    let store = InProcessBlobStore::new();
    let context = NodeContext::new();
    let blob = BlobInput::json(b"fixture".to_vec());

    // Act
    let timing = measure_concurrent(2, 1, || async { Ok(()) })
        .await
        .expect("concurrent measurement");
    let unary = measure_unary_lane(
        &lane,
        "in_process_test",
        "test boundary",
        1_024,
        1,
        &mut meter,
    )
    .await
    .expect("unary measurement");
    let offload = blob_offload_measurement(
        "blob_offload_test",
        "test boundary",
        &*store,
        1_024,
        &mut meter,
    )
    .await
    .expect("offload measurement");
    let hydrated = blob_hydration_measurement(
        "blob_hydration_test",
        "test boundary",
        &*store,
        &payload(1_024),
        1_024,
        &mut meter,
    )
    .await
    .expect("hydration measurement");
    let remote = measure_remote_blob_lanes(
        &lane,
        1_024,
        "in_process",
        "fixture",
        "test boundary",
        &mut meter,
    )
    .await
    .expect("remote measurement");
    let queue = measure_queue_lane(1, "continuously_available", &mut meter)
        .await
        .expect("queue measurement");
    let profile_unary_result =
        profile_unary_lane(&lane, "profile_unary_test", 1_024, 1, Duration::ZERO).await;
    let profile_remote_result = profile_remote_blob_lane(
        &lane,
        "blob_offload_remote_in_process",
        1_024,
        Duration::ZERO,
    )
    .await;
    let mut last_report = Some(Instant::now());
    report_profile_progress("test", 0, &mut last_report, &lane.counters);
    let capabilities = lane.transport.capabilities().await.expect("capabilities");
    let detailed_capabilities = lane
        .transport
        .capabilities_detailed()
        .await
        .expect("detailed capabilities");
    let health = lane.transport.health().await.expect("health");
    let reference = store.put_if_absent(&context, blob).await.expect("blob put");
    let restored = store.get(&context, &reference).await.expect("blob get");
    store
        .delete(&context, &reference)
        .await
        .expect("blob delete");
    let sampler = MemorySampler::start();
    let peak = sampler.stop();
    let process_sample = ProcessMeter::new().map(|mut meter| meter.sample());

    // Assert
    assert_eq!(timing.samples.len(), 2);
    assert_eq!(unary["completedOperations"], 400);
    assert_eq!(offload["offloaded"], false);
    assert_eq!(hydrated["hydratedBytes"], 0);
    assert_eq!(remote.len(), 2);
    assert_eq!(queue["jobs"], QUEUE_JOBS);
    assert!(profile_unary_result.is_ok());
    assert!(profile_remote_result.is_ok());
    assert_eq!(capabilities.len(), 3);
    assert!(
        detailed_capabilities
            .iter()
            .any(|value| value == "blob.transfer.resume.v1")
    );
    assert!(health.ok);
    assert_eq!(restored, b"fixture");
    assert!(peak > 0);
    assert!(process_sample.is_some());
}

#[tokio::test]
async fn benchmark_profiles_cover_tonic_connect_stream_and_slow_queue_lanes() {
    // Arrange
    let tonic = LaneContext::tonic().await.expect("tonic lane");
    let connect = LaneContext::connect().await.expect("connect lane");
    let in_process = LaneContext::in_process();
    let mut meter = None;

    // Act
    let limit_probe = tonic_message_limit_probe(&tonic).await;
    let stream_profile = profile_streaming_lane(&tonic, Duration::from_millis(10)).await;
    let unary_profile = profile_unary_lane(
        &connect,
        "connect_profile",
        1_024,
        1,
        Duration::from_millis(1),
    )
    .await;
    let offload_profile = profile_remote_blob_lane(
        &in_process,
        "blob_offload_remote_in_process",
        OFFLOAD_THRESHOLD_BYTES + 1,
        Duration::from_millis(2),
    )
    .await;
    let hydration_profile = profile_remote_blob_lane(
        &in_process,
        "blob_hydration_remote_in_process",
        OFFLOAD_THRESHOLD_BYTES + 1,
        Duration::from_millis(2),
    )
    .await;
    let queue_profile = measure_queue_lane(1, "slow_processing", &mut meter).await;
    // Assert
    assert!(limit_probe.is_ok(), "limit probe: {limit_probe:?}");
    assert!(stream_profile.is_ok(), "stream profile: {stream_profile:?}");
    assert!(unary_profile.is_ok(), "unary profile: {unary_profile:?}");
    assert!(
        offload_profile.is_ok(),
        "offload profile: {offload_profile:?}"
    );
    assert!(
        hydration_profile.is_ok(),
        "hydration profile: {hydration_profile:?}"
    );
    assert!(queue_profile.is_ok(), "queue profile: {queue_profile:?}");
}
