use super::{
    ExecutionSample, ExpectedOutput, FaultTuning, HostTuning, HttpDestinationTuning, NodeKind,
    RateSchedule, SUPPORTED_NODE_COUNTS, TerminalAccounting, TimeSeriesBucket, build_host,
    delay_values, execution_input, external_critical_path, inject_base_url, kinds_for_nodes,
    make_document, measurement_third, node_counts, projection_layers, response_body,
    sample_overhead, sample_percentiles, splitmix64, workflow_circuit_breaker_variant,
    workflow_router_definition, workload_digest,
};
use flektor_contracts::domain::workflow::WorkflowDocument;
use flektor_hosting_testkit::{FaultBehavior, FaultyHttpServer, SeededLatencyProfile};
use proptest::prelude::{ProptestConfig, any, prop_assert, proptest};
use proptest::strategy::Strategy;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::hint::black_box;
use std::time::{Duration, Instant};

#[test]
fn rate_schedule_parses_phases_and_finds_the_active_phase() {
    // Arrange
    let raw = "120:25,60:125,300:25";

    // Act
    let schedule = RateSchedule::parse(raw).expect("valid schedule");

    // Assert
    assert_eq!(schedule.total_seconds(), 480);
    assert_eq!(schedule.peak_rate(), 125);
    assert_eq!(schedule.first_rate(), 25);
    assert_eq!(schedule.phase_index_at(Duration::from_secs(119)), Some(0));
    assert_eq!(schedule.phase_index_at(Duration::from_secs(120)), Some(1));
    assert_eq!(schedule.phase_index_at(Duration::from_secs(180)), Some(2));
    assert_eq!(schedule.phase_index_at(Duration::from_secs(480)), None);
}

#[test]
fn rate_schedule_rejects_malformed_phases() {
    // Arrange
    let inputs = ["", "10", "0:5", "5:0", "5:257", "a:5", "5:b", "7200:5,1:5"];

    // Act
    let rejected = inputs
        .iter()
        .map(|raw| RateSchedule::parse(raw).is_err())
        .collect::<Vec<_>>();

    // Assert
    assert!(rejected.iter().all(|rejected| *rejected), "{rejected:?}");
}

#[test]
fn fault_tuning_defaults_to_off_and_parses_ratios() {
    // Arrange
    let off = FaultTuning::parse(None, None, None).expect("defaults");

    // Act
    let on = FaultTuning::parse(Some("0.05"), Some("0.05"), Some("1500")).expect("ratios");
    let over = FaultTuning::parse(Some("0.7"), Some("0.4"), None);
    let negative = FaultTuning::parse(Some("-0.1"), None, None);

    // Assert
    assert!(!off.is_enabled());
    assert!(on.is_enabled());
    assert_eq!(on.error_per_mille, 50);
    assert_eq!(on.slow_per_mille, 50);
    assert_eq!(on.slow_millis, 1_500);
    assert!(over.is_err());
    assert!(negative.is_err());
}

#[test]
fn terminal_accounting_flags_missing_and_duplicated_terminals() {
    // Arrange
    let sample = |request| ExecutionSample {
        request,
        ..ExecutionSample::default()
    };
    let samples = [sample(0), sample(1), sample(1), sample(3)];

    // Act
    let accounting = TerminalAccounting::from_samples(5, &samples);

    // Assert
    assert_eq!(accounting.terminal_once, 2);
    assert_eq!(accounting.duplicated, 1);
    assert_eq!(accounting.missing, 2);
}

#[test]
fn time_series_bucket_index_uses_ten_second_windows() {
    // Arrange
    let bucket = TimeSeriesBucket {
        offered: 5,
        rejected: 1,
        completed: 4,
        successes: 3,
        overhead_nanos: vec![10, 20, 30],
    };

    // Act
    let json = bucket.to_json(2);

    // Assert
    assert_eq!(TimeSeriesBucket::index_at(Duration::from_secs(9)), 0);
    assert_eq!(TimeSeriesBucket::index_at(Duration::from_secs(10)), 1);
    assert_eq!(json["startSeconds"], 20);
    assert_eq!(json["completed"], 4);
    assert_eq!(json["engineOverhead"]["p99Nanos"], 30);
}

fn median_micros(mut samples: Vec<Duration>) -> f64 {
    samples.sort();
    samples[samples.len() / 2].as_secs_f64() * 1e6
}

/// PERF-18 WP3: the cost of parsing a stored PERF-10 definition on every PostgreSQL view load,
/// against the byte comparison that a parsed-definition cache hit performs instead.
#[test]
#[ignore = "measurement: run in the release profile with --nocapture"]
fn stored_definition_parse_cost_against_a_byte_comparison() {
    for nodes in [40_usize, 120, 160] {
        // Arrange
        let (mut definition, _, _, _) =
            make_document(nodes, 10 * 1024, 7, false).expect("PERF-10 workload");
        let object = definition
            .as_object_mut()
            .expect("generated workflow object");
        let api_version = object.remove("apiVersion").expect("generated API version");
        object.insert("api_version".into(), api_version);
        let document: WorkflowDocument =
            serde_json::from_value(definition).expect("generated workflow document");
        let stored = serde_json::to_vec(&document).expect("stored definition");
        let cached = stored.clone();
        let mut parse = Vec::with_capacity(400);
        let mut compare = Vec::with_capacity(400);

        // Act
        for _ in 0..400 {
            let started = Instant::now();
            let value: Value = serde_json::from_slice(&stored).expect("stored JSON");
            let parsed: WorkflowDocument = serde_json::from_value(value).expect("definition");
            black_box(parsed);
            parse.push(started.elapsed());
            let started = Instant::now();
            black_box(black_box(stored.as_slice()) == black_box(cached.as_slice()));
            compare.push(started.elapsed());
        }

        // Assert
        let parse = median_micros(parse);
        let compare = median_micros(compare);
        println!(
            "{}",
            json!({
                "lane": "perf18_wp3_definition_parse",
                "nodes": nodes,
                "storedBytes": stored.len(),
                "parseMicrosP50": parse,
                "byteCompareMicrosP50": compare,
            })
        );
        assert!(compare < parse);
    }
}

fn perf10_document_strategy() -> impl Strategy<Value = (usize, WorkflowDocument)> {
    (40usize..=64, any::<u64>(), any::<bool>()).prop_map(|(node_limit, seed, compact)| {
        let (mut definition, _, _, _) = make_document(node_limit, 1024, seed, compact)
            .expect("bounded PERF-10 workload generation");
        let object = definition
            .as_object_mut()
            .expect("generated workflow object");
        let api_version = object.remove("apiVersion").expect("generated API version");
        object.insert("api_version".into(), api_version);
        let encoded = serde_json::to_string(&definition).expect("generated workflow JSON");
        let document =
            WorkflowDocument::from_json_str(&encoded).expect("generated workflow document");
        (node_limit, document)
    })
}

#[test]
fn http_destination_tuning_parses_bounded_values() {
    // Arrange
    let cases = [
        (Some("64"), Some("0")),
        (None, None),
        (Some("0"), None),
        (Some("257"), None),
        (None, Some("-1")),
    ];

    // Act
    let parsed = cases.map(|(concurrency, rps)| HttpDestinationTuning::parse(concurrency, rps));

    // Assert
    assert_eq!(
        parsed[0].as_ref().ok(),
        Some(&HttpDestinationTuning {
            max_concurrent: Some(64),
            requests_per_second: Some(0),
        })
    );
    assert_eq!(
        parsed[1].as_ref().ok(),
        Some(&HttpDestinationTuning::default())
    );
    assert!(parsed[2..].iter().all(Result::is_err));
}

#[test]
fn decision_workload_generator_is_deterministic_and_has_requested_size() {
    // Arrange
    let first = make_document(120, 50 * 1024, 39, false).expect("full workload");
    let second = make_document(120, 50 * 1024, 39, false).expect("repeat workload");

    // Assert
    assert_eq!(first.1, second.1);
    assert_eq!(first.0, second.0);
    assert_eq!(first.0["nodes"].as_array().expect("nodes").len(), 120);
    assert_eq!(first.0["nodes"][119]["operation"], "core.end");
    assert_eq!(first.2.len(), node_counts(119)[0]);
    assert_eq!(response_body(50 * 1024).expect("body").len(), 50 * 1024);
}

#[test]
fn workflow_circuit_breaker_variant_is_explicit_and_changes_definition_digest() {
    let (baseline, _, _, _) = make_document(40, 10 * 1024, 39, false).expect("baseline workload");
    let (baseline, baseline_digest) =
        workflow_circuit_breaker_variant(baseline, false).expect("baseline variant");
    let (enabled, enabled_digest) =
        workflow_circuit_breaker_variant(baseline.clone(), true).expect("breaker workload");

    assert_ne!(baseline_digest, enabled_digest);
    assert_eq!(baseline["workflow"]["responseNode"], "finish");
    assert!(baseline["workflow"].get("policies").is_none());
    assert_eq!(enabled["workflow"]["responseNode"], "finish");
    assert_eq!(enabled["workflow"]["policies"]["circuitBreaker"], json!({}));
}

#[test]
fn workflow_router_b39_variant_uses_stable_weighted_child_versions() {
    let (definition, digest) =
        workflow_router_definition("decision-target").expect("router definition");

    assert_eq!(definition["workflow"]["responseNode"], "finish");
    assert_eq!(
        definition["nodes"][0]["input"]["workflowId"],
        "decision-target"
    );
    assert_eq!(
        definition["nodes"][0]["input"]["version"]["$weightedPick"]["choices"],
        json!([["1.0.0", 1], ["2.0.0", 1]])
    );
    assert_eq!(
        definition["nodes"][1]["input"]["childExecutionId"],
        "@node.route.output.executionId"
    );
    assert!(digest.starts_with("sha256:"));
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]

    #[test]
    fn perf10_generator_produces_bounded_workflow_documents(
        (node_limit, document) in perf10_document_strategy(),
    ) {
        prop_assert!(!document.nodes.is_empty());
        prop_assert!(document.nodes.len() <= node_limit);
        prop_assert!(document.nodes.iter().all(|node| !node.id.is_empty()));
    }
}

#[test]
fn shared_workload_manifest_digest_matches_the_typescript_lane() {
    // Arrange
    let digest = workload_digest(120, 50 * 1024, 39, false).expect("manifest digest");

    // Assert
    assert_eq!(
        digest,
        "sha256:18f1022f3df0d15aa4cc45a3b6be9206022bb1f0aa291b4148d2fa2fe02662e9"
    );
}

#[test]
fn generator_covers_every_supported_node_count() {
    // Arrange
    let counts = SUPPORTED_NODE_COUNTS;

    // Act
    let generated = counts.map(|nodes| kinds_for_nodes(nodes, 39).len());

    // Assert
    assert_eq!(generated, counts.map(|nodes| nodes - 1));
}

#[test]
fn workload_digest_stays_stable_for_existing_node_counts() {
    // Arrange
    let cases = [
        (
            40,
            "sha256:2cb00ae7aa89e1992dbb9975dd2aab664646994ce60d68a1ca8fce966e91cd4f",
        ),
        (
            80,
            "sha256:1ee1234593bbe6a3dc1d3a416e800780486aa4ac66a46ebce6a3ff4d5c2d1ba7",
        ),
        (
            120,
            "sha256:18f1022f3df0d15aa4cc45a3b6be9206022bb1f0aa291b4148d2fa2fe02662e9",
        ),
        (
            160,
            "sha256:e68f5878353228d69cbeffeabbc7bdf3c28aa6d4c8822cc5f8d1e07be2ef37eb",
        ),
    ];

    // Assert
    for (nodes, expected) in cases {
        assert_eq!(
            workload_digest(nodes, 50 * 1024, 39, false).expect("manifest digest"),
            expected
        );
    }
}

#[test]
fn fifty_node_full_manifest_matches_the_typescript_lane() {
    // Arrange
    let digest = workload_digest(50, 10 * 1024, 39, false).expect("manifest digest");

    // Assert
    assert_eq!(
        digest,
        "sha256:4dab8c043d546dfade7b16f25323d8e93234c882eddb54976cc62b5f31c2512f"
    );
}

#[test]
fn compact_fifty_node_manifest_preserves_each_required_kind() {
    // Arrange
    let compact_digest = workload_digest(50, 10 * 1024, 39, true).expect("compact manifest digest");
    let counts = node_counts(49);

    // Assert
    assert_eq!(
        compact_digest,
        "sha256:d257f5f3d8a2b6d79f3262e6446df75f0e015f55015aa77015415adeb27b1b50"
    );
    assert_eq!(counts.iter().sum::<usize>(), 49);
    assert!(counts.iter().all(|count| *count > 0));
    assert_eq!(counts, [7, 27, 5, 5, 3, 2]);
}

#[test]
fn compact_graph_drops_projection_nodes_while_preserving_terminal_references() {
    // Arrange
    let full = make_document(80, 10 * 1024, 11, false).expect("full workload");
    let compact = make_document(80, 10 * 1024, 11, true).expect("compact workload");
    let full_nodes = full.0["nodes"].as_array().expect("full nodes");
    let compact_nodes = compact.0["nodes"].as_array().expect("compact nodes");

    // Assert
    assert!(compact_nodes.len() < full_nodes.len());
    assert_eq!(full.2, compact.2);
    assert_eq!(full.3, compact.3);
    assert_eq!(
        full.0["nodes"][full_nodes.len() - 1]["operation"],
        "core.end"
    );
    assert_eq!(
        compact.0["nodes"][compact_nodes.len() - 1]["operation"],
        "core.end"
    );
}

#[test]
fn decision_workload_has_requested_operation_shape() {
    // Arrange
    let kinds = kinds_for_nodes(160, 81);
    let counts = node_counts(159);

    // Assert
    assert_eq!(kinds.len(), 159);
    for (index, count) in counts.iter().enumerate() {
        assert_eq!(
            kinds
                .iter()
                .filter(|kind| **kind == NodeKind::ALL[index])
                .count(),
            *count
        );
    }
    assert_ne!(splitmix64(81), splitmix64(82));
}

#[test]
fn projection_layers_have_widths_from_one_through_eight() {
    // Arrange
    let layers = projection_layers(36);

    // Assert
    assert_eq!(
        layers.iter().map(Vec::len).collect::<Vec<_>>(),
        [1, 2, 3, 4, 5, 6, 7, 8]
    );
    assert!(layers.iter().all(|layer| (1..=8).contains(&layer.len())));
}

#[test]
fn external_time_metric_subtracts_only_the_longest_external_path() {
    // Arrange
    let trace = json!({
        "nodes": [
            {"nodeId": "http-a"},
            {"nodeId": "http-b"},
            {"nodeId": "finish"}
        ],
        "edges": [
            {"fromNode": "http-a", "toNode": "finish"},
            {"fromNode": "http-b", "toNode": "finish"}
        ]
    });
    let delays = BTreeMap::from([("http-a".into(), 20), ("http-b".into(), 45)]);

    // Act
    let critical = external_critical_path(&trace, &delays);

    // Assert
    assert_eq!(critical, Some(45));
}

#[test]
fn zero_external_delays_produce_zero_critical_path_external_time() {
    // Arrange
    let trace: Value = json!({
        "nodes": [{"nodeId": "http-a"}, {"nodeId": "finish"}],
        "edges": [{"fromNode": "http-a", "toNode": "finish"}]
    });

    // Act
    let critical = external_critical_path(&trace, &BTreeMap::from([("http-a".into(), 0)]));

    // Assert
    assert_eq!(critical, Some(0));
}

#[test]
fn unresolved_predecessor_invalidates_the_external_critical_path() {
    let trace = json!({
        "nodes": [{"nodeId": "http-a"}, {"nodeId": "finish"}],
        "edges": [
            {"fromNode": "http-a", "toNode": "finish"},
            {"fromNode": "missing", "toNode": "finish"}
        ]
    });
    assert_eq!(
        external_critical_path(&trace, &BTreeMap::from([("http-a".into(), 20)])),
        None
    );
}

#[test]
fn successful_overhead_excludes_failed_samples() {
    let samples = [
        ExecutionSample {
            end_to_end_nanos: 1,
            ..ExecutionSample::default()
        },
        ExecutionSample {
            end_to_end_nanos: 20,
            critical_external_nanos: 5,
            succeeded: true,
            ..ExecutionSample::default()
        },
    ];
    let all = sample_percentiles(samples.iter().map(sample_overhead));
    let successful = sample_percentiles(
        samples
            .iter()
            .filter(|sample| sample.succeeded)
            .map(sample_overhead),
    );
    assert_eq!(all["p99Nanos"], 15);
    assert_eq!(successful["p99Nanos"], 15);
}

#[test]
fn measurement_thirds_exclude_drain_and_cover_boundaries() {
    let window = Duration::from_secs(90);
    assert_eq!(measurement_third(Duration::ZERO, window), Some(0));
    assert_eq!(measurement_third(Duration::from_secs(30), window), Some(1));
    assert_eq!(measurement_third(Duration::from_secs(60), window), Some(2));
    assert_eq!(measurement_third(window, window), None);
    assert_eq!(measurement_third(Duration::ZERO, Duration::ZERO), None);
}

#[test]
fn percentiles_round_up_like_the_typescript_lane() {
    let percentiles = sample_percentiles([10, 20, 30, 40].into_iter());
    assert_eq!(percentiles["p50Nanos"], 30);
    assert_eq!(percentiles["p95Nanos"], 40);
    assert_eq!(percentiles["p99Nanos"], 40);
}

#[tokio::test]
async fn full_and_compact_workflows_return_equal_outputs_for_one_hundred_inputs() {
    // Arrange
    let (mut full, _, http_ids, routes) =
        make_document(40, 10 * 1024, 73, false).expect("full workload");
    let (mut compact, _, _, _) = make_document(40, 10 * 1024, 73, true).expect("compact workload");
    let response = response_body(10 * 1024).expect("HTTP response body");
    let zero_delay = SeededLatencyProfile::new(73, Duration::ZERO, Duration::ZERO, Duration::ZERO)
        .expect("zero-delay profile");
    let server = FaultyHttpServer::start(
        routes
            .values()
            .map(|route| {
                (
                    route.clone(),
                    FaultBehavior::RespondWithSeededLatency {
                        status: 200,
                        body: response.clone(),
                        profile: zero_delay,
                    },
                )
            })
            .collect(),
    )
    .await
    .expect("fault server");
    let base_url = format!("http://{}", server.address());
    inject_base_url(&mut full, &base_url);
    inject_base_url(&mut compact, &base_url);
    let host = build_host(base_url, HostTuning::default())
        .await
        .expect("in-process Host");
    let full_registration = host.register(full).await.expect("register full workflow");
    let compact_registration = host
        .register(compact)
        .await
        .expect("register compact workflow");

    let expected = ExpectedOutput::new(40, 73, http_ids.clone(), false);

    // Act
    for input_seed in 0..100 {
        let input = execution_input(input_seed);
        let full_result = host
            .run(full_registration.workflow_id.clone(), input.clone())
            .await
            .expect("full workflow execution");
        let compact_result = host
            .run(compact_registration.workflow_id.clone(), input)
            .await
            .expect("compact workflow execution");

        // Assert
        assert_eq!(full_result.status, compact_result.status);
        assert_eq!(
            full_result.status.as_str(),
            "succeeded",
            "full workflow error: {:?}",
            full_result.error
        );
        assert_eq!(full_result.output, compact_result.output);
        assert!(
            expected.matches(&full_result, input_seed),
            "unexpected benchmark output: {:?}",
            full_result.output
        );
        let validations = full_result
            .output
            .as_ref()
            .and_then(|output| output.pointer("/body/validations"))
            .and_then(Value::as_object)
            .expect("terminal validation results");
        assert!(validations.values().all(|value| value == true));
        let external_scores = full_result
            .output
            .as_ref()
            .and_then(|output| output.pointer("/body/externalScores"))
            .and_then(Value::as_object)
            .expect("terminal external response scores");
        assert_eq!(external_scores.len(), http_ids.len());
        assert!(external_scores.values().all(|value| value == 42));
        let delays = delay_values(&full_result, &http_ids);
        assert_eq!(
            delays.len(),
            http_ids.len(),
            "external delay headers are missing for HTTP nodes: {:?}",
            http_ids
        );
        assert!(delays.values().all(|delay| *delay == 0));
        assert_eq!(
            full_result
                .trace
                .as_ref()
                .and_then(|trace| external_critical_path(trace, &delays)),
            Some(0)
        );
    }
    assert_eq!(http_ids.len(), routes.len());
    host.close().await.expect("close benchmark Host");
    server.shutdown().await.expect("stop fault server");
}

#[tokio::test]
async fn fixed_latency_is_reported_on_the_execution_critical_path() {
    // Arrange
    let (mut definition, _, http_ids, routes) =
        make_document(40, 10 * 1024, 91, false).expect("workload");
    let response = response_body(10 * 1024).expect("HTTP response body");
    let fixed_delay = Duration::from_millis(1);
    let profile = SeededLatencyProfile::new(91, fixed_delay, fixed_delay, fixed_delay)
        .expect("fixed latency profile");
    let server = FaultyHttpServer::start(
        routes
            .values()
            .map(|route| {
                (
                    route.clone(),
                    FaultBehavior::RespondWithSeededLatency {
                        status: 200,
                        body: response.clone(),
                        profile,
                    },
                )
            })
            .collect(),
    )
    .await
    .expect("fault server");
    let base_url = format!("http://{}", server.address());
    inject_base_url(&mut definition, &base_url);
    let host = build_host(base_url, HostTuning::default())
        .await
        .expect("in-process Host");
    let registration = host.register(definition).await.expect("register workflow");

    // Act
    let started = Instant::now();
    let result = host
        .run(registration.workflow_id, execution_input(18))
        .await
        .expect("workflow execution");
    let end_to_end_nanos = started.elapsed().as_nanos();
    let delays = delay_values(&result, &http_ids);
    let critical_external_nanos =
        external_critical_path(result.trace.as_ref().expect("trace"), &delays)
            .expect("complete external path");
    let overhead_nanos = end_to_end_nanos.saturating_sub(critical_external_nanos);

    // Assert
    assert_eq!(result.status.as_str(), "succeeded");
    assert_eq!(delays.len(), http_ids.len());
    assert!(delays.values().all(|delay| *delay == 1_000_000));
    assert_eq!(critical_external_nanos, 1_000_000);
    assert!(end_to_end_nanos > critical_external_nanos);
    assert_eq!(end_to_end_nanos - overhead_nanos, critical_external_nanos);
    host.close().await.expect("close benchmark Host");
    server.shutdown().await.expect("stop fault server");
}

#[tokio::test]
async fn terminal_output_can_read_http_response_body_fields() {
    // Arrange
    let response = response_body(10 * 1024).expect("HTTP response body");
    let profile = SeededLatencyProfile::new(97, Duration::ZERO, Duration::ZERO, Duration::ZERO)
        .expect("zero-delay profile");
    let server = FaultyHttpServer::start(vec![(
        "/response-000".into(),
        FaultBehavior::RespondWithSeededLatency {
            status: 200,
            body: response,
            profile,
        },
    )])
    .await
    .expect("fault server");
    let base_url = format!("http://{}", server.address());
    let definition = json!({
        "apiVersion": "1.0.0",
        "workflow": {"id": "perf10-http-body-reference", "entry": ["request"]},
        "nodes": [
            {
                "id": "request",
                "operation": "FLEKTOR.HTTP:REQUEST",
                "input": {
                    "url": format!("{base_url}/response-000"),
                    "method": "GET",
                    "response": {"mode": "envelope"}
                }
            },
            {
                "id": "finish",
                "operation": "core.end",
                "input": {
                    "kind": "http",
                    "statusCode": 200,
                    "headers": {},
                    "body": {"score": "@node.request.output.body.score"}
                }
            }
        ],
        "edges": [{"from": {"all": ["request"]}, "to": "finish"}]
    });
    let host = build_host(base_url, HostTuning::default())
        .await
        .expect("in-process Host");
    let registration = host.register(definition).await.expect("register workflow");

    // Act
    let result = host
        .run(registration.workflow_id, execution_input(4))
        .await
        .expect("workflow execution");

    // Assert
    assert_eq!(result.status.as_str(), "succeeded", "{:?}", result.error);
    let output = result.output.expect("terminal output");
    assert_eq!(output["body"]["score"], 42);
    host.close().await.expect("close benchmark Host");
    server.shutdown().await.expect("stop fault server");
}

#[test]
fn host_tuning_parses_bounded_values_and_rejects_zero() {
    // Arrange
    let unset = (None, None);
    let tuned = (Some("64"), Some("1073741824"));
    let invalid = [
        (Some("0"), None),
        (Some("4097"), None),
        (None, Some("0")),
        (Some("x"), None),
    ];

    // Act
    let unset = HostTuning::parse(unset.0, unset.1).expect("unset tuning");
    let tuned = HostTuning::parse(tuned.0, tuned.1).expect("tuned values");
    let rejected = invalid
        .iter()
        .filter(|(worker, retained)| HostTuning::parse(*worker, *retained).is_err())
        .count();

    // Assert
    assert_eq!(unset, HostTuning::default());
    assert_eq!(tuned.worker_concurrency, Some(64));
    assert_eq!(tuned.retained_payload_bytes, Some(1_073_741_824));
    assert_eq!(rejected, invalid.len());
}

#[tokio::test]
async fn tuned_host_reports_effective_worker_concurrency_and_retained_limit() {
    // Arrange
    let tuning = HostTuning {
        worker_concurrency: Some(128),
        retained_payload_bytes: Some(64 * 1024 * 1024),
    };
    let host = build_host("http://127.0.0.1:9".into(), tuning)
        .await
        .expect("tuned in-process Host");

    // Act
    let effective = HostTuning::effective(&host)
        .await
        .expect("effective tuning");

    // Assert
    assert_eq!(effective["workerConcurrency"], 128);
    assert_eq!(effective["retainedPayloadLimitBytes"], 64 * 1024 * 1024);
    host.close().await.expect("close benchmark Host");
}
