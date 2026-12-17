use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value, json};

use crate::config::{
    DEFAULT_SINK_TIMEOUT_MS, MAX_QUEUE_CAPACITY, MAX_SINK_TIMEOUT_MS, MIN_SINK_TIMEOUT_MS,
};
use crate::config::{DependencyConcurrencyConfig, EngineRuntimeConfig, RuntimeConfigError};
use crate::contracts::ports::LogLevel;
use crate::contracts::ports::{
    DEFAULT_BATCH_RECOVERY_CONSECUTIVE_FAILURE_THRESHOLD, DEFAULT_BATCH_RECOVERY_MAX_EXECUTIONS,
    DEFAULT_BATCH_RECOVERY_MAX_IN_FLIGHT, DEFAULT_BATCH_RECOVERY_MAX_PREVIEWS_PER_SCOPE,
    DEFAULT_BATCH_RECOVERY_PREVIEW_TTL_SECONDS, DEFAULT_BATCH_RECOVERY_RATE_PER_SECOND,
    DEFAULT_VISIBILITY_QUERY_RATE_PER_MINUTE, MAX_BATCH_RECOVERY_CONSECUTIVE_FAILURE_THRESHOLD,
    MAX_BATCH_RECOVERY_MAX_EXECUTIONS, MAX_BATCH_RECOVERY_MAX_IN_FLIGHT,
    MAX_BATCH_RECOVERY_MAX_PREVIEWS_PER_SCOPE, MAX_BATCH_RECOVERY_PREVIEW_TTL_SECONDS,
    MAX_BATCH_RECOVERY_RATE_PER_SECOND, MAX_VISIBILITY_QUERY_PAGE_SIZE,
    MAX_VISIBILITY_QUERY_RATE_PER_MINUTE, MAX_VISIBILITY_QUERY_TERMS,
};
use crate::contracts::telemetry::{DEFAULT_MAX_WORKFLOW_LABELS, MAX_WORKFLOW_LABELS};
use crate::domain::context::{Capability, Scope};
use crate::domain::runtime::ChangeClass;
use crate::runtime_config_registry::{
    AdaptiveSpec, AutonomyLevel, ConfigRange, DefaultSource, KeyKind, Mutability, RuntimeConfigKey,
    RuntimeConfigRegistry,
};

const SCHEMA: &str = include_str!("../../../contracts/1.0.0/schemas/runtime-config.schema.json");
const HOST_OPTIONS_SCHEMA: &str =
    include_str!("../../../contracts/1.0.0/schemas/host-options.schema.json");
const FEATURE_DOCUMENTATION: &str =
    include_str!("../../../docs/features/21-configuration-and-deployment.md");

#[test]
fn every_registry_key_declares_performance_metadata() {
    // Arrange
    let keys = RuntimeConfigRegistry::keys();

    // Act
    let classes = keys
        .iter()
        .map(|key| key.class.as_str())
        .collect::<BTreeSet<_>>();
    let performance_types = keys
        .iter()
        .map(|key| key.perf_type.as_str())
        .collect::<BTreeSet<_>>();
    let invalid = keys
        .iter()
        .filter(|key| {
            let expected_level = match key.mutability {
                Mutability::Dynamic => AutonomyLevel::Reloadable,
                Mutability::StartupOnly => AutonomyLevel::Startup,
            };
            key.level != expected_level
                || key.formula.is_some_and(str::is_empty)
                || key.invariants.iter().any(|invariant| invariant.is_empty())
                || key.adaptive.is_some_and(|spec| !spec.is_complete())
                || (key.level == AutonomyLevel::Adaptive && key.adaptive.is_none())
        })
        .map(|key| key.path)
        .collect::<Vec<_>>();

    // Assert
    assert!(!keys.is_empty());
    assert_eq!(classes, BTreeSet::from(["A", "B", "D"]));
    assert_eq!(
        performance_types,
        BTreeSet::from(["T1", "T2", "T3", "T4", "T5", "T6", "T7"])
    );
    assert!(invalid.is_empty(), "invalid registry metadata: {invalid:?}");
}

#[test]
fn process_scoped_keys_match_the_process_singletons() {
    // Arrange
    let expected = BTreeSet::from([
        "workflowCompilerCapacity",
        "validatedDocumentCapacity",
        "redactionPlanCapacity",
        "casRetryPolicy.maxAttempts",
        "casRetryPolicy.baseDelayMs",
        "casRetryPolicy.maxDelayMs",
    ]);

    // Act
    let actual = RuntimeConfigRegistry::process_scoped().collect::<BTreeSet<_>>();

    // Assert
    assert_eq!(actual, expected);
}

#[test]
fn every_runtime_config_schema_key_declares_process_scope() {
    // Arrange
    let schema = SchemaIndex::load();

    // Act
    let mismatches = RuntimeConfigRegistry::keys()
        .iter()
        .filter(|key| schema.leaves[key.path]["x-flektor-process-scoped"] != key.process_scoped)
        .map(|key| key.path)
        .collect::<Vec<_>>();

    // Assert
    assert!(
        mismatches.is_empty(),
        "process scope differs: {mismatches:?}"
    );
}

#[test]
fn reloadable_keys_are_dynamic_and_adaptive_keys_carry_a_complete_spec() {
    // Arrange
    let keys = RuntimeConfigRegistry::keys();

    // Act
    let invalid = keys
        .iter()
        .filter(|key| match key.level {
            AutonomyLevel::Startup => key.mutability != Mutability::StartupOnly,
            AutonomyLevel::Reloadable => key.mutability != Mutability::Dynamic,
            AutonomyLevel::Adaptive => {
                key.mutability != Mutability::Dynamic
                    || key.adaptive.is_none_or(|spec| !spec.is_complete())
            }
        })
        .map(|key| key.path)
        .collect::<Vec<_>>();

    // Assert
    assert!(invalid.is_empty(), "invalid autonomy levels: {invalid:?}");
}

#[test]
fn visibility_query_quotas_have_bounded_startup_only_defaults() {
    // Arrange
    let defaults = EngineRuntimeConfig::default();
    let paths = [
        "visibility.queryRatePerMinute",
        "visibility.queryMaxPageSize",
        "visibility.queryMaxTerms",
    ];

    // Act
    let startup_only = paths
        .iter()
        .map(|path| RuntimeConfigRegistry::get(path).is_some_and(|key| key.is_startup_only()))
        .collect::<Vec<_>>();
    let mut invalid = defaults.clone();
    invalid.visibility.query_rate_per_minute = MAX_VISIBILITY_QUERY_RATE_PER_MINUTE + 1;

    // Assert
    assert_eq!(
        defaults.visibility.query_rate_per_minute,
        DEFAULT_VISIBILITY_QUERY_RATE_PER_MINUTE
    );
    assert_eq!(
        defaults.visibility.query_max_page_size,
        MAX_VISIBILITY_QUERY_PAGE_SIZE
    );
    assert_eq!(
        defaults.visibility.query_max_terms,
        MAX_VISIBILITY_QUERY_TERMS
    );
    assert!(startup_only.into_iter().all(|value| value));
    assert!(invalid.validate().is_err());
}

#[test]
fn batch_recovery_limits_have_bounded_startup_only_defaults() {
    // Arrange
    let defaults = EngineRuntimeConfig::default();
    let paths = [
        "recovery.maxBatchExecutions",
        "recovery.previewTtlSeconds",
        "recovery.maxPreviewsPerScope",
        "recovery.maxInFlight",
        "recovery.ratePerSecond",
        "recovery.consecutiveFailureThreshold",
    ];

    // Act
    let startup_only = paths
        .iter()
        .map(|path| RuntimeConfigRegistry::get(path).is_some_and(|key| key.is_startup_only()))
        .collect::<Vec<_>>();
    let mut invalid = defaults.clone();
    invalid.recovery.max_batch_executions = MAX_BATCH_RECOVERY_MAX_EXECUTIONS + 1;

    // Assert
    assert_eq!(
        defaults.recovery.max_batch_executions,
        DEFAULT_BATCH_RECOVERY_MAX_EXECUTIONS
    );
    assert_eq!(
        defaults.recovery.preview_ttl_seconds,
        DEFAULT_BATCH_RECOVERY_PREVIEW_TTL_SECONDS
    );
    assert_eq!(
        defaults.recovery.max_previews_per_scope,
        DEFAULT_BATCH_RECOVERY_MAX_PREVIEWS_PER_SCOPE
    );
    assert_eq!(
        defaults.recovery.max_in_flight,
        DEFAULT_BATCH_RECOVERY_MAX_IN_FLIGHT
    );
    assert_eq!(
        defaults.recovery.rate_per_second,
        DEFAULT_BATCH_RECOVERY_RATE_PER_SECOND
    );
    assert_eq!(
        defaults.recovery.consecutive_failure_threshold,
        DEFAULT_BATCH_RECOVERY_CONSECUTIVE_FAILURE_THRESHOLD
    );
    assert!(startup_only.into_iter().all(|value| value));
    assert!(invalid.validate().is_err());
    let mut invalid = defaults.clone();
    invalid.recovery.max_in_flight = MAX_BATCH_RECOVERY_MAX_IN_FLIGHT + 1;
    assert!(invalid.validate().is_err());
    let mut invalid = defaults.clone();
    invalid.recovery.rate_per_second = MAX_BATCH_RECOVERY_RATE_PER_SECOND + 1;
    assert!(invalid.validate().is_err());
    let mut invalid = defaults.clone();
    invalid.recovery.consecutive_failure_threshold =
        MAX_BATCH_RECOVERY_CONSECUTIVE_FAILURE_THRESHOLD + 1;
    assert!(invalid.validate().is_err());
    assert!(
        RuntimeConfigRegistry::get("recovery.previewTtlSeconds")
            .expect("preview TTL key")
            .kind
            == KeyKind::Integer(ConfigRange::new(1, MAX_BATCH_RECOVERY_PREVIEW_TTL_SECONDS))
    );
    assert!(
        RuntimeConfigRegistry::get("recovery.maxPreviewsPerScope")
            .expect("preview count key")
            .kind
            == KeyKind::Integer(ConfigRange::new(
                1,
                MAX_BATCH_RECOVERY_MAX_PREVIEWS_PER_SCOPE as u64
            ))
    );
}

#[test]
fn no_key_is_adaptive_today() {
    // Arrange
    let keys = RuntimeConfigRegistry::keys();

    // Act
    let adaptive = keys
        .iter()
        .filter(|key| key.level == AutonomyLevel::Adaptive || key.adaptive.is_some())
        .map(|key| key.path)
        .collect::<Vec<_>>();

    // Assert
    assert!(
        adaptive.is_empty(),
        "unexpected adaptive keys: {adaptive:?}"
    );
}

#[test]
fn runtime_schema_metadata_matches_the_registry() {
    // Arrange
    let schema = SchemaIndex::load();

    // Act
    let mismatches = RuntimeConfigRegistry::keys()
        .iter()
        .filter(|key| {
            let property = &schema.leaves[key.path];
            let adaptive = key.adaptive.map_or(Value::Null, |spec| {
                json!({
                    "min": spec.min,
                    "max": spec.max,
                    "signal": spec.signal,
                    "cooldownMs": spec.cooldown_ms,
                    "killSwitch": spec.kill_switch,
                })
            });
            property["x-flektor-class"] != key.class.as_str()
                || property["x-flektor-perf-type"] != key.perf_type.as_str()
                || property["x-flektor-level"] != key.level.as_str()
                || property["x-flektor-formula"] != json!(key.formula)
                || property["x-flektor-invariants"] != json!(key.invariants)
                || property["x-flektor-adaptive"] != adaptive
        })
        .map(|key| key.path)
        .collect::<Vec<_>>();

    // Assert
    assert!(mismatches.is_empty(), "metadata differs: {mismatches:?}");
}

#[test]
fn host_options_schema_declares_startup_timeout_and_schema_version() {
    // Arrange
    let schema: Value = serde_json::from_str(HOST_OPTIONS_SCHEMA).expect("schema parses");

    // Act
    let version = schema["x-flektor-schema-version"].as_u64();
    let startup_timeout = &schema["properties"]["startupTimeoutMs"];

    // Assert
    assert_eq!(version, Some(1));
    assert_eq!(startup_timeout["type"], "integer");
    assert_eq!(startup_timeout["minimum"], 1);
    assert_eq!(startup_timeout["maximum"], 300_000);
    assert!(schema["properties"]["storage"].is_null());
    assert!(schema["properties"]["hostConfig"].is_object());
}

#[test]
fn adaptive_spec_rejects_incomplete_bounds_or_control_fields() {
    // Arrange
    let incomplete = [
        AdaptiveSpec {
            min: 2,
            max: 1,
            signal: "queueDepth",
            cooldown_ms: 100,
            kill_switch: "adaptive.enabled",
        },
        AdaptiveSpec {
            min: 1,
            max: 2,
            signal: "",
            cooldown_ms: 100,
            kill_switch: "adaptive.enabled",
        },
        AdaptiveSpec {
            min: 1,
            max: 2,
            signal: "queueDepth",
            cooldown_ms: 0,
            kill_switch: "adaptive.enabled",
        },
        AdaptiveSpec {
            min: 1,
            max: 2,
            signal: "queueDepth",
            cooldown_ms: 100,
            kill_switch: "",
        },
    ];

    // Act
    let valid = incomplete.map(AdaptiveSpec::is_complete);

    // Assert
    assert_eq!(valid, [false; 4]);
}

#[test]
fn every_current_key_is_exposable() {
    // Arrange
    let keys = RuntimeConfigRegistry::keys();

    // Act
    let hidden = keys.iter().filter(|key| !key.exposable).count();

    // Assert
    assert!(!keys.is_empty());
    assert_eq!(hidden, 0);
}

#[test]
fn observability_keys_have_defaults_ranges_and_startup_only_mutability() {
    // Arrange
    let keys = RuntimeConfigRegistry::keys();
    let workflow_labels = keys
        .iter()
        .find(|key| key.path == "observability.maxWorkflowLabels")
        .expect("workflow label key");
    let sink_timeout = keys
        .iter()
        .find(|key| key.path == "observability.sinkTimeoutMs")
        .expect("sink timeout key");
    let minimum_log_level = keys
        .iter()
        .find(|key| key.path == "observability.minimumLogLevel")
        .expect("minimum log level key");
    let summary_events = keys
        .iter()
        .find(|key| key.path == "observability.summaryEventsEnabled")
        .expect("summary events key");

    // Act
    let defaults = EngineRuntimeConfig::default();

    // Assert
    assert_eq!(workflow_labels.mutability, Mutability::StartupOnly);
    assert_eq!(
        workflow_labels.kind,
        KeyKind::Integer(ConfigRange::new(1, MAX_WORKFLOW_LABELS as u64))
    );
    assert_eq!(
        workflow_labels.default_source,
        DefaultSource::Integer(DEFAULT_MAX_WORKFLOW_LABELS as u64)
    );
    assert_eq!(sink_timeout.mutability, Mutability::StartupOnly);
    assert_eq!(
        sink_timeout.kind,
        KeyKind::Integer(ConfigRange::new(MIN_SINK_TIMEOUT_MS, MAX_SINK_TIMEOUT_MS))
    );
    assert_eq!(
        sink_timeout.default_source,
        DefaultSource::Integer(DEFAULT_SINK_TIMEOUT_MS)
    );
    assert_eq!(
        defaults.observability.max_workflow_labels,
        DEFAULT_MAX_WORKFLOW_LABELS
    );
    assert_eq!(
        defaults.observability.sink_timeout_ms,
        DEFAULT_SINK_TIMEOUT_MS
    );
    assert_eq!(minimum_log_level.mutability, Mutability::StartupOnly);
    assert_eq!(minimum_log_level.kind, KeyKind::OptionalText { min_len: 1 });
    assert_eq!(minimum_log_level.default_source, DefaultSource::TypeDefault);
    assert_eq!(summary_events.mutability, Mutability::StartupOnly);
    assert_eq!(summary_events.default_source, DefaultSource::Boolean(false));
    assert_eq!(defaults.observability.minimum_log_level, None);
    assert!(!defaults.observability.summary_events_enabled);
}

/// Row of the key table in the configuration feature documentation.
struct DocumentationRow;

impl DocumentationRow {
    fn render(key: &RuntimeConfigKey) -> String {
        let kind = match key.kind {
            KeyKind::Integer(range) => format!("integer [{}, {}]", range.min(), range.max()),
            KeyKind::Boolean => "boolean".to_owned(),
            KeyKind::Text { min_len } => format!("text, min length {min_len}"),
            KeyKind::OptionalText { min_len } => {
                format!("optional text, min length {min_len}")
            }
            KeyKind::Collection => "collection".to_owned(),
            KeyKind::Section => "section".to_owned(),
        };
        let default = match key.default_source {
            DefaultSource::Integer(value) => value.to_string(),
            DefaultSource::Boolean(value) => value.to_string(),
            DefaultSource::Text(value) => format!("`{value}`"),
            DefaultSource::TypeDefault => "type default".to_owned(),
        };
        let formula = key.formula.unwrap_or("—");
        let invariants = if key.invariants.is_empty() {
            "—".to_owned()
        } else {
            key.invariants.join("; ")
        };
        let adaptive = key
            .adaptive
            .map(|spec| {
                format!(
                    "{}–{}; {}; {} ms; {}",
                    spec.min, spec.max, spec.signal, spec.cooldown_ms, spec.kill_switch
                )
            })
            .unwrap_or_else(|| "—".to_owned());
        format!(
            "| `{}` | {} | {} | {} | {kind} | {default} | {} / {} / {} | {formula} | {invariants} | {adaptive} |",
            key.path,
            key.mutability.schema_annotation(),
            key.process_scoped,
            key.change_class().as_str(),
            key.class.as_str(),
            key.perf_type.as_str(),
            key.level.as_str()
        )
    }
}

/// Leaf properties of the `values` object of the runtime configuration schema, by path.
struct SchemaIndex {
    leaves: BTreeMap<String, Value>,
}

impl SchemaIndex {
    fn load() -> Self {
        let schema: Value = serde_json::from_str(SCHEMA).expect("schema parses");
        let mut leaves = BTreeMap::new();
        Self::collect(&schema["properties"]["values"], "", &mut leaves);
        Self { leaves }
    }

    fn collect(node: &Value, prefix: &str, leaves: &mut BTreeMap<String, Value>) {
        let properties = node["properties"]
            .as_object()
            .expect("container properties");
        for (name, property) in properties {
            let path = ConfigJson::join(prefix, name);
            let annotated = property.get("x-flektor-mutability").is_some();
            if annotated {
                leaves.insert(path.clone(), property.clone());
            }
            // An annotated section can own its internal fields without registering them.
            let has_declared_children = property
                .get("properties")
                .and_then(Value::as_object)
                .is_some_and(|children| {
                    children
                        .values()
                        .any(|child| child.get("x-flektor-mutability").is_some())
                });
            if !annotated || has_declared_children {
                Self::collect(property, &path, leaves);
            }
        }
    }

    fn is_container(&self, path: &str) -> bool {
        let prefix = format!("{path}.");
        self.leaves.keys().any(|leaf| leaf.starts_with(&prefix))
    }

    /// Returns serialized leaf paths and the serialized paths the schema does not declare.
    fn classify(&self, values: &Map<String, Value>) -> (BTreeSet<String>, Vec<String>) {
        let mut known = BTreeSet::new();
        let mut unknown = Vec::new();
        self.walk(values, "", &mut known, &mut unknown);
        (known, unknown)
    }

    fn walk(
        &self,
        values: &Map<String, Value>,
        prefix: &str,
        known: &mut BTreeSet<String>,
        unknown: &mut Vec<String>,
    ) {
        for (name, value) in values {
            let path = ConfigJson::join(prefix, name);
            let nested = value.as_object().filter(|_| self.is_container(&path));
            if self.leaves.contains_key(&path) {
                if let Some(nested) = nested {
                    self.walk_declared(nested, &path, known);
                }
                known.insert(path);
            } else if let Some(nested) = nested {
                self.walk(nested, &path, known, unknown);
            } else {
                unknown.push(path);
            }
        }
    }

    /// Records the declared leaves of a section key; its other fields belong to the owning
    /// type and are not separate registry keys.
    fn walk_declared(
        &self,
        values: &Map<String, Value>,
        prefix: &str,
        known: &mut BTreeSet<String>,
    ) {
        for name in values.keys() {
            let path = ConfigJson::join(prefix, name);
            if self.leaves.contains_key(&path) {
                known.insert(path);
            }
        }
    }
}

/// Serialized runtime configuration values addressed by registry path.
struct ConfigJson {
    values: Map<String, Value>,
}

impl ConfigJson {
    fn of(config: &EngineRuntimeConfig) -> Self {
        match serde_json::to_value(config).expect("config serializes") {
            Value::Object(values) => Self { values },
            other => panic!("config serialized as {other}"),
        }
    }

    fn join(prefix: &str, name: &str) -> String {
        if prefix.is_empty() {
            name.to_owned()
        } else {
            format!("{prefix}.{name}")
        }
    }

    fn read(&self, path: &str) -> Option<&Value> {
        let mut segments = path.split('.');
        let root = self.values.get(segments.next()?)?;
        segments.try_fold(root, |current, segment| current.get(segment))
    }

    fn with(&self, path: &str, value: Value) -> EngineRuntimeConfig {
        let mut values = self.values.clone();
        let (parent, leaf) = path.rsplit_once('.').unwrap_or(("", path));
        let target = if parent.is_empty() {
            &mut values
        } else {
            parent
                .split('.')
                .try_fold(&mut values, |current, segment| {
                    current.get_mut(segment).and_then(Value::as_object_mut)
                })
                .expect("parent object")
        };
        target.insert(leaf.to_owned(), value);
        serde_json::from_value(Value::Object(values)).expect("config parses")
    }
}

struct Fixture;

impl Fixture {
    /// Returns a configuration that serializes every registered key.
    fn complete() -> EngineRuntimeConfig {
        let mut config = EngineRuntimeConfig::default();
        config.worker.labels = BTreeMap::from([("zone".into(), "a".into())]);
        config.worker.capabilities = BTreeSet::from([Capability::new("gpu").unwrap()]);
        config.worker.scopes = BTreeSet::from([Scope::new("tenant-a").unwrap()]);
        config.dependencies.insert(
            "FLEKTOR.SQL:QUERY".into(),
            DependencyConcurrencyConfig {
                max_in_flight: Some(4),
                acquire_timeout_ms: Some(200),
            },
        );
        config.placement.max_worker_slots = Some(config.worker.concurrency as u32);
        config.executions.max_in_flight = Some(16);
        config.worker.max_in_flight_activations = Some(config.worker.concurrency);
        config.limits.retained_payload_bytes = Some(1024 * 1024);
        config.observability.minimum_log_level = Some(LogLevel::Warn);
        config
    }

    /// Returns the default configuration with CAS delays that admit both delay extremes.
    fn extremes_baseline() -> ConfigJson {
        let mut config = EngineRuntimeConfig::default();
        config.cas_retry_policy.base_delay_ms = 1;
        config.cas_retry_policy.max_delay_ms = 60_000;
        config.sessions.terminal_monitor.retry_initial_ms = 1;
        config.sessions.terminal_monitor.retry_max_ms = 60_000;
        config.queue.capacity = MAX_QUEUE_CAPACITY;
        ConfigJson::of(&config)
    }

    fn registry_paths() -> BTreeSet<String> {
        RuntimeConfigRegistry::keys()
            .iter()
            .map(|key| key.path.to_owned())
            .collect()
    }
}

#[test]
fn runtime_config_schema_matches_the_engine_config() {
    // Arrange
    let schema = SchemaIndex::load();
    let registry = Fixture::registry_paths();

    // Act
    let (default_known, default_unknown) =
        schema.classify(&ConfigJson::of(&EngineRuntimeConfig::default()).values);
    let (complete_known, complete_unknown) =
        schema.classify(&ConfigJson::of(&Fixture::complete()).values);
    let schema_paths = schema.leaves.keys().cloned().collect::<BTreeSet<_>>();

    // Assert
    assert!(
        default_unknown.is_empty(),
        "undeclared: {default_unknown:?}"
    );
    assert!(
        complete_unknown.is_empty(),
        "undeclared: {complete_unknown:?}"
    );
    assert!(default_known.is_subset(&registry));
    assert_eq!(complete_known, registry);
    assert_eq!(schema_paths, registry);
}

#[test]
fn registry_ranges_match_the_schema_minimum_and_maximum() {
    // Arrange
    let schema = SchemaIndex::load();

    // Act
    let mismatches = RuntimeConfigRegistry::keys()
        .iter()
        .filter(|key| {
            let property = &schema.leaves[key.path];
            match key.kind {
                KeyKind::Integer(range) => {
                    property["type"] != "integer"
                        || property["minimum"] != json!(range.min())
                        || property["maximum"] != json!(range.max())
                }
                KeyKind::Boolean => property["type"] != "boolean",
                KeyKind::Text { min_len } => {
                    property["type"] != "string" || property["minLength"] != json!(min_len)
                }
                KeyKind::OptionalText { min_len } => {
                    property["type"] != json!(["string", "null"])
                        || property["minLength"] != json!(min_len)
                }
                KeyKind::Collection => property["type"] != "array" && property["type"] != "object",
                KeyKind::Section => {
                    property["type"] != "object" && property["type"] != json!(["object", "null"])
                }
            }
        })
        .map(|key| key.path)
        .collect::<Vec<_>>();

    // Assert
    assert!(
        mismatches.is_empty(),
        "schema kind or range differs: {mismatches:?}"
    );
}

#[test]
fn registry_mutability_matches_the_schema_annotation() {
    // Arrange
    let schema = SchemaIndex::load();

    // Act
    let mismatches = RuntimeConfigRegistry::keys()
        .iter()
        .filter(|key| {
            schema.leaves[key.path]["x-flektor-mutability"] != key.mutability.schema_annotation()
        })
        .map(|key| key.path)
        .collect::<Vec<_>>();

    // Assert
    assert!(mismatches.is_empty(), "mutability differs: {mismatches:?}");
}

#[test]
fn feature_documentation_lists_every_registry_key() {
    // Arrange
    let rows = FEATURE_DOCUMENTATION
        .lines()
        .filter(|line| line.starts_with("| `"))
        .collect::<BTreeSet<_>>();

    // Act
    let missing = RuntimeConfigRegistry::keys()
        .iter()
        .map(DocumentationRow::render)
        .filter(|row| !rows.contains(row.as_str()))
        .collect::<Vec<_>>();

    // Assert
    assert!(
        missing.is_empty(),
        "documentation rows differ: {missing:#?}"
    );
}

#[test]
fn runtime_config_change_classes_match_the_live_reload_contract() {
    // Arrange
    let expected = [
        ("queue.capacity", ChangeClass::AfterDrain),
        ("worker.concurrency", ChangeClass::Immediate),
        ("dependencies", ChangeClass::Immediate),
        ("telemetry.spans.enabled", ChangeClass::Immediate),
        ("workflowCompilerCapacity", ChangeClass::Immediate),
        ("casRetryPolicy.maxAttempts", ChangeClass::Immediate),
        ("worker.claimLeaseMs", ChangeClass::AfterDrain),
        ("retention.result", ChangeClass::Rolling),
        ("limits", ChangeClass::Rolling),
        ("placement.enforcement", ChangeClass::Rolling),
        ("placement.staleAfterMs", ChangeClass::Rolling),
        ("placement.maxWorkerSlots", ChangeClass::Rolling),
        ("blobOffload", ChangeClass::Rolling),
        ("worker.ownerId", ChangeClass::Restart),
        ("worker.scopes", ChangeClass::Restart),
    ];

    // Act
    let mismatches = expected
        .into_iter()
        .filter(|(path, class)| {
            RuntimeConfigRegistry::get(path).map(RuntimeConfigKey::change_class) != Some(*class)
        })
        .map(|(path, _)| path)
        .collect::<Vec<_>>();

    // Assert
    assert!(
        mismatches.is_empty(),
        "change classes differ: {mismatches:?}"
    );
}

#[test]
fn range_check_rejects_below_min_and_above_max_with_the_field_name() {
    // Arrange
    let range = ConfigRange::new(1_u64, 10);

    // Act
    let outcomes = [0, 1, 10, 11].map(|value| range.check("sample.key", value));

    // Assert
    let rejected = RuntimeConfigError::OutOfRange {
        field: "sample.key",
        bounds: "[1, 10]".into(),
    };
    assert_eq!(
        outcomes,
        [Err(rejected.clone()), Ok(()), Ok(()), Err(rejected)]
    );
}

#[test]
fn reloadable_paths_match_the_verified_application_tests() {
    // Arrange
    let expected = BTreeSet::from([
        "worker.concurrency",
        "worker.maxInFlightActivations",
        "dependencies",
        "workflowCompilerCapacity",
        "validatedDocumentCapacity",
        "redactionPlanCapacity",
        "casRetryPolicy.maxAttempts",
        "casRetryPolicy.baseDelayMs",
        "casRetryPolicy.maxDelayMs",
        "telemetry.spans.enabled",
        "telemetry.spans.sampleRateBasisPoints",
        "observability.metrics.workflow.enabled",
        "observability.metrics.workflow.maxMetricsPerWorkflow",
        "observability.metrics.workflow.maxDimensionsPerMetric",
        "observability.metrics.workflow.maxValuesPerDimension",
        "observability.metrics.workflow.maxNodeLabelsPerWorkflow",
        "observability.metrics.workflow.maxBucketBoundaries",
        "observability.metrics.workflow.maxSeriesPerWorkflow",
        "observability.metrics.workflow.openValues",
        "observability.metrics.workflow.onExceed",
        "connectors.flektor-docker.maxTimeoutMs",
        "connectors.flektor-docker.maxOutputBytes",
        "connectors.flektor-shell.maxTimeoutMs",
        "connectors.flektor-shell.maxOutputBytes",
        "connectors.flektor-kubernetes.maxTimeoutMs",
        "connectors.flektor-kubernetes.maxLogBytes",
        "connectors.flektor-ssh.maxTimeoutMs",
        "connectors.flektor-s3.maxTimeoutMs",
        "connectors.flektor-s3.maxBytes",
        "connectors.flektor-http.maxTimeoutMs",
        "connectors.flektor-http.maxBytes",
        "connectors.flektor-sql.maxTimeoutMs",
        "connectors.flektor-sql.maxRows",
        "connectors.flektor-sql.maxBytes",
        "connectors.flektor-sql.maxConnections",
        "connectors.flektor-cache.maxTimeoutMs",
        "connectors.flektor-cache.maxRows",
        "connectors.flektor-cache.maxBytes",
        "connectors.flektor-cache.maxConnections",
        "connectors.flektor-dataframe.maxTimeoutMs",
        "connectors.flektor-dataframe.maxRows",
        "connectors.flektor-dataframe.maxBytes",
        "connectors.flektor-dataframe.maxConnections",
        "connectors.flektor-data-plane.maxTimeoutMs",
        "connectors.flektor-data-plane.maxRows",
        "connectors.flektor-data-plane.maxBytes",
        "connectors.flektor-data-plane.maxConnections",
    ]);

    // Act
    let reloadable = RuntimeConfigRegistry::keys()
        .iter()
        .filter(|key| key.mutability == Mutability::Dynamic)
        .map(|key| key.path)
        .collect::<BTreeSet<_>>();
    let startup_only = RuntimeConfigRegistry::startup_only().collect::<Vec<_>>();

    // Assert
    assert_eq!(reloadable, expected);
    assert_eq!(
        reloadable.len() + startup_only.len(),
        RuntimeConfigRegistry::keys().len()
    );
    assert!(startup_only.iter().all(|path| {
        RuntimeConfigRegistry::get(path)
            .is_some_and(|key| key.mutability == Mutability::StartupOnly)
    }));
}

#[test]
fn new_reloadable_key_without_an_apply_test_fails_the_gate() {
    // Arrange
    let runtime_tests = include_str!("worker/loop/tests.rs");
    let runtime_config_tests = include_str!("runtime_config_tests.rs");
    let host_tests = include_str!("../../../hosting/src/host/product/tests/reload_concurrency.rs");
    let connector_tests = include_str!("../../../sdk/rust/src/host/connector_limits.rs");

    // Act
    let missing = RuntimeConfigRegistry::keys()
        .iter()
        .filter(|key| key.mutability == Mutability::Dynamic)
        .filter(|key| {
            let (source, test) = match key.path {
                "worker.concurrency" => (
                    host_tests,
                    "reloading_worker_concurrency_changes_parallel_node_execution",
                ),
                "worker.maxInFlightActivations" => (
                    runtime_tests,
                    "runtime_config_reload_changes_max_in_flight_activations",
                ),
                "dependencies" => (
                    runtime_config_tests,
                    "dependency_reload_rejects_limits_above_registered_provider_capacity",
                ),
                "observability.metrics.workflow.enabled"
                | "observability.metrics.workflow.maxMetricsPerWorkflow"
                | "observability.metrics.workflow.maxDimensionsPerMetric"
                | "observability.metrics.workflow.maxValuesPerDimension"
                | "observability.metrics.workflow.maxNodeLabelsPerWorkflow"
                | "observability.metrics.workflow.maxBucketBoundaries"
                | "observability.metrics.workflow.maxSeriesPerWorkflow"
                | "observability.metrics.workflow.openValues"
                | "observability.metrics.workflow.onExceed" => (
                    runtime_tests,
                    "runtime_config_reload_changes_workflow_metric_budgets",
                ),
                "telemetry.spans.enabled" | "telemetry.spans.sampleRateBasisPoints" => (
                    runtime_tests,
                    "runtime_config_reload_rotates_sampling_cache_generation",
                ),
                "workflowCompilerCapacity"
                | "validatedDocumentCapacity"
                | "redactionPlanCapacity"
                | "casRetryPolicy.maxAttempts"
                | "casRetryPolicy.baseDelayMs"
                | "casRetryPolicy.maxDelayMs" => (
                    runtime_tests,
                    "runtime_config_reload_changes_process_scoped_settings_for_every_host",
                ),
                "connectors.flektor-docker.maxTimeoutMs"
                | "connectors.flektor-docker.maxOutputBytes"
                | "connectors.flektor-shell.maxTimeoutMs"
                | "connectors.flektor-shell.maxOutputBytes"
                | "connectors.flektor-kubernetes.maxTimeoutMs"
                | "connectors.flektor-kubernetes.maxLogBytes"
                | "connectors.flektor-ssh.maxTimeoutMs"
                | "connectors.flektor-s3.maxTimeoutMs"
                | "connectors.flektor-s3.maxBytes"
                | "connectors.flektor-http.maxTimeoutMs"
                | "connectors.flektor-http.maxBytes" => (
                    connector_tests,
                    "a_reloaded_ceiling_applies_to_the_next_admission",
                ),
                path if path.starts_with("connectors.flektor-sql.")
                    || path.starts_with("connectors.flektor-cache.")
                    || path.starts_with("connectors.flektor-dataframe.")
                    || path.starts_with("connectors.flektor-data-plane.") =>
                {
                    (
                        connector_tests,
                        "a_reloaded_ceiling_applies_to_the_next_admission",
                    )
                }
                _ => return true,
            };
            !source.contains(test)
        })
        .map(|key| key.path)
        .collect::<Vec<_>>();

    // Assert
    assert!(
        missing.is_empty(),
        "reloadable keys lack apply tests: {missing:?}"
    );
}

#[test]
fn each_key_default_matches_its_default_source() {
    // Arrange
    let defaults = ConfigJson::of(&EngineRuntimeConfig::default());

    // Act
    let mismatches = RuntimeConfigRegistry::keys()
        .iter()
        .filter(|key| {
            let expected = match key.default_source {
                DefaultSource::Integer(value) => Some(json!(value)),
                DefaultSource::Boolean(value) => Some(json!(value)),
                DefaultSource::Text(value) => Some(json!(value)),
                DefaultSource::TypeDefault => None,
            };
            expected.is_some_and(|expected| defaults.read(key.path) != Some(&expected))
        })
        .map(|key| key.path)
        .collect::<Vec<_>>();

    // Assert
    assert!(mismatches.is_empty(), "default differs: {mismatches:?}");
}

#[test]
fn each_integer_key_is_readable_from_the_config() {
    // Arrange
    let config = EngineRuntimeConfig::default();
    let serialized = ConfigJson::of(&config);

    // Act
    let unreadable = RuntimeConfigRegistry::keys()
        .iter()
        .filter(|key| matches!(key.kind, KeyKind::Integer(_)))
        .filter(|key| {
            config.integer_at(key.path).map(|value| json!(value))
                != serialized.read(key.path).cloned()
        })
        .map(|key| key.path)
        .collect::<Vec<_>>();

    // Assert
    assert!(unreadable.is_empty(), "integer_at differs: {unreadable:?}");
    assert_eq!(config.integer_at("worker.ownerId"), None);
}

#[test]
fn each_integer_key_accepts_its_bounds_and_rejects_the_neighbours() {
    // Arrange
    let baseline = Fixture::extremes_baseline();
    let integers = RuntimeConfigRegistry::keys()
        .iter()
        .filter_map(|key| match key.kind {
            KeyKind::Integer(range) => Some((key.path, range)),
            _ => None,
        })
        .collect::<Vec<_>>();

    // Act
    let outcomes = integers
        .iter()
        .map(|(path, range)| {
            let accepted = [range.min(), range.max()]
                .map(|value| baseline.with(path, json!(value)).validate().is_ok());
            let neighbours = range
                .min()
                .checked_sub(1)
                .into_iter()
                .chain([range.max() + 1])
                .map(|value| baseline.with(path, json!(value)).validate())
                .collect::<Vec<_>>();
            (*path, accepted, neighbours)
        })
        .collect::<Vec<_>>();

    // Assert
    for (path, accepted, neighbours) in outcomes {
        assert_eq!(accepted, [true, true], "{path} must accept min and max");
        assert!(!neighbours.is_empty());
        for rejected in neighbours {
            assert!(
                matches!(rejected, Err(RuntimeConfigError::OutOfRange { field, .. }) if field == path),
                "{path}: {rejected:?}"
            );
        }
    }
}
