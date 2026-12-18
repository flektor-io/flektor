use std::io::{self, Write};

use flektor_runtime::internal::{
    AdaptiveSpec, DefaultSource, KeyKind, RuntimeConfigKey, RuntimeConfigRegistry,
};
use serde_json::{Value, json};

struct RegistryExport;

impl RegistryExport {
    fn render() -> Value {
        let keys = RuntimeConfigRegistry::keys()
            .iter()
            .map(RuntimeConfigKeyExport::from_key)
            .collect::<Vec<_>>();
        json!({"schemaVersion": 1, "keys": keys})
    }
}

struct RuntimeConfigKeyExport;

impl RuntimeConfigKeyExport {
    fn from_key(key: &RuntimeConfigKey) -> Value {
        let mut value = json!({
            "path": key.path,
            "hostOptionsPath": key.host_options_path,
            "mutability": key.mutability.schema_annotation(),
            "processScoped": key.process_scoped,
            "class": key.class.as_str(),
            "perfType": key.perf_type.as_str(),
            "level": key.level.as_str(),
            "formula": key.formula,
            "invariants": key.invariants,
            "adaptive": key.adaptive.map(AdaptiveSpecExport::from_spec),
        });
        match key.kind {
            KeyKind::Integer(range) => {
                value["kind"] = json!({
                    "type": "integer",
                    "minimum": range.min(),
                    "maximum": range.max()
                });
            }
            KeyKind::Boolean => value["kind"] = json!({"type": "boolean"}),
            KeyKind::Text { min_len } => {
                value["kind"] = json!({"type": "string", "minLength": min_len});
            }
            KeyKind::OptionalText { min_len } => {
                value["kind"] = json!({"type": "string", "minLength": min_len});
            }
            KeyKind::Collection => value["kind"] = json!({"type": "collection"}),
            KeyKind::Section => value["kind"] = json!({"type": "object"}),
        }
        match key.default_source {
            DefaultSource::Integer(default) => value["default"] = json!(default),
            DefaultSource::Boolean(default) => value["default"] = json!(default),
            DefaultSource::Text(default) => value["default"] = json!(default),
            DefaultSource::TypeDefault => value["default"] = Value::Null,
        }
        value
    }
}

struct AdaptiveSpecExport;

impl AdaptiveSpecExport {
    fn from_spec(spec: AdaptiveSpec) -> Value {
        json!({
            "min": spec.min,
            "max": spec.max,
            "signal": spec.signal,
            "cooldownMs": spec.cooldown_ms,
            "killSwitch": spec.kill_switch,
        })
    }
}

fn main() -> io::Result<()> {
    let output = serde_json::to_vec_pretty(&RegistryExport::render()).map_err(io::Error::other)?;
    let mut stdout = io::stdout().lock();
    stdout.write_all(&output)?;
    stdout.write_all(b"\n")
}
