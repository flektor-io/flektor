use std::collections::HashMap;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::contracts::ports::OperatorConfig;
use crate::domain::error::CoreError;
use crate::domain::utils::DecodeIssue;
use crate::domain::utils::JsonMap;
use crate::domain::utils::JsonOps;
use crate::domain::workflow::MAX_TIMER_MS;
use crate::domain_expressions::WaitEventMatcher;
use crate::expressions::{EVENT_EXPR, ExprPlan};

pub type MappingConfig = JsonMap;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct AssertConfig {
    pub condition: JsonMap,
    #[serde(default)]
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<JsonMap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
}

impl OperatorConfig for AssertConfig {}

impl AssertConfig {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.condition.is_empty() {
            return Err(CoreError::Message {
                message: "ASSERT condition is required".into(),
            });
        }
        if self
            .code
            .as_deref()
            .is_some_and(|code| !is_assert_code(code))
        {
            return Err(CoreError::Message {
                message: "ASSERT code must use the FLEKTOR.ASSERT.* namespace".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PatchConfig {
    pub target: Value,
    pub patch: Value,
    #[serde(default = "default_patch_mode")]
    pub mode: String,
}

impl OperatorConfig for PatchConfig {}

impl PatchConfig {
    pub fn validate(&self) -> Result<(), CoreError> {
        if !matches!(self.mode.as_str(), "json_patch" | "merge_patch") {
            return Err(CoreError::Message {
                message: "PATCH mode must be json_patch or merge_patch".into(),
            });
        }
        if self.mode == "json_patch" && !self.patch.is_array() {
            return Err(CoreError::Message {
                message: "PATCH json_patch value must be an array".into(),
            });
        }
        if self.mode == "merge_patch" && !self.target.is_object() {
            return Err(CoreError::Message {
                message: "PATCH merge_patch target must be an object".into(),
            });
        }
        Ok(())
    }
}

fn default_patch_mode() -> String {
    "json_patch".into()
}

fn is_assert_code(code: &str) -> bool {
    let prefix = "FLEKTOR.ASSERT.";
    code.strip_prefix(prefix).is_some_and(|suffix| {
        !suffix.is_empty()
            && suffix
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
    })
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SetConfig {
    #[serde(default)]
    pub set: JsonMap,
    #[serde(default)]
    pub unset: Vec<String>,
}

impl OperatorConfig for SetConfig {}

impl SetConfig {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.unset.iter().any(|name| name.trim().is_empty()) {
            return Err(CoreError::Message {
                message: "SET unset names must not be empty".into(),
            });
        }
        if self.set.keys().any(|name| name.trim().is_empty()) {
            return Err(CoreError::Message {
                message: "SET set names must not be empty".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct WorkflowCallConfig {
    #[serde(rename = "workflowId")]
    pub workflow_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<Value>,
    #[serde(
        rename = "versionTag",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub version_tag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<JsonMap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<JsonMap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<WorkflowCallBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<WorkflowCallBinding>,
    #[serde(
        rename = "bindVariables",
        default,
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub bind_variables: bool,
    #[serde(default, rename = "async", skip_serializing_if = "std::ops::Not::not")]
    pub async_: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub detached: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowCallBinding {
    pub map: JsonMap,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DelayConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource: Option<String>,
    #[serde(
        default,
        rename = "durationMs",
        skip_serializing_if = "DelayConfig::is_zero_i64"
    )]
    pub duration_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct WaitEventConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource: Option<String>,
    #[serde(rename = "eventName")]
    pub event_name: String,
    #[serde(rename = "correlationKey")]
    pub correlation_key: String,
    #[serde(rename = "timeoutMs")]
    pub timeout_ms: i64,
    #[serde(default, rename = "match", skip_serializing_if = "Option::is_none")]
    pub match_expression: Option<JsonMap>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct EndConfig {
    pub kind: String,
    #[serde(
        default,
        rename = "statusCode",
        skip_serializing_if = "EndConfig::is_zero_i32"
    )]
    pub status_code: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: Option<HashMap<String, String>>,
    #[serde(default, rename = "eventType", skip_serializing_if = "Option::is_none")]
    pub event_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<JsonMap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
}

impl OperatorConfig for WorkflowCallConfig {}
impl OperatorConfig for DelayConfig {}
impl OperatorConfig for WaitEventConfig {}
impl OperatorConfig for EndConfig {}

impl WorkflowCallConfig {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.workflow_id.trim().is_empty() {
            return Err(CoreError::Message {
                message: "WORKFLOW_CALL workflowId is required".into(),
            });
        }
        if self.version.as_ref().is_some_and(|value| match value {
            Value::String(value) => value.trim().is_empty(),
            Value::Object(value) => value.len() != 1,
            _ => true,
        }) || self
            .version_tag
            .as_deref()
            .is_some_and(|value| value.trim().is_empty())
        {
            return Err(CoreError::Message {
                message: "WORKFLOW_CALL version and versionTag must not be empty".into(),
            });
        }
        if self.version.is_some() && self.version_tag.is_some() {
            return Err(CoreError::Message {
                message: "WORKFLOW_CALL accepts version or versionTag, not both".into(),
            });
        }
        if self.detached && !self.async_ {
            return Err(CoreError::Message {
                message: "WORKFLOW_CALL detached requires async".into(),
            });
        }
        if self.bind_variables {
            let Some(input) = &self.input else {
                return Err(CoreError::Message {
                    message: "WORKFLOW_CALL bindVariables requires input.map".into(),
                });
            };
            if input.map.is_empty() {
                return Err(CoreError::Message {
                    message:
                        "WORKFLOW_CALL input.map must not be empty when bindVariables is enabled"
                            .into(),
                });
            }
        }
        Ok(())
    }
}

impl DelayConfig {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "Serde skip_serializing_if callbacks require a reference"
    )]
    fn is_zero_i64(value: &i64) -> bool {
        *value == 0
    }

    pub fn from_input(input: &JsonMap) -> Result<Self, CoreError> {
        serde_json::from_value(Value::Object(input.clone())).map_err(|error| {
            CoreError::InvalidCommand {
                reason: ["invalid DELAY input: ", &DecodeIssue(&error).safe_message()].concat(),
            }
        })
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        let until = self.until.as_deref().unwrap_or("").trim();
        if self.duration_ms < 0 {
            return Err(CoreError::Message {
                message: "DELAY durationMs must be non-negative".into(),
            });
        }
        if self.duration_ms < 1 && until.is_empty() {
            return Err(CoreError::Message {
                message: "DELAY requires durationMs or until".into(),
            });
        }
        if self.duration_ms as u64 > MAX_TIMER_MS {
            return Err(CoreError::Message {
                message: "DELAY durationMs is out of range".into(),
            });
        }
        if self.duration_ms > 0 && !until.is_empty() {
            return Err(CoreError::Message {
                message: "DELAY accepts durationMs or until, not both".into(),
            });
        }
        if !until.is_empty() {
            DateTime::parse_from_rfc3339(until).map_err(|_error| CoreError::Message {
                message: "DELAY until must be RFC3339".into(),
            })?;
        }
        Ok(())
    }

    pub fn wait(&self, now: impl Fn() -> DateTime<Utc>) -> Result<Duration, CoreError> {
        self.wait_with_limit(now, MAX_TIMER_MS)
    }

    pub fn wait_with_limit(
        &self,
        now: impl Fn() -> DateTime<Utc>,
        max_timer_ms: u64,
    ) -> Result<Duration, CoreError> {
        self.validate()?;
        if self.duration_ms > 0 {
            let duration_ms = self.duration_ms as u64;
            if duration_ms > max_timer_ms {
                return Err(CoreError::Message {
                    message: "DELAY durationMs exceeds the Host maxTimerMs limit".into(),
                });
            }
            return Ok(Duration::from_millis(duration_ms));
        }

        let until = self.until.as_deref().unwrap_or_default().trim();
        let target = DateTime::parse_from_rfc3339(until)
            .map_err(|_error| CoreError::Message {
                message: "DELAY until must be RFC3339".into(),
            })?
            .with_timezone(&Utc);
        let wait = target.signed_duration_since(now());
        if wait < chrono::Duration::zero() {
            return Ok(Duration::ZERO);
        }
        let max_wait =
            chrono::Duration::milliseconds(i64::try_from(max_timer_ms).unwrap_or(i64::MAX));
        if wait > max_wait {
            return Err(CoreError::Message {
                message: "DELAY until exceeds the Host maxTimerMs limit".into(),
            });
        }
        wait.to_std().map_err(|_error| CoreError::Message {
            message: "DELAY until produced an invalid duration".into(),
        })
    }
}

impl WaitEventConfig {
    fn first_string(values: &JsonMap, keys: &[&str]) -> String {
        keys.iter()
            .filter_map(|key| values.get(*key))
            .map(JsonOps::json_string)
            .map(|value| value.trim().to_string())
            .find(|value| !value.is_empty())
            .unwrap_or_default()
    }

    pub fn from_input(input: &JsonMap) -> Result<Self, CoreError> {
        serde_json::from_value(Value::Object(input.clone())).map_err(|error| {
            CoreError::InvalidCommand {
                reason: [
                    "invalid WAIT_EVENT input: ",
                    &DecodeIssue(&error).safe_message(),
                ]
                .concat(),
            }
        })
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        if self.event_name.trim().is_empty()
            || self.correlation_key.trim().is_empty()
            || self.timeout_ms < 1
            || self.timeout_ms as u64 > MAX_TIMER_MS
        {
            return Err(CoreError::Message {
                message: "WAIT_EVENT requires valid eventName, correlationKey and timeoutMs".into(),
            });
        }
        if let Some(match_expression) = &self.match_expression {
            ExprPlan::compile_with(
                &Value::Object(match_expression.clone()),
                &EVENT_EXPR,
                "WAIT_EVENT.match",
            )
            .map_err(|error| CoreError::Message {
                message: error.to_string(),
            })?;
        }
        Ok(())
    }

    pub fn validate_with_limit(&self, max_timer_ms: u64) -> Result<(), CoreError> {
        self.validate()?;
        if self.timeout_ms as u64 > max_timer_ms {
            return Err(CoreError::Message {
                message: "WAIT_EVENT timeoutMs exceeds the Host maxTimerMs limit".into(),
            });
        }
        Ok(())
    }

    pub fn matches(&self, event: &JsonMap) -> bool {
        let event_name = Self::first_string(event, &["eventName", "event_name", "name", "type"]);
        let correlation_key = Self::first_string(
            event,
            &[
                "correlationKey",
                "correlation_key",
                "correlationId",
                "correlation_id",
            ],
        );
        if event_name != self.event_name || correlation_key != self.correlation_key {
            return false;
        }
        WaitEventMatcher::matches(self.match_expression.as_ref(), event).unwrap_or(false)
    }
}

impl EndConfig {
    fn one_of(value: &str, values: &[&str]) -> bool {
        values.contains(&value)
    }

    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "Serde skip_serializing_if callbacks require a reference"
    )]
    fn is_zero_i32(value: &i32) -> bool {
        *value == 0
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        if !Self::one_of(&self.kind, &["http", "event", "data", "none"]) {
            return Err(CoreError::Message {
                message: "END kind is invalid".into(),
            });
        }
        if self.status_code != 0 && (self.status_code < 100 || self.status_code > 599) {
            return Err(CoreError::Message {
                message: "END statusCode is out of range".into(),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::JsonMap;
    use crate::operators::config::{
        DelayConfig, WaitEventConfig, WorkflowCallBinding, WorkflowCallConfig,
    };
    use chrono::{TimeZone, Utc};
    use serde_json::json;
    use std::time::Duration;

    #[test]
    fn delay_config_owns_duration_resolution() {
        // Arrange
        let config = DelayConfig {
            duration_ms: 250,
            ..Default::default()
        };

        // Act
        let duration = config.wait(Utc::now);

        // Assert
        assert_eq!(duration.expect("duration"), Duration::from_millis(250));
    }

    #[test]
    fn wait_event_config_matches_wire_aliases() {
        // Arrange
        let config = WaitEventConfig {
            event_name: "invoice.created".into(),
            correlation_key: "order-7".into(),
            timeout_ms: 1000,
            ..Default::default()
        };
        let event: JsonMap = serde_json::from_value(json!({
            "type": "invoice.created",
            "correlation_id": "order-7"
        }))
        .expect("event");

        // Act
        let matches = config.matches(&event);

        // Assert
        assert!(matches);
    }

    #[test]
    fn wait_event_match_predicate_filters_matching_events() {
        // Arrange
        let config = WaitEventConfig {
            event_name: "invoice.created".into(),
            correlation_key: "order-7".into(),
            timeout_ms: 1000,
            match_expression: Some(JsonMap::from_iter([(
                "$eq".into(),
                json!(["@event.total", 42]),
            )])),
            ..Default::default()
        };
        let matching: JsonMap = serde_json::from_value(json!({
            "type": "invoice.created",
            "correlation_id": "order-7",
            "total": 42
        }))
        .expect("matching event");
        let different: JsonMap = serde_json::from_value(json!({
            "type": "invoice.created",
            "correlation_id": "order-7",
            "total": 41
        }))
        .expect("different event");

        // Act
        let matching_result = config.matches(&matching);
        let different_result = config.matches(&different);

        // Assert
        assert!(matching_result);
        assert!(!different_result);
    }

    #[test]
    fn delay_until_uses_the_supplied_clock() {
        // Arrange
        let now = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let config = DelayConfig {
            until: Some("2026-01-01T00:00:01Z".into()),
            ..Default::default()
        };

        // Act
        let duration = config.wait(|| now);

        // Assert
        assert_eq!(duration.expect("duration"), Duration::from_secs(1));
    }

    #[test]
    fn delay_rejects_conflicting_or_unbounded_deadlines() {
        let now = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let both = DelayConfig {
            duration_ms: 1,
            until: Some("2026-01-01T00:00:01Z".into()),
            ..Default::default()
        };
        let beyond_limit = DelayConfig {
            until: Some("2027-01-01T00:00:00.001Z".into()),
            ..Default::default()
        };
        let negative_with_until = DelayConfig {
            duration_ms: -1,
            until: Some("2026-01-01T00:00:01Z".into()),
            ..Default::default()
        };

        assert!(both.validate().is_err());
        assert!(negative_with_until.validate().is_err());
        assert!(beyond_limit.wait(|| now).is_err());
    }

    #[test]
    fn delay_accepts_a_deadline_at_the_one_day_limit() {
        let now = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let config = DelayConfig {
            until: Some("2026-01-02T00:00:00Z".into()),
            ..Default::default()
        };

        assert_eq!(
            config.wait(|| now).expect("deadline within range"),
            Duration::from_secs(86_400)
        );
    }

    #[test]
    fn delay_enforces_the_selected_host_timer_ceiling() {
        let now = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let at_limit = DelayConfig {
            duration_ms: 31_536_000_000,
            ..Default::default()
        };
        let over_limit = DelayConfig {
            duration_ms: 86_400_001,
            ..Default::default()
        };

        assert_eq!(
            at_limit
                .wait_with_limit(|| now, 31_536_000_000)
                .expect("365-day delay"),
            Duration::from_secs(365 * 24 * 60 * 60)
        );
        assert!(over_limit.wait_with_limit(|| now, 86_400_000).is_err());
    }

    #[test]
    fn wait_event_timeout_obeys_the_host_timer_ceiling() {
        let config = WaitEventConfig {
            event_name: "invoice.created".into(),
            correlation_key: "order-7".into(),
            timeout_ms: 86_400_001,
            ..Default::default()
        };

        assert!(config.validate().is_ok());
        assert!(config.validate_with_limit(86_400_000).is_err());
        assert!(config.validate_with_limit(31_536_000_000).is_ok());
    }

    #[test]
    fn workflow_call_bindings_round_trip_and_validate() {
        // Arrange
        let config = WorkflowCallConfig {
            workflow_id: "child".into(),
            input: Some(WorkflowCallBinding {
                map: JsonMap::from_iter([("found".into(), json!("@node.check.output.found"))]),
            }),
            bind_variables: true,
            ..Default::default()
        };

        // Act
        let wire = serde_json::to_value(&config).expect("workflow call wire");
        let decoded: WorkflowCallConfig = serde_json::from_value(wire.clone()).expect("decode");

        // Assert
        assert_eq!(decoded, config);
        assert_eq!(wire["input"]["map"]["found"], "@node.check.output.found");
        assert!(wire["bindVariables"].as_bool().unwrap_or(false));
        assert!(config.validate().is_ok());
    }

    #[test]
    fn workflow_call_bind_variables_requires_a_non_empty_input_map() {
        // Arrange
        let without_input = WorkflowCallConfig {
            workflow_id: "child".into(),
            bind_variables: true,
            ..Default::default()
        };
        let with_empty_input = WorkflowCallConfig {
            workflow_id: "child".into(),
            input: Some(WorkflowCallBinding::default()),
            bind_variables: true,
            ..Default::default()
        };

        // Act / Assert
        assert!(without_input.validate().is_err());
        assert!(with_empty_input.validate().is_err());
    }

    #[test]
    fn workflow_call_accepts_expression_versions_and_requires_async_for_detached_calls() {
        let routed = WorkflowCallConfig {
            workflow_id: "child".into(),
            version: Some(json!({
                "$weightedPick": {
                    "value": "@event.routingKey",
                    "salt": "policy-7",
                    "choices": [["1.0.0", 80], ["1.1.0", 20]]
                }
            })),
            async_: true,
            ..Default::default()
        };
        let invalid_detached = WorkflowCallConfig {
            workflow_id: "child".into(),
            version: Some(json!("1.0.0")),
            detached: true,
            ..Default::default()
        };

        assert!(routed.validate().is_ok());
        assert!(invalid_detached.validate().is_err());
    }
}
