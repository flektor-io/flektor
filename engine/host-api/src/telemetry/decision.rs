use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuleContribution {
    pub id: String,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub contribution: serde_json::Map<String, serde_json::Value>,
}

pub const DECISION_TRACE_EVENT_TYPE: &str = "decision_evaluated";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum DecisionTraceLevel {
    #[default]
    Off,
    Summary,
    Full,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DecisionTraceConfig {
    #[serde(default)]
    pub level: DecisionTraceLevel,
    #[serde(default)]
    pub limits: DecisionTraceLimits,
}

impl Default for DecisionTraceConfig {
    fn default() -> Self {
        Self {
            level: DecisionTraceLevel::Off,
            limits: DecisionTraceLimits::default(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DecisionTraceLimits {
    pub max_matched_rules: usize,
    pub max_evaluated_rules: usize,
    pub max_rule_id_bytes: usize,
    pub max_input_hash_bytes: usize,
}

impl Default for DecisionTraceLimits {
    fn default() -> Self {
        Self {
            max_matched_rules: 32,
            max_evaluated_rules: 10_000,
            max_rule_id_bytes: 128,
            max_input_hash_bytes: 128,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DecisionTraceEvent {
    pub event_type: String,
    pub execution_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub invocation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub span_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset_version: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decision: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub matched_rules: Vec<RuleContribution>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub matched_rules_truncated: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub evaluated_rules: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

impl DecisionTraceEvent {
    pub fn summary(execution_id: impl Into<String>) -> Self {
        Self {
            event_type: DECISION_TRACE_EVENT_TYPE.into(),
            execution_id: execution_id.into(),
            invocation_id: None,
            trace_id: None,
            span_id: None,
            asset_id: None,
            asset_version: None,
            asset_digest: None,
            decision: None,
            matched_rules: Vec::new(),
            matched_rules_truncated: None,
            evaluated_rules: None,
            input_hash: None,
            duration_ms: None,
        }
    }

    pub fn validate(
        &self,
        level: DecisionTraceLevel,
        limits: &DecisionTraceLimits,
    ) -> Result<(), &'static str> {
        if level == DecisionTraceLevel::Off {
            return Ok(());
        }
        if self.event_type != DECISION_TRACE_EVENT_TYPE || self.execution_id.is_empty() {
            return Err("decision trace identity is invalid");
        }
        if self.matched_rules.len() > limits.max_matched_rules {
            return Err("decision trace matched rules exceed the limit");
        }
        if self
            .matched_rules
            .iter()
            .any(|rule| rule.id.is_empty() || rule.id.len() > limits.max_rule_id_bytes)
        {
            return Err("decision trace rule id is invalid");
        }
        if self.evaluated_rules.unwrap_or_default() as usize > limits.max_evaluated_rules {
            return Err("decision trace evaluated rules exceed the limit");
        }
        if self
            .input_hash
            .as_ref()
            .is_some_and(|hash| hash.len() > limits.max_input_hash_bytes)
        {
            return Err("decision trace input hash exceeds the limit");
        }
        if level == DecisionTraceLevel::Summary && self.evaluated_rules.is_some() {
            return Err("summary decision trace cannot include full rule counts");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::telemetry::decision::{DecisionTraceEvent, DecisionTraceLevel};

    #[test]
    fn a_summary_trace_stays_bounded_and_carries_no_payload() {
        // Arrange
        let event = DecisionTraceEvent::summary("exec-1");

        // Act
        let result = event.validate(DecisionTraceLevel::Summary, &Default::default());
        let wire = serde_json::to_string(&event).expect("serializes");

        // Assert
        assert!(result.is_ok());
        assert!(!wire.contains("payload"));
    }

    #[test]
    fn a_full_trace_over_the_rule_limit_is_rejected() {
        // Arrange
        let mut event = DecisionTraceEvent::summary("exec-1");
        event.evaluated_rules = Some(10_001);

        // Act
        let result = event.validate(DecisionTraceLevel::Full, &Default::default());

        // Assert
        assert!(result.is_err());
    }
}
