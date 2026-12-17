use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::mem::take as MemTake;
use std::time::Duration;

use crate::domain::context::ExecutionRef;
use crate::domain::error::{CoreError, Severity, ValidationIssue, ValidationReport};
use crate::domain::node::{duration_millis, duration_millis_option};
use crate::domain::state::HumanTaskState;
use crate::domain::state::Waiter;
use crate::domain::utils::CanonicalJson;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{
    LimitMode, LimitSet, SchemaLimits, SchemaValidator, SchemaViolation,
};

pub const HUMAN_TASK_SCHEMA_VERSION: i32 = 1;
pub const DEFAULT_MAX_HUMAN_TASKS: usize = 64;
pub const MAX_FORM_FIELDS: usize = 64;
pub const MAX_TASK_ID_BYTES: usize = 128;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HumanScalarType {
    #[default]
    String,
    Boolean,
    Integer,
    Number,
    Enum,
}

impl HumanScalarType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Boolean => "boolean",
            Self::Integer => "integer",
            Self::Number => "number",
            Self::Enum => "enum",
        }
    }

    const fn json_type(self) -> &'static str {
        match self {
            Self::String | Self::Enum => "string",
            Self::Boolean => "boolean",
            Self::Integer => "integer",
            Self::Number => "number",
        }
    }

    const fn is_numeric(self) -> bool {
        matches!(self, Self::Integer | Self::Number)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScalarField {
    pub name: String,
    #[serde(rename = "type")]
    pub field_type: HumanScalarType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_value: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub enum_values: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minimum: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maximum: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern: Option<String>,

    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub redacted: bool,
}

impl ScalarField {
    pub fn new(name: impl Into<String>, field_type: HumanScalarType) -> Self {
        Self {
            name: name.into(),
            field_type,
            ..Self::default()
        }
    }

    pub const fn is_required(&self) -> bool {
        self.default_value.is_none()
    }

    fn validate(&self) -> Result<(), CoreError> {
        let name = self.name.trim();
        if name.is_empty() || name != self.name {
            return Err(HumanTaskSpec::invalid_spec(
                "form field name must be a trimmed non-empty string",
            ));
        }
        if self.field_type == HumanScalarType::Enum && self.enum_values.is_empty() {
            return Err(HumanTaskSpec::invalid_spec(format!(
                "form field {name:?} of type enum requires enumValues"
            )));
        }
        if self.field_type != HumanScalarType::Enum && !self.enum_values.is_empty() {
            return Err(HumanTaskSpec::invalid_spec(format!(
                "form field {name:?} declares enumValues but is not an enum"
            )));
        }
        if !self.field_type.is_numeric() && (self.minimum.is_some() || self.maximum.is_some()) {
            return Err(HumanTaskSpec::invalid_spec(format!(
                "form field {name:?} declares a range but is not numeric"
            )));
        }
        if let (Some(minimum), Some(maximum)) = (self.minimum, self.maximum)
            && minimum > maximum
        {
            return Err(HumanTaskSpec::invalid_spec(format!(
                "form field {name:?} declares minimum greater than maximum"
            )));
        }
        if self.pattern.is_some() && self.field_type != HumanScalarType::String {
            return Err(HumanTaskSpec::invalid_spec(format!(
                "form field {name:?} declares a pattern but is not a string"
            )));
        }
        if let Some(default) = &self.default_value
            && HumanTaskSpec::normalize_scalar(self, default).is_none()
        {
            return Err(HumanTaskSpec::invalid_spec(format!(
                "form field {name:?} default does not match the declared type"
            )));
        }
        Ok(())
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: the field schema is built as an object."
    )]
    fn schema(&self) -> Value {
        let mut schema = json!({"type": self.field_type.json_type()});
        let object = schema
            .as_object_mut()
            .expect("the field schema is built as an object");
        if self.field_type == HumanScalarType::Enum {
            object.insert(
                "enum".into(),
                Value::Array(
                    self.enum_values
                        .iter()
                        .map(|value| Value::String(value.clone()))
                        .collect(),
                ),
            );
        }
        if let Some(minimum) = self.minimum
            && let Some(number) = serde_json::Number::from_f64(minimum)
        {
            object.insert("minimum".into(), Value::Number(number));
        }
        if let Some(maximum) = self.maximum
            && let Some(number) = serde_json::Number::from_f64(maximum)
        {
            object.insert("maximum".into(), Value::Number(number));
        }
        if let Some(pattern) = &self.pattern {
            object.insert("pattern".into(), Value::String(pattern.clone()));
        }
        if let Some(default) = &self.default_value {
            object.insert("default".into(), default.clone());
        }

        if let Some(description) = &self.description {
            object.insert("description".into(), Value::String(description.clone()));
        }
        schema
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PrincipalSelector {
    Subject { subject: String },
    Role { role: String },
    Group { group: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrincipalRef {
    pub subject_digest: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
}

impl PrincipalRef {
    pub fn from_subject(subject: &str) -> Self {
        Self {
            subject_digest: HumanTaskSpec::digest_of(subject.as_bytes()),
            label: None,
            audience: None,
        }
    }

    pub fn with_label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }

    pub fn with_audience(mut self, audience: impl Into<String>) -> Self {
        self.audience = Some(audience.into());
        self
    }

    pub fn matches_subject(&self, subject: &str) -> bool {
        self.subject_digest == HumanTaskSpec::digest_of(subject.as_bytes())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpirePolicy {
    #[default]
    Fail,

    Continue,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancelPolicy {
    #[default]
    Fail,
    Continue,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HumanTaskMode {
    #[default]
    Pre,
    Post,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RejectPolicy {
    #[default]
    Compensate,
    Skip,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HumanTaskStep {
    pub node_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeldResultRef {
    pub node_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReminderPolicy {
    #[serde(with = "duration_millis")]
    pub every: Duration,
    #[serde(default)]
    pub max_reminders: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HumanTaskSpec {
    pub task_id: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub form: Vec<ScalarField>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee: Option<PrincipalSelector>,
    #[serde(default, with = "duration_millis_option")]
    pub deadline: Option<Duration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reminder: Option<ReminderPolicy>,
    #[serde(default)]
    pub on_expire: ExpirePolicy,
    #[serde(default)]
    pub on_cancel: CancelPolicy,
    #[serde(default)]
    pub mode: HumanTaskMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<HumanTaskStep>,
    #[serde(default)]
    pub on_reject: RejectPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_result: Option<HeldResultRef>,
}

impl HumanTaskSpec {
    pub fn validate(&self) -> Result<(), CoreError> {
        let task_id = self.task_id.trim();
        if task_id.is_empty() || task_id != self.task_id {
            return Err(HumanTaskSpec::invalid_spec(
                "human task taskId must be a trimmed non-empty string",
            ));
        }
        if task_id.len() > MAX_TASK_ID_BYTES {
            return Err(HumanTaskSpec::invalid_spec(format!(
                "human task taskId exceeds the {MAX_TASK_ID_BYTES} byte limit"
            )));
        }

        if task_id.starts_with('@') || task_id.contains("${") {
            return Err(HumanTaskSpec::invalid_spec(
                "human task taskId must be a literal and cannot depend on the run",
            ));
        }
        if self.title.trim().is_empty() {
            return Err(HumanTaskSpec::invalid_spec("human task title is required"));
        }
        if self.form.len() > MAX_FORM_FIELDS {
            return Err(HumanTaskSpec::invalid_spec(format!(
                "human task form exceeds the {MAX_FORM_FIELDS} field limit"
            )));
        }
        let mut seen = BTreeSet::new();
        for field in &self.form {
            field.validate()?;
            if !seen.insert(field.name.as_str()) {
                return Err(HumanTaskSpec::invalid_spec(format!(
                    "human task form declares the field {:?} twice",
                    field.name
                )));
            }
        }
        if let Some(reminder) = &self.reminder
            && reminder.every.is_zero()
        {
            return Err(HumanTaskSpec::invalid_spec(
                "human task reminder interval must be positive",
            ));
        }

        match self.mode {
            HumanTaskMode::Pre => {
                if self.step.is_some() || self.held_result.is_some() {
                    return Err(HumanTaskSpec::invalid_spec(
                        "pre human tasks cannot declare a gated step or held result",
                    ));
                }
            }
            HumanTaskMode::Post => {
                let Some(step) = &self.step else {
                    return Err(HumanTaskSpec::invalid_spec(
                        "post human tasks require a gated step",
                    ));
                };
                if step.node_id.trim().is_empty() || step.node_id != step.node_id.trim() {
                    return Err(HumanTaskSpec::invalid_spec(
                        "human task step nodeId must be a trimmed non-empty string",
                    ));
                }
                if let Some(held_result) = &self.held_result
                    && held_result.node_id != step.node_id
                {
                    return Err(HumanTaskSpec::invalid_spec(
                        "human task heldResult nodeId must match step nodeId",
                    ));
                }
            }
        }

        self.compile_form()?;
        Ok(())
    }

    pub fn form_schema(&self) -> JsonMap {
        let mut properties = JsonMap::new();
        let mut required = Vec::new();
        for field in &self.form {
            properties.insert(field.name.clone(), field.schema());
            if field.is_required() {
                required.push(Value::String(field.name.clone()));
            }
        }
        let mut schema = JsonMap::new();
        schema.insert("type".into(), Value::String("object".into()));
        schema.insert("properties".into(), Value::Object(properties));
        schema.insert("required".into(), Value::Array(required));
        schema.insert("additionalProperties".into(), Value::Bool(false));
        schema
    }

    fn compile_form(&self) -> Result<SchemaValidator, CoreError> {
        SchemaValidator::compile(&self.form_schema(), SchemaLimits::default()).map_err(|issues| {
            let detail = issues
                .first()
                .map_or(String::from("invalid form schema"), |issue| {
                    format!("{}: {}", issue.path, issue.code)
                });
            HumanTaskSpec::invalid_spec(format!("human task form schema is invalid ({detail})"))
        })
    }

    pub fn form_fingerprint(&self) -> String {
        HumanTaskSpec::fingerprint(&Value::Object(self.form_schema()))
    }

    pub fn field(&self, name: &str) -> Option<&ScalarField> {
        self.form.iter().find(|field| field.name == name)
    }

    pub fn redacted_fields(&self) -> Vec<String> {
        self.form
            .iter()
            .filter(|field| field.redacted)
            .map(|field| field.name.clone())
            .collect()
    }

    pub fn deadline_at(&self, from: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.deadline.and_then(|deadline| {
            chrono::Duration::from_std(deadline)
                .ok()
                .and_then(|delta| from.checked_add_signed(delta))
        })
    }

    pub fn canonicalize_input(&self, input: &Value) -> Result<Value, CoreError> {
        let Some(object) = input.as_object() else {
            return Err(CoreError::HumanTaskInputInvalid {
                pointer: String::new(),
                rule: "type".into(),
            });
        };

        let mut normalized = JsonMap::new();
        for (name, value) in object {
            let Some(field) = self.field(name) else {
                return Err(CoreError::HumanTaskInputInvalid {
                    pointer: format!("/{name}"),
                    rule: "additionalProperties".into(),
                });
            };

            normalized.insert(
                name.clone(),
                HumanTaskSpec::normalize_scalar(field, value).unwrap_or_else(|| value.clone()),
            );
        }

        let validator = self.compile_form()?;
        let coerced = validator
            .coerce_and_validate(&Value::Object(normalized))
            .map_err(|violation| self.input_error(violation))?;
        HumanTaskSpec::validate_input_size(&coerced)?;

        Ok(CanonicalJson::canonicalize(&coerced))
    }

    fn input_error(&self, violation: SchemaViolation) -> CoreError {
        CoreError::HumanTaskInputInvalid {
            pointer: violation.pointer,
            rule: violation.rule.to_owned(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HumanTaskCompletion {
    #[serde(default)]
    pub input: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<PrincipalRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_correlation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub form_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HumanTaskReceipt {
    pub task_id: String,
    pub state: String,
    pub digest: String,
    pub duplicate: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub waiters: Vec<Waiter>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HumanTaskRef {
    pub schema_version: i32,
    pub execution: ExecutionRef,
    pub node_id: String,
    pub task_id: String,
    pub spec: HumanTaskSpec,
    pub form_fingerprint: String,
    pub state: HumanTaskState,
    pub created_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pending_wakes: Vec<Waiter>,
}

impl HumanTaskRef {
    pub fn new(
        execution: ExecutionRef,
        node_id: impl Into<String>,
        spec: &HumanTaskSpec,
        created_at: DateTime<Utc>,
    ) -> Result<Self, CoreError> {
        spec.validate()?;
        Ok(Self {
            schema_version: HUMAN_TASK_SCHEMA_VERSION,
            execution,
            node_id: node_id.into(),
            task_id: spec.task_id.clone(),
            spec: spec.clone(),
            form_fingerprint: spec.form_fingerprint(),
            state: HumanTaskState::awaiting(),
            created_at,
            deadline_at: spec.deadline_at(created_at),
            pending_wakes: Vec::new(),
        })
    }

    pub fn completion_digest(&self) -> Option<&str> {
        match &self.state {
            HumanTaskState::Succeeded { digest, .. } | HumanTaskState::Rejected { digest, .. } => {
                Some(digest)
            }
            _ => None,
        }
    }

    pub fn completed_by(&self) -> Option<&PrincipalRef> {
        match &self.state {
            HumanTaskState::Succeeded { completed_by, .. } => completed_by.as_ref(),
            HumanTaskState::Rejected { rejected_by, .. } => rejected_by.as_ref(),
            _ => None,
        }
    }

    pub fn completed_at(&self) -> Option<DateTime<Utc>> {
        match &self.state {
            HumanTaskState::Succeeded { completed_at, .. } => Some(*completed_at),
            HumanTaskState::Rejected { rejected_at, .. } => Some(*rejected_at),
            HumanTaskState::Expired { expired_at } => Some(*expired_at),
            HumanTaskState::Cancelled { cancelled_at, .. } => Some(*cancelled_at),
            HumanTaskState::Awaiting { .. } => None,
        }
    }

    pub fn is_due(&self, now: DateTime<Utc>) -> bool {
        self.state.is_awaiting() && self.deadline_at.is_some_and(|deadline| deadline <= now)
    }

    pub fn view(&self) -> HumanTaskView {
        HumanTaskView {
            execution: self.execution.clone(),
            node_id: self.node_id.clone(),
            task_id: self.task_id.clone(),
            title: self.spec.title.clone(),
            description: self.spec.description.clone(),
            form_schema: self.spec.form_schema(),
            assignee: self.spec.assignee.clone(),
            reminder: self.spec.reminder.clone(),
            form_fingerprint: self.form_fingerprint.clone(),
            state: self.state.as_str().to_owned(),
            created_at: self.created_at,
            deadline_at: self.deadline_at,
            completion_digest: self.completion_digest().map(str::to_owned),
            completed_by: self.completed_by().cloned(),
            completed_at: self.completed_at(),
        }
    }

    pub fn add_waiter(&mut self, mut waiter: Waiter, now: DateTime<Utc>) -> Result<(), CoreError> {
        if !self.state.is_awaiting() {
            return Err(HumanTaskSpec::terminal_error(&self.state));
        }
        if self.deadline_at.is_some_and(|deadline| deadline <= now) {
            self.expire(now)?;
            return Err(CoreError::HumanTaskExpired);
        }
        waiter.registered_at.get_or_insert(now);
        waiter.expires_at = self.deadline_at;
        if !self.state.waiters().iter().any(|existing| {
            existing.execution == waiter.execution
                && existing.invocation_id == waiter.invocation_id
                && existing.node == waiter.node
        }) && let HumanTaskState::Awaiting { waiters } = &mut self.state
        {
            waiters.push(waiter);
        }
        Ok(())
    }

    pub fn complete(
        &mut self,
        input: Value,
        principal: Option<PrincipalRef>,
        completed_at: DateTime<Utc>,
    ) -> Result<HumanTaskReceipt, CoreError> {
        let digest = self.transition_digest("succeeded", &input, None);
        match &self.state {
            HumanTaskState::Awaiting { .. } => {
                let waiters = self.state.take_waiters();
                self.pending_wakes.extend(waiters.iter().cloned());
                self.state = HumanTaskState::Succeeded {
                    input,
                    digest: digest.clone(),
                    completed_by: principal,
                    completed_at,
                };
                Ok(self.receipt(digest, false, waiters))
            }
            HumanTaskState::Succeeded {
                digest: existing, ..
            } if existing == &digest => Ok(self.receipt(digest, true, Vec::new())),
            HumanTaskState::Succeeded { .. } => Err(CoreError::HumanTaskAlreadyCompleted),
            state => Err(HumanTaskSpec::terminal_error(state)),
        }
    }

    pub fn reject(
        &mut self,
        input: Value,
        reason: Option<String>,
        principal: Option<PrincipalRef>,
        rejected_at: DateTime<Utc>,
    ) -> Result<HumanTaskReceipt, CoreError> {
        let digest = self.transition_digest("rejected", &input, reason.as_deref());
        match &self.state {
            HumanTaskState::Awaiting { .. } => {
                let waiters = self.state.take_waiters();
                self.pending_wakes.extend(waiters.iter().cloned());
                self.state = HumanTaskState::Rejected {
                    input,
                    digest: digest.clone(),
                    reason,
                    rejected_by: principal,
                    rejected_at,
                };
                Ok(self.receipt(digest, false, waiters))
            }
            HumanTaskState::Rejected {
                digest: existing, ..
            } if existing == &digest => Ok(self.receipt(digest, true, Vec::new())),
            HumanTaskState::Rejected { .. } => Err(CoreError::HumanTaskAlreadyCompleted),
            state => Err(HumanTaskSpec::terminal_error(state)),
        }
    }

    pub fn expire(&mut self, expired_at: DateTime<Utc>) -> Result<HumanTaskReceipt, CoreError> {
        let digest = self.transition_digest("expired", &Value::Null, None);
        match &self.state {
            HumanTaskState::Awaiting { .. } => {
                let waiters = self.state.take_waiters();
                self.pending_wakes.extend(waiters.iter().cloned());
                self.state = HumanTaskState::Expired { expired_at };
                Ok(self.receipt(digest, false, waiters))
            }
            HumanTaskState::Expired { .. } => Ok(self.receipt(digest, true, Vec::new())),
            state => Err(HumanTaskSpec::terminal_error(state)),
        }
    }

    pub fn cancel(
        &mut self,
        reason: impl Into<String>,
        cancelled_at: DateTime<Utc>,
    ) -> Result<HumanTaskReceipt, CoreError> {
        let reason = reason.into();
        let digest = self.transition_digest("cancelled", &Value::Null, Some(&reason));
        match &self.state {
            HumanTaskState::Awaiting { .. } => {
                let waiters = self.state.take_waiters();
                self.pending_wakes.extend(waiters.iter().cloned());
                self.state = HumanTaskState::Cancelled {
                    reason,
                    cancelled_at,
                };
                Ok(self.receipt(digest, false, waiters))
            }
            HumanTaskState::Cancelled {
                reason: existing, ..
            } if existing == &reason => Ok(self.receipt(digest, true, Vec::new())),
            HumanTaskState::Cancelled { .. } => Err(CoreError::HumanTaskAlreadyCompleted),
            state => Err(HumanTaskSpec::terminal_error(state)),
        }
    }

    fn transition_digest(&self, kind: &str, input: &Value, reason: Option<&str>) -> String {
        let identity = json!({
            "nodeId": self.node_id,
            "executionId": self.execution.execution_id,
            "formFingerprint": self.form_fingerprint,
            "input": CanonicalJson::canonicalize(input),
            "kind": kind,
            "reason": reason,
            "runId": self.execution.run_id,
            "taskId": self.task_id,
        });
        HumanTaskSpec::fingerprint(&identity)
    }

    fn receipt(&self, digest: String, duplicate: bool, waiters: Vec<Waiter>) -> HumanTaskReceipt {
        HumanTaskReceipt {
            task_id: self.task_id.clone(),
            state: self.state.as_str().to_owned(),
            digest,
            duplicate,
            waiters,
        }
    }

    pub fn take_pending_wakes(&mut self) -> Vec<Waiter> {
        MemTake(&mut self.pending_wakes)
    }

    pub fn restore_pending_wakes(&mut self, waiters: impl IntoIterator<Item = Waiter>) {
        let mut waiters = waiters.into_iter().collect::<Vec<_>>();
        waiters.extend(MemTake(&mut self.pending_wakes));
        self.pending_wakes = waiters;
    }

    pub fn pending_wake_count(&self) -> usize {
        self.pending_wakes.len()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HumanTaskView {
    pub execution: ExecutionRef,
    pub node_id: String,
    pub task_id: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub form_schema: JsonMap,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee: Option<PrincipalSelector>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reminder: Option<ReminderPolicy>,
    pub form_fingerprint: String,
    pub state: String,
    pub created_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_by: Option<PrincipalRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct HumanTasks {
    entries: Vec<HumanTaskRef>,
}

impl HumanTasks {
    pub fn entries(&self) -> &[HumanTaskRef] {
        &self.entries
    }

    pub fn entries_mut(&mut self) -> &mut [HumanTaskRef] {
        &mut self.entries
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn awaiting_count(&self) -> usize {
        self.entries
            .iter()
            .filter(|task| task.state.is_awaiting())
            .count()
    }

    pub fn get(&self, task_id: &str) -> Option<&HumanTaskRef> {
        self.entries.iter().find(|task| task.task_id == task_id)
    }

    pub fn get_mut(&mut self, task_id: &str) -> Option<&mut HumanTaskRef> {
        self.entries.iter_mut().find(|task| task.task_id == task_id)
    }

    pub fn create(
        &mut self,
        execution: ExecutionRef,
        node_id: &str,
        spec: &HumanTaskSpec,
        now: DateTime<Utc>,
        max_tasks: usize,
    ) -> Result<(HumanTaskRef, bool), CoreError> {
        spec.validate()?;
        if let Some(existing) = self.get(&spec.task_id) {
            return Ok((existing.clone(), false));
        }
        if self.awaiting_count() >= max_tasks {
            return Err(CoreError::HumanTaskLimitExceeded { max: max_tasks });
        }
        let created = HumanTaskRef::new(execution, node_id, spec, now)?;
        self.entries.push(created.clone());
        Ok((created, true))
    }

    pub fn expire_due(&mut self, now: DateTime<Utc>) -> Vec<(String, Vec<Waiter>)> {
        self.entries
            .iter_mut()
            .filter(|task| task.is_due(now))
            .filter_map(|task| {
                let receipt = task.expire(now).ok()?;
                Some((task.task_id.clone(), receipt.waiters))
            })
            .collect()
    }
}

impl HumanTaskSpec {
    fn digest_of(bytes: &[u8]) -> String {
        format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: JSON values are serializable."
    )]
    fn fingerprint(value: &Value) -> String {
        let canonical = CanonicalJson::canonicalize(value);
        let encoded = serde_json::to_vec(&canonical).expect("JSON values are serializable");
        HumanTaskSpec::digest_of(&encoded)
    }

    fn invalid_spec(message: impl Into<String>) -> CoreError {
        CoreError::Validation(Box::new(ValidationReport {
            valid: false,
            issues: vec![ValidationIssue {
                path: "human_task".into(),
                code: "invalid_human_task".into(),
                message: message.into(),
                severity: Severity::Error,
            }],
        }))
    }

    fn terminal_error(state: &HumanTaskState) -> CoreError {
        match state {
            HumanTaskState::Expired { .. } => CoreError::HumanTaskExpired,
            _ => CoreError::HumanTaskNotAwaiting,
        }
    }

    fn normalize_scalar(field: &ScalarField, value: &Value) -> Option<Value> {
        match field.field_type {
            HumanScalarType::String | HumanScalarType::Enum => {
                value.is_string().then(|| value.clone())
            }
            HumanScalarType::Boolean => match value {
                Value::Bool(_) => Some(value.clone()),
                Value::String(raw) => match raw.trim() {
                    "true" => Some(Value::Bool(true)),
                    "false" => Some(Value::Bool(false)),
                    _ => None,
                },
                _ => None,
            },
            HumanScalarType::Integer => match value {
                Value::Number(number) if number.is_i64() || number.is_u64() => Some(value.clone()),
                Value::Number(number) => number
                    .as_f64()
                    .filter(|float| float.fract() == 0.0 && float.is_finite())
                    .map(|float| Value::Number((float as i64).into())),
                Value::String(raw) => raw.trim().parse::<i64>().ok().map(|int| json!(int)),
                _ => None,
            },
            HumanScalarType::Number => match value {
                Value::Number(_) => Some(value.clone()),
                Value::String(raw) => raw
                    .trim()
                    .parse::<f64>()
                    .ok()
                    .and_then(serde_json::Number::from_f64)
                    .map(Value::Number),
                _ => None,
            },
        }
    }

    fn validate_input_size(value: &Value) -> Result<(), CoreError> {
        let limits = LimitSet::default().with_mode(LimitMode::Enforce);
        let measured = LimitSet::measure(value, &limits)?;
        if measured.bytes > limits.state_value_bytes {
            return Err(CoreError::PayloadTooLarge {
                limit: "humanTask.inputBytes".into(),
                measured: measured.bytes,
                max: limits.state_value_bytes,
                offloadable: false,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::state::HumanTaskState;
    use crate::domain::state::PrincipalSelector;
    use crate::domain::state::Waiter;
    use crate::domain::state::{
        CancelPolicy, CoreError, DEFAULT_MAX_HUMAN_TASKS, DateTime, Duration, ExecutionRef,
        ExpirePolicy, HeldResultRef, HumanScalarType, HumanTaskMode, HumanTaskRef, HumanTaskSpec,
        HumanTaskStep, HumanTasks, MAX_FORM_FIELDS, MAX_TASK_ID_BYTES, PrincipalRef, RejectPolicy,
        ReminderPolicy, ScalarField, Utc,
    };
    use chrono::TimeZone;
    use serde_json::json;

    fn at(second: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 8, 17, 10, 0, second).unwrap()
    }

    fn execution() -> ExecutionRef {
        ExecutionRef::new("execution-1", "run-0").expect("a valid execution reference")
    }

    fn spec() -> HumanTaskSpec {
        HumanTaskSpec {
            task_id: "approve-refund".into(),
            title: "Aprobar reembolso".into(),
            form: vec![
                ScalarField::new("approved", HumanScalarType::Boolean),
                ScalarField {
                    default_value: Some(json!(0)),
                    minimum: Some(0.0),
                    maximum: Some(1000.0),
                    ..ScalarField::new("amount", HumanScalarType::Integer)
                },
                ScalarField {
                    enum_values: vec!["low".into(), "high".into()],
                    default_value: Some(json!("low")),
                    ..ScalarField::new("risk", HumanScalarType::Enum)
                },
                ScalarField {
                    redacted: true,
                    default_value: Some(json!("")),
                    ..ScalarField::new("note", HumanScalarType::String)
                },
            ],
            ..HumanTaskSpec::default()
        }
    }

    #[test]
    fn human_task_mode_defaults_to_pre_and_post_metadata_round_trips() {
        // Arrange
        let pre = spec();
        let post = HumanTaskSpec {
            mode: HumanTaskMode::Post,
            step: Some(HumanTaskStep {
                node_id: "submit".into(),
            }),
            on_reject: RejectPolicy::Skip,
            held_result: Some(HeldResultRef {
                node_id: "submit".into(),
            }),
            ..spec()
        };

        // Act
        let encoded_pre = serde_json::to_value(&pre).expect("serialize pre task");
        let decoded_post: HumanTaskSpec =
            serde_json::from_value(serde_json::to_value(&post).expect("serialize post task"))
                .expect("deserialize post task");

        // Assert
        assert_eq!(pre.mode, HumanTaskMode::Pre);
        assert_eq!(encoded_pre["mode"], "pre");
        assert_eq!(decoded_post, post);
        assert_eq!(decoded_post.step.as_ref().expect("step").node_id, "submit");
    }

    #[test]
    fn human_task_rejects_inconsistent_post_metadata_and_pre_gate_fields() {
        // Arrange
        let missing_step = HumanTaskSpec {
            mode: HumanTaskMode::Post,
            ..spec()
        };
        let pre_with_step = HumanTaskSpec {
            step: Some(HumanTaskStep {
                node_id: "submit".into(),
            }),
            ..spec()
        };
        let mismatched_result = HumanTaskSpec {
            mode: HumanTaskMode::Post,
            step: Some(HumanTaskStep {
                node_id: "submit".into(),
            }),
            held_result: Some(HeldResultRef {
                node_id: "other".into(),
            }),
            ..spec()
        };

        // Act
        let missing_error = missing_step.validate();
        let pre_error = pre_with_step.validate();
        let mismatch_error = mismatched_result.validate();

        // Assert
        assert!(missing_error.is_err());
        assert!(pre_error.is_err());
        assert!(mismatch_error.is_err());
    }

    fn task() -> HumanTaskRef {
        HumanTaskRef::new(execution(), "Approve", &spec(), at(0)).expect("a valid task")
    }

    fn waiter(node: &str) -> Waiter {
        Waiter::from_parts(execution(), "inv".into(), node.into(), None)
    }

    #[test]
    fn expiring_a_task_that_already_settled_reports_its_terminal_state() {
        // Arrange
        let mut task = task();
        task.cancel("stop", at(1)).expect("cancels");

        // Act
        let result = task.expire(at(2));

        // Assert
        assert!(matches!(result, Err(CoreError::HumanTaskNotAwaiting)));
    }

    #[test]
    fn the_task_registry_creates_tasks_idempotently_and_enforces_its_limit() {
        // Arrange
        let mut tasks = HumanTasks::default();
        let second = HumanTaskSpec {
            task_id: "second".into(),
            ..spec()
        };
        let third = HumanTaskSpec {
            task_id: "third".into(),
            ..spec()
        };

        // Act
        let (first, created) = tasks
            .create(execution(), "Approve", &spec(), at(0), 2)
            .expect("creates");
        let (again, created_again) = tasks
            .create(execution(), "Approve", &spec(), at(0), 2)
            .expect("idempotent");
        tasks
            .create(execution(), "Approve", &second, at(0), 2)
            .expect("creates");
        let over_limit = tasks.create(execution(), "Approve", &third, at(0), 2);

        // Assert
        assert!(created);
        assert!(!created_again);
        assert_eq!(first.task_id, again.task_id);
        assert!(matches!(
            over_limit,
            Err(CoreError::HumanTaskLimitExceeded { max: 2 })
        ));
        assert!(!tasks.is_empty());
        assert!(tasks.get_mut(&spec().task_id).is_some());
        assert!(tasks.get_mut("nope").is_none());
    }

    #[test]
    fn the_registry_expires_only_the_tasks_that_are_due() {
        // Arrange
        let mut tasks = HumanTasks::default();
        let bounded = HumanTaskSpec {
            deadline: Some(Duration::from_secs(1)),
            ..spec()
        };
        let open = HumanTaskSpec {
            task_id: "open".into(),
            ..spec()
        };
        tasks
            .create(execution(), "Approve", &bounded, at(0), 4)
            .expect("creates");
        tasks
            .create(execution(), "Approve", &open, at(0), 4)
            .expect("creates");

        // Act
        let expired = tasks.expire_due(at(30));

        // Assert
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].0, bounded.task_id);
    }

    #[test]
    fn completing_a_task_that_is_still_awaiting_reports_it_is_not_awaiting() {
        // Arrange
        let mut task = task();
        task.cancel("stop", at(1)).expect("cancels");

        // Act
        let result = task.complete(json!({"approved": true}), None, at(2));

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn every_scalar_type_normalizes_the_shapes_it_accepts() {
        // Arrange
        let boolean = ScalarField::new("b", HumanScalarType::Boolean);
        let integer = ScalarField::new("i", HumanScalarType::Integer);
        let number = ScalarField::new("n", HumanScalarType::Number);
        let text = ScalarField::new("s", HumanScalarType::String);

        // Act
        let normalized = [
            HumanTaskSpec::normalize_scalar(&boolean, &json!("true")),
            HumanTaskSpec::normalize_scalar(&boolean, &json!("false")),
            HumanTaskSpec::normalize_scalar(&boolean, &json!("maybe")),
            HumanTaskSpec::normalize_scalar(&boolean, &json!(1)),
            HumanTaskSpec::normalize_scalar(&integer, &json!(2.0)),
            HumanTaskSpec::normalize_scalar(&integer, &json!("3")),
            HumanTaskSpec::normalize_scalar(&integer, &json!(2.5)),
            HumanTaskSpec::normalize_scalar(&integer, &json!(true)),
            HumanTaskSpec::normalize_scalar(&number, &json!(1.5)),
            HumanTaskSpec::normalize_scalar(&number, &json!("2.5")),
            HumanTaskSpec::normalize_scalar(&number, &json!(true)),
            HumanTaskSpec::normalize_scalar(&text, &json!("x")),
            HumanTaskSpec::normalize_scalar(&text, &json!(1)),
        ];

        // Assert
        assert_eq!(normalized[0], Some(json!(true)));
        assert_eq!(normalized[1], Some(json!(false)));
        assert_eq!(normalized[2], None);
        assert_eq!(normalized[3], None);
        assert_eq!(normalized[4], Some(json!(2)));
        assert_eq!(normalized[5], Some(json!(3)));
        assert_eq!(normalized[6], None);
        assert_eq!(normalized[7], None);
        assert_eq!(normalized[8], Some(json!(1.5)));
        assert_eq!(normalized[9], Some(json!(2.5)));
        assert_eq!(normalized[10], None);
        assert_eq!(normalized[11], Some(json!("x")));
        assert_eq!(normalized[12], None);
    }

    #[test]
    fn an_input_over_the_state_value_limit_is_rejected() {
        // Arrange
        let spec = HumanTaskSpec {
            form: vec![ScalarField::new("note", HumanScalarType::String)],
            ..spec()
        };
        let big = json!({"note": "x".repeat(512 * 1024)});

        // Act
        let result = spec.canonicalize_input(&big);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn a_form_whose_schema_cannot_be_compiled_reports_a_default_message() {
        // Arrange
        let spec = HumanTaskSpec {
            form: vec![ScalarField {
                pattern: Some("[".into()),
                ..ScalarField::new("a", HumanScalarType::String)
            }],
            ..spec()
        };

        // Act
        let result = spec.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn a_number_field_declares_its_own_wire_name_and_schema_type() {
        // Arrange
        let number = ScalarField {
            description: Some("importe".into()),
            ..ScalarField::new("amount", HumanScalarType::Number)
        };
        let spec = HumanTaskSpec {
            form: vec![number],
            ..spec()
        };

        // Act
        let schema = spec.form_schema();

        // Assert
        assert_eq!(HumanScalarType::Number.as_str(), "number");
        assert_eq!(schema["properties"]["amount"]["type"], json!("number"));
        assert_eq!(
            schema["properties"]["amount"]["description"],
            json!("importe")
        );
    }

    #[test]
    fn the_task_registry_exposes_its_entries() {
        // Arrange
        let mut tasks = HumanTasks::default();

        // Act
        let empty = tasks.entries().len();
        let mutable = tasks.entries_mut().len();

        // Assert
        assert_eq!(empty, 0);
        assert_eq!(mutable, 0);
    }

    #[test]
    fn a_waiter_that_is_already_registered_is_not_added_twice() {
        // Arrange
        let mut task = task();

        // Act
        task.add_waiter(waiter("a"), at(0)).expect("registers");
        task.add_waiter(waiter("a"), at(1)).expect("idempotent");

        // Assert
        assert_eq!(task.state.waiters().len(), 1);
    }

    #[test]
    fn a_task_state_reports_whether_it_is_still_awaiting() {
        // Arrange
        let awaiting = HumanTaskState::awaiting();
        let expired = HumanTaskState::Expired { expired_at: at(1) };

        // Act
        let awaiting_terminal = awaiting.is_terminal();
        let expired_terminal = expired.is_terminal();

        // Assert
        assert!(awaiting.is_awaiting());
        assert!(!awaiting_terminal);
        assert!(expired_terminal);
        assert!(!expired.is_awaiting());
    }

    #[test]
    fn every_task_state_reports_its_wire_name() {
        // Arrange
        let states = [
            (HumanTaskState::awaiting(), "awaiting"),
            (
                HumanTaskState::Succeeded {
                    input: json!({}),
                    digest: "d".into(),
                    completed_by: None,
                    completed_at: at(1),
                },
                "succeeded",
            ),
            (
                HumanTaskState::Rejected {
                    input: json!({}),
                    digest: "d".into(),
                    reason: None,
                    rejected_by: None,
                    rejected_at: at(1),
                },
                "rejected",
            ),
            (HumanTaskState::Expired { expired_at: at(1) }, "expired"),
            (
                HumanTaskState::Cancelled {
                    reason: "stop".into(),
                    cancelled_at: at(1),
                },
                "cancelled",
            ),
        ];

        // Act
        let names: Vec<&str> = states.iter().map(|(state, _)| state.as_str()).collect();

        // Assert
        for ((_, expected), actual) in states.iter().zip(names) {
            assert_eq!(actual, *expected);
        }
    }

    #[test]
    fn only_an_awaiting_state_carries_waiters() {
        // Arrange
        let mut awaiting = HumanTaskState::awaiting();
        if let HumanTaskState::Awaiting { waiters } = &mut awaiting {
            waiters.push(waiter("a"));
        }
        let mut terminal = HumanTaskState::Expired { expired_at: at(1) };

        // Act
        let awaiting_waiters = awaiting.waiters().len();
        let terminal_waiters = terminal.waiters().len();
        let taken = terminal.take_waiters();

        // Assert
        assert_eq!(awaiting_waiters, 1);
        assert_eq!(terminal_waiters, 0);
        assert!(taken.is_empty());
    }

    #[test]
    fn rejecting_an_awaiting_task_wakes_its_waiters_and_is_idempotent() {
        // Arrange
        let mut task = task();
        task.add_waiter(waiter("a"), at(0)).expect("registers");

        // Act
        let first = task
            .reject(json!({}), Some("no".into()), None, at(1))
            .expect("rejects");
        let duplicate = task
            .reject(json!({}), Some("no".into()), None, at(2))
            .expect("duplicate");
        let conflict = task.reject(json!({}), Some("other".into()), None, at(3));

        // Assert
        assert!(!first.duplicate);
        assert_eq!(first.waiters.len(), 1);
        assert_eq!(first.state, "rejected");
        assert!(duplicate.duplicate);
        assert_eq!(conflict, Err(CoreError::HumanTaskAlreadyCompleted));
    }

    #[test]
    fn rejecting_a_task_that_already_succeeded_is_a_terminal_error() {
        // Arrange
        let mut task = task();
        task.complete(json!({"approved": true}), None, at(1))
            .expect("completes");

        // Act
        let result = task.reject(json!({}), None, None, at(2));

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn expiring_an_awaiting_task_is_idempotent_and_terminal_afterwards() {
        // Arrange
        let mut task = task();
        task.add_waiter(waiter("a"), at(0)).expect("registers");

        // Act
        let first = task.expire(at(1)).expect("expires");
        let duplicate = task.expire(at(2)).expect("duplicate");
        let completion = task.complete(json!({"approved": true}), None, at(3));

        // Assert
        assert!(!first.duplicate);
        assert_eq!(first.waiters.len(), 1);
        assert!(duplicate.duplicate);
        assert!(completion.is_err());
    }

    #[test]
    fn cancelling_an_awaiting_task_is_idempotent_for_the_same_reason() {
        // Arrange
        let mut task = task();

        // Act
        let first = task.cancel("stop", at(1)).expect("cancels");
        let duplicate = task.cancel("stop", at(2)).expect("duplicate");
        let conflict = task.cancel("other", at(3));

        // Assert
        assert!(!first.duplicate);
        assert!(duplicate.duplicate);
        assert_eq!(conflict, Err(CoreError::HumanTaskAlreadyCompleted));
        assert_eq!(first.state, "cancelled");
    }

    #[test]
    fn cancelling_a_task_that_already_expired_is_a_terminal_error() {
        // Arrange
        let mut task = task();
        task.expire(at(1)).expect("expires");

        // Act
        let result = task.cancel("stop", at(2));

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn a_rejected_task_reports_who_rejected_it_and_when() {
        // Arrange
        let mut task = task();
        let principal = PrincipalRef::from_subject("user-1");

        // Act
        task.reject(json!({}), None, Some(principal.clone()), at(5))
            .expect("rejects");

        // Assert
        assert_eq!(task.completed_by(), Some(&principal));
        assert_eq!(task.completed_at(), Some(at(5)));
        assert!(task.completion_digest().is_some());
    }

    #[test]
    fn an_expired_or_cancelled_task_reports_when_it_settled() {
        // Arrange
        let mut expired = task();
        let mut cancelled = task();

        // Act
        expired.expire(at(4)).expect("expires");
        cancelled.cancel("stop", at(6)).expect("cancels");

        // Assert
        assert_eq!(expired.completed_at(), Some(at(4)));
        assert_eq!(cancelled.completed_at(), Some(at(6)));
        assert!(expired.completed_by().is_none());
    }

    #[test]
    fn a_waiter_on_a_settled_task_is_rejected() {
        // Arrange
        let mut task = task();
        task.expire(at(1)).expect("expires");

        // Act
        let result = task.add_waiter(waiter("a"), at(2));

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn a_waiter_past_the_deadline_expires_the_task() {
        // Arrange
        let spec = HumanTaskSpec {
            deadline: Some(Duration::from_secs(1)),
            ..spec()
        };
        let mut task = HumanTaskRef::new(execution(), "Approve", &spec, at(0)).expect("task");

        // Act
        let result = task.add_waiter(waiter("a"), at(30));

        // Assert
        assert_eq!(result, Err(CoreError::HumanTaskExpired));
        assert!(matches!(task.state, HumanTaskState::Expired { .. }));
    }

    #[test]
    fn a_task_hands_over_and_restores_its_pending_wakes() {
        // Arrange
        let mut task = task();
        task.add_waiter(waiter("a"), at(0)).expect("registers");
        task.expire(at(1)).expect("expires");

        // Act
        let before = task.pending_wake_count();
        let taken = task.take_pending_wakes();
        task.restore_pending_wakes(taken.clone());

        // Assert
        assert_eq!(before, 1);
        assert_eq!(taken.len(), 1);
        assert_eq!(task.pending_wake_count(), 1);
    }

    #[test]
    fn every_scalar_type_reports_its_wire_name() {
        // Arrange
        let types = [
            (HumanScalarType::String, "string"),
            (HumanScalarType::Boolean, "boolean"),
            (HumanScalarType::Integer, "integer"),
            (HumanScalarType::Number, "number"),
            (HumanScalarType::Enum, "enum"),
        ];

        // Act
        let names: Vec<&str> = types.iter().map(|(kind, _)| kind.as_str()).collect();

        // Assert
        for ((_, expected), actual) in types.iter().zip(names) {
            assert_eq!(actual, *expected);
        }
        assert_eq!(HumanScalarType::default(), HumanScalarType::String);
    }

    #[test]
    fn a_field_is_required_only_when_it_declares_no_default() {
        // Arrange
        let required = ScalarField::new("a", HumanScalarType::String);
        let optional = ScalarField {
            default_value: Some(json!("x")),
            ..ScalarField::new("b", HumanScalarType::String)
        };

        // Act
        let required_flag = required.is_required();
        let optional_flag = optional.is_required();

        // Assert
        assert!(required_flag);
        assert!(!optional_flag);
    }

    #[test]
    fn a_field_name_must_be_trimmed_and_non_empty() {
        // Arrange
        let blank = ScalarField::new("  ", HumanScalarType::String);
        let padded = ScalarField::new(" a ", HumanScalarType::String);
        let spec_with_blank = HumanTaskSpec {
            form: vec![blank],
            ..spec()
        };
        let spec_with_padded = HumanTaskSpec {
            form: vec![padded],
            ..spec()
        };

        // Act
        let blank_result = spec_with_blank.validate();
        let padded_result = spec_with_padded.validate();

        // Assert
        assert!(blank_result.is_err());
        assert!(padded_result.is_err());
    }

    #[test]
    fn an_enum_field_requires_its_values_and_no_other_type_may_declare_them() {
        // Arrange
        let empty_enum = HumanTaskSpec {
            form: vec![ScalarField::new("a", HumanScalarType::Enum)],
            ..spec()
        };
        let stray_values = HumanTaskSpec {
            form: vec![ScalarField {
                enum_values: vec!["x".into()],
                ..ScalarField::new("a", HumanScalarType::String)
            }],
            ..spec()
        };

        // Act
        let empty_result = empty_enum.validate();
        let stray_result = stray_values.validate();

        // Assert
        assert!(empty_result.is_err());
        assert!(stray_result.is_err());
    }

    #[test]
    fn a_range_is_only_valid_on_a_numeric_field_and_must_be_ordered() {
        // Arrange
        let non_numeric = HumanTaskSpec {
            form: vec![ScalarField {
                minimum: Some(0.0),
                ..ScalarField::new("a", HumanScalarType::String)
            }],
            ..spec()
        };
        let inverted = HumanTaskSpec {
            form: vec![ScalarField {
                minimum: Some(5.0),
                maximum: Some(1.0),
                ..ScalarField::new("a", HumanScalarType::Integer)
            }],
            ..spec()
        };

        // Act
        let non_numeric_result = non_numeric.validate();
        let inverted_result = inverted.validate();

        // Assert
        assert!(non_numeric_result.is_err());
        assert!(inverted_result.is_err());
    }

    #[test]
    fn a_pattern_is_only_valid_on_a_string_field() {
        // Arrange
        let spec = HumanTaskSpec {
            form: vec![ScalarField {
                pattern: Some("^a$".into()),
                ..ScalarField::new("a", HumanScalarType::Integer)
            }],
            ..spec()
        };

        // Act
        let result = spec.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn a_default_that_does_not_match_the_declared_type_is_rejected() {
        // Arrange
        let spec = HumanTaskSpec {
            form: vec![ScalarField {
                default_value: Some(json!("x")),
                ..ScalarField::new("a", HumanScalarType::Integer)
            }],
            ..spec()
        };

        // Act
        let result = spec.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn a_task_id_must_be_trimmed_bounded_and_literal() {
        // Arrange
        let blank = HumanTaskSpec {
            task_id: "  ".into(),
            ..spec()
        };
        let oversized = HumanTaskSpec {
            task_id: "x".repeat(MAX_TASK_ID_BYTES + 1),
            ..spec()
        };
        let reference = HumanTaskSpec {
            task_id: "@event.id".into(),
            ..spec()
        };
        let interpolated = HumanTaskSpec {
            task_id: "task-${id}".into(),
            ..spec()
        };

        // Act
        let results = [
            blank.validate(),
            oversized.validate(),
            reference.validate(),
            interpolated.validate(),
        ];

        // Assert
        assert!(results.iter().all(Result::is_err));
    }

    #[test]
    fn a_title_is_required_and_the_form_is_bounded() {
        // Arrange
        let untitled = HumanTaskSpec {
            title: "  ".into(),
            ..spec()
        };
        let oversized = HumanTaskSpec {
            form: (0..=MAX_FORM_FIELDS)
                .map(|index| ScalarField::new(format!("f{index}"), HumanScalarType::String))
                .collect(),
            ..spec()
        };

        // Act
        let title_result = untitled.validate();
        let form_result = oversized.validate();

        // Assert
        assert!(title_result.is_err());
        assert!(form_result.is_err());
    }

    #[test]
    fn a_duplicated_form_field_is_rejected() {
        // Arrange
        let spec = HumanTaskSpec {
            form: vec![
                ScalarField::new("a", HumanScalarType::String),
                ScalarField::new("a", HumanScalarType::String),
            ],
            ..spec()
        };

        // Act
        let result = spec.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn a_reminder_interval_must_be_positive() {
        // Arrange
        let spec = HumanTaskSpec {
            reminder: Some(ReminderPolicy {
                every: Duration::from_secs(0),
                max_reminders: 1,
            }),
            ..spec()
        };

        // Act
        let result = spec.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn the_form_schema_lists_the_required_fields_and_forbids_extras() {
        // Arrange
        let spec = spec();

        // Act
        let schema = spec.form_schema();

        // Assert
        assert_eq!(schema["type"], json!("object"));
        assert_eq!(schema["additionalProperties"], json!(false));
        assert_eq!(schema["required"], json!(["approved"]));
        assert!(schema["properties"]["risk"]["enum"].is_array());
    }

    #[test]
    fn the_form_fingerprint_changes_with_the_form() {
        // Arrange
        let spec = spec();
        let other = HumanTaskSpec {
            form: vec![ScalarField::new("only", HumanScalarType::String)],
            ..spec.clone()
        };

        // Act
        let fingerprint = spec.form_fingerprint();

        // Assert
        assert_eq!(fingerprint, spec.form_fingerprint());
        assert_ne!(fingerprint, other.form_fingerprint());
    }

    #[test]
    fn a_field_is_looked_up_by_name() {
        // Arrange
        let spec = spec();

        // Act
        let found = spec.field("approved");
        let missing = spec.field("nope");

        // Assert
        assert!(found.is_some());
        assert!(missing.is_none());
    }

    #[test]
    fn the_deadline_is_projected_from_the_start_time() {
        // Arrange
        let bounded = HumanTaskSpec {
            deadline: Some(Duration::from_secs(30)),
            ..spec()
        };
        let open = spec();

        // Act
        let deadline = bounded.deadline_at(at(0));
        let none = open.deadline_at(at(0));

        // Assert
        assert_eq!(deadline, Some(at(30)));
        assert_eq!(none, None);
    }

    #[test]
    fn an_input_that_is_not_an_object_or_declares_an_unknown_field_is_rejected() {
        // Arrange
        let spec = spec();

        // Act
        let not_an_object = spec.canonicalize_input(&json!(1));
        let unknown_field = spec.canonicalize_input(&json!({"nope": 1}));

        // Assert
        assert!(matches!(
            not_an_object,
            Err(CoreError::HumanTaskInputInvalid { ref rule, .. }) if rule == "type"
        ));
        assert!(matches!(
            unknown_field,
            Err(CoreError::HumanTaskInputInvalid { ref rule, .. })
                if rule == "additionalProperties"
        ));
    }

    #[test]
    fn a_valid_input_is_canonicalized_with_its_defaults() {
        // Arrange
        let spec = spec();

        // Act
        let canonical = spec
            .canonicalize_input(&json!({"approved": true}))
            .expect("canonicalizes");

        // Assert
        assert_eq!(canonical["approved"], json!(true));
        assert_eq!(canonical["amount"], json!(0));
        assert_eq!(canonical["risk"], json!("low"));
    }

    #[test]
    fn an_input_that_breaks_a_field_rule_reports_the_pointer_and_the_rule() {
        // Arrange
        let spec = spec();

        // Act
        let result = spec.canonicalize_input(&json!({"approved": true, "amount": 5000}));

        // Assert
        assert!(matches!(
            result,
            Err(CoreError::HumanTaskInputInvalid { ref pointer, .. }) if pointer.contains("amount")
        ));
    }

    #[test]
    fn a_principal_reference_digests_its_subject_and_carries_its_labels() {
        // Arrange
        let subject = "user-1";

        // Act
        let principal = PrincipalRef::from_subject(subject)
            .with_label("Ana")
            .with_audience("web");

        // Assert
        assert!(principal.matches_subject(subject));
        assert!(!principal.matches_subject("user-2"));
        assert_eq!(principal.label.as_deref(), Some("Ana"));
        assert_eq!(principal.audience.as_deref(), Some("web"));
    }

    #[test]
    fn the_expire_and_cancel_policies_default_to_failing_the_workflow() {
        // Arrange
        let expire = ExpirePolicy::default();
        let cancel = CancelPolicy::default();

        // Act
        let expire_encoded = serde_json::to_value(expire).expect("serialize");
        let cancel_encoded = serde_json::to_value(cancel).expect("serialize");

        // Assert
        assert_eq!(expire, ExpirePolicy::Fail);
        assert_eq!(cancel, CancelPolicy::Fail);
        assert_eq!(expire_encoded, json!("fail"));
        assert_eq!(cancel_encoded, json!("fail"));
    }

    #[test]
    fn the_principal_selector_round_trips_through_its_tagged_json_form() {
        // Arrange
        let selectors = [
            PrincipalSelector::Subject {
                subject: "user".into(),
            },
            PrincipalSelector::Role {
                role: "admin".into(),
            },
            PrincipalSelector::Group {
                group: "ops".into(),
            },
        ];

        // Act
        let round_tripped: Vec<PrincipalSelector> = selectors
            .iter()
            .map(|selector| {
                let encoded = serde_json::to_value(selector).expect("serialize");
                serde_json::from_value(encoded).expect("decode")
            })
            .collect();

        // Assert
        assert_eq!(round_tripped, selectors.to_vec());
    }

    #[test]
    fn descriptive_metadata_does_not_change_the_form_fingerprint() {
        // Arrange
        let base = spec();
        let mut renamed = base.clone();
        renamed.title = "Another title".into();

        // Act
        renamed.description = Some("another description".into());

        // Assert
        assert_eq!(base.form_fingerprint(), renamed.form_fingerprint());

        let mut widened = base.clone();
        widened.form[1].maximum = Some(2000.0);
        assert_ne!(
            base.form_fingerprint(),
            widened.form_fingerprint(),
            "the effective schema is part of identity"
        );
    }

    #[test]
    fn canonical_input_applies_defaults_and_coerces_declared_types() {
        // Arrange
        let canonical = spec()
            .canonicalize_input(&json!({"approved": "true", "amount": "42"}))
            // Act
            .expect("the input is normalized");

        // Assert
        assert_eq!(
            canonical,
            json!({"amount": 42, "approved": true, "note": "", "risk": "low"})
        );
    }

    #[test]
    fn canonical_input_is_independent_of_key_order() {
        // Arrange
        let left = spec()
            .canonicalize_input(&json!({"approved": true, "amount": 7}))
            .unwrap();
        let right = spec()
            .canonicalize_input(&json!({"amount": 7, "approved": true}))
            // Act
            .unwrap();

        // Assert
        assert_eq!(left, right);
    }

    #[test]
    fn canonical_input_rejects_unknown_fields_types_and_ranges() {
        // Arrange
        let spec = spec();
        let inputs = [
            json!({"approved": true, "surprise": 1}),
            json!({"approved": "maybe"}),
            json!({"approved": true, "amount": 5000}),
            json!({"approved": true, "risk": "extreme"}),
            json!({}),
        ];

        // Act
        let rules = inputs
            .each_ref()
            .map(|input| format!("{:?}", spec.canonicalize_input(input).expect_err("invalid")));

        // Assert
        assert_eq!(
            rules.each_ref().map(|rule| rule.contains("rule:")),
            [true; 5],
            "{rules:?}"
        );
        assert!(rules[0].contains("additionalProperties"));
        assert!(rules[1].contains("type"));
        assert!(rules[2].contains("maximum"));
        assert!(rules[3].contains("enum"));
        assert!(rules[4].contains("required"));
    }

    #[test]
    fn input_errors_never_carry_the_offending_value() {
        // Arrange
        let secret = "4111-1111-1111-1111";
        let error = spec()
            .canonicalize_input(&json!({"approved": true, "amount": secret}))
            // Act
            .expect_err("a non-numeric string is not a valid amount");

        // Assert
        assert!(
            !error.to_string().contains(secret),
            "the message must not leak the rejected value: {error}"
        );
    }

    #[test]
    fn an_equivalent_completion_is_idempotent_and_a_different_one_conflicts() {
        // Arrange
        let mut task = task();
        let input = spec()
            .canonicalize_input(&json!({"approved": true, "amount": 10}))
            .unwrap();

        // Act
        let first = task.complete(input.clone(), None, at(1)).unwrap();

        // Assert
        assert!(!first.duplicate);
        assert_eq!(first.waiters.len(), 0);

        let repeat = task.complete(input, None, at(2)).unwrap();
        assert!(repeat.duplicate);
        assert_eq!(repeat.digest, first.digest);

        let other = spec()
            .canonicalize_input(&json!({"approved": false, "amount": 10}))
            .unwrap();
        assert_eq!(
            task.complete(other, None, at(3)),
            Err(CoreError::HumanTaskAlreadyCompleted)
        );
        assert_eq!(task.completion_digest(), Some(first.digest.as_str()));
    }

    #[test]
    fn a_contradictory_transition_after_a_terminal_state_does_not_mutate_it() {
        // Arrange
        let mut task = task();
        task.expire(at(1)).unwrap();
        let before = task.clone();

        let input = spec()
            .canonicalize_input(&json!({"approved": true}))
            // Act
            .unwrap();

        // Assert
        assert_eq!(
            task.complete(input, None, at(2)),
            Err(CoreError::HumanTaskExpired)
        );
        assert_eq!(task.state, before.state);

        let repeat = task.expire(at(3)).unwrap();
        assert!(repeat.duplicate, "expiring again is idempotent");
    }

    #[test]
    fn cancelling_twice_with_the_same_reason_is_idempotent() {
        // Arrange
        let mut task = task();

        // Act
        let first = task.cancel("supersedida", at(1)).expect("cancels");
        let repeated = task.cancel("supersedida", at(2)).expect("idempotent");
        let conflicting = task.cancel("another reason", at(3));

        // Assert
        assert!(!first.duplicate);
        assert!(repeated.duplicate);
        assert_eq!(conflicting, Err(CoreError::HumanTaskAlreadyCompleted));
    }

    #[test]
    fn a_terminal_transition_hands_the_waiters_to_the_wake_outbox() {
        // Arrange
        let mut task = task();
        let waiter = Waiter {
            execution: execution(),
            invocation_id: "invocation-1".into(),
            node: "Approve".into(),
            ..Waiter::default()
        };

        // Act
        task.add_waiter(waiter, at(0)).unwrap();

        // Assert
        assert_eq!(task.state.waiters().len(), 1);

        let receipt = task
            .complete(json!({"approved": true}), None, at(1))
            .unwrap();
        assert_eq!(receipt.waiters.len(), 1);
        assert_eq!(task.pending_wake_count(), 1);
        assert_eq!(task.take_pending_wakes().len(), 1);
        assert_eq!(task.pending_wake_count(), 0);
    }

    #[test]
    fn creation_is_idempotent_by_task_id() {
        // Arrange
        let mut tasks = HumanTasks::default();
        let (first, created) = tasks
            .create(
                execution(),
                "Approve",
                &spec(),
                at(0),
                DEFAULT_MAX_HUMAN_TASKS,
            )
            // Act
            .unwrap();

        // Assert
        assert!(created);
        let (second, created) = tasks
            .create(
                execution(),
                "Approve",
                &spec(),
                at(5),
                DEFAULT_MAX_HUMAN_TASKS,
            )
            .unwrap();
        assert!(!created, "replay must not open a second task");
        assert_eq!(first.created_at, second.created_at);
        assert_eq!(tasks.len(), 1);
    }

    #[test]
    fn a_deadline_expires_without_any_live_process() {
        // Arrange
        let spec = HumanTaskSpec {
            deadline: Some(Duration::from_secs(30)),
            ..spec()
        };
        let mut tasks = HumanTasks::default();
        tasks
            .create(
                execution(),
                "Approve",
                &spec,
                at(0),
                DEFAULT_MAX_HUMAN_TASKS,
            )
            // Act
            .unwrap();

        // Assert
        assert!(tasks.expire_due(at(10)).is_empty(), "not due yet");

        let due = tasks.expire_due(at(59));
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].0, "approve-refund");
        assert_eq!(tasks.awaiting_count(), 0);
    }

    #[test]
    fn the_view_exposes_metadata_without_form_values() {
        // Arrange
        let mut task = task();
        let secret = "iban-secret";
        task.complete(json!({"note": secret}), None, at(1)).unwrap();
        let view = task.view();

        // Act
        let projected = serde_json::to_string(&view).unwrap();

        // Assert
        assert!(
            !projected.contains(secret),
            "the administrative projection must not return form values: {projected}"
        );
        assert_eq!(view.state, "succeeded");
    }

    #[test]
    fn the_view_carries_everything_the_inbox_needs_to_render_the_form() {
        // Arrange
        let task = task();

        // Act
        let view = task.view();

        // Assert
        assert_eq!(view.title, "Aprobar reembolso");
        assert_eq!(view.form_fingerprint, spec().form_fingerprint());

        let properties = view.form_schema["properties"]
            .as_object()
            .expect("the schema declares its properties");
        assert_eq!(properties.len(), 4);
        assert_eq!(properties["approved"]["type"], json!("boolean"));
        assert_eq!(properties["amount"]["maximum"], json!(1000.0));
        assert_eq!(properties["risk"]["enum"], json!(["low", "high"]));
        assert_eq!(view.form_schema["additionalProperties"], json!(false));
        assert_eq!(view.form_schema["required"], json!(["approved"]));
    }

    #[test]
    fn the_frozen_spec_survives_a_later_definition_change() {
        // Arrange
        let task = task();
        let mut widened = spec();

        // Act
        widened.form[1].maximum = Some(5000.0);

        // Assert
        assert_ne!(task.form_fingerprint, widened.form_fingerprint());
        assert_eq!(
            task.view().form_schema["properties"]["amount"]["maximum"],
            json!(1000.0),
            "the open task still shows the form it was created with"
        );
    }

    #[test]
    fn a_principal_reference_never_stores_the_raw_subject() {
        // Arrange
        let principal = PrincipalRef::from_subject("user@example.com").with_label("u-42");

        // Act
        let encoded = serde_json::to_string(&principal).unwrap();

        // Assert
        assert!(!encoded.contains("user@example.com"));
        assert!(principal.matches_subject("user@example.com"));
        assert!(!principal.matches_subject("other@example.com"));
    }

    #[test]
    fn an_invalid_form_is_rejected_at_authoring_time() {
        // Arrange
        let cases = [
            HumanTaskSpec {
                task_id: "@node.Foo.output.id".into(),
                ..spec()
            },
            HumanTaskSpec {
                title: "  ".into(),
                ..spec()
            },
            HumanTaskSpec {
                form: vec![ScalarField::new("risk", HumanScalarType::Enum)],
                ..spec()
            },
            HumanTaskSpec {
                form: vec![ScalarField {
                    pattern: Some("[".into()),
                    ..ScalarField::new("code", HumanScalarType::String)
                }],
                ..spec()
            },
            HumanTaskSpec {
                form: vec![
                    ScalarField::new("dup", HumanScalarType::String),
                    ScalarField::new("dup", HumanScalarType::String),
                ],
                ..spec()
            },
        ];

        // Act
        for case in cases {
            assert!(
                case.validate().is_err(),
                "this spec should be rejected: {case:?}"
            );
        }

        // Assert
        assert!(spec().validate().is_ok());
    }

    #[test]
    fn redacted_fields_are_reported_for_the_runtime_redactor() {
        // Arrange
        let spec = spec();

        // Act
        let redacted = spec.redacted_fields();

        // Assert
        assert_eq!(redacted, vec!["note".to_string()]);
    }

    #[test]
    fn the_durable_record_survives_a_json_round_trip() {
        // Arrange
        let mut task = task();
        task.complete(json!({"approved": true}), None, at(1))
            .unwrap();
        let encoded = serde_json::to_vec(&task).unwrap();

        // Act
        let decoded: HumanTaskRef = serde_json::from_slice(&encoded).unwrap();

        // Assert
        assert_eq!(decoded, task);
    }
}
