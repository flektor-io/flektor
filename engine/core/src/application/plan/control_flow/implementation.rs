use std::collections::BTreeSet;
use std::time::Duration;

use crate::contracts::ports::{
    STREAM_MAX_CONFIGURATION_BYTES, StreamEndpoint, StreamLimits, StreamMode,
};
use crate::domain::node::{NodeDefinition, Operation};
use crate::domain::state::{
    CancelPolicy, ExpirePolicy, HumanScalarType, HumanTaskMode, HumanTaskSpec, HumanTaskStep,
    PrincipalSelector, RejectPolicy, ReminderPolicy, ScalarField,
};
use crate::plan::control_flow::types::{
    BatchAggregation, BatchFailurePolicy, BatchPlan, ContinueAsNewPlan, ControlPlan,
    ControlPlanError, ForEachAggregate, ForEachAggregateMode, ForEachAggregateSource,
    ForEachErrorMode, ForEachPlan, HumanTaskPlan, LockMode, LockPlan, MAX_FOR_EACH_CONCURRENCY,
    MAX_WHILE_ITERATIONS, MatchCasePlan, MatchDefaultPlan, MatchPlan, PromiseCombinatorMode,
    PromiseCombinatorSpec, PromiseMode, PromisePlan, PublishEventPlan, SignalConflict, SignalPlan,
    StreamPlan, TryPlan, WaitCallbackPlan, WhileLimit, WhilePlan,
};
use serde_json::Value;

pub struct ControlPlanCompiler;

impl ControlPlanCompiler {
    pub fn compile(node: &NodeDefinition) -> Result<ControlPlan, ControlPlanError> {
        let input = &node.input;
        match node.operation {
            Operation::Lock => Self::compile_lock(input).map(ControlPlan::Lock),
            Operation::Signal => Self::compile_signal(input).map(ControlPlan::Signal),
            Operation::Promise => Self::compile_promise(input).map(ControlPlan::Promise),
            Operation::ForEach => Self::compile_for_each(input).map(ControlPlan::ForEach),
            Operation::While => Self::compile_while(input).map(ControlPlan::While),
            Operation::Try => Self::compile_try(input).map(ControlPlan::Try),
            Operation::ContinueAsNew => {
                Self::compile_continue_as_new(input).map(ControlPlan::ContinueAsNew)
            }
            Operation::HumanTask => Self::compile_human_task(input).map(ControlPlan::HumanTask),
            Operation::Match => Self::compile_match(input).map(ControlPlan::Match),
            Operation::Batch => Self::compile_batch(input).map(ControlPlan::Batch),
            Operation::WaitCallback => {
                Self::compile_wait_callback(input).map(ControlPlan::WaitCallback)
            }
            Operation::PublishEvent => {
                Self::compile_publish_event(input).map(ControlPlan::PublishEvent)
            }
            Operation::Stream => Self::compile_stream(input).map(ControlPlan::Stream),
            _ => Err(ControlPlanError::NotControlNode),
        }
    }

    fn compile_stream(
        input: &serde_json::Map<String, Value>,
    ) -> Result<StreamPlan, ControlPlanError> {
        if serde_json::to_vec(input)
            .map_or(true, |value| value.len() > STREAM_MAX_CONFIGURATION_BYTES)
        {
            return Err(ControlPlanError::InvalidValue("configuration"));
        }
        let mode = match input.get("mode").and_then(Value::as_str) {
            Some("finite") => StreamMode::Finite,
            Some("continuous") => StreamMode::Continuous,
            _ => return Err(ControlPlanError::InvalidValue("mode")),
        };
        let source = input
            .get("source")
            .cloned()
            .ok_or(ControlPlanError::Missing("source"))
            .and_then(|value| {
                serde_json::from_value::<StreamEndpoint>(value)
                    .map_err(|_| ControlPlanError::InvalidType("source"))
            })?;
        source
            .validate()
            .map_err(|_| ControlPlanError::InvalidValue("source"))?;
        let destination = input
            .get("destination")
            .cloned()
            .ok_or(ControlPlanError::Missing("destination"))
            .and_then(|value| {
                serde_json::from_value::<StreamEndpoint>(value)
                    .map_err(|_| ControlPlanError::InvalidType("destination"))
            })?;
        destination
            .validate()
            .map_err(|_| ControlPlanError::InvalidValue("destination"))?;
        let limits = input
            .get("limits")
            .cloned()
            .map(serde_json::from_value::<StreamLimits>)
            .transpose()
            .map_err(|_| ControlPlanError::InvalidType("limits"))?
            .unwrap_or_default();
        limits
            .validate()
            .map_err(|_| ControlPlanError::InvalidValue("limits"))?;
        let body = input
            .get("body")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if body.len() > 64 {
            return Err(ControlPlanError::InvalidValue("body"));
        }
        for step in &body {
            let node: NodeDefinition = serde_json::from_value(step.clone())
                .map_err(|_| ControlPlanError::InvalidType("body"))?;
            if node.operation.is_control_node() {
                return Err(ControlPlanError::InvalidValue("body.control"));
            }
        }
        Ok(StreamPlan {
            mode,
            source,
            destination,
            limits,
            body,
        })
    }

    fn compile_match(
        input: &serde_json::Map<String, Value>,
    ) -> Result<MatchPlan, ControlPlanError> {
        let selector = input.get("selector").cloned();
        let raw_cases = input
            .get("cases")
            .and_then(Value::as_array)
            .ok_or(ControlPlanError::Missing("cases"))?;
        if raw_cases.is_empty() {
            return Err(ControlPlanError::InvalidValue("cases"));
        }
        let mut ids = BTreeSet::new();
        let mut cases = Vec::with_capacity(raw_cases.len());
        for raw in raw_cases {
            let case = raw
                .as_object()
                .ok_or(ControlPlanError::InvalidType("cases"))?;
            let id = Self::required_string(case, "id")?;
            if !ids.insert(id.clone()) {
                return Err(ControlPlanError::InvalidValue("cases.id"));
            }
            let when = case.get("when").cloned();
            let equals = case.get("equals").cloned();
            if when.is_some() == equals.is_some() {
                return Err(ControlPlanError::InvalidValue("cases.when"));
            }
            if equals.is_some() && selector.is_none() {
                return Err(ControlPlanError::Missing("selector"));
            }
            cases.push(MatchCasePlan {
                id,
                when,
                equals,
                branch: Self::required_string(case, "branch")?,
            });
        }
        let default = match input.get("default") {
            None | Some(Value::Null) => None,
            Some(Value::Object(value)) => {
                let id = Self::required_string(value, "id")?;
                if !ids.insert(id.clone()) {
                    return Err(ControlPlanError::InvalidValue("default.id"));
                }
                Some(MatchDefaultPlan {
                    id,
                    branch: Self::required_string(value, "branch")?,
                })
            }
            Some(_) => return Err(ControlPlanError::InvalidType("default")),
        };
        Ok(MatchPlan {
            selector,
            cases,
            default,
        })
    }

    fn compile_batch(
        input: &serde_json::Map<String, Value>,
    ) -> Result<BatchPlan, ControlPlanError> {
        let batch_size = input
            .get("batch_size")
            .and_then(Value::as_u64)
            .ok_or(ControlPlanError::Missing("batch_size"))?;
        if !(1..=10_000).contains(&batch_size) {
            return Err(ControlPlanError::InvalidValue("batch_size"));
        }
        let max_concurrency = input
            .get("max_concurrency")
            .and_then(Value::as_u64)
            .ok_or(ControlPlanError::Missing("max_concurrency"))?;
        if !(1..=MAX_FOR_EACH_CONCURRENCY).contains(&max_concurrency) {
            return Err(ControlPlanError::InvalidValue("max_concurrency"));
        }
        let items = input
            .get("items")
            .cloned()
            .ok_or(ControlPlanError::Missing("items"))?;
        let body = input
            .get("body")
            .and_then(Value::as_array)
            .ok_or(ControlPlanError::Missing("body"))?
            .clone();
        for raw in &body {
            let node: NodeDefinition = serde_json::from_value(raw.clone())
                .map_err(|_| ControlPlanError::InvalidType("body"))?;
            if matches!(node.operation, Operation::Batch) {
                return Err(ControlPlanError::NestedBatch);
            }
        }
        let failure_policy = match input
            .get("failure_policy")
            .and_then(Value::as_str)
            .unwrap_or("fail_fast")
        {
            "fail_fast" => BatchFailurePolicy::FailFast,
            "collect" => BatchFailurePolicy::Collect,
            _ => return Err(ControlPlanError::InvalidValue("failure_policy")),
        };
        let aggregation = match input
            .get("aggregation")
            .and_then(Value::as_str)
            .unwrap_or("ordered_results")
        {
            "ordered_results" => BatchAggregation::OrderedResults,
            "none" => BatchAggregation::None,
            _ => return Err(ControlPlanError::InvalidValue("aggregation")),
        };
        Ok(BatchPlan {
            items,
            batch_size,
            max_concurrency,
            failure_policy,
            aggregation,
            body,
        })
    }

    fn compile_wait_callback(
        input: &serde_json::Map<String, Value>,
    ) -> Result<WaitCallbackPlan, ControlPlanError> {
        let timeout_ms = Self::optional_duration(input, "timeoutMs")?
            .ok_or(ControlPlanError::Missing("timeoutMs"))?;
        let payload_schema = match input.get("payload_schema") {
            None | Some(Value::Null) => None,
            Some(value) => Some(
                value
                    .as_str()
                    .filter(|value| !value.trim().is_empty())
                    .ok_or(ControlPlanError::InvalidType("payload_schema"))?
                    .to_owned(),
            ),
        };
        let result_path = match input.get("result_path") {
            None | Some(Value::Null) => None,
            Some(value) => {
                let path = value
                    .as_str()
                    .filter(|value| value.starts_with("$."))
                    .ok_or(ControlPlanError::InvalidValue("result_path"))?;
                Some(path.to_owned())
            }
        };
        Ok(WaitCallbackPlan {
            timeout_ms,
            payload_schema,
            result_path,
        })
    }

    fn compile_publish_event(
        input: &serde_json::Map<String, Value>,
    ) -> Result<PublishEventPlan, ControlPlanError> {
        let destination = Self::required_string(input, "destination")?;
        let event_type = Self::required_string(input, "type")?;
        let payload = input
            .get("payload")
            .cloned()
            .ok_or(ControlPlanError::Missing("payload"))?;
        let key = input.get("key").cloned();
        let headers = match input.get("headers") {
            None => serde_json::Map::new(),
            Some(Value::Object(headers)) => {
                if headers
                    .keys()
                    .any(|key| !matches!(key.as_str(), "source" | "subject" | "correlationid"))
                {
                    return Err(ControlPlanError::InvalidValue("headers"));
                }
                headers.clone()
            }
            Some(_) => return Err(ControlPlanError::InvalidType("headers")),
        };
        let idempotency = input
            .get("idempotency")
            .and_then(Value::as_str)
            .unwrap_or("auto");
        if idempotency != "auto" {
            return Err(ControlPlanError::InvalidValue("idempotency"));
        }
        Ok(PublishEventPlan {
            destination,
            event_type,
            payload,
            key,
            headers,
            idempotency: idempotency.to_owned(),
        })
    }

    fn compile_human_task(
        input: &serde_json::Map<String, Value>,
    ) -> Result<HumanTaskPlan, ControlPlanError> {
        let form = match input.get("form") {
            None => Vec::new(),
            Some(Value::Array(items)) => items
                .iter()
                .map(Self::compile_form_field)
                .collect::<Result<Vec<_>, _>>()?,
            Some(_) => return Err(ControlPlanError::InvalidType("form")),
        };
        let spec = HumanTaskSpec {
            task_id: Self::required_string(input, "task_id")?,
            title: Self::required_string(input, "title")?,
            description: Self::optional_string(input, "description")?,
            form,
            assignee: Self::compile_assignee(input.get("assignee"))?,
            deadline: Self::optional_duration(input, "timeoutMs")?.map(Duration::from_millis),
            reminder: Self::compile_reminder(input.get("reminder"))?,
            on_expire: match Self::optional_string(input, "on_expire")?.as_deref() {
                None | Some("fail") => ExpirePolicy::Fail,
                Some("continue") => ExpirePolicy::Continue,
                Some(_) => return Err(ControlPlanError::InvalidValue("on_expire")),
            },
            on_cancel: match Self::optional_string(input, "on_cancel")?.as_deref() {
                None | Some("fail") => CancelPolicy::Fail,
                Some("continue") => CancelPolicy::Continue,
                Some(_) => return Err(ControlPlanError::InvalidValue("on_cancel")),
            },
            mode: match Self::optional_string(input, "mode")?.as_deref() {
                None | Some("pre") => HumanTaskMode::Pre,
                Some("post") => HumanTaskMode::Post,
                Some(_) => return Err(ControlPlanError::InvalidValue("mode")),
            },
            step: match input.get("step") {
                None | Some(Value::Null) => None,
                Some(Value::Object(step)) => Some(HumanTaskStep {
                    node_id: Self::required_string(step, "node_id")?,
                }),
                Some(_) => return Err(ControlPlanError::InvalidType("step")),
            },
            on_reject: match Self::optional_string(input, "on_reject")?.as_deref() {
                None | Some("compensate") => RejectPolicy::Compensate,
                Some("skip") => RejectPolicy::Skip,
                Some(_) => return Err(ControlPlanError::InvalidValue("on_reject")),
            },
            held_result: None,
        };
        spec.validate()
            .map_err(|error| ControlPlanError::InvalidHumanTask(error.to_string()))?;
        Ok(HumanTaskPlan { spec })
    }

    fn compile_form_field(raw: &Value) -> Result<ScalarField, ControlPlanError> {
        let field = raw
            .as_object()
            .ok_or(ControlPlanError::InvalidType("form"))?;
        let name = Self::required_string(field, "name")?;
        let field_type = match field.get("type").and_then(Value::as_str) {
            None | Some("string") => HumanScalarType::String,
            Some("boolean") => HumanScalarType::Boolean,
            Some("integer") => HumanScalarType::Integer,
            Some("number") => HumanScalarType::Number,
            Some("enum") => HumanScalarType::Enum,
            Some(_) => return Err(ControlPlanError::InvalidValue("form.type")),
        };
        let enum_values = match field.get("enum") {
            None => Vec::new(),
            Some(Value::Array(items)) => items
                .iter()
                .map(|item| {
                    item.as_str()
                        .map(str::to_owned)
                        .ok_or(ControlPlanError::InvalidType("form.enum"))
                })
                .collect::<Result<Vec<_>, _>>()?,
            Some(_) => return Err(ControlPlanError::InvalidType("form.enum")),
        };
        Ok(ScalarField {
            name,
            field_type,
            title: Self::optional_string(field, "title")?,
            description: Self::optional_string(field, "description")?,
            default_value: field.get("default").cloned(),
            enum_values,
            minimum: Self::optional_number(field, "minimum")?,
            maximum: Self::optional_number(field, "maximum")?,
            pattern: Self::optional_string(field, "pattern")?,
            redacted: field
                .get("redacted")
                .map(|value| {
                    value
                        .as_bool()
                        .ok_or(ControlPlanError::InvalidType("form.redacted"))
                })
                .transpose()?
                .unwrap_or(false),
        })
    }

    fn compile_assignee(
        raw: Option<&Value>,
    ) -> Result<Option<PrincipalSelector>, ControlPlanError> {
        let Some(raw) = raw else {
            return Ok(None);
        };
        let assignee = raw
            .as_object()
            .ok_or(ControlPlanError::InvalidType("assignee"))?;
        let selector = match assignee.get("kind").and_then(Value::as_str) {
            Some("subject") => PrincipalSelector::Subject {
                subject: Self::required_string(assignee, "subject")?,
            },
            Some("role") => PrincipalSelector::Role {
                role: Self::required_string(assignee, "role")?,
            },
            Some("group") => PrincipalSelector::Group {
                group: Self::required_string(assignee, "group")?,
            },
            _ => return Err(ControlPlanError::InvalidValue("assignee")),
        };
        Ok(Some(selector))
    }

    fn compile_reminder(raw: Option<&Value>) -> Result<Option<ReminderPolicy>, ControlPlanError> {
        let Some(raw) = raw else {
            return Ok(None);
        };
        let reminder = raw
            .as_object()
            .ok_or(ControlPlanError::InvalidType("reminder"))?;
        let every = Self::optional_duration(reminder, "every")?
            .ok_or(ControlPlanError::Missing("reminder.every"))?;
        let max_reminders = reminder
            .get("max_reminders")
            .map(|value| {
                value
                    .as_u64()
                    .ok_or(ControlPlanError::InvalidType("reminder.max_reminders"))
            })
            .transpose()?
            .unwrap_or(0);
        Ok(Some(ReminderPolicy {
            every: Duration::from_millis(every),
            max_reminders: max_reminders.min(u32::MAX as u64) as u32,
        }))
    }

    fn optional_string(
        input: &serde_json::Map<String, Value>,
        key: &'static str,
    ) -> Result<Option<String>, ControlPlanError> {
        match input.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(value)) => Ok(Some(value.clone())),
            Some(_) => Err(ControlPlanError::InvalidType(key)),
        }
    }

    fn optional_number(
        input: &serde_json::Map<String, Value>,
        key: &'static str,
    ) -> Result<Option<f64>, ControlPlanError> {
        match input.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Number(value)) => value
                .as_f64()
                .ok_or(ControlPlanError::InvalidValue(key))
                .map(Some),
            Some(_) => Err(ControlPlanError::InvalidType(key)),
        }
    }

    fn compile_lock(input: &serde_json::Map<String, Value>) -> Result<LockPlan, ControlPlanError> {
        Ok(LockPlan {
            key: Self::required_string(input, "key")?,
            mode: match input
                .get("mode")
                .and_then(Value::as_str)
                .unwrap_or("acquire")
            {
                "acquire" => LockMode::Acquire,
                "release" => LockMode::Release,
                _ => return Err(ControlPlanError::InvalidValue("mode")),
            },
            ttl_ms: Self::optional_duration(input, "ttl")?,
            wait_ms: Self::optional_duration(input, "wait")?,
            expected_revision: input
                .get("expected_revision")
                .map(|value| {
                    value
                        .as_i64()
                        .ok_or(ControlPlanError::InvalidType("expected_revision"))
                })
                .transpose()?,
            fencing_token: input
                .get("fencing_token")
                .map(|value| {
                    value
                        .as_u64()
                        .ok_or(ControlPlanError::InvalidType("fencing_token"))
                })
                .transpose()?,
        })
    }

    fn compile_signal(
        input: &serde_json::Map<String, Value>,
    ) -> Result<SignalPlan, ControlPlanError> {
        Ok(SignalPlan {
            target: input
                .get("target")
                .cloned()
                .ok_or(ControlPlanError::Missing("target"))?,
            name: input
                .get("signal")
                .or_else(|| input.get("key"))
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or(ControlPlanError::Missing("signal"))?,
            payload: input
                .get("payload")
                .cloned()
                .unwrap_or_else(|| Value::Object(Default::default())),
            on_conflict: match input.get("onConflict").and_then(Value::as_str) {
                Some("ignore") => SignalConflict::Ignore,
                Some("enqueue") => SignalConflict::Enqueue,
                _ => SignalConflict::Overwrite,
            },
        })
    }

    fn compile_promise(
        input: &serde_json::Map<String, Value>,
    ) -> Result<PromisePlan, ControlPlanError> {
        let mode = match Self::required_string(input, "mode")?.as_str() {
            "create" => PromiseMode::Create,
            "await" => PromiseMode::Await,
            "resolve" => PromiseMode::Resolve,
            _ => return Err(ControlPlanError::InvalidValue("mode")),
        };
        let combinator = input
            .get("combinator")
            .map(|value| {
                let mode = match value.as_str() {
                    Some("all") => PromiseCombinatorMode::All,
                    Some("any") => PromiseCombinatorMode::Any,
                    Some("race") => PromiseCombinatorMode::Race,
                    _ => return Err(ControlPlanError::InvalidValue("combinator")),
                };
                let names = input
                    .get("of")
                    .and_then(Value::as_array)
                    .ok_or(ControlPlanError::InvalidType("of"))?
                    .iter()
                    .map(|value| {
                        value
                            .as_str()
                            .map(str::to_owned)
                            .ok_or(ControlPlanError::InvalidType("of"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(PromiseCombinatorSpec { mode, names })
            })
            .transpose()?;
        match mode {
            PromiseMode::Create | PromiseMode::Await
                if input.get("name").is_none() && combinator.is_none() =>
            {
                return Err(ControlPlanError::Missing("name"));
            }
            PromiseMode::Resolve if input.get("token").and_then(Value::as_str).is_none() => {
                return Err(ControlPlanError::Missing("token"));
            }
            PromiseMode::Resolve if !input.contains_key("value") => {
                return Err(ControlPlanError::Missing("value"));
            }
            _ => {}
        }
        Ok(PromisePlan {
            mode,
            name: input.get("name").and_then(Value::as_str).map(str::to_owned),
            ttl_ms: Self::optional_duration(input, "ttl")?,
            timeout_ms: Self::optional_duration(input, "timeoutMs")?,
            combinator,
            token: input
                .get("token")
                .and_then(Value::as_str)
                .map(str::to_owned),
            value: input.get("value").cloned(),
        })
    }

    fn compile_for_each(
        input: &serde_json::Map<String, Value>,
    ) -> Result<ForEachPlan, ControlPlanError> {
        let max_concurrency = input
            .get("max_concurrency")
            .and_then(Value::as_u64)
            .ok_or(ControlPlanError::Missing("max_concurrency"))?;
        if !(1..=MAX_FOR_EACH_CONCURRENCY).contains(&max_concurrency) {
            return Err(ControlPlanError::InvalidValue("max_concurrency"));
        }
        let items = match (input.get("items"), input.get("combinations")) {
            (Some(_), Some(_)) => return Err(ControlPlanError::InvalidValue("items")),
            (Some(items), None) => items.clone(),
            (None, Some(combinations)) => Self::expand_combinations(combinations)?,
            (None, None) => return Err(ControlPlanError::Missing("items")),
        };
        let plan = ForEachPlan {
            items,
            binding: Self::required_string(input, "as")?,
            max_concurrency,
            on_error: match input
                .get("on_error")
                .and_then(Value::as_str)
                .unwrap_or("fail_fast")
            {
                "fail_fast" => ForEachErrorMode::FailFast,
                "collect" => ForEachErrorMode::Collect,
                _ => return Err(ControlPlanError::InvalidValue("on_error")),
            },
            body: input
                .get("body")
                .and_then(Value::as_array)
                .cloned()
                .ok_or(ControlPlanError::Missing("body"))?,
            aggregate: input
                .get("aggregate")
                .map(Self::compile_aggregate)
                .transpose()?,
        };
        Self::validate_nested_for_each(&plan.body, plan.max_concurrency)?;
        Ok(plan)
    }

    fn compile_while(
        input: &serde_json::Map<String, Value>,
    ) -> Result<WhilePlan, ControlPlanError> {
        let condition = input
            .get("condition")
            .cloned()
            .ok_or(ControlPlanError::Missing("condition"))?;
        if !condition.is_object() {
            return Err(ControlPlanError::InvalidType("condition"));
        }
        let limit = input
            .get("limit")
            .and_then(Value::as_u64)
            .ok_or(ControlPlanError::Missing("limit"))?;
        if !(1..=MAX_WHILE_ITERATIONS).contains(&limit) {
            return Err(ControlPlanError::InvalidValue("limit"));
        }
        let on_limit = match input
            .get("onLimit")
            .and_then(Value::as_str)
            .unwrap_or("fail")
        {
            "fail" => WhileLimit::Fail,
            "complete" => WhileLimit::Complete,
            "pause" => WhileLimit::Pause,
            _ => return Err(ControlPlanError::InvalidValue("onLimit")),
        };
        let interval_ms = input
            .get("intervalMs")
            .map(|value| {
                value
                    .as_u64()
                    .ok_or(ControlPlanError::InvalidType("intervalMs"))
            })
            .transpose()?;
        let body = input
            .get("body")
            .and_then(Value::as_array)
            .cloned()
            .ok_or(ControlPlanError::Missing("body"))?;
        Ok(WhilePlan {
            condition,
            body,
            limit,
            on_limit,
            interval_ms,
        })
    }

    fn expand_combinations(raw: &Value) -> Result<Value, ControlPlanError> {
        let combinations = raw
            .as_object()
            .ok_or(ControlPlanError::InvalidType("combinations"))?;
        let mode = combinations
            .get("mode")
            .and_then(Value::as_str)
            .ok_or(ControlPlanError::Missing("combinations.mode"))?;
        match mode {
            "cartesian" => {
                if combinations.contains_key("input") {
                    return Err(ControlPlanError::InvalidValue("combinations.input"));
                }
                let Some(dimensions) = combinations.get("dimensions").and_then(Value::as_array)
                else {
                    if Self::is_expression_value(combinations.get("dimensions")) {
                        return Ok(raw.clone());
                    }
                    return Err(ControlPlanError::Missing("combinations.dimensions"));
                };
                if dimensions.len() < 2 {
                    return Err(ControlPlanError::InvalidValue("combinations.dimensions"));
                }
                let mut dimension_values = Vec::with_capacity(dimensions.len());
                let mut branch_count = 1_u64;
                for dimension in dimensions {
                    let values = if let Some(values) = dimension.as_array() {
                        values
                    } else {
                        let raw_dimension = dimension;
                        let dimension = dimension
                            .as_object()
                            .ok_or(ControlPlanError::InvalidType("combinations.dimensions"))?;
                        if Self::is_expression_value(Some(raw_dimension)) {
                            return Ok(raw.clone());
                        }
                        if let Some(binding) = dimension.get("as") {
                            let binding = binding.as_str().ok_or(ControlPlanError::InvalidType(
                                "combinations.dimensions.as",
                            ))?;
                            if binding.trim().is_empty() {
                                return Err(ControlPlanError::InvalidValue(
                                    "combinations.dimensions.as",
                                ));
                            }
                        }
                        if Self::is_expression_value(dimension.get("items")) {
                            return Ok(raw.clone());
                        }
                        dimension
                            .get("items")
                            .and_then(Value::as_array)
                            .ok_or(ControlPlanError::Missing("combinations.dimensions.items"))?
                    };
                    branch_count = branch_count
                        .checked_mul(u64::try_from(values.len()).unwrap_or(u64::MAX))
                        .filter(|count| *count <= MAX_FOR_EACH_CONCURRENCY)
                        .ok_or(ControlPlanError::CombinationOverflow)?;
                    dimension_values.push(values);
                }
                let mut expanded = vec![Vec::new()];
                for values in dimension_values {
                    let mut next = Vec::with_capacity(
                        expanded
                            .len()
                            .saturating_mul(values.len())
                            .min(MAX_FOR_EACH_CONCURRENCY as usize),
                    );
                    for prefix in &expanded {
                        for value in values {
                            let mut tuple = prefix.clone();
                            tuple.push(value.clone());
                            next.push(tuple);
                        }
                    }
                    expanded = next;
                }
                Ok(Value::Array(
                    expanded.into_iter().map(Value::Array).collect(),
                ))
            }
            "list" => {
                if combinations.contains_key("dimensions") {
                    return Err(ControlPlanError::InvalidValue("combinations.dimensions"));
                }
                let Some(entries) = combinations.get("input").and_then(Value::as_array) else {
                    if Self::is_expression_value(combinations.get("input")) {
                        return Ok(raw.clone());
                    }
                    return Err(ControlPlanError::Missing("combinations.input"));
                };
                if entries.len() > MAX_FOR_EACH_CONCURRENCY as usize {
                    return Err(ControlPlanError::CombinationOverflow);
                }
                let mut expanded = Vec::with_capacity(entries.len());
                for entry in entries {
                    if !entry.is_array() {
                        return Err(ControlPlanError::InvalidType("combinations.input"));
                    }
                    expanded.push(entry.clone());
                }
                Ok(Value::Array(expanded))
            }
            _ => Err(ControlPlanError::InvalidValue("combinations.mode")),
        }
    }

    fn compile_aggregate(raw: &Value) -> Result<ForEachAggregate, ControlPlanError> {
        let aggregate = raw
            .as_object()
            .ok_or(ControlPlanError::InvalidType("aggregate"))?;
        let mode = match aggregate
            .get("mode")
            .and_then(Value::as_str)
            .ok_or(ControlPlanError::Missing("aggregate.mode"))?
        {
            "concat" => ForEachAggregateMode::Concat,
            "join" => ForEachAggregateMode::Join,
            "pick" => ForEachAggregateMode::Pick,
            _ => return Err(ControlPlanError::InvalidValue("aggregate.mode")),
        };
        let source = match aggregate
            .get("source")
            .and_then(Value::as_str)
            .ok_or(ControlPlanError::Missing("aggregate.source"))?
        {
            "results" => ForEachAggregateSource::Results,
            "failed" => ForEachAggregateSource::Failed,
            _ => return Err(ControlPlanError::InvalidValue("aggregate.source")),
        };
        let index = aggregate
            .get("index")
            .map(|value| {
                value
                    .as_u64()
                    .and_then(|value| usize::try_from(value).ok())
                    .ok_or(ControlPlanError::InvalidType("aggregate.index"))
            })
            .transpose()?;
        if index.is_some() && !matches!(mode, ForEachAggregateMode::Pick) {
            return Err(ControlPlanError::InvalidValue("aggregate.index"));
        }
        Ok(ForEachAggregate {
            mode,
            source,
            index,
        })
    }

    fn is_expression_value(value: Option<&Value>) -> bool {
        match value {
            Some(Value::String(value)) => value.trim_start().starts_with('@'),
            Some(Value::Object(value)) => {
                value.keys().next().is_some_and(|key| key.starts_with('$'))
            }
            _ => false,
        }
    }

    fn validate_nested_for_each(
        body: &[Value],
        parent_product: u64,
    ) -> Result<(), ControlPlanError> {
        for child in body {
            let Some(object) = child.as_object() else {
                continue;
            };
            if object.get("type").and_then(Value::as_str) != Some("for_each") {
                continue;
            }
            let input = object
                .get("input")
                .and_then(Value::as_object)
                .ok_or(ControlPlanError::InvalidType("input"))?;
            let child_plan = Self::compile_for_each(input)?;
            let product = parent_product
                .checked_mul(child_plan.max_concurrency)
                .ok_or(ControlPlanError::NestedConcurrency)?;
            if product > MAX_FOR_EACH_CONCURRENCY {
                return Err(ControlPlanError::NestedConcurrency);
            }
            Self::validate_nested_for_each(&child_plan.body, product)?;
        }
        Ok(())
    }

    fn compile_try(input: &serde_json::Map<String, Value>) -> Result<TryPlan, ControlPlanError> {
        let body = input
            .get("body")
            .and_then(Value::as_array)
            .cloned()
            .ok_or(ControlPlanError::Missing("body"))?;
        Self::validate_try_steps(&body, "body")?;
        let finally = input
            .get("finally")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        Self::validate_try_steps(&finally, "finally")?;
        Ok(TryPlan {
            body,
            compensate: input
                .get("compensate")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default(),
            finally,
        })
    }

    fn validate_try_steps(steps: &[Value], field: &'static str) -> Result<(), ControlPlanError> {
        if steps
            .iter()
            .all(|step| serde_json::from_value::<NodeDefinition>(step.clone()).is_ok())
        {
            Ok(())
        } else {
            Err(ControlPlanError::InvalidType(field))
        }
    }

    fn compile_continue_as_new(
        input: &serde_json::Map<String, Value>,
    ) -> Result<ContinueAsNewPlan, ControlPlanError> {
        let event = input
            .get("event")
            .cloned()
            .ok_or(ControlPlanError::Missing("event"))?;
        let carry_state = input
            .get("carry_state")
            .and_then(Value::as_array)
            .ok_or(ControlPlanError::Missing("carry_state"))?
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_owned)
                    .ok_or(ControlPlanError::InvalidType("carry_state"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut unique = BTreeSet::new();
        if carry_state
            .iter()
            .any(|key| key.trim().is_empty() || !unique.insert(key))
        {
            return Err(ControlPlanError::InvalidValue("carry_state"));
        }
        Ok(ContinueAsNewPlan { event, carry_state })
    }

    fn required_string(
        input: &serde_json::Map<String, Value>,
        key: &'static str,
    ) -> Result<String, ControlPlanError> {
        let value = input
            .get(key)
            .and_then(Value::as_str)
            .ok_or(ControlPlanError::Missing(key))?;
        if value.trim().is_empty() {
            return Err(ControlPlanError::InvalidValue(key));
        }
        Ok(value.to_owned())
    }

    fn optional_duration(
        input: &serde_json::Map<String, Value>,
        key: &'static str,
    ) -> Result<Option<u64>, ControlPlanError> {
        let Some(value) = input.get(key) else {
            return Ok(None);
        };
        if let Some(milliseconds) = value.as_u64() {
            return (milliseconds > 0)
                .then_some(milliseconds)
                .ok_or(ControlPlanError::InvalidValue(key))
                .map(Some);
        }
        let Some(raw) = value.as_str() else {
            return Err(ControlPlanError::InvalidType(key));
        };
        if let Some(iso) = raw.strip_prefix("PT") {
            let mut rest = iso;
            let mut total = 0u64;
            let mut last_unit = None;
            while !rest.is_empty() {
                let digit_count = rest.bytes().take_while(u8::is_ascii_digit).count();
                if digit_count == 0 || digit_count == rest.len() {
                    return Err(ControlPlanError::InvalidValue(key));
                }
                let number = rest[..digit_count]
                    .parse::<u64>()
                    .map_err(|_| ControlPlanError::InvalidValue(key))?;
                let unit = rest.as_bytes()[digit_count] as char;
                let (multiplier, order) = match unit {
                    'H' => (3_600_000, 0),
                    'M' => (60_000, 1),
                    'S' => (1, 2),
                    _ => return Err(ControlPlanError::InvalidValue(key)),
                };
                if last_unit.is_some_and(|previous| order <= previous) {
                    return Err(ControlPlanError::InvalidValue(key));
                }
                total = total
                    .checked_add(
                        number
                            .checked_mul(multiplier)
                            .ok_or(ControlPlanError::InvalidValue(key))?,
                    )
                    .ok_or(ControlPlanError::InvalidValue(key))?;
                last_unit = Some(order);
                rest = &rest[digit_count + 1..];
            }
            return (total > 0)
                .then_some(total)
                .ok_or(ControlPlanError::InvalidValue(key))
                .map(Some);
        }
        let (number, multiplier) = if let Some(number) = raw.strip_suffix("ms") {
            (number, 1)
        } else if let Some(number) = raw.strip_suffix('s') {
            (number, 1_000)
        } else if let Some(number) = raw.strip_suffix('m') {
            (number, 60_000)
        } else if let Some(number) = raw.strip_suffix('h') {
            (number, 3_600_000)
        } else {
            return Err(ControlPlanError::InvalidValue(key));
        };
        let number = number
            .trim()
            .parse::<u64>()
            .map_err(|_| ControlPlanError::InvalidValue(key))?;
        number
            .checked_mul(multiplier)
            .filter(|value| *value > 0)
            .ok_or(ControlPlanError::InvalidValue(key))
            .map(Some)
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::{STREAM_MAX_CONFIGURATION_BYTES, StreamMode};
    use crate::domain::context::ExecutionRef;
    use crate::domain::node::{ControlNode, NodeDefinition, Operation, PromiseCombinator};
    use crate::domain::state::{HumanTaskMode, RejectPolicy};
    use crate::plan::control_flow::implementation::{
        ContinueAsNewPlan, ControlPlan, ControlPlanCompiler, ControlPlanError, HumanTaskPlan,
        LockMode, LockPlan, PromiseMode, PromisePlan, SignalConflict, SignalPlan, StreamPlan,
        TryPlan, WaitCallbackPlan, WhileLimit, WhilePlan,
    };
    use serde_json::{Value, json};
    use std::time::Duration;

    fn node(node: ControlNode, input: Value) -> NodeDefinition {
        NodeDefinition {
            id: node.kind().into(),
            operation: node.into(),
            input: input.as_object().cloned().unwrap_or_default(),
            ..Default::default()
        }
    }

    #[test]
    fn stream_control_compiles_versioned_endpoints_and_bounded_processing_steps() {
        // Arrange
        let valid = node(
            ControlNode::Stream,
            json!({
                "mode": "continuous",
                "source": {
                    "schemaVersion": 1,
                    "provider": "source-v1",
                    "configuration": {"subscription": "orders"}
                },
                "destination": {
                    "schemaVersion": 1,
                    "provider": "destination-v1",
                    "configuration": {}
                },
                "body": [{"id": "transform", "operation": "core.mapping", "input": {"payloadReference": "@item.payloadReference"}}]
            }),
        );
        let nested = node(
            ControlNode::Stream,
            json!({
                "mode": "finite",
                "source": {"schemaVersion": 1, "provider": "source-v1"},
                "destination": {"schemaVersion": 1, "provider": "destination-v1"},
                "body": [{"id": "nested", "operation": "try", "input": {"body": []}}]
            }),
        );

        // Act
        let compiled = ControlPlanCompiler::compile(&valid).expect("stream plan");
        let nested_error = ControlPlanCompiler::compile(&nested);

        // Assert
        assert!(matches!(
            compiled,
            ControlPlan::Stream(StreamPlan {
                mode: StreamMode::Continuous,
                body,
                ..
            }) if body.len() == 1
        ));
        assert_eq!(
            nested_error,
            Err(ControlPlanError::InvalidValue("body.control"))
        );
    }

    #[test]
    fn stream_control_rejects_oversized_durable_configuration() {
        // Arrange
        let oversized = node(
            ControlNode::Stream,
            json!({
                "mode": "finite",
                "source": {"schemaVersion": 1, "provider": "artifact"},
                "destination": {"schemaVersion": 1, "provider": "artifact"},
                "body": [{
                    "id": "transform",
                    "operation": "core.mapping",
                    "input": {"large": "x".repeat(STREAM_MAX_CONFIGURATION_BYTES)}
                }]
            }),
        );

        // Act
        let result = ControlPlanCompiler::compile(&oversized);

        // Assert
        assert_eq!(result, Err(ControlPlanError::InvalidValue("configuration")));
    }

    #[test]
    fn compile_is_deterministic_and_parses_duration_units() {
        // Arrange
        let input =
            json!({"key": "account:1", "ttl": "5m", "wait": 30_000, "expected_revision": 4});
        // Act
        let plan = ControlPlanCompiler::compile(&node(ControlNode::Lock, input)).expect("lock");
        // Assert
        assert_eq!(
            plan,
            ControlPlan::Lock(LockPlan {
                key: "account:1".into(),
                mode: LockMode::Acquire,
                ttl_ms: Some(300_000),
                wait_ms: Some(30_000),
                expected_revision: Some(4),
                fencing_token: None,
            })
        );
    }

    #[test]
    fn while_control_compiles_a_bounded_sequential_plan() {
        let plan = ControlPlanCompiler::compile(&node(
            ControlNode::While,
            json!({
                "condition": {"$eq": ["@variables.hasMore", true]},
                "body": [{"id":"fetch","operation":"core.mapping","input":{}}],
                "limit": 200,
                "onLimit": "pause",
                "intervalMs": 5000
            }),
        ))
        .expect("while plan");

        assert_eq!(
            plan,
            ControlPlan::While(WhilePlan {
                condition: json!({"$eq": ["@variables.hasMore", true]}),
                body: vec![json!({"id":"fetch","operation":"core.mapping","input":{}})],
                limit: 200,
                on_limit: WhileLimit::Pause,
                interval_ms: Some(5000),
            })
        );
        assert_eq!(
            ControlPlanCompiler::compile(&node(
                ControlNode::While,
                json!({"condition":{"$eq":[1,1]},"body":[{}],"limit":10001}),
            )),
            Err(ControlPlanError::InvalidValue("limit"))
        );
    }

    #[test]
    fn suspending_control_nodes_share_the_timeout_ms_authoring_field() {
        let callback = ControlPlanCompiler::compile(&node(
            ControlNode::WaitCallback,
            json!({"timeoutMs": 30_000}),
        ))
        .expect("wait callback plan");
        let promise = ControlPlanCompiler::compile(&node(
            ControlNode::Promise,
            json!({"mode": "await", "name": "approval", "timeoutMs": 60_000}),
        ))
        .expect("promise plan");
        let human_task = ControlPlanCompiler::compile(&node(
            ControlNode::HumanTask,
            json!({"task_id": "review", "title": "Review", "timeoutMs": 90_000}),
        ))
        .expect("human task plan");

        assert!(matches!(
            callback,
            ControlPlan::WaitCallback(WaitCallbackPlan {
                timeout_ms: 30_000,
                ..
            })
        ));
        assert!(matches!(
            promise,
            ControlPlan::Promise(PromisePlan {
                timeout_ms: Some(60_000),
                ..
            })
        ));
        assert!(matches!(
            human_task,
            ControlPlan::HumanTask(HumanTaskPlan { spec })
                if spec.deadline == Some(Duration::from_millis(90_000))
        ));
    }

    #[test]
    fn promise_composition_reuses_the_durable_promise_contract() {
        // Arrange
        let plan = ControlPlanCompiler::compile(&node(
            ControlNode::Promise,
            json!({"mode": "await", "combinator": "race", "of": ["a", "b"]}),
        ))
        .expect("promise");
        let ControlPlan::Promise(plan) = plan else {
            panic!("promise plan")
        };
        let execution = ExecutionRef::new("workflow", "run").expect("execution");
        // Act
        let composition = plan
            .combinator
            .expect("combinator")
            .build(execution)
            .expect("tree");
        // Assert
        assert!(matches!(composition, PromiseCombinator::FirstSuccess(_)));
    }

    #[test]
    fn nested_for_each_product_is_rejected_and_lock_is_strict_cas() {
        // Arrange
        let plan = ControlPlanCompiler::compile(&node(
            ControlNode::ForEach,
            json!({"items": [], "as": "item", "max_concurrency": 16, "body": []}),
        ))
        .expect("for_each");
        // Act
        let ControlPlan::ForEach(plan) = plan else {
            panic!("for_each plan")
        };
        // Assert
        assert_eq!(
            plan.validate_nested_limit(&[17]),
            Err(ControlPlanError::NestedConcurrency)
        );
        let lock = LockPlan {
            key: "x".into(),
            mode: LockMode::Acquire,
            ttl_ms: None,
            wait_ms: None,
            expected_revision: Some(2),
            fencing_token: None,
        };
        assert_eq!(
            lock.check_revision(1),
            Err(ControlPlanError::LockRevisionConflict {
                expected: 2,
                observed: 1
            })
        );
        assert!(lock.check_revision(2).is_ok());
        assert!(!Operation::Mapping.is_control_node());
    }

    #[test]
    fn compile_rejects_nested_for_each_product_at_every_depth() {
        // Arrange
        let nested = |outer: u64, inner: u64| {
            node(
                ControlNode::ForEach,
                json!({
                    "items": [],
                    "as": "item",
                    "max_concurrency": outer,
                    "body": [{
                        "name": "inner",
                        "type": "for_each",
                        "input": {
                            "items": [],
                            "as": "nested",
                            "max_concurrency": inner,
                            "body": []
                        }
                    }]
                }),
            )
        };

        // Act
        let outer_plan = ControlPlanCompiler::compile(&nested(16, 17));
        let inner_plan = ControlPlanCompiler::compile(&nested(17, 16));

        // Assert
        assert_eq!(outer_plan, Err(ControlPlanError::NestedConcurrency));
        assert_eq!(inner_plan, Err(ControlPlanError::NestedConcurrency));
        assert!(ControlPlanCompiler::compile(&nested(8, 32)).is_ok());

        let three_levels = node(
            ControlNode::ForEach,
            json!({
                "items": [],
                "as": "outer",
                "max_concurrency": 4,
                "body": [{
                    "name": "middle",
                    "type": "for_each",
                    "input": {
                        "items": [],
                        "as": "middle",
                        "max_concurrency": 4,
                        "body": [{
                            "name": "inner",
                            "type": "for_each",
                            "input": {
                                "items": [],
                                "as": "inner",
                                "max_concurrency": 17,
                                "body": []
                            }
                        }]
                    }
                }]
            }),
        );
        assert_eq!(
            ControlPlanCompiler::compile(&three_levels),
            Err(ControlPlanError::NestedConcurrency)
        );
    }

    #[test]
    fn control_compiler_covers_signal_promise_try_continue_and_human_task_variants() {
        // Arrange
        let signal = node(
            ControlNode::Signal,
            json!({"target": {"id": "worker"}, "key": "wake", "payload": {"ok": true}, "onConflict": "enqueue"}),
        );
        let promise = node(
            ControlNode::Promise,
            json!({"mode": "resolve", "token": "token", "value": 1, "ttl": "2s", "timeoutMs": 5}),
        );
        let try_node = node(
            ControlNode::Try,
            json!({
                "body": [{"id": "work", "operation": "core.mapping"}],
                "compensate": [],
                "finally": [{"id": "cleanup", "operation": "core.mapping"}]
            }),
        );
        let continue_node = node(
            ControlNode::ContinueAsNew,
            json!({"event": {"type": "wake"}, "carry_state": ["a", "b"]}),
        );
        let human = node(
            ControlNode::HumanTask,
            json!({
                "task_id": "review",
                "title": "Review",
                "description": "Please review",
                "form": [{"name": "approved", "type": "boolean", "redacted": true}],
                "assignee": {"kind": "role", "role": "reviewer"},
                "timeoutMs": 3_600_000,
                "reminder": {"every": "1m", "max_reminders": 2},
                "on_expire": "continue",
                "on_cancel": "continue"
            }),
        );

        let signal_plan = ControlPlanCompiler::compile(&signal);
        let promise_plan = ControlPlanCompiler::compile(&promise);
        let try_plan = ControlPlanCompiler::compile(&try_node);
        let continue_plan = ControlPlanCompiler::compile(&continue_node);
        // Act
        let human_plan = ControlPlanCompiler::compile(&human);

        // Assert
        assert!(
            matches!(signal_plan.as_ref(), Ok(ControlPlan::Signal(SignalPlan { name, .. })) if name == "wake")
        );
        assert!(matches!(
            signal_plan,
            Ok(ControlPlan::Signal(SignalPlan {
                on_conflict: SignalConflict::Enqueue,
                ..
            }))
        ));
        assert!(matches!(
            promise_plan,
            Ok(ControlPlan::Promise(PromisePlan {
                mode: PromiseMode::Resolve,
                ..
            }))
        ));
        assert!(matches!(
            try_plan,
            Ok(ControlPlan::Try(TryPlan { finally, .. })) if finally.len() == 1
        ));
        assert!(
            matches!(continue_plan, Ok(ControlPlan::ContinueAsNew(ContinueAsNewPlan { carry_state, .. })) if carry_state == ["a", "b"])
        );
        assert!(matches!(
            human_plan,
            Ok(ControlPlan::HumanTask(HumanTaskPlan { .. }))
        ));
    }

    #[test]
    fn control_compiler_reports_missing_types_and_invalid_values() {
        // Arrange
        let invalid_signal = node(ControlNode::Signal, json!({"target": {}}));
        let invalid_promise = node(ControlNode::Promise, json!({"mode": "unknown"}));
        let invalid_form = node(
            ControlNode::HumanTask,
            json!({"task_id": "id", "title": "title", "form": [{"name": "x", "type": "bad"}]}),
        );
        let invalid_continue = node(
            ControlNode::ContinueAsNew,
            json!({"event": {}, "carry_state": ["x", "x"]}),
        );
        let invalid_for_each = node(
            ControlNode::ForEach,
            json!({"items": [], "as": "item", "max_concurrency": 0, "body": []}),
        );
        let invalid_try_finally = node(
            ControlNode::Try,
            json!({"body": [{"id": "work", "operation": "core.mapping"}], "finally": [{"id": "cleanup", "operation": 7}]}),
        );

        let signal_error = ControlPlanCompiler::compile(&invalid_signal);
        let promise_error = ControlPlanCompiler::compile(&invalid_promise);
        let form_error = ControlPlanCompiler::compile(&invalid_form);
        let continue_error = ControlPlanCompiler::compile(&invalid_continue);
        let for_each_error = ControlPlanCompiler::compile(&invalid_for_each);
        // Act
        let try_error = ControlPlanCompiler::compile(&invalid_try_finally);

        // Assert
        assert_eq!(signal_error, Err(ControlPlanError::Missing("signal")));
        assert_eq!(promise_error, Err(ControlPlanError::InvalidValue("mode")));
        assert_eq!(form_error, Err(ControlPlanError::InvalidValue("form.type")));
        assert_eq!(
            continue_error,
            Err(ControlPlanError::InvalidValue("carry_state"))
        );
        assert_eq!(
            for_each_error,
            Err(ControlPlanError::InvalidValue("max_concurrency"))
        );
        assert_eq!(try_error, Err(ControlPlanError::InvalidType("finally")));
    }

    #[test]
    fn control_compiler_preserves_post_human_task_gate_metadata() {
        // Arrange
        let node = node(
            ControlNode::HumanTask,
            json!({
                "task_id": "review",
                "title": "Review",
                "mode": "post",
                "step": {"node_id": "submit"},
                "on_reject": "skip",
                "form": [{"name": "approved", "type": "boolean"}]
            }),
        );

        // Act
        let ControlPlan::HumanTask(plan) =
            ControlPlanCompiler::compile(&node).expect("post human task")
        else {
            panic!("human task plan")
        };

        // Assert
        assert_eq!(plan.spec.mode, HumanTaskMode::Post);
        assert_eq!(
            plan.spec.step.as_ref().map(|step| step.node_id.as_str()),
            Some("submit")
        );
        assert_eq!(plan.spec.on_reject, RejectPolicy::Skip);
    }

    #[test]
    fn for_each_combinations_expand_in_dimension_order_and_parse_aggregation() {
        let cartesian = ControlPlanCompiler::compile(&node(
            ControlNode::ForEach,
            json!({
                "combinations": {
                    "mode": "cartesian",
                    "dimensions": [[1, 2, 3], ["a", "b", "c", "d"]]
                },
                "as": "item",
                "max_concurrency": 4,
                "body": [],
                "aggregate": {"mode": "pick", "source": "results", "index": 7}
            }),
        ))
        .expect("cartesian for_each");
        let ControlPlan::ForEach(cartesian) = cartesian else {
            panic!("for_each plan")
        };
        assert_eq!(
            cartesian.items,
            json!([
                [1, "a"],
                [1, "b"],
                [1, "c"],
                [1, "d"],
                [2, "a"],
                [2, "b"],
                [2, "c"],
                [2, "d"],
                [3, "a"],
                [3, "b"],
                [3, "c"],
                [3, "d"]
            ])
        );
        assert_eq!(
            cartesian.aggregate.as_ref().and_then(|value| value.index),
            Some(7)
        );

        let list = ControlPlanCompiler::compile(&node(
            ControlNode::ForEach,
            json!({
                "combinations": {"mode": "list", "input": [[1, "a"], [2, "b"]]},
                "as": "item",
                "max_concurrency": 2,
                "body": []
            }),
        ))
        .expect("list for_each");
        let ControlPlan::ForEach(list) = list else {
            panic!("for_each plan")
        };
        assert_eq!(list.items, json!([[1, "a"], [2, "b"]]));

        let deferred = ControlPlanCompiler::compile(&node(
            ControlNode::ForEach,
            json!({
                "combinations": {
                    "mode": "list",
                    "input": {"$ref": "matrix"}
                },
                "as": "item",
                "max_concurrency": 2,
                "body": []
            }),
        ));
        assert!(deferred.is_ok());
    }

    #[test]
    fn for_each_combinations_reject_conflicts_dimensions_and_overflow() {
        let both = ControlPlanCompiler::compile(&node(
            ControlNode::ForEach,
            json!({
                "items": [],
                "combinations": {"mode": "list", "input": []},
                "as": "item",
                "max_concurrency": 1,
                "body": []
            }),
        ));
        let one_dimension = ControlPlanCompiler::compile(&node(
            ControlNode::ForEach,
            json!({
                "combinations": {"mode": "cartesian", "dimensions": [[1]]},
                "as": "item",
                "max_concurrency": 1,
                "body": []
            }),
        ));
        let overflow_dimensions = vec![vec![0; 17], vec![0; 16]];
        let overflow = ControlPlanCompiler::compile(&node(
            ControlNode::ForEach,
            json!({
                "combinations": {"mode": "cartesian", "dimensions": overflow_dimensions},
                "as": "item",
                "max_concurrency": 1,
                "body": []
            }),
        ));

        assert_eq!(both, Err(ControlPlanError::InvalidValue("items")));
        assert_eq!(
            one_dimension,
            Err(ControlPlanError::InvalidValue("combinations.dimensions"))
        );
        assert_eq!(overflow, Err(ControlPlanError::CombinationOverflow));
    }

    #[test]
    fn for_each_combination_fixture_covers_supported_and_rejected_shapes() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../resources/fixtures/for-each-combinations.json"
        ))
        .expect("for_each combination fixture");

        for case in fixture["valid"].as_array().expect("valid cases") {
            let result =
                ControlPlanCompiler::compile(&node(ControlNode::ForEach, case["input"].clone()));
            assert!(result.is_ok(), "valid case rejected: {case}");
        }
        for case in fixture["invalid"].as_array().expect("invalid cases") {
            let result =
                ControlPlanCompiler::compile(&node(ControlNode::ForEach, case["input"].clone()));
            let error = result.expect_err("invalid case accepted").to_string();
            assert!(
                error.contains(case["error"].as_str().expect("error text")),
                "unexpected error for {case}: {error}"
            );
        }
    }
}
