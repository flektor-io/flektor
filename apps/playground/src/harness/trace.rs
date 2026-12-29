use serde_json::{Value, json};

use crate::model::{CaseExecution, ScenarioErrorDetail, ScenarioStatus, ScenarioStep};

#[derive(Default)]
pub struct TraceRecorder {
    input: Value,
    steps: Vec<ScenarioStep>,
    state_before: Option<Value>,
    state_after: Option<Value>,
    effects: Vec<Value>,
    snapshots: Vec<Value>,
    terminal_result: Option<Value>,
    errors: Vec<ScenarioErrorDetail>,
}

impl TraceRecorder {
    pub fn new(input: Value) -> Self {
        Self {
            input,
            ..Self::default()
        }
    }

    pub fn step(
        &mut self,
        id: impl Into<String>,
        title: impl Into<String>,
        action: impl Into<String>,
        status: ScenarioStatus,
    ) -> StepBuilder<'_> {
        StepBuilder {
            recorder: self,
            step: ScenarioStep {
                id: id.into(),
                title: title.into(),
                action: action.into(),
                status,
                input: None,
                output: None,
                state_before: None,
                state_after: None,
                effects: Vec::new(),
                events: Vec::new(),
                error: None,
            },
        }
    }

    pub fn state_before(&mut self, state: Value) {
        self.state_before = Some(state);
    }

    pub fn state_after(&mut self, state: Value) {
        self.state_after = Some(state);
    }

    pub fn effect(&mut self, effect: Value) {
        self.effects.push(effect);
    }

    pub fn snapshot(&mut self, snapshot: Value) {
        self.snapshots.push(snapshot);
    }

    pub fn terminal_result(&mut self, result: Value) {
        self.terminal_result = Some(result);
    }

    pub fn error(&mut self, error: ScenarioErrorDetail) {
        self.errors.push(error);
    }

    pub fn finish(self, mut execution: CaseExecution) -> CaseExecution {
        if execution.input.is_null() {
            execution.input = self.input;
        }
        if execution.steps.is_empty() {
            execution.steps = self.steps;
        }
        if execution.state_before.is_none() {
            execution.state_before = self.state_before;
        }
        if execution.state_after.is_none() {
            execution.state_after = self.state_after;
        }
        if execution.effects.is_empty() {
            execution.effects = self.effects;
        }
        if execution.snapshots.is_empty() {
            execution.snapshots = self.snapshots;
        }
        if execution.terminal_result.is_none() {
            execution.terminal_result = self
                .terminal_result
                .or_else(|| execution.output.get("terminalResult").cloned());
        }
        if execution.errors.is_empty() {
            execution.errors = self.errors;
        }
        if execution.errors.is_empty()
            && let Some(code) = execution.error_code.clone()
        {
            execution.errors.push(ScenarioErrorDetail {
                code,
                phase: "execute".into(),
                message: execution
                    .events
                    .first()
                    .and_then(|event| event.get("message"))
                    .and_then(Value::as_str)
                    .unwrap_or("scenario returned a typed failure")
                    .into(),
                retryable: false,
                details: execution.events.first().cloned(),
            });
        }
        execution
    }
}

pub struct StepBuilder<'a> {
    recorder: &'a mut TraceRecorder,
    step: ScenarioStep,
}

impl StepBuilder<'_> {
    pub fn input(mut self, input: Value) -> Self {
        self.step.input = Some(input);
        self
    }

    pub fn output(mut self, output: Value) -> Self {
        self.step.output = Some(output);
        self
    }

    pub fn state_before(mut self, state: Value) -> Self {
        self.step.state_before = Some(state);
        self
    }

    pub fn state_after(mut self, state: Value) -> Self {
        self.step.state_after = Some(state);
        self
    }

    pub fn maybe_state_before(mut self, state: Option<Value>) -> Self {
        self.step.state_before = state;
        self
    }

    pub fn maybe_state_after(mut self, state: Option<Value>) -> Self {
        self.step.state_after = state;
        self
    }

    pub fn effect(mut self, effect: Value) -> Self {
        self.step.effects.push(effect);
        self
    }

    pub fn event(mut self, event: Value) -> Self {
        self.step.events.push(event);
        self
    }

    pub fn error(mut self, error: ScenarioErrorDetail) -> Self {
        self.step.error = Some(error);
        self
    }

    pub fn maybe_error(mut self, error: Option<ScenarioErrorDetail>) -> Self {
        self.step.error = error;
        self
    }

    pub fn push(self) {
        if let Some(error) = &self.step.error {
            self.recorder.errors.push(error.clone());
        }
        self.recorder.steps.push(self.step);
    }
}

pub fn error_detail(
    code: impl Into<String>,
    phase: impl Into<String>,
    message: impl Into<String>,
    retryable: bool,
) -> ScenarioErrorDetail {
    ScenarioErrorDetail {
        code: code.into(),
        phase: phase.into(),
        message: message.into(),
        retryable,
        details: None,
    }
}

pub fn observed_error(code: &str, message: &str) -> ScenarioErrorDetail {
    error_detail(code, "execute", message, false)
}

pub fn output_fields(output: &Value, key: &str) -> Vec<Value> {
    output
        .get(key)
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

pub fn state_field(output: &Value, before: bool) -> Option<Value> {
    let key = if before { "stateBefore" } else { "stateAfter" };
    output.get(key).cloned().or_else(|| {
        if before {
            None
        } else {
            output.get("state").cloned()
        }
    })
}

pub fn default_step_input(input: &Value) -> Value {
    if input.is_null() {
        json!({})
    } else {
        input.clone()
    }
}
