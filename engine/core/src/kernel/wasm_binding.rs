//! Minimal synchronous Wasm handle API for the `kernel-bindings` feature.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Utc};
use js_sys::{Array, Function, JSON, Object, Promise, Reflect};
use serde_json::{Map, Value, json};
use wasm_bindgen::JsCast;
use wasm_bindgen::prelude::{JsValue, wasm_bindgen};

use crate::expressions::{
    FunctionFailure, FunctionRegistry, StandaloneEnvironment, StandaloneExpression,
    StandaloneLimits, compile_standalone_with_limits, resolve_standalone,
};
use flektor_contracts::domain::workflow::WorkflowFunction;
use flektor_contracts::ports::OperatorDescriptor;

use super::{CallResult, KernelDefinition, KernelFailure, KernelProfile, KernelRun, RunOptions};

static NEXT_FUNCTION_CALLBACK_ID: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static FUNCTION_CALLBACKS: RefCell<HashMap<String, Function>> = RefCell::new(HashMap::new());
}

struct FunctionCallbackOwner {
    id: String,
}

impl Drop for FunctionCallbackOwner {
    fn drop(&mut self) {
        FUNCTION_CALLBACKS.with(|callbacks| {
            callbacks.borrow_mut().remove(&self.id);
        });
    }
}

struct JsFunctionRegistration {
    declaration: WorkflowFunction,
    owner: Arc<FunctionCallbackOwner>,
}

#[wasm_bindgen]
/// Compiled standalone expression available to JavaScript through Wasm.
pub struct WasmStandaloneExpression {
    inner: Option<StandaloneExpression>,
}

#[wasm_bindgen]
impl WasmStandaloneExpression {
    /// Compiles an expression with explicit depth and output limits.
    #[wasm_bindgen(constructor)]
    pub fn new(
        expression_json: &str,
        max_depth: usize,
        max_output_bytes: usize,
    ) -> Result<WasmStandaloneExpression, JsValue> {
        let expression = parse_json(expression_json, "FLEKTOR.KERNEL.INVALID_INPUT")?;
        let compiled = compile_standalone_with_limits(
            &expression,
            StandaloneLimits {
                max_depth,
                max_output_bytes,
            },
        )
        .map_err(|error| binding_error(error.code()))?;
        Ok(Self {
            inner: Some(compiled),
        })
    }

    /// Evaluates the compiled expression against a JSON-encoded environment.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn evaluate(&self, environment_json: &str, functions: JsValue) -> Result<String, JsValue> {
        let expression = self
            .inner
            .as_ref()
            .ok_or_else(|| binding_error("FLEKTOR.KERNEL.HANDLE_DISPOSED"))?;
        let environment = parse_standalone_environment(environment_json, &functions)?;
        let output = expression
            .evaluate(&environment)
            .map_err(|error| binding_error(error.diagnostic_code()))?;
        serde_json::to_string(&output)
            .map_err(|_| binding_error("FLEKTOR.KERNEL.EXPRESSION_FAILED"))
    }

    /// Releases this compiled expression handle. Repeated disposal is safe.
    pub fn dispose(&mut self) {
        self.inner = None;
    }
}

/// Resolves a standalone JSON template against a JSON-encoded environment.
#[wasm_bindgen]
#[expect(
    clippy::needless_pass_by_value,
    reason = "The published API signature takes ownership"
)]
pub fn resolve_template(
    template_json: &str,
    environment_json: &str,
    functions: JsValue,
) -> Result<String, JsValue> {
    let template = parse_json(template_json, "FLEKTOR.KERNEL.INVALID_INPUT")?;
    let environment = parse_standalone_environment(environment_json, &functions)?;
    let output = resolve_standalone(&template, &environment)
        .map_err(|error| binding_error(error.diagnostic_code()))?;
    serde_json::to_string(&output).map_err(|_| binding_error("FLEKTOR.KERNEL.EXPRESSION_FAILED"))
}

#[wasm_bindgen]
/// Validated kernel workflow definition owned by a Wasm handle.
pub struct WasmKernelDefinition {
    inner: Option<KernelDefinition>,
}

#[wasm_bindgen]
impl WasmKernelDefinition {
    /// Compiles a workflow against the supplied operation descriptors.
    #[wasm_bindgen(constructor)]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn new(
        document_json: &str,
        operations_json: &str,
        functions: JsValue,
    ) -> Result<WasmKernelDefinition, JsValue> {
        let operations = if operations_json.is_empty() {
            Vec::new()
        } else {
            serde_json::from_str::<Vec<OperatorDescriptor>>(operations_json)
                .map_err(|_| binding_error("FLEKTOR.KERNEL.CATALOG_INVALID"))?
        };
        let profile = operations
            .into_iter()
            .fold(KernelProfile::v1(), KernelProfile::with_operation);
        let profile = add_functions_to_profile(profile, &functions)?;
        let definition = KernelDefinition::compile(document_json.as_bytes(), &profile)
            .map_err(|error| binding_error(error.diagnostic_code()))?;
        Ok(Self {
            inner: Some(definition),
        })
    }

    /// Starts a run with caller-supplied identity, input, time, context, and variables.
    pub fn start(
        &self,
        input_json: &str,
        execution_id: &str,
        now_rfc3339: &str,
        context_json: &str,
        variables_json: &str,
    ) -> Result<WasmKernelRun, JsValue> {
        let definition = self
            .inner
            .as_ref()
            .ok_or_else(|| binding_error("FLEKTOR.KERNEL.HANDLE_DISPOSED"))?;
        let input = parse_json(input_json, "FLEKTOR.KERNEL.INVALID_INPUT")?;
        let now = parse_time(now_rfc3339)?;
        let context = parse_object(context_json, "FLEKTOR.KERNEL.INVALID_INPUT")?;
        let variables = parse_object(variables_json, "FLEKTOR.KERNEL.INVALID_INPUT")?;
        let mut options = RunOptions::new(execution_id, now);
        options.context = context;
        options.variables = variables;
        let run = KernelRun::start(definition, input, options)
            .map_err(|error| binding_error(error.code()))?;
        Ok(WasmKernelRun { inner: Some(run) })
    }

    /// Returns the distinct external operation names required by this definition.
    pub fn required_operations(&self) -> Result<String, JsValue> {
        let definition = self
            .inner
            .as_ref()
            .ok_or_else(|| binding_error("FLEKTOR.KERNEL.HANDLE_DISPOSED"))?;
        serde_json::to_string(&definition.required_operations())
            .map_err(|_| binding_error("FLEKTOR.KERNEL.INVALID_DEFINITION"))
    }

    /// Releases this compiled definition handle. Repeated disposal is safe.
    pub fn dispose(&mut self) {
        self.inner = None;
    }
}

#[wasm_bindgen]
/// Mutable execution state for one kernel workflow run.
pub struct WasmKernelRun {
    inner: Option<KernelRun>,
}

#[wasm_bindgen]
impl WasmKernelRun {
    /// Advances pure nodes and returns a JSON-encoded kernel step.
    pub fn next_step(&mut self) -> String {
        match self.inner.as_mut() {
            Some(run) => match run.next() {
                Ok(step) => success_json(&json!(step)),
                Err(error) => binding_error_json(error.diagnostic_code()),
            },
            None => binding_error_json("FLEKTOR.KERNEL.HANDLE_DISPOSED"),
        }
    }

    /// Applies one external operation result encoded as a JSON object.
    pub fn complete(
        &mut self,
        call_id: &str,
        result_json: &str,
        observed_at_rfc3339: &str,
    ) -> String {
        let result = match parse_json(result_json, "FLEKTOR.KERNEL.INVALID_OUTPUT") {
            Ok(result) => match parse_call_result(&result) {
                Some(result) => result,
                None => return binding_error_json("FLEKTOR.KERNEL.INVALID_OUTPUT"),
            },
            Err(error) => return error.as_string().unwrap_or_default(),
        };
        let observed_at = match parse_time(observed_at_rfc3339) {
            Ok(time) => time,
            Err(error) => return error.as_string().unwrap_or_default(),
        };
        match self.inner.as_mut() {
            Some(run) => match run.complete(call_id, result, observed_at) {
                Ok(()) => success_json(&json!({"completed": true})),
                Err(error) => binding_error_json(error.code()),
            },
            None => binding_error_json("FLEKTOR.KERNEL.HANDLE_DISPOSED"),
        }
    }

    /// Advances caller-controlled workflow time.
    pub fn advance_time(&mut self, now_rfc3339: &str) -> String {
        let now = match parse_time(now_rfc3339) {
            Ok(time) => time,
            Err(error) => return error.as_string().unwrap_or_default(),
        };
        match self.inner.as_mut() {
            Some(run) => match run.advance_time(now) {
                Ok(()) => success_json(&json!({"advanced": true})),
                Err(error) => binding_error_json(error.code()),
            },
            None => binding_error_json("FLEKTOR.KERNEL.HANDLE_DISPOSED"),
        }
    }

    /// Cancels this run and invalidates outstanding operation IDs.
    pub fn cancel(&mut self) -> String {
        match self.inner.as_mut() {
            Some(run) => match run.cancel() {
                Ok(()) => success_json(&json!({"cancelled": true})),
                Err(error) => binding_error_json(error.code()),
            },
            None => binding_error_json("FLEKTOR.KERNEL.HANDLE_DISPOSED"),
        }
    }

    /// Returns status and node states without payload capture.
    pub fn inspect(&self) -> String {
        match self.inner.as_ref() {
            Some(run) => success_json(
                &serde_json::to_value(run.inspect())
                    .unwrap_or_else(|_| json!({"status": "unavailable"})),
            ),
            None => binding_error_json("FLEKTOR.KERNEL.HANDLE_DISPOSED"),
        }
    }

    /// Releases this run handle. Repeated disposal is safe.
    pub fn dispose(&mut self) {
        self.inner = None;
    }
}

fn add_functions_to_profile(
    mut profile: KernelProfile,
    functions: &JsValue,
) -> Result<KernelProfile, JsValue> {
    for registration in js_function_registrations(functions)? {
        let owner = Arc::clone(&registration.owner);
        profile = profile
            .with_function(
                registration.declaration.name,
                registration.declaration.version,
                registration.declaration.args,
                move |args| invoke_js_function(&owner, args),
            )
            .map_err(|error| binding_error(error.code()))?;
    }
    Ok(profile)
}

fn build_function_registry(functions: &JsValue) -> Result<FunctionRegistry, JsValue> {
    let mut registry = FunctionRegistry::default().without_call_timeout();
    for registration in js_function_registrations(functions)? {
        let owner = Arc::clone(&registration.owner);
        registry
            .register(registration.declaration, move |args| {
                invoke_js_function(&owner, args)
            })
            .map_err(|_| binding_error("FLEKTOR.KERNEL.FUNCTION_REGISTRATION_INVALID"))?;
    }
    Ok(registry)
}

fn js_function_registrations(functions: &JsValue) -> Result<Vec<JsFunctionRegistration>, JsValue> {
    if functions.is_null() || functions.is_undefined() {
        return Ok(Vec::new());
    }
    let object = functions
        .clone()
        .dyn_into::<Object>()
        .map_err(|_| binding_error("FLEKTOR.KERNEL.FUNCTION_REGISTRATION_INVALID"))?;
    let keys = Object::keys(&object);
    let mut registrations = Vec::with_capacity(keys.length() as usize);
    for key in keys.iter() {
        let name = key
            .as_string()
            .ok_or_else(|| binding_error("FLEKTOR.KERNEL.FUNCTION_REGISTRATION_INVALID"))?;
        let registration = Reflect::get(&object, &key)
            .map_err(|_| binding_error("FLEKTOR.KERNEL.FUNCTION_REGISTRATION_INVALID"))?;
        if !registration.is_object() {
            return Err(binding_error(
                "FLEKTOR.KERNEL.FUNCTION_REGISTRATION_INVALID",
            ));
        }
        let version = Reflect::get(&registration, &JsValue::from_str("version"))
            .ok()
            .and_then(|value| value.as_string())
            .ok_or_else(|| binding_error("FLEKTOR.KERNEL.FUNCTION_REGISTRATION_INVALID"))?;
        let args = Reflect::get(&registration, &JsValue::from_str("args"))
            .ok()
            .and_then(|value| value.as_f64())
            .filter(|value| {
                value.is_finite() && value.fract() == 0.0 && (0.0..=16.0).contains(value)
            })
            .map(|value| value as u8)
            .ok_or_else(|| binding_error("FLEKTOR.KERNEL.FUNCTION_REGISTRATION_INVALID"))?;
        let callback = Reflect::get(&registration, &JsValue::from_str("fn"))
            .ok()
            .and_then(|value| value.dyn_into::<Function>().ok())
            .ok_or_else(|| binding_error("FLEKTOR.KERNEL.FUNCTION_REGISTRATION_INVALID"))?;
        let declaration = WorkflowFunction {
            name,
            version,
            args,
            args_schema: None,
            result_schema: None,
        };
        declaration
            .validate()
            .map_err(|_| binding_error("FLEKTOR.KERNEL.FUNCTION_REGISTRATION_INVALID"))?;

        let id = format!(
            "kernel-function-{}",
            NEXT_FUNCTION_CALLBACK_ID.fetch_add(1, Ordering::Relaxed)
        );
        FUNCTION_CALLBACKS.with(|callbacks| {
            callbacks.borrow_mut().insert(id.clone(), callback);
        });
        registrations.push(JsFunctionRegistration {
            declaration,
            owner: Arc::new(FunctionCallbackOwner { id }),
        });
    }
    Ok(registrations)
}

fn invoke_js_function(
    owner: &FunctionCallbackOwner,
    args: &[Value],
) -> Result<Value, FunctionFailure> {
    let callback = FUNCTION_CALLBACKS.with(|callbacks| callbacks.borrow().get(&owner.id).cloned());
    let Some(callback) = callback else {
        return Err(FunctionFailure::unregistered());
    };
    if !args.iter().all(js_number_values_are_safe) {
        return Err(FunctionFailure::new(
            "FLEKTOR.KERNEL.FUNCTION_NUMBER_UNSAFE",
        ));
    }
    let encoded = serde_json::to_string(args)
        .map_err(|_| FunctionFailure::new("FLEKTOR.EXPR.FUNCTION_FAILED"))?;
    let values =
        JSON::parse(&encoded).map_err(|_| FunctionFailure::new("FLEKTOR.EXPR.FUNCTION_FAILED"))?;
    let result = callback
        .apply(&JsValue::UNDEFINED, &Array::from(&values))
        .map_err(|error| function_failure_from_js(&error))?;
    if Promise::<JsValue>::instanceof(&result) {
        return Err(FunctionFailure::new("FLEKTOR.KERNEL.FUNCTION_ASYNC"));
    }
    let encoded = JSON::stringify(&result)
        .map_err(|_| FunctionFailure::new("FLEKTOR.EXPR.FUNCTION_FAILED"))?
        .as_string()
        .ok_or_else(|| FunctionFailure::new("FLEKTOR.EXPR.FUNCTION_FAILED"))?;
    let result: Value = serde_json::from_str(&encoded)
        .map_err(|_| FunctionFailure::new("FLEKTOR.EXPR.FUNCTION_FAILED"))?;
    if !js_number_values_are_safe(&result) {
        return Err(FunctionFailure::new(
            "FLEKTOR.KERNEL.FUNCTION_NUMBER_UNSAFE",
        ));
    }
    Ok(result)
}

fn function_failure_from_js(error: &JsValue) -> FunctionFailure {
    let code = Reflect::get(error, &JsValue::from_str("code"))
        .ok()
        .and_then(|value| value.as_string())
        .filter(|code| is_function_error_code(code))
        .unwrap_or_else(|| "FLEKTOR.EXPR.FUNCTION_FAILED".into());
    FunctionFailure::new(code)
}

fn is_function_error_code(code: &str) -> bool {
    let mut characters = code.chars();
    characters
        .next()
        .is_some_and(|first| first.is_ascii_uppercase())
        && characters.all(|character| {
            character.is_ascii_uppercase()
                || character.is_ascii_digit()
                || matches!(character, '_' | '.')
        })
}

fn js_number_values_are_safe(value: &Value) -> bool {
    match value {
        Value::Number(number) => {
            const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;
            match (number.as_i64(), number.as_u64(), number.as_f64()) {
                (Some(integer), _, _) => (-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&integer),
                (_, Some(integer), _) => integer <= MAX_SAFE_INTEGER as u64,
                (_, _, Some(number)) => number.is_finite(),
                _ => false,
            }
        }
        Value::Array(values) => values.iter().all(js_number_values_are_safe),
        Value::Object(values) => values.values().all(js_number_values_are_safe),
        _ => true,
    }
}

fn parse_json(source: &str, code: &'static str) -> Result<Value, JsValue> {
    serde_json::from_str(source).map_err(|_| binding_error(code))
}

fn parse_object(source: &str, code: &'static str) -> Result<Map<String, Value>, JsValue> {
    if source.is_empty() {
        return Ok(Map::new());
    }
    parse_json(source, code)?
        .as_object()
        .cloned()
        .ok_or_else(|| binding_error(code))
}

fn parse_standalone_environment(
    source: &str,
    functions: &JsValue,
) -> Result<StandaloneEnvironment, JsValue> {
    let value = parse_json(source, "FLEKTOR.KERNEL.INVALID_INPUT")?;
    let fields = value
        .as_object()
        .ok_or_else(|| binding_error("FLEKTOR.KERNEL.INVALID_INPUT"))?;
    let now = match fields.get("now") {
        Some(Value::String(value)) => Some(parse_time(value.as_str())?),
        Some(Value::Null) | None => None,
        _ => return Err(binding_error("FLEKTOR.KERNEL.INVALID_TIME")),
    };
    Ok(StandaloneEnvironment {
        event: fields.get("event").cloned().unwrap_or(Value::Null),
        context: fields.get("context").cloned().unwrap_or(Value::Null),
        variables: parse_environment_map(fields, "variables")?,
        consts: parse_environment_map(fields, "consts")?,
        now,
        functions: build_function_registry(functions)?,
    })
}

fn parse_environment_map(
    fields: &Map<String, Value>,
    name: &str,
) -> Result<Map<String, Value>, JsValue> {
    match fields.get(name) {
        Some(value) => value
            .as_object()
            .cloned()
            .ok_or_else(|| binding_error("FLEKTOR.KERNEL.INVALID_INPUT")),
        None => Ok(Map::new()),
    }
}

fn parse_time(source: &str) -> Result<DateTime<Utc>, JsValue> {
    DateTime::parse_from_rfc3339(source)
        .map(|time| time.with_timezone(&Utc))
        .map_err(|_| binding_error("FLEKTOR.KERNEL.INVALID_TIME"))
}

fn parse_call_result(value: &Value) -> Option<CallResult> {
    let status = value.get("status")?.as_str()?;
    match status {
        "success" => Some(CallResult::Success(value.get("value")?.clone())),
        "failure" => {
            let failure = KernelFailure::new(
                value.get("code")?.as_str()?,
                value
                    .get("retryable")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            );
            Some(CallResult::Failure(
                match value.get("message").and_then(Value::as_str) {
                    Some(message) => failure.with_message(message),
                    None => failure,
                },
            ))
        }
        _ => None,
    }
}

fn success_json(value: &Value) -> String {
    json!({"ok": true, "value": value}).to_string()
}

fn binding_error(code: &str) -> JsValue {
    JsValue::from_str(&binding_error_json(code))
}

fn binding_error_json(code: &str) -> String {
    json!({"ok": false, "error": {"code": code}}).to_string()
}

#[cfg(test)]
mod tests {
    use super::js_number_values_are_safe;
    use serde_json::json;

    #[test]
    fn rejects_integer_values_that_javascript_cannot_represent_exactly() {
        assert!(js_number_values_are_safe(&json!(9_007_199_254_740_991_i64)));
        assert!(!js_number_values_are_safe(&json!(
            9_007_199_254_740_992_u64
        )));
        assert!(!js_number_values_are_safe(&json!(
            -9_007_199_254_740_992_i64
        )));
        assert!(js_number_values_are_safe(&json!(1.25)));
        assert!(!js_number_values_are_safe(
            &json!({"nested": [9_007_199_254_740_992_u64]})
        ));
    }
}
