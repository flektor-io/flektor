use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_sdk::kernel::{
    CallResult, EffectClass, EffectDeclaration, HandlerRegistry, KernelCancellation,
    KernelDefinition, KernelError, KernelFailure, KernelProfile, KernelStep, OperationHandler,
    OperatorDescriptor, PendingCall, RunOptions, run_to_completion,
};
use futures::{FutureExt, future::BoxFuture};
use serde_json::{Map, json};

use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel, failure,
    success,
};
use crate::scenarios::{case, tagged_scenario};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

struct UnavailableLookup;

#[async_trait]
impl OperationHandler for UnavailableLookup {
    async fn handle(&self, _call: PendingCall, _cancellation: KernelCancellation) -> CallResult {
        CallResult::Failure(KernelFailure::new("APP.LOOKUP.UNAVAILABLE", true))
    }
}

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![tagged_scenario(
        "scn-1801-host-free-kernel",
        ScenarioLevel::Kernel,
        "Host-free workflow kernel",
        "Compile a kernel.v1 graph and resolve pure nodes; delegate an external operation and preserve its typed failure.",
        &["kernel", "host-free", "operations", "typed-errors"],
        vec![
            case("pure-success", ExpectedOutcome::Succeeded, pure_success),
            case(
                "typed-handler-failure",
                ExpectedOutcome::Failed("APP.LOOKUP.UNAVAILABLE"),
                typed_handler_failure,
            ),
        ],
    )]
}

fn pure_success() -> Future {
    async move {
        let document = br#"{"api_version":"1.0.0","workflow":{"id":"kernel-success","entry":["map"],"response_node":"map"},"nodes":[{"id":"map","operation":"mapping","input":{"message":"@event.message"}}]}"#;
        let definition = KernelDefinition::compile(document, &KernelProfile::v1())
            .map_err(kernel_error)?;
        let result = run_to_completion(
            &definition,
            json!({"message":"hello"}),
            run_options("playground-kernel-success")?,
            &HandlerRegistry::default(),
            Default::default(),
        )
        .await
        .map_err(kernel_error)?;
        let KernelStep::Completed { output, .. } = result else {
            return Err(ScenarioError("kernel pure run did not complete".into()));
        };
        if output != json!({"message":"hello"}) {
            return Err(ScenarioError("kernel pure output mismatch".into()));
        }
        Ok(success(output))
    }
    .boxed()
}

fn typed_handler_failure() -> Future {
    async move {
        let profile = KernelProfile::v1().with_operation(lookup_descriptor());
        let document = br#"{"api_version":"1.0.0","workflow":{"id":"kernel-failure","entry":["lookup"]},"nodes":[{"id":"lookup","operation":"app.lookup","input":{"key":"@event.key"}}]}"#;
        let definition = KernelDefinition::compile(document, &profile).map_err(kernel_error)?;
        let mut handlers = HandlerRegistry::default();
        handlers
            .register("app.lookup", UnavailableLookup)
            .map_err(kernel_error)?;
        let result = run_to_completion(
            &definition,
            json!({"key":"customer-42"}),
            run_options("playground-kernel-failure")?,
            &handlers,
            Default::default(),
        )
        .await
        .map_err(kernel_error)?;
        let KernelStep::Failed { error } = result else {
            return Err(ScenarioError("kernel failure was not preserved".into()));
        };
        if error.code != "APP.LOOKUP.UNAVAILABLE" || !error.retryable {
            return Err(ScenarioError("kernel failure classification mismatch".into()));
        }
        Ok(failure("APP.LOOKUP.UNAVAILABLE", "typed handler failure"))
    }
    .boxed()
}

fn lookup_descriptor() -> OperatorDescriptor {
    let schema = Map::from_iter([("type".to_owned(), json!("object"))]);
    OperatorDescriptor {
        kind: "app.lookup".into(),
        label: "Application lookup".into(),
        schema_version: 1,
        config_schema: schema.clone(),
        output_schema: schema,
        effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
        ..OperatorDescriptor::default()
    }
}

fn run_options(execution_id: &str) -> Result<RunOptions, ScenarioError> {
    let now = DateTime::<Utc>::from_timestamp(1_798_761_600, 0)
        .ok_or_else(|| ScenarioError("kernel scenario timestamp is out of range".into()))?;
    Ok(RunOptions::new(execution_id, now))
}

fn kernel_error(error: KernelError) -> ScenarioError {
    ScenarioError::with_context("kernel scenario failed", error)
}
