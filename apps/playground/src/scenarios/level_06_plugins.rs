use std::sync::Arc;

use flektor_contracts::ports::{EffectClass, EffectDeclaration};
use flektor_plugin_sdk::{CancellationContext, ConnectorServices};
use flektor_sdk::plugins::api::{Invocation, OperatorError as HandlerError, OperatorRegistration};
use flektor_sdk::plugins::operators::{
    ExecutionMode, Operator, OperatorContext, OperatorError, OperatorInput, OperatorManifest,
    OperatorOutput,
};
use flektor_sdk::{Flektor, Scope, Workflow};
use futures::{FutureExt, future::BoxFuture};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel,
};
use crate::scenarios::{case, failed_case, simple_scenario, successful_case};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

#[derive(Deserialize, Serialize)]
struct Text {
    text: String,
}

impl Text {
    async fn uppercase(self, _: Invocation) -> Result<Self, HandlerError> {
        Ok(Self {
            text: self.text.to_uppercase(),
        })
    }
}

struct Uppercase;

impl Operator for Uppercase {
    const KIND: &'static str = "ACME.TEXT:UPPERCASE";
    type Input = String;
    type Output = String;

    fn manifest() -> OperatorManifest {
        let mut manifest = OperatorManifest::default();
        manifest.kind = Self::KIND.into();
        manifest.version = 1;
        manifest.execution_modes = vec![ExecutionMode::Embedded];
        manifest.compatible_backends = vec!["embedded_native".into()];
        manifest.input_schema = json!({"type":"string"});
        manifest.output_schema = json!({"type":"string"});
        manifest.effect = Some(EffectDeclaration::fixed(EffectClass::Pure));
        manifest
    }

    fn execute<'a>(
        &'a self,
        input: OperatorInput<Self::Input>,
        _context: OperatorContext,
    ) -> BoxFuture<'a, Result<OperatorOutput<Self::Output>, OperatorError>> {
        async move { Ok(OperatorOutput::new(input.value.to_uppercase())) }.boxed()
    }
}

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![
        simple_scenario(
            "scn-0601-custom-operator-manifest",
            ScenarioLevel::Plugins,
            "Custom operator manifest",
            "Validate the public manifest contract for a namespaced operator.",
            vec![case("success", ExpectedOutcome::Succeeded, manifest)],
        ),
        simple_scenario(
            "scn-0602-inprocess-operator",
            ScenarioLevel::Plugins,
            "In-process operator",
            "Register an asynchronous function as an operation and call it from a workflow.",
            vec![case("success", ExpectedOutcome::Succeeded, in_process)],
        ),
        simple_scenario(
            "scn-0603-manifest-validation-errors",
            ScenarioLevel::Plugins,
            "Manifest validation errors",
            "Keep reserved namespaces and malformed artifact digests rejected.",
            vec![
                case(
                    "reserved-namespace",
                    ExpectedOutcome::Failed("invalid_manifest"),
                    invalid_manifest,
                ),
                case(
                    "digest",
                    ExpectedOutcome::Failed("invalid_manifest"),
                    invalid_digest,
                ),
            ],
        ),
        simple_scenario(
            "scn-0604-plugin-cancellation",
            ScenarioLevel::Plugins,
            "Plugin cancellation",
            "Propagate cancellation through the shared plugin capability context and preserve its typed error.",
            vec![case(
                "cancelled-context",
                ExpectedOutcome::Succeeded,
                cancellation,
            )],
        ),
    ]
}

fn manifest() -> Future {
    async move {
        let manifest = <Uppercase as Operator>::manifest();
        manifest.validate().map_err(|error| ScenarioError(error.message))?;
        Ok(successful_case(json!({"kind": manifest.kind, "version": manifest.version, "modes": manifest.execution_modes})))
    }
    .boxed()
}

fn in_process() -> Future {
    async move {
        let app = Flektor::builder(Scope::new("local", "playground", "test"))
            .operators([
                OperatorRegistration::from_fn("ACME.TEXT:UPPERCASE", Text::uppercase)
                    .with_effect(EffectClass::Pure),
            ])
            .build()
            .await
            .map_err(|error| ScenarioError::with_context("host", error))?;
        let workflow = Workflow::from_yaml(
            r#"
            apiVersion: "1.0.0"
            workflow: { id: "uppercase", entry: ["uppercase"] }
            nodes:
              - id: "uppercase"
                operation: "ACME.TEXT:UPPERCASE"
                input: { text: "@event.text" }
            "#,
        )
        .map_err(|report| {
            ScenarioError::with_context("workflow", format_args!("{:?}", report.diagnostics))
        })?;
        let registration = app
            .register(workflow)
            .await
            .map_err(|error| ScenarioError::with_context("registration", error))?;
        let execution = app
            .start(&registration, json!({"text": "flektor"}))
            .await
            .map_err(|error| ScenarioError::with_context("start", error))?;
        let result = execution
            .result()
            .await
            .map_err(|error| ScenarioError::with_context("result", error))?;
        app.close()
            .await
            .map_err(|error| ScenarioError::with_context("close", error))?;
        if result.output != Some(json!({"text": "FLEKTOR"})) {
            return Err(ScenarioError("operator output mismatch".into()));
        }
        Ok(successful_case(
            json!({"kind": "ACME.TEXT:UPPERCASE", "output": result.output}),
        ))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn invalid_manifest() -> Future {
    async move {
        let mut manifest = <Uppercase as Operator>::manifest();
        manifest.kind = "FLEKTOR.BAD:OP".into();
        let error = manifest
            .validate()
            .expect_err("reserved namespace must fail");
        Ok(failed_case("invalid_manifest", error.message))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn invalid_digest() -> Future {
    async move {
        let mut manifest = <Uppercase as Operator>::manifest();
        manifest.artifact_digest = Some("sha256:not-a-digest".into());
        let error = manifest
            .validate()
            .expect_err("artifact digest must be 64 hex chars");
        Ok(failed_case("invalid_manifest", error.message))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn cancellation() -> Future {
    async move {
        let cancellation = CancellationContext::default();
        let clone = cancellation.clone();
        clone.cancel();
        let services = ConnectorServices {
            cancellation: Arc::new(cancellation),
            ..ConnectorServices::default()
        };
        let error = services
            .check_cancelled()
            .expect_err("cancelled plugin context must be rejected");
        if error.code != "FLEKTOR.OPERATOR.CANCELLED" || !services.cancellation.is_cancelled() {
            return Err(ScenarioError(
                "plugin cancellation contract mismatch".into(),
            ));
        }
        Ok(successful_case(json!({
            "cancelled": true,
            "errorCode": error.code,
            "sharedAcrossClone": clone.is_cancelled()
        })))
    }
    .boxed()
}
