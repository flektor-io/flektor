//! Workflow start and trigger admission methods for the orchestrator.

use crate::contracts::ports::{AuthorizationPermission, InvocationReceipt};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{TriggerAdmissionReceipt, WorkflowDocument, WorkflowRegistration};
use crate::engine::StartOptions as EngineStartOptions;
use crate::kernel::{StartOptions as KernelStartOptions, engine_start_options};
use crate::worker::r#loop::Orchestrator;
use serde_json::Value;

impl Orchestrator {
    pub async fn preview_keyless_start_execution_id(
        &self,
        document: WorkflowDocument,
        input: JsonMap,
        workflow_context: JsonMap,
        options: KernelStartOptions,
    ) -> Result<String, CoreError> {
        self.authorize(
            &options.metadata,
            AuthorizationPermission::WorkflowStart,
            "workflow",
            &document.workflow.id,
        )
        .await?;
        self.engine.preview_keyless_start_execution_id(
            &document,
            input,
            &workflow_context,
            &engine_start_options(options),
        )
    }

    pub async fn preview_registered_keyless_start_execution_id(
        &self,
        registration: WorkflowRegistration,
        input: JsonMap,
        workflow_context: JsonMap,
        options: KernelStartOptions,
    ) -> Result<String, CoreError> {
        self.authorize(
            &options.metadata,
            AuthorizationPermission::WorkflowStart,
            "workflow",
            &registration.definition_id,
        )
        .await?;
        let mut engine_options = engine_start_options(options);
        self.engine.preview_registered_keyless_start_execution_id(
            &registration,
            input,
            &workflow_context,
            &mut engine_options,
        )
    }

    pub async fn start(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        input: JsonMap,
    ) -> Result<String, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowStart,
            "workflow",
            &document.workflow.id,
        )
        .await?;
        self.engine.start(context, document, input).await
    }

    pub async fn start_with_context(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        input: JsonMap,
        workflow_context: JsonMap,
    ) -> Result<String, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowStart,
            "workflow",
            &document.workflow.id,
        )
        .await?;
        self.engine
            .start_with_context(context, document, input, workflow_context)
            .await
    }

    pub async fn start_with_options(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        input: JsonMap,
        workflow_context: JsonMap,
        options: EngineStartOptions,
    ) -> Result<String, CoreError> {
        self.authorize(
            &options.metadata,
            AuthorizationPermission::WorkflowStart,
            "workflow",
            &document.workflow.id,
        )
        .await?;
        self.engine
            .start_with_options(context, document, input, workflow_context, options)
            .await
    }

    pub async fn start_with_kernel_options(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        input: JsonMap,
        workflow_context: JsonMap,
        options: KernelStartOptions,
    ) -> Result<String, CoreError> {
        self.authorize(
            &options.metadata,
            AuthorizationPermission::WorkflowStart,
            "workflow",
            &document.workflow.id,
        )
        .await?;
        let options = engine_start_options(options);
        self.engine
            .start_with_options(context, document, input, workflow_context, options)
            .await
    }

    pub async fn start_with_kernel_options_receipt(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        input: JsonMap,
        workflow_context: JsonMap,
        options: KernelStartOptions,
    ) -> Result<InvocationReceipt, CoreError> {
        self.authorize(
            &options.metadata,
            AuthorizationPermission::WorkflowStart,
            "workflow",
            &document.workflow.id,
        )
        .await?;
        let options = engine_start_options(options);
        self.engine
            .start_receipt_with_options(context, document, input, workflow_context, options)
            .await
    }

    pub async fn start_registered_with_kernel_options(
        &self,
        context: &NodeContext,
        registration: WorkflowRegistration,
        input: JsonMap,
        workflow_context: JsonMap,
        options: KernelStartOptions,
    ) -> Result<String, CoreError> {
        self.authorize(
            &options.metadata,
            AuthorizationPermission::WorkflowStart,
            "workflow",
            &registration.definition_id,
        )
        .await?;
        self.engine
            .start_registered_workflow(
                context,
                registration,
                input,
                workflow_context,
                engine_start_options(options),
            )
            .await
            .map(|receipt| receipt.execution.execution_id.to_string())
    }

    pub async fn start_registered_with_kernel_options_receipt(
        &self,
        context: &NodeContext,
        registration: WorkflowRegistration,
        input: JsonMap,
        workflow_context: JsonMap,
        options: KernelStartOptions,
    ) -> Result<InvocationReceipt, CoreError> {
        self.authorize(
            &options.metadata,
            AuthorizationPermission::WorkflowStart,
            "workflow",
            &registration.definition_id,
        )
        .await?;
        let engine_options = engine_start_options(options);
        self.engine
            .start_registered_workflow(
                context,
                registration,
                input,
                workflow_context,
                engine_options,
            )
            .await
    }

    /// Starts a registered child only when a worker slot can be reserved immediately.
    ///
    /// This path is for detached workflow calls: it never waits behind normal work, and `None`
    /// means the caller should report saturation without failing its own execution.
    pub async fn start_registered_best_effort_with_kernel_options_receipt(
        &self,
        context: &NodeContext,
        registration: WorkflowRegistration,
        input: JsonMap,
        workflow_context: JsonMap,
        options: KernelStartOptions,
    ) -> Result<Option<InvocationReceipt>, CoreError> {
        let Some(_permit) = self.admission_controller.try_acquire_best_effort() else {
            return Ok(None);
        };
        self.start_registered_with_kernel_options_receipt(
            context,
            registration,
            input,
            workflow_context,
            options,
        )
        .await
        .map(Some)
    }

    pub async fn start_with_trigger_options(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        trigger_id: &str,
        event: Value,
        workflow_context: JsonMap,
        options: KernelStartOptions,
    ) -> Result<TriggerAdmissionReceipt, CoreError> {
        self.authorize(
            &options.metadata,
            AuthorizationPermission::WorkflowStart,
            "workflow",
            &document.workflow.id,
        )
        .await?;
        Box::pin(self.engine.start_trigger_with_options(
            context,
            document,
            trigger_id,
            event,
            workflow_context,
            engine_start_options(options),
        ))
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Trigger delivery keeps event, workflow context, source identity, and admission options explicit across authorization and durable admission."
    )]
    pub async fn start_with_source_delivery_id(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        trigger_id: &str,
        event: Value,
        workflow_context: JsonMap,
        delivery_id: &str,
        options: KernelStartOptions,
    ) -> Result<TriggerAdmissionReceipt, CoreError> {
        self.authorize(
            &options.metadata,
            AuthorizationPermission::WorkflowStart,
            "workflow",
            &document.workflow.id,
        )
        .await?;
        Box::pin(self.engine.start_trigger_with_source_delivery_id(
            context,
            document,
            trigger_id,
            event,
            workflow_context,
            delivery_id,
            engine_start_options(options),
        ))
        .await
    }

    pub async fn flush_debounced_trigger_with_options(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        trigger_id: &str,
        token: &str,
        workflow_context: JsonMap,
        options: KernelStartOptions,
    ) -> Result<Option<TriggerAdmissionReceipt>, CoreError> {
        self.authorize(
            &options.metadata,
            AuthorizationPermission::WorkflowStart,
            "workflow",
            &document.workflow.id,
        )
        .await?;
        self.engine
            .flush_debounced_trigger_with_options(
                context,
                document,
                trigger_id,
                token,
                workflow_context,
                engine_start_options(options),
            )
            .await
    }
}
