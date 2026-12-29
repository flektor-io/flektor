//! Remote workflow port implementations.

use crate::adapters::remote::wire::{from_value, invoke, invoke_unit};
use crate::adapters::remote::{
    RemoteDurablePromisePort, RemoteHumanTaskPort, RemoteSchedulerAdapter, RemoteTimerPort,
    RemoteWorkflowCallPort,
};

use crate::contracts::ports::{
    AwakeableTokenDeliveryKey, DurablePromisePort, HumanTaskPort, ScheduleRequest,
    SchedulerAdapter, TimerPort, WorkflowCallPort, WorkflowCallRequest, WorkflowCallResponse,
};
use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::node::{PromiseCombinator, PromiseRef};
use crate::domain::state::{
    DurablePromise, ErrorEvent, HumanTaskCompletion, HumanTaskReceipt, HumanTaskRef, HumanTaskSpec,
    HumanTaskView, NodeClaim, PromiseComposition, PromiseReceipt, PromiseToken, PromiseView,
};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::time::Duration;

#[async_trait]
impl WorkflowCallPort for RemoteWorkflowCallPort {
    async fn call(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        request: WorkflowCallRequest,
    ) -> Result<WorkflowCallResponse, CoreError> {
        invoke(
            &self.transport,
            context,
            "workflowCallPort",
            "call",
            json!([resource, request]),
        )
        .await
        .and_then(from_value)
    }
}

#[async_trait]
impl TimerPort for RemoteTimerPort {
    async fn wait(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        duration: Duration,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "timerPort",
            "wait",
            json!([resource, duration.as_millis()]),
        )
        .await
    }
}

#[async_trait]
impl SchedulerAdapter for RemoteSchedulerAdapter {
    async fn schedule(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        request: ScheduleRequest,
    ) -> Result<String, CoreError> {
        invoke(
            &self.transport,
            context,
            "schedulerAdapter",
            "schedule",
            json!([resource, request]),
        )
        .await
        .and_then(from_value)
    }

    async fn cancel(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        schedule_id: &str,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "schedulerAdapter",
            "cancel",
            json!([resource, schedule_id]),
        )
        .await
    }
}

#[async_trait]
impl DurablePromisePort for RemoteDurablePromisePort {
    async fn create(
        &self,
        context: &NodeContext,
        promise: PromiseRef,
        expires_in: Option<Duration>,
    ) -> Result<(DurablePromise, Option<PromiseToken>), CoreError> {
        let value = invoke(
            &self.transport,
            context,
            "durablePromisePort",
            "create",
            json!([promise, expires_in.map(|value| value.as_millis())]),
        )
        .await?;
        let durable = from_value(
            value
                .get("promise")
                .cloned()
                .unwrap_or_else(|| value.clone()),
        )?;
        let token = value
            .get("token")
            .or_else(|| value.get("promiseToken"))
            .and_then(Value::as_str)
            .map(PromiseToken::parse)
            .transpose()?;
        Ok((durable, token))
    }

    async fn await_promise(
        &self,
        context: &NodeContext,
        promise: &PromiseRef,
        timeout: Option<Duration>,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "durablePromisePort",
            "await",
            json!([promise, timeout.map(|value| value.as_millis())]),
        )
        .await
    }

    async fn resolve(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        value: Value,
    ) -> Result<PromiseReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "durablePromisePort",
            "resolve",
            json!([token.as_str(), value]),
        )
        .await
        .and_then(from_value)
    }

    async fn resolve_owned(
        &self,
        context: &NodeContext,
        claim: &NodeClaim,
        promise: &PromiseRef,
        value: Value,
    ) -> Result<PromiseReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "durablePromisePort",
            "resolveOwned",
            json!([claim, promise, value]),
        )
        .await
        .and_then(from_value)
    }

    async fn reject_owned(
        &self,
        context: &NodeContext,
        claim: &NodeClaim,
        promise: &PromiseRef,
        error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "durablePromisePort",
            "rejectOwned",
            json!([claim, promise, error]),
        )
        .await
        .and_then(from_value)
    }

    async fn create_awakeable_owned(
        &self,
        context: &NodeContext,
        claim: &NodeClaim,
        key: &AwakeableTokenDeliveryKey,
        promise: PromiseRef,
        expires_in: Option<Duration>,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "durablePromisePort",
            "createAwakeableOwned",
            json!([
                claim,
                key,
                promise,
                expires_in.map(|value| value.as_millis())
            ]),
        )
        .await
    }

    async fn recover_awakeable_token_owned(
        &self,
        context: &NodeContext,
        claim: &NodeClaim,
        key: &AwakeableTokenDeliveryKey,
    ) -> Result<PromiseToken, CoreError> {
        invoke(
            &self.transport,
            context,
            "durablePromisePort",
            "recoverAwakeableTokenOwned",
            json!([claim, key]),
        )
        .await
        .and_then(|value| {
            value
                .as_str()
                .ok_or_else(|| CoreError::Message {
                    message: "awakeable token reply is not a string".into(),
                })
                .and_then(PromiseToken::parse)
        })
    }

    async fn acknowledge_awakeable_delivery(
        &self,
        context: &NodeContext,
        key: &AwakeableTokenDeliveryKey,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "durablePromisePort",
            "acknowledgeAwakeableDelivery",
            json!([key]),
        )
        .await
    }

    async fn resolve_external(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        value: Value,
    ) -> Result<PromiseReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "durablePromisePort",
            "resolveExternal",
            json!([token.as_str(), value]),
        )
        .await
        .and_then(from_value)
    }

    async fn reject(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "durablePromisePort",
            "reject",
            json!([token.as_str(), error]),
        )
        .await
        .and_then(from_value)
    }

    async fn reject_external(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "durablePromisePort",
            "rejectExternal",
            json!([token.as_str(), error]),
        )
        .await
        .and_then(from_value)
    }

    async fn resolve_external_idempotent(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        idempotency_key: &str,
        content_digest: &str,
        value: Value,
    ) -> Result<PromiseReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "durablePromisePort",
            "resolveExternalIdempotent",
            json!([token.as_str(), idempotency_key, content_digest, value]),
        )
        .await
        .and_then(from_value)
    }

    async fn reject_external_idempotent(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        idempotency_key: &str,
        content_digest: &str,
        error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "durablePromisePort",
            "rejectExternalIdempotent",
            json!([token.as_str(), idempotency_key, content_digest, error]),
        )
        .await
        .and_then(from_value)
    }

    async fn peek(
        &self,
        context: &NodeContext,
        promise: &PromiseRef,
    ) -> Result<Option<PromiseView>, CoreError> {
        invoke(
            &self.transport,
            context,
            "durablePromisePort",
            "peek",
            json!([promise]),
        )
        .await
        .and_then(from_value)
    }

    async fn cancel(
        &self,
        context: &NodeContext,
        promise: &PromiseRef,
        reason: &str,
    ) -> Result<bool, CoreError> {
        invoke(
            &self.transport,
            context,
            "durablePromisePort",
            "cancel",
            json!([promise, reason]),
        )
        .await
        .and_then(from_value)
    }

    async fn await_composition(
        &self,
        context: &NodeContext,
        composition: PromiseCombinator,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "durablePromisePort",
            "awaitComposition",
            json!([composition]),
        )
        .await
    }

    async fn peek_composition(
        &self,
        context: &NodeContext,
        composition: &PromiseCombinator,
    ) -> Result<Option<PromiseComposition>, CoreError> {
        invoke(
            &self.transport,
            context,
            "durablePromisePort",
            "peekComposition",
            json!([composition]),
        )
        .await
        .and_then(from_value)
    }
}

#[async_trait]
impl HumanTaskPort for RemoteHumanTaskPort {
    async fn create_task(
        &self,
        context: &NodeContext,
        execution: ExecutionRef,
        node_id: &str,
        spec: &HumanTaskSpec,
    ) -> Result<HumanTaskRef, CoreError> {
        invoke(
            &self.transport,
            context,
            "humanTaskPort",
            "createTask",
            json!([execution, node_id, spec]),
        )
        .await
        .and_then(from_value)
    }

    async fn await_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "humanTaskPort",
            "awaitTask",
            json!([execution, task_id]),
        )
        .await
    }

    async fn complete_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<HumanTaskReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "humanTaskPort",
            "completeTask",
            json!([execution, task_id, completion]),
        )
        .await
        .and_then(from_value)
    }

    async fn reject_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<HumanTaskReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "humanTaskPort",
            "rejectTask",
            json!([execution, task_id, completion]),
        )
        .await
        .and_then(from_value)
    }

    async fn expire_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
    ) -> Result<HumanTaskReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "humanTaskPort",
            "expireTask",
            json!([execution, task_id]),
        )
        .await
        .and_then(from_value)
    }

    async fn cancel_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        reason: &str,
    ) -> Result<HumanTaskReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "humanTaskPort",
            "cancelTask",
            json!([execution, task_id, reason]),
        )
        .await
        .and_then(from_value)
    }

    async fn peek_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
    ) -> Result<Option<HumanTaskView>, CoreError> {
        invoke(
            &self.transport,
            context,
            "humanTaskPort",
            "peekTask",
            json!([execution, task_id]),
        )
        .await
        .and_then(from_value)
    }

    async fn list_tasks(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<HumanTaskView>, CoreError> {
        invoke(
            &self.transport,
            context,
            "humanTaskPort",
            "listTasks",
            json!([execution]),
        )
        .await
        .and_then(from_value)
    }
}
