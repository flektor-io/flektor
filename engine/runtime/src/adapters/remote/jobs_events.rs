use crate::adapters::remote::wire::{
    event_wait_wire, from_value, invoke, invoke_unit, job_control_wire, job_wire, serialize_error,
};
use crate::contracts::port_bridge::PortBridgeTransport;
use crate::contracts::ports::{
    EventIngressPort, EventIngressReceipt, EventIngressRequest, EventPort, EventWaitRequest,
    JobConsumer, JobControl, JobDelivery, JobQueue, QueueControlReceipt, QueueControlRequest,
};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::state::Job;
use async_trait::async_trait;
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration as TimeDuration;

#[derive(Clone)]
pub struct RemoteJobPort {
    transport: Arc<dyn PortBridgeTransport>,
    deliveries: Arc<Mutex<HashMap<(String, String), String>>>,
}

struct RemoteDeliveryControl {
    transport: Arc<dyn PortBridgeTransport>,
    delivery_id: String,
}

impl RemoteJobPort {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self {
            transport,
            deliveries: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn delivery_id(&self, context: &NodeContext) -> String {
        self.deliveries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(
                context.execution.execution.execution_id.to_string(),
                context.execution.invocation_id.clone(),
            ))
            .cloned()
            .unwrap_or_else(|| context.execution.invocation_id.clone())
    }
}

#[async_trait]
impl JobQueue for RemoteJobPort {
    async fn enqueue(&self, context: &NodeContext, job: Job) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "jobQueue",
            "enqueue",
            json!([job_wire(&job)]),
        )
        .await
    }

    async fn enqueue_after(
        &self,
        context: &NodeContext,
        job: Job,
        delay: TimeDuration,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "jobQueue",
            "enqueueAfter",
            json!([job_wire(&job), delay.as_millis()]),
        )
        .await
    }

    async fn control(
        &self,
        context: &NodeContext,
        request: QueueControlRequest,
    ) -> Result<QueueControlReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "jobQueue",
            "control",
            json!([serde_json::to_value(request).map_err(serialize_error)?]),
        )
        .await
        .and_then(from_value)
    }
}

#[async_trait]
impl JobConsumer for RemoteJobPort {
    async fn receive_batch(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        let value = invoke(
            &self.transport,
            context,
            "jobConsumer",
            "receiveBatch",
            json!([limit]),
        )
        .await?;
        let deliveries = value.as_array().ok_or_else(|| CoreError::Queue {
            reason: "remote consumer response is not an array".into(),
        })?;
        let mut result = Vec::with_capacity(deliveries.len());
        for delivery in deliveries {
            let delivery_id = delivery
                .get("deliveryId")
                .and_then(Value::as_str)
                .ok_or_else(|| CoreError::Queue {
                    reason: "remote delivery has no id".into(),
                })?
                .to_string();
            let job_value = delivery
                .get("job")
                .and_then(|job| job.get("payload"))
                .cloned()
                .or_else(|| delivery.get("job").cloned())
                .unwrap_or(Value::Null);
            let job: Job = from_value(job_value)?;
            self.deliveries
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(
                    (
                        job.execution.execution_id.to_string(),
                        job.invocation_id.to_string(),
                    ),
                    delivery_id.clone(),
                );
            result.push(JobDelivery {
                job,
                control: Arc::new(RemoteDeliveryControl {
                    transport: Arc::clone(&self.transport),
                    delivery_id,
                }),
            });
        }
        Ok(result)
    }
}

#[async_trait]
impl JobControl for RemoteDeliveryControl {
    async fn ack(&self, context: &NodeContext) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "jobControl",
            "ack",
            json!([job_control_wire(self.delivery_id.clone())]),
        )
        .await
    }

    async fn retry(
        &self,
        context: &NodeContext,
        error: &CoreError,
        delay: TimeDuration,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "jobControl",
            "retry",
            json!([
                job_control_wire(self.delivery_id.clone()),
                error.to_string(),
                delay.as_millis()
            ]),
        )
        .await
    }
}

#[async_trait]
impl JobControl for RemoteJobPort {
    async fn ack(&self, context: &NodeContext) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "jobControl",
            "ack",
            json!([job_control_wire(self.delivery_id(context))]),
        )
        .await
    }

    async fn retry(
        &self,
        context: &NodeContext,
        error: &CoreError,
        delay: TimeDuration,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "jobControl",
            "retry",
            json!([
                job_control_wire(self.delivery_id(context)),
                error.to_string(),
                delay.as_millis()
            ]),
        )
        .await
    }
}

pub struct RemoteEventPort {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteEventPort {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl EventPort for RemoteEventPort {
    async fn wait(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        name: &str,
        correlation_id: &str,
        timeout: TimeDuration,
    ) -> Result<Map<String, Value>, CoreError> {
        invoke(
            &self.transport,
            context,
            "eventPort",
            "wait",
            json!([resource, name, correlation_id, timeout.as_millis()]),
        )
        .await
        .and_then(from_value)
    }

    async fn register_wait(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        request: EventWaitRequest,
    ) -> Result<String, CoreError> {
        invoke(
            &self.transport,
            context,
            "eventPort",
            "registerWait",
            json!([resource, event_wait_wire(&request)]),
        )
        .await
        .and_then(from_value)
    }

    async fn cancel_wait(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        wait_id: &str,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "eventPort",
            "cancelWait",
            json!([resource, wait_id]),
        )
        .await
    }
}

pub struct RemoteEventIngressPort {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteEventIngressPort {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl EventIngressPort for RemoteEventIngressPort {
    async fn publish(
        &self,
        context: &NodeContext,
        request: EventIngressRequest,
    ) -> Result<EventIngressReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "eventPort",
            "publish",
            json!([request]),
        )
        .await
        .and_then(from_value)
    }

    async fn recover(&self, context: &NodeContext) -> Result<usize, CoreError> {
        invoke(&self.transport, context, "eventPort", "recover", json!([]))
            .await
            .and_then(from_value)
    }
}
