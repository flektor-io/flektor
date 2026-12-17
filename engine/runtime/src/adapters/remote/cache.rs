//! Remote cache port implementations.

use crate::adapters::remote::RemoteCacheControlPort;
use crate::adapters::remote::wire::{from_value, invoke, invoke_unit};
use std::future::Future as FutureFuture;
use std::pin::Pin as PinPin;

use crate::contracts::ports::CacheControlPort;
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use serde_json::json;

impl CacheControlPort for RemoteCacheControlPort {
    fn generation<'a>(
        &'a self,
        context: &'a NodeContext,
        generation_key: &'a str,
    ) -> PinPin<Box<dyn FutureFuture<Output = Result<i64, CoreError>> + Send + 'a>> {
        Box::pin(async move {
            invoke(
                &self.transport,
                context,
                "cacheControlPort",
                "generation",
                json!([generation_key]),
            )
            .await
            .and_then(from_value)
        })
    }

    fn is_disabled<'a>(
        &'a self,
        context: &'a NodeContext,
        node: &'a str,
    ) -> PinPin<Box<dyn FutureFuture<Output = Result<bool, CoreError>> + Send + 'a>> {
        Box::pin(async move {
            invoke(
                &self.transport,
                context,
                "cacheControlPort",
                "isDisabled",
                json!([node]),
            )
            .await
            .and_then(from_value)
        })
    }

    fn is_soft_miss<'a>(
        &'a self,
        context: &'a NodeContext,
        key: &'a str,
    ) -> PinPin<Box<dyn FutureFuture<Output = Result<bool, CoreError>> + Send + 'a>> {
        Box::pin(async move {
            invoke(
                &self.transport,
                context,
                "cacheControlPort",
                "isSoftMiss",
                json!([key]),
            )
            .await
            .and_then(from_value)
        })
    }

    fn add_member<'a>(
        &'a self,
        context: &'a NodeContext,
        index: &'a str,
        key: &'a str,
    ) -> PinPin<Box<dyn FutureFuture<Output = Result<(), CoreError>> + Send + 'a>> {
        Box::pin(async move {
            invoke_unit(
                &self.transport,
                context,
                "cacheControlPort",
                "addMember",
                json!([index, key]),
            )
            .await
        })
    }
}
