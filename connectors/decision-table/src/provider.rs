use std::collections::{HashMap, VecDeque};
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use flektor_plugin_sdk::{
    Invocation, OperatorError, OperatorHandler, OperatorOutput, OperatorRegistration,
    StaticConnectorPackage, canonical_request_digest,
};
use serde_json::{Value, to_value};

use crate::decision_table::config::DecisionTableConfig;
use crate::decision_table::definition::{OWNER, descriptor, manifest, validator};
use crate::decision_table::evaluation::{DecisionError, DecisionEvaluator, DecisionTableAsset};

pub fn registration() -> OperatorRegistration {
    OperatorRegistration::new(descriptor(), Arc::new(DecisionTableHandler::default()))
        .with_validator(Arc::new(validator))
}

pub fn package() -> StaticConnectorPackage {
    StaticConnectorPackage::from_registrations_with_manifest(
        manifest(),
        vec![registration()],
        Arc::new(validator),
    )
}

const PARSED_ASSET_CACHE_CAPACITY: usize = 32;

#[derive(Default)]
struct DecisionTableHandler {
    assets: Mutex<AssetCache>,
    #[cfg(test)]
    parse_count: AtomicUsize,
}

#[derive(Default)]
struct AssetCache {
    entries: HashMap<String, Arc<DecisionTableAsset>>,
    order: VecDeque<String>,
}

impl AssetCache {
    fn insert(&mut self, digest: String, asset: Arc<DecisionTableAsset>) {
        if self.entries.contains_key(&digest) {
            return;
        }
        while self.entries.len() >= PARSED_ASSET_CACHE_CAPACITY {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
        self.order.push_back(digest.clone());
        self.entries.insert(digest, asset);
    }
}

impl DecisionTableHandler {
    fn asset(
        &self,
        digest: &str,
        payload: Value,
    ) -> Result<Arc<DecisionTableAsset>, DecisionError> {
        let Ok(mut assets) = self.assets.lock() else {
            return self.parse_asset(payload);
        };
        if let Some(asset) = assets.entries.get(digest) {
            return Ok(Arc::clone(asset));
        }
        let asset = self.parse_asset(payload)?;
        assets.insert(digest.to_owned(), Arc::clone(&asset));
        Ok(asset)
    }

    fn parse_asset(&self, payload: Value) -> Result<Arc<DecisionTableAsset>, DecisionError> {
        #[cfg(test)]
        self.parse_count.fetch_add(1, Ordering::Relaxed);
        DecisionTableAsset::parse(payload).map(Arc::new)
    }
}

#[async_trait]
impl OperatorHandler for DecisionTableHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let input = invocation
            .input
            .as_object()
            .ok_or_else(|| DecisionError::AssetInvalid.into_operator_error())?;
        let config = DecisionTableConfig::parse(input)
            .map_err(|_| DecisionError::AssetInvalid.into_operator_error())?;
        config.validate().map_err(|error| {
            if error.code == "FLEKTOR.DECISION.LIMIT_EXCEEDED" {
                DecisionError::LimitExceeded.into_operator_error()
            } else {
                DecisionError::AssetInvalid.into_operator_error()
            }
        })?;
        let pin = config.pin().map_err(DecisionError::into_operator_error)?;
        let resource = invocation
            .services
            .resources
            .resolve(&pin.resource_key())
            .map_err(|_| DecisionError::AssetNotFound.into_operator_error())?;
        let (resolved_digest, payload) = Self::asset_resource(resource)?;
        let actual_digest = canonical_request_digest(&payload)
            .map_err(|_| DecisionError::AssetInvalid.into_operator_error())?;
        if resolved_digest != actual_digest || pin.digest != actual_digest {
            return Err(DecisionError::AssetDigestMismatch.into_operator_error());
        }
        let asset = self
            .asset(&actual_digest, payload)
            .map_err(DecisionError::into_operator_error)?;
        let result = DecisionEvaluator::new(&asset)
            .evaluate(&config.values, &invocation.services)
            .map_err(DecisionError::into_operator_error)?;
        Ok(OperatorOutput {
            output: to_value(result)
                .map_err(|_| DecisionError::AssetInvalid.into_operator_error())?,
            metadata: [("connector".into(), Value::String(OWNER.into()))]
                .into_iter()
                .collect(),
            ..Default::default()
        })
    }
}

impl DecisionTableHandler {
    fn asset_resource(resource: Value) -> Result<(String, Value), OperatorError> {
        let Value::Object(mut object) = resource else {
            return Err(DecisionError::AssetInvalid.into_operator_error());
        };
        if object.len() != 2 {
            return Err(DecisionError::AssetInvalid.into_operator_error());
        }
        let digest = object
            .remove("digest")
            .and_then(|value| value.as_str().map(ToOwned::to_owned))
            .ok_or_else(|| DecisionError::AssetInvalid.into_operator_error())?;
        let payload = object
            .remove("payload")
            .ok_or_else(|| DecisionError::AssetInvalid.into_operator_error())?;
        Ok((digest, payload))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::panic::AssertUnwindSafe as PanicAssertUnwindSafe;
    use std::panic::catch_unwind as PanicCatchUnwind;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use flektor_plugin_sdk::{
        ConnectorPackage, ConnectorServices, Invocation, OperatorError, OperatorHandler,
        ResourceResolver, canonical_request_digest,
    };
    use serde_json::{Value, json};

    use super::{
        AssetCache, DecisionTableAsset, DecisionTableHandler, PARSED_ASSET_CACHE_CAPACITY, package,
        registration,
    };
    use crate::decision_table::definition::{KIND, OWNER, descriptor};

    #[derive(Clone)]
    struct FixedResourceResolver {
        values: BTreeMap<String, Value>,
    }

    impl FixedResourceResolver {
        fn with_asset(payload: &Value, digest: &str) -> Self {
            Self {
                values: BTreeMap::from([(
                    "asset:rules:1".into(),
                    json!({"digest": digest, "payload": payload}),
                )]),
            }
        }
    }

    impl ResourceResolver for FixedResourceResolver {
        fn resolve(&self, resource: &str) -> Result<Value, OperatorError> {
            self.values.get(resource).cloned().ok_or_else(|| {
                OperatorError::new("FLEKTOR.RESOURCE.NOT_FOUND", "resource unavailable")
            })
        }
    }

    struct InvocationFixture;

    impl InvocationFixture {
        fn payload() -> Value {
            json!({
                "format": "flektor.decision-table/v1",
                "hitPolicy": "first",
                "inputs": [{"name": "age", "type": "integer"}],
                "outputs": [{"name": "tier", "type": "string"}],
                "rules": [{"id": "adult", "when": {"age": {"gte": 18}}, "then": {"tier": "standard"}}]
            })
        }

        fn input(digest: &str) -> Value {
            json!({
                "asset": {"id": "rules", "version": 1, "digest": digest},
                "values": {"age": 42}
            })
        }

        fn invocation(input: Value, services: ConnectorServices) -> Invocation {
            Invocation {
                operation_kind: KIND.into(),
                input,
                services,
                ..Default::default()
            }
        }

        fn services(resource: Option<Value>) -> ConnectorServices {
            let payload = Self::payload();
            let digest = canonical_request_digest(&payload).expect("canonical digest");
            let resolver = resource
                .map(|value| FixedResourceResolver {
                    values: BTreeMap::from([("asset:rules:1".into(), value)]),
                })
                .unwrap_or_else(|| FixedResourceResolver::with_asset(&payload, &digest));
            ConnectorServices {
                resources: Arc::new(resolver),
                ..Default::default()
            }
        }
    }

    #[tokio::test]
    async fn handler_resolves_a_pinned_asset_and_returns_the_deterministic_result() {
        // Arrange
        let payload = InvocationFixture::payload();
        let digest = canonical_request_digest(&payload).expect("digest");
        let input = InvocationFixture::input(&digest);
        let services = InvocationFixture::services(None);
        let handler = registration().handler;

        // Act
        let result = handler
            .invoke(InvocationFixture::invocation(input, services))
            .await
            .expect("decision table invocation");

        // Assert
        assert_eq!(
            result.output,
            json!({"matched":["adult"],"output":{"tier":"standard"}})
        );
        assert_eq!(result.metadata["connector"], OWNER);
    }

    #[tokio::test]
    async fn handler_caches_only_verified_assets_and_reparses_changed_digests() {
        // Arrange
        let handler = DecisionTableHandler::default();
        let payload = InvocationFixture::payload();
        let digest = canonical_request_digest(&payload).expect("digest");
        let services = InvocationFixture::services(None);

        // Act
        let first = handler
            .invoke(InvocationFixture::invocation(
                InvocationFixture::input(&digest),
                services.clone(),
            ))
            .await
            .expect("first decision table invocation");
        let repeated = handler
            .invoke(InvocationFixture::invocation(
                InvocationFixture::input(&digest),
                services,
            ))
            .await
            .expect("repeated decision table invocation");
        let mut changed_payload = payload;
        changed_payload["rules"][0]["then"]["tier"] = json!("premium");
        let changed_digest = canonical_request_digest(&changed_payload).expect("changed digest");
        let changed_services = InvocationFixture::services(Some(json!({
            "digest": changed_digest,
            "payload": changed_payload
        })));
        let changed = handler
            .invoke(InvocationFixture::invocation(
                InvocationFixture::input(&changed_digest),
                changed_services,
            ))
            .await
            .expect("changed decision table invocation");

        // Assert
        assert_eq!(
            first.output,
            json!({"matched":["adult"],"output":{"tier":"standard"}})
        );
        assert_eq!(repeated.output, first.output);
        assert_eq!(
            changed.output,
            json!({"matched":["adult"],"output":{"tier":"premium"}})
        );
        assert_eq!(handler.parse_count.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn parsed_asset_cache_evicts_the_oldest_digest_at_capacity() {
        // Arrange
        let asset =
            Arc::new(DecisionTableAsset::parse(InvocationFixture::payload()).expect("valid asset"));
        let mut cache = AssetCache::default();

        // Act
        for index in 0..=PARSED_ASSET_CACHE_CAPACITY {
            cache.insert(format!("digest-{index}"), Arc::clone(&asset));
        }

        // Assert
        assert_eq!(cache.entries.len(), PARSED_ASSET_CACHE_CAPACITY);
        assert!(!cache.entries.contains_key("digest-0"));
        assert!(cache.entries.contains_key("digest-8"));
    }

    #[test]
    fn parsed_asset_cache_does_not_store_parse_failures() {
        // Arrange
        let handler = DecisionTableHandler::default();

        // Act
        let first = handler.asset("bad-digest", json!("not an asset"));
        let second = handler.asset("bad-digest", json!("not an asset"));

        // Assert
        assert!(first.is_err());
        assert!(second.is_err());
        assert_eq!(handler.parse_count.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn parsed_asset_cache_bypasses_a_poisoned_mutex() {
        // Arrange
        let handler = DecisionTableHandler::default();
        let poison = PanicCatchUnwind(PanicAssertUnwindSafe(|| {
            let _guard = handler.assets.lock().expect("cache lock");
            panic!("poison parsed asset cache");
        }));

        // Act
        let asset = handler.asset("verified-digest", InvocationFixture::payload());

        // Assert
        assert!(poison.is_err());
        assert!(asset.is_ok());
        assert_eq!(handler.parse_count.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn handler_reports_missing_assets_and_digest_mismatches_with_typed_codes() {
        // Arrange
        let missing = ConnectorServices::default();
        let payload = InvocationFixture::payload();
        let digest = canonical_request_digest(&payload).expect("digest");
        let wrong_digest = format!("sha256:{}", "0".repeat(64));
        let wrong_envelope = json!({"digest": wrong_digest, "payload": payload});
        let mismatch_services = InvocationFixture::services(Some(wrong_envelope));
        let malformed_services =
            InvocationFixture::services(Some(json!({"digest": "sha256:missing-payload"})));
        let handler = registration().handler;

        // Act
        let missing_result = handler
            .invoke(InvocationFixture::invocation(
                InvocationFixture::input(&digest),
                missing,
            ))
            .await
            .expect_err("missing asset");
        let mismatch_result = handler
            .invoke(InvocationFixture::invocation(
                InvocationFixture::input(&digest),
                mismatch_services,
            ))
            .await
            .expect_err("digest mismatch");
        let malformed_result = handler
            .invoke(InvocationFixture::invocation(
                InvocationFixture::input(&digest),
                malformed_services,
            ))
            .await
            .expect_err("malformed asset envelope");

        // Assert
        assert_eq!(missing_result.code, "FLEKTOR.DECISION.ASSET_NOT_FOUND");
        assert_eq!(
            mismatch_result.code,
            "FLEKTOR.DECISION.ASSET_DIGEST_MISMATCH"
        );
        assert_eq!(malformed_result.code, "FLEKTOR.DECISION.ASSET_INVALID");
    }

    #[test]
    fn descriptor_has_no_capability_requirement_and_package_identity_is_stable() {
        // Arrange
        let operator = descriptor();
        let package = package();

        // Act
        let requirements_are_empty = operator.capability_requirements.is_empty();
        let package_id = package.manifest().package_id.clone();

        // Assert
        assert!(requirements_are_empty);
        assert_eq!(package_id, OWNER);
        assert_eq!(package.operators().len(), 1);
    }
}
