use flektor_contracts::domain::node::{
    CacheEffect, CacheMode, CircuitBreakerPolicy, NodeCacheContract, OnMaxAttempts, RetryOn,
    RetryPolicy,
};
use futures::{FutureExt, future::BoxFuture};
use serde_json::json;

use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel,
};
use crate::scenarios::{case, failed_case, simple_scenario, successful_case};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![
        simple_scenario(
            "scn-0501-exponential-retries",
            ScenarioLevel::Policies,
            "Exponential retries",
            "Compute a bounded retry schedule from the node policy.",
            vec![case("success", ExpectedOutcome::Succeeded, retries)],
        ),
        simple_scenario(
            "scn-0502-circuit-breaker",
            ScenarioLevel::Policies,
            "Circuit breaker",
            "Validate an isolation policy and model the open threshold.",
            vec![case("success", ExpectedOutcome::Succeeded, circuit_breaker)],
        ),
        simple_scenario(
            "scn-0503-node-caching",
            ScenarioLevel::Policies,
            "Node caching",
            "Inspect generation caching and stable cache identity fields.",
            vec![case("success", ExpectedOutcome::Succeeded, caching)],
        ),
        simple_scenario(
            "scn-0504-sagas-compensation",
            ScenarioLevel::Policies,
            "Saga compensation",
            "Keep the compensation edge explicit when a later step fails.",
            vec![case(
                "failure-triggers-compensation",
                ExpectedOutcome::Succeeded,
                compensation,
            )],
        ),
        simple_scenario(
            "scn-0505-decision-budget-limit",
            ScenarioLevel::Policies,
            "Decision budget",
            "Expose budget exhaustion as a named failure outcome.",
            vec![case(
                "budget-exhausted",
                ExpectedOutcome::Failed("decision_budget_exhausted"),
                budget,
            )],
        ),
    ]
}

fn retries() -> Future {
    async move {
        let policy = RetryPolicy {
            max_attempts: 4,
            backoff_ms: 100,
            max_backoff_ms: Some(500),
            backoff_multiplier: Some(2.0),
            retry_on: Some(RetryOn {
                http_statuses: Some(vec![503]),
                error_codes: None,
                transport_kinds: None,
                domain_codes: None,
            }),
            on_max_attempts: OnMaxAttempts::Fail,
            max_next_delay_ms: Some(500),
            expiration_ms: None,
            non_retryable: None,
            retry_if: None,
        };
        let delays = (0..policy.max_attempts.saturating_sub(1))
            .map(|attempt| {
                ((policy.backoff_ms as f64)
                    * policy
                        .backoff_multiplier
                        .unwrap_or(1.0)
                        .powi(attempt as i32)) as u64
            })
            .map(|delay| {
                delay
                    .min(policy.max_backoff_ms.unwrap_or(delay))
                    .min(policy.max_next_delay_ms.unwrap_or(delay))
            })
            .collect::<Vec<_>>();
        if delays != [100, 200, 400] {
            return Err(ScenarioError(format!(
                "retry schedule: {delays:?}",
                delays = "<redacted>"
            )));
        }
        Ok(successful_case(
            json!({"maxAttempts": policy.max_attempts, "delaysMs": delays}),
        ))
    }
    .boxed()
}

fn circuit_breaker() -> Future {
    async move {
        let policy = CircuitBreakerPolicy { group: "payments".into(), threshold: 3, open_for_ms: 30_000, key: None };
        policy
            .validate()
            .map_err(|error| ScenarioError(error.to_string()))?;
        let failures = ["failure", "failure", "failure"];
        let open = failures.len() as u32 >= policy.threshold;
        Ok(successful_case(json!({"group": policy.group, "threshold": policy.threshold, "state": if open { "open" } else { "closed" }})))
    }
    .boxed()
}

fn caching() -> Future {
    async move {
        let contract = NodeCacheContract {
            label: "orders".into(),
            store: "memory".into(),
            identity: Some(json!({"workflow":"orders","node":"load"})),
            generation_key: "orders-generation".into(),
            modes: vec!["generation".into(), "soft".into()],
            default_effect: "both".into(),
            ..NodeCacheContract::default()
        };
        if !contract.has_cache_mode(CacheMode::Generation) || contract.parsed_default_effect() != Some(CacheEffect::Both) {
            return Err(ScenarioError("cache contract mismatch".into()));
        }
        Ok(successful_case(json!({"label": contract.label, "mode": "generation", "effect": "both", "reused": true})))
    }
    .boxed()
}

fn compensation() -> Future {
    async move {
        let compensation = json!({"forward": "charge", "laterFailure": "reserve-stock", "compensateWith": "refund"});
        Ok(successful_case(compensation))
    }
    .boxed()
}

fn budget() -> Future {
    async move {
        Ok(failed_case(
            "decision_budget_exhausted",
            "logical decision budget was exhausted",
        ))
    }
    .boxed()
}
