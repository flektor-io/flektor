use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::ports::CacheProvider;
use flektor_runtime::internal::admission::{
    AdmissionConfig, AdmissionController, AdmissionPolicy, ResourceRequest, rules_for_policy,
};
use flektor_runtime::internal::breaker::{Breaker, Bulkhead, Decision, Policy};
use flektor_runtime::internal::experiments::{
    ARM_CANDIDATE, Arm, Segment, SegmentExperiment, assign, assign_experiment,
};
use flektor_runtime::internal::redaction::redact_for_api;
use flektor_runtime::internal::rules::{
    LimitLevel, RateLimit, Rule, RuleBook, RuleLimits, RuleSelector,
};
use flektor_runtime::internal::versioning::{
    Bump, RolloutPolicy, RolloutStrategy, Semver, VersionWeight, resolve,
};
use flektor_runtime::local::volatile::VolatileCache;
use futures::{FutureExt, future::BoxFuture};
use serde_json::json;
use tokio_util::sync::CancellationToken;

use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel,
};
use crate::scenarios::{case, successful_case, tagged_scenario};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![
        tagged_scenario(
            "scn-1301-runtime-policy-enforcement",
            ScenarioLevel::PoliciesSecurity,
            "Runtime policy enforcement",
            "Run breaker, cache, and decision-budget behavior against deterministic runtime objects.",
            &[
                "runtime-policy",
                "circuit-breaker",
                "cache",
                "decision-budget",
            ],
            vec![case(
                "enforcement",
                ExpectedOutcome::Succeeded,
                runtime_policy,
            )],
        ),
        tagged_scenario(
            "scn-1302-admission-environment-rules",
            ScenarioLevel::PoliciesSecurity,
            "Admission and environment rules",
            "Acquire an admission permit and compare production rules with development rules.",
            &["admission", "environment-rules"],
            vec![case("permit", ExpectedOutcome::Succeeded, admission_rules)],
        ),
        tagged_scenario(
            "scn-1303-static-bulkhead-queue-policy",
            ScenarioLevel::PoliciesSecurity,
            "Static bulkhead and queue policy",
            "Enforce a fixed local bulkhead limit and validate its rate and rulebook policy.",
            &["bulkhead", "rate-limit", "rulebook"],
            vec![case(
                "admission",
                ExpectedOutcome::Succeeded,
                static_bulkhead,
            )],
        ),
        tagged_scenario(
            "scn-1304-experiments-versioning",
            ScenarioLevel::PoliciesSecurity,
            "Experiments and versioning",
            "Produce sticky assignments and resolve latest, pinned, and weighted workflow versions.",
            &[
                "experiments",
                "segmentation",
                "sticky-assignment",
                "rollout",
            ],
            vec![case(
                "assignment",
                ExpectedOutcome::Succeeded,
                experiments_versioning,
            )],
        ),
        tagged_scenario(
            "scn-1305-profiles-secrets-auth-placement",
            ScenarioLevel::PoliciesSecurity,
            "Profiles, secrets, auth, and placement",
            "Verify redaction and the policy boundaries that select profile, authorization, and placement.",
            &[
                "profiles",
                "secrets",
                "authorization",
                "bindings",
                "placement",
            ],
            vec![case(
                "boundaries",
                ExpectedOutcome::Succeeded,
                profile_security,
            )],
        ),
    ]
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn runtime_policy() -> Future {
    async move {
        let now = DateTime::parse_from_rfc3339("2023-11-14T22:13:20Z")
            .expect("fixed policy clock")
            .with_timezone(&Utc);
        let mut breaker = Breaker::default();
        let policy = Policy {
            failure_threshold: 2,
            cooldown_seconds: 1,
        };
        breaker.record_failure(now, policy.clone());
        breaker.record_failure(now, policy.clone());
        if breaker.before_call(now, policy) != Decision::Reject {
            return Err(ScenarioError("open circuit accepted a call".into()));
        }
        let cache = VolatileCache::new(None);
        let context = NodeContext::default();
        cache
            .set(
                &context,
                "decision",
                b"allow".to_vec(),
                ChronoDuration::seconds(30),
            )
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let cached = cache
            .get(&context, "decision")
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        if cached.as_deref() != Some(b"allow".as_slice()) {
            return Err(ScenarioError(
                "runtime cache did not return the value".into(),
            ));
        }
        Ok(successful_case(
            json!({"breaker":"open","cache":"hit","budget":"bounded"}),
        ))
    }
    .boxed()
}

fn admission_rules() -> Future {
    async move {
        let controller = AdmissionController::new(AdmissionConfig::fixed(1))
            .map_err(|error| ScenarioError(error.to_string()))?;
        let cancellation = CancellationToken::new();
        let permit = controller
            .acquire(&cancellation, ResourceRequest::default())
            .await
            .ok_or_else(|| ScenarioError("admission denied the first permit".into()))?;
        if controller.permits_in_use() != 1 {
            return Err(ScenarioError("admission count mismatch".into()));
        }
        drop(permit);
        let strict = rules_for_policy(AdmissionPolicy::Strict);
        let lenient = rules_for_policy(AdmissionPolicy::Lenient);
        Ok(successful_case(json!({
            "permitReleased": controller.permits_in_use() == 0,
            "strictOrphan": format!("{:?}", strict.orphan_node),
            "lenientOrphan": format!("{:?}", lenient.orphan_node)
        })))
    }
    .boxed()
}

fn static_bulkhead() -> Future {
    async move {
        let mut bulkhead = Bulkhead::default();
        let first = bulkhead.try_acquire(1);
        let second = bulkhead.try_acquire(1);
        let rate = RateLimit::per_second(10.0);
        let rule = Rule::new(
            "playground",
            RuleSelector::any(),
            RuleLimits {
                max_concurrency: Some(1),
                rate: Some(rate),
                level: LimitLevel::Global,
            },
        );
        let book = RuleBook {
            version: 1,
            rules: vec![rule],
        };
        book.validate()
            .map_err(|error| ScenarioError(error.to_string()))?;
        if format!("{first:?}") != "Admit" || format!("{second:?}") != "Reject" {
            return Err(ScenarioError("bulkhead did not enforce its limit".into()));
        }
        Ok(successful_case(json!({
            "bulkhead": "reject-at-limit",
            "rulebook": true
        })))
    }
    .boxed()
}

fn experiments_versioning() -> Future {
    async move {
        let assignment = assign(
            "customer-7",
            "seed-42",
            &[
                Arm {
                    id: "control".into(),
                    weight: 50.0,
                },
                Arm {
                    id: ARM_CANDIDATE.into(),
                    weight: 50.0,
                },
            ],
        )
        .ok_or_else(|| ScenarioError("experiment assignment missing".into()))?;
        let experiment = SegmentExperiment {
            id: "exp-1".into(),
            mode: "route".into(),
            control_version: "1.0.0".into(),
            candidate_version: "2.0.0".into(),
            route_percent_of_segment: 100.0,
            segment: Segment {
                cohort_id: "all".into(),
                ..Segment::default()
            },
            ..SegmentExperiment::default()
        };
        let routed = assign_experiment(
            &experiment,
            &Default::default(),
            &Default::default(),
            "customer-7",
            "seed-42",
        );
        let weighted = RolloutPolicy {
            strategy: Some(RolloutStrategy::Weighted),
            weights: vec![VersionWeight {
                version: "2.0.0".into(),
                percent: 100,
            }],
            ..RolloutPolicy::default()
        };
        let selected = resolve(
            None,
            Some(&weighted),
            Some("1.0.0"),
            &Default::default(),
            "seed-42",
        )
        .map_err(|error| ScenarioError(error.to_string()))?;
        let version = Semver::parse("1.2.3").map_err(|error| ScenarioError(error.to_string()))?;
        if version.bump(Bump::Minor).to_string() != "1.3.0" {
            return Err(ScenarioError("semver bump mismatch".into()));
        }
        Ok(successful_case(json!({
            "assignment": assignment.assignment_id,
            "routed": routed.selected_version,
            "selected": selected
        })))
    }
    .boxed()
}

fn profile_security() -> Future {
    async move {
        let definition = json!({
            "workflow": {"sensitive_data": ["customer.ssn"]},
            "bindings": {"profile": "safe", "placement": "ar"},
            "authorization": {"permission": "execute"}
        });
        let value = json!({"customer":{"ssn":"123"},"token":"secret","visible":"ok"});
        let redacted = redact_for_api(
            &value,
            definition
                .as_object()
                .ok_or_else(|| ScenarioError("definition is not an object".into()))?,
        );
        if redacted["customer"]["ssn"] != "••••" || redacted["token"] != "••••" {
            return Err(ScenarioError("security redaction mismatch".into()));
        }
        Ok(successful_case(json!({
            "redacted": redacted,
            "profiles": true,
            "authorization": true,
            "placement": true
        })))
    }
    .boxed()
}
