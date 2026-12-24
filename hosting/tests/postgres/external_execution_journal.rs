use flektor_hosting_testkit::FixturePort;
use std::env::var as EnvVar;
use std::process::Command;

use flektor_contracts::domain::{
    context::{ExecutionContext, ExecutionRef, NodeContext, ProductScope},
    error::CoreError,
};
use flektor_contracts::ports::ExecutionClaimsAndGatesStore;
use flektor_contracts::ports::{
    ExternalExecutionJournalClaim, ExternalExecutionJournalClaimOutcome,
    ExternalExecutionJournalRequest,
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresOptions, PostgresStorage, PostgresTls, TlsMode,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use testcontainers_modules::postgres::Postgres;

struct TestSecretResolver(String);

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle != "postgres/external-execution-journal" {
            return Err(OperatorError::new(
                "secret.not_found",
                "unknown test handle",
            ));
        }
        Ok(self.0.as_bytes().to_vec())
    }
}

#[tokio::test]
async fn external_execution_journal_claims_once_and_survives_pool_reopen() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL external execution journal: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL external execution journal: Docker is unavailable");
        return;
    }

    // Arrange
    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/external-execution-journal")
        .with_modules(PostgresBase::Minimal.modules())
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let store = PostgresStorage::connect(options.clone(), &resolver)
        .await
        .expect("connect PostgreSQL");
    store
        .migrate_schema()
        .await
        .expect("migrate PostgreSQL schema");
    let scope = ProductScope::new("tenant", "external-journal", "test").expect("scope");
    let execution = ExecutionRef::new("external-journal", "run-0").expect("execution");
    let metadata = ExecutionContext {
        scope,
        ..ExecutionContext::default()
    };
    let context = NodeContext::new().with_execution(&execution, "journal-invocation", &metadata);
    let request = ExternalExecutionJournalRequest {
        connector: "ssh".into(),
        invocation_id: context.execution.invocation_id.clone(),
        fingerprint: format!("sha256:{}", "b".repeat(64)),
    };

    // Act
    let (first, second) = tokio::join!(
        store.claim_external_execution(&context, request.clone()),
        store.claim_external_execution(&context, request.clone()),
    );
    let outcomes = [
        first.expect("first concurrent claim"),
        second.expect("second concurrent claim"),
    ];
    let claims = outcomes
        .iter()
        .filter(|outcome| {
            matches!(
                outcome,
                ExternalExecutionJournalClaimOutcome::Claimed { .. }
            )
        })
        .count();
    let in_progress = outcomes
        .iter()
        .filter(|outcome| {
            matches!(
                outcome,
                ExternalExecutionJournalClaimOutcome::InProgress { .. }
            )
        })
        .count();
    let claim = outcomes
        .into_iter()
        .find_map(|outcome| match outcome {
            ExternalExecutionJournalClaimOutcome::Claimed { claim } => Some(claim),
            _ => None,
        })
        .expect("one concurrent caller owns the claim");
    store
        .complete_external_execution(&context, &claim, br#"{"status":"finished"}"#)
        .await
        .expect("persist receipt");
    let reopened = PostgresStorage::connect(options.clone(), &resolver)
        .await
        .expect("reopen PostgreSQL authority");
    let completed = reopened
        .claim_external_execution(&context, request.clone())
        .await
        .expect("load completed receipt");
    let conflict = reopened
        .claim_external_execution(
            &context,
            ExternalExecutionJournalRequest {
                fingerprint: format!("sha256:{}", "c".repeat(64)),
                ..request
            },
        )
        .await
        .expect("detect invocation fingerprint conflict");
    let invalid_request = reopened
        .claim_external_execution(
            &context,
            ExternalExecutionJournalRequest {
                connector: "unknown".into(),
                invocation_id: "invalid-connector".into(),
                fingerprint: format!("sha256:{}", "e".repeat(64)),
            },
        )
        .await;
    let invalid_fingerprint = reopened
        .claim_external_execution(
            &context,
            ExternalExecutionJournalRequest {
                connector: "ssh".into(),
                invocation_id: "invalid-fingerprint".into(),
                fingerprint: "not-a-digest".into(),
            },
        )
        .await;
    let mut invalid_scope_context = NodeContext::new();
    invalid_scope_context
        .execution
        .scope
        .organization_id
        .clear();
    let invalid_scope = reopened
        .claim_external_execution(&invalid_scope_context, request_for("invalid-scope"))
        .await;
    let mut invalid_execution_context = NodeContext::new();
    invalid_execution_context.execution.scope = context.execution.scope.clone();
    let invalid_execution = reopened
        .claim_external_execution(&invalid_execution_context, request_for("invalid-execution"))
        .await;
    let invalid_claim = reopened
        .complete_external_execution(
            &context,
            &ExternalExecutionJournalClaim {
                claim_id: 0,
                request: request_for("invalid-claim"),
            },
            b"receipt",
        )
        .await;
    let empty_receipt = reopened
        .complete_external_execution(&context, &claim, b"")
        .await;
    let completed_again = reopened
        .complete_external_execution(&context, &claim, b"duplicate receipt")
        .await;
    let release_completed = reopened
        .release_external_execution_claim(&context, &claim)
        .await;

    let pending_request = ExternalExecutionJournalRequest {
        invocation_id: "uncertain-invocation".into(),
        connector: "ssh".into(),
        fingerprint: format!("sha256:{}", "d".repeat(64)),
    };
    let pending = reopened
        .claim_external_execution(&context, pending_request.clone())
        .await
        .expect("claim execution before a simulated crash");
    let ExternalExecutionJournalClaimOutcome::Claimed {
        claim: pending_claim,
    } = pending
    else {
        panic!("first pending claim must be acquired");
    };
    drop(store);
    drop(reopened);
    let after_restart = PostgresStorage::connect(options, &resolver)
        .await
        .expect("reopen after Host restart");
    let still_uncertain = after_restart
        .claim_external_execution(&context, pending_request)
        .await
        .expect("pending claim remains fenced after restart");
    after_restart
        .release_external_execution_claim(&context, &pending_claim)
        .await
        .expect("release claim after the caller abandons execution");
    let retry = after_restart
        .claim_external_execution(
            &context,
            ExternalExecutionJournalRequest {
                invocation_id: "uncertain-invocation".into(),
                connector: "ssh".into(),
                fingerprint: format!("sha256:{}", "d".repeat(64)),
            },
        )
        .await
        .expect("claim becomes available after explicit release");
    let ExternalExecutionJournalClaimOutcome::Claimed { claim: retry_claim } = retry else {
        panic!("released work must be claimable again");
    };
    let stale_release = after_restart
        .release_external_execution_claim(&context, &pending_claim)
        .await;
    let stale_completion = after_restart
        .complete_external_execution(&context, &pending_claim, b"stale result")
        .await;
    after_restart
        .release_external_execution_claim(&context, &retry_claim)
        .await
        .expect("release the replacement claim");
    let retry_after_release = after_restart
        .claim_external_execution(
            &context,
            ExternalExecutionJournalRequest {
                invocation_id: "uncertain-invocation".into(),
                connector: "ssh".into(),
                fingerprint: format!("sha256:{}", "d".repeat(64)),
            },
        )
        .await
        .expect("released replacement claim can be acquired");
    let ExternalExecutionJournalClaimOutcome::Claimed { claim: final_claim } = retry_after_release
    else {
        panic!("explicitly released work must be claimable again");
    };
    after_restart
        .release_external_execution_claim(&context, &final_claim)
        .await
        .expect("release final test claim");

    // Assert
    assert_eq!(claims, 1);
    assert_eq!(in_progress, 1);
    assert!(matches!(
        completed,
        ExternalExecutionJournalClaimOutcome::Completed { receipt }
            if receipt == br#"{"status":"finished"}"#
    ));
    assert_eq!(conflict, ExternalExecutionJournalClaimOutcome::Conflict);
    assert!(matches!(
        invalid_request,
        Err(CoreError::InvalidCommand { .. })
    ));
    assert!(matches!(
        invalid_fingerprint,
        Err(CoreError::InvalidCommand { .. })
    ));
    assert!(matches!(
        invalid_scope,
        Err(CoreError::InvalidCommand { .. })
    ));
    assert!(matches!(
        invalid_execution,
        Err(CoreError::InvalidCommand { .. })
    ));
    assert!(matches!(invalid_claim, Err(CoreError::InvalidFencing)));
    assert!(matches!(
        empty_receipt,
        Err(CoreError::InvalidCommand { .. })
    ));
    assert!(matches!(completed_again, Err(CoreError::ExecutionConflict)));
    assert!(matches!(
        release_completed,
        Err(CoreError::ExecutionConflict)
    ));
    assert!(matches!(stale_release, Err(CoreError::ExecutionConflict)));
    assert!(matches!(
        stale_completion,
        Err(CoreError::ExecutionConflict)
    ));
    assert!(matches!(
        still_uncertain,
        ExternalExecutionJournalClaimOutcome::InProgress { claim }
            if claim.claim_id == pending_claim.claim_id
    ));
}

fn request_for(invocation_id: &str) -> ExternalExecutionJournalRequest {
    ExternalExecutionJournalRequest {
        connector: "ssh".into(),
        invocation_id: invocation_id.into(),
        fingerprint: format!("sha256:{}", "a".repeat(64)),
    }
}
