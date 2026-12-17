use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command as FixtureCommand;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::process::Command as ProcessCommand;

use async_trait::async_trait;
use flektor_connector_shell_provider::ShellProvider;
use flektor_hosting_testkit::{MassCancellationHarness, RedactionProbe};
use flektor_plugin_sdk::{
    CancellationContext, ConnectorHostContext, ConnectorPackage, Invocation,
    InvocationExecutionJournalProvider, InvocationJournalClaim, InvocationJournalOutcome,
    InvocationReservation, InvocationReservationProvider, OperatorError, OperatorHandler,
    SecretHandleResolver,
};
use serde_json::json;
use tokio::sync::Mutex;

#[derive(Default)]
struct ReservationCounts {
    acquired: AtomicUsize,
    released: AtomicUsize,
    retained: AtomicUsize,
}

struct TestReservationProvider(Arc<ReservationCounts>);

struct TestReservation(Arc<ReservationCounts>);

type JournalEntries = BTreeMap<String, (i64, Option<Vec<u8>>)>;

#[derive(Default)]
struct JournalState {
    next_id: AtomicUsize,
    entries: Mutex<JournalEntries>,
}

struct TestJournalProvider(Arc<JournalState>);

#[async_trait]
impl InvocationReservationProvider for TestReservationProvider {
    async fn acquire(
        &self,
        connector: &str,
        resource_scope: &str,
        max_concurrent: u32,
    ) -> Result<Box<dyn InvocationReservation>, OperatorError> {
        assert_eq!(connector, "shell");
        assert_eq!(resource_scope, "shell");
        assert!(max_concurrent > 0);
        self.0.acquired.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(TestReservation(Arc::clone(&self.0))))
    }
}

#[async_trait]
impl InvocationReservation for TestReservation {
    async fn release(self: Box<Self>) -> Result<(), OperatorError> {
        self.0.released.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn retain_on_uncertain(self: Box<Self>) -> Result<(), OperatorError> {
        self.0.retained.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[async_trait]
impl InvocationExecutionJournalProvider for TestJournalProvider {
    async fn claim(&self, fingerprint: &str) -> Result<InvocationJournalOutcome, OperatorError> {
        let mut entries = self.0.entries.lock().await;
        if let Some((_, Some(receipt))) = entries.get(fingerprint) {
            return Ok(InvocationJournalOutcome::Completed {
                receipt: receipt.clone(),
            });
        }
        if let Some((claim_id, None)) = entries.get(fingerprint) {
            return Ok(InvocationJournalOutcome::InProgress {
                claim: InvocationJournalClaim {
                    claim_id: *claim_id,
                    fingerprint: fingerprint.into(),
                },
            });
        }
        let claim_id = i64::try_from(self.0.next_id.fetch_add(1, Ordering::Relaxed) + 1)
            .map_err(|_| OperatorError::new("INTERNAL", "journal test id overflow"))?;
        entries.insert(fingerprint.into(), (claim_id, None));
        Ok(InvocationJournalOutcome::Claimed {
            claim: InvocationJournalClaim {
                claim_id,
                fingerprint: fingerprint.into(),
            },
        })
    }

    async fn complete(
        &self,
        claim: InvocationJournalClaim,
        receipt: Vec<u8>,
    ) -> Result<(), OperatorError> {
        let mut entries = self.0.entries.lock().await;
        let Some((claim_id, stored_receipt)) = entries.get_mut(&claim.fingerprint) else {
            return Err(OperatorError::new("INTERNAL", "journal claim is missing"));
        };
        if *claim_id != claim.claim_id || stored_receipt.is_some() {
            return Err(OperatorError::new("INTERNAL", "journal claim is stale"));
        }
        *stored_receipt = Some(receipt);
        Ok(())
    }

    async fn release(&self, claim: InvocationJournalClaim) -> Result<(), OperatorError> {
        let mut entries = self.0.entries.lock().await;
        if entries
            .get(&claim.fingerprint)
            .is_some_and(|(claim_id, receipt)| *claim_id == claim.claim_id && receipt.is_none())
        {
            entries.remove(&claim.fingerprint);
            Ok(())
        } else {
            Err(OperatorError::new("INTERNAL", "journal claim is stale"))
        }
    }
}

struct TestSecrets;

impl SecretHandleResolver for TestSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        match handle {
            "TOKEN" => Ok(b"shell-promotion-secret-sentinel".to_vec()),
            _ => Err(OperatorError::new(
                "SECRET_NOT_FOUND",
                "missing test secret",
            )),
        }
    }

    fn resolve_for_organization(
        &self,
        organization: &str,
        handle: &str,
    ) -> Result<Vec<u8>, OperatorError> {
        if organization == "org" {
            self.resolve(handle)
        } else {
            Err(OperatorError::capability_unauthorized("secret handle"))
        }
    }
}
#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
fn create_fifo(path: &Path) {
    let executable = ["/usr/bin/mkfifo", "/bin/mkfifo"]
        .into_iter()
        .find(|candidate| Path::new(candidate).is_file())
        .expect("mkfifo fixture utility");
    let status = FixtureCommand::new(executable)
        .arg(path)
        .status()
        .expect("create FIFO fixture");
    assert!(status.success());
}
#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
fn shell_package() -> Arc<dyn OperatorHandler> {
    let package = ShellProvider::configured_package(
        json!({
            "allowedExecutables": [{"path": "/bin/sh"}],
            "maxConcurrent": 16,
            "hermeticNetwork": false
        }),
        true,
    )
    .expect("configured Shell provider");
    Arc::clone(
        package.operators()[0]
            .in_process
            .as_ref()
            .expect("configured Shell handler"),
    )
}

fn shell_invocation(
    arguments: Vec<String>,
    cancellation: CancellationContext,
    reservations: Arc<ReservationCounts>,
) -> Invocation {
    let host_context = Arc::new(
        ConnectorHostContext::new(
            "org/project/test",
            Some(Arc::new(TestReservationProvider(Arc::clone(&reservations)))),
        )
        .with_journal_provider(Some(Arc::new(TestJournalProvider(Arc::new(
            JournalState::default(),
        ))))),
    );
    shell_invocation_with_context(arguments, cancellation, host_context)
}

fn shell_invocation_with_context(
    arguments: Vec<String>,
    cancellation: CancellationContext,
    host_context: Arc<ConnectorHostContext>,
) -> Invocation {
    let mut invocation = Invocation {
        input: json!({
            "command": "/bin/sh",
            "args": arguments,
            "timeoutMs": 30_000,
            "maxOutputBytes": 128
        }),
        metadata: BTreeMap::from([
            ("organizationId".into(), json!("org")),
            ("flektor.scopeKey".into(), json!(host_context.scope_key())),
        ]),
        ..Invocation::default()
    };
    invocation.services.cancellation = Arc::new(cancellation);
    invocation.services.secrets = Arc::new(TestSecrets);
    invocation.services.host_context = Some(host_context);
    invocation
}

#[tokio::test]
async fn shell_promotion_executes_redacts_and_returns_typed_errors() {
    // Arrange
    let handler = shell_package();
    let reservations = Arc::new(ReservationCounts::default());
    let redaction_probe = RedactionProbe::new(["shell-promotion-secret-sentinel"]);
    let mut invocation = shell_invocation(
        vec![
            "-c".into(),
            "printf '%s' \"$TOKEN\"".into(),
            "shell-fixture".into(),
        ],
        CancellationContext::default(),
        Arc::clone(&reservations),
    );
    invocation.input["secretEnvironment"] = json!({"TOKEN": "@secret.TOKEN"});

    // Act
    let output = handler
        .invoke(invocation)
        .await
        .expect("configured Shell operation succeeds");
    let failed = handler
        .invoke(shell_invocation(
            vec!["-c".into(), "exit 23".into(), "shell-fixture".into()],
            CancellationContext::default(),
            Arc::clone(&reservations),
        ))
        .await
        .expect_err("nonzero shell exit is a typed external error");

    // Assert
    assert_eq!(output.output["stdout"], "*****");
    assert!(redaction_probe.assert_absent(&output).is_ok());
    assert!(redaction_probe.assert_absent(&failed).is_ok());
    assert_eq!(failed.code, "EXTERNAL_REMOTE_FAILED");
    assert_eq!(reservations.acquired.load(Ordering::Relaxed), 2);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 2);
    assert_eq!(reservations.retained.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn shell_promotion_adopts_a_completed_receipt_without_rerunning_the_process() {
    // Arrange
    let handler = shell_package();
    let reservations = Arc::new(ReservationCounts::default());
    let journal = Arc::new(JournalState::default());
    let host_context = Arc::new(
        ConnectorHostContext::new(
            "org/project/test",
            Some(Arc::new(TestReservationProvider(Arc::clone(&reservations)))),
        )
        .with_journal_provider(Some(Arc::new(TestJournalProvider(Arc::clone(&journal))))),
    );
    let arguments = vec![
        "-c".into(),
        "printf '%s' \"$TOKEN\"".into(),
        "shell-replay-fixture".into(),
    ];
    let mut first = shell_invocation_with_context(
        arguments.clone(),
        CancellationContext::default(),
        Arc::clone(&host_context),
    );
    first.input["secretEnvironment"] = json!({"TOKEN": "@secret.TOKEN"});
    let mut retry =
        shell_invocation_with_context(arguments, CancellationContext::default(), host_context);
    retry.input["secretEnvironment"] = json!({"TOKEN": "@secret.TOKEN"});

    // Act
    let first_output = handler
        .invoke(first)
        .await
        .expect("first Shell process execution");
    let recovered_output = handler
        .invoke(retry)
        .await
        .expect("completed Shell process receipt is adopted");

    // Assert
    assert_eq!(first_output.output, recovered_output.output);
    assert_eq!(reservations.acquired.load(Ordering::Relaxed), 2);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 2);
    assert_eq!(journal.entries.lock().await.len(), 1);
}

#[tokio::test]
async fn shell_mass_cancellation_uses_the_provider_fault_kit_and_releases_resources() {
    // Arrange
    let handler = shell_package();
    let reservations = Arc::new(ReservationCounts::default());
    let directory = tempfile::tempdir().expect("Shell cancellation fixture directory");
    let wait_fifo = directory.path().join("wait");
    create_fifo(&wait_fifo);
    let pid_files = Arc::new(
        (0..16)
            .map(|index| directory.path().join(format!("shell-{index}.pid")))
            .collect::<Vec<PathBuf>>(),
    );
    let inspection_pid_files = Arc::clone(&pid_files);
    let harness = MassCancellationHarness::new(16, 0x38_165).expect("cancellation harness");
    let observed_external_cancellations = Arc::new(AtomicUsize::new(0));
    let cancellation_count = Arc::clone(&observed_external_cancellations);
    let invocation_reservations = Arc::clone(&reservations);
    let invocation_handler = Arc::clone(&handler);
    let invocation_fifo = wait_fifo.to_string_lossy().into_owned();

    // Act
    let report = harness
        .run(move |index, cancellation| {
            let handler = Arc::clone(&invocation_handler);
            let reservations = Arc::clone(&invocation_reservations);
            let pid_file = pid_files[index].to_string_lossy().into_owned();
            let wait_fifo = invocation_fifo.clone();
            let observed_cancellations = Arc::clone(&cancellation_count);
            async move {
                let invocation = shell_invocation(
                    vec![
                        "-c".into(),
                        "printf '%s' \"$$\" > \"$1\"; read -r _ < \"$2\"".into(),
                        "shell-fixture".into(),
                        pid_file,
                        wait_fifo,
                    ],
                    cancellation,
                    reservations,
                );
                match handler.invoke(invocation).await.map(|_| ()) {
                    Err(error) if error.code == "EXTERNAL_CANCELLED" => {
                        observed_cancellations.fetch_add(1, Ordering::Relaxed);
                        Err(OperatorError::cancelled())
                    }
                    result => result,
                }
            }
        })
        .await;

    // Assert
    assert_eq!(report.started, 16);
    assert_eq!(report.cancelled, 16, "{report:?}");
    assert_eq!(report.failed, 0, "{report:?}");
    assert!(report.is_clean(), "{report:?}");
    assert_eq!(observed_external_cancellations.load(Ordering::Relaxed), 16);
    assert_eq!(reservations.acquired.load(Ordering::Relaxed), 16);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 16);
    assert_eq!(reservations.retained.load(Ordering::Relaxed), 0);
    for path in inspection_pid_files.iter() {
        if let Ok(pid) = fs::read_to_string(path) {
            let process_listing = ProcessCommand::new("/bin/ps")
                .args(["-o", "pid=", "-p", pid.trim()])
                .output()
                .await
                .expect("inspect a cancelled Shell process");
            assert!(process_listing.stdout.is_empty(), "process {pid} survived");
        }
    }
}

#[tokio::test]
async fn shell_private_working_directory_is_removed_after_an_error() {
    // Arrange
    let handler = shell_package();
    let reservations = Arc::new(ReservationCounts::default());
    let directory = tempfile::tempdir().expect("Shell working directory fixture");
    let capture = directory.path().join("cwd.txt");
    let mut invocation = shell_invocation(
        vec![
            "-c".into(),
            "pwd > \"$1\"; exit 23".into(),
            "shell-fixture".into(),
            capture.to_string_lossy().into_owned(),
        ],
        CancellationContext::default(),
        reservations,
    );
    invocation.input["workingDirectory"] = json!("workspace");

    // Act
    let error = handler
        .invoke(invocation)
        .await
        .expect_err("nonzero shell exit is reported");

    // Assert
    assert_eq!(error.code, "EXTERNAL_REMOTE_FAILED");
    let working_directory = fs::read_to_string(capture).expect("capture Shell working directory");
    assert!(!Path::new(working_directory.trim()).exists());
}
