use flektor_host::protocol_impl::CONTRACT_VERSION;
use serde_json::{Value, json};

use crate::client::ControlClient;
use crate::context::{self, ResolvedContext};
use crate::host_error::CliExitCode;
use crate::operation_error::OperationError;
use crate::session::{HostAdminConnectionArgs, Outcome, Session, require_running_host};
use crate::ui::view::JsonText;

/// Checks that each depend on the previous one. The first failure stops the ones after it.
const CHECKS: [&str; 6] = [
    "Configuration",
    "Context",
    "Connection",
    "Credentials",
    "Version",
    "Permissions",
];

#[derive(Default)]
struct Report {
    checks: Vec<Value>,
    exit_code: Option<CliExitCode>,
}

impl Report {
    fn add(&mut self, check: &str, status: &str, detail: &str, fix: Option<&str>) {
        self.checks.push(json!({
            "status": status,
            "check": check,
            "detail": detail,
            "fix": fix.map(|fix| fix.replace('\n', " ")),
        }));
    }

    /// Records the outcome of one check. Returns nothing when the checks after it cannot run.
    fn record<T>(
        &mut self,
        check: &str,
        result: Result<T, OperationError>,
        detail: impl FnOnce(&T) -> String,
    ) -> Option<T> {
        match result {
            Ok(value) => {
                self.add(check, "ok", &detail(&value), None);
                Some(value)
            }
            Err(error) => {
                self.add(check, "failed", &error.to_string(), error.hint().as_deref());
                self.exit_code.get_or_insert(error.exit_code());
                None
            }
        }
    }

    fn finish(mut self) -> Outcome {
        for check in CHECKS {
            if !self.checks.iter().any(|done| done["check"] == check) {
                self.add(check, "skipped", "not checked", None);
            }
        }
        let healthy = self.exit_code.is_none();
        Outcome::ShowWith(
            json!({"healthy": healthy, "checks": self.checks}),
            self.exit_code.unwrap_or(CliExitCode::Success),
        )
    }
}

/// Finds the first problem between this terminal and the Host. It changes nothing.
pub async fn execute(session: &Session<'_, '_>) -> Outcome {
    let mut report = Report::default();
    let config = context::config_path(session.overrides.config.as_deref())
        .and_then(|path| Ok((context::load(&path)?, path)));
    let configured = report.record("Configuration", config, |(config, path)| {
        [
            path.display().to_string(),
            ", contexts: ".into(),
            config.contexts.len().to_string(),
        ]
        .concat()
    });
    if configured.is_none() {
        return report.finish();
    }
    let selected = session.context().and_then(|context| {
        context.scope()?;
        Ok(context)
    });
    let Some(context) = report.record("Context", selected, Report::describe) else {
        return report.finish();
    };
    if context.starts_locally() {
        report.add(
            "Connection",
            "warning",
            "no running Host is selected; some commands start a temporary one",
            Some("Start one that keeps running: flektorctl dev"),
        );
        return report.finish();
    }
    report.check_host(session, &context).await;
    report.check_admin(session).await;
    report.finish()
}

impl Report {
    async fn check_host(&mut self, session: &Session<'_, '_>, context: &ResolvedContext) {
        let connected = async {
            let client = ControlClient::connect(
                &context.endpoint,
                context.token.as_deref(),
                session.limits(),
            )
            .await?;
            Ok::<_, OperationError>(client)
        }
        .await;
        let Some(mut client) = self.record("Connection", connected, |_| context.endpoint.clone())
        else {
            return;
        };
        let identity = match (require_running_host(context), context.scope()) {
            (Ok(()), Ok(scope)) => client.identity(scope).await.map_err(OperationError::from),
            (Err(error), _) | (_, Err(error)) => Err(error),
        };
        let Some(identity) = self.record("Credentials", identity, |identity| {
            if identity["operator"] == true {
                "the Host accepted the token, with operator access".into()
            } else {
                "the Host accepted the token, without operator access".into()
            }
        }) else {
            return;
        };
        let version = identity.text_at("health.version");
        if version == CONTRACT_VERSION {
            self.add("Version", "ok", &["contract ", &version].concat(), None);
        } else {
            let detail = [
                "contract ",
                CONTRACT_VERSION,
                " here, ",
                &version,
                " in the Host",
            ]
            .concat();
            self.add(
                "Version",
                "warning",
                &detail,
                Some("Use a flektorctl release made for the contract of the Host"),
            );
        }
        let Ok(scope) = context.scope() else {
            return;
        };
        let readable = client
            .query_executions(scope, 1, String::new(), Vec::new(), Vec::new(), false)
            .await
            .map_err(OperationError::from);
        self.record("Permissions", readable, |_| {
            "the token can read executions in this scope".into()
        });
    }

    /// Administration is optional, so it is checked only when it is configured.
    async fn check_admin(&mut self, session: &Session<'_, '_>) {
        let connection = HostAdminConnectionArgs::default();
        if !matches!(session.admin_is_configured(&connection), Ok(true)) {
            return;
        }
        let status = async {
            let mut client = session.admin(&connection).await?;
            Ok::<_, OperationError>(client.status().await?)
        }
        .await;
        self.record("Administration", status, |_| {
            "the Host accepted the administration token".into()
        });
    }

    fn describe(context: &ResolvedContext) -> String {
        let name = context.name.as_deref().unwrap_or("none selected");
        let scope = [
            context.organization().unwrap_or_default(),
            &context.project,
            &context.environment,
        ]
        .join(" / ");
        [name, " (", &scope, ")"].concat()
    }
}
