use std::panic::{RefUnwindSafe, UnwindSafe};
use std::sync::Arc;
#[cfg(feature = "runtime")]
use std::time::Duration as TimeDuration;

use serde_json::Value;

#[cfg(feature = "runtime")]
use crate::host::internal::ManagedHost;
use crate::runtime::WorkflowCircuitBreakerControl;
use crate::{FlektorConnection, FlektorConnectionTokenProvider};
use flektor_contracts::domain::context::ProductScope;
#[cfg(feature = "runtime")]
use flektor_host::managed_host_process::ManagedHostProcess;
use flektor_runtime::internal::CloseTimeout;

#[cfg(feature = "runtime")]
use super::FlektorBuilder;
use super::{
    ArchiveOperations, Artifacts, ExecutionHandle, ExecutionResult, FlektorError, ResponseLimits,
    Scope, StartOptions, StartRequest, Worker, WorkflowRegistration, WorkflowRegistrationSource,
    WorkflowTarget,
    families::{Activations, Diagnostics, Events, Executions, Plugins, Workflows},
};

enum SessionInner {
    #[cfg(feature = "runtime")]
    Managed {
        worker: Worker,
        server: ManagedHost,
    },
    #[cfg(feature = "runtime")]
    ProcessManaged {
        worker: Worker,
        // Keep the common in-process and remote session variants compact.
        process: Box<ManagedHostProcess>,
        shutdown_timeout: TimeDuration,
    },
    Remote {
        worker: Worker,
    },
}

impl SessionInner {
    fn worker(&self) -> &Worker {
        match self {
            #[cfg(feature = "runtime")]
            Self::Managed { worker, .. } | Self::ProcessManaged { worker, .. } => worker,
            Self::Remote { worker } => worker,
        }
    }
}

/// A managed or remote session that owns its execution client and lifecycle.
#[non_exhaustive]
pub struct Flektor {
    inner: SessionInner,
}

/// A session view pinned to a project and environment in the parent organization.
#[non_exhaustive]
pub struct ScopedFlektor<'a> {
    session: &'a Flektor,
    worker: Worker,
}

impl Flektor {
    #[cfg(feature = "runtime")]
    pub(super) fn managed(worker: Worker, server: ManagedHost) -> Self {
        Self {
            inner: SessionInner::Managed { worker, server },
        }
    }

    pub(super) fn remote(worker: Worker) -> Self {
        Self {
            inner: SessionInner::Remote { worker },
        }
    }

    #[cfg(feature = "runtime")]
    pub(super) fn managed_process(
        worker: Worker,
        process: ManagedHostProcess,
        shutdown_timeout: TimeDuration,
    ) -> Self {
        Self {
            inner: SessionInner::ProcessManaged {
                worker,
                process: Box::new(process),
                shutdown_timeout,
            },
        }
    }

    #[cfg(feature = "runtime")]
    /// Creates a stateless local session with an explicit organization scope.
    pub async fn create(scope: Scope) -> Result<Self, FlektorError> {
        Self::builder(scope).build().await
    }

    /// Connects a session to an existing authenticated engine endpoint.
    pub async fn connect(connection: FlektorConnection) -> Result<Self, FlektorError> {
        Self::connect_inner(connection, None).await
    }

    /// Connects with a bearer provider that is read for each request and stream reconnection.
    pub async fn connect_with_token_provider(
        connection: FlektorConnection,
        provider: impl Fn() -> String + Send + Sync + UnwindSafe + RefUnwindSafe + 'static,
    ) -> Result<Self, FlektorError> {
        Self::connect_inner(connection, Some(Arc::new(provider))).await
    }

    async fn connect_inner(
        connection: FlektorConnection,
        token_provider: Option<FlektorConnectionTokenProvider>,
    ) -> Result<Self, FlektorError> {
        connection
            .validate()
            .map_err(|error| FlektorError::Host(error.to_string()))?;
        let worker = Worker::connect_with_token_provider(
            connection.endpoint,
            connection.token,
            token_provider,
            connection.timeout,
            connection.scope.clone(),
            ResponseLimits::default(),
            CloseTimeout::default(),
        )
        .await?;
        Ok(Self::remote(worker))
    }

    #[cfg(feature = "runtime")]
    /// Starts a managed session builder with stateless storage and an explicit scope.
    pub fn builder(scope: Scope) -> FlektorBuilder {
        FlektorBuilder::new(scope)
    }

    /// Registers a workflow definition and returns its resolved, version-pinned reference.
    pub async fn register<D: WorkflowRegistrationSource>(
        &self,
        definition: D,
    ) -> Result<WorkflowRegistration, FlektorError> {
        self.inner.worker().register(definition).await
    }

    /// Starts one execution and waits for its terminal result.
    pub async fn run(
        &self,
        target: impl Into<WorkflowTarget>,
        input: Value,
    ) -> Result<ExecutionResult, FlektorError> {
        self.run_with_options(target, input, StartOptions::default())
            .await
    }

    /// Starts one execution with explicit runtime and diagnostic options, then waits for it.
    pub async fn run_with_options(
        &self,
        target: impl Into<WorkflowTarget>,
        input: Value,
        options: StartOptions,
    ) -> Result<ExecutionResult, FlektorError> {
        self.start_with_options(target, input, options)
            .await?
            .result()
            .await
    }

    /// Starts an execution and returns a handle for observing and controlling it.
    pub async fn start(
        &self,
        target: impl Into<WorkflowTarget>,
        input: Value,
    ) -> Result<ExecutionHandle, FlektorError> {
        self.start_with_options(target, input, StartOptions::default())
            .await
    }

    /// Starts an execution with explicit runtime and diagnostic options.
    pub async fn start_with_options(
        &self,
        target: impl Into<WorkflowTarget>,
        input: Value,
        options: StartOptions,
    ) -> Result<ExecutionHandle, FlektorError> {
        let worker = self.inner.worker();
        let (workflow_id, reference, scope) = target
            .into()
            .resolve(&worker.scope, options.scope.as_ref())?;
        let include_node_outputs = options.include_node_outputs;
        let request: StartRequest = options.into_request(workflow_id, input, scope);
        worker
            .start_request(request, reference, include_node_outputs)
            .await
    }

    /// Returns workflow operations pinned to this scope.
    pub fn workflows(&self) -> Workflows<'_> {
        Workflows::new(self.inner.worker())
    }

    /// Returns execution operations pinned to this scope.
    pub fn executions(&self) -> Executions<'_> {
        Executions::new(self.inner.worker())
    }

    /// Returns event operations pinned to this scope.
    pub fn events(&self) -> Events<'_> {
        Events::new(self.inner.worker())
    }

    /// Returns the artifact operations of this session.
    pub fn artifacts(&self) -> Artifacts<'_> {
        Artifacts::new(self.inner.worker())
    }

    /// Returns the execution archive operations of this session.
    pub fn archive(&self) -> ArchiveOperations<'_> {
        ArchiveOperations::new(self.inner.worker())
    }

    /// Returns activation connection operations pinned to this scope.
    pub fn activations(&self) -> Activations<'_> {
        Activations::new(self, self.scope().clone())
    }

    /// Returns plugin operations for the shared session.
    pub fn plugins(&self) -> Plugins<'_> {
        Plugins::new(self.inner.worker())
    }

    /// Returns diagnostics operations for the shared session.
    pub fn diagnostics(&self) -> Diagnostics<'_> {
        Diagnostics::new(self.inner.worker())
    }

    /// Returns manual workflow circuit-breaker operations for this session's scope.
    ///
    /// The control handle is available for a managed in-process Host. Remote and process-isolated
    /// sessions do not expose a control wire endpoint.
    pub async fn workflow_circuit_breaker(
        &self,
    ) -> Result<WorkflowCircuitBreakerControl, FlektorError> {
        let worker = self.inner.worker();
        let scope = ProductScope::new(
            &worker.scope.organization,
            &worker.scope.project,
            &worker.scope.environment,
        )
        .map_err(FlektorError::from)?;
        #[cfg(not(feature = "runtime"))]
        let _ = scope;
        match &self.inner {
            #[cfg(feature = "runtime")]
            SessionInner::Managed { server, .. } => Ok(server
                .embedded_control_host()
                .workflow_circuit_breaker(scope)
                .await),
            #[cfg(feature = "runtime")]
            SessionInner::ProcessManaged { .. } => Err(FlektorError::contract_incompatible()),
            SessionInner::Remote { .. } => Err(FlektorError::contract_incompatible()),
        }
    }

    /// Returns the scope attached to this session.
    pub fn scope(&self) -> &Scope {
        &self.inner.worker().scope
    }

    /// Returns a session view for another project and environment in this organization.
    pub fn with_scope(
        &self,
        project: impl Into<String>,
        environment: impl Into<String>,
    ) -> ScopedFlektor<'_> {
        let scope = Scope::new(&self.scope().organization, project, environment);
        ScopedFlektor {
            session: self,
            worker: self.inner.worker().with_scope(scope),
        }
    }

    #[cfg(feature = "protocol")]
    /// Returns the listener endpoint for a managed local session. A session whose Host serves it
    /// in memory has no listener and returns `None`.
    pub fn endpoint(&self) -> Option<&str> {
        match &self.inner {
            #[cfg(feature = "runtime")]
            SessionInner::Managed { server, .. } => server.endpoint(),
            #[cfg(feature = "runtime")]
            SessionInner::ProcessManaged { process, .. } => {
                Some(process.readiness().endpoint.as_str())
            }
            SessionInner::Remote { .. } => None,
        }
    }

    #[cfg(feature = "protocol")]
    /// Returns the bearer token of a managed session's listeners. A session whose Host serves it
    /// in memory has no listener and returns `None`.
    pub fn token(&self) -> Option<&str> {
        match &self.inner {
            #[cfg(feature = "runtime")]
            SessionInner::Managed { server, .. } => server.token(),
            #[cfg(feature = "runtime")]
            SessionInner::ProcessManaged { process, .. } => process.readiness().token.as_deref(),
            SessionInner::Remote { .. } => None,
        }
    }

    #[cfg(feature = "protocol")]
    /// Returns the connection data for a managed local session. A session whose Host serves it
    /// in memory has no listener and returns `None`.
    pub fn connection(&self) -> Option<FlektorConnection> {
        match &self.inner {
            #[cfg(feature = "runtime")]
            SessionInner::Managed { server, worker } => server.connection(worker.scope.clone()),
            #[cfg(feature = "runtime")]
            SessionInner::ProcessManaged {
                process, worker, ..
            } => {
                let mut connection = FlektorConnection::new(
                    process.readiness().endpoint.clone(),
                    worker.scope.clone(),
                )
                .ok()?;
                connection.token.clone_from(&process.readiness().token);
                Some(connection)
            }
            SessionInner::Remote { .. } => None,
        }
    }

    /// Closes the session's client resources and any server it owns.
    pub async fn close(self) -> Result<(), FlektorError> {
        match self.inner {
            #[cfg(feature = "runtime")]
            SessionInner::Managed { worker, server } => {
                let worker_result = worker.close().await;
                let server_result = server
                    .stop()
                    .await
                    .map_err(|error| FlektorError::Host(error.to_string()));
                worker_result.and(server_result)
            }
            #[cfg(feature = "runtime")]
            SessionInner::ProcessManaged {
                worker,
                process,
                shutdown_timeout,
            } => {
                let worker_result = worker.close().await;
                let process_result = process
                    .shutdown(shutdown_timeout)
                    .await
                    .map_err(|error| FlektorError::Host(error.to_string()));
                worker_result.and(process_result)
            }
            SessionInner::Remote { worker } => worker.close().await,
        }
    }
}

impl ScopedFlektor<'_> {
    /// Returns the scope attached to this session view.
    pub fn scope(&self) -> &Scope {
        &self.worker.scope
    }

    /// Returns a session view for another project and environment in the same organization.
    pub fn with_scope(
        &self,
        project: impl Into<String>,
        environment: impl Into<String>,
    ) -> ScopedFlektor<'_> {
        Self {
            session: self.session,
            worker: self.worker.with_scope(Scope::new(
                &self.scope().organization,
                project,
                environment,
            )),
        }
    }

    /// Registers a workflow definition and returns its resolved, version-pinned reference.
    pub async fn register<D: WorkflowRegistrationSource>(
        &self,
        definition: D,
    ) -> Result<WorkflowRegistration, FlektorError> {
        self.worker.register(definition).await
    }

    /// Starts one execution and waits for its terminal result.
    pub async fn run(
        &self,
        target: impl Into<WorkflowTarget>,
        input: Value,
    ) -> Result<ExecutionResult, FlektorError> {
        self.run_with_options(target, input, StartOptions::default())
            .await
    }

    /// Starts one execution with explicit runtime and diagnostic options, then waits for it.
    pub async fn run_with_options(
        &self,
        target: impl Into<WorkflowTarget>,
        input: Value,
        options: StartOptions,
    ) -> Result<ExecutionResult, FlektorError> {
        self.start_with_options(target, input, options)
            .await?
            .result()
            .await
    }

    /// Starts an execution and returns a handle for observing and controlling it.
    pub async fn start(
        &self,
        target: impl Into<WorkflowTarget>,
        input: Value,
    ) -> Result<ExecutionHandle, FlektorError> {
        self.start_with_options(target, input, StartOptions::default())
            .await
    }

    /// Starts an execution with explicit runtime and diagnostic options.
    pub async fn start_with_options(
        &self,
        target: impl Into<WorkflowTarget>,
        input: Value,
        options: StartOptions,
    ) -> Result<ExecutionHandle, FlektorError> {
        let (workflow_id, reference, scope) = target
            .into()
            .resolve(&self.worker.scope, options.scope.as_ref())?;
        let include_node_outputs = options.include_node_outputs;
        let request: StartRequest = options.into_request(workflow_id, input, scope);
        self.worker
            .start_request(request, reference, include_node_outputs)
            .await
    }

    /// Returns workflow operations pinned to this scope.
    pub fn workflows(&self) -> Workflows<'_> {
        Workflows::new(&self.worker)
    }

    /// Returns execution operations pinned to this scope.
    pub fn executions(&self) -> Executions<'_> {
        Executions::new(&self.worker)
    }

    /// Returns event operations pinned to this scope.
    pub fn events(&self) -> Events<'_> {
        Events::new(&self.worker)
    }

    /// Returns the artifact operations of this session.
    pub fn artifacts(&self) -> Artifacts<'_> {
        Artifacts::new(&self.worker)
    }

    /// Returns the execution archive operations of this session.
    pub fn archive(&self) -> ArchiveOperations<'_> {
        ArchiveOperations::new(&self.worker)
    }

    /// Returns activation connection operations pinned to this scope.
    pub fn activations(&self) -> Activations<'_> {
        Activations::new(self.session, self.scope().clone())
    }

    /// Returns plugin operations for the shared session.
    pub fn plugins(&self) -> Plugins<'_> {
        Plugins::new(&self.worker)
    }

    /// Returns diagnostics operations for the shared session.
    pub fn diagnostics(&self) -> Diagnostics<'_> {
        Diagnostics::new(&self.worker)
    }

    /// Returns manual workflow circuit-breaker operations for this scoped session view.
    pub async fn workflow_circuit_breaker(
        &self,
    ) -> Result<WorkflowCircuitBreakerControl, FlektorError> {
        let scope = ProductScope::new(
            &self.worker.scope.organization,
            &self.worker.scope.project,
            &self.worker.scope.environment,
        )
        .map_err(FlektorError::from)?;
        #[cfg(not(feature = "runtime"))]
        let _ = scope;
        match &self.session.inner {
            #[cfg(feature = "runtime")]
            SessionInner::Managed { server, .. } => Ok(server
                .embedded_control_host()
                .workflow_circuit_breaker(scope)
                .await),
            #[cfg(feature = "runtime")]
            SessionInner::ProcessManaged { .. } => Err(FlektorError::contract_incompatible()),
            SessionInner::Remote { .. } => Err(FlektorError::contract_incompatible()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    #[cfg(feature = "protocol")]
    use std::sync::Arc;

    use serde::Deserialize;

    #[cfg(feature = "protocol")]
    use crate::client::{AppState, Flektor, ResponseLimits, Scope, Worker, test_http_client};

    #[cfg(feature = "protocol")]
    use super::SessionInner;

    const PUBLIC_API: &str =
        include_str!("../../../../api/public-api/flektor-sdk/all-features.txt");
    const SESSION_INVENTORY: &str =
        include_str!("../../../../sdk/metadata/inventory/session-inventory.json");
    const SESSION_OWNERS: &[&str] = &[
        "Flektor",
        "FlektorBuilder",
        "ScopedFlektor",
        "Workflows",
        "Executions",
        "Events",
        "Activations",
        "Plugins",
        "Diagnostics",
        "ExecutionHandle",
        "NodeTestHandle",
        "PromiseOperations",
        "Schedules",
    ];

    #[cfg(feature = "protocol")]
    #[test]
    fn with_scope_preserves_organization_and_shares_session_transport() {
        let worker = Worker {
            state: Arc::new(AppState::new(
                test_http_client(),
                test_http_client(),
                "http://127.0.0.1:1".into(),
                None,
                ResponseLimits::default(),
            )),
            scope: Scope::new("acme", "default", "development"),
        };
        let session = Flektor {
            inner: SessionInner::Remote { worker },
        };

        let scoped = session.with_scope("billing", "staging");

        assert_eq!(scoped.scope(), &Scope::new("acme", "billing", "staging"));
        assert_eq!(
            session.scope(),
            &Scope::new("acme", "default", "development")
        );
        assert!(Arc::ptr_eq(
            &session.inner.worker().state,
            &scoped.worker.state
        ));
    }

    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn remote_session_reports_unavailable_workflow_circuit_breaker_control() {
        let worker = Worker {
            state: Arc::new(AppState::new(
                test_http_client(),
                test_http_client(),
                "http://127.0.0.1:1".into(),
                None,
                ResponseLimits::default(),
            )),
            scope: Scope::new("acme", "billing", "staging"),
        };
        let session = Flektor {
            inner: SessionInner::Remote { worker },
        };

        let error = match session.workflow_circuit_breaker().await {
            Ok(_) => panic!("remote control is not part of the wire contract"),
            Err(error) => error,
        };

        assert_eq!(error.code(), "CONTRACT_INCOMPATIBLE");
    }

    struct SessionSurface {
        methods: BTreeSet<String>,
    }

    impl SessionSurface {
        fn from_public_api(source: &str) -> Self {
            let mut methods: BTreeSet<String> = source
                .lines()
                .filter_map(|line| {
                    let line = Self::public_declaration(line)?;
                    let path = line.split_once("flektor_sdk::")?.1;
                    let path = path.strip_prefix("client::").unwrap_or(path);
                    if line.starts_with("pub struct ") {
                        let owner = path.split('<').next()?;
                        return SESSION_OWNERS
                            .contains(&owner)
                            .then(|| format!("type::{owner}"));
                    }
                    if !line.starts_with("pub fn ") && !line.starts_with("pub async fn ") {
                        return None;
                    }
                    let (owner_path, method_signature) = path.split_once("::")?;
                    let owner = owner_path.split('<').next()?;
                    let method = method_signature.split('<').next()?.split('(').next()?;
                    if !SESSION_OWNERS.contains(&owner) {
                        return None;
                    }
                    Some(format!("{owner}::{method}"))
                })
                .collect();
            methods.extend(
                source
                    .lines()
                    .filter_map(Self::public_declaration)
                    .map(|line| format!("api::{line}")),
            );

            Self { methods }
        }

        fn public_declaration(mut line: &str) -> Option<&str> {
            while line.starts_with("#[") {
                let mut depth = 0;
                let mut end = None;
                for (index, character) in line.char_indices().skip(1) {
                    match character {
                        '[' => depth += 1,
                        ']' => {
                            depth -= 1;
                            if depth == 0 {
                                end = Some(index + character.len_utf8());
                                break;
                            }
                        }
                        _ => {}
                    }
                }
                line = line.get(end?..)?.trim_start();
            }

            [
                "pub fn ",
                "pub async fn ",
                "pub const fn ",
                "pub struct ",
                "pub enum ",
                "pub trait ",
                "pub type ",
                "pub use ",
            ]
            .iter()
            .any(|prefix| line.starts_with(prefix))
            .then_some(line)
        }

        fn from_inventory(source: &str) -> Self {
            let inventory = serde_json::from_str::<SessionInventory>(source)
                .expect("session inventory is valid JSON");
            let methods = inventory
                .current_surface
                .rows
                .into_iter()
                .filter(|row| row[0] == "rust")
                .map(|row| {
                    if Self::public_declaration(&row[3]).is_some() {
                        format!("api::{}", row[3])
                    } else if row[1] == "type" {
                        format!("type::{}", row[3])
                    } else {
                        format!("{}::{}", row[2], row[3])
                    }
                })
                .collect();

            Self { methods }
        }

        fn difference_from(&self, other: &Self) -> Vec<String> {
            self.methods.difference(&other.methods).cloned().collect()
        }
    }

    #[derive(Deserialize)]
    struct SessionInventory {
        #[serde(rename = "currentSurface")]
        current_surface: CurrentSurface,
    }

    #[derive(Deserialize)]
    struct CurrentSurface {
        rows: Vec<[String; 7]>,
    }

    #[test]
    fn public_session_methods_match_inventory() {
        // Arrange
        let public_surface = SessionSurface::from_public_api(PUBLIC_API);
        let inventory_surface = SessionSurface::from_inventory(SESSION_INVENTORY);

        // Act
        let unlisted_methods = public_surface.difference_from(&inventory_surface);
        let missing_methods = inventory_surface.difference_from(&public_surface);

        // Assert
        assert!(
            unlisted_methods.is_empty(),
            "public session methods absent from sdk/metadata/inventory/session-inventory.json: {unlisted_methods:?}"
        );
        assert!(
            missing_methods.is_empty(),
            "inventory session methods absent from the public API baseline: {missing_methods:?}"
        );
    }
}
