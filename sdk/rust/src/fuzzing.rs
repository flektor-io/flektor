//! Entry points that let the fuzzing harness reach the decoders of untrusted external input.
//!
//! The module exists only in fuzzing builds (`cfg(fuzzing)`, enabled by `cargo fuzz`) and in this
//! crate's own unit tests, never in a production build, so it adds nothing to the public API.
//! It requires the `protocol` and `plugin-manager` features because the decoders live there.
//!
//! Each [`FuzzTarget`] maps one decoder to a function over raw bytes. Running a target never
//! panics on malformed input, never touches the network or the filesystem, rejects inputs larger
//! than the limit of the real decoder before decoding them, and reports a [`FuzzOutcome`] so a
//! regression test can tell a typed rejection from an accepted or an oversized input.

use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, Response, StatusCode};
use tokio::runtime::Builder;
use tower::ServiceExt;

use flektor_contracts::domain::{
    utils::{DEFAULT_TRANSPORT_BYTES, MAX_DOCUMENT_BYTES},
    workflow::{WorkflowDocument},
};
use flektor_host::protocol_impl::connect_json::{ConnectJsonOptions, MAX_REQUEST_BYTES, router};
use flektor_host::protocol_impl::engine_service::fuzzing::EngineWireDecoder;
use flektor_host::protocol_impl::port_bridge::{
    JSON_PORT_BRIDGE_MAX_BODY_BYTES, JsonReplyDecoder,
};
use flektor_host::plugin_manager::PluginInstaller;

/// Result of feeding one input to a fuzz target.
///
/// `Accepted` and `Rejected` are both valid: the harness only treats a panic, a hang, or an
/// unbounded allocation as a defect. `ContainedPanic` and `TimedOut` report a defect that an
/// outer containment layer or deadline hid from the caller, so a regression test can fail on them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum FuzzOutcome {
    Accepted,
    Rejected,
    Oversized,
    ContainedPanic,
    TimedOut,
    RuntimeUnavailable,
}

impl FuzzOutcome {
    fn from_result<Value, Error>(result: &Result<Value, Error>) -> Self {
        if result.is_ok() {
            Self::Accepted
        } else {
            Self::Rejected
        }
    }

    /// Reports whether the input exposed a defect rather than being handled or rejected.
    #[must_use]
    pub fn is_defect(self) -> bool {
        matches!(
            self,
            Self::ContainedPanic | Self::TimedOut | Self::RuntimeUnavailable
        )
    }
}

/// Decoder of untrusted input that the fuzzing harness exercises.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum FuzzTarget {
    WorkflowJson,
    WorkflowYaml,
    EngineWorkerCommand,
    EngineRequests,
    ConnectJsonBody,
    PortBridgeJson,
    PluginPackage,
}

impl FuzzTarget {
    pub const ALL: [Self; 7] = [
        Self::WorkflowJson,
        Self::WorkflowYaml,
        Self::EngineWorkerCommand,
        Self::EngineRequests,
        Self::ConnectJsonBody,
        Self::PortBridgeJson,
        Self::PluginPackage,
    ];

    /// Name shared by the `cargo fuzz` binary, its corpus, and its regression directory.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::WorkflowJson => "workflow_json",
            Self::WorkflowYaml => "workflow_yaml",
            Self::EngineWorkerCommand => "engine_worker_command",
            Self::EngineRequests => "engine_requests",
            Self::ConnectJsonBody => "connect_json_body",
            Self::PortBridgeJson => "port_bridge_json",
            Self::PluginPackage => "plugin_package",
        }
    }

    /// Largest input the real decoder accepts; longer inputs are rejected without decoding.
    #[must_use]
    pub const fn max_input_bytes(self) -> usize {
        match self {
            Self::WorkflowJson | Self::WorkflowYaml => MAX_DOCUMENT_BYTES,
            Self::EngineWorkerCommand | Self::EngineRequests => DEFAULT_TRANSPORT_BYTES,
            Self::ConnectJsonBody => MAX_REQUEST_BYTES,
            Self::PortBridgeJson => JSON_PORT_BRIDGE_MAX_BODY_BYTES,
            Self::PluginPackage => PluginInstaller::FUZZ_MAX_COMPRESSED_BYTES as usize,
        }
    }

    /// Decodes `bytes` with this target's decoder.
    pub fn run(self, bytes: &[u8]) -> FuzzOutcome {
        if bytes.len() > self.max_input_bytes() {
            return FuzzOutcome::Oversized;
        }
        match self {
            Self::WorkflowJson => WorkflowText::new(bytes).decode_json(),
            Self::WorkflowYaml => WorkflowText::new(bytes).decode_yaml(),
            Self::EngineWorkerCommand => {
                FuzzOutcome::from_result(&EngineWireDecoder::worker_frame(bytes))
            }
            Self::EngineRequests => FuzzOutcome::from_result(&EngineWireDecoder::request(bytes)),
            Self::ConnectJsonBody => ConnectJsonProbe::new(bytes).run(),
            Self::PortBridgeJson => FuzzOutcome::from_result(&JsonReplyDecoder::decode(bytes)),
            Self::PluginPackage => {
                FuzzOutcome::from_result(&PluginInstaller::for_fuzzing().unpack_for_fuzzing(bytes))
            }
        }
    }
}

/// One static entry point per decoder, matching the targets of the `cargo fuzz` harness.
#[non_exhaustive]
pub struct FuzzEntryPoints;

impl FuzzEntryPoints {
    pub fn workflow_json(bytes: &[u8]) -> FuzzOutcome {
        FuzzTarget::WorkflowJson.run(bytes)
    }

    pub fn workflow_yaml(bytes: &[u8]) -> FuzzOutcome {
        FuzzTarget::WorkflowYaml.run(bytes)
    }

    pub fn engine_worker_command(bytes: &[u8]) -> FuzzOutcome {
        FuzzTarget::EngineWorkerCommand.run(bytes)
    }

    pub fn engine_requests(bytes: &[u8]) -> FuzzOutcome {
        FuzzTarget::EngineRequests.run(bytes)
    }

    pub fn connect_json_body(bytes: &[u8]) -> FuzzOutcome {
        FuzzTarget::ConnectJsonBody.run(bytes)
    }

    pub fn port_bridge_json(bytes: &[u8]) -> FuzzOutcome {
        FuzzTarget::PortBridgeJson.run(bytes)
    }

    pub fn plugin_package(bytes: &[u8]) -> FuzzOutcome {
        FuzzTarget::PluginPackage.run(bytes)
    }
}

/// Workflow document bytes that must be valid UTF-8 before either text decoder sees them.
struct WorkflowText<'a>(&'a [u8]);

impl<'a> WorkflowText<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    fn decode_json(&self) -> FuzzOutcome {
        match std::str::from_utf8(self.0) {
            Ok(text) => FuzzOutcome::from_result(&WorkflowDocument::from_json_str(text)),
            Err(_) => FuzzOutcome::Rejected,
        }
    }

    fn decode_yaml(&self) -> FuzzOutcome {
        match std::str::from_utf8(self.0) {
            Ok(text) => FuzzOutcome::from_result(&WorkflowDocument::from_yaml_str(text)),
            Err(_) => FuzzOutcome::Rejected,
        }
    }
}

/// Connect JSON gateway methods a request body can be addressed to.
struct ConnectRoutes;

impl ConnectRoutes {
    const PATHS: &'static [&'static str] = &[
        "/flektor.engine.v1.EngineService/Negotiate",
        "/flektor.engine.v1.EngineService/Capabilities",
        "/flektor.engine.v1.EngineService/Health",
        "/flektor.control.v1.ControlService/GetInfo",
        "/flektor.control.v1.ControlService/RegisterGraphWorkflow",
        #[cfg(feature = "code")]
        "/flektor.code.v1.CodeService/RegisterWorkflow",
        "/flektor.control.v1.ControlService/ValidateGraphWorkflow",
        "/flektor.control.v1.ControlService/StartExecution",
        "/flektor.control.v1.ControlService/TakeExecutionResult",
        "/flektor.control.v1.ControlService/GetExecution",
        "/flektor.control.v1.ControlService/ListExecutions",
        "/flektor.control.v1.ControlService/GetPendingExecutionStatus",
        "/flektor.control.v1.ControlService/HoldPendingGate",
        "/flektor.control.v1.ControlService/ReleasePendingGate",
        "/flektor.control.v1.ControlService/ListTimeline",
        "/flektor.control.v1.ControlService/GetExecutionTrace",
        "/flektor.control.v1.ControlService/StartNodeTest",
        "/flektor.control.v1.ControlService/SubmitControl",
        "/flektor.control.v1.ControlService/GetControlReceipt",
        "/flektor.control.v1.ControlService/RepinExecution",
        "/flektor.control.v1.ControlService/PublishEvent",
        "/flektor.control.v1.ControlService/ExportReplay",
        "/flektor.control.v1.ControlService/PreviewRestart",
        "/flektor.control.v1.ControlService/RestartAsNew",
        "/flektor.control.v1.ControlService/PreviewReset",
        "/flektor.control.v1.ControlService/ResetToPoint",
        "/flektor.control.v1.ControlService/EvaluatePolicyBatch",
    ];

    fn select(selector: u8) -> &'static str {
        Self::PATHS[usize::from(selector >> 1) % Self::PATHS.len()]
    }
}

/// Drives the Connect JSON router with one request body without any network access.
///
/// The first input byte selects the method (bits 1..) and the content type (bit 0); the rest is
/// the request body. The gateway's upstream endpoint is empty, so a request that decodes cleanly
/// fails at the connection step instead of dialing a socket.
struct ConnectJsonProbe<'a> {
    selector: u8,
    body: &'a [u8],
}

impl<'a> ConnectJsonProbe<'a> {
    const DEADLINE: Duration = Duration::from_secs(10);
    const CONTAINED_PANIC_BODY: &'static [u8] = b"internal error";

    fn new(bytes: &'a [u8]) -> Self {
        let (selector, body) = bytes
            .split_first()
            .map_or((0, bytes), |(first, rest)| (*first, rest));
        Self { selector, body }
    }

    fn run(&self) -> FuzzOutcome {
        let Ok(request) = self.request() else {
            return FuzzOutcome::Rejected;
        };
        let Ok(runtime) = Builder::new_current_thread().enable_time().build() else {
            return FuzzOutcome::RuntimeUnavailable;
        };
        runtime.block_on(Self::dispatch(request))
    }

    fn request(&self) -> Result<Request<Body>, axum::http::Error> {
        let content_type = if self.selector & 1 == 0 {
            "application/json"
        } else {
            "application/connect+json"
        };
        Request::builder()
            .method(Method::POST)
            .uri(ConnectRoutes::select(self.selector))
            .header("content-type", content_type)
            .body(Body::from(self.body.to_vec()))
    }

    async fn dispatch(request: Request<Body>) -> FuzzOutcome {
        let gateway = router(ConnectJsonOptions {
            grpc_endpoint: String::new(),
            bearer_token: None,
            max_request_bytes: MAX_REQUEST_BYTES,
            probes: None,
        });
        match tokio::time::timeout(Self::DEADLINE, gateway.oneshot(request)).await {
            Err(_) => FuzzOutcome::TimedOut,
            Ok(Ok(response)) => Self::classify(response).await,
            Ok(Err(never)) => match never {},
        }
    }

    async fn classify(response: Response<Body>) -> FuzzOutcome {
        let status = response.status();
        if status.is_success() {
            return FuzzOutcome::Accepted;
        }
        if status != StatusCode::INTERNAL_SERVER_ERROR {
            return FuzzOutcome::Rejected;
        }
        match to_bytes(response.into_body(), Self::CONTAINED_PANIC_BODY.len() + 1).await {
            Ok(body) if body.as_ref() == Self::CONTAINED_PANIC_BODY => FuzzOutcome::ContainedPanic,
            _ => FuzzOutcome::Rejected,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io;
    use std::path::{Path, PathBuf};

    use super::*;

    const FUZZ_DIRECTORY: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fuzz");

    /// Files stored under a corpus directory that a target must handle without a defect.
    struct CorpusDirectory {
        files: Vec<PathBuf>,
    }

    impl CorpusDirectory {
        fn open(kind: &str, target: FuzzTarget) -> io::Result<Self> {
            Self::at(&Path::new(FUZZ_DIRECTORY).join(kind).join(target.name()))
        }

        fn at(directory: &Path) -> io::Result<Self> {
            let mut files = Vec::new();
            if directory.is_dir() {
                for entry in fs::read_dir(directory)? {
                    let path = entry?.path();
                    if path.is_file() && path.file_name().is_some_and(|name| name != ".gitkeep") {
                        files.push(path);
                    }
                }
            }
            files.sort();
            Ok(Self { files })
        }

        fn replay(&self, target: FuzzTarget) -> io::Result<Vec<FuzzOutcome>> {
            self.files
                .iter()
                .map(|path| fs::read(path).map(|bytes| target.run(&bytes)))
                .collect()
        }

        fn assert_regressions_do_not_panic(target: FuzzTarget) {
            // Arrange
            let regressions = Self::open("regressions", target).expect("regression files");

            // Act
            let outcomes = regressions.replay(target).expect("replay regressions");

            // Assert
            assert!(outcomes.iter().all(|outcome| !outcome.is_defect()));
        }
    }

    #[test]
    fn corpus_directory_replays_every_file_except_the_placeholder() {
        // Arrange
        let directory = tempfile::tempdir().expect("temporary directory");
        fs::write(directory.path().join(".gitkeep"), b"").expect("placeholder");
        fs::write(directory.path().join("not-json"), b"{ not json").expect("input");
        fs::write(directory.path().join("empty-object"), b"{}").expect("input");
        let corpus = CorpusDirectory::at(directory.path()).expect("corpus directory");

        // Act
        let outcomes = corpus.replay(FuzzTarget::WorkflowJson).expect("replay");

        // Assert
        assert_eq!(outcomes, vec![FuzzOutcome::Rejected, FuzzOutcome::Rejected]);
    }

    #[test]
    fn corpus_directory_is_empty_when_the_directory_does_not_exist() {
        // Arrange
        let missing = Path::new(FUZZ_DIRECTORY)
            .join("regressions")
            .join("absent-target");

        // Act
        let corpus = CorpusDirectory::at(&missing).expect("corpus directory");

        // Assert
        assert!(corpus.files.is_empty());
    }

    #[test]
    fn fuzz_regressions_workflow_json_do_not_panic() {
        CorpusDirectory::assert_regressions_do_not_panic(FuzzTarget::WorkflowJson);
    }

    #[test]
    fn fuzz_regressions_workflow_yaml_do_not_panic() {
        CorpusDirectory::assert_regressions_do_not_panic(FuzzTarget::WorkflowYaml);
    }

    #[test]
    fn fuzz_regressions_engine_worker_command_do_not_panic() {
        CorpusDirectory::assert_regressions_do_not_panic(FuzzTarget::EngineWorkerCommand);
    }

    #[test]
    fn fuzz_regressions_engine_requests_do_not_panic() {
        CorpusDirectory::assert_regressions_do_not_panic(FuzzTarget::EngineRequests);
    }

    #[test]
    fn fuzz_regressions_connect_json_body_do_not_panic() {
        CorpusDirectory::assert_regressions_do_not_panic(FuzzTarget::ConnectJsonBody);
    }

    #[test]
    fn fuzz_regressions_port_bridge_json_do_not_panic() {
        CorpusDirectory::assert_regressions_do_not_panic(FuzzTarget::PortBridgeJson);
    }

    #[test]
    fn fuzz_regressions_plugin_package_do_not_panic() {
        CorpusDirectory::assert_regressions_do_not_panic(FuzzTarget::PluginPackage);
    }

    #[test]
    fn fuzz_seed_corpus_is_handled_without_defects_for_every_target() {
        // Arrange
        let seeds: Vec<(FuzzTarget, CorpusDirectory)> = FuzzTarget::ALL
            .into_iter()
            .map(|target| {
                (
                    target,
                    CorpusDirectory::open("corpus", target).expect("seed files"),
                )
            })
            .collect();

        // Act
        let outcomes: Vec<(FuzzTarget, Vec<FuzzOutcome>)> = seeds
            .iter()
            .map(|(target, corpus)| (*target, corpus.replay(*target).expect("replay seeds")))
            .collect();

        // Assert
        for (target, results) in outcomes {
            assert!(!results.is_empty(), "{} has no seed files", target.name());
            assert!(results.iter().all(|outcome| !outcome.is_defect()));
        }
    }

    #[test]
    fn fuzz_entry_points_reject_oversized_inputs_without_allocating_unbounded_memory() {
        // Arrange
        let oversized: Vec<(FuzzTarget, Vec<u8>)> = FuzzTarget::ALL
            .into_iter()
            .map(|target| (target, vec![0_u8; target.max_input_bytes() + 1]))
            .collect();

        // Act
        let outcomes: Vec<(FuzzTarget, FuzzOutcome)> = oversized
            .iter()
            .map(|(target, bytes)| (*target, target.run(bytes)))
            .collect();

        // Assert
        for (target, outcome) in outcomes {
            assert_eq!(outcome, FuzzOutcome::Oversized, "{}", target.name());
        }
    }

    #[test]
    fn fuzz_targets_have_unique_names() {
        // Arrange
        let mut names: Vec<&str> = FuzzTarget::ALL.iter().map(|target| target.name()).collect();

        // Act
        names.sort_unstable();
        names.dedup();

        // Assert
        assert_eq!(names.len(), FuzzTarget::ALL.len());
    }

    #[test]
    fn workflow_json_target_rejects_bytes_that_are_not_utf8() {
        // Arrange
        let bytes = [0xff_u8, 0xfe, 0xfd];

        // Act
        let outcome = FuzzEntryPoints::workflow_json(&bytes);

        // Assert
        assert_eq!(outcome, FuzzOutcome::Rejected);
    }

    #[test]
    fn plugin_package_target_rejects_a_stream_that_is_not_zstd() {
        // Arrange
        let bytes = b"definitely not a zstd frame";

        // Act
        let outcome = FuzzEntryPoints::plugin_package(bytes);

        // Assert
        assert_eq!(outcome, FuzzOutcome::Rejected);
    }

    #[test]
    fn connect_json_target_rejects_a_body_that_is_not_json_without_a_contained_panic() {
        // Arrange
        let mut bytes = vec![0_u8];
        bytes.extend_from_slice(b"{ not json");

        // Act
        let outcome = FuzzEntryPoints::connect_json_body(&bytes);

        // Assert
        assert_eq!(outcome, FuzzOutcome::Rejected);
    }

    #[test]
    fn connect_json_target_handles_a_missing_selector() {
        // Arrange
        let empty: &[u8] = &[];

        // Act
        let outcome = FuzzEntryPoints::connect_json_body(empty);

        // Assert
        assert!(!outcome.is_defect());
    }
}
