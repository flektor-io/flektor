//! Replay of the frozen transcripts in both directions.
//!
//! `replay_against_host` plays the baseline client's requests against the current Host and
//! compares the responses with the recorded ones. `replay_against_client` runs the current
//! client against a Host that answers with the recorded responses and compares the requests it
//! sends with the recorded ones.

use std::fmt;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use flektor_sdk::{ExecutionResult, Flektor, Scope, StartOptions};
use serde_json::Value;

use crate::hosts::{CurrentHost, FrozenHost};
use crate::transcript::{SemanticDiff, Transcript, TranscriptResponse, TranscriptSet};

/// Failure of a replay: a semantic difference or an unexpected client outcome.
#[derive(Debug)]
pub enum ReplayFailure {
    Diff {
        method: String,
        diff: Box<SemanticDiff>,
    },
    MissingRequest {
        method: String,
    },
}

impl fmt::Display for ReplayFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Diff { method, diff } => write!(formatter, "{method} diverges at {diff}"),
            Self::MissingRequest { method } => {
                write!(formatter, "the client never sent {method}")
            }
        }
    }
}

/// Replays one frozen workflow run.
pub struct CompatReplay {
    transcripts: TranscriptSet,
}

impl CompatReplay {
    #[must_use]
    pub fn new(transcripts: TranscriptSet) -> Self {
        Self { transcripts }
    }

    /// Frozen client requests against the current Host.
    pub async fn replay_against_host(&self, host: &CurrentHost) -> Result<(), ReplayFailure> {
        let TranscriptSet {
            negotiate,
            register,
            start,
            result,
        } = &self.transcripts;
        Self::expect(
            negotiate,
            &host.post(&negotiate.method, &negotiate.request).await,
        )?;
        Self::expect(
            register,
            &host.post(&register.method, &register.request).await,
        )?;
        let (started, taken) = tokio::join!(
            host.post(&start.method, &start.request),
            host.post(&result.method, &result.request)
        );
        Self::expect(start, &started)?;
        Self::expect(result, &taken)
    }

    /// Current client against frozen Host responses.
    pub async fn replay_against_client(&self) -> Result<ExecutionResult, ReplayFailure> {
        let frozen = FrozenHost::serve(&self.transcripts).await;
        let session = Flektor::connect(frozen.connection())
            .await
            .expect("current client accepts the frozen negotiation");
        let start = &self.transcripts.start.request;
        let document = self.transcripts.register.request["documentJson"]
            .as_str()
            .and_then(|document| STANDARD.decode(document).ok())
            .and_then(|document| serde_json::from_slice::<Value>(&document).ok())
            .unwrap_or_else(|| self.transcripts.register.request["document"].clone());
        let input = start["inputJson"]
            .as_str()
            .and_then(|input| STANDARD.decode(input).ok())
            .and_then(|input| serde_json::from_slice::<Value>(&input).ok())
            .unwrap_or_else(|| start["input"].clone());
        let registration = session
            .register(document)
            .await
            .expect("current client accepts the frozen registration");
        let mut options = StartOptions::default();
        options.scope = Some(Scope::new(
            "local",
            Self::text(start, "scope/project"),
            Self::text(start, "scope/environment"),
        ));
        options.request_id = Some(Self::text(start, "requestId"));
        options.idempotency_key = Some(Self::text(start, "idempotencyKey"));
        options.execution_id = Some(Self::text(start, "executionId"));
        options.run_id = Some(Self::text(start, "runId"));
        let handle = session
            .start_with_options(registration, input, options)
            .await
            .expect("current client accepts the frozen start");
        let result = handle
            .result()
            .await
            .expect("current client accepts the frozen result");
        session.close().await.expect("session closes");
        let received = frozen.received();
        for transcript in self.requests() {
            let sent = received
                .iter()
                .find(|request| request.method == transcript.method)
                .ok_or_else(|| ReplayFailure::MissingRequest {
                    method: transcript.method.clone(),
                })?;
            let request = self.request_for_baseline_comparison(transcript, &sent.body);
            transcript
                .compare_request(&request)
                .map_err(|diff| ReplayFailure::Diff {
                    method: transcript.method.clone(),
                    diff: Box::new(diff),
                })?;
        }
        Ok(result)
    }

    fn requests(&self) -> [&Transcript; 4] {
        [
            &self.transcripts.negotiate,
            &self.transcripts.register,
            &self.transcripts.start,
            &self.transcripts.result,
        ]
    }

    fn request_for_baseline_comparison(&self, transcript: &Transcript, request: &Value) -> Value {
        let mut request = request.clone();
        let baseline_omits_idempotency_key = transcript.method == self.transcripts.start.method
            && transcript.request.get("idempotencyKey").is_none();
        if baseline_omits_idempotency_key && let Some(fields) = request.as_object_mut() {
            fields.remove("idempotencyKey");
        }
        request
    }

    fn expect(transcript: &Transcript, actual: &TranscriptResponse) -> Result<(), ReplayFailure> {
        transcript
            .compare_response(actual)
            .map_err(|diff| ReplayFailure::Diff {
                method: transcript.method.clone(),
                diff: Box::new(diff),
            })
    }

    fn text(request: &Value, pointer: &str) -> String {
        request
            .pointer(&format!("/{pointer}"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    }
}
