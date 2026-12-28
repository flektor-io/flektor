#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Structured log entry emitted by a Code operator.
pub struct CodeLogRecord {
    /// Severity selected by the operator.
    pub level: LogLevel,
    /// Human-readable log message.
    pub message: String,
    /// Structured fields attached to the message.
    pub fields: JsonMap,
    /// Invocation that emitted the entry, when available.
    pub invocation_id: Option<String>,
    /// Whether the entry was emitted during deterministic replay.
    pub emitted_during_replay: bool,
}

/// Thread-safe callback used to deliver Code operator log records.
pub type CodeLogSink = Arc<dyn Fn(CodeLogRecord) + Send + Sync>;
/// Captured deterministic trace of commands and the operator exit result.
pub struct CodeTrace {
    /// Commands recorded while the operator was running.
    pub commands: Vec<serde_json::Value>,
    /// Digest identifying the captured command sequence.
    pub digest: String,
    /// Stable textual description of the operator exit.
    pub exit: String,
}
