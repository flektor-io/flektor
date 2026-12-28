//! Development log sink that writes workflow logs to standard error.

use std::io::Write;
use std::io::stderr as IoStderr;

use async_trait::async_trait;

use crate::contracts::ports::{LogRecord, LogSink};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;

#[derive(Clone, Copy, Debug, Default)]
#[doc(hidden)]
pub struct StderrLogSink;

impl StderrLogSink {
    fn encode(record: &LogRecord) -> Result<Vec<u8>, CoreError> {
        let mut bytes = serde_json::to_vec(record).map_err(|_| CoreError::Message {
            message: "workflow log serialization failed".into(),
        })?;
        bytes.push(b'\n');
        Ok(bytes)
    }
}

#[async_trait]
impl LogSink for StderrLogSink {
    async fn emit(&self, _context: &NodeContext, record: LogRecord) -> Result<(), CoreError> {
        IoStderr()
            .lock()
            .write_all(&Self::encode(&record)?)
            .map_err(|_| CoreError::Message {
                message: "standard error log sink failed".into(),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::StderrLogSink;
    use crate::contracts::ports::{LogLevel, LogRecord};
    use crate::domain::context::ExecutionRef;
    use chrono::Utc;
    use serde_json::json;
    use std::str::from_utf8 as StrFromUtf8;

    #[test]
    fn encodes_one_structured_log_record_per_line() {
        let record = LogRecord {
            level: LogLevel::Info,
            message: "node completed".into(),
            fields: serde_json::Map::from_iter([("result".into(), json!("ok"))]),
            execution: ExecutionRef::new("exec-1", "run-0").expect("execution ref"),
            node_id: Some("charge".into()),
            invocation_id: Some("exec-1:0:charge".into()),
            attempt: 2,
            trace_id: "trace-1".into(),
            occurred_at: Utc::now(),
            emitted_during_replay: false,
        };

        let encoded = StderrLogSink::encode(&record).expect("encode record");
        let encoded = StrFromUtf8(&encoded).expect("UTF-8 JSON");
        let (json, newline) = encoded.split_at(encoded.len() - 1);
        let value: serde_json::Value = serde_json::from_str(json).expect("log JSON");

        assert_eq!(newline, "\n");
        assert_eq!(value["level"], "INFO");
        assert_eq!(value["message"], "node completed");
        assert_eq!(value["nodeId"], "charge");
        assert_eq!(value["attempt"], 2);
    }
}
