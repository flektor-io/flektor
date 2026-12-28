use std::time::Duration;

use chrono::Utc;
use flektor_host::protocol_impl::flektor_control_v1 as pb;
use serde_json::Value;
use tokio::signal::ctrl_c as SignalCtrlC;
use tokio::time::{
    MissedTickBehavior, interval as TimeInterval, sleep as TimeSleep, timeout as TimeTimeout,
};

use crate::client::{ControlClient, ControlClientError};
use crate::operation_error::OperationError;
use crate::output::OutputFormat;
use crate::session::Session;
use crate::ui::live::LiveView;
use crate::ui::view::JsonText;

/// Reconnections in a row, without a new event between them, before the CLI gives up.
const MAX_RECONNECTIONS: u32 = 5;
const REDRAW_INTERVAL: Duration = Duration::from_millis(500);

/// What the user sees while the CLI follows an execution.
pub enum Progress {
    Silent,
    /// One line for each event.
    Events,
    /// One line for each timeline entry.
    Timeline,
    /// A block that is redrawn in place.
    Live(LiveView),
}

pub enum Followed {
    Finished { status: String },
    Interrupted,
}

/// Follows one execution to its end and survives lost connections.
pub struct Follower<'a> {
    client: &'a mut ControlClient,
    scope: pb::Scope,
    execution: pb::ExecutionRef,
    cursor: u64,
    progress: Progress,
    trace: Value,
    trace_is_stale: bool,
    drawn_lines: usize,
}

impl<'a> Follower<'a> {
    pub fn new(
        client: &'a mut ControlClient,
        scope: pb::Scope,
        execution: pb::ExecutionRef,
        cursor: u64,
        progress: Progress,
    ) -> Self {
        Self {
            client,
            scope,
            execution,
            cursor,
            progress,
            trace: Value::Null,
            trace_is_stale: true,
            drawn_lines: 0,
        }
    }

    /// Runs until the execution ends, the user presses Ctrl-C or `--timeout` passes.
    ///
    /// Stopping never cancels the execution.
    pub async fn run(mut self, session: &mut Session<'_, '_>) -> Result<Followed, OperationError> {
        let limit = session.timeout;
        let follow = async {
            match limit {
                Some(limit) => TimeTimeout(limit, self.follow(session))
                    .await
                    .unwrap_or(Err(OperationError::WaitTimeout { resume: None })),
                None => self.follow(session).await,
            }
        };
        tokio::select! {
            _ = SignalCtrlC() => Ok(Followed::Interrupted),
            followed = follow => followed,
        }
    }

    async fn follow(&mut self, session: &mut Session<'_, '_>) -> Result<Followed, OperationError> {
        let mut failures = 0;
        let mut connected_before = false;
        loop {
            let last_cursor = self.cursor;
            let failure = match self.read_stream(session, connected_before).await {
                Ok(Some(status)) => return Ok(Followed::Finished { status }),
                Ok(None) => OperationError::StreamEnded,
                Err(StreamFailure::Fatal(error)) => return Err(error),
                Err(StreamFailure::Lost(error)) => error.into(),
            };
            connected_before = true;
            failures = if self.cursor > last_cursor {
                1
            } else {
                failures + 1
            };
            if failures > MAX_RECONNECTIONS && session.timeout.is_none() {
                return Err(failure);
            }
            if failures == 1 {
                session.console.notice("Connection lost. Reconnecting...");
            }
            TimeSleep(Duration::from_millis(200 << failures.min(5))).await;
        }
    }

    /// Reads one connection. Returns the final status, or nothing when the Host closed the stream.
    async fn read_stream(
        &mut self,
        session: &mut Session<'_, '_>,
        resumed: bool,
    ) -> Result<Option<String>, StreamFailure> {
        let mut events = self
            .client
            .watch_events(self.scope.clone(), self.execution.clone(), self.cursor)
            .await?;
        let mut redraw = TimeInterval(REDRAW_INTERVAL);
        redraw.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let live = matches!(self.progress, Progress::Live(_));
        loop {
            tokio::select! {
                event = events.next() => {
                    let Some(event) = event? else {
                        return Ok(None);
                    };
                    if let Some(status) = self.observe(&event, session, resumed).await? {
                        return Ok(Some(status));
                    }
                }
                _ = redraw.tick(), if live => self.draw(session).await?,
            }
        }
    }

    async fn observe(
        &mut self,
        event: &Value,
        session: &mut Session<'_, '_>,
        resumed: bool,
    ) -> Result<Option<String>, OperationError> {
        let finished = event
            .get("terminal")
            .map(|terminal| terminal.text_at("status"));
        self.trace_is_stale = true;
        if event.get("timeline").is_some() {
            let cursor = event.get("cursor").and_then(Value::as_u64).unwrap_or(0);
            if cursor <= self.cursor {
                return Ok(None);
            }
            self.cursor = cursor;
        } else if event.get("snapshot").is_some() && resumed {
            // The Host sends the current state again on every connection.
            return Ok(None);
        }
        match self.progress {
            Progress::Silent => {}
            Progress::Timeline if event.get("timeline").is_none() => {}
            Progress::Events | Progress::Timeline => print_event(event, session)?,
            Progress::Live(_) => {
                if finished.is_some() {
                    self.draw(session).await?;
                }
            }
        }
        Ok(finished)
    }

    async fn draw(&mut self, session: &mut Session<'_, '_>) -> Result<(), OperationError> {
        let Progress::Live(view) = &self.progress else {
            return Ok(());
        };
        if self.trace_is_stale {
            // The next tick tries again, so one failed read only delays the picture.
            if let Ok(trace) = self
                .client
                .execution_trace(self.scope.clone(), self.execution.clone())
                .await
            {
                self.trace = trace;
                self.trace_is_stale = false;
            }
        }
        if self.trace.is_null() {
            return Ok(());
        }
        let lines = view.frame(&self.trace, &session.console.terminal, Utc::now());
        let text = lines
            .iter()
            .flat_map(|line| [line.as_str(), "\n"])
            .collect::<String>();
        session.console.redraw(self.drawn_lines, &text)?;
        self.drawn_lines = lines.len();
        Ok(())
    }
}

enum StreamFailure {
    /// The connection broke. The execution may still be running.
    Lost(ControlClientError),
    /// Another attempt would fail in the same way.
    Fatal(OperationError),
}

impl From<ControlClientError> for StreamFailure {
    fn from(error: ControlClientError) -> Self {
        if error.is_connection_loss() {
            Self::Lost(error)
        } else {
            Self::Fatal(error.into())
        }
    }
}

impl From<OperationError> for StreamFailure {
    fn from(error: OperationError) -> Self {
        Self::Fatal(error)
    }
}

pub fn print_event(event: &Value, session: &mut Session<'_, '_>) -> Result<(), OperationError> {
    match session.format {
        OutputFormat::Table => match LiveView::event_line(event) {
            Some(line) => session.console.result(&line),
            None => Ok(()),
        },
        OutputFormat::Name | OutputFormat::Json | OutputFormat::JsonPath(_) => {
            session.emit_event(event)
        }
    }
}
