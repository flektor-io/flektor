use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::ui::status::{Tone, heading, printable};
use crate::ui::terminal::Terminal;
use crate::ui::view::{Elapsed, JsonText};

/// Lines that the header, the summary and the cursor use around the node list.
const RESERVED_LINES: usize = 5;

/// The node list of a running execution, small enough to redraw without scrolling.
pub struct LiveView {
    pub compact: bool,
}

impl LiveView {
    /// Renders one frame. Every line fits the terminal, because a wrapped line cannot be replaced.
    pub fn frame(&self, trace: &Value, terminal: &Terminal, now: DateTime<Utc>) -> Vec<String> {
        let nodes = trace
            .get("nodes")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let limit = terminal.height.saturating_sub(RESERVED_LINES).max(1);
        let mut shown = nodes
            .iter()
            .filter(|node| !self.compact || Self::needs_attention(node))
            .collect::<Vec<_>>();
        if shown.len() > limit {
            shown.retain(|node| Self::needs_attention(node));
            shown.truncate(limit);
        }
        let width = shown
            .iter()
            .map(|node| node.text_at("nodeId").chars().count())
            .max()
            .unwrap_or_default();

        let separator = if terminal.ascii { " - " } else { " \u{b7} " };
        let mut header = [
            trace.text_at("workflowId"),
            trace.text_at("execution.executionId"),
            trace.text_at("status"),
        ]
        .to_vec();
        header.extend(Elapsed::of(trace, Some(now)).map(|elapsed| elapsed.precise()));
        let header = clip(&printable(&header.join(separator)), terminal.width);
        let mut lines = vec![heading(&header, terminal.color), String::new()];
        for node in &shown {
            lines.push(Self::node_line(node, width, terminal, now));
        }
        let hidden = nodes.len() - shown.len();
        if hidden > 0 {
            lines.push(clip(&format!("  {hidden} more nodes"), terminal.width));
        }
        lines
    }

    fn node_line(node: &Value, width: usize, terminal: &Terminal, now: DateTime<Utc>) -> String {
        let status = node.text_at("status");
        let name = printable(&node.text_at("nodeId"));
        let padding = " ".repeat(width.saturating_sub(name.chars().count()));
        let duration = Elapsed::of(node, Some(now))
            .map(|elapsed| elapsed.precise())
            .unwrap_or_default();
        let attempts = node
            .get("attempts")
            .and_then(Value::as_array)
            .and_then(|attempts| attempts.last())
            .and_then(|attempt| attempt.get("attempt"))
            .and_then(Value::as_i64)
            .filter(|attempt| *attempt > 1);
        let error = node
            .get("attempts")
            .and_then(Value::as_array)
            .and_then(|attempts| attempts.last())
            .map(|attempt| attempt.text_at("errorCode"))
            .unwrap_or_default();
        let mut detail = vec![format!("{duration:<8}"), status.clone()];
        detail.extend(attempts.map(|attempt| format!("attempt {attempt}")));
        if !error.is_empty() {
            detail.push(error);
        }
        let text = [&name, padding.as_str(), "  ", &detail.join("  ")].concat();
        // The symbol and its space take two columns.
        let text = clip(&printable(&text), terminal.width.saturating_sub(2));
        [
            &Tone::painted_symbol(&status, terminal),
            " ",
            text.trim_end(),
        ]
        .concat()
    }

    fn needs_attention(node: &Value) -> bool {
        !matches!(
            node.text_at("status").as_str(),
            "succeeded" | "skipped" | "pending" | "compensated"
        )
    }

    /// One line for a log: what happened, where and when.
    pub fn event_line(event: &Value) -> Option<String> {
        let columns = if let Some(entry) = event.get("timeline") {
            vec![
                entry.text_at("at"),
                entry.text_at("kind"),
                entry.text_at("nodeId"),
                entry.text_at("terminalStatus"),
                entry.text_at("errorCode"),
            ]
        } else if let Some(terminal) = event.get("terminal") {
            vec![
                event.text_at("observedAt"),
                "execution_finished".into(),
                String::new(),
                terminal.text_at("status"),
            ]
        } else {
            let command = event.get("command")?;
            vec![
                event.text_at("observedAt"),
                "command_received".into(),
                String::new(),
                command.text_at("commandId"),
            ]
        };
        let columns = columns.iter().map(|column| printable(column));
        Some(columns.collect::<Vec<_>>().join("\t").trim_end().to_owned())
    }
}

fn clip(text: &str, width: usize) -> String {
    text.chars().take(width.saturating_sub(1)).collect()
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, Utc};
    use serde_json::{Value, json};

    use crate::ui::live::LiveView;
    use crate::ui::terminal::Terminal;
    use crate::ui::view::JsonText;

    fn now() -> DateTime<Utc> {
        json!({"at": "2026-12-27T12:00:04.200Z"})
            .time_at("at")
            .expect("time")
    }

    fn trace() -> Value {
        json!({
            "workflowId": "orders", "execution": {"executionId": "exec-1"}, "status": "running",
            "startedAt": "2026-12-27T12:00:00Z",
            "nodes": [
                {"nodeId": "map_order", "status": "succeeded",
                 "startedAt": "2026-12-27T12:00:00Z", "finishedAt": "2026-12-27T12:00:00.012Z"},
                {"nodeId": "charge", "status": "running", "startedAt": "2026-12-27T12:00:00.400Z",
                 "attempts": [{"attempt": 2}]},
                {"nodeId": "confirm", "status": "pending"},
            ],
        })
    }

    #[test]
    fn a_frame_shows_progress_attempts_and_elapsed_time() {
        // Arrange
        let terminal = Terminal {
            ascii: true,
            ..Terminal::piped()
        };

        // Act
        let lines = LiveView { compact: false }.frame(&trace(), &terminal, now());

        // Assert
        assert_eq!(
            lines,
            [
                "orders - exec-1 - running - 4.2s",
                "",
                "+ map_order  12ms      succeeded",
                "* charge     3.8s      running  attempt 2",
                "o confirm              pending",
            ]
        );
    }

    #[test]
    fn compact_frames_hide_finished_and_pending_nodes() {
        // Act
        let lines = LiveView { compact: true }.frame(&trace(), &Terminal::piped(), now());

        // Assert
        assert_eq!(lines.len(), 4);
        assert!(lines[2].contains("charge"));
        assert_eq!(lines[3], "  2 more nodes");
    }

    #[test]
    fn no_line_reaches_the_terminal_width() {
        // Arrange
        let terminal = Terminal {
            width: 20,
            ..Terminal::piped()
        };

        // Act
        let lines = LiveView { compact: false }.frame(&trace(), &terminal, now());

        // Assert
        assert!(lines.iter().all(|line| line.chars().count() < 20));
    }

    #[test]
    fn a_large_workflow_keeps_the_active_nodes_on_screen() {
        // Arrange
        let mut nodes = vec![json!({"nodeId": "done", "status": "succeeded"}); 100];
        nodes.push(json!({"nodeId": "active", "status": "running"}));
        let terminal = Terminal {
            height: 10,
            ..Terminal::piped()
        };

        // Act
        let lines = LiveView { compact: false }.frame(&json!({"nodes": nodes}), &terminal, now());

        // Assert
        assert!(lines.len() < 10);
        assert!(lines.iter().any(|line| line.contains("active")));
    }

    #[test]
    fn log_lines_are_tab_separated_and_skip_the_initial_snapshot() {
        // Arrange
        let entry = json!({"timeline": {"at": "T1", "kind": "node_failed", "nodeId": "charge",
            "terminalStatus": "failed", "errorCode": "HTTP_503"}});

        // Act and assert
        assert_eq!(
            LiveView::event_line(&entry).as_deref(),
            Some("T1\tnode_failed\tcharge\tfailed\tHTTP_503")
        );
        assert_eq!(LiveView::event_line(&json!({"snapshot": {}})), None);
    }
}
