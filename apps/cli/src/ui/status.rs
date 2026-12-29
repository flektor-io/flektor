use crate::ui::terminal::Terminal;

const RESET: &str = "\u{1b}[0m";

/// The meaning of a status. It selects a symbol and one of the 16 terminal colors.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Tone {
    Good,
    Bad,
    Active,
    Waiting,
    Muted,
}

impl Tone {
    pub fn of(status: &str) -> Self {
        match status.to_ascii_lowercase().as_str() {
            "succeeded" | "completed" | "valid" | "ready" | "applied" | "active" | "ok"
            | "registered" | "short_circuited" | "serving" | "compatible" => Self::Good,
            "failed" | "timed_out" | "terminated" | "rejected" | "invalid" | "error"
            | "unavailable" | "incompatible" => Self::Bad,
            "running" | "retrying" | "compensating" | "pausing" | "starting" => Self::Active,
            "waiting" | "paused" | "pending" | "queued" | "accepted" | "draining" | "warning" => {
                Self::Waiting
            }
            _ => Self::Muted,
        }
    }

    const fn color(self) -> &'static str {
        match self {
            Self::Good => "\u{1b}[32m",
            Self::Bad => "\u{1b}[31m",
            Self::Active => "\u{1b}[36m",
            Self::Waiting => "\u{1b}[33m",
            Self::Muted => "\u{1b}[90m",
        }
    }

    pub const fn symbol(self, ascii: bool) -> &'static str {
        match (self, ascii) {
            (Self::Good, false) => "\u{2713}",
            (Self::Good, true) => "+",
            (Self::Bad, false) => "\u{2717}",
            (Self::Bad, true) => "x",
            (Self::Active, false) => "\u{25cf}",
            (Self::Active, true) => "*",
            (Self::Waiting, false) => "\u{25cc}",
            (Self::Waiting, true) => "o",
            (Self::Muted, _) => "-",
        }
    }

    /// Reports whether an execution status needs no further waiting, and whether it is a success.
    pub fn finished(status: &str) -> Option<bool> {
        match status.to_ascii_lowercase().as_str() {
            "succeeded" | "completed" | "short_circuited" => Some(true),
            "failed" | "cancelled" | "terminated" | "compensated" | "timed_out" => Some(false),
            _ => None,
        }
    }

    /// A status as text. The word is always present, so meaning never depends on color or symbols.
    pub fn label(status: &str, terminal: &Terminal) -> String {
        if terminal.decorated {
            [Self::of(status).symbol(terminal.ascii), " ", status].concat()
        } else {
            status.to_owned()
        }
    }

    pub fn painted_symbol(status: &str, terminal: &Terminal) -> String {
        let tone = Self::of(status);
        tone.paint(tone.symbol(terminal.ascii), terminal.color)
    }

    pub fn paint(self, text: &str, color: bool) -> String {
        if color {
            [self.color(), text, RESET].concat()
        } else {
            text.to_owned()
        }
    }
}

pub fn heading(text: &str, color: bool) -> String {
    if color {
        ["\u{1b}[1m", text, RESET].concat()
    } else {
        text.to_owned()
    }
}

/// Replaces control characters, so a value from the Host cannot move the cursor or hide text.
pub fn printable(text: &str) -> String {
    text.chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use crate::ui::status::{Tone, printable};
    use crate::ui::terminal::Terminal;

    #[test]
    fn a_status_keeps_its_word_in_every_mode() {
        // Arrange
        let decorated = Terminal {
            decorated: true,
            ..Terminal::piped()
        };
        let ascii = Terminal {
            ascii: true,
            ..decorated
        };

        // Act
        let labels = [
            Tone::label("failed", &decorated),
            Tone::label("failed", &ascii),
            Tone::label("failed", &Terminal::piped()),
        ];

        // Assert
        assert_eq!(labels, ["\u{2717} failed", "x failed", "failed"]);
    }

    #[test]
    fn status_tones_ignore_case_and_unknown_values_stay_neutral() {
        assert_eq!(Tone::of("SUCCEEDED"), Tone::Good);
        assert_eq!(Tone::of("something-new"), Tone::Muted);
        assert_eq!(Tone::Good.paint("ok", false), "ok");
    }

    #[test]
    fn values_cannot_carry_terminal_control_sequences() {
        assert_eq!(printable("a\u{1b}[2Jb\nc"), "a [2Jb c");
    }
}
