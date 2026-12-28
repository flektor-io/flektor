use crate::ui::status::{Tone, heading, printable};
use crate::ui::terminal::Terminal;

const GAP: &str = "  ";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Cell {
    text: String,
    tone: Option<Tone>,
}

impl Cell {
    pub fn text(value: &str) -> Self {
        Self {
            text: printable(value),
            tone: None,
        }
    }

    pub fn status(value: &str, terminal: &Terminal) -> Self {
        let value = printable(value);
        Self {
            text: Tone::label(&value, terminal),
            tone: Some(Tone::of(&value)),
        }
    }

    fn width(&self) -> usize {
        self.text.chars().count()
    }

    pub fn render(&self, color: bool) -> String {
        match self.tone {
            Some(tone) => tone.paint(&self.text, color),
            None => self.text.clone(),
        }
    }
}

/// Rows with a header: aligned for a person, separated by tabs for a pipe.
#[derive(Clone, Debug, Default)]
pub struct Table {
    columns: Vec<String>,
    rows: Vec<Vec<Cell>>,
}

impl Table {
    /// Labels and values, one per line.
    pub fn properties(rows: &[(String, Cell)], indent: usize, terminal: &Terminal) -> String {
        let width = rows
            .iter()
            .map(|(name, _)| name.chars().count())
            .max()
            .unwrap_or_default();
        rows.iter()
            .map(|(name, cell)| {
                if terminal.decorated {
                    let missing = width.saturating_sub(name.chars().count());
                    [
                        " ".repeat(indent),
                        heading(name, terminal.color),
                        " ".repeat(missing),
                        GAP.to_owned(),
                        cell.render(terminal.color),
                    ]
                    .concat()
                } else {
                    [
                        " ".repeat(indent),
                        name.clone(),
                        "\t".to_owned(),
                        cell.text.clone(),
                    ]
                    .concat()
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    pub fn new(columns: impl IntoIterator<Item = String>) -> Self {
        Self {
            columns: columns.into_iter().collect(),
            rows: Vec::new(),
        }
    }

    pub fn push(&mut self, row: Vec<Cell>) {
        self.rows.push(row);
    }

    pub fn render(&self, terminal: &Terminal) -> String {
        if !terminal.decorated {
            return self.render_tabs();
        }
        let widths = self
            .columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                self.rows
                    .iter()
                    .filter_map(|row| row.get(index).map(Cell::width))
                    .chain([column.chars().count()])
                    .max()
                    .unwrap_or_default()
            })
            .collect::<Vec<_>>();
        let last = self.columns.len().saturating_sub(1);
        let pad = |rendered: String, width: usize, index: usize| {
            let missing = widths[index].saturating_sub(width);
            if index == last {
                rendered
            } else {
                [rendered, " ".repeat(missing)].concat()
            }
        };
        let header = self
            .columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                pad(
                    heading(column, terminal.color),
                    column.chars().count(),
                    index,
                )
            })
            .collect::<Vec<_>>()
            .join(GAP);
        let rows = self.rows.iter().map(|row| {
            row.iter()
                .enumerate()
                .map(|(index, cell)| pad(cell.render(terminal.color), cell.width(), index))
                .collect::<Vec<_>>()
                .join(GAP)
                .trim_end()
                .to_owned()
        });
        [header]
            .into_iter()
            .chain(rows)
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn render_tabs(&self) -> String {
        let rows = self.rows.iter().map(|row| {
            row.iter()
                .map(|cell| cell.text.as_str())
                .collect::<Vec<_>>()
                .join("\t")
        });
        [self.columns.join("\t")]
            .into_iter()
            .chain(rows)
            .collect::<Vec<_>>()
            .join("\n")
    }
}

#[cfg(test)]
mod tests {
    use crate::ui::table::{Cell, Table};
    use crate::ui::terminal::Terminal;

    fn sample(terminal: &Terminal) -> String {
        let mut table = Table::new(["STATUS".into(), "WORKFLOW".into(), "EXECUTION".into()]);
        for (status, workflow, execution) in [
            ("succeeded", "orders", "exec-1"),
            ("failed", "invoices", "exec-2"),
        ] {
            table.push(vec![
                Cell::status(status, terminal),
                Cell::text(workflow),
                Cell::text(execution),
            ]);
        }
        table.render(terminal)
    }

    #[test]
    fn a_terminal_gets_aligned_columns_without_trailing_space() {
        // Arrange
        let terminal = Terminal {
            decorated: true,
            ..Terminal::piped()
        };

        // Act
        let output = sample(&terminal);

        // Assert
        assert_eq!(
            output,
            "STATUS       WORKFLOW  EXECUTION\n\u{2713} succeeded  orders    exec-1\n\u{2717} failed     invoices  exec-2"
        );
    }

    #[test]
    fn a_pipe_gets_tab_separated_columns() {
        assert_eq!(
            sample(&Terminal::piped()),
            "STATUS\tWORKFLOW\tEXECUTION\nsucceeded\torders\texec-1\nfailed\tinvoices\texec-2"
        );
    }

    #[test]
    fn color_does_not_change_alignment() {
        // Arrange
        let plain = Terminal {
            decorated: true,
            ..Terminal::piped()
        };
        let colored = Terminal {
            color: true,
            ..plain
        };

        // Act
        let mut output = sample(&colored);
        for code in ["\u{1b}[0m", "\u{1b}[1m", "\u{1b}[31m", "\u{1b}[32m"] {
            output = output.replace(code, "");
        }

        // Assert
        assert_eq!(output, sample(&plain));
    }
}
