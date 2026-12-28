/// A stable, transport-neutral JSON Schema diagnostic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaIssue {
    /// Schema or instance path where validation found the issue.
    pub pointer: String,
    /// Stable machine-readable issue category.
    pub code: String,
    /// Human-readable explanation suitable for diagnostics.
    pub message: String,
}

impl SchemaIssue {
    /// Creates a diagnostic that is independent of workflow or connector error types.
    pub fn new(
        pointer: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            pointer: pointer.into(),
            code: code.into(),
            message: message.into(),
        }
    }
}

/// Collects schema diagnostics without depending on a particular validation report.
#[derive(Clone, Debug)]
pub struct SchemaIssueCollector {
    issues: Vec<SchemaIssue>,
    max_issues: usize,
    total_issues: usize,
}

impl Default for SchemaIssueCollector {
    fn default() -> Self {
        Self {
            issues: Vec::new(),
            max_issues: usize::MAX,
            total_issues: 0,
        }
    }
}

impl SchemaIssueCollector {
    /// Creates an empty schema diagnostic collector.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a collector that stops retaining diagnostics after the supplied bound.
    pub fn with_limit(max_issues: usize) -> Self {
        Self {
            issues: Vec::with_capacity(max_issues),
            max_issues,
            total_issues: 0,
        }
    }

    /// Records a validation error at a schema or instance path.
    pub fn error(
        &mut self,
        pointer: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
    ) {
        self.total_issues = self.total_issues.saturating_add(1);
        if self.issues.len() < self.max_issues {
            self.issues.push(SchemaIssue::new(pointer, code, message));
        }
    }

    /// Reports whether validation produced any diagnostics.
    pub fn is_empty(&self) -> bool {
        self.total_issues == 0
    }

    /// Returns all collected diagnostics and releases the collector storage.
    pub fn into_issues(self) -> Vec<SchemaIssue> {
        self.issues
    }
}
