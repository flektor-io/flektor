#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(rename_all = "camelCase")]
/// Authoring or validation issue associated with a workflow document location.
pub struct Diagnostic {
    /// Stable code identifying the issue.
    pub code: String,
    /// JSON Pointer or authoring path to the affected value.
    pub path: String,
    /// Optional identifier of the affected subject.
    pub subject: Option<String>,
    /// Optional expected value or form.
    pub expected: Option<String>,
    /// Optional value found in the workflow document.
    pub actual: Option<String>,
    /// Optional related path or symbol reference.
    pub reference: Option<String>,
    /// Severity assigned to the diagnostic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity: Option<DiagnosticSeverity>,
    /// Optional source-code location that produced the diagnostic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<DiagnosticOrigin>,
    /// Suggested edits or actions that may resolve the diagnostic.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub suggestions: Vec<String>,
    /// Optional link to documentation about the diagnostic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docs: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
/// Severity assigned to a workflow diagnostic.
pub enum DiagnosticSeverity {
    /// The workflow contains an error that prevents validation from succeeding.
    Error,
    /// The workflow contains a non-fatal issue.
    Warning,
    /// The diagnostic provides additional information.
    Info,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(rename_all = "camelCase")]
/// Source-code location associated with a diagnostic.
pub struct DiagnosticOrigin {
    /// Source file path.
    pub file: String,
    /// One-based source line number.
    pub line: u32,
    /// Optional symbol containing the issue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
}

impl Diagnostic {
    pub(super) fn new(code: &str, path: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            path: path.into(),
            subject: None,
            expected: None,
            actual: None,
            reference: None,
            severity: None,
            origin: None,
            suggestions: Vec::new(),
            docs: None,
        }
    }

    pub(super) fn with_severity(mut self, severity: DiagnosticSeverity) -> Self {
        self.severity = Some(severity);
        self
    }

    pub(super) fn with_suggestions(mut self, suggestions: Vec<String>) -> Self {
        self.suggestions = suggestions;
        self
    }

    pub(super) fn with_docs(mut self, docs: impl Into<String>) -> Self {
        self.docs = Some(docs.into());
        self
    }

    pub(super) fn with_expected(mut self, expected: impl Into<String>) -> Self {
        self.expected = Some(expected.into());
        self
    }

    pub(super) fn with_actual(mut self, actual: impl Into<String>) -> Self {
        self.actual = Some(actual.into());
        self
    }

    #[track_caller]
    pub(super) fn at_origin(mut self) -> Self {
        let location = std::panic::Location::caller();
        self.origin = Some(DiagnosticOrigin {
            file: location.file().to_string(),
            line: location.line(),
            symbol: None,
        });
        self
    }
}

impl Display for Diagnostic {
    /// Writes the place, the code and the help on one line, for the author of the workflow.
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        let mut text = [self.path.as_str(), ": ", &self.code].concat();
        if let Some(subject) = &self.subject {
            text.extend([" \"", subject, "\""]);
        }
        if let Some(help) = self.expected.as_ref().or(self.suggestions.first()) {
            text.extend(["; ", help]);
        }
        if let Some(actual) = &self.actual {
            text.extend(["; found ", actual]);
        }
        formatter.write_str(&text)
    }
}

impl From<AuthoringDiagnostic> for Diagnostic {
    fn from(diagnostic: AuthoringDiagnostic) -> Self {
        let suggestions = AuthoringDiagnostic::suggestion(&diagnostic.code)
            .map(str::to_owned)
            .into_iter()
            .collect();
        let docs = diagnostic
            .severity
            .is_some()
            .then(|| "features/07#workflow-authoring-guardrails".into());
        Self {
            code: diagnostic.code,
            path: diagnostic.path,
            subject: diagnostic.subject,
            expected: diagnostic.expected,
            actual: diagnostic.actual,
            reference: None,
            severity: diagnostic.severity.map(|severity| match severity {
                AuthoringDiagnosticSeverity::Advisory => DiagnosticSeverity::Warning,
                AuthoringDiagnosticSeverity::Warning => DiagnosticSeverity::Warning,
                AuthoringDiagnosticSeverity::Error => DiagnosticSeverity::Error,
            }),
            origin: None,
            suggestions,
            docs,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
/// Diagnostics and validation stages produced for a workflow document.
pub struct Report {
    /// Whether only structural validation was requested.
    pub structural_only: bool,
    /// Issues found during validation.
    pub diagnostics: Vec<Diagnostic>,
    /// Validation levels executed to produce this report.
    pub levels_run: Vec<ValidationLevel>,
    /// Optional summary of suggested graph compactions.
    pub compaction: Option<CompactionSummary>,
}

/// Controls optional semantic authoring diagnostics.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct AuthoringValidationOptions {
    /// Diagnostic codes to suppress from the report.
    pub allow: Vec<String>,
}

/// Potential node reduction reported by semantic graph compaction diagnostics.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct CompactionSummary {
    /// Number of nodes that can be folded into their neighbors.
    pub foldable_nodes: usize,
    /// Number of chains eligible for compaction.
    pub chains: usize,
    /// Number of nodes that remain after folding.
    pub nodes_after_folding: usize,
}

impl Report {
    /// Returns whether the report contains no error-level diagnostics.
    pub fn valid(&self) -> bool {
        self.diagnostics
            .iter()
            .all(|diagnostic| diagnostic.severity == Some(DiagnosticSeverity::Warning))
    }
}

impl Display for Report {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        write!(
            formatter,
            "workflow document has {} diagnostic(s)",
            self.diagnostics.len()
        )?;
        for diagnostic in &self.diagnostics {
            formatter.write_str("\n")?;
            Display::fmt(diagnostic, formatter)?;
        }
        Ok(())
    }
}

impl StdError for Report {}

pub(super) fn bound_codes(diagnostics: &mut [Diagnostic]) {
    for diagnostic in diagnostics.iter_mut() {
        if !authoring_semantic::DIAGNOSTIC_CODES.contains(&diagnostic.code.as_str()) {
            panic!(
                "diagnostic code outside the generated vocabulary: {}",
                diagnostic.code
            );
        }
    }
}
impl Diagnostic {
    pub(super) fn with_subject(mut self, subject: impl Into<String>) -> Self {
        self.subject = Some(subject.into());
        self
    }
}

pub(super) fn sort_and_dedup(diagnostics: &mut Vec<Diagnostic>) {
    diagnostics.sort_by(|left, right| {
        left.path
            .cmp(&right.path)
            .then(left.code.cmp(&right.code))
            .then(left.subject.cmp(&right.subject))
    });
    diagnostics.dedup_by(|left, right| {
        left.path == right.path
            && left.code == right.code
            && left.subject == right.subject
            && left.expected == right.expected
            && left.actual == right.actual
            && left.reference == right.reference
            && left.suggestions == right.suggestions
            && left.docs == right.docs
    });
}
