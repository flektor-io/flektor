use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    #[default]
    Error,
    Warning,
    Info,
}

impl Severity {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Warning => "warning",
            Self::Info => "info",
        }
    }
}

impl Display for Severity {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ValidationIssue {
    pub path: String,
    pub code: String,
    pub message: String,
    pub severity: Severity,
}

impl ValidationIssue {
    fn new(
        path: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
        severity: Severity,
    ) -> Self {
        Self {
            path: path.into(),
            code: code.into(),
            message: message.into(),
            severity,
        }
    }

    pub fn error(
        path: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self::new(path, code, message, Severity::Error)
    }

    pub fn warning(
        path: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self::new(path, code, message, Severity::Warning)
    }

    pub fn info(
        path: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self::new(path, code, message, Severity::Info)
    }

    pub fn is_error(&self) -> bool {
        self.severity == Severity::Error
    }

    pub fn stable_id(&self) -> String {
        let mut digest = Sha256::new();
        digest.update(b"flektor.validation.issue.v1\0");
        digest.update(self.path.as_bytes());
        digest.update([0]);
        digest.update(self.code.as_bytes());
        digest.update([0]);
        digest.update(self.severity.as_str().as_bytes());
        format!("sha256:{}", hex::encode(digest.finalize()))
    }
}

#[derive(Debug, Clone, Default)]
pub struct IssueCollector {
    issues: Vec<ValidationIssue>,
}

impl IssueCollector {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn error(
        &mut self,
        path: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
    ) {
        self.issues
            .push(ValidationIssue::new(path, code, message, Severity::Error));
    }

    pub fn warning(
        &mut self,
        path: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
    ) {
        self.issues
            .push(ValidationIssue::new(path, code, message, Severity::Warning));
    }

    pub fn info(
        &mut self,
        path: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
    ) {
        self.issues
            .push(ValidationIssue::new(path, code, message, Severity::Info));
    }

    pub fn push(&mut self, issue: ValidationIssue) {
        self.issues.push(issue);
    }

    pub fn extend(&mut self, issues: impl IntoIterator<Item = ValidationIssue>) {
        self.issues.extend(issues);
    }

    pub fn has_errors(&self) -> bool {
        self.issues.iter().any(ValidationIssue::is_error)
    }

    pub fn is_empty(&self) -> bool {
        self.issues.is_empty()
    }

    pub fn len(&self) -> usize {
        self.issues.len()
    }

    pub fn as_slice(&self) -> &[ValidationIssue] {
        &self.issues
    }

    pub fn into_issues(self) -> Vec<ValidationIssue> {
        self.issues
    }

    pub fn contains(&self, path: &str, code: &str) -> bool {
        self.issues
            .iter()
            .any(|issue| issue.path == path && issue.code == code)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ValidationReport {
    pub valid: bool,
    pub issues: Vec<ValidationIssue>,
}

impl ValidationReport {
    pub fn new(issues: Vec<ValidationIssue>) -> Self {
        Self {
            valid: !issues.iter().any(ValidationIssue::is_error),
            issues,
        }
    }

    pub fn errors(&self) -> impl Iterator<Item = &ValidationIssue> {
        self.issues.iter().filter(|issue| issue.is_error())
    }

    pub fn warnings(&self) -> impl Iterator<Item = &ValidationIssue> {
        self.issues
            .iter()
            .filter(|issue| issue.severity == Severity::Warning)
    }

    pub fn infos(&self) -> impl Iterator<Item = &ValidationIssue> {
        self.issues
            .iter()
            .filter(|issue| issue.severity == Severity::Info)
    }
}

impl Display for ValidationReport {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        if self.issues.is_empty() {
            return formatter.write_str("validation succeeded");
        }

        let outcome = if self.valid { "completed" } else { "failed" };
        let mut rendered = format!(
            "validation {outcome} with {} issue(s):\n",
            self.issues.len()
        );
        for (index, issue) in self.issues.iter().enumerate() {
            rendered.push_str(&format!(
                "{}. [{}] {} at {}: {}\n",
                index + 1,
                issue.severity,
                issue.code,
                issue.path,
                issue.message
            ));
        }
        formatter.write_str(&rendered)
    }
}

impl Error for ValidationReport {}

impl From<IssueCollector> for ValidationReport {
    fn from(collector: IssueCollector) -> Self {
        Self::new(collector.into_issues())
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::error::{
        Error, IssueCollector, Severity, ValidationIssue, ValidationReport,
    };
    use serde_json::json;

    #[test]
    fn warnings_do_not_invalidate() {
        // Arrange
        let issue =
            ValidationIssue::warning("cache.generationKey", "shared_generation_key", "shared");

        // Act
        let report = ValidationReport::new(vec![issue]);

        // Assert
        assert!(report.valid);
        assert_eq!(report.warnings().count(), 1);
        assert_eq!(report.errors().count(), 0);
    }

    #[test]
    fn a_single_error_invalidates() {
        // Arrange
        let mut collector = IssueCollector::new();
        collector.warning("a", "w", "warn");
        assert!(!collector.has_errors());

        // Act
        collector.error("nodes[0].name", "required", "name is required");
        let has_errors = collector.has_errors();
        let report = ValidationReport::from(collector);

        // Assert
        assert!(has_errors);
        assert!(!report.valid);
        assert_eq!(report.issues.len(), 2);
    }

    #[test]
    fn empty_report_is_valid() {
        // Arrange
        let issues = Vec::new();

        // Act
        let report = ValidationReport::new(issues);

        // Assert
        assert!(report.valid);
        assert!(report.issues.is_empty());
    }

    #[test]
    fn wire_shape_is_camel_case_with_lowercase_severity() {
        // Arrange
        let report = ValidationReport::new(vec![ValidationIssue::error(
            "nodes[0].kind",
            "required",
            "type is required",
        )]);

        // Act
        let value = serde_json::to_value(&report).unwrap();

        // Assert
        assert_eq!(
            value,
            json!({
                "valid": false,
                "issues": [{
                    "path": "nodes[0].kind",
                    "code": "required",
                    "message": "type is required",
                    "severity": "error"
                }]
            })
        );
    }

    #[test]
    fn display_keeps_issue_context() {
        // Arrange
        let report = ValidationReport::new(vec![ValidationIssue::error(
            "nodes[0].triggers",
            "invalid_trigger",
            "trigger is malformed",
        )]);

        // Act
        let rendered = report.to_string();

        // Assert
        assert!(rendered.contains("invalid_trigger"));
        assert!(rendered.contains("nodes[0].triggers"));
        assert!(rendered.contains("trigger is malformed"));
    }

    #[test]
    fn collector_and_issue_helpers_cover_all_severities() {
        // Arrange
        let mut collector = IssueCollector::new();
        collector.info("p", "i", "info");
        collector.push(ValidationIssue::info("q", "i2", "more"));
        collector.extend([ValidationIssue::warning("r", "w", "warn")]);
        assert_eq!(collector.len(), 3);
        assert!(!collector.is_empty());
        assert!(!collector.has_errors());
        assert!(collector.contains("p", "i"));
        assert_eq!(collector.as_slice().len(), 3);

        // Act
        let report = ValidationReport::from(collector);
        let completed =
            ValidationReport::new(vec![ValidationIssue::warning("cache", "shared", "ok")]);
        let rendered = completed.to_string();

        // Assert
        assert!(report.valid);
        assert_eq!(report.infos().count(), 2);
        assert_eq!(report.warnings().count(), 1);
        assert_eq!(Severity::Error.to_string(), "error");
        assert_eq!(Severity::Warning.as_str(), "warning");
        assert_eq!(Severity::Info.as_str(), "info");
        assert!(ValidationIssue::error("a", "c", "m").is_error());
        assert!(!ValidationIssue::warning("a", "c", "m").is_error());
        assert!(
            ValidationIssue::info("a", "c", "m")
                .stable_id()
                .starts_with("sha256:")
        );
        assert_eq!(
            ValidationReport::new(Vec::new()).to_string(),
            "validation succeeded"
        );
        assert!(rendered.contains("completed"));
        assert!(rendered.contains("shared"));
        assert!(Error::source(&report).is_none());
    }
}
