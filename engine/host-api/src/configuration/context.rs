use crate::domain::context::ExecutionContext;
use crate::domain::runtime::TraceContext;
use std::collections::BTreeMap;

use crate::ports::VerifiedIdentity;
pub trait ExecutionContextExt {
    fn with_verified_identity(self, identity: &VerifiedIdentity) -> Self;

    fn trace_context(&self) -> TraceContext;

    fn set_trace_context(&mut self, context: &TraceContext);

    fn outgoing_headers(&self, invocation_id: &str) -> BTreeMap<String, String>;
}

impl ExecutionContextExt for ExecutionContext {
    fn with_verified_identity(self, identity: &VerifiedIdentity) -> Self {
        self.with_principal(identity.principal.clone())
    }

    fn trace_context(&self) -> TraceContext {
        let header = (!self.trace_id.is_empty() && !self.span_id.is_empty())
            .then(|| format!("00-{}-{}-01", self.trace_id, self.span_id));
        let seed = if self.trace_id.is_empty() {
            self.execution.execution_id.as_str()
        } else {
            self.trace_id.as_str()
        };
        TraceContext::adopt_or_start(header.as_deref(), Some(self.tracestate.as_str()), seed)
    }

    fn set_trace_context(&mut self, context: &TraceContext) {
        self.trace_id = context.traceparent.trace_id();
        self.span_id = context.traceparent.span_id();
        self.tracestate = context.tracestate.clone().unwrap_or_default();
    }

    fn outgoing_headers(&self, invocation_id: &str) -> BTreeMap<String, String> {
        let trace = self.trace_context().child(invocation_id);
        let mut headers = self.propagated_headers.clone();
        for (name, value) in trace.headers() {
            headers.insert(name.to_string(), value);
        }
        if !self.baggage.is_empty() {
            headers.insert("baggage".into(), self.baggage.to_header());
        }
        headers
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{Baggage, HeaderAllowlist};

    #[test]
    fn baggage_and_header_allowlists_bound_and_filter_propagated_values() {
        // Arrange
        let entries = (0..40).map(|index| (format!("key-{index}"), "value".to_string()));
        let (baggage, dropped) = Baggage::bounded(entries);
        let allowlist = HeaderAllowlist::new(["X-Trace", "x-request"]);

        // Act
        let (filtered, dropped_headers) = allowlist.filter([
            ("X-Trace", "trace-value"),
            ("Authorization", "secret"),
            ("x-request", "request-value"),
        ]);
        let (parsed, malformed) = Baggage::from_header("one=1, malformed, two=2, =ignored");

        // Assert
        assert_eq!(baggage.len(), Baggage::MAX_ENTRIES);
        assert_eq!(dropped.len(), 8);
        assert!(baggage.validate().is_ok());
        assert_eq!(filtered.len(), 2);
        assert_eq!(dropped_headers, 1);
        assert_eq!(parsed.get("one"), Some("1"));
        assert_eq!(parsed.get("two"), Some("2"));
        assert!(malformed.is_empty());
        assert!(allowlist.allows(" x-trace "));
        assert!(!allowlist.allows("authorization"));
    }
}
