#[derive(Clone, Debug, Default, PartialEq)]
#[non_exhaustive]
/// Set of workflow-wide trace attribute expressions.
pub struct Trace {
    /// Attribute names and expressions evaluated for the trace.
    pub attributes: BTreeMap<String, ValueExpr>,
}

impl Trace {
    /// Creates an empty trace declaration.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds an attribute expression to the trace.
    pub fn attribute(mut self, name: impl Into<String>, value: ValueExpr) -> Self {
        self.attributes.insert(name.into(), value);
        self
    }

}

#[derive(Clone, Debug, Default, PartialEq)]
#[non_exhaustive]
/// Span declaration and input capture settings for a workflow node.
pub struct Span {
    /// Optional display name for the span.
    pub name: String,
    /// Whether the node input should be captured with the span.
    pub record_input: bool,
    /// Attribute names and expressions evaluated for the span.
    pub attributes: BTreeMap<String, ValueExpr>,
}

impl Span {
    /// Creates a span declaration with the supplied name.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            record_input: false,
            attributes: BTreeMap::new(),
        }
    }

    /// Enables or disables input capture for the span.
    pub fn record_input(mut self, record_input: bool) -> Self {
        self.record_input = record_input;
        self
    }

    /// Adds an attribute expression to the span.
    pub fn attribute(mut self, name: impl Into<String>, value: ValueExpr) -> Self {
        self.attributes.insert(name.into(), value);
        self
    }

}
