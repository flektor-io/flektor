use std::collections::{BTreeSet, HashSet};

use crate::contracts::ports::OperatorRegistry;
use crate::domain::node::NodeDefinition;
use crate::domain::workflow::WorkflowDocument;

pub(super) struct ValidationContext<'a> {
    pub document: &'a WorkflowDocument,
    pub nodes: &'a [NodeDefinition],
    pub names: &'a HashSet<&'a str>,
    pub registry: &'a dyn OperatorRegistry,
}

pub(super) enum Scope<'a> {
    All,
    Names(&'a BTreeSet<String>),
}

impl Scope<'_> {
    pub fn for_names(names: &BTreeSet<String>) -> Scope<'_> {
        if names.is_empty() {
            Scope::All
        } else {
            Scope::Names(names)
        }
    }

    pub fn includes(&self, name: &str) -> bool {
        match self {
            Self::All => true,
            Self::Names(names) => names.contains(name),
        }
    }
}

impl<'a> ValidationContext<'a> {
    pub fn new(
        document: &'a WorkflowDocument,
        names: &'a HashSet<&'a str>,
        registry: &'a dyn OperatorRegistry,
    ) -> Self {
        Self {
            document,
            nodes: &document.nodes,
            names,
            registry,
        }
    }
}
