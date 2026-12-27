use crate::domain::workflow::WorkflowDocument;

impl WorkflowDocument {
    pub fn canonicalize_document(document: &mut WorkflowDocument) -> Result<(), String> {
        document
            .functions
            .sort_by(|left, right| left.name.cmp(&right.name));
        let responders: Vec<String> = document
            .nodes
            .iter()
            .filter(|node| node.respond)
            .map(|node| node.id.clone())
            .collect();
        match responders.as_slice() {
            [] => Ok(()),
            [name] => {
                if let Some(existing) = document.workflow.response_node.as_deref()
                    && existing != name
                {
                    return Err(format!(
                        "node \"{name}\" declares respond but workflow.response_node is \"{existing}\""
                    ));
                }
                document.workflow.response_node = Some(name.clone());
                Ok(())
            }
            _ => Err(format!(
                "multiple nodes declare respond: true ({})",
                responders.join(", ")
            )),
        }
    }
}
