use super::*;

pub(super) struct VolatileNode {
    pub(super) base: Option<Box<dyn NodeOperator>>,
    pub(super) mocks: HashMap<String, JsonMap>,
}

#[async_trait]
impl NodeOperator for VolatileNode {
    fn spec(&self) -> &NodeDefinition {
        static EMPTY: OnceLock<NodeDefinition> = OnceLock::new();
        self.base.as_ref().map_or_else(
            || EMPTY.get_or_init(NodeDefinition::default),
            |node| node.spec(),
        )
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        if input
            .node
            .policies
            .simulation
            .as_ref()
            .is_some_and(|simulation| simulation.force_failure)
        {
            return Err(Error::Message("simulation: forced failure".into()));
        }
        if let Some(fixture) = self.mocks.get(&input.node.id) {
            if let Some(message) = fixture.get("error").and_then(Value::as_str)
                && !message.is_empty()
            {
                return Err(Error::Message(message.to_string()));
            }
            return Ok(Output {
                values: fixture
                    .iter()
                    .filter(|(key, _)| key.as_str() != "error")
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
                variables: Default::default(),
                extension_state: Default::default(),
            }
            .into_outcome());
        }
        if let Some(base) = &self.base {
            return base.run(context, input, runtime).await;
        }
        Ok(Output {
            values: JsonMap::from_iter([("node".into(), Value::String(input.node.id.clone()))]),
            variables: Default::default(),
            extension_state: Default::default(),
        }
        .into_outcome())
    }
}
