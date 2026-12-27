#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeEvent {
    Started,
    Succeeded,
    Failed,
    TimedOut,
    Compensating,
    Compensated,
}

impl NodeEvent {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::TimedOut => "timed_out",
            Self::Compensating => "compensating",
            Self::Compensated => "compensated",
        }
    }

    pub fn name(self, node: &str) -> String {
        format!("node.{node}.{}", self.as_str())
    }

    pub const fn is_subscribable(self) -> bool {
        !matches!(self, Self::Compensating | Self::Compensated)
    }

    pub fn parse(event_name: &str) -> Option<(&str, Self)> {
        let rest = event_name.strip_prefix("node.")?;
        let (node, kind) = rest.rsplit_once('.')?;
        Some((node, Self::from_kind(kind)?))
    }

    fn from_kind(kind: &str) -> Option<Self> {
        Some(match kind {
            "started" => Self::Started,
            "succeeded" => Self::Succeeded,
            "failed" => Self::Failed,
            "timed_out" => Self::TimedOut,
            "compensating" => Self::Compensating,
            "compensated" => Self::Compensated,
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::NodeEvent;

    #[test]
    fn node_events_round_trip_names_and_subscription_capabilities() {
        // Arrange
        let events = [
            NodeEvent::Started,
            NodeEvent::Succeeded,
            NodeEvent::Failed,
            NodeEvent::TimedOut,
            NodeEvent::Compensating,
            NodeEvent::Compensated,
        ];

        // Act
        let names = events
            .iter()
            .map(|event| event.name("mapping"))
            .collect::<Vec<_>>();
        let parsed = names
            .iter()
            .map(|name| NodeEvent::parse(name))
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(
            parsed,
            events
                .iter()
                .map(|event| Some(("mapping", *event)))
                .collect::<Vec<_>>()
        );
        assert!(events[..4].iter().all(|event| event.is_subscribable()));
        assert!(events[4..].iter().all(|event| !event.is_subscribable()));
        assert_eq!(NodeEvent::parse("workflow.started"), None);
        assert_eq!(NodeEvent::parse("node.mapping.unknown"), None);
    }
}
