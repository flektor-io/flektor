use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LayoutNode {
    pub node_id: String,
    pub x: f64,
    pub y: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LayoutPartition {
    pub schema_version: u32,
    pub layout_revision: u64,
    pub partition_id: String,
    pub sequence: u32,
    pub nodes: Vec<LayoutNode>,
    pub checksum: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LayoutError {
    InvalidLimit,
    EmptyNodeId,
    DuplicateNode(String),
    InvalidChecksum(String),
    RevisionMismatch,
    InvalidSequence,
    NonFiniteCoordinate(String),
}

impl Display for LayoutError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::InvalidLimit => formatter.write_str("maxNodesPerPartition must be positive"),
            Self::EmptyNodeId => formatter.write_str("layout node ID must not be empty"),
            Self::DuplicateNode(node) => {
                write!(formatter, "layout node {node} appears more than once")
            }
            Self::InvalidChecksum(partition) => {
                write!(
                    formatter,
                    "layout partition {partition} checksum is invalid"
                )
            }
            Self::RevisionMismatch => {
                formatter.write_str("layout partitions use different revisions")
            }
            Self::InvalidSequence => {
                formatter.write_str("layout partition sequence is not contiguous")
            }
            Self::NonFiniteCoordinate(node) => {
                write!(formatter, "layout node {node} has a non-finite coordinate")
            }
        }
    }
}

impl Error for LayoutError {}

impl LayoutPartition {
    pub fn partition_layout(
        layout_revision: u64,
        nodes: &BTreeMap<String, LayoutNode>,
        max_nodes_per_partition: usize,
    ) -> Result<Vec<LayoutPartition>, LayoutError> {
        if max_nodes_per_partition == 0 {
            return Err(LayoutError::InvalidLimit);
        }
        let items = nodes.values().cloned().collect::<Vec<_>>();
        let mut seen = BTreeSet::new();
        for node in &items {
            if node.node_id.trim().is_empty() {
                return Err(LayoutError::EmptyNodeId);
            }
            if !seen.insert(node.node_id.clone()) {
                return Err(LayoutError::DuplicateNode(node.node_id.clone()));
            }
            if !node.x.is_finite() || !node.y.is_finite() {
                return Err(LayoutError::NonFiniteCoordinate(node.node_id.clone()));
            }
        }
        Ok(items
            .chunks(max_nodes_per_partition)
            .enumerate()
            .map(|(index, chunk)| {
                let partition_id = format!("layout-{layout_revision}-{index}");
                let mut partition = LayoutPartition {
                    schema_version: 1,
                    layout_revision,
                    partition_id,
                    sequence: index as u32,
                    nodes: chunk.to_vec(),
                    checksum: String::new(),
                };
                partition.checksum = LayoutPartition::checksum(&partition);
                partition
            })
            .collect())
    }

    pub fn recompose_layout(
        partitions: &[LayoutPartition],
    ) -> Result<BTreeMap<String, LayoutNode>, LayoutError> {
        let mut output = BTreeMap::new();
        let revision = partitions
            .first()
            .map(|partition| partition.layout_revision);
        let mut ordered = partitions.to_vec();
        ordered.sort_by_key(|partition| partition.sequence);
        for (expected_sequence, partition) in ordered.iter().enumerate() {
            if Some(partition.layout_revision) != revision {
                return Err(LayoutError::RevisionMismatch);
            }
            if partition.sequence != expected_sequence as u32 {
                return Err(LayoutError::InvalidSequence);
            }
            if LayoutPartition::checksum(partition) != partition.checksum {
                return Err(LayoutError::InvalidChecksum(partition.partition_id.clone()));
            }
            for node in &partition.nodes {
                if output.insert(node.node_id.clone(), node.clone()).is_some() {
                    return Err(LayoutError::DuplicateNode(node.node_id.clone()));
                }
            }
        }
        Ok(output)
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: JSON values are serializable."
    )]
    fn checksum(partition: &LayoutPartition) -> String {
        let payload = serde_json::json!({
            "schemaVersion": partition.schema_version,
            "layoutRevision": partition.layout_revision,
            "partitionId": partition.partition_id,
            "sequence": partition.sequence,
            "nodes": partition.nodes,
        });
        let bytes = serde_json::to_vec(&payload).expect("JSON values are serializable");
        format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::workflow::{BTreeMap, LayoutError, LayoutNode, LayoutPartition};

    #[test]
    fn a_node_id_that_repeats_across_entries_is_rejected() {
        // Arrange
        let nodes = BTreeMap::from([
            (
                "first".to_string(),
                LayoutNode {
                    node_id: "a".into(),
                    x: 0.0,
                    y: 0.0,
                },
            ),
            (
                "second".to_string(),
                LayoutNode {
                    node_id: "a".into(),
                    x: 1.0,
                    y: 1.0,
                },
            ),
        ]);

        // Act
        let result = LayoutPartition::partition_layout(1, &nodes, 4);

        // Assert
        assert_eq!(result, Err(LayoutError::DuplicateNode("a".into())));
    }

    #[test]
    fn partitions_that_do_not_agree_are_not_recomposed() {
        // Arrange
        let nodes = BTreeMap::from([
            (
                "a".to_string(),
                LayoutNode {
                    node_id: "a".into(),
                    x: 0.0,
                    y: 0.0,
                },
            ),
            (
                "b".to_string(),
                LayoutNode {
                    node_id: "b".into(),
                    x: 1.0,
                    y: 1.0,
                },
            ),
        ]);
        let partitions = LayoutPartition::partition_layout(1, &nodes, 1).expect("partitions");
        let mut mismatched = partitions.clone();
        mismatched[1].layout_revision = 2;
        let mut gapped = partitions.clone();
        gapped[1].sequence = 5;
        let mut duplicated = partitions.clone();
        duplicated[1].nodes = partitions[0].nodes.clone();
        duplicated[1].checksum = LayoutPartition::checksum(&duplicated[1]);

        // Act
        let mismatch = LayoutPartition::recompose_layout(&mismatched);
        let gap = LayoutPartition::recompose_layout(&gapped);
        let duplicate = LayoutPartition::recompose_layout(&duplicated);

        // Assert
        assert_eq!(mismatch, Err(LayoutError::RevisionMismatch));
        assert_eq!(gap, Err(LayoutError::InvalidSequence));
        assert_eq!(duplicate, Err(LayoutError::DuplicateNode("a".into())));
    }

    #[test]
    fn every_layout_error_renders_a_message() {
        // Arrange
        let errors = [
            LayoutError::InvalidLimit,
            LayoutError::EmptyNodeId,
            LayoutError::DuplicateNode("a".into()),
            LayoutError::InvalidChecksum("p".into()),
            LayoutError::RevisionMismatch,
            LayoutError::InvalidSequence,
            LayoutError::NonFiniteCoordinate("a".into()),
        ];

        // Act
        let rendered: Vec<String> = errors.iter().map(ToString::to_string).collect();

        // Assert
        assert!(rendered.iter().all(|message| !message.is_empty()));
        assert!(rendered[2].contains("a"));
        assert!(rendered[3].contains("p"));
        assert!(rendered[6].contains("a"));
    }

    #[test]
    fn partitioning_is_stable_and_recomposition_rejects_tampering() {
        // Arrange
        let nodes = [
            (
                "b".into(),
                LayoutNode {
                    node_id: "b".into(),
                    x: 2.0,
                    y: 0.0,
                },
            ),
            (
                "a".into(),
                LayoutNode {
                    node_id: "a".into(),
                    x: 1.0,
                    y: 0.0,
                },
            ),
        ]
        .into_iter()
        .collect();

        // Act
        let partitions = LayoutPartition::partition_layout(7, &nodes, 1).expect("partitions");

        // Assert
        assert_eq!(partitions[0].nodes[0].node_id, "a");
        assert_eq!(
            LayoutPartition::recompose_layout(&partitions)
                .expect("layout")
                .len(),
            2
        );
        let mut tampered = partitions;
        tampered[0].nodes[0].x = 99.0;
        assert!(matches!(
            LayoutPartition::recompose_layout(&tampered),
            Err(LayoutError::InvalidChecksum(_))
        ));
    }

    #[test]
    fn invalid_layout_payloads_are_rejected_before_partitioning() {
        // Arrange
        let empty = BTreeMap::from([(
            "node".into(),
            LayoutNode {
                node_id: String::new(),
                x: 0.0,
                y: 0.0,
            },
        )]);
        let non_finite = BTreeMap::from([(
            "node".into(),
            LayoutNode {
                node_id: "node".into(),
                x: f64::NAN,
                y: 0.0,
            },
        )]);

        // Act
        let empty_id = LayoutPartition::partition_layout(1, &empty, 10);
        let zero_limit = LayoutPartition::partition_layout(1, &BTreeMap::new(), 0);
        let non_finite_coordinate = LayoutPartition::partition_layout(1, &non_finite, 10);

        // Assert
        assert_eq!(empty_id, Err(LayoutError::EmptyNodeId));
        assert_eq!(zero_limit, Err(LayoutError::InvalidLimit));
        assert!(matches!(
            non_finite_coordinate,
            Err(LayoutError::NonFiniteCoordinate(_))
        ));
    }
}
