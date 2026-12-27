use flektor_sdk::testing::{ReplayCheckTarget, check_replay};
use flektor_sdk::{ReplayExport, Workflow};
use serde_json::{Value, json};

fn workflow(id: &str) -> Workflow {
    let mut builder = Workflow::create(id);
    builder.event("test.started", json!({"type": "object"}));
    let finish = builder.delay("finish", 0);
    builder.entry([finish]);
    builder.build().expect("consumer workflow builds")
}

#[test]
fn an_exported_history_can_be_loaded_and_checked_from_a_consumer_project() {
    let replay_export: ReplayExport =
        serde_json::from_str(include_str!("fixtures/replay-export.json"))
            .expect("serialized replay export loads through the SDK type");
    assert!(replay_export.history_complete);

    let export: Value = serde_json::to_value(replay_export).expect("replay export serializes");
    let result = check_replay(
        &export,
        &ReplayCheckTarget::new(workflow("replay-check"), "2.0.0"),
    )
    .expect("consumer checks the exported history");

    assert_eq!(result.class.as_str(), "compatible");
    assert!(result.blockers.is_empty());
    assert!(result.checked_events > 0);
}
