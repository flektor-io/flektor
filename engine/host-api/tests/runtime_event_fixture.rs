//! The TypeScript `RuntimeEvent` type is checked against the same fixture.

use flektor_contracts::domain::workflow::EventKind;
use flektor_contracts::ports::RuntimeEvent;
use serde_json::{Value, from_str, from_value, to_value};

#[test]
fn the_runtime_event_fixture_is_what_the_engine_sends() {
    // Arrange
    let fixture: Value = from_str(include_str!(
        "../../../contracts/1.0.0/fixtures/runtime-event.json"
    ))
    .expect("runtime event fixture");

    // Act
    let event: RuntimeEvent = from_value(fixture["event"].clone()).expect("runtime event");

    // Assert
    assert_eq!(to_value(event).expect("serialized event"), fixture["event"]);
    for name in fixture["eventTypes"].as_array().expect("event types") {
        let kind: EventKind = name
            .as_str()
            .expect("event type name")
            .parse()
            .expect("known event type");
        assert_eq!(to_value(kind).expect("serialized kind"), *name);
    }
}
