#![cfg(all(feature = "plugin-host", target_os = "linux"))]

mod multiuser;

use std::process::Command;

use multiuser::MultiuserFixture;

#[test]
fn fixture_creates_and_removes_an_attacker_user() {
    let Some(fixture) = MultiuserFixture::create() else {
        return;
    };
    let attacker = fixture.attacker_name().to_owned();
    let output = fixture.run_as_attacker(&["id", "-u"]);
    assert!(
        output.status.success(),
        "attacker identity check failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    drop(fixture);

    let status = Command::new("id")
        .arg(&attacker)
        .status()
        .expect("check that the fixture removed its attacker user");
    assert!(!status.success(), "fixture left the attacker user behind");
}
