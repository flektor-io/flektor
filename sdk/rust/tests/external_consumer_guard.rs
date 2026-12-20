#[test]
fn external_consumer_compiles_without_internal_hubs() {
    // Arrange
    let sources = [
        include_str!("external-adapter-consumer/src/lib.rs"),
        include_str!("external-adapter-consumer/tests/contract.rs"),
    ];
    let forbidden = [
        "engine_core::internal",
        "domain::internal",
        "contracts::internal",
        "core_runtime::internal",
    ];

    // Act
    let violations = sources
        .iter()
        .flat_map(|source| forbidden.iter().filter(move |path| source.contains(**path)))
        .collect::<Vec<_>>();

    // Assert
    assert!(violations.is_empty(), "forbidden SDK paths: {violations:?}");
}
