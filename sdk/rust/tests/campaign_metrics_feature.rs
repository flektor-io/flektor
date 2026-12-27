use std::time::Duration;

use flektor_contracts::telemetry::Metrics;

#[test]
fn campaign_metrics_obey_the_opt_in_feature() {
    // Arrange
    Metrics::reset_campaign_metrics();
    let duration = Duration::from_nanos(17);

    // Act
    Metrics::state_projection_observed(duration);
    let snapshot = Metrics::campaign_metrics();

    // Assert
    #[cfg(feature = "campaign-metrics")]
    assert_eq!(snapshot.state_projection_nanos, 17);
    #[cfg(not(feature = "campaign-metrics"))]
    assert_eq!(snapshot.state_projection_nanos, 0);
}
