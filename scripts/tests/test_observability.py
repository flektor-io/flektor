from __future__ import annotations

import unittest

from check_observability import MetricEmissions, ROOT, TraceAttributeEmissions


class MetricEmissionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.emissions = MetricEmissions.load()
        self.alerts = (ROOT / "docs/operations/alerts.yml").read_text(encoding="utf-8")
        self.runbooks = (ROOT / "docs/operations/runbooks.md").read_text(encoding="utf-8")

    def test_every_emitted_metric_is_cataloged_and_labels_are_allowed(self) -> None:
        # Arrange
        sources = self.emissions.sources()

        # Act
        errors, count, names = self.emissions.inspect(sources)

        # Assert
        self.assertEqual(errors, [])
        self.assertGreater(count, 100)
        self.assertEqual(names, set(self.emissions.catalog))

    def test_uncataloged_metric_is_rejected_even_behind_a_disabled_feature(self) -> None:
        # Arrange
        source = '#[cfg(feature = "unavailable")] fn emit() { metrics::counter!("flektor_new_metric").increment(1); }'

        # Act
        errors, count, _ = self.emissions.inspect({"fixture.rs": source})

        # Assert
        self.assertEqual(count, 1)
        self.assertIn("uncataloged metric", errors[0])

    def test_a_metric_with_the_wrong_kind_is_rejected(self) -> None:
        # Arrange
        source = 'gauge!("flektor_workflow_total").set(1.0);'

        # Act
        errors, _, _ = self.emissions.inspect({"fixture.rs": source})

        # Assert
        self.assertIn("catalog requires counter", errors[0])

    def test_label_scan_rejects_identifier_labels_outside_the_allowlist(self) -> None:
        # Arrange
        sources = [
            f'counter!("flektor_workflow_total", "{key}" => value).increment(1);'
            for key in ("execution_id", "run_id")
        ]

        # Act
        errors = [self.emissions.inspect({"fixture.rs": source})[0] for source in sources]

        # Assert
        self.assertTrue(all("forbidden identifier label" in result[0] for result in errors))

    def test_new_missing_and_duplicate_label_keys_are_rejected(self) -> None:
        # Arrange
        sources = [
            'counter!("flektor_workflow_total", "workflow_id" => "orders", "terminal_state" => "completed", "new_label" => "value");',
            'counter!(names::WORKFLOW_TOTAL, "workflow_id" => workflow);',
            'counter!(names::WORKFLOW_TOTAL, "workflow_id" => workflow, "workflow_id" => workflow);',
        ]

        # Act
        errors = [self.emissions.inspect({"fixture.rs": source})[0] for source in sources]

        # Assert
        self.assertTrue(all(errors), errors)

    def test_dynamic_metric_names_and_label_lists_fail_closed(self) -> None:
        # Arrange
        sources = [
            'counter!(dynamic_name);',
            'counter!("flektor_workflow_total", labels);',
        ]

        # Act
        errors = [self.emissions.inspect({"fixture.rs": source})[0] for source in sources]

        # Assert
        self.assertTrue(all(errors), errors)

    def test_nested_arguments_are_read_without_treating_comments_or_literals_as_emissions(self) -> None:
        # Arrange
        source = '''
            // counter!("uncataloged");
            let example = r#"counter!("uncataloged")"#;
            metrics::counter!(names::WORKFLOW_TOTAL,
                "workflow_id" => guard.label("a,b").into_owned(),
                "terminal_state" => normalize(["a", "b"], nested(1, 2)),
            ).increment(1);
            #[cfg(test)] mod tests { fn fixture() { counter!("application_user_metric"); } }
        '''

        # Act
        errors, count, names = self.emissions.inspect({"fixture.rs": source})

        # Assert
        self.assertEqual(errors, [])
        self.assertEqual(count, 1)
        self.assertEqual(names, {"flektor_workflow_total"})

    def test_a_macro_alias_cannot_bypass_emission_discovery(self) -> None:
        # Arrange
        source = 'use metrics::counter as emit; emit!("flektor_uncataloged");'

        # Act
        errors, _, _ = self.emissions.inspect({"fixture.rs": source})

        # Assert
        self.assertIn("retain their canonical names", errors[0])

    def test_alert_metrics_and_runbook_anchors_are_cataloged(self) -> None:
        # Arrange

        # Act
        errors, count = self.emissions.inspect_alerts(self.alerts, self.runbooks)

        # Assert
        self.assertEqual(errors, [])
        self.assertGreater(count, 0)

    def test_an_alert_with_an_unknown_metric_is_rejected(self) -> None:
        # Arrange
        alerts = self.alerts.replace(
            "expr: flektor_worker_queue_oldest_age_seconds > 30",
            "expr: flektor_unknown_metric > 30",
            1,
        )

        # Act
        errors, _ = self.emissions.inspect_alerts(alerts, self.runbooks)

        # Assert
        self.assertTrue(any("uncataloged metric: flektor_unknown_metric" in error for error in errors))

    def test_an_alert_with_a_broken_runbook_anchor_is_rejected(self) -> None:
        # Arrange
        alerts = self.alerts.replace(
            "runbook: docs/operations/runbooks.md#stalled-queue",
            "runbook: docs/operations/runbooks.md#missing-section",
            1,
        )

        # Act
        errors, _ = self.emissions.inspect_alerts(alerts, self.runbooks)

        # Assert
        self.assertTrue(any("missing runbook anchor: missing-section" in error for error in errors))


class TraceAttributeEmissionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.emissions = TraceAttributeEmissions.load()

    def test_every_production_span_and_event_attribute_is_cataloged(self) -> None:
        # Arrange
        sources = MetricEmissions.sources()

        # Act
        errors, span_count, event_count = self.emissions.inspect(sources)

        # Assert
        self.assertEqual(errors, [])
        self.assertGreater(span_count, 0)
        self.assertGreater(event_count, 0)

    def test_unlisted_span_attribute_is_rejected(self) -> None:
        # Arrange
        source = 'fn emit(span: TelemetrySpan) { span.with_attribute("custom_id", "value"); }'

        # Act
        errors, span_count, event_count = self.emissions.inspect({"fixture.rs": source})

        # Assert
        self.assertEqual(span_count, 1)
        self.assertEqual(event_count, 0)
        self.assertIn("unlisted spans attribute: custom_id", errors[0])

    def test_unlisted_event_attribute_is_rejected(self) -> None:
        # Arrange
        source = 'fn emit() { tracing::info!(custom_field = "value"); }'

        # Act
        errors, _, event_count = self.emissions.inspect({"fixture.rs": source})

        # Assert
        self.assertEqual(event_count, 1)
        self.assertIn("unlisted events attribute: custom_field", errors[0])

    def test_forbidden_correlation_identifier_cannot_be_emitted_on_an_event(self) -> None:
        # Arrange
        source = 'fn emit() { tracing::warn!(correlation_id = "execution-1"); }'

        # Act
        errors, _, _ = self.emissions.inspect({"fixture.rs": source})

        # Assert
        self.assertIn("forbidden events attribute: correlation_id", errors[0])

    def test_span_only_correlation_identifier_cannot_be_reclassified_for_events(self) -> None:
        # Arrange
        descriptors = [dict(descriptor) for descriptor in self.emissions.catalog.values()]
        descriptor = next(item for item in descriptors if item["key"] == "execution_id")
        descriptor["events"] = True
        emissions = TraceAttributeEmissions(descriptors)
        source = 'fn emit() { tracing::info!(execution_id = "execution-1"); }'

        # Act
        errors, _, _ = emissions.inspect({"fixture.rs": source})

        # Assert
        self.assertTrue(
            any("correlation identifier is allowed on spans only" in error for error in errors),
            errors,
        )

    def test_correlation_identifier_cannot_be_enabled_as_a_metric_label(self) -> None:
        # Arrange
        descriptors = [dict(descriptor) for descriptor in self.emissions.descriptors]
        descriptor = next(item for item in descriptors if item["key"] == "run_id")
        descriptor["metricLabels"] = True
        emissions = TraceAttributeEmissions(descriptors)

        # Act
        errors, _, _ = emissions.inspect({})

        # Assert
        self.assertTrue(
            any("correlation identifier must be span-only" in error for error in errors),
            errors,
        )

    def test_unlisted_constructor_and_inserted_span_keys_are_rejected(self) -> None:
        # Arrange
        source = '''
            fn new_with_seed() {
                for (key, value) in [("custom_default", "value")] {
                    attributes.insert(key.into(), value);
                }
                attributes.insert("custom_inserted", "value");
            }
        '''

        # Act
        errors, span_count, _ = self.emissions.inspect(
            {"engine/host-api/src/telemetry/contract.rs": source}
        )

        # Assert
        self.assertEqual(span_count, 2)
        self.assertIn("unlisted spans attribute: custom_default", errors[0])
        self.assertIn("unlisted spans attribute: custom_inserted", errors[1])


if __name__ == "__main__":
    unittest.main()
