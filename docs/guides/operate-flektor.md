# Operate Flektor

Use this checklist with the operation references. It does not define an additional deployment
profile or service-level guarantee.

## Checklist

- [ ] Select the stateless or explicitly composed durable profile and review its current limits.
- [ ] Keep non-loopback listeners authenticated and terminate TLS at the documented external
  boundary.
- [ ] Gate traffic on Host readiness and monitor the configured storage, queue, and provider
  health signals.
- [ ] Set retention, redaction, and access policy for workflow inputs, outputs, traces, and replay
  artifacts.
- [ ] Use the generated [connector and SDK status](../reference/status.md) before relying on an optional
  capability.
- [ ] Route stalled executions through the [debugging guide](debug-a-stuck-workflow.md).
- [ ] Review [current limitations](../features/28-limitations-and-absent-capabilities.md) and
  the [production deployment checklist](production.md).

The [operations guide](../operations/runbooks.md) contains diagnosis steps and
the [alerts](../operations/alerts.yml) describe suggested signals. The
[data-handling guide](../operations/data-handling.md) owns storage, redaction, and retention details; this
page does not duplicate them.
