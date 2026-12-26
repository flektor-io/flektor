# Connector and plugin evidence (10)

Baseline `e70a1ece145cf127f998b358b176e6a2ef254a36` · 2026-12-26 · Clean initial tree.

## Summary

All 15 entries have promotion targets. Six include a real-service classification. A valid matrix does not establish that a selected test actually ran.

## Scope and method

python -B scripts/internal/check_connector_promotion.py passed for 15 connectors. Joined packageId in `contracts/1.0.0/connector-status.json` and `scripts/internal/connector-promotion-matrix.json` using ConvertFrom-Json. Compared with `docs/features/18-connectors.md:17`–40. Sampled HTTP, SQL and Kubernetes source. No provider run. See [CI-A01](ci-and-documentation-accuracy.md) for run history.

| Connector | Ring | Catalog evidence | Promotion setup |
|---|---|---|---|
| HTTP | Core | Local fake | local |
| SQL | Core | Real service | testcontainers |
| Cache | Incubating | Real service | testcontainers |
| Data plane | Incubating | Real service | testcontainers |
| Data validation | Incubating | Mock only | local |
| DataFrame | Incubating | Mock only | local |
| Decision table | Incubating | Mock only | local |
| Docker | Incubating | Real service | Docker |
| Kubernetes | Incubating | Local fake and real service | Kind |
| Messaging | Incubating | Real service | testcontainers, kafka_conformance plus promotion |
| Python | Incubating | Mock only | local |
| Reconcile | Incubating | Mock only | local |
| S3 | Incubating | Local fake | local |
| Shell | Incubating | Local fake | local |
| SSH | Incubating | Local fake | local |

## What works well

The [authoring guide](../guides/write-a-connector.md) starts with typed deterministic behavior and separates provider responsibilities. HTTP distinguishes rate limits from unavailability and parses retry delays (`connectors/http/provider/src/provider/transport.rs:284`–301). SQL uses a one-connection fixture and a held database lock to exercise pool exhaustion (`connectors/sql/provider/tests/promotion.rs:1244`–1272). The same target includes MySQL through lines 3–5. A separate filename does not imply omitted coverage.

## Findings

### PLUG-A01 An ignored promotion filter can silently stop selecting tests

P1 · Confirmed validation gap · S · CI evidence only.

`scripts/internal/connector-promotion-matrix.json:50`–51 matches the currently ignored test at `connectors/kubernetes/provider/tests/promotion.rs:1457`–1458. The checker verifies the file, classification and nonempty filter (`scripts/internal/check_connector_promotion.py:115`–130). `.github/workflows/connector-promotion.yml:116`–140 passes --ignored and the filter, saves logs and records job status. It does not require exactly one executed case. Renaming the function or removing ignore could leave a successful zero-case selection. No current name mismatch observed.

Require one discovered and executed case for this selected target, using its fully qualified name. Prove the gate rejects a nonexistent filter and an accidentally broadened filter, then retain the successful Kind result.

## Already decided or rejected

The versioned classification is operational for all entries. Only HTTP and SQL are Core. [PLUGIN-02](../RFC/RFC-PLUGIN-02-independent-releases.md) separates publication concerns. Mock evidence for deterministic logic alone does not justify a service requirement.

## Open questions

Which incubating providers warrant a maintained external service fixture before promotion?
