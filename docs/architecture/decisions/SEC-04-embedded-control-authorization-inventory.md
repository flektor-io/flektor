# SEC-04: Embedded control authorization inventory and guard

**Outcome:** Implemented.

**Context:** At the original baseline, the embedded control surface had 52 ControlHost operations and three inherent control entry points. The documented model is one trusted tenant per Host: possession of the Host bearer grants full control, and ProductScope values are selectors, not isolation. Reading the code shows that the surface actually uses **three different mechanisms**, and the guide says only that the AuthorizationPort "does not authorize every engine or Control operation". There is no single document that says which operation uses…

**Decision:** implemented 2026-11-23. This RFC records the current authentication and authorization path without changing who may access an operation. The source now has 55 ControlHost methods (the 52-operation count below is the original baseline evidence) and three inherent entry points. The inventory and guard are the acceptance tools TEN-00 uses for per-operation authorization.

**Evidence:** docs/security/control-authorization.md lists all 55 current trait operations and the three inherent entry points with a verified mechanism; no operation is unclassified. The guard passes on the repository and fails in both seeded cases. The behavioral test passes for all 55 current operations; if any operation failed it, the failure is reported under SECURITY.md before merging anything else. docs/features/23-security.md links to the inventory; no behavior, public API or wire contract changed.

**Consequences:** **The inventory goes stale.** The guard compares operation names; it cannot check that the mechanism column is still true. Mitigation: WP3 proves authentication behavior per operation, and the inventory header names the files to reread when a handler changes. **A test built from minimal requests reaches validation before authentication** and gives a misleading error. The test asserts the specific error code and records the order in the inventory. **Reader misreads the document as a promise…

**Source:** [`docs/RFC/RFC-SEC-04-embedded-control-authorization-inventory.md`](../../RFC/RFC-SEC-04-embedded-control-authorization-inventory.md). **Related commit:** ["62cd803a11fd"](https://github.com/flektor-io/flektor/commit/62cd803a11fd81f4c49e42799520512bb78a4b85).
