# EVO-00: Execution pins and engine upgrades

**Outcome:** Implemented.

**Context:** Before each delivery, Engine::validate_execution_pins rebuilds the pin set from the live operator registry and compares it with the pins stored in the execution. The digest of a native operator pin is computed over the whole OperatorDescriptor, including label, description, category, icon, and the full schemas. Any engine release that rewords a description therefore pauses every live execution that uses that operator, and no operation re-pins a paused execution. Graph migration replaces the definition binding and leaves operator and package pins…

**Decision:** All work packages are implemented in 731ab24545b415aadaf882dec4a191b5840d5905: pin identity and compatibility, audited re-pin, target-pin migration and receipts, accepted contract digests, version documentation, and verified installed-package pins. The CLI help reference was regenerated from the Clap model. Contract and protobuf outputs were generated from their canonical sources. Focused Windows validations passed: runtime pin tests (8), Host API migration tests (13), verified package registration (1), PostgreSQL migration pin assertion (1), Host re-pin receipt (1), embedded Host migration planning (1), TypeScript negotiation tests (6), TypeScript migration tests (3), and contract-bundle script tests (31). Rust negotiation tests passed. The release campaign passed once before and once after. Its workload…

**Evidence:** json { "class": "blocked", "blockers": [ { "code": "target_operator_unavailable", "node": "notify", "explanation": "The destination uses an operator that is not registered on this Host." } ] }

**Consequences:** This changes the persisted pin shape, adds a journal event kind, a control RPC, an error detail shape, a permission, and a contract bundle field. All are acceptable before publication and must be reflected in the baselines in the same change. Pin validation runs before every delivery; the compatibility check must reuse compiled schemas and must not add a per-delivery schema compilation. Measure with the existing pins-validation metric before and after.

**Source:** [`docs/RFC/RFC-EVO-00-execution-pins-and-engine-upgrades.md`](../../RFC/RFC-EVO-00-execution-pins-and-engine-upgrades.md). **Related commit:** ["731ab24545b4"](https://github.com/flektor-io/flektor/commit/731ab24545b415aadaf882dec4a191b5840d5905).
