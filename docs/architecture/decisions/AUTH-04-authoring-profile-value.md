# AUTH-04: Authoring profile as a library value

**Outcome:** Implemented.

**Context:** A workflow names things its Host owns: connection profiles such as database:orders, messaging resources and subscriptions, secret handles, enabled operations, and the origins egress policy allows. A person can look these up; a model cannot invent them, and a validator cannot check them without knowing them.

**Decision:** Implemented 2026-11-22 (WPs 0–5). Owner decision recorded on 2026-11-18: Flektor adds no endpoint, control operation, or wire message for authoring. The profile is a value, not a service.

**Evidence:** Implemented 2026-11-22 (WPs 0–5). Owner decision recorded on 2026-11-18: Flektor adds no endpoint, control operation, or wire message for authoring. The profile is a value, not a service.

**Consequences:** A new type and a contract schema; no change to runtime behavior, protocol, or the control plane. Building a profile is a pass over configuration and is not on any hot path.

**Source:** [`docs/RFC/RFC-AUTH-04-authoring-profile-value.md`](../../RFC/RFC-AUTH-04-authoring-profile-value.md). **Related commit:** ["0cd3db8f03ad"](https://github.com/flektor-io/flektor/commit/0cd3db8f03ad6acd90247ba92fbaa0827cea162d).
