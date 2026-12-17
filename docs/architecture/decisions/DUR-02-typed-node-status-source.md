# DUR-02: One typed source of node statuses and strict decoding

**Outcome:** Implemented.

**Context:** Node status is stored twice: typed in ExecutionView.nodes[*].status and as strings in ExecutionView.state["statuses"] (StateKeys::state_map_preserving). The completion path reads the string copy: StateKeys::status_map(current.state.get("statuses")) allocates a HashMap<String, String> and parses each value with status.parse().unwrap_or_default(), so an unknown or corrupted value silently becomes NodeStatus::Pending. On resume or replay a node that should be terminal could look runnable and re-run its effect. The cost is also O(N) allocations per completion.

**Decision:** Complete 2026-12-04. All work packages are complete.

**Evidence:** Complete 2026-12-04. All work packages are complete.

**Consequences:** Valid snapshots replay identically. Invalid snapshots now fail loudly. O(N) parsing per completion disappears.

**Source:** [`docs/RFC/RFC-DUR-02-typed-node-status-source.md`](../../RFC/RFC-DUR-02-typed-node-status-source.md). **Related commit:** ["290977867895"](https://github.com/flektor-io/flektor/commit/290977867895f852fcba1dda6313860e8155f0bc).
