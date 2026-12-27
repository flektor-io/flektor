# RFC IMP-11 · Protect reverse compensation order before sharing selection logic

**Proposed · P2 · S · Runtime control flow**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [COR-A01](../analysis/correctness-and-determinism.md), [ARCH-A01](../analysis/architecture-and-maintainability.md)

## Problem and evidence

The [direct test](../../engine/runtime/src/engine/control/commands/tests.rs) uses one eligible undo, so a forward traversal would produce the same list. [Control commands](../../engine/runtime/src/engine/control/commands.rs) derive similar lists for failure and cancellation. Their lifecycle decisions differ.

## Starting point

**First task** — Construct a valid try state with two completed effects, distinct undo descriptors and a third failing step. Include the finally eligibility required by the cancellation path.

**Dependencies** — None.

## Proposal

1. Test both paths before extracting code. Assert the next scheduled undo and the serialized remaining order after that undo completes. Use a fixture whose descriptor order differs from required undo order.
2. Exercise missing handlers, out-of-range completed indices and partially completed compensation. Preserve existing treatment of invalid references.
3. Once tests distinguish both traversal directions, share only the private selector over borrowed state. Leave error fields, cancellation flags, finally handling and scheduling with their respective callers. Avoid a second intermediate list.

## Acceptance and evidence

In an isolated test build change reverse traversal to forward and verify the new assertion fails. Restore the implementation and compare both serialized selections before and after extraction. Confirm no duplicate undo after restoring a partially compensated state. Include a case with no matching handler.

## Compatibility and rollback

No public or journal shape changes. Ordering is behavior-sensitive. Revert the helper if either caller diverges and retain the stronger tests. This does not reopen independent reference models retained by [CQ-3](RFC-CQ-3-duplication-and-dead-code.md).

## Implementation record

Order tests for body failure and cancellation landed first, with the private
`select_compensations` helper in [control commands](../../engine/runtime/src/engine/control/commands.rs).
Error fields, cancellation flags, `finally` handling and scheduling stayed with each caller. The
fixtures declare handlers in execution order, so declaration order differs from the required undo
order, and they cover a completed step with no matching handler, a handler without `with` and an
out-of-range completion index.

Reversing the traversal to forward, separately in each caller before the extraction and once in the
helper after it, made the order assertions fail. The same serialized selections passed before and
after the extraction.

The restore check found a defect. Cancelling a try that was already compensating after a body failure
selected the undo steps again as pending, so a completed undo ran a second time. Cancellation now
keeps the result of undo steps that already ran, schedules the first pending one, and goes to
`finally` after a failed undo, as the failure path does. No public or journal shape changed.

This record does not cover cancellation while a multi-step `finally` is partly complete: the
cancellation path schedules `finally` from its first step, as it did before.
