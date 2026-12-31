import { describe, expect, test } from 'bun:test';
import fixture from '../../../../../../contracts/1.0.0/fixtures/runtime-event.json';
import type { RuntimeEvent, RuntimeEventType } from '../observability.js';

const EVENT_TYPES: Record<RuntimeEventType, true> = {
  workflow_started: true,
  workflow_finished: true,
  workflow_paused: true,
  workflow_resumed: true,
  workflow_rerun: true,
  node_started: true,
  node_finished: true,
  node_skipped: true,
  node_retrying: true,
  node_waiting: true,
  node_compensating: true,
  node_compensated: true,
  wait_wake_requested: true,
  wait_timed_out: true,
  wait_woken: true,
  error_raised: true,
  execution_suspended: true,
  execution_cancelled: true,
  execution_terminated: true,
  execution_paused: true,
  node_failed_terminal: true,
  execution_restarted: true,
  human_task_created: true,
  human_task_completed: true,
  human_task_rejected: true,
  human_task_expired: true,
  human_task_cancelled: true,
  defer_requested: true,
  defer_scheduled: true,
  defer_failed: true,
  pending_gate_held: true,
  pending_gate_released: true,
  'pins.refreshed': true,
  'history.limit_warning': true,
  expression_function_results_recorded: true,
  workflow_circuit_breaker_changed: true,
};

describe('RuntimeEvent', () => {
  test('describes the event that the engine sends', () => {
    const event: RuntimeEvent = {
      ...fixture.event,
      eventType: fixture.event.eventType as RuntimeEventType,
    };

    expect(Object.keys(EVENT_TYPES)).toEqual(fixture.eventTypes);
    expect(EVENT_TYPES[event.eventType]).toBe(true);
  });
});
