import type { JsonObject } from '@flektor-io/types';
import type { TestExecutionRef, TestExecutionResult } from './contracts.js';
import { payload, type TestBridge } from './bridge.js';

/** Manual clock backed by the same timer queues used by the Rust runtime. */
export class TestClock {
  constructor(
    private readonly bridge: TestBridge,
    private readonly drive: (request: JsonObject) => Promise<unknown>,
  ) {}

  get now(): string {
    return payload<{ now: string }>(this.bridge, { method: 'clock' }).now;
  }

  get pendingTimers(): number {
    return payload<{ pendingTimers: number }>(this.bridge, {
      method: 'clock',
    }).pendingTimers;
  }

  async advance(milliseconds: number): Promise<void> {
    if (!Number.isSafeInteger(milliseconds) || milliseconds < 0)
      throw new TypeError('clock advance must be a non-negative safe integer');
    await this.drive({ method: 'advanceClock', milliseconds });
  }

  async advanceToNextTimer(): Promise<void> {
    await this.drive({ method: 'advanceToNextTimer' });
  }
}

/** A workflow handle driven by the native engine test session. */
export class TestExecution {
  constructor(
    private readonly bridge: TestBridge,
    readonly execution: TestExecutionRef,
  ) {}

  result(): Promise<TestExecutionResult> {
    const result = payload<
      Omit<TestExecutionResult, 'revision'> & { revision: string }
    >(this.bridge, {
      method: 'result',
      executionId: this.execution.executionId,
    });
    return Promise.resolve({ ...result, revision: BigInt(result.revision) });
  }
}
