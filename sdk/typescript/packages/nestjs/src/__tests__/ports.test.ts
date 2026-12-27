import 'reflect-metadata';
import { describe, expect, it } from 'bun:test';
import type {
  Clock,
  LogPolicy,
  LogRecord,
  LogSink,
  PortCallContext,
} from '@flektor-io/contracts';
import { Module } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { FlektorPortBridgeHandler } from '../bridge-handler.js';
import { FlektorModule } from '../module.js';
import { FlektorPortManager } from '../port-manager.js';
import { FLEKTOR_CLOCK, FLEKTOR_LOG_SINK } from '../tokens.js';

class CustomClock implements Clock {
  now(): number {
    return 10;
  }
}

class CustomLogSink implements LogSink {
  readonly records: LogRecord[] = [];

  emit(_context: PortCallContext, record: LogRecord): void {
    this.records.push(record);
  }
}

class ExistingClock implements Clock {
  now(): number {
    return 20;
  }
}

class FactoryClock implements Clock {
  constructor(readonly value: number) {}
  now(): number {
    return this.value;
  }
}

class CriticalSink implements LogSink {
  readonly records: LogRecord[] = [];
  emit(_context: PortCallContext, record: LogRecord): void {
    this.records.push(record);
  }
}

class ErrorOnlyPolicy implements LogPolicy {
  readonly minLevel = 'error' as const;
}

@Module({
  providers: [ExistingClock],
  exports: [ExistingClock],
})
class ExistingClockModule {}

@Module({
  providers: [{ provide: 'clock-value', useValue: 30 }],
  exports: ['clock-value'],
})
class FactoryValueModule {}

describe('nestjs port registration', () => {
  it('registers a class binding and exposes readiness', async () => {
    const testingModule = await Test.createTestingModule({
      imports: [
        FlektorModule.forRoot({
          clock: { useClass: CustomClock },
          observability: { logSink: { useClass: CustomLogSink } },
        }),
      ],
    }).compile();

    await testingModule.init();

    expect(testingModule.get<Clock>(FLEKTOR_CLOCK).now()).toBe(10);
    expect(testingModule.get<LogSink>(FLEKTOR_LOG_SINK)).toBeInstanceOf(
      CustomLogSink,
    );
    expect(testingModule.get(FlektorPortManager).readiness().ready).toBe(true);
    const reply = await testingModule.get(FlektorPortBridgeHandler).invoke({
      version: '1',
      callId: 'call-1',
      port: 'clock',
      operation: 'now',
      args: [],
      context: { requestId: 'request-1', attempt: 1 },
    });
    expect(reply).toEqual({ ok: true, payload: 10 });
    await testingModule.close();
  });

  it('uses the existing provider instance without duplicating it', async () => {
    const testingModule = await Test.createTestingModule({
      imports: [
        FlektorModule.forRoot({
          imports: [ExistingClockModule],
          clock: { useExisting: ExistingClock },
        }),
      ],
    }).compile();

    expect(testingModule.get(FLEKTOR_CLOCK)).toBe(
      testingModule.get(ExistingClock),
    );
    await testingModule.close();
  });

  it('resolves instances from an asynchronous factory', async () => {
    const testingModule = await Test.createTestingModule({
      imports: [
        FlektorModule.forRootAsync({
          useFactory: async () => ({ clock: new CustomClock() }),
        }),
      ],
    }).compile();

    expect(testingModule.get<Clock>(FLEKTOR_CLOCK)).toBeInstanceOf(CustomClock);
    await testingModule.close();
  });

  it('resolves declarative bindings from an asynchronous module factory', async () => {
    const testingModule = await Test.createTestingModule({
      imports: [
        FlektorModule.forRootAsync({
          useFactory: async () => ({ clock: { useClass: CustomClock } }),
        }),
      ],
    }).compile();

    expect(testingModule.get<Clock>(FLEKTOR_CLOCK).now()).toBe(10);
    await testingModule.close();
  });

  it('resolves a declarative factory binding with injected dependencies', async () => {
    const testingModule = await Test.createTestingModule({
      imports: [
        FlektorModule.forRoot({
          imports: [FactoryValueModule],
          clock: {
            useFactory: (value: number) => new FactoryClock(value),
            inject: ['clock-value'],
          },
        }),
      ],
    }).compile();

    expect(testingModule.get<Clock>(FLEKTOR_CLOCK).now()).toBe(30);
    await testingModule.close();
  });

  it('routes multiple sinks with independent policies', async () => {
    const first = new CustomLogSink();
    const second = new CriticalSink();
    const testingModule = await Test.createTestingModule({
      imports: [
        FlektorModule.forRoot({
          observability: {
            logs: {
              sinks: [
                { useFactory: () => first },
                { useFactory: () => second, policy: { minLevel: 'error' } },
              ],
            },
          },
        }),
      ],
    }).compile();
    await testingModule.init();
    const handler = testingModule.get(FlektorPortBridgeHandler);
    await handler.invoke({
      version: '1',
      callId: 'log-call',
      port: 'logSink',
      operation: 'emit',
      args: [{ level: 'info', message: 'ignored by critical sink' }],
      context: { requestId: 'request-1', attempt: 1 },
    });
    expect(second.records).toHaveLength(0);
    expect(first.records).toHaveLength(1);
    await testingModule.close();
  });

  it('resolves a declarative global log policy', async () => {
    const sink = new CustomLogSink();
    const testingModule = await Test.createTestingModule({
      imports: [
        FlektorModule.forRoot({
          observability: {
            logs: {
              policy: { useClass: ErrorOnlyPolicy },
              sinks: [{ useFactory: () => sink }],
            },
          },
        }),
      ],
    }).compile();
    await testingModule.init();
    await testingModule.get(FlektorPortBridgeHandler).invoke({
      version: '1',
      callId: 'global-policy-call',
      port: 'logSink',
      operation: 'emit',
      args: [{ level: 'info', message: 'filtered' }],
      context: { requestId: 'request-1', attempt: 1 },
    });
    expect(sink.records).toHaveLength(0);
    await testingModule.close();
  });

  it('rejects an incomplete durable configuration before readiness', async () => {
    await expect(
      Test.createTestingModule({
        imports: [
          FlektorModule.forRoot({
            lifecycle: { mode: 'durable' },
            clock: { useClass: CustomClock },
          }),
        ],
      })
        .compile()
        .then((module) => module.init()),
    ).rejects.toThrow('Required port is not configured');
  });
});
