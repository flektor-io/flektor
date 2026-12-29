import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { writeSync } from 'node:fs';
import { cpus, platform, release, totalmem } from 'node:os';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Workflow } from '../../../sdk/typescript/packages/sdk/src/authoring.ts';
import { defineHostOperator } from '../../../sdk/typescript/packages/sdk/src/host-operators.ts';
import { Flektor } from '../../../sdk/typescript/packages/sdk/src/session.ts';
import { create } from '@bufbuild/protobuf';
import {
  HostAdminScopeSchema,
  TenantScopeSchema,
} from '../../../sdk/typescript/packages/client/.generated/proto/contracts/1.0.0/proto/flektor_admin_v1_pb.js';

const lane = process.env.FLEKTOR_BENCH_LANE ?? 'b42';
const isolation = process.env.FLEKTOR_BENCH_ISOLATION ?? 'in_process';
const warmupExecutions = positiveInteger('FLEKTOR_BENCH_WARMUP_EXECUTIONS', 8);
const measuredExecutions = positiveInteger('FLEKTOR_BENCH_SAMPLES', 256);
const attribution = process.env.FLEKTOR_BENCH_ATTRIBUTION === '1';
const concurrencyLevels = [1, 8, 32, 128, 256] as const;
const payloadSizes = [1_024, 10_240, 102_400] as const;
const nodeCounts = [1, 5, 20] as const;
const scope = {
  organization: 'flektor-benchmarks',
  project: 'perf-11-host-operator-cost',
  environment: 'local',
};
const repositoryRoot = resolve(
  dirname(fileURLToPath(import.meta.url)),
  '../../..',
);

type ProcessSnapshot = {
  readonly childCpuMicros: number;
  readonly childRssBytes: number;
  readonly childCount: number;
};

function positiveInteger(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined) return fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value <= 0)
    throw new TypeError(`${name} must be a positive integer`);
  return value;
}

function commandOutput(program: string, args: string[]): string | null {
  try {
    return execFileSync(program, args, {
      cwd: repositoryRoot,
      encoding: 'utf8',
    }).trim();
  } catch {
    return null;
  }
}

function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  if (value !== null && typeof value === 'object') {
    const entries = Object.entries(value).sort(([left], [right]) =>
      left < right ? -1 : left > right ? 1 : 0,
    );
    return `{${entries
      .map(([key, item]) => `${JSON.stringify(key)}:${canonicalJson(item)}`)
      .join(',')}}`;
  }
  return JSON.stringify(value);
}

function digest(value: unknown): string {
  return `sha256:${createHash('sha256').update(canonicalJson(value)).digest('hex')}`;
}

function percentile(
  samples: readonly number[],
  percentileValue: number,
): number {
  const sorted = [...samples].sort((left, right) => left - right);
  return sorted[Math.ceil(((sorted.length - 1) * percentileValue) / 100)] ?? 0;
}

function trace(stage: string): void {
  if (!attribution) return;
  const timestampNanos = Math.round(
    (performance.timeOrigin + performance.now()) * 1_000_000,
  ).toString();
  writeSync(
    2,
    `FLEKTOR_PERF11_TRACE ${JSON.stringify({ timestampNanos, stage })}\n`,
  );
}

function failureStatus(stage: string, error: unknown): string {
  if (
    error !== null &&
    typeof error === 'object' &&
    'code' in error &&
    typeof error.code === 'string'
  )
    return `${stage}:${error.code}`;
  return stage;
}

function cpuTimeMicros(value: string): number {
  const parts = value.trim().split(':');
  if (parts.length < 2 || parts.length > 3) return 0;
  const seconds = Number(parts.at(-1));
  const minutes = Number(parts.at(-2));
  const hours = parts.length === 3 ? Number(parts[0]) : 0;
  return Number.isFinite(seconds + minutes + hours)
    ? Math.round((hours * 3_600 + minutes * 60 + seconds) * 1_000_000)
    : 0;
}

function processSnapshot(): ProcessSnapshot {
  const output = commandOutput('ps', ['-axo', 'pid=,ppid=,time=,rss=,comm=']);
  if (output === null)
    return {
      childCpuMicros: 0,
      childRssBytes: 0,
      childCount: 0,
    };
  const processes = output.split('\n').flatMap((line) => {
    const match = line.trim().match(/^(\d+)\s+(\d+)\s+(\S+)\s+(\d+)\s+(.+)$/);
    if (match === null) return [];
    return [
      {
        pid: Number(match[1]),
        ppid: Number(match[2]),
        cpuMicros: cpuTimeMicros(match[3] ?? ''),
        rssBytes: Number(match[4]) * 1_024,
      },
    ];
  });
  const descendants = new Set<number>([process.pid]);
  let changed = true;
  while (changed) {
    changed = false;
    for (const candidate of processes) {
      if (!descendants.has(candidate.pid) && descendants.has(candidate.ppid)) {
        descendants.add(candidate.pid);
        changed = true;
      }
    }
  }
  const children = processes.filter(
    (candidate) =>
      candidate.pid !== process.pid && descendants.has(candidate.pid),
  );
  return {
    childCpuMicros: children.reduce((sum, child) => sum + child.cpuMicros, 0),
    childRssBytes: children.reduce((sum, child) => sum + child.rssBytes, 0),
    childCount: children.length,
  };
}

function singleEndWorkflow(id: string) {
  return Workflow.fromJSON({
    apiVersion: '1.0.0',
    workflow: { id, entry: ['finish'] },
    nodes: [{ id: 'finish', operation: 'core.end', input: { answer: 42 } }],
  } as never);
}

function operatorWorkflow(id: string, size: number, count: number) {
  const payload = 'x'.repeat(size);
  const nodes = Array.from({ length: count }, (_, index) => {
    const nodeId = `operator-${String(index).padStart(2, '0')}`;
    const previous =
      index === 0
        ? undefined
        : `operator-${String(index - 1).padStart(2, '0')}`;
    return {
      id: nodeId,
      operation: 'APP.BENCH:ROUNDTRIP',
      input: {
        payload:
          previous === undefined ? payload : `@node.${previous}.output.payload`,
      },
    };
  });
  const lastNode = `operator-${String(count - 1).padStart(2, '0')}`;
  nodes.push({
    id: 'finish',
    operation: 'core.end',
    input: { payload: `@node.${lastNode}.output.payload` },
  });
  const ids = nodes.map((node) => node.id);
  return {
    workflow: Workflow.fromJSON({
      apiVersion: '1.0.0',
      workflow: { id, entry: [ids[0]] },
      nodes,
      edges: ids.slice(1).map((nodeId, index) => ({
        from: ids[index],
        to: nodeId,
      })),
    } as never),
    payload,
  };
}

async function measuredBatch(
  host: Flektor,
  registration: Awaited<ReturnType<Flektor['register']>>,
  callsInBatch: number,
  expectedPayload: string | undefined,
  instrument: boolean,
): Promise<{
  readonly latencies: number[];
  readonly statuses: string[];
  readonly elapsedNanos: number;
}> {
  const startedBatch = performance.now();
  const calls = Array.from({ length: callsInBatch }, async () => {
    const callStarted = performance.now();
    let executionId: string | undefined;
    if (instrument) {
      trace('sdk_call_entry');
      trace('start_request_sent');
    }
    let handle: Awaited<ReturnType<Flektor['start']>>;
    try {
      handle = await host.start(registration, {});
    } catch (error) {
      return {
        latencyNanos: (performance.now() - callStarted) * 1_000_000,
        status: failureStatus('start_error', error),
      };
    }
    executionId = handle.executionId;
    if (instrument) trace('start_accepted');
    let result: Awaited<
      ReturnType<Awaited<ReturnType<Flektor['start']>>['result']>
    >;
    try {
      result = await handle.result();
    } catch (error) {
      await handle.close();
      return {
        latencyNanos: (performance.now() - callStarted) * 1_000_000,
        status: failureStatus('result_error', error),
      };
    }
    if (instrument) {
      trace('terminal_signal');
      trace('result_returned');
      try {
        const timeline = await host.executions.timeline({
          execution: { executionId },
          pageSize: 100,
        });
        for (const _entry of timeline.entries) trace('timeline_entry');
      } catch {
        trace('timeline_query_error');
      }
    }
    await handle.close();
    if (result.status === 'succeeded' && expectedPayload === undefined) {
      if ((result.output as { answer?: unknown } | undefined)?.answer !== 42)
        throw new Error(`${lane} returned an unexpected B42 result`);
    } else if (
      result.status === 'succeeded' &&
      (result.output as { payload?: unknown } | undefined)?.payload !==
        expectedPayload
    ) {
      throw new Error(`${lane} returned an unexpected payload`);
    }
    return {
      latencyNanos: (performance.now() - callStarted) * 1_000_000,
      status: result.status,
    };
  });
  const results = await Promise.all(calls);
  return {
    latencies: results.map((result) => result.latencyNanos),
    statuses: results.map((result) => result.status),
    elapsedNanos: (performance.now() - startedBatch) * 1_000_000,
  };
}

async function measureCell(
  host: Flektor,
  registration: Awaited<ReturnType<Flektor['register']>>,
  expectedPayload: string | undefined,
  concurrency: number,
  cell: Record<string, unknown>,
): Promise<Record<string, unknown>> {
  const latencies: number[] = [];
  const statuses: string[] = [];
  let elapsedNanos = 0;
  let peakHeapUsedBytes = process.memoryUsage().heapUsed;
  let heapUsedDeltaBytes = 0;
  const cpuStart = process.cpuUsage();
  const processStart = processSnapshot();
  const warmupTarget = attribution
    ? 0
    : Math.max(warmupExecutions, concurrency);
  const measuredTarget = Math.max(measuredExecutions, concurrency);
  const warmupBatches = Math.ceil(warmupTarget / concurrency);
  const measuredBatches = Math.ceil(measuredTarget / concurrency);
  const instrumentCell =
    attribution &&
    concurrency === 1 &&
    (cell.lane === 'ts_run_floor' ||
      (cell.lane === 'ts_host_operator_load' &&
        cell.payloadBytes === payloadSizes[0] &&
        cell.hostOperatorNodes === nodeCounts[0]));
  for (
    let iteration = 0;
    iteration < warmupBatches + measuredBatches;
    iteration += 1
  ) {
    const measured = iteration >= warmupBatches;
    const batchIndex = iteration - warmupBatches;
    const callsInBatch = measured
      ? Math.min(concurrency, measuredTarget - batchIndex * concurrency)
      : Math.min(concurrency, warmupTarget - iteration * concurrency);
    const heapBefore = process.memoryUsage().heapUsed;
    const batch = await measuredBatch(
      host,
      registration,
      callsInBatch,
      expectedPayload,
      instrumentCell && iteration === warmupBatches,
    );
    peakHeapUsedBytes = Math.max(
      peakHeapUsedBytes,
      process.memoryUsage().heapUsed,
    );
    heapUsedDeltaBytes = Math.max(
      heapUsedDeltaBytes,
      process.memoryUsage().heapUsed - heapBefore,
    );
    if (measured) {
      latencies.push(...batch.latencies);
      statuses.push(...batch.statuses);
      elapsedNanos += batch.elapsedNanos;
    }
  }
  const cpu = process.cpuUsage(cpuStart);
  const processStop = processSnapshot();
  const childCpuMicros = Math.max(
    0,
    processStop.childCpuMicros - processStart.childCpuMicros,
  );
  return {
    ...cell,
    concurrency,
    warmupExecutions: warmupTarget,
    measuredBatches,
    measuredExecutions: latencies.length,
    succeededExecutions: statuses.filter((status) => status === 'succeeded')
      .length,
    failedExecutions: statuses.filter((status) => status !== 'succeeded')
      .length,
    terminalStatuses: Object.fromEntries(
      [...new Set(statuses)]
        .sort()
        .map((status) => [
          status,
          statuses.filter((candidate) => candidate === status).length,
        ]),
    ),
    p50Nanos: percentile(latencies, 50),
    p95Nanos: percentile(latencies, 95),
    p99Nanos: percentile(latencies, 99),
    throughputExecutionsPerSecond:
      elapsedNanos === 0
        ? 0
        : (latencies.length * 1_000_000_000) / elapsedNanos,
    throughputSuccessesPerSecond:
      elapsedNanos === 0
        ? 0
        : (statuses.filter((status) => status === 'succeeded').length *
            1_000_000_000) /
          elapsedNanos,
    heapUsedDeltaBytes: Math.max(0, heapUsedDeltaBytes),
    peakHeapUsedBytes,
    processCpuMicros: Math.max(0, cpu.user + cpu.system),
    childProcessCpuMicros: childCpuMicros,
    childProcessRssBytesAtStop: processStop.childRssBytes,
    childProcessCount: processStop.childCount,
    allocationMetric:
      'peak positive process.memoryUsage().heapUsed delta; allocation proxy',
  };
}

async function run(): Promise<void> {
  if (!['b42', 'b43'].includes(lane))
    throw new TypeError('FLEKTOR_BENCH_LANE must be b42 or b43');
  if (!['in_process', 'process'].includes(isolation))
    throw new TypeError(
      'FLEKTOR_BENCH_ISOLATION must be in_process or process',
    );
  const workload = {
    revision: 'perf11-host-operator-load-v1',
    lane,
    isolation,
    concurrencyLevels,
    payloadSizes,
    nodeCounts,
    warmupExecutions,
    measuredExecutions,
    terminalKind: 'core.end',
  };
  const workloadDigest = digest(workload);
  const hostOperator = defineHostOperator({
    kind: 'APP.BENCH:ROUNDTRIP',
    version: '1.0.0',
    effect: 'idempotent',
    inputSchema: {
      type: 'object',
      required: ['payload'],
      properties: { payload: { type: 'string' } },
      additionalProperties: false,
    },
    outputSchema: {
      type: 'object',
      required: ['payload'],
      properties: { payload: { type: 'string' } },
      additionalProperties: false,
    },
    maxInputBytes: 512 * 1024,
    maxOutputBytes: 512 * 1024,
    concurrency: 64,
    summary: 'Echo a payload for the PERF-11 PortBridge lane',
    example: { payload: 'benchmark' },
    run: async (input: { payload: string }) => ({
      payload: input.payload,
    }),
  });
  const host = await Flektor.create({
    scope,
    startupTimeoutMs: 30_000,
    isolation,
    worker: { concurrency: 256, maxInFlightActivations: 512 },
    queue: { capacity: 262_145 },
    hostOperators: [hostOperator],
    admin: {
      enabled: true,
      policy: {
        token: 'a'.repeat(64),
        roles: { host: 'host_administrator' },
      },
    },
  });
  const measurements: Record<string, unknown>[] = [];
  try {
    const admin = host.admin;
    if (admin === undefined) throw new Error('Host administration is disabled');
    await admin.setTenantOperatorAllowSet(
      {
        commandId: `perf11-${lane}-${isolation}-allow-operator`,
        expectedRevision: 0n,
        reason: 'Allow the PERF-11 benchmark host operator',
      },
      {
        scope: create(HostAdminScopeSchema, {
          selector: {
            case: 'tenant',
            value: create(TenantScopeSchema, {
              tenantId: scope.organization,
            }),
          },
        }),
        operators: [{ kind: 'APP.BENCH:ROUNDTRIP' }],
      },
    );
    if (lane === 'b42') {
      const registration = await host.register(
        singleEndWorkflow('perf11-b42-run-floor'),
      );
      for (const concurrency of [1, 32]) {
        measurements.push(
          await measureCell(host, registration, undefined, concurrency, {
            lane: 'ts_run_floor',
            workflowNodes: 1,
            outputBytes: Buffer.byteLength(JSON.stringify({ answer: 42 })),
            workflowDigest: registration.digest,
          }),
        );
      }
    } else {
      const selectedConcurrencyLevels = attribution
        ? [concurrencyLevels[0]]
        : concurrencyLevels;
      const selectedPayloadSizes = attribution
        ? [payloadSizes[0]]
        : payloadSizes;
      const selectedNodeCounts = attribution ? [nodeCounts[0]] : nodeCounts;
      for (const concurrency of selectedConcurrencyLevels) {
        for (const size of selectedPayloadSizes) {
          for (const count of selectedNodeCounts) {
            const id = `perf11-b43-${concurrency}-${size}-${count}`;
            const built = operatorWorkflow(id, size, count);
            const registration = await host.register(built.workflow);
            measurements.push(
              await measureCell(
                host,
                registration,
                built.payload,
                concurrency,
                {
                  lane: 'ts_host_operator_load',
                  payloadBytes: size,
                  hostOperatorNodes: count,
                  workflowNodes: count + 1,
                  workflowDigest: registration.digest,
                },
              ),
            );
          }
        }
      }
    }
  } finally {
    await host.close();
  }
  const status = commandOutput('git', ['status', '--porcelain']);
  console.log(
    JSON.stringify(
      {
        schemaVersion: 1,
        benchmark: 'typescript-run-floor-and-host-operator-load',
        lane,
        workloadRevision: workload.revision,
        digest: workloadDigest,
        sourceTreeDigest: process.env.FLEKTOR_BENCH_SOURCE_TREE_DIGEST ?? null,
        isolation,
        featureSet: '@flektor-io/sdk::managed-host; graph; host-operator',
        runtime: { bun: Bun.version, node: process.version },
        containerImageDigest:
          process.env.FLEKTOR_BENCH_CONTAINER_IMAGE_DIGEST ?? null,
        attribution,
        measurementScope: attribution
          ? 'representative-attribution-cell'
          : 'full-matrix',
        git: {
          commit:
            process.env.FLEKTOR_BENCH_SOURCE_COMMIT ??
            commandOutput('git', ['rev-parse', 'HEAD']),
          dirty:
            process.env.FLEKTOR_BENCH_SOURCE_DIRTY === undefined
              ? status !== null && status.length > 0
              : process.env.FLEKTOR_BENCH_SOURCE_DIRTY === 'true',
        },
        platform: {
          os: platform(),
          release: release(),
          arch: process.arch,
          cpu: cpus()[0]?.model ?? null,
          logicalCores: cpus().length,
          totalMemoryBytes: totalmem(),
        },
        processCpuMetric:
          'parent process.cpuUsage delta; direct and nested child CPU from ps CPU-time deltas',
        measurements,
      },
      null,
      2,
    ),
  );
}

await run();
