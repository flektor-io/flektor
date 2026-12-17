import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { cpus, platform, release, totalmem } from 'node:os';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { defineCodeWorkflow } from '../../../sdk/typescript/packages/code/src/code.ts';
import { defineHostOperator } from '../../../sdk/typescript/packages/sdk/src/host-operators.ts';
import { Workflow } from '../../../sdk/typescript/packages/sdk/src/authoring.ts';
import { Flektor } from '../../../sdk/typescript/packages/sdk/src/session.ts';

const warmupIterations = positiveInteger('FLEKTOR_BENCH_WARMUP', 10);
const measuredIterations = positiveInteger('FLEKTOR_BENCH_ITERATIONS', 100);
const workerConcurrency = 2;
const constant = 42;
const scope = {
  organization: 'flektor-benchmarks',
  project: 'sdk-03-host-operator-call',
  environment: 'local',
};
const workload = {
  revision: 'sdk-03-host-operator-call-v1',
  lanes: [
    { name: 'graph_mapping', operation: 'core.mapping', value: constant },
    {
      name: 'graph_host_operator',
      operation: 'APP.BENCH:CONSTANT',
      value: constant,
    },
    {
      name: 'graph_code_workflow_call',
      operation: 'core.workflow_call',
      value: constant,
      childVersion: '1.0.0',
    },
  ],
  workerConcurrency,
  validationUtilities: 'test-engine-preload/Ajv2020',
  warmupIterations,
  measuredIterations,
};
const workloadDigest = `sha256:${createHash('sha256')
  .update(JSON.stringify(workload))
  .digest('hex')}`;
const repositoryRoot = resolve(
  dirname(fileURLToPath(import.meta.url)),
  '../../..',
);

function positiveInteger(name: string, fallback: number): number {
  const value = Number.parseInt(process.env[name] ?? '', 10);
  return Number.isSafeInteger(value) && value > 0 ? value : fallback;
}

function commandOutput(program: string, args: string[]): string | null {
  try {
    return (
      execFileSync(program, args, {
        cwd: repositoryRoot,
        encoding: 'utf8',
      }).trim() || null
    );
  } catch {
    return null;
  }
}

function percentile(samples: number[], percentileValue: number): number {
  const sorted = [...samples].sort((left, right) => left - right);
  return sorted[Math.ceil(((sorted.length - 1) * percentileValue) / 100)] ?? 0;
}

async function measureLane(
  host: Flektor,
  registration: Awaited<ReturnType<Flektor['register']>>,
  lane: string,
): Promise<Record<string, unknown>> {
  const samplesNanos: number[] = [];
  let heapUsedDeltaBytes = 0;
  let peakHeapUsedBytes = process.memoryUsage().heapUsed;

  for (
    let index = 0;
    index < warmupIterations + measuredIterations;
    index += 1
  ) {
    const heapBefore = process.memoryUsage().heapUsed;
    const started = performance.now();
    const result = await host.run(registration, {});
    const elapsedNanos = (performance.now() - started) * 1_000_000;
    const heapAfter = process.memoryUsage().heapUsed;

    if (result.status !== 'succeeded')
      throw new Error(`${lane} returned ${result.status}`);
    if ((result.output as { value?: unknown } | undefined)?.value !== constant)
      throw new Error(
        `${lane} returned an unexpected output: ${JSON.stringify(result.output)}`,
      );

    peakHeapUsedBytes = Math.max(peakHeapUsedBytes, heapAfter);
    heapUsedDeltaBytes = Math.max(heapUsedDeltaBytes, heapAfter - heapBefore);
    if (index >= warmupIterations) samplesNanos.push(elapsedNanos);
  }

  return {
    lane,
    warmupIterations,
    measuredIterations,
    p50Nanos: percentile(samplesNanos, 50),
    p95Nanos: percentile(samplesNanos, 95),
    heapUsedDeltaBytes: Math.max(0, heapUsedDeltaBytes),
    peakHeapUsedBytes,
    allocationMetric:
      'peak positive process.memoryUsage().heapUsed delta; allocation proxy',
    boundary:
      'managed TypeScript Host run; source SDK; test preload supplies Ajv2020 JSON utilities',
    startupIncluded: false,
    registrationIncluded: false,
    cacheState: 'same warm Host session for all lanes',
    outputValue: constant,
  };
}

async function run(): Promise<void> {
  const hostOperator = defineHostOperator({
    kind: 'APP.BENCH:CONSTANT',
    version: '1.0.0',
    effect: 'idempotent',
    inputSchema: {
      type: 'object',
      required: ['value'],
      properties: { value: { type: 'integer' } },
      additionalProperties: false,
    },
    outputSchema: {
      type: 'object',
      required: ['value'],
      properties: { value: { type: 'integer' } },
      additionalProperties: false,
    },
    summary: 'Return a benchmark constant',
    example: { value: constant },
    run: async () => ({ value: constant }),
  });
  const host = await Flektor.create({
    scope,
    startupTimeoutMs: 20_000,
    worker: { concurrency: workerConcurrency },
    hostOperators: [hostOperator],
  });

  try {
    const child = defineCodeWorkflow<Record<string, never>, { value: number }>({
      id: 'sdk-03-benchmark-code-child',
      version: '1.0.0',
      inputSchema: { type: 'object', additionalProperties: false },
      outputSchema: {
        type: 'object',
        required: ['value'],
        properties: { value: { type: 'number' } },
        additionalProperties: false,
      },
      run: async () => ({ value: constant }),
    });
    await host.register(child);

    const mapping = Workflow.create('sdk-03-benchmark-mapping').entry('map');
    const mapped = mapping
      .node('map', 'core.mapping')
      .input({ value: constant })
      .handle();
    const mappingEnd = mapping
      .node('finish', 'core.end')
      .input({ value: mapped.output('value') })
      .handle();
    mapping.edge(mapped.succeeded(), mappingEnd);
    const mappingRegistration = await host.register(mapping);

    const hostCall = Workflow.create('sdk-03-benchmark-host-operator').entry(
      'call',
    );
    const operated = hostCall
      .node('call', 'APP.BENCH:CONSTANT')
      .input({ value: constant })
      .handle();
    const hostEnd = hostCall
      .node('finish', 'core.end')
      .input({ value: operated.output('value') })
      .handle();
    hostCall.edge(operated.succeeded(), hostEnd);
    const hostRegistration = await host.register(hostCall);

    const codeCall = Workflow.create('sdk-03-benchmark-code-call').entry(
      'call',
    );
    const call = codeCall
      .workflowCall('call', {
        workflowId: child.id,
        version: child.version,
        input: { map: {} },
        output: { map: { value: '@node.call.output.value' } },
      })
      .handle();
    const callEnd = codeCall
      .node('finish', 'core.end')
      .input({ value: call.output('value') })
      .handle();
    codeCall.edge(call.succeeded(), callEnd);
    const codeCallRegistration = await host.register(codeCall);

    const measurements = [
      await measureLane(host, mappingRegistration, 'graph_mapping'),
      await measureLane(host, hostRegistration, 'graph_host_operator'),
      await measureLane(host, codeCallRegistration, 'graph_code_workflow_call'),
    ];
    const byLane = new Map(
      measurements.map((measurement) => [measurement.lane, measurement]),
    );
    const mappingResult = byLane.get('graph_mapping');
    const hostResult = byLane.get('graph_host_operator');
    const codeResult = byLane.get('graph_code_workflow_call');
    if (
      mappingResult === undefined ||
      hostResult === undefined ||
      codeResult === undefined
    )
      throw new Error('benchmark lanes did not all produce measurements');

    const status = commandOutput('git', ['status', '--porcelain']);
    const output = {
      schemaVersion: 3,
      benchmark: 'typescript-managed-host-operator-call',
      workloadRevision: workload.revision,
      profile: 'bun',
      featureSet: '@flektor-io/sdk::managed-host; graph; code; host-operator',
      runtime: { bun: Bun.version, node: process.version },
      validationUtilities: 'test-engine-preload/Ajv2020',
      git: {
        commit: commandOutput('git', ['rev-parse', 'HEAD']),
        dirty: status !== null && status.length > 0,
      },
      platform: {
        os: platform(),
        release: release(),
        arch: process.arch,
        cpu: cpus()[0]?.model ?? null,
        logicalCores: cpus().length,
        totalMemoryBytes: totalmem(),
      },
      digest: workloadDigest,
      workerConcurrency,
      measurements,
      addedCostPerCall: {
        hostOperatorVsMapping: {
          p50Nanos:
            Number(hostResult.p50Nanos) - Number(mappingResult.p50Nanos),
          p95Nanos:
            Number(hostResult.p95Nanos) - Number(mappingResult.p95Nanos),
          heapUsedDeltaBytes:
            Number(hostResult.heapUsedDeltaBytes) -
            Number(mappingResult.heapUsedDeltaBytes),
        },
        codeWorkflowVsMapping: {
          p50Nanos:
            Number(codeResult.p50Nanos) - Number(mappingResult.p50Nanos),
          p95Nanos:
            Number(codeResult.p95Nanos) - Number(mappingResult.p95Nanos),
          heapUsedDeltaBytes:
            Number(codeResult.heapUsedDeltaBytes) -
            Number(mappingResult.heapUsedDeltaBytes),
        },
        allocationMetric:
          'peak positive process.memoryUsage().heapUsed delta; allocation proxy',
      },
    };

    console.log(JSON.stringify(output, null, 2));
  } finally {
    await host.close();
  }
}

await run();
