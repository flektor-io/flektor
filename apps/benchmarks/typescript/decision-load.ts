import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { cpus, platform, release, totalmem } from 'node:os';
import { performance } from 'node:perf_hooks';
import { setTimeout as sleep } from 'node:timers/promises';
import type { JsonObject, JsonValue } from '@flektor-io/types';
import {
  defineHostOperator,
  HostOperatorError,
} from '../../../sdk/typescript/packages/sdk/src/host-operators.ts';
import { Workflow } from '../../../sdk/typescript/packages/sdk/src/authoring.ts';
import { Flektor } from '../../../sdk/typescript/packages/sdk/src/session.ts';

const workloadRevision = 'perf10-decision-workflow-v1';
const weights = [15, 55, 10, 10, 5, 5] as const;
const layerWidths = [1, 2, 3, 4, 5, 6, 7, 8] as const;
const seed = nonNegativeInteger('FLEKTOR_BENCH_SEED', 39);
const nodes = positiveInteger('FLEKTOR_BENCH_NODES', 120);
const responseBytes = positiveInteger(
  'FLEKTOR_BENCH_RESPONSE_BYTES',
  50 * 1024,
);
const rate = positiveInteger('FLEKTOR_BENCH_RATE', 50);
const clients = positiveInteger(
  'FLEKTOR_BENCH_CLIENTS',
  Math.max(rate * 2, 16),
);
const warmupSeconds = nonNegativeInteger('FLEKTOR_BENCH_WARMUP', 60);
const steadyStateSeconds = positiveInteger('FLEKTOR_BENCH_SECONDS', 600);
const vcpus = positiveInteger('FLEKTOR_BENCH_VCPUS', 2);
const isolation = process.env.FLEKTOR_BENCH_ISOLATION ?? 'in_process';
const scope = {
  organization: 'local',
  project: 'perf-10-decision-load',
  environment: 'local',
};
const repositoryRoot = new URL('../../../', import.meta.url).pathname;
const ruleTable = Array.from(
  { length: 200 },
  (_, score) => [score, score % 7] as const,
);
const decisionByScore = new Map(ruleTable);
const routeSequences = new Map<string, number>();
const uint64Mask = (1n << 64n) - 1n;
const baseDelayNanos = BigInt(1_000_000);

type JsonRecord = JsonObject;
type Sample = {
  endToEndNanos: number;
  criticalExternalNanos: number;
  succeeded: boolean;
  missingTrace?: boolean;
  missingExternalDelays?: boolean;
  incompleteCriticalPath?: boolean;
  postProcessingNanos?: number;
  errorCode?: string;
};

function positiveInteger(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined) return fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value <= 0)
    throw new TypeError(`${name} must be a positive integer`);
  return value;
}

function nonNegativeInteger(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined) return fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 0)
    throw new TypeError(`${name} must be a non-negative integer`);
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

type CgroupSnapshot = {
  version: 'v2' | 'unavailable';
  cpuMax: string | null;
  cpuStat: Record<string, number> | null;
  memoryMax: string | null;
  memoryCurrentBytes: number | null;
  cpusetCpus: string | null;
};

function readCgroupMemoryCurrentBytes(): number | null {
  try {
    const currentBytes = Number(
      readFileSync('/sys/fs/cgroup/memory.current', 'utf8').trim(),
    );
    return Number.isFinite(currentBytes) ? currentBytes : null;
  } catch {
    return null;
  }
}

function readCgroupSnapshot(): CgroupSnapshot {
  const read = (path: string): string | null => {
    try {
      return readFileSync(path, 'utf8').trim();
    } catch {
      return null;
    }
  };
  const cpuMax = read('/sys/fs/cgroup/cpu.max');
  const cpuStatText = read('/sys/fs/cgroup/cpu.stat');
  const memoryMax = read('/sys/fs/cgroup/memory.max');
  const memoryCurrentBytes = readCgroupMemoryCurrentBytes();
  const cpusetCpus = read('/sys/fs/cgroup/cpuset.cpus.effective');
  if (cpuMax === null || cpuStatText === null || memoryMax === null)
    return {
      version: 'unavailable',
      cpuMax,
      cpuStat: null,
      memoryMax,
      memoryCurrentBytes,
      cpusetCpus,
    };
  const cpuStat = Object.fromEntries(
    cpuStatText.split('\n').flatMap((line) => {
      const [key, value] = line.trim().split(/\s+/, 2);
      const parsed = Number(value);
      return key !== undefined && Number.isFinite(parsed)
        ? [[key, parsed]]
        : [];
    }),
  );
  return {
    version: 'v2',
    cpuMax,
    cpuStat,
    memoryMax,
    memoryCurrentBytes,
    cpusetCpus,
  };
}

function cgroupCounterDelta(
  start: CgroupSnapshot,
  stop: CgroupSnapshot,
  counter: string,
): number | null {
  const startValue = start.cpuStat?.[counter];
  const stopValue = stop.cpuStat?.[counter];
  return startValue !== undefined && stopValue !== undefined
    ? Math.max(0, stopValue - startValue)
    : null;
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

export function workloadDigest(
  nodeCount = nodes,
  responseSize = responseBytes,
  workloadSeed = seed,
  compact = false,
): string {
  const descriptor = {
    compact,
    layerWidths,
    nodes: nodeCount,
    responseBytes: responseSize,
    revision: workloadRevision,
    ruleCount: 200,
    seed: workloadSeed,
    weights,
    terminalKind: 'http',
  };
  return `sha256:${createHash('sha256')
    .update(canonicalJson(descriptor))
    .digest('hex')}`;
}

function splitmix64(value: bigint): bigint {
  let next = (value + 0x9e3779b97f4a7c15n) & uint64Mask;
  next = ((next ^ (next >> 30n)) * 0xbf58476d1ce4e5b9n) & uint64Mask;
  next = ((next ^ (next >> 27n)) * 0x94d049bb133111ebn) & uint64Mask;
  return next ^ (next >> 31n);
}

export function nodeCounts(logicNodes: number): number[] {
  const totalWeight = weights.reduce((sum, weight) => sum + weight, 0);
  const counts = weights.map((weight) =>
    Math.floor((logicNodes * weight) / totalWeight),
  );
  const remainders = weights.map(
    (weight) => (logicNodes * weight) % totalWeight,
  );
  while (counts.reduce((sum, count) => sum + count, 0) < logicNodes) {
    let best = 0;
    for (let index = 1; index < remainders.length; index += 1) {
      if ((remainders[index] ?? 0) > (remainders[best] ?? 0)) best = index;
    }
    counts[best] = (counts[best] ?? 0) + 1;
    remainders[best] = 0;
  }
  return counts;
}

function workloadKinds(logicNodes: number): number[] {
  const counts = nodeCounts(logicNodes);
  const kinds = counts.flatMap((count, kind) =>
    Array.from({ length: count }, () => kind),
  );
  let random = BigInt(seed);
  for (let end = kinds.length - 1; end > 0; end -= 1) {
    random = splitmix64(random);
    const swap = Number(random % BigInt(end + 1));
    [kinds[end], kinds[swap]] = [kinds[swap] ?? 0, kinds[end] ?? 0];
  }
  return kinds;
}

function projectionLayers(count: number): string[][] {
  const layers: string[][] = [];
  let index = 0;
  let width = 1;
  while (index < count) {
    const end = Math.min(index + width, count);
    layers.push(
      Array.from(
        { length: end - index },
        (_, offset) => `map-${String(index + offset).padStart(3, '0')}`,
      ),
    );
    index = end;
    width = (width % 8) + 1;
  }
  return layers;
}

function nodeReference(id: string, path: string): string {
  return `@node.${id}.output.${path}`;
}

function addDecimalStrings(left: string, right: string): string {
  const toMinorUnits = (value: string): bigint => {
    const match = /^(\d+)(?:\.(\d{1,2}))?$/.exec(value);
    if (match === null) throw new TypeError('invalid decimal workload value');
    const whole = BigInt(match[1] ?? '0');
    const fraction = BigInt((match[2] ?? '').padEnd(2, '0'));
    return whole * 100n + fraction;
  };
  const minorUnits = toMinorUnits(left) + toMinorUnits(right);
  const whole = minorUnits / 100n;
  const fraction = String(minorUnits % 100n)
    .padStart(2, '0')
    .replace(/0+$/, '');
  return fraction.length === 0 ? String(whole) : `${whole}.${fraction}`;
}

function makeDefinition(baseUrl: string): {
  definition: JsonRecord;
  httpIds: string[];
  decimalValues: Record<string, string>;
} {
  const kinds = workloadKinds(nodes - 1);
  const counts = nodeCounts(nodes - 1);
  const mapLayers = projectionLayers(counts[1] ?? 0);
  const mapIds = new Set(mapLayers.flat());
  const definitionNodes: JsonRecord[] = [];
  const httpIds: string[] = [];
  const validationRefs: Record<string, string> = {};
  const decisionRefs: Record<string, string> = {};
  const matchRefs: Record<string, string> = {};
  const decimalRefs: Record<string, string> = {};
  const decimalValues: Record<string, string> = {};
  const routeNames = [
    'http',
    'mapping',
    'match',
    'validation',
    'decision',
    'decimal',
  ] as const;
  const counters = new Map(routeNames.map((name) => [name, 0]));

  for (let layerIndex = 0; layerIndex < mapLayers.length; layerIndex += 1) {
    const layer = mapLayers[layerIndex] ?? [];
    const prior = mapLayers[layerIndex - 1]?.at(-1);
    const score =
      prior === undefined ? '@event.score' : nodeReference(prior, 'score');
    for (const id of layer) {
      definitionNodes.push({
        id,
        operation: 'core.mapping',
        input: { score, projection: 'decision-workflow' },
      });
    }
  }
  const scoreReference = mapLayers.at(-1)?.at(-1);
  const scoreOutput =
    scoreReference === undefined
      ? '@event.score'
      : nodeReference(scoreReference, 'score');

  let shuffledIndex = 0;
  for (const kind of kinds) {
    if (kind === 1) continue;
    const kindName = routeNames[kind];
    if (kindName === undefined) continue;
    const index = counters.get(kindName) ?? 0;
    counters.set(kindName, index + 1);
    const padded = String(index).padStart(3, '0');
    const rank = shuffledIndex;
    shuffledIndex += 1;
    if (kind === 0) {
      const id = `http-${padded}`;
      const route = `/response-${padded}`;
      httpIds.push(id);
      definitionNodes.push({
        id,
        operation: 'APP.PERF10:HTTP',
        input: { url: `${baseUrl}${route}` },
      });
    } else if (kind === 2) {
      const id = `match-${padded}`;
      definitionNodes.push({
        id,
        operation: 'APP.PERF10:MATCH',
        input: { score: '@event.score' },
      });
      matchRefs[id] = nodeReference(id, 'branch');
    } else if (kind === 3) {
      const id = `validate-${padded}`;
      definitionNodes.push({
        id,
        operation: 'APP.PERF10:VALIDATE',
        input: { score: '@event.score' },
      });
      validationRefs[id] = nodeReference(id, 'valid');
    } else if (kind === 4) {
      const id = `decision-${padded}`;
      definitionNodes.push({
        id,
        operation: 'APP.PERF10:DECISION_TABLE',
        input: { score: '@event.score' },
      });
      decisionRefs[id] = nodeReference(id, 'decision');
    } else if (kind === 5) {
      const id = `decimal-${padded}`;
      const amount = `${rank}.15`;
      const offset = `${seed % 10}.35`;
      definitionNodes.push({
        id,
        operation: 'APP.PERF10:DECIMAL',
        input: { amount, offset },
      });
      decimalRefs[id] = nodeReference(id, 'calculated');
      decimalValues[id] = addDecimalStrings(amount, offset);
    }
  }

  const logicNodeIds = definitionNodes.map((node) => String(node.id));
  const nonProjectionIds = logicNodeIds.filter((id) => !mapIds.has(id));
  const entries = [...(mapLayers[0] ?? []), ...nonProjectionIds];
  const edges: JsonRecord[] = [];
  for (let layerIndex = 1; layerIndex < mapLayers.length; layerIndex += 1) {
    const previous = mapLayers[layerIndex - 1] ?? [];
    for (const to of mapLayers[layerIndex] ?? []) {
      edges.push({ from: { all: previous }, to });
    }
  }
  edges.push({ from: { all: logicNodeIds }, to: 'finish' });
  const body = {
    requestSeed: '@event.seed',
    score: scoreOutput,
    validations: validationRefs,
    decisions: decisionRefs,
    routes: matchRefs,
    decimals: decimalRefs,
    externalScores: Object.fromEntries(
      httpIds.map((id) => [id, nodeReference(id, 'body.score')]),
    ),
    externalDelays: Object.fromEntries(
      httpIds.map((id) => [
        id,
        nodeReference(id, 'headers.x-flektor-benchmark-delay-nanos'),
      ]),
    ),
  };
  definitionNodes.push({
    id: 'finish',
    operation: 'core.end',
    input: { kind: 'http', statusCode: 200, headers: {}, body },
  });
  return {
    definition: {
      apiVersion: '1.0.0',
      workflow: {
        id: `perf10-typescript-${nodes}-${responseBytes}-${seed}`,
        entry: entries,
      },
      nodes: definitionNodes,
      edges,
    },
    httpIds,
    decimalValues,
  };
}

function responseBody(): string {
  const prefix = '{"score":42,"padding":"';
  const suffix = '"}';
  return `${prefix}${'x'.repeat(responseBytes - prefix.length - suffix.length)}${suffix}`;
}

function fnv64(value: string): bigint {
  let hash = 0xcbf29ce484222325n;
  for (const byte of new TextEncoder().encode(value))
    hash = ((hash ^ BigInt(byte)) * 0x100000001b3n) & uint64Mask;
  return hash;
}

function seededDelayNanos(route: string, sequence: number): bigint {
  const quantile =
    splitmix64(BigInt(seed) ^ fnv64(route) ^ BigInt(sequence)) % 10_000n;
  if (quantile < 5_000n) return (80_000_000n * quantile) / 5_000n;
  if (quantile < 9_500n)
    return 80_000_000n + (120_000_000n * (quantile - 5_000n)) / 4_500n;
  if (quantile < 9_900n)
    return 200_000_000n + (100_000_000n * (quantile - 9_500n)) / 400n;
  return 300_000_000n;
}

function startFaultServer(): {
  server: ReturnType<typeof Bun.serve>;
  baseUrl: string;
} {
  const body = responseBody();
  const server = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    fetch: async (request) => {
      const route = new URL(request.url).pathname;
      if (!/^\/response-\d{3}$/.test(route))
        return new Response('not found', { status: 404 });
      const sequence = routeSequences.get(route) ?? 0;
      routeSequences.set(route, sequence + 1);
      const desiredNanos = seededDelayNanos(route, sequence);
      const appliedNanos =
        desiredNanos === 0n
          ? 0n
          : ((desiredNanos + baseDelayNanos - 1n) / baseDelayNanos) *
            baseDelayNanos;
      if (appliedNanos > 0n) await sleep(Number(appliedNanos / baseDelayNanos));
      return new Response(body, {
        status: 200,
        headers: {
          'content-type': 'application/json',
          'x-flektor-benchmark-delay-nanos': String(appliedNanos),
        },
      });
    },
  });
  return { server, baseUrl: `http://127.0.0.1:${server.port}` };
}

function hostOperators(baseUrl: string) {
  const strictObject = (
    properties: JsonObject,
    required: string[],
  ): JsonObject => ({
    type: 'object',
    required,
    properties,
    additionalProperties: false,
  });
  const operators = [
    defineHostOperator<JsonValue, JsonObject>({
      kind: 'APP.PERF10:HTTP',
      version: '1.0.0',
      effect: 'idempotent',
      inputSchema: strictObject({ url: { type: 'string', format: 'uri' } }, [
        'url',
      ]),
      outputSchema: strictObject(
        {
          statusCode: { type: 'integer' },
          headers: {
            type: 'object',
            required: ['x-flektor-benchmark-delay-nanos'],
            properties: {
              'x-flektor-benchmark-delay-nanos': {
                type: 'array',
                items: { type: 'string' },
              },
            },
            additionalProperties: true,
          },
          body: strictObject(
            { score: { type: 'integer' }, padding: { type: 'string' } },
            ['score', 'padding'],
          ),
        },
        ['statusCode', 'headers', 'body'],
      ),
      maxOutputBytes: 256 * 1024,
      concurrency: 64,
      summary: 'Issue one decision workload HTTP fixture request',
      example: { url: `${baseUrl}/response-000` },
      run: async (input, context) => {
        const url = objectValue(input).url;
        if (typeof url !== 'string')
          throw new HostOperatorError(
            'APP.PERF10.URL_MISSING',
            'the request has no url',
          );
        const response = await fetch(url, { signal: context.signal });
        if (!response.ok)
          throw new HostOperatorError(
            'APP.PERF10.HTTP_FAILURE',
            'the fixture server answered with an error status',
          );
        const body = objectValue(await response.json());
        const delay = response.headers.get('x-flektor-benchmark-delay-nanos');
        if (delay === null)
          throw new HostOperatorError(
            'APP.PERF10.DELAY_HEADER_MISSING',
            'the fixture response has no delay header',
          );
        return {
          statusCode: response.status,
          headers: { 'x-flektor-benchmark-delay-nanos': [delay] },
          body,
        };
      },
    }),
    defineHostOperator<JsonValue, JsonObject>({
      kind: 'APP.PERF10:MATCH',
      version: '1.0.0',
      effect: 'idempotent',
      inputSchema: strictObject({ score: { type: 'integer' } }, ['score']),
      outputSchema: strictObject({ branch: { type: 'string' } }, ['branch']),
      summary: 'Select the decision workload route',
      example: { score: 42 },
      run: async () => ({ branch: 'accepted' }),
    }),
    defineHostOperator<JsonValue, JsonObject>({
      kind: 'APP.PERF10:VALIDATE',
      version: '1.0.0',
      effect: 'idempotent',
      inputSchema: strictObject({ score: { type: 'integer' } }, ['score']),
      outputSchema: strictObject({ valid: { type: 'boolean' } }, ['valid']),
      summary: 'Validate the decision score range',
      example: { score: 42 },
      run: async (input) => {
        const score = Number(objectValue(input).score);
        return { valid: Number.isInteger(score) && score >= 0 && score <= 199 };
      },
    }),
    defineHostOperator<JsonValue, JsonObject>({
      kind: 'APP.PERF10:DECISION_TABLE',
      version: '1.0.0',
      effect: 'idempotent',
      inputSchema: strictObject({ score: { type: 'integer' } }, ['score']),
      outputSchema: strictObject({ decision: { type: 'integer' } }, [
        'decision',
      ]),
      summary: 'Evaluate the 200-rule decision table',
      example: { score: 42 },
      run: async (input) => ({
        decision: decisionByScore.get(Number(objectValue(input).score)) ?? 0,
      }),
    }),
    defineHostOperator<JsonValue, JsonObject>({
      kind: 'APP.PERF10:DECIMAL',
      version: '1.0.0',
      effect: 'idempotent',
      inputSchema: strictObject(
        { amount: { type: 'string' }, offset: { type: 'string' } },
        ['amount', 'offset'],
      ),
      outputSchema: strictObject({ calculated: { type: 'string' } }, [
        'calculated',
      ]),
      summary: 'Add two decimal values using exact integer minor units',
      example: { amount: '1.15', offset: '2.35' },
      run: async (input) => {
        const values = objectValue(input);
        if (
          typeof values.amount !== 'string' ||
          typeof values.offset !== 'string'
        )
          throw new HostOperatorError(
            'APP.PERF10.DECIMAL_INPUT_INVALID',
            'amount and offset must be decimal strings',
          );
        return {
          calculated: addDecimalStrings(values.amount, values.offset),
        };
      },
    }),
  ];
  return operators;
}

function objectValue(value: unknown): JsonRecord {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as JsonRecord)
    : {};
}

export function delayValues(
  output: unknown,
  httpIds: string[],
): Map<string, number> {
  const body = objectValue(objectValue(output).body);
  const delays = objectValue(body.externalDelays);
  return new Map(
    httpIds.flatMap((id) => {
      const raw = delays[id];
      const value = Array.isArray(raw) ? raw[0] : raw;
      if (typeof value !== 'string' || !/^[0-9]+$/.test(value)) return [];
      const nanos = Number(value);
      return Number.isSafeInteger(nanos) ? [[id, nanos] as const] : [];
    }),
  );
}

export function externalCriticalPath(
  trace: unknown,
  delays: Map<string, number>,
): number | null {
  const traceObject = objectValue(trace);
  if (!Array.isArray(traceObject.nodes) || !Array.isArray(traceObject.edges))
    return null;
  const nodes: string[] = [];
  for (const node of traceObject.nodes) {
    const id = objectValue(node).nodeId;
    if (typeof id !== 'string') return null;
    nodes.push(id);
  }
  if (!nodes.includes('finish')) return null;
  const predecessors = new Map<string, string[]>();
  for (const item of traceObject.edges) {
    const edge = objectValue(item);
    if (typeof edge.fromNode !== 'string' || typeof edge.toNode !== 'string')
      return null;
    const parents = predecessors.get(edge.toNode);
    if (parents === undefined) predecessors.set(edge.toNode, [edge.fromNode]);
    else parents.push(edge.fromNode);
  }
  const terminalParents = predecessors.get('finish') ?? [];
  for (const id of delays.keys()) {
    if (!nodes.includes(id) || !terminalParents.includes(id)) return null;
  }
  const costs = new Map<string, number>();
  while (nodes.length > 0) {
    const index = nodes.findIndex((id) =>
      (predecessors.get(id) ?? []).every((parent) => costs.has(parent)),
    );
    if (index < 0) return null;
    const id = nodes.splice(index, 1)[0];
    if (id === undefined || costs.has(id)) return null;
    const parentCost = Math.max(
      0,
      ...(predecessors.get(id) ?? []).map((parent) => costs.get(parent) ?? 0),
    );
    costs.set(id, parentCost + (delays.get(id) ?? 0));
  }
  return costs.get('finish') ?? null;
}

async function executeOne(
  host: Flektor,
  registration: Awaited<ReturnType<Flektor['register']>>,
  httpIds: string[],
  decimalValues: Record<string, string>,
  inputSeed: number,
  scheduledAt: bigint,
): Promise<Sample> {
  try {
    const result = await host.run(registration, {
      score: inputSeed % 200,
      seed: inputSeed,
    });
    const postProcessingStart = process.hrtime.bigint();
    const endToEndNanos = Number(postProcessingStart - scheduledAt);
    const delays = delayValues(result.output, httpIds);
    const missingExternalDelays = delays.size !== httpIds.length;
    const missingTrace = result.trace === undefined || result.trace === null;
    const criticalExternalNanos = externalCriticalPath(result.trace, delays);
    const outputBody = objectValue(objectValue(result.output).body);
    const decimals = objectValue(outputBody.decimals);
    const validations = objectValue(outputBody.validations);
    const externalScores = objectValue(outputBody.externalScores);
    const decimalsValid =
      Object.keys(decimals).length === Object.keys(decimalValues).length &&
      Object.entries(decimalValues).every(
        ([id, expected]) => decimals[id] === expected,
      );
    const validationsValid =
      Object.keys(validations).length === nodeCounts(nodes - 1)[3] &&
      Object.values(validations).every((valid) => valid === true);
    const externalScoresValid =
      Object.keys(externalScores).length === httpIds.length &&
      httpIds.every((id) => {
        const score = externalScores[id];
        return (
          typeof score === 'number' &&
          Number.isInteger(score) &&
          score >= 0 &&
          score <= 199
        );
      });
    const outputValid =
      outputBody.score === inputSeed % 200 &&
      decimalsValid &&
      validationsValid &&
      externalScoresValid;
    const succeeded =
      result.status === 'succeeded' &&
      outputValid &&
      !missingExternalDelays &&
      criticalExternalNanos !== null;
    return {
      endToEndNanos,
      criticalExternalNanos: criticalExternalNanos ?? 0,
      succeeded,
      missingTrace,
      missingExternalDelays,
      incompleteCriticalPath: !missingTrace && criticalExternalNanos === null,
      postProcessingNanos: Number(
        process.hrtime.bigint() - postProcessingStart,
      ),
      ...(succeeded
        ? {}
        : { errorCode: result.error?.code ?? 'PERF10_RESULT_INCOMPLETE' }),
    };
  } catch (error) {
    return {
      endToEndNanos: Number(process.hrtime.bigint() - scheduledAt),
      criticalExternalNanos: 0,
      succeeded: false,
      errorCode: error instanceof Error ? error.name : 'UNKNOWN',
    };
  }
}

async function waitUntil(dueNanos: bigint): Promise<void> {
  while (true) {
    const remaining = dueNanos - process.hrtime.bigint();
    if (remaining <= 0n) return;
    await sleep(Math.max(0.5, Number(remaining) / 1_000_000));
  }
}

async function loadWindow(
  host: Flektor,
  registration: Awaited<ReturnType<Flektor['register']>>,
  httpIds: string[],
  decimalValues: Record<string, string>,
  durationSeconds: number,
): Promise<{
  samples: Sample[];
  offeredRequests: number;
  admittedRequests: number;
  rejectedRequests: number;
  admissionSeconds: number;
  wallSeconds: number;
}> {
  const started = process.hrtime.bigint();
  const deadline = started + BigInt(durationSeconds) * 1_000_000_000n;
  const intervalNanos = 1_000_000_000n / BigInt(rate);
  let nextRequest = 0;
  let offeredRequests = 0;
  let admittedRequests = 0;
  let rejectedRequests = 0;
  const samples: Sample[] = [];
  const active = new Set<Promise<void>>();
  while (true) {
    const requestNumber = nextRequest;
    const due = started + BigInt(requestNumber) * intervalNanos;
    if (due >= deadline) break;
    await waitUntil(due);
    if (process.hrtime.bigint() >= deadline) break;
    const scheduledAt = process.hrtime.bigint();
    offeredRequests += 1;
    if (active.size >= clients) {
      rejectedRequests += 1;
    } else {
      const inputSeed = seed + requestNumber;
      let task: Promise<void>;
      task = executeOne(
        host,
        registration,
        httpIds,
        decimalValues,
        inputSeed,
        scheduledAt,
      )
        .then((sample) => {
          samples.push(sample);
        })
        .finally(() => {
          active.delete(task);
        });
      active.add(task);
      admittedRequests += 1;
    }
    const elapsedNanos = process.hrtime.bigint() - started;
    nextRequest = Number(elapsedNanos / intervalNanos) + 1;
  }
  const admissionSeconds = Number(process.hrtime.bigint() - started) / 1e9;
  await Promise.all(active);
  const wallSeconds = Number(process.hrtime.bigint() - started) / 1e9;
  return {
    samples,
    offeredRequests,
    admittedRequests,
    rejectedRequests,
    admissionSeconds,
    wallSeconds,
  };
}

function percentile(values: number[], fraction: number): number | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((left, right) => left - right);
  return sorted[Math.ceil((sorted.length - 1) * fraction)] ?? 0;
}

function percentiles(values: number[]) {
  return {
    p50Nanos: percentile(values, 0.5),
    p95Nanos: percentile(values, 0.95),
    p99Nanos: percentile(values, 0.99),
  };
}

function sampleOverhead(sample: Sample): number {
  return Math.max(0, sample.endToEndNanos - sample.criticalExternalNanos);
}

export function successfulPercentiles(samples: Sample[]) {
  const successful = samples.filter((sample) => sample.succeeded);
  return {
    successfulEndToEnd: percentiles(
      successful.map((sample) => sample.endToEndNanos),
    ),
    successfulEngineOverhead: percentiles(successful.map(sampleOverhead)),
  };
}

async function run(): Promise<void> {
  if (![40, 50, 80, 120, 160].includes(nodes))
    throw new TypeError('FLEKTOR_BENCH_NODES is unsupported');
  if (
    ![10, 50, 100].includes(responseBytes / 1024) ||
    responseBytes % 1024 !== 0
  )
    throw new TypeError(
      'FLEKTOR_BENCH_RESPONSE_BYTES must be 10, 50 or 100 KiB',
    );
  if (![10, 25, 50, 100, 200].includes(rate))
    throw new TypeError('FLEKTOR_BENCH_RATE is unsupported');
  if (![1, 2, 4].includes(vcpus))
    throw new TypeError('FLEKTOR_BENCH_VCPUS is unsupported');
  if (clients < rate || clients > 512)
    throw new TypeError('FLEKTOR_BENCH_CLIENTS must be between rate and 512');
  if (isolation !== 'in_process' && isolation !== 'process')
    throw new TypeError(
      'FLEKTOR_BENCH_ISOLATION must be in_process or process',
    );
  if (
    nodes === 120 &&
    responseBytes === 50 * 1024 &&
    seed === 39 &&
    workloadDigest() !==
      'sha256:18f1022f3df0d15aa4cc45a3b6be9206022bb1f0aa291b4148d2fa2fe02662e9'
  )
    throw new Error(
      'TypeScript and Rust PERF-10 workload manifests do not match',
    );

  const fixture = startFaultServer();
  const { definition, httpIds, decimalValues } = makeDefinition(
    fixture.baseUrl,
  );
  const host = await Flektor.create({
    scope,
    bootstrap: { profile: 'service' },
    isolation,
    startupTimeoutMs: 60_000,
    worker: { concurrency: clients },
    // Keep queue capacity above worker concurrency times the transition fan-out limit.
    queue: { capacity: clients * 1_024 + 1 },
    hostOperators: hostOperators(fixture.baseUrl),
  });
  try {
    const registration = await host.register(
      Workflow.fromJSON(definition as never),
    );
    const warmup =
      warmupSeconds > 0
        ? await loadWindow(
            host,
            registration,
            httpIds,
            decimalValues,
            warmupSeconds,
          )
        : {
            samples: [],
            offeredRequests: 0,
            admittedRequests: 0,
            rejectedRequests: 0,
            admissionSeconds: 0,
            wallSeconds: 0,
          };
    const cgroupStart = readCgroupSnapshot();
    const cpuStart = process.cpuUsage();
    const measurementStartedAt = performance.now();
    const rssBytesStart = process.memoryUsage().rss;
    let peakRssBytes = rssBytesStart;
    const rssSamples = [{ elapsedSeconds: 0, rssBytes: rssBytesStart }];
    const cgroupMemorySamples: {
      elapsedSeconds: number;
      memoryCurrentBytes: number;
    }[] = [];
    if (cgroupStart.memoryCurrentBytes !== null)
      cgroupMemorySamples.push({
        elapsedSeconds: 0,
        memoryCurrentBytes: cgroupStart.memoryCurrentBytes,
      });
    let lastSampleElapsedSeconds = 0;
    let peakCgroupMemoryBytes = cgroupStart.memoryCurrentBytes;
    const rssTimer = setInterval(() => {
      const elapsedSeconds = (performance.now() - measurementStartedAt) / 1_000;
      const rssBytes = process.memoryUsage().rss;
      peakRssBytes = Math.max(peakRssBytes, rssBytes);
      const currentCgroupMemoryBytes = readCgroupMemoryCurrentBytes();
      if (currentCgroupMemoryBytes !== null)
        peakCgroupMemoryBytes = Math.max(
          peakCgroupMemoryBytes ?? 0,
          currentCgroupMemoryBytes,
        );
      if (elapsedSeconds - lastSampleElapsedSeconds >= 30) {
        rssSamples.push({ elapsedSeconds, rssBytes });
        if (currentCgroupMemoryBytes !== null)
          cgroupMemorySamples.push({
            elapsedSeconds,
            memoryCurrentBytes: currentCgroupMemoryBytes,
          });
        lastSampleElapsedSeconds = elapsedSeconds;
      }
    }, 100);
    const load = await loadWindow(
      host,
      registration,
      httpIds,
      decimalValues,
      steadyStateSeconds,
    );
    const cgroupStop = readCgroupSnapshot();
    if (cgroupStop.memoryCurrentBytes !== null)
      peakCgroupMemoryBytes = Math.max(
        peakCgroupMemoryBytes ?? 0,
        cgroupStop.memoryCurrentBytes,
      );
    const samples = load.samples;
    clearInterval(rssTimer);
    const rssBytesStop = process.memoryUsage().rss;
    peakRssBytes = Math.max(peakRssBytes, rssBytesStop);
    const measurementElapsedSeconds =
      (performance.now() - measurementStartedAt) / 1_000;
    rssSamples.push({
      elapsedSeconds: measurementElapsedSeconds,
      rssBytes: rssBytesStop,
    });
    if (cgroupStop.memoryCurrentBytes !== null)
      cgroupMemorySamples.push({
        elapsedSeconds: measurementElapsedSeconds,
        memoryCurrentBytes: cgroupStop.memoryCurrentBytes,
      });
    const cpuMicros = process.cpuUsage(cpuStart);
    const successes = samples.filter((sample) => sample.succeeded).length;
    const errorsByCode = new Map<string, number>();
    for (const sample of samples) {
      if (sample.errorCode !== undefined)
        errorsByCode.set(
          sample.errorCode,
          (errorsByCode.get(sample.errorCode) ?? 0) + 1,
        );
    }
    const offeredRate =
      load.admissionSeconds > 0
        ? load.offeredRequests / load.admissionSeconds
        : 0;
    const endToEnd = samples.map((sample) => sample.endToEndNanos);
    const overhead = samples.map(sampleOverhead);
    const gitStatus = commandOutput('git', ['status', '--porcelain']);
    const sourceCommit =
      commandOutput('git', ['rev-parse', 'HEAD']) ??
      process.env.FLEKTOR_BENCH_SOURCE_COMMIT ??
      null;
    const sourceDirty =
      gitStatus !== null
        ? gitStatus.length > 0
        : process.env.FLEKTOR_BENCH_SOURCE_DIRTY === 'true';
    const throttledPeriodsDelta = cgroupCounterDelta(
      cgroupStart,
      cgroupStop,
      'nr_throttled',
    );
    const throttledMicrosDelta = cgroupCounterDelta(
      cgroupStart,
      cgroupStop,
      'throttled_usec',
    );
    const cgroupCpuUsageMicrosDelta = cgroupCounterDelta(
      cgroupStart,
      cgroupStop,
      'usage_usec',
    );
    console.log(
      JSON.stringify(
        {
          schemaVersion: 3,
          benchmark: 'ts_decision_load',
          lane: 'B41',
          workloadRevision,
          workloadDigest: workloadDigest(),
          graphDigest: registration.digest,
          profile: 'bun',
          runtime: { bun: Bun.version, node: process.version },
          git: {
            commit: sourceCommit,
            dirty: sourceDirty,
          },
          platform: {
            os: platform(),
            release: release(),
            arch: process.arch,
            cpu: cpus()[0]?.model ?? null,
            logicalCores: cpus().length,
            totalMemoryBytes: totalmem(),
          },
          executionPath: {
            isolation,
            hostOperatorConcurrencyPerKind: 64,
            connectorPath:
              'TypeScript Host Operators over SDK PortBridge; Native Core uses service profile',
            adapterMapping: {
              http: 'APP.PERF10:HTTP with loopback fault fixture',
              decisionTable: 'APP.PERF10:DECISION_TABLE using 200 seeded rules',
              match: 'APP.PERF10:MATCH',
              decimal: 'APP.PERF10:DECIMAL using exact base-10 minor units',
              validation:
                'APP.PERF10:VALIDATE against the decision event score',
            },
          },
          container: {
            imageDigest:
              process.env.FLEKTOR_BENCH_CONTAINER_IMAGE_DIGEST ?? null,
            cgroup: {
              version:
                cgroupStart.version === 'v2' && cgroupStop.version === 'v2'
                  ? 'v2'
                  : null,
              start: cgroupStart,
              stop: cgroupStop,
              throttledPeriodsDelta,
              throttledNanosDelta:
                throttledMicrosDelta === null
                  ? null
                  : throttledMicrosDelta * 1_000,
              cpuUsageMicrosDelta: cgroupCpuUsageMicrosDelta,
              memoryCurrentPeakBytes: peakCgroupMemoryBytes,
              memoryCurrentSamples: cgroupMemorySamples,
            },
          },
          workload: {
            nodesRequested: nodes,
            responseBytes,
            rate,
            clients,
            warmupSeconds,
            steadyStateSeconds,
            vcpus,
          },
          measurements: [
            {
              lane: 'ts_decision_load',
              completedRequests: samples.length,
              offeredRequests: load.offeredRequests,
              admittedRequests: load.admittedRequests,
              rejectedRequests: load.rejectedRequests,
              targetRateCallsPerSecond: rate,
              offeredRateCallsPerSecond: offeredRate,
              generatorRateLimited: offeredRate < rate * 0.99,
              admissionWindowSeconds: load.admissionSeconds,
              measurementWallSeconds: load.wallSeconds,
              drainSeconds: Math.max(
                0,
                load.wallSeconds - load.admissionSeconds,
              ),
              successCount: successes,
              errorCount: samples.length - successes,
              errorsByCode: Object.fromEntries(errorsByCode),
              warmup: {
                offeredRequests: warmup.offeredRequests,
                admittedRequests: warmup.admittedRequests,
                rejectedRequests: warmup.rejectedRequests,
                successCount: warmup.samples.filter(
                  (sample) => sample.succeeded,
                ).length,
                errorCount:
                  warmup.samples.length -
                  warmup.samples.filter((sample) => sample.succeeded).length,
              },
              throughputCallsPerSecond:
                load.wallSeconds > 0 ? successes / load.wallSeconds : 0,
              endToEnd: {
                p50Nanos: percentile(endToEnd, 0.5),
                p95Nanos: percentile(endToEnd, 0.95),
                p99Nanos: percentile(endToEnd, 0.99),
              },
              engineOverhead: {
                p50Nanos: percentile(overhead, 0.5),
                p95Nanos: percentile(overhead, 0.95),
                p99Nanos: percentile(overhead, 0.99),
              },
              ...successfulPercentiles(samples),
              measurementGaps: {
                missingTrace: samples.filter((sample) => sample.missingTrace)
                  .length,
                missingExternalDelays: samples.filter(
                  (sample) => sample.missingExternalDelays,
                ).length,
                incompleteCriticalPath: samples.filter(
                  (sample) => sample.incompleteCriticalPath,
                ).length,
              },
              clientPostProcessing: percentiles(
                samples.flatMap((sample) =>
                  sample.postProcessingNanos === undefined
                    ? []
                    : [sample.postProcessingNanos],
                ),
              ),
              process: {
                cpuUserMicros: cpuMicros.user,
                cpuSystemMicros: cpuMicros.system,
                rssBytesStart,
                rssBytesPeak: peakRssBytes,
                rssBytesStop,
                rssSamples,
              },
              allocations:
                'separate Node/Bun heap profile required; not measured here',
            },
          ],
        },
        null,
        2,
      ),
    );
  } finally {
    await host.close();
    fixture.server.stop(true);
  }
}

if (import.meta.main) await run();
