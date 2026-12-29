import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  encodeEnvelope,
  MAX_ENVELOPE_BYTES,
} from '../packages/wasm/src/envelope.ts';

const envelopeOverheadBytes = 13;
const requestedPayloadSizes = [64 * 1024, 512 * 1024, 2 * 1024 * 1024];
const oversizedPayloadBytes = 16 * 1024 * 1024;
const warmupIterations = positiveInteger('FLEKTOR_BENCH_WARMUP', 3);
const measuredIterations = positiveInteger('FLEKTOR_BENCH_ITERATIONS', 5);
const workloadRevision = 'sdk-envelope-perf00-v1';
const workload = {
  requestedPayloadSizes,
  oversizedPayloadBytes,
  envelopeOverheadBytes,
  maxEnvelopeBytes: MAX_ENVELOPE_BYTES,
  maxEncodedBytes: requestedPayloadSizes.map((size) =>
    Math.max(MAX_ENVELOPE_BYTES, size + envelopeOverheadBytes),
  ),
  warmupIterations,
  measuredIterations,
};
const digest = `sha256:${createHash('sha256').update(JSON.stringify(workload)).digest('hex')}`;

function positiveInteger(name: string, fallback: number): number {
  const value = Number.parseInt(process.env[name] ?? '', 10);
  return Number.isSafeInteger(value) && value > 0 ? value : fallback;
}

function commandOutput(program: string, args: string[]): string | null {
  try {
    return execFileSync(program, args, { encoding: 'utf8' }).trim() || null;
  } catch {
    return null;
  }
}

function percentile(samples: number[], percentileValue: number): number {
  const sorted = [...samples].sort((left, right) => left - right);
  return sorted[Math.ceil(((sorted.length - 1) * percentileValue) / 100)] ?? 0;
}

function measurePayload(
  requestedPayloadBytes: number,
): Record<string, unknown> {
  const payloadBytes = requestedPayloadBytes;
  const maxEncodedBytes = Math.max(
    MAX_ENVELOPE_BYTES,
    payloadBytes + envelopeOverheadBytes,
  );
  const payload = new Uint8Array(payloadBytes);
  payload.fill(0x5a);
  const samples: number[] = [];
  let peakHeapUsedBytes = process.memoryUsage().heapUsed;
  let peakHeapDeltaBytes = 0;
  let outputBytes = 0;
  let checksum = 0;
  const expectedEnvelopeBytes = payloadBytes + envelopeOverheadBytes;
  const initial = encodeEnvelope(
    1,
    [{ tag: 1, kind: 'bytes', value: payload }],
    maxEncodedBytes,
  );
  if (initial.byteLength !== expectedEnvelopeBytes)
    throw new Error('envelope codec returned an unexpected size before warmup');

  for (
    let index = 0;
    index < warmupIterations + measuredIterations;
    index += 1
  ) {
    const heapBefore = process.memoryUsage().heapUsed;
    const started = performance.now();
    const encoded = encodeEnvelope(
      1,
      [{ tag: 1, kind: 'bytes', value: payload }],
      maxEncodedBytes,
    );
    const elapsedNanos = (performance.now() - started) * 1_000_000;
    if (encoded.byteLength !== expectedEnvelopeBytes)
      throw new Error('envelope codec returned an unexpected encoded size');
    const heapAfter = process.memoryUsage().heapUsed;
    outputBytes = encoded.byteLength;
    checksum = encoded[encoded.length - 1] ?? 0;
    if (checksum !== 0x5a) throw new Error('envelope payload bytes changed');
    peakHeapUsedBytes = Math.max(peakHeapUsedBytes, heapAfter);
    peakHeapDeltaBytes = Math.max(peakHeapDeltaBytes, heapAfter - heapBefore);
    if (index >= warmupIterations) samples.push(elapsedNanos);
  }

  const elapsedNanos = samples.reduce((sum, sample) => sum + sample, 0);
  return {
    lane: 'encode_envelope',
    requestedPayloadBytes,
    payloadBytes,
    outputBytes,
    encodedEnvelopeBytes: outputBytes,
    maxEncodedBytes,
    expected: {
      accepted: true,
      encodedEnvelopeBytes: expectedEnvelopeBytes,
      lastPayloadByte: 0x5a,
    },
    warmupIterations,
    measuredIterations,
    p50Nanos: percentile(samples, 50),
    p95Nanos: percentile(samples, 95),
    p99Nanos: percentile(samples, 99),
    throughputCallsPerSecond:
      elapsedNanos === 0
        ? null
        : measuredIterations / (elapsedNanos / 1_000_000_000),
    heapUsedDeltaBytes: peakHeapDeltaBytes,
    peakHeapUsedBytes,
    providerIncluded: false,
    startupIncluded: false,
    boundary: 'in-process TypeScript envelope codec; input allocation excluded',
    cacheState: 'fresh input payload; stateless encoding',
    counters: { outputBytes, checksum },
  };
}

function measureOversizedPayload(): Record<string, unknown> {
  const payload = new Uint8Array(oversizedPayloadBytes);
  const started = performance.now();
  let rejected = false;
  try {
    encodeEnvelope(1, [{ tag: 1, kind: 'bytes', value: payload }]);
  } catch (error) {
    rejected = error instanceof RangeError;
  }
  const elapsedNanos = (performance.now() - started) * 1_000_000;
  if (!rejected) throw new Error('oversized envelope payload was not rejected');
  return {
    lane: 'encode_envelope_oversized',
    requestedPayloadBytes: oversizedPayloadBytes,
    payloadBytes: oversizedPayloadBytes,
    outputBytes: 0,
    expected: { accepted: false, error: 'RangeError' },
    warmupIterations: 0,
    measuredIterations: 1,
    p50Nanos: elapsedNanos,
    p95Nanos: elapsedNanos,
    p99Nanos: elapsedNanos,
    throughputCallsPerSecond: null,
    heapUsedDeltaBytes: 0,
    peakHeapUsedBytes: process.memoryUsage().heapUsed,
    providerIncluded: false,
    startupIncluded: false,
    boundary: 'in-process TypeScript envelope codec; input allocation excluded',
    cacheState: 'fresh input payload; rejection before encoding',
    counters: { rejected },
  };
}

const gitCommit = commandOutput('git', ['rev-parse', 'HEAD']);
const gitStatus = commandOutput('git', ['status', '--porcelain']);
const output = {
  schemaVersion: 3,
  benchmark: 'typescript-envelope',
  workloadRevision,
  profile: typeof Bun === 'undefined' ? 'node-validation' : 'bun',
  featureSet: '@flektor-io/wasm::encodeEnvelope',
  runtime: {
    bun: typeof Bun === 'undefined' ? null : Bun.version,
    node: process.version,
  },
  git: { commit: gitCommit, dirty: gitStatus !== null && gitStatus.length > 0 },
  platform: { os: process.platform, arch: process.arch },
  digest,
  measurements: [
    ...requestedPayloadSizes.map(measurePayload),
    measureOversizedPayload(),
  ],
};

console.log(JSON.stringify(output, null, 2));
