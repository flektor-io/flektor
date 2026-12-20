import { expect, test } from 'bun:test';
import {
  delayValues,
  externalCriticalPath,
  nodeCounts,
  successfulPercentiles,
  workloadDigest,
} from './decision-load.ts';

test('external overhead rejects an unresolved predecessor', () => {
  const nodes = [{ nodeId: 'http-a' }, { nodeId: 'finish' }];
  const liveEdge = { fromNode: 'http-a', toNode: 'finish' };
  const delays = new Map([['http-a', 20]]);
  expect(externalCriticalPath({ nodes, edges: [liveEdge] }, delays)).toBe(20);
  expect(externalCriticalPath(undefined, delays)).toBeNull();
  expect(externalCriticalPath({
    nodes,
    edges: [liveEdge, { fromNode: 'missing', toNode: 'finish' }],
  }, delays)).toBeNull();
});

test('successful percentiles exclude failed samples', () => {
  const result = successfulPercentiles([
    { endToEndNanos: 1, criticalExternalNanos: 0, succeeded: false },
    { endToEndNanos: 20, criticalExternalNanos: 5, succeeded: true },
  ]);
  expect(result.successfulEndToEnd.p99Nanos).toBe(20);
  expect(result.successfulEngineOverhead.p99Nanos).toBe(15);
});

test('successful percentiles round up the same way as the Rust lane', () => {
  const result = successfulPercentiles([10, 20, 30, 40].map((duration) => ({
    endToEndNanos: duration,
    criticalExternalNanos: 0,
    succeeded: true,
  })));
  expect(result.successfulEndToEnd).toEqual({ p50Nanos: 30, p95Nanos: 40, p99Nanos: 40 });
});

test('external delay parsing distinguishes zero from missing or invalid values', () => {
  const output = { body: { externalDelays: { zero: ['0'], missing: null, invalid: '1.2' } } };
  expect([...delayValues(output, ['zero', 'missing', 'invalid', 'absent'])]).toEqual([['zero', 0]]);
});

test('fifty-node workload manifest matches the Rust lane', () => {
  expect(workloadDigest(50, 10 * 1024, 39)).toBe(
    'sha256:4dab8c043d546dfade7b16f25323d8e93234c882eddb54976cc62b5f31c2512f',
  );
  expect(workloadDigest(50, 10 * 1024, 39, true)).toBe(
    'sha256:d257f5f3d8a2b6d79f3262e6446df75f0e015f55015aa77015415adeb27b1b50',
  );
  expect(nodeCounts(49)).toEqual([7, 27, 5, 5, 3, 2]);
});

test('workload manifests retain the existing node-count digests', () => {
  const cases = [
    [40, 'sha256:2cb00ae7aa89e1992dbb9975dd2aab664646994ce60d68a1ca8fce966e91cd4f'],
    [80, 'sha256:1ee1234593bbe6a3dc1d3a416e800780486aa4ac66a46ebce6a3ff4d5c2d1ba7'],
    [120, 'sha256:18f1022f3df0d15aa4cc45a3b6be9206022bb1f0aa291b4148d2fa2fe02662e9'],
    [160, 'sha256:e68f5878353228d69cbeffeabbc7bdf3c28aa6d4c8822cc5f8d1e07be2ef37eb'],
  ] as const;
  for (const [nodes, digest] of cases)
    expect(workloadDigest(nodes, 50 * 1024, 39)).toBe(digest);
});
