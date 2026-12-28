import { WorkerFrameQueue } from '../packages/client/src/worker-frame-queue.js';

type Queue<T> = {
  push(value: T): boolean;
  close(): void;
  next(): Promise<IteratorResult<T>>;
  return(): Promise<IteratorResult<T>>;
};

type Frame = { id: number; createdAt: number; bytes: Uint8Array };
type Sample = {
  elapsedMs: number;
  p99DelayMs: number;
  heapAfterDrainBytes: number;
};

class CursorQueue<T> implements Queue<T> {
  private values: T[] = [];
  private valueHead = 0;
  private waiters: Array<((result: IteratorResult<T>) => void) | undefined> =
    [];
  private waiterHead = 0;
  private closed = false;

  push(value: T): boolean {
    if (this.closed) return false;
    const resolve = this.shiftWaiter();
    if (resolve) resolve({ done: false, value });
    else this.values.push(value);
    return true;
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    for (let index = this.waiterHead; index < this.waiters.length; index += 1) {
      this.waiters[index]?.({ done: true, value: undefined });
    }
    this.waiters = [];
    this.waiterHead = 0;
  }

  next(): Promise<IteratorResult<T>> {
    const value = this.shiftValue();
    if (value !== undefined) return Promise.resolve({ done: false, value });
    if (this.closed) return Promise.resolve({ done: true, value: undefined });
    return new Promise((resolve) => this.waiters.push(resolve));
  }

  return(): Promise<IteratorResult<T>> {
    this.close();
    return Promise.resolve({ done: true, value: undefined });
  }

  private shiftValue(): T | undefined {
    if (this.valueHead >= this.values.length) return undefined;
    const value = this.values[this.valueHead];
    delete this.values[this.valueHead];
    this.valueHead += 1;
    if (this.valueHead === this.values.length) {
      this.values = [];
      this.valueHead = 0;
    } else if (
      this.valueHead >= 64 &&
      this.valueHead * 2 >= this.values.length
    ) {
      this.values = this.values.slice(this.valueHead);
      this.valueHead = 0;
    }
    return value;
  }

  private shiftWaiter(): ((result: IteratorResult<T>) => void) | undefined {
    if (this.waiterHead >= this.waiters.length) return undefined;
    const resolve = this.waiters[this.waiterHead];
    delete this.waiters[this.waiterHead];
    this.waiterHead += 1;
    if (this.waiterHead === this.waiters.length) {
      this.waiters = [];
      this.waiterHead = 0;
    } else if (
      this.waiterHead >= 64 &&
      this.waiterHead * 2 >= this.waiters.length
    ) {
      this.waiters = this.waiters.slice(this.waiterHead);
      this.waiterHead = 0;
    }
    return resolve;
  }
}

function percentile(values: number[], fraction: number): number {
  const ordered = [...values].sort((left, right) => left - right);
  return (
    ordered[
      Math.min(ordered.length - 1, Math.ceil(ordered.length * fraction) - 1)
    ] ?? 0
  );
}

async function contractTrace(makeQueue: <T>() => Queue<T>): Promise<string[]> {
  const observations: string[] = [];
  let queue = makeQueue<number | undefined>();
  const readers = [queue.next(), queue.next()];
  observations.push(String(queue.push(1)), String(queue.push(2)));
  observations.push(
    (await Promise.all(readers))
      .map((result) => String(result.value))
      .join(','),
  );

  const delayedReader = queue.next();
  const delayedPush = Promise.resolve().then(() => queue.push(4));
  observations.push(String(queue.push(3)), String(await delayedPush));
  observations.push(String((await delayedReader).value));

  queue = makeQueue<number | undefined>();
  observations.push(String(queue.push(undefined)), String(queue.push(7)));
  const undefinedRead = queue.next();
  observations.push(String(queue.push(8)), String((await undefinedRead).value));
  observations.push(String((await queue.next()).value));

  queue = makeQueue<number>();
  observations.push(String(queue.push(9)), String(queue.push(10)));
  queue.close();
  queue.close();
  observations.push(String(queue.push(11)));
  observations.push(
    String((await queue.next()).value),
    String((await queue.next()).value),
  );
  observations.push(String((await queue.next()).done));

  queue = makeQueue<number>();
  const cancelledRead = queue.next();
  observations.push(
    String((await queue.return()).done),
    String((await cancelledRead).done),
  );
  observations.push(String(queue.push(12)));
  return observations;
}

async function verifyContracts(): Promise<void> {
  const baseline = await contractTrace(<T>() => new WorkerFrameQueue<T>());
  const candidate = await contractTrace(<T>() => new CursorQueue<T>());
  if (JSON.stringify(baseline) !== JSON.stringify(candidate))
    throw new Error('array-shift and cursor queue traces differ');
}

function heapUsed(): number {
  return process.memoryUsage().heapUsed;
}

function collectGarbage(): boolean {
  const runtime = globalThis as typeof globalThis & { gc?: () => void };
  if (!runtime.gc) return false;
  runtime.gc();
  return true;
}

async function bufferedRun(
  queue: Queue<Frame>,
  width: number,
): Promise<Sample> {
  const frames = Array.from({ length: width }, (_, id) => ({
    id,
    createdAt: performance.now(),
    bytes: new Uint8Array(1_024),
  }));
  for (const frame of frames) queue.push(frame);
  queue.close();
  const latencies: number[] = [];
  const startedAt = performance.now();
  for (let id = 0; id < width; id += 1) {
    const result = await queue.next();
    if (result.done || result.value.id !== id)
      throw new Error('buffered frame order changed');
    latencies.push(performance.now() - result.value.createdAt);
  }
  if (!(await queue.next()).done)
    throw new Error('closed queue yielded an extra frame');
  return {
    elapsedMs: performance.now() - startedAt,
    p99DelayMs: percentile(latencies, 0.99),
    heapAfterDrainBytes: 0,
  };
}

async function waitingRun(queue: Queue<Frame>, width: number): Promise<Sample> {
  const readers = Array.from({ length: width }, () => queue.next());
  const latencies: number[] = [];
  const startedAt = performance.now();
  for (let id = 0; id < width; id += 1) {
    const frame = {
      id,
      createdAt: performance.now(),
      bytes: new Uint8Array(1_024),
    };
    queue.push(frame);
  }
  queue.close();
  const results = await Promise.all(readers);
  for (let id = 0; id < width; id += 1) {
    const result = results[id];
    if (!result || result.done || result.value.id !== id)
      throw new Error('pending reader order changed');
    latencies.push(performance.now() - result.value.createdAt);
  }
  return {
    elapsedMs: performance.now() - startedAt,
    p99DelayMs: percentile(latencies, 0.99),
    heapAfterDrainBytes: 0,
  };
}

async function measurePair(
  width: number,
  workload: 'buffered' | 'waiting',
): Promise<Array<Record<string, number | string>>> {
  const run = workload === 'buffered' ? bufferedRun : waitingRun;
  const implementations = [
    { label: 'array-shift', makeQueue: <T>() => new WorkerFrameQueue<T>() },
    { label: 'cursor-prototype', makeQueue: <T>() => new CursorQueue<T>() },
  ];
  const samples = new Map(
    implementations.map(({ label }) => [label, [] as Sample[]]),
  );
  for (let index = 0; index < 8; index += 1) {
    const order =
      index % 2 === 0 ? implementations : [...implementations].reverse();
    for (const implementation of order)
      await run(implementation.makeQueue<Frame>(), width);
  }
  let gcAvailable = false;
  for (let index = 0; index < 51; index += 1) {
    const order =
      index % 2 === 0 ? implementations : [...implementations].reverse();
    for (const implementation of order) {
      const sample = await run(implementation.makeQueue<Frame>(), width);
      gcAvailable = collectGarbage() || gcAvailable;
      sample.heapAfterDrainBytes = heapUsed();
      samples.get(implementation.label)?.push(sample);
    }
  }
  return implementations.map(({ label }) => {
    const measurements = samples.get(label) ?? [];
    return {
      implementation: label,
      workload,
      width,
      elapsedMedianMs: percentile(
        measurements.map((sample) => sample.elapsedMs),
        0.5,
      ),
      elapsedP99Ms: percentile(
        measurements.map((sample) => sample.elapsedMs),
        0.99,
      ),
      frameDelayP99Ms: percentile(
        measurements.map((sample) => sample.p99DelayMs),
        0.99,
      ),
      heapAfterDrainMedianBytes: percentile(
        measurements.map((sample) => sample.heapAfterDrainBytes),
        0.5,
      ),
      gcAvailable: Number(gcAvailable),
    };
  });
}

async function main(): Promise<void> {
  await verifyContracts();
  const rows: Array<Record<string, number | string>> = [];
  for (const width of [1, 16, 256, 4_096]) {
    for (const workload of ['buffered', 'waiting'] as const)
      rows.push(...(await measurePair(width, workload)));
  }
  process.stdout.write(
    `${JSON.stringify({ runtime: process.versions, syntheticPeakDepth: [1, 16, 256, 4_096], rows }, null, 2)}\n`,
  );
}

await main();
