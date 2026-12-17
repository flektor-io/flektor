import { randomUUID } from 'node:crypto';
import { mkdir, readFile, rename, writeFile } from 'node:fs/promises';
import { dirname } from 'node:path';
import type {
  Job,
  JobConsumer,
  JobDelivery,
  JobQueue,
  PortCallContext,
} from '@flektor-io/contracts';

export type LocalQueueOptions = { readonly path: string };
type QueueFile = {
  jobs: Array<{ job: Job; attempts: number; deliveryId?: string }>;
};

/** Volatile queue used when no persistence adapter is configured. */
export class InMemoryJobQueue implements JobQueue, JobConsumer {
  private readonly jobs = new Map<
    string,
    { job: Job; attempts: number; deliveryId?: string }
  >();

  async enqueue(_context: PortCallContext, job: Job): Promise<void> {
    if (!this.jobs.has(job.id))
      this.jobs.set(job.id, { job: clone(job), attempts: 0 });
  }

  async enqueueAfter(
    context: PortCallContext,
    job: Job,
    delayMs: number,
  ): Promise<void> {
    await this.enqueue(context, {
      ...job,
      scheduledAt: Date.now() + Math.max(0, delayMs),
    });
  }

  async receiveBatch(
    context: PortCallContext,
    limit: number,
  ): Promise<readonly JobDelivery[]> {
    if (context.signal.aborted || limit <= 0) return [];
    const now = Date.now();
    const selected = [...this.jobs.values()]
      .filter(
        (item) =>
          item.deliveryId === undefined && (item.job.scheduledAt ?? 0) <= now,
      )
      .slice(0, limit);
    const deliveries = selected.map((item) => {
      const deliveryId = `${item.job.id}:${item.attempts + 1}:${randomUUID()}`;
      item.deliveryId = deliveryId;
      item.attempts += 1;
      return {
        deliveryId,
        job: clone(item.job),
        control: {
          ack: async () => {
            if (this.jobs.get(item.job.id)?.deliveryId === deliveryId)
              this.jobs.delete(item.job.id);
          },
          retry: async (
            _ctx: PortCallContext,
            _error: Error,
            delayMs: number,
          ) => {
            const current = this.jobs.get(item.job.id);
            if (current?.deliveryId !== deliveryId) return;
            delete current.deliveryId;
            current.job = {
              ...current.job,
              scheduledAt: Date.now() + Math.max(0, delayMs),
            };
          },
        },
      } satisfies JobDelivery;
    });
    return context.signal.aborted ? [] : deliveries;
  }
}

export class FileJobQueue implements JobQueue, JobConsumer {
  private readonly path: string;
  private readonly ready: Promise<void>;
  private writeTail: Promise<void> = Promise.resolve();
  private data: QueueFile = { jobs: [] };

  constructor(options: LocalQueueOptions) {
    this.path = options.path;
    this.ready = this.loadFile();
  }

  async enqueue(_context: PortCallContext, job: Job): Promise<void> {
    await this.ready;
    this.data.jobs.push({ job: clone(job), attempts: 0 });
    await this.flush();
  }

  async enqueueAfter(
    context: PortCallContext,
    job: Job,
    delayMs: number,
  ): Promise<void> {
    await this.enqueue(context, { ...job, scheduledAt: Date.now() + delayMs });
  }

  async receiveBatch(
    context: PortCallContext,
    limit: number,
  ): Promise<readonly JobDelivery[]> {
    await this.ready;
    const now = Date.now();
    const selected = this.data.jobs
      .filter(
        (item) =>
          item.deliveryId === undefined && (item.job.scheduledAt ?? 0) <= now,
      )
      .slice(0, limit);
    const deliveries = selected.map((item) => {
      const deliveryId = `${item.job.id}:${item.attempts + 1}`;
      item.deliveryId = deliveryId;
      item.attempts += 1;
      return {
        deliveryId,
        job: clone(item.job),
        control: {
          ack: async () => this.ack(deliveryId),
          retry: async (
            _ctx: PortCallContext,
            _error: Error,
            delayMs: number,
          ) => this.retry(deliveryId, delayMs),
        },
      } satisfies JobDelivery;
    });
    await this.flush();
    return context.signal.aborted ? [] : deliveries;
  }

  private async ack(deliveryId: string): Promise<void> {
    await this.ready;
    this.data.jobs = this.data.jobs.filter(
      (item) => item.deliveryId !== deliveryId,
    );
    await this.flush();
  }

  private async retry(deliveryId: string, delayMs: number): Promise<void> {
    await this.ready;
    const item = this.data.jobs.find(
      (candidate) => candidate.deliveryId === deliveryId,
    );
    if (!item) return;
    delete item.deliveryId;
    item.job = { ...item.job, scheduledAt: Date.now() + Math.max(0, delayMs) };
    await this.flush();
  }

  private async loadFile(): Promise<void> {
    try {
      this.data = JSON.parse(await readFile(this.path, 'utf8')) as QueueFile;
      this.data.jobs ??= [];
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
      await this.flush();
    }
  }

  private async flush(): Promise<void> {
    const write = this.writeTail.then(() =>
      atomicWrite(this.path, JSON.stringify(this.data)),
    );
    this.writeTail = write.catch(() => undefined);
    await write;
  }
}

function clone<T>(value: T): T {
  return structuredClone(value);
}

async function atomicWrite(path: string, content: string): Promise<void> {
  await mkdir(dirname(path), { recursive: true });
  const temporary = `${path}.${randomUUID()}.tmp`;
  await writeFile(temporary, content, 'utf8');
  await rename(temporary, path);
}
