import { randomUUID } from 'node:crypto';
import { mkdir, readFile, rename, writeFile } from 'node:fs/promises';
import { dirname } from 'node:path';
import type {
  HydratedState,
  JsonValue,
  PortCallContext,
  StateCommit,
  StateDiff,
  StateHydration,
  StateKey,
  StateKeyPage,
  StateLookup,
  StateMutation,
  StateScope,
  StateStorePort,
} from '@flektor-io/contracts';

export type FileStateStoreOptions = { readonly path: string };

type StoredValue = { readonly value: JsonValue; readonly revision: number };
type StateFile = { scopes: Record<string, Record<string, StoredValue>> };

export class FileStateStore implements StateStorePort {
  private readonly path: string;
  private readonly ready: Promise<void>;
  private writeTail: Promise<void> = Promise.resolve();
  private data: StateFile = { scopes: {} };

  constructor(options: FileStateStoreOptions) {
    this.path = options.path;
    this.ready = this.loadFile();
  }

  async loadState(
    _context: PortCallContext,
    scope: StateScope,
    _hydration: StateHydration,
  ): Promise<HydratedState> {
    await this.ready;
    const values = this.scope(scope);
    const entries = Object.entries(values).map(([key, item]) => ({
      key,
      ...clone(item),
    }));
    return {
      scope,
      entries,
      revision: entries.reduce((max, item) => Math.max(max, item.revision), 0),
    };
  }

  async fetch(
    context: PortCallContext,
    scope: StateScope,
    key: StateKey,
    _revision: number,
  ): Promise<StateLookup> {
    return this.get(context, scope, key);
  }

  async get(
    _context: PortCallContext,
    scope: StateScope,
    key: StateKey,
  ): Promise<StateLookup> {
    await this.ready;
    const item = this.scope(scope)[key];
    return item ? { key, ...clone(item) } : undefined;
  }

  async diff(
    context: PortCallContext,
    scope: StateScope,
    key: StateKey,
    candidate: JsonValue,
  ): Promise<StateDiff> {
    const current = await this.get(context, scope, key);
    return {
      changed: JSON.stringify(current?.value) !== JSON.stringify(candidate),
      ...(current?.value === undefined ? {} : { previous: current.value }),
      revision: current?.revision ?? 0,
    };
  }

  async getMany(
    context: PortCallContext,
    scope: StateScope,
    keys: readonly StateKey[],
  ) {
    return (
      await Promise.all(keys.map((key) => this.get(context, scope, key)))
    ).filter((value) => value !== undefined);
  }

  async listKeys(
    _context: PortCallContext,
    scope: StateScope,
    after: StateKey | undefined,
    limit: number,
  ): Promise<StateKeyPage> {
    await this.ready;
    const keys = Object.keys(this.scope(scope))
      .filter((key) => !after || key > after)
      .slice(0, limit);
    const lastKey = keys.at(-1);
    return {
      keys,
      ...(keys.length === limit && lastKey !== undefined
        ? { nextKey: lastKey }
        : {}),
    };
  }

  async apply(
    _context: PortCallContext,
    mutation: StateMutation,
  ): Promise<StateCommit> {
    await this.ready;
    const values = this.scope(mutation.scope);
    for (const operation of mutation.operations) {
      if (operation.kind === 'delete') delete values[operation.key];
      else
        values[operation.key] = {
          value: clone(operation.value ?? null),
          revision: (values[operation.key]?.revision ?? 0) + 1,
        };
    }
    await this.flush();
    return {
      revision: Math.max(
        0,
        ...Object.values(values).map((item) => item.revision),
      ),
      duplicate: false,
    };
  }

  private scope(scope: StateScope): Record<string, StoredValue> {
    const key = `${scope.kind}:${scope.id}`;
    const existing = this.data.scopes[key];
    if (existing) return existing;
    const created: Record<string, StoredValue> = {};
    this.data.scopes[key] = created;
    return created;
  }

  private async loadFile(): Promise<void> {
    try {
      this.data = JSON.parse(await readFile(this.path, 'utf8')) as StateFile;
      this.data.scopes ??= {};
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
