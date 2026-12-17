import { create } from '@bufbuild/protobuf';
import type { RuntimeConfigSnapshot } from '@flektor-io/contracts';
import type { Client } from '@connectrpc/connect';
import type { JsonObject } from '@flektor-io/types';
import {
  ApplyConfigRequestSchema,
  type HostAdminService,
  RollbackConfigRequestSchema,
  RuntimeConfigSnapshotSchema,
  type AdminCommandMetadata,
  type AdminReceipt,
} from '../.generated/proto/contracts/1.0.0/proto/flektor_admin_v1_pb.js';
import type { HostAdminCommand } from './admin.js';
import { hostAdminScope } from './admin.js';
import { RpcClientError } from './transport.js';

type CommandMetadataFactory = (
  command: HostAdminCommand,
) => AdminCommandMetadata;
type RequestExecutor = <T>(
  request: unknown,
  operation: () => Promise<T>,
) => Promise<T>;

export class RuntimeConfigAdmin {
  constructor(
    private readonly client: Client<typeof HostAdminService>,
    private readonly headers: Headers,
    private readonly commandMetadata: CommandMetadataFactory,
    private readonly execute: RequestExecutor,
  ) {}

  async applyConfig(
    command: HostAdminCommand,
    snapshot: RuntimeConfigSnapshot,
  ): Promise<AdminReceipt> {
    this.requireCommand(command);
    let encodedBytes: number;
    try {
      encodedBytes = new TextEncoder().encode(
        JSON.stringify(snapshot),
      ).byteLength;
    } catch {
      throw this.invalidSnapshot();
    }
    if (
      snapshot.schemaVersion !== 1 ||
      !snapshot.revision.trim() ||
      !RuntimeConfigAdmin.isJsonObject(snapshot.values) ||
      encodedBytes > 48 * 1024
    )
      throw this.invalidSnapshot();

    const request = create(ApplyConfigRequestSchema, {
      scope: hostAdminScope(),
      command: this.commandMetadata(command),
      snapshot: create(RuntimeConfigSnapshotSchema, {
        schemaVersion: snapshot.schemaVersion,
        revision: snapshot.revision,
        values: snapshot.values as JsonObject,
        fingerprint: snapshot.fingerprint ?? '',
        loadedAt: snapshot.loadedAt ?? '',
      }),
    });
    return this.execute(request, () =>
      this.client.applyConfig(request, { headers: this.headers }),
    );
  }

  async rollbackConfig(
    command: HostAdminCommand,
    revision: string,
  ): Promise<AdminReceipt> {
    this.requireCommand(command);
    if (!revision.trim() || revision.length > 128)
      throw new RpcClientError(
        'INVALID_INPUT',
        'runtime config revision is invalid',
      );
    const request = create(RollbackConfigRequestSchema, {
      scope: hostAdminScope(),
      command: this.commandMetadata(command),
      revision,
    });
    return this.execute(request, () =>
      this.client.rollbackConfig(request, { headers: this.headers }),
    );
  }

  private requireCommand(command: HostAdminCommand): void {
    if (command.expectedRevision === undefined || !command.reason.trim())
      throw new RpcClientError(
        'INVALID_INPUT',
        'config mutation requires revision and reason',
      );
  }

  private invalidSnapshot(): RpcClientError {
    return new RpcClientError(
      'INVALID_INPUT',
      'runtime config snapshot is invalid',
    );
  }

  private static isJsonObject(value: unknown): value is JsonObject {
    return value !== null && typeof value === 'object' && !Array.isArray(value);
  }
}
