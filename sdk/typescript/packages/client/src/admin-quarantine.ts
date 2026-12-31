import { create } from '@bufbuild/protobuf';
import type { Client } from '@connectrpc/connect';
import {
  type HostAdminService,
  ListQuarantinedRequestSchema,
  QuarantineState,
  type QuarantinedRecord as WireQuarantinedRecord,
} from '../.generated/proto/contracts/1.0.0/proto/flektor_admin_v1_pb.js';
import type {
  HostAdminQuarantinedRecord,
  HostAdminQuarantineListOptions,
  HostAdminQuarantinePage,
  HostAdminQuarantineState,
} from './admin-models.js';
import type { Call } from './admin-queries.js';
import { RpcClientError } from './transport.js';

export async function listQuarantined(
  client: Client<typeof HostAdminService>,
  headers: Headers,
  call: Call,
  options: HostAdminQuarantineListOptions,
): Promise<HostAdminQuarantinePage> {
  if (options.scope.selector.case !== 'tenant') {
    throw new RpcClientError(
      'INVALID_INPUT',
      'quarantine listing requires a tenant scope',
    );
  }
  const limit = options.limit ?? 100;
  if (!Number.isInteger(limit) || limit < 1 || limit > 100) {
    throw new RpcClientError(
      'INVALID_INPUT',
      'quarantine list limit is invalid',
    );
  }
  const request = create(ListQuarantinedRequestSchema, {
    scope: options.scope,
    state: quarantineStateToProto(options.state),
    pageSize: limit,
    pageToken: options.pageToken ?? '',
  });
  const response = await call(request, () =>
    client.listQuarantined(request, { headers }),
  );
  return {
    items: response.items.map(quarantinedFromProto),
    ...(response.nextPageToken
      ? { nextPageToken: response.nextPageToken }
      : {}),
  };
}

export function quarantineStateToProto(
  state: 'quarantined' | 'failed' | undefined,
): QuarantineState {
  switch (state) {
    case 'quarantined':
      return QuarantineState.QUARANTINED;
    case 'failed':
      return QuarantineState.FAILED;
    default:
      return QuarantineState.UNSPECIFIED;
  }
}

function quarantinedFromProto(
  value: WireQuarantinedRecord,
): HostAdminQuarantinedRecord {
  const { failureCode, quarantinedAtUnixMs, state, $typeName, ...record } =
    value;
  return {
    ...record,
    state: quarantineStateFromProto(state),
    ...(failureCode === undefined ? {} : { failureCode }),
    quarantinedAt: new Date(Number(quarantinedAtUnixMs)).toISOString(),
  };
}

function quarantineStateFromProto(value: string): HostAdminQuarantineState {
  switch (value) {
    case 'quarantined':
    case 'processing':
    case 'reprocessed':
    case 'failed':
      return value;
    default:
      throw new RpcClientError(
        'INVALID_INPUT',
        'quarantine record has an unknown state',
      );
  }
}
