import { create } from '@bufbuild/protobuf';
import type { Client } from '@connectrpc/connect';
import {
  AdminCommandMetadataSchema,
  ApplyEgressPolicyRequestSchema,
  type HostAdminService,
  RevokeSessionRequestSchema,
  SetAcceptedTokensRequestSchema,
  type AdminReceipt,
  type CredentialTokenScope,
  type HostAdminScope,
} from '../.generated/proto/contracts/1.0.0/proto/flektor_admin_v1_pb.js';
import type { HostAdminCommand } from './admin-models.js';
import { RpcClientError } from './transport.js';

export type HostAdminAcceptedTokenWindow = {
  readonly credentialScope: CredentialTokenScope;
  readonly currentToken: string;
  readonly nextToken?: string;
  readonly nextTokenNotAfterUnixMs?: bigint;
};

export type HostAdminSessionRevocation = {
  readonly workerId: string;
  readonly sessionId: string;
};

export type HostAdminEgressOriginRule = {
  readonly scheme: string;
  readonly host: string;
  readonly port?: number;
};

export type HostAdminEgressPolicy = {
  readonly allowedOrigins: readonly HostAdminEgressOriginRule[];
  readonly denyByDefault?: boolean;
  readonly allowPrivateNetworks: boolean;
  readonly maxRedirects: number;
  readonly maxResponseBytes: bigint;
  readonly requestTimeoutMs: bigint;
};

export type HostAdminEgressPolicyOptions = {
  readonly scope?: HostAdminScope;
};

type AdminCall = <T>(
  request: unknown,
  operation: () => Promise<T>,
) => Promise<T>;

export class HostCredentialAdmin {
  constructor(
    private readonly client: Client<typeof HostAdminService>,
    private readonly headers: Headers,
    private readonly scope: () => HostAdminScope,
    private readonly call: AdminCall,
  ) {}

  async setAcceptedTokens(
    command: HostAdminCommand,
    window: HostAdminAcceptedTokenWindow,
  ): Promise<AdminReceipt> {
    if (!window.currentToken.trim())
      throw new RpcClientError('INVALID_INPUT', 'current token is required');
    if (
      (window.nextToken === undefined) !==
        (window.nextTokenNotAfterUnixMs === undefined) ||
      window.nextToken?.trim() === ''
    )
      throw new RpcClientError(
        'INVALID_INPUT',
        'accepted token window is invalid',
      );
    const request = create(SetAcceptedTokensRequestSchema, {
      scope: this.scope(),
      command: this.commandMetadata(command),
      credentialScope: window.credentialScope,
      currentToken: window.currentToken,
      ...(window.nextToken === undefined
        ? {}
        : { nextToken: window.nextToken }),
      ...(window.nextTokenNotAfterUnixMs === undefined
        ? {}
        : { nextTokenNotAfterUnixMs: window.nextTokenNotAfterUnixMs }),
    });
    return this.call(request, () =>
      this.client.setAcceptedTokens(request, { headers: this.headers }),
    );
  }

  async revokeSession(
    command: HostAdminCommand,
    session: HostAdminSessionRevocation,
  ): Promise<AdminReceipt> {
    if (!session.workerId.trim() || !session.sessionId.trim())
      throw new RpcClientError('INVALID_INPUT', 'worker session is invalid');
    const request = create(RevokeSessionRequestSchema, {
      scope: this.scope(),
      command: this.commandMetadata(command),
      workerId: session.workerId,
      sessionId: session.sessionId,
    });
    return this.call(request, () =>
      this.client.revokeSession(request, { headers: this.headers }),
    );
  }

  async applyEgressPolicy(
    command: HostAdminCommand,
    policy: HostAdminEgressPolicy,
    options: HostAdminEgressPolicyOptions = {},
  ): Promise<AdminReceipt> {
    if (
      !Number.isInteger(policy.maxRedirects) ||
      policy.maxRedirects < 0 ||
      policy.maxRedirects > 255 ||
      policy.maxResponseBytes <= 0n ||
      policy.requestTimeoutMs <= 0n ||
      policy.allowedOrigins.some(
        (origin) =>
          !origin.scheme.trim() ||
          !origin.host.trim() ||
          (origin.port !== undefined &&
            (!Number.isInteger(origin.port) ||
              origin.port < 1 ||
              origin.port > 65535)),
      )
    )
      throw new RpcClientError('INVALID_INPUT', 'egress policy is invalid');
    const request = create(ApplyEgressPolicyRequestSchema, {
      scope: options.scope ?? this.scope(),
      command: this.commandMetadata(command),
      policy: {
        allowedOrigins: policy.allowedOrigins.map((origin) => ({
          scheme: origin.scheme,
          host: origin.host,
          ...(origin.port === undefined ? {} : { port: origin.port }),
        })),
        allowPrivateNetworks: policy.allowPrivateNetworks,
        denyByDefault: policy.denyByDefault ?? false,
        maxRedirects: policy.maxRedirects,
        maxResponseBytes: policy.maxResponseBytes,
        requestTimeoutMs: policy.requestTimeoutMs,
      },
    });
    return this.call(request, () =>
      this.client.applyEgressPolicy(request, { headers: this.headers }),
    );
  }

  private commandMetadata(command: HostAdminCommand) {
    return create(AdminCommandMetadataSchema, {
      commandId: command.commandId,
      reason: command.reason,
      ...(command.expectedRevision === undefined
        ? {}
        : { expectedRevision: command.expectedRevision }),
    });
  }
}
