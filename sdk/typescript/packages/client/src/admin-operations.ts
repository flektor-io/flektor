import { create } from '@bufbuild/protobuf';
import type { Client } from '@connectrpc/connect';
import {
  DisableWorkflowVersionRequestSchema,
  DrainHostRequestSchema,
  EnableWorkflowVersionRequestSchema,
  type HostAdminService,
  MoveWorkflowTagRequestSchema,
  OffboardOrganizationRequestSchema,
  PauseAdmissionRequestSchema,
  ResumeAdmissionRequestSchema,
  SetTenantQuotaRequestSchema,
  SetTenantOperatorAllowSetRequestSchema,
  type AdminCommandMetadata,
  type AdminReceipt,
  type HostAdminScope,
} from '../.generated/proto/contracts/1.0.0/proto/flektor_admin_v1_pb.js';
import type {
  HostAdminCommand,
  HostAdminDrainOptions,
  HostAdminOffboardingOptions,
  HostAdminPauseOptions,
  HostAdminScopeOptions,
  HostAdminTenantQuotaOptions,
  HostAdminOperatorAllowSetOptions,
  HostAdminWorkflowMutationOptions,
  HostAdminWorkflowTagOptions,
} from './admin-models.js';
import { RpcClientError } from './transport.js';

type Call = <T>(request: unknown, operation: () => Promise<T>) => Promise<T>;
type Metadata = (command: HostAdminCommand) => AdminCommandMetadata;
type DefaultScope = () => HostAdminScope;

export class HostAdminOperations {
  constructor(
    private readonly client: Client<typeof HostAdminService>,
    private readonly headers: Headers,
    private readonly commandMetadata: Metadata,
    private readonly call: Call,
    private readonly defaultScope: DefaultScope,
  ) {}

  pause(
    command: HostAdminCommand,
    options: HostAdminPauseOptions = {},
  ): Promise<AdminReceipt> {
    const request = create(PauseAdmissionRequestSchema, {
      scope: options.scope ?? this.defaultScope(),
      command: this.commandMetadata(command),
      ...(options.maxDurationMs === undefined
        ? {}
        : { maxDurationMs: options.maxDurationMs }),
    });
    return this.call(request, () =>
      this.client.pauseAdmission(request, { headers: this.headers }),
    );
  }

  resume(
    command: HostAdminCommand,
    options: HostAdminScopeOptions = {},
  ): Promise<AdminReceipt> {
    const request = create(ResumeAdmissionRequestSchema, {
      scope: options.scope ?? this.defaultScope(),
      command: this.commandMetadata(command),
    });
    return this.call(request, () =>
      this.client.resumeAdmission(request, { headers: this.headers }),
    );
  }

  drain(
    command: HostAdminCommand,
    options: HostAdminDrainOptions,
  ): Promise<AdminReceipt> {
    const request = create(DrainHostRequestSchema, {
      scope: options.scope ?? this.defaultScope(),
      command: this.commandMetadata(command),
      deadlineMs: options.deadlineMs,
    });
    return this.call(request, () =>
      this.client.drainHost(request, { headers: this.headers }),
    );
  }

  moveWorkflowTag(
    command: HostAdminCommand,
    options: HostAdminWorkflowTagOptions,
  ): Promise<AdminReceipt> {
    const request = create(MoveWorkflowTagRequestSchema, {
      scope: options.scope,
      command: this.commandMetadata(command),
      tag: options.tag,
      targetVersion: options.targetVersion,
    });
    return this.call(request, () =>
      this.client.moveWorkflowTag(request, { headers: this.headers }),
    );
  }

  disableWorkflowVersion(
    command: HostAdminCommand,
    options: HostAdminWorkflowMutationOptions,
  ): Promise<AdminReceipt> {
    const request = create(DisableWorkflowVersionRequestSchema, {
      scope: options.scope,
      command: this.commandMetadata(command),
      version: options.version,
    });
    return this.call(request, () =>
      this.client.disableWorkflowVersion(request, { headers: this.headers }),
    );
  }

  enableWorkflowVersion(
    command: HostAdminCommand,
    options: HostAdminWorkflowMutationOptions,
  ): Promise<AdminReceipt> {
    const request = create(EnableWorkflowVersionRequestSchema, {
      scope: options.scope,
      command: this.commandMetadata(command),
      version: options.version,
    });
    return this.call(request, () =>
      this.client.enableWorkflowVersion(request, { headers: this.headers }),
    );
  }

  setTenantQuota(
    command: HostAdminCommand,
    options: HostAdminTenantQuotaOptions,
  ): Promise<AdminReceipt> {
    if (
      command.expectedRevision === undefined ||
      command.expectedRevision <= 0n
    ) {
      throw new RpcClientError(
        'INVALID_INPUT',
        'tenant quota updates require an expected revision',
      );
    }
    if (options.scope.selector.case !== 'tenant') {
      throw new RpcClientError(
        'INVALID_INPUT',
        'tenant quota updates require a tenant selector',
      );
    }
    for (const limit of [
      options.maxConcurrentExecutions,
      options.maxStartsPerMinute,
      options.maxConcurrentActivations,
    ]) {
      if (
        limit !== undefined &&
        (!Number.isInteger(limit) || limit <= 0 || limit > 0xffff_ffff)
      ) {
        throw new RpcClientError(
          'INVALID_INPUT',
          'tenant quota limits must be positive uint32 values',
        );
      }
    }
    const request = create(SetTenantQuotaRequestSchema, {
      scope: options.scope,
      command: this.commandMetadata(command),
      ...(options.maxConcurrentExecutions === undefined
        ? {}
        : { maxConcurrentExecutions: options.maxConcurrentExecutions }),
      ...(options.maxStartsPerMinute === undefined
        ? {}
        : { maxStartsPerMinute: options.maxStartsPerMinute }),
      ...(options.maxConcurrentActivations === undefined
        ? {}
        : { maxConcurrentActivations: options.maxConcurrentActivations }),
    });
    return this.call(request, () =>
      this.client.setTenantQuota(request, { headers: this.headers }),
    );
  }

  setTenantOperatorAllowSet(
    command: HostAdminCommand,
    options: HostAdminOperatorAllowSetOptions,
  ): Promise<AdminReceipt> {
    if (
      command.expectedRevision === undefined ||
      command.expectedRevision < 0n
    ) {
      throw new RpcClientError(
        'INVALID_INPUT',
        'operator allow-set updates require an expected revision',
      );
    }
    if (options.scope.selector.case !== 'tenant') {
      throw new RpcClientError(
        'INVALID_INPUT',
        'operator allow-set updates require a tenant selector',
      );
    }
    if (
      options.operators.length > 512 ||
      options.operators.some(
        (grant) =>
          !grant.kind.trim() ||
          (grant.packageId !== undefined && !grant.packageId.trim()),
      )
    ) {
      throw new RpcClientError(
        'INVALID_INPUT',
        'operator allow-set is invalid',
      );
    }
    const seen = new Set<string>();
    for (const grant of options.operators) {
      const key = `${grant.kind}\0${grant.packageId ?? ''}`;
      if (seen.has(key)) {
        throw new RpcClientError(
          'INVALID_INPUT',
          'operator allow-set contains duplicate entries',
        );
      }
      seen.add(key);
    }
    const request = create(SetTenantOperatorAllowSetRequestSchema, {
      scope: options.scope,
      command: this.commandMetadata(command),
      operators: options.operators.map((grant) => ({
        kind: grant.kind,
        ...(grant.packageId === undefined
          ? {}
          : { packageId: grant.packageId }),
      })),
    });
    return this.call(request, () =>
      this.client.setTenantOperatorAllowSet(request, { headers: this.headers }),
    );
  }

  offboardOrganization(
    command: HostAdminCommand,
    options: HostAdminOffboardingOptions,
  ): Promise<AdminReceipt> {
    if (options.scope.selector.case !== 'tenant') {
      throw new RpcClientError(
        'INVALID_INPUT',
        'organization offboarding requires a tenant selector',
      );
    }
    if (!options.previewId.trim() || !options.previewDigest.trim()) {
      throw new RpcClientError(
        'INVALID_INPUT',
        'organization offboarding requires a preview id and digest',
      );
    }
    if (
      options.waitTimeoutMs !== undefined &&
      (options.runningPolicy !== 'wait' || options.waitTimeoutMs <= 0n)
    ) {
      throw new RpcClientError(
        'INVALID_INPUT',
        'offboarding wait timeout requires a positive wait policy timeout',
      );
    }
    const request = create(OffboardOrganizationRequestSchema, {
      scope: options.scope,
      command: this.commandMetadata(command),
      previewId: options.previewId,
      previewDigest: options.previewDigest,
      runningPolicy: options.runningPolicy,
      archivePolicy: options.archivePolicy,
      ...(options.waitTimeoutMs === undefined
        ? {}
        : { waitTimeoutMs: options.waitTimeoutMs }),
    });
    return this.call(request, () =>
      this.client.offboardOrganization(request, { headers: this.headers }),
    );
  }
}
