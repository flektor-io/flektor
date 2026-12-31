import { create } from '@bufbuild/protobuf';
import type { Client } from '@connectrpc/connect';
import {
  GetAdminReceiptRequestSchema,
  GetAdminStatusRequestSchema,
  GetDeploymentRequestSchema,
  GetOrganizationOffboardingReceiptRequestSchema,
  GetTenantUsageRequestSchema,
  GetTenantEgressPolicyRequestSchema,
  GetTenantOperatorAllowSetRequestSchema,
  type HostAdminService,
  ListDeploymentsRequestSchema,
  ListQuarantinedRequestSchema,
  QuarantineState,
  ListWorkersRequestSchema,
  ListWorkflowVersionsRequestSchema,
  PreviewOrganizationOffboardingRequestSchema,
  type AdminReceipt,
  type AdminStatus,
  type HostAdminScope,
  type TenantOffboardingPreview,
  type TenantOffboardingReceipt,
  type TenantUsage,
  type TenantEgressPolicyStatus,
  type TenantOperatorAllowSet,
  type ListWorkersResponse,
  type ListWorkflowVersionsResponse,
  type DeploymentBuild as WireDeploymentBuild,
  type QuarantinedRecord as WireQuarantinedRecord,
} from '../.generated/proto/contracts/1.0.0/proto/flektor_admin_v1_pb.js';
import type {
  HostAdminDeploymentListOptions,
  HostAdminOffboardingPreviewOptions,
  HostAdminQuarantinedRecord,
  HostAdminQuarantineListOptions,
  HostAdminQuarantinePage,
  HostAdminQuarantineState,
  HostAdminUsageWindow,
  HostAdminWorkerListOptions,
  HostAdminWorkerPage,
  HostDeploymentBuild,
  HostAdminWorkflowVersionsOptions,
} from './admin-models.js';
import { RpcClientError } from './transport.js';

type Call = <T>(request: unknown, operation: () => Promise<T>) => Promise<T>;

export class HostAdminQueries {
  constructor(
    private readonly client: Client<typeof HostAdminService>,
    private readonly headers: Headers,
    private readonly call: Call,
    private readonly defaultScope: () => HostAdminScope,
  ) {}

  status(scope: HostAdminScope = this.defaultScope()): Promise<AdminStatus> {
    const request = create(GetAdminStatusRequestSchema, { scope });
    return this.call(request, () =>
      this.client.getAdminStatus(request, { headers: this.headers }),
    );
  }

  tenantUsage(
    scope: HostAdminScope,
    window: HostAdminUsageWindow,
  ): Promise<TenantUsage> {
    if (scope.selector.case !== 'tenant') {
      throw new RpcClientError(
        'INVALID_INPUT',
        'tenant usage requires a tenant selector',
      );
    }
    const request = create(GetTenantUsageRequestSchema, { scope, window });
    return this.call(request, () =>
      this.client.getTenantUsage(request, { headers: this.headers }),
    );
  }

  tenantEgressPolicy(scope: HostAdminScope): Promise<TenantEgressPolicyStatus> {
    if (scope.selector.case !== 'tenant') {
      throw new RpcClientError(
        'INVALID_INPUT',
        'egress policy reads require a tenant selector',
      );
    }
    const request = create(GetTenantEgressPolicyRequestSchema, { scope });
    return this.call(request, () =>
      this.client.getTenantEgressPolicy(request, { headers: this.headers }),
    );
  }

  tenantOperatorAllowSet(
    scope: HostAdminScope,
  ): Promise<TenantOperatorAllowSet> {
    if (scope.selector.case !== 'tenant') {
      throw new RpcClientError(
        'INVALID_INPUT',
        'operator allow-set reads require a tenant selector',
      );
    }
    const request = create(GetTenantOperatorAllowSetRequestSchema, { scope });
    return this.call(request, () =>
      this.client.getTenantOperatorAllowSet(request, { headers: this.headers }),
    );
  }

  previewOrganizationOffboarding(
    options: HostAdminOffboardingPreviewOptions,
  ): Promise<TenantOffboardingPreview> {
    if (options.scope.selector.case !== 'tenant') {
      throw new RpcClientError(
        'INVALID_INPUT',
        'organization offboarding requires a tenant selector',
      );
    }
    const request = create(PreviewOrganizationOffboardingRequestSchema, {
      scope: options.scope,
      runningPolicy: options.runningPolicy,
      archivePolicy: options.archivePolicy,
    });
    return this.call(request, () =>
      this.client.previewOrganizationOffboarding(request, {
        headers: this.headers,
      }),
    );
  }

  getOrganizationOffboardingReceipt(
    scope: HostAdminScope,
    previewId: string,
  ): Promise<TenantOffboardingReceipt> {
    if (scope.selector.case !== 'tenant' || !previewId.trim()) {
      throw new RpcClientError(
        'INVALID_INPUT',
        'offboarding receipt requires a tenant selector and preview id',
      );
    }
    const request = create(GetOrganizationOffboardingReceiptRequestSchema, {
      scope,
      previewId,
    });
    return this.call(request, () =>
      this.client.getOrganizationOffboardingReceipt(request, {
        headers: this.headers,
      }),
    );
  }

  workflowVersions(
    options: HostAdminWorkflowVersionsOptions,
  ): Promise<ListWorkflowVersionsResponse> {
    const request = create(ListWorkflowVersionsRequestSchema, {
      scope: options.scope,
      ...(options.afterVersion === undefined
        ? {}
        : { afterVersion: options.afterVersion }),
      limit: options.limit ?? 50,
    });
    return this.call(request, () =>
      this.client.listWorkflowVersions(request, { headers: this.headers }),
    );
  }

  async listWorkers(
    options: HostAdminWorkerListOptions = {},
  ): Promise<HostAdminWorkerPage> {
    const pageSize = options.pageSize ?? 50;
    if (!Number.isInteger(pageSize) || pageSize < 0) {
      throw new RpcClientError('INVALID_INPUT', 'worker page size is invalid');
    }
    const request = create(ListWorkersRequestSchema, {
      scope: options.scope ?? this.defaultScope(),
      pageSize: Math.min(Math.max(pageSize || 50, 1), 100),
      ...(options.pageToken === undefined
        ? {}
        : { pageToken: options.pageToken }),
    });
    const response: ListWorkersResponse = await this.call(request, () =>
      this.client.listWorkers(request, { headers: this.headers }),
    );
    return {
      items: response.items.map((item) => ({
        workerId: item.workerId,
        generation: item.generation,
        buildId: item.buildId,
        draining: item.draining,
        availableSlots: item.availableSlots,
        activeLeases: item.activeLeases,
        capabilities: item.capabilities,
        protocolRange: item.protocolRange,
        lastSeen: item.lastSeen,
      })),
      deploymentBuilds: response.deploymentBuilds.map(deploymentBuildFromProto),
      ...(response.nextPageToken
        ? { nextPageToken: response.nextPageToken }
        : {}),
    };
  }

  async getDeployment(
    options: HostAdminDeploymentListOptions & { readonly deployment: string },
  ): Promise<readonly HostDeploymentBuild[]> {
    if (!options.deployment.trim()) {
      throw new RpcClientError('INVALID_INPUT', 'deployment name is required');
    }
    const request = create(GetDeploymentRequestSchema, {
      scope: options.scope,
      productScope: options.productScope,
      deployment: options.deployment,
    });
    const response = await this.call(request, () =>
      this.client.getDeployment(request, { headers: this.headers }),
    );
    return response.builds.map(deploymentBuildFromProto);
  }

  async listDeployments(
    options: HostAdminDeploymentListOptions,
  ): Promise<readonly HostDeploymentBuild[]> {
    const limit = options.limit ?? 50;
    if (!Number.isInteger(limit) || limit < 0) {
      throw new RpcClientError(
        'INVALID_INPUT',
        'deployment list limit is invalid',
      );
    }
    const request = create(ListDeploymentsRequestSchema, {
      scope: options.scope,
      productScope: options.productScope,
      limit: Math.min(Math.max(limit || 50, 1), 100),
    });
    const response = await this.call(request, () =>
      this.client.listDeployments(request, { headers: this.headers }),
    );
    return response.builds.map(deploymentBuildFromProto);
  }

  async listQuarantined(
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
    const response = await this.call(request, () =>
      this.client.listQuarantined(request, { headers: this.headers }),
    );
    return {
      items: response.items.map(quarantinedFromProto),
      ...(response.nextPageToken
        ? { nextPageToken: response.nextPageToken }
        : {}),
    };
  }

  receipt(
    commandId: string,
    scope: HostAdminScope = this.defaultScope(),
  ): Promise<AdminReceipt> {
    const request = create(GetAdminReceiptRequestSchema, { scope, commandId });
    return this.call(request, () =>
      this.client.getAdminReceipt(request, { headers: this.headers }),
    );
  }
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

function deploymentBuildFromProto(
  value: WireDeploymentBuild,
): HostDeploymentBuild {
  const scope = value.productScope;
  if (
    scope === undefined ||
    !scope.organizationId.trim() ||
    !scope.projectId.trim() ||
    !scope.environment.trim() ||
    !value.deployment.trim() ||
    !value.buildId.trim() ||
    !value.contractDigest.trim() ||
    value.revision <= 0n
  ) {
    throw new RpcClientError(
      'ENGINE_INVALID_RESPONSE',
      'deployment build response is invalid',
    );
  }
  if (!['registered', 'ready', 'draining', 'retired'].includes(value.state)) {
    throw new RpcClientError(
      'ENGINE_INVALID_RESPONSE',
      'deployment build state is invalid',
    );
  }
  return {
    productScope: {
      organizationId: scope.organizationId,
      projectId: scope.projectId,
      environment: scope.environment,
    },
    deployment: value.deployment,
    buildId: value.buildId,
    contractDigest: value.contractDigest,
    capabilities: value.capabilities,
    workflows: value.workflows.map((workflow) => ({
      workflowId: workflow.workflowId,
      version: workflow.version,
      manifestDigest: workflow.manifestDigest,
    })),
    protocolMinMajor: value.protocolMinMajor,
    protocolMaxExclusiveMajor: value.protocolMaxExclusiveMajor,
    state: value.state as HostDeploymentBuild['state'],
    revision: value.revision,
    connectedWorkers: value.connectedWorkers,
    createdAt: value.createdAt,
    updatedAt: value.updatedAt,
  };
}
