import { create } from '@bufbuild/protobuf';
import type { RuntimeConfigSnapshot } from '@flektor-io/contracts';
import { createClient, type Client, type Transport } from '@connectrpc/connect';
import {
  AdminCommandMetadataSchema,
  HostAdminService,
  ReprocessQuarantinedRequestSchema,
  SetBuildStateRequestSchema,
  type AdminReceipt,
  type AdminStatus,
  type HostAdminScope,
  type ListWorkflowVersionsResponse,
  type TenantOffboardingPreview,
  type TenantOffboardingReceipt,
  type TenantUsage,
} from '../.generated/proto/contracts/1.0.0/proto/flektor_admin_v1_pb.js';
import { connectError } from './connect-errors.js';
import { quarantineStateToProto } from './admin-quarantine.js';
import { HostAdminQueries } from './admin-queries.js';
import { HostAdminOperations } from './admin-operations.js';
import { hostAdminScope } from './admin-scope.js';
import { createNodeTransport } from './response-limits.js';
import { RuntimeConfigAdmin } from './runtime-config-admin.js';
import { RpcClientError } from './transport.js';
import type {
  HostAdminClientOptions,
  HostAdminCommand,
  HostAdminDrainOptions,
  HostAdminOffboardingOptions,
  HostAdminOffboardingPreviewOptions,
  HostAdminDeploymentBuildOptions,
  HostAdminDeploymentListOptions,
  HostAdminOperatorAllowSetOptions,
  HostAdminTenantQuotaOptions,
  HostAdminPauseOptions,
  HostAdminQuarantineListOptions,
  HostAdminQuarantinePage,
  HostAdminQuarantineReprocessOptions,
  HostAdminScopeOptions,
  HostAdminWorkflowMutationOptions,
  HostAdminWorkflowTagOptions,
  HostAdminWorkflowVersionsOptions,
  HostAdminUsageWindow,
  HostAdminWorkerListOptions,
  HostAdminWorkerPage,
  HostDeploymentBuild,
} from './admin-models.js';
import {
  HostCredentialAdmin,
  type HostAdminAcceptedTokenWindow,
  type HostAdminEgressPolicy,
  type HostAdminEgressPolicyOptions,
  type HostAdminSessionRevocation,
} from './host-credential-admin.js';

export { hostAdminScope } from './admin-scope.js';

export type {
  HostAdminClientOptions,
  HostAdminCommand,
  HostAdminDrainOptions,
  HostAdminOffboardingArchivePolicy,
  HostAdminOffboardingOptions,
  HostAdminOffboardingPreviewOptions,
  HostAdminOffboardingRunningPolicy,
  HostAdminDeploymentBuildOptions,
  HostAdminDeploymentListOptions,
  HostAdminOperatorAllowSetOptions,
  HostAdminTenantQuotaOptions,
  HostAdminPauseOptions,
  HostAdminQuarantinedRecord,
  HostAdminQuarantineListOptions,
  HostAdminQuarantinePage,
  HostAdminQuarantineReprocessOptions,
  HostAdminQuarantineState,
  HostAdminScopeOptions,
  HostAdminWorkflowMutationOptions,
  HostAdminWorkflowTagOptions,
  HostAdminWorkflowVersionsOptions,
  HostAdminUsageWindow,
  HostAdminWorkerListOptions,
  HostAdminWorkerPage,
  HostAdminWorkerSummary,
  HostDeploymentBuild,
  HostDeploymentBuildState,
  HostDeploymentProductScope,
  HostDeploymentWorkflow,
  RuntimeConfigRejection,
} from './admin-models.js';
export type {
  HostAdminAcceptedTokenWindow,
  HostAdminEgressOriginRule,
  HostAdminEgressPolicy,
  HostAdminEgressPolicyOptions,
  HostAdminSessionRevocation,
} from './host-credential-admin.js';

export class HostAdminClient {
  private readonly client: Client<typeof HostAdminService>;
  private readonly headers: Headers;
  private readonly responseMaxBytes: number;
  private readonly runtimeConfig: RuntimeConfigAdmin;
  private readonly credentials: HostCredentialAdmin;
  private readonly queries: HostAdminQueries;
  private readonly operations: HostAdminOperations;

  constructor(options: HostAdminClientOptions, transport?: Transport) {
    if (!options.token.trim())
      throw new RpcClientError(
        'TOKEN_EMPTY',
        'administrative token is required',
      );
    try {
      const endpoint = new URL(options.endpoint);
      if (!['http:', 'https:'].includes(endpoint.protocol)) throw new Error();
    } catch {
      throw new RpcClientError(
        'REMOTE_ENDPOINT_MISSING',
        'administrative endpoint is invalid',
      );
    }
    this.responseMaxBytes = options.responseMaxBytes ?? 8 * 1024 * 1024;
    const transportOptions = {
      baseUrl: options.endpoint,
      httpVersion: '2' as const,
      ...(options.responseMaxBytes === undefined
        ? {}
        : { responseMaxBytes: options.responseMaxBytes }),
      ...(options.errorResponseMaxBytes === undefined
        ? {}
        : { errorResponseMaxBytes: options.errorResponseMaxBytes }),
    };
    this.client = createClient(
      HostAdminService,
      transport ?? createNodeTransport(transportOptions),
    );
    this.headers = new Headers({ authorization: `Bearer ${options.token}` });
    this.credentials = new HostCredentialAdmin(
      this.client,
      this.headers,
      hostAdminScope,
      (request, operation) => this.call(request, operation),
    );
    this.runtimeConfig = new RuntimeConfigAdmin(
      this.client,
      this.headers,
      (command) => this.commandMetadata(command),
      (request, operation) => this.call(request, operation),
    );
    this.queries = new HostAdminQueries(
      this.client,
      this.headers,
      (request, operation) => this.call(request, operation),
      hostAdminScope,
    );
    this.operations = new HostAdminOperations(
      this.client,
      this.headers,
      (command) => this.commandMetadata(command),
      (request, operation) => this.call(request, operation),
      hostAdminScope,
    );
  }

  async status(scope: HostAdminScope = hostAdminScope()): Promise<AdminStatus> {
    return this.queries.status(scope);
  }

  async tenantUsage(
    scope: HostAdminScope,
    window: HostAdminUsageWindow,
  ): Promise<TenantUsage> {
    return this.queries.tenantUsage(scope, window);
  }

  async tenantEgressPolicy(scope: HostAdminScope) {
    return this.queries.tenantEgressPolicy(scope);
  }

  async tenantOperatorAllowSet(scope: HostAdminScope) {
    return this.queries.tenantOperatorAllowSet(scope);
  }

  async previewOrganizationOffboarding(
    options: HostAdminOffboardingPreviewOptions,
  ): Promise<TenantOffboardingPreview> {
    return this.queries.previewOrganizationOffboarding(options);
  }

  async offboardOrganization(
    command: HostAdminCommand,
    options: HostAdminOffboardingOptions,
  ): Promise<AdminReceipt> {
    return this.operations.offboardOrganization(command, options);
  }

  async getOrganizationOffboardingReceipt(
    scope: HostAdminScope,
    previewId: string,
  ): Promise<TenantOffboardingReceipt> {
    return this.queries.getOrganizationOffboardingReceipt(scope, previewId);
  }

  async setTenantQuota(
    command: HostAdminCommand,
    options: HostAdminTenantQuotaOptions,
  ): Promise<AdminReceipt> {
    return this.operations.setTenantQuota(command, options);
  }

  async setTenantOperatorAllowSet(
    command: HostAdminCommand,
    options: HostAdminOperatorAllowSetOptions,
  ): Promise<AdminReceipt> {
    return this.operations.setTenantOperatorAllowSet(command, options);
  }

  async setAcceptedTokens(
    command: HostAdminCommand,
    window: HostAdminAcceptedTokenWindow,
  ): Promise<AdminReceipt> {
    return this.credentials.setAcceptedTokens(command, window);
  }

  async revokeSession(
    command: HostAdminCommand,
    session: HostAdminSessionRevocation,
  ): Promise<AdminReceipt> {
    return this.credentials.revokeSession(command, session);
  }

  async applyEgressPolicy(
    command: HostAdminCommand,
    policy: HostAdminEgressPolicy,
    options: HostAdminEgressPolicyOptions = {},
  ): Promise<AdminReceipt> {
    return this.credentials.applyEgressPolicy(command, policy, options);
  }

  async pause(
    command: HostAdminCommand,
    options: HostAdminPauseOptions = {},
  ): Promise<AdminReceipt> {
    return this.operations.pause(command, options);
  }

  async resume(
    command: HostAdminCommand,
    options: HostAdminScopeOptions = {},
  ): Promise<AdminReceipt> {
    return this.operations.resume(command, options);
  }

  async drain(
    command: HostAdminCommand,
    options: HostAdminDrainOptions,
  ): Promise<AdminReceipt> {
    return this.operations.drain(command, options);
  }

  async applyConfig(
    command: HostAdminCommand,
    snapshot: RuntimeConfigSnapshot,
  ): Promise<AdminReceipt> {
    return this.runtimeConfig.applyConfig(command, snapshot);
  }

  async rollbackConfig(
    command: HostAdminCommand,
    revision: string,
  ): Promise<AdminReceipt> {
    return this.runtimeConfig.rollbackConfig(command, revision);
  }

  async moveWorkflowTag(
    command: HostAdminCommand,
    options: HostAdminWorkflowTagOptions,
  ): Promise<AdminReceipt> {
    return this.operations.moveWorkflowTag(command, options);
  }

  async disableWorkflowVersion(
    command: HostAdminCommand,
    options: HostAdminWorkflowMutationOptions,
  ): Promise<AdminReceipt> {
    return this.operations.disableWorkflowVersion(command, options);
  }

  async enableWorkflowVersion(
    command: HostAdminCommand,
    options: HostAdminWorkflowMutationOptions,
  ): Promise<AdminReceipt> {
    return this.operations.enableWorkflowVersion(command, options);
  }

  async workflowVersions(
    options: HostAdminWorkflowVersionsOptions,
  ): Promise<ListWorkflowVersionsResponse> {
    return this.queries.workflowVersions(options);
  }

  async listWorkers(
    options: HostAdminWorkerListOptions = {},
  ): Promise<HostAdminWorkerPage> {
    return this.queries.listWorkers(options);
  }

  async getDeployment(
    options: HostAdminDeploymentListOptions & { readonly deployment: string },
  ): Promise<readonly HostDeploymentBuild[]> {
    return this.queries.getDeployment(options);
  }

  async listDeployments(
    options: HostAdminDeploymentListOptions,
  ): Promise<readonly HostDeploymentBuild[]> {
    return this.queries.listDeployments(options);
  }

  async setBuildState(
    command: HostAdminCommand,
    options: HostAdminDeploymentBuildOptions,
  ): Promise<AdminReceipt> {
    if (
      command.expectedRevision === undefined ||
      command.expectedRevision <= 0n
    ) {
      throw new RpcClientError(
        'INVALID_INPUT',
        'deployment build state requires an expected revision',
      );
    }
    if (!options.deployment.trim() || !options.buildId.trim()) {
      throw new RpcClientError('INVALID_INPUT', 'deployment build is invalid');
    }
    const request = create(SetBuildStateRequestSchema, {
      scope: options.scope,
      command: this.commandMetadata(command),
      productScope: options.productScope,
      deployment: options.deployment,
      buildId: options.buildId,
      state: options.state,
    });
    return this.call(request, () =>
      this.client.setBuildState(request, { headers: this.headers }),
    );
  }

  listQuarantined(
    options: HostAdminQuarantineListOptions,
  ): Promise<HostAdminQuarantinePage> {
    return this.queries.listQuarantined(options);
  }

  async reprocessQuarantined(
    command: HostAdminCommand,
    options: HostAdminQuarantineReprocessOptions,
  ): Promise<AdminReceipt> {
    if (command.expectedRevision === undefined) {
      throw new RpcClientError(
        'INVALID_INPUT',
        'quarantine reprocessing requires an expected revision',
      );
    }
    if (
      options.quarantineIds.length === 0 ||
      options.quarantineIds.length > 100
    ) {
      throw new RpcClientError('INVALID_INPUT', 'quarantine ids are invalid');
    }
    const request = create(ReprocessQuarantinedRequestSchema, {
      scope: options.scope,
      command: this.commandMetadata(command),
      quarantineIds: [...options.quarantineIds],
      expectedState: quarantineStateToProto(options.expectedState),
    });
    return this.call(request, () =>
      this.client.reprocessQuarantined(request, { headers: this.headers }),
    );
  }

  async receipt(
    commandId: string,
    scope: HostAdminScope = hostAdminScope(),
  ): Promise<AdminReceipt> {
    return this.queries.receipt(commandId, scope);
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

  private async call<T>(
    request: unknown,
    operation: () => Promise<T>,
  ): Promise<T> {
    try {
      return await operation();
    } catch (error) {
      throw connectError(error, request, this.responseMaxBytes);
    }
  }
}
