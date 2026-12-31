import type { HostAdminScope } from '../.generated/proto/contracts/1.0.0/proto/flektor_admin_v1_pb.js';

export type HostAdminCommand = {
  readonly commandId: string;
  readonly expectedRevision?: bigint;
  readonly reason: string;
};

export type HostAdminUsageWindow = 'PT1H' | 'PT24H' | 'P7D' | 'P30D';

export type HostAdminOffboardingRunningPolicy = 'cancel' | 'wait';
export type HostAdminOffboardingArchivePolicy = 'export' | 'purge';

export type HostAdminOffboardingPreviewOptions = {
  readonly scope: HostAdminScope;
  readonly runningPolicy: HostAdminOffboardingRunningPolicy;
  readonly archivePolicy: HostAdminOffboardingArchivePolicy;
};

export type HostAdminOffboardingOptions = HostAdminOffboardingPreviewOptions & {
  readonly previewId: string;
  readonly previewDigest: string;
  readonly waitTimeoutMs?: bigint;
};

export type HostAdminTenantQuotaOptions = {
  readonly scope: HostAdminScope;
  readonly maxConcurrentExecutions?: number;
  readonly maxStartsPerMinute?: number;
  readonly maxConcurrentActivations?: number;
};

type HostAdminOperatorGrant = {
  readonly kind: string;
  readonly packageId?: string;
};

export type HostAdminOperatorAllowSetOptions = {
  readonly scope: HostAdminScope;
  readonly operators: readonly HostAdminOperatorGrant[];
};

export type HostAdminClientOptions = {
  readonly endpoint: string;
  readonly token: string;
  readonly responseMaxBytes?: number;
  readonly errorResponseMaxBytes?: number;
};

export type HostAdminDrainOptions = {
  readonly scope?: HostAdminScope;
  readonly deadlineMs: bigint;
};

export type HostAdminPauseOptions = {
  readonly scope?: HostAdminScope;
  readonly maxDurationMs?: bigint;
};

export type HostAdminScopeOptions = {
  readonly scope?: HostAdminScope;
};

export type HostAdminWorkflowMutationOptions = {
  readonly scope: HostAdminScope;
  readonly version: string;
};

export type HostAdminWorkflowTagOptions = {
  readonly scope: HostAdminScope;
  readonly tag: string;
  readonly targetVersion: string;
};

export type HostAdminWorkflowVersionsOptions = {
  readonly scope: HostAdminScope;
  readonly afterVersion?: string;
  readonly limit?: number;
};

export type HostAdminWorkerListOptions = {
  readonly scope?: HostAdminScope;
  readonly pageSize?: number;
  readonly pageToken?: string;
};

export type HostAdminWorkerSummary = {
  readonly workerId: string;
  readonly generation: bigint;
  readonly buildId: string;
  readonly draining: boolean;
  readonly availableSlots: number;
  readonly activeLeases: number;
  readonly capabilities: readonly string[];
  readonly protocolRange: string;
  readonly lastSeen: string;
};

export type HostAdminWorkerPage = {
  readonly items: readonly HostAdminWorkerSummary[];
  readonly nextPageToken?: string;
  readonly deploymentBuilds: readonly HostDeploymentBuild[];
};

export type HostDeploymentProductScope = {
  readonly organizationId: string;
  readonly projectId: string;
  readonly environment: string;
};

export type HostDeploymentBuildState =
  'registered' | 'ready' | 'draining' | 'retired';

export type HostDeploymentWorkflow = {
  readonly workflowId: string;
  readonly version: string;
  readonly manifestDigest: string;
};

export type HostDeploymentBuild = {
  readonly productScope: HostDeploymentProductScope;
  readonly deployment: string;
  readonly buildId: string;
  readonly contractDigest: string;
  readonly capabilities: readonly string[];
  readonly workflows: readonly HostDeploymentWorkflow[];
  readonly protocolMinMajor: bigint;
  readonly protocolMaxExclusiveMajor: bigint;
  readonly state: HostDeploymentBuildState;
  readonly revision: bigint;
  readonly connectedWorkers: number;
  readonly createdAt: string;
  readonly updatedAt: string;
};

export type HostAdminQuarantineState =
  | 'quarantined'
  | 'processing'
  | 'reprocessed'
  | 'failed';

export type HostAdminQuarantineListOptions = {
  /** A tenant scope. The quarantine belongs to one organization. */
  readonly scope: HostAdminScope;
  readonly state?: Extract<HostAdminQuarantineState, 'quarantined' | 'failed'>;
  readonly limit?: number;
  readonly pageToken?: string;
};

export type HostAdminQuarantineReprocessOptions = {
  readonly scope: HostAdminScope;
  readonly quarantineIds: readonly string[];
  readonly expectedState: 'quarantined' | 'failed';
};

/** One quarantine record. It never carries the payload. */
export type HostAdminQuarantinedRecord = {
  readonly quarantineId: string;
  readonly organizationId: string;
  readonly projectId: string;
  readonly environment: string;
  readonly bindingId: string;
  readonly bindingRevision: bigint;
  readonly topic: string;
  readonly partition: number;
  readonly offset: bigint;
  readonly poisonCode: string;
  readonly payloadSize: bigint;
  readonly payloadAvailable: boolean;
  readonly state: HostAdminQuarantineState;
  /** The expected revision of a reprocess command. */
  readonly revision: bigint;
  readonly failureCode?: string;
  readonly quarantinedAt: string;
};

export type HostAdminQuarantinePage = {
  readonly items: readonly HostAdminQuarantinedRecord[];
  readonly nextPageToken?: string;
};

type HostAdminDeploymentOptions = {
  readonly scope: HostAdminScope;
  readonly productScope: HostDeploymentProductScope;
};

export type HostAdminDeploymentListOptions = HostAdminDeploymentOptions & {
  readonly limit?: number;
};

export type HostAdminDeploymentBuildOptions = HostAdminDeploymentOptions & {
  readonly deployment: string;
  readonly buildId: string;
  readonly state: Exclude<HostDeploymentBuildState, 'registered'>;
};

export type RuntimeConfigRejection = {
  readonly code: string;
  readonly keys: readonly string[];
};
