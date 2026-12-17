export type Scope = {
  namespace: string;
  environment: string;
};

export type Session = {
  token: string;
  adminToken: string;
  scope: Scope;
  productScope: DeploymentScope;
};

export type DeploymentScope = {
  organizationId: string;
  projectId: string;
  environment: string;
};

export type ConsoleInfo = {
  adminEnabled: boolean;
  contractVersion: string;
  contractDigest: string;
};

export type ExecutionRef = {
  executionId: string;
  runId: string;
};

export type ExecutionSummary = {
  execution?: ExecutionRef;
  workflowId: string;
  workflowVersion: string;
  status: string;
  revision: number | string;
  startedAt?: string;
  updatedAt?: string;
  errorCode?: string;
};

export type ExecutionPage = {
  executions: ExecutionSummary[];
  nextCursor?: string;
  consistency?: {
    indexedThrough?: number | string;
    readAt?: string;
    lagMs?: number | string;
  };
};

export type TimelineEntry = {
  sequence?: number | string;
  eventKind?: string;
  nodeId?: string;
  occurredAt?: string;
  status?: string;
};

export type TimelinePage = {
  entries: TimelineEntry[];
  nextPageToken?: string;
};

export type ScheduleRecord = {
  scheduleId: string;
  workflowId: string;
  workflowVersion: string;
  revision: number | string;
  status: string | number;
  nextRunAt?: string;
  lastOccurrenceAt?: string;
};

export type SchedulePage = {
  schedules: ScheduleRecord[];
  nextCursor?: string;
};

export type ScheduleWriteReceipt = {
  scheduleId?: string;
  revision?: number | string;
  status?: string | number;
  duplicate?: boolean;
  expectedRevision?: number | string;
  principal?: string;
};

export type ScheduleOccurrencesReceipt = {
  scheduleId?: string;
  commandId?: string;
  occurrences?: Array<{
    occurrenceAt?: string;
    outcome?: string | number;
    execution?: ExecutionRef;
  }>;
  duplicate?: boolean;
  expectedRevision?: number | string;
  principal?: string;
};

export type ScheduleReceipt = {
  writeReceipt?: ScheduleWriteReceipt;
  occurrencesReceipt?: ScheduleOccurrencesReceipt;
  receipt?: {
    writeReceipt?: ScheduleWriteReceipt;
    occurrencesReceipt?: ScheduleOccurrencesReceipt;
  };
};

export type CommandReceipt = {
  commandId?: string;
  status?: string | number;
  expectedRevision?: number | string;
  observedRevision?: number | string;
  appliedRevision?: number | string;
  receivedAt?: string;
  appliedAt?: string;
  actor?: string;
  reason?: string;
  message?: string;
};

export type PendingExecutionStatus = {
  execution?: ExecutionRef;
  revision?: number | string;
  gate?: { gateId?: string; state?: string; reason?: string };
  admission?: string;
  blockedReason?: string;
  queue?: string;
};

export type WorkerRecord = {
  workerId: string;
  generation: number | string;
  buildId: string;
  draining: boolean;
  availableSlots: number;
  activeLeases: number;
  capabilities: string[];
  protocolRange: string;
  lastSeen?: string;
};

export type WorkerPage = {
  items: WorkerRecord[];
  deploymentBuilds: DeploymentBuild[];
  nextPageToken?: string;
};

export type DeploymentBuild = {
  organizationId?: string;
  projectId?: string;
  environment?: string;
  deployment: string;
  buildId: string;
  contractDigest: string;
  capabilities: string[];
  workflows: Array<{ workflowId: string; version: string; manifestDigest: string }>;
  protocolMinMajor: number | string;
  protocolMaxExclusiveMajor: number | string;
  state: string;
  revision: number | string;
  connectedWorkers: number;
  createdAt?: string;
  updatedAt?: string;
};

export type DeploymentPage = {
  builds: DeploymentBuild[];
  nextPageToken?: string;
};

export type AdminReceipt = {
  scope?: string;
  commandId?: string;
  expectedRevision?: number | string;
  principal?: { subject?: string; kind?: string };
  receipt?: {
    fingerprint?: string;
    state?: string;
    appliedRevision?: number | string;
    actor?: { subject?: string; kind?: string };
    durable?: boolean;
  };
};

export type ControlAction = 'pause' | 'resume' | 'terminate' | { rerunFrom: { node: string } };

export type HostInfo = {
  protocol?: string;
  version?: string;
  status?: string;
  descriptor?: {
    version?: string;
    ready?: boolean;
  };
};

export type ContractNegotiation = {
  contractDigest?: string;
  productVersion?: string;
  errorContractVersion?: string;
  protocol?: string;
};

export class HostApiError extends Error {
  constructor(
    message: string,
    readonly code: string,
    readonly uncertain: boolean,
  ) {
    super(message);
    this.name = 'HostApiError';
  }
}

async function post<T>(
  session: Session,
  method: string,
  body: unknown,
  mutation = false,
  token = session.token,
  service = '/flektor.control.v1.ControlService',
): Promise<T> {
  let response: Response;
  try {
    response = await fetch(`${service}/${method}`, {
      method: 'POST',
      credentials: 'same-origin',
      cache: 'no-store',
      headers: {
        authorization: `Bearer ${token}`,
        'content-type': 'application/json',
        'connect-protocol-version': '1',
      },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(30_000),
    });
  } catch {
    throw new HostApiError(
      'The Host response was lost. The mutation may have completed.',
      'unavailable',
      mutation,
    );
  }

  const responseText = await response.text();
  let value: unknown;
  try {
    value = responseText ? JSON.parse(responseText) : {};
  } catch {
    throw new HostApiError('The Host returned an invalid response.', 'internal', mutation);
  }
  if (!response.ok) {
    const error = asRecord(value);
    const code = stringValue(error?.code) ?? 'internal';
    const message = stringValue(error?.message) ?? 'The Host request failed.';
    throw new HostApiError(message, code, mutation && response.status >= 500);
  }
  return value as T;
}

export async function getConsoleInfo(): Promise<ConsoleInfo> {
  const response = await fetch('/console-info', { cache: 'no-store', credentials: 'same-origin' });
  if (!response.ok) throw new Error('Console configuration is unavailable.');
  return response.json() as Promise<ConsoleInfo>;
}

export function negotiateContract(
  session: Session,
  contract: Pick<ConsoleInfo, 'contractVersion' | 'contractDigest'>,
): Promise<ContractNegotiation> {
  return post(
    session,
    'Negotiate',
    {
      clientMinVersion: 1,
      clientMaxVersion: 1,
      capabilities: [],
      handshake: true,
      contractDigest: contract.contractDigest,
      productVersion: contract.contractVersion,
      errorContractVersion: '1.0.0',
    },
    false,
    session.token,
    '/flektor.engine.v1.EngineService',
  );
}

export function queryExecutions(
  session: Session,
  cursor = '',
  status = '',
): Promise<ExecutionPage> {
  return post(session, 'QueryExecutions', {
    scope: session.scope,
    filter: status ? { statuses: [status] } : {},
    pageSize: 25,
    cursor,
  });
}

export function getHostInfo(session: Session): Promise<HostInfo> {
  return post(session, 'GetInfo', { scope: session.scope });
}

export function getExecution(
  session: Session,
  execution: ExecutionRef,
): Promise<{ summary?: ExecutionSummary }> {
  return post(session, 'GetExecution', { scope: session.scope, execution });
}

export function listTimeline(
  session: Session,
  execution: ExecutionRef,
  pageToken = '',
): Promise<TimelinePage> {
  return post(session, 'ListTimeline', {
    scope: session.scope,
    execution,
    pageSize: 100,
    pageToken,
  });
}

export function submitControl(
  session: Session,
  execution: ExecutionRef,
  expectedRevision: number,
  commandId: string,
  action: ControlAction,
): Promise<CommandReceipt> {
  return post(
    session,
    'SubmitControl',
    {
      scope: session.scope,
      execution,
      commandId,
      expectedRevision,
      reason: 'Operator action from Flektor Console',
      action: typeof action === 'string' ? { [action]: {} } : action,
    },
    true,
  );
}

export function getControlReceipt(
  session: Session,
  execution: ExecutionRef,
  commandId: string,
): Promise<CommandReceipt> {
  return post(session, 'GetControlReceipt', {
    scope: session.scope,
    execution,
    commandId,
  });
}

export function getPendingExecutionStatus(
  session: Session,
  execution: ExecutionRef,
): Promise<PendingExecutionStatus> {
  return post(session, 'GetPendingExecutionStatus', { scope: session.scope, execution });
}

export function listSchedules(session: Session, cursor = ''): Promise<SchedulePage> {
  return post(session, 'ListSchedules', {
    scope: session.scope,
    pageSize: 25,
    cursor,
  });
}

export function getSchedule(session: Session, scheduleId: string): Promise<ScheduleRecord> {
  return post(session, 'GetSchedule', { scope: session.scope, scheduleId });
}

export function changeScheduleState(
  session: Session,
  scheduleId: string,
  expectedRevision: number,
  commandId: string,
  action: 'pause' | 'resume',
): Promise<ScheduleWriteReceipt> {
  return post(
    session,
    action === 'pause' ? 'PauseSchedule' : 'ResumeSchedule',
    { scope: session.scope, scheduleId, expectedRevision, commandId },
    true,
  );
}

export function triggerSchedule(
  session: Session,
  scheduleId: string,
  expectedRevision: number,
  commandId: string,
  triggerId: string,
): Promise<ScheduleOccurrencesReceipt> {
  return post(
    session,
    'TriggerSchedule',
    { scope: session.scope, scheduleId, expectedRevision, commandId, triggerId },
    true,
  );
}

export function getScheduleReceipt(
  session: Session,
  scheduleId: string,
  commandId: string,
  receiptKind: 1 | 2,
): Promise<ScheduleReceipt> {
  return post(session, 'GetScheduleReceipt', {
    scope: session.scope,
    scheduleId,
    commandId,
    receiptKind,
  });
}

export function listWorkers(session: Session, pageToken = ''): Promise<WorkerPage> {
  return post(
    session,
    'ListWorkers',
    { pageSize: 25, pageToken },
    false,
    session.adminToken,
    '/flektor.admin.v1.HostAdminService',
  );
}

export function listDeployments(session: Session, pageToken = ''): Promise<DeploymentPage> {
  return post(
    session,
    'ListDeployments',
    { productScope: session.productScope, limit: 25, pageToken },
    false,
    session.adminToken,
    '/flektor.admin.v1.HostAdminService',
  );
}

export function getDeployment(session: Session, deployment: string): Promise<DeploymentPage> {
  return post(
    session,
    'GetDeployment',
    { productScope: session.productScope, deployment },
    false,
    session.adminToken,
    '/flektor.admin.v1.HostAdminService',
  );
}

export function changeBuildState(
  session: Session,
  build: DeploymentBuild,
  state: string,
  expectedRevision: number,
  commandId: string,
): Promise<AdminReceipt> {
  return post(
    session,
    'SetBuildState',
    {
      productScope: session.productScope,
      deployment: build.deployment,
      buildId: build.buildId,
      state,
      commandId,
      expectedRevision,
      reason: 'Operator action from Flektor Console',
    },
    true,
    session.adminToken,
    '/flektor.admin.v1.HostAdminService',
  );
}

export function changeRolloutPolicy(
  session: Session,
  workflowId: string,
  policy: Record<string, unknown>,
  expectedRevision: number,
  commandId: string,
): Promise<AdminReceipt> {
  return post(
    session,
    'SetRolloutPolicy',
    {
      productScope: session.productScope,
      workflowId,
      policy,
      commandId,
      expectedRevision,
      reason: 'Operator action from Flektor Console',
    },
    true,
    session.adminToken,
    '/flektor.admin.v1.HostAdminService',
  );
}

export function getAdminReceipt(session: Session, commandId: string): Promise<AdminReceipt> {
  return post(
    session,
    'GetAdminReceipt',
    { commandId },
    false,
    session.adminToken,
    '/flektor.admin.v1.HostAdminService',
  );
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

function stringValue(value: unknown): string | undefined {
  return typeof value === 'string' ? value : undefined;
}
