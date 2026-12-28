import { readFile } from 'node:fs/promises';
import { create } from '@bufbuild/protobuf';
import { describe, expect, it } from 'bun:test';
import type { Transport } from '@connectrpc/connect';
import {
  AdminCommandState,
  AdminReceiptSchema,
  AdminStatusSchema,
  CredentialTokenScope,
  DeploymentBuildSchema,
  DeploymentBuildsResponseSchema,
  DeploymentProductScopeSchema,
  DeploymentWorkflowSchema,
  ListWorkflowVersionsResponseSchema,
  ListWorkersResponseSchema,
  WorkflowVersionStatus,
  HostAdminScopeSchema,
  TenantScopeSchema,
  TenantUsageSchema,
  TenantEgressPolicyStatusSchema,
  TenantOperatorAllowSetSchema,
  TenantOffboardingPreviewSchema,
  TenantOffboardingReceiptSchema,
  WorkflowScopeSchema,
} from '../../.generated/proto/contracts/1.0.0/proto/flektor_admin_v1_pb.js';
import { HostAdminClient, hostAdminScope } from '../admin.js';
import type { HostDeploymentBuildState } from '../admin-models.js';
import type { RuntimeConfigSnapshot } from '@flektor-io/contracts';

const workflowRegistryFixturePath = new URL(
  '../../../../../../contracts/1.0.0/fixtures/workflow-registry-admin-conformance.json',
  import.meta.url,
);
const workerListFixturePath = new URL(
  '../../../../../../contracts/1.0.0/fixtures/worker-list-admin-conformance.json',
  import.meta.url,
);
const runtimeConfigFixturePath = new URL(
  '../../../../../../contracts/1.0.0/fixtures/runtime-config-admin-conformance.json',
  import.meta.url,
);
const credentialEgressFixturePath = new URL(
  '../../../../../../contracts/1.0.0/fixtures/credential-egress-admin-conformance.json',
  import.meta.url,
);
const deploymentAdminFixturePath = new URL(
  '../../../../../../contracts/1.0.0/fixtures/deployment-admin-conformance.json',
  import.meta.url,
);

type RuntimeConfigAdminFixture = {
  rejected: {
    commandId: string;
    expectedRevision: number;
    reason: string;
    snapshot: RuntimeConfigSnapshot;
    expected: { state: string; code: string; keys: string[] };
  };
  pendingRestart: {
    commandId: string;
    expectedRevision: number;
    reason: string;
    snapshot: RuntimeConfigSnapshot;
    expected: { state: string; paths: string[] };
  };
  apply: {
    commandId: string;
    expectedRevision: number;
    reason: string;
    snapshot: RuntimeConfigSnapshot;
  };
  rollback: {
    commandId: string;
    expectedRevision: number;
    reason: string;
    revision: string;
  };
  expected: {
    applyState: string;
    applyRevision: number;
    rollbackState: string;
    rollbackRevision: number;
    rejectionState: string;
    rejectionCode: string;
    rejectionKeys: string[];
    pendingRestartState: string;
    pendingRestartPaths: string[];
  };
};

type WorkflowRegistryFixture = {
  scope: {
    organizationId: string;
    namespace: string;
    environment: string;
    workflowId: string;
  };
  commands: Array<{
    operation: string;
    commandId: string;
    expectedRevision: number;
    reason: string;
    tag?: string;
    targetVersion?: string;
    version?: string;
  }>;
  listing: { afterVersion: string; limit: number };
  expected: {
    version: string;
    tag: string;
    activeExecutions: number;
    nextAfter: string;
    activeCountsApproximate: boolean;
    revision: number;
    identicalRegistrationDuplicate: boolean;
    conflictingRegistrationErrorCode: string;
    disabledStartErrorCode: string;
  };
};

type RecordedCall = {
  method: string;
  headers: Headers;
  input: Record<string, unknown>;
};

class HostAdminTransportFixture {
  readonly calls: RecordedCall[] = [];
  rejectConfig = false;

  readonly transport = {
    unary: async (
      method: { name: string; output: Parameters<typeof create>[0] },
      _signal: AbortSignal | undefined,
      _timeoutMs: number | undefined,
      headers: HeadersInit | undefined,
      input: Record<string, unknown>,
    ) => {
      this.calls.push({
        method: method.name,
        headers: new Headers(headers),
        input,
      });
      const commandId =
        (input.command as { commandId?: string } | undefined)?.commandId ??
        (input.commandId as string | undefined) ??
        'pause-1';
      const pendingRestart =
        method.name === 'ApplyConfig' && commandId === 'config-pending-1';
      const message =
        method.name === 'GetAdminStatus'
          ? create(AdminStatusSchema, {
              admissionPaused: true,
              admissionRevision: 8n,
              inFlight: 2n,
              membershipActive: true,
              tenantEgressPolicyRevision: 3n,
              tenantOperatorAllowSetRevision: 4n,
            })
          : method.name === 'GetTenantUsage'
            ? create(TenantUsageSchema, {
                organization: 'acme',
                window: 'PT24H',
                windowStart: '2026-10-19T12:00:00Z',
                windowEnd: '2026-10-20T12:00:00Z',
                executionsStarted: 18422n,
                executionsRunning: 137n,
                executionsSucceeded: 18011n,
                executionsFailed: 274n,
                activations: 96310n,
                activationSeconds: 41870.5,
                quotas: {
                  maxConcurrentExecutions: { used: 137n, limit: 200 },
                },
              })
            : method.name === 'PreviewOrganizationOffboarding'
              ? create(TenantOffboardingPreviewSchema, {
                  organizationId: 'acme',
                  previewId: 'off-acme-1',
                  digest: `sha256:${'a'.repeat(64)}`,
                  generatedAt: '2026-10-19T12:00:00Z',
                  expiresAt: '2026-10-19T12:15:00Z',
                  runningPolicy: 'cancel',
                  archivePolicy: 'export',
                  counts: {
                    workflows: 4n,
                    entities: 12n,
                    sourceBindings: 1n,
                    executions: 19n,
                    activeExecutions: 2n,
                    schedules: 3n,
                    quotaConfigured: true,
                    secretAllowlistConfigured: true,
                  },
                })
              : method.name === 'GetTenantOperatorAllowSet'
                ? create(TenantOperatorAllowSetSchema, {
                    revision: 4n,
                    operators: [
                      {
                        kind: 'FLEKTOR.HTTP:REQUEST',
                        packageId: 'flektor.http',
                      },
                    ],
                  })
                : method.name === 'GetTenantEgressPolicy'
                  ? create(TenantEgressPolicyStatusSchema, {
                      revision: 3n,
                      policy: {
                        allowedOrigins: [
                          { scheme: 'https', host: 'api.acme.test' },
                        ],
                        denyByDefault: true,
                        maxRedirects: 5,
                        maxResponseBytes: 1024n,
                        requestTimeoutMs: 5000n,
                      },
                    })
                  : method.name === 'GetOrganizationOffboardingReceipt'
                    ? create(TenantOffboardingReceiptSchema, {
                        organizationId: 'acme',
                        commandId: 'offboard-acme-1',
                        previewId: 'off-acme-1',
                        stages: [
                          {
                            stage: 'admission_paused',
                            completedAt: '2026-10-19T12:01:00Z',
                            affectedRecords: 0n,
                          },
                        ],
                        completed: false,
                      })
                    : method.name === 'ListWorkflowVersions'
                      ? create(ListWorkflowVersionsResponseSchema, {
                          items: [
                            {
                              version: '1.2.3',
                              status: WorkflowVersionStatus.ACTIVE,
                              tags: ['production'],
                              activeExecutions: 2n,
                            },
                          ],
                          nextAfter: '1.2.3',
                          activeCountsApproximate: true,
                          revision: 9n,
                        })
                      : method.name === 'ListWorkers'
                        ? create(ListWorkersResponseSchema, {
                            items: [
                              {
                                workerId: 'worker-8',
                                generation: 4n,
                                buildId: 'build-2026-10',
                                availableSlots: 3,
                                activeLeases: 1,
                                capabilities: ['durable-activation'],
                                protocolRange: '>=1.0,<2.0',
                                lastSeen: '2026-10-19T12:00:00Z',
                              },
                              {
                                workerId: 'worker-9',
                                generation: 5n,
                                buildId: 'build-2026-10',
                                draining: true,
                                activeLeases: 2,
                                capabilities: [
                                  'durable-activation',
                                  'graph-node-v1',
                                ],
                                protocolRange: '>=1.0,<2.0',
                                lastSeen: '2026-10-19T12:01:00Z',
                              },
                            ],
                            nextPageToken: 'cursor-after-worker-9',
                          })
                        : method.name === 'GetDeployment' ||
                            method.name === 'ListDeployments'
                          ? create(DeploymentBuildsResponseSchema, {
                              builds: [
                                create(DeploymentBuildSchema, {
                                  productScope: create(
                                    DeploymentProductScopeSchema,
                                    {
                                      organizationId: 'org-1',
                                      projectId: 'project-1',
                                      environment: 'production',
                                    },
                                  ),
                                  deployment: 'orders',
                                  buildId: 'build-2026-10',
                                  contractDigest: `sha256:${'a'.repeat(64)}`,
                                  capabilities: [
                                    'durable-activation',
                                    'graph-node-v1',
                                  ],
                                  workflows: [
                                    create(DeploymentWorkflowSchema, {
                                      workflowId: 'orders',
                                      version: '2.1.0',
                                      manifestDigest: `sha256:${'b'.repeat(64)}`,
                                    }),
                                  ],
                                  protocolMinMajor: 1n,
                                  protocolMaxExclusiveMajor: 2n,
                                  state: 'ready',
                                  revision: 7n,
                                  connectedWorkers: 2,
                                  createdAt: '2026-10-20T12:00:00Z',
                                  updatedAt: '2026-10-21T12:00:00Z',
                                }),
                              ],
                            })
                          : create(AdminReceiptSchema, {
                              commandId,
                              fingerprint: 'sha256:fingerprint',
                              state: pendingRestart
                                ? AdminCommandState.PENDING_RESTART
                                : method.name === 'ApplyConfig' &&
                                    this.rejectConfig
                                  ? AdminCommandState.REJECTED
                                  : method.name === 'RollbackConfig'
                                    ? AdminCommandState.ROLLED_BACK
                                    : AdminCommandState.APPLIED,
                              appliedRevision: pendingRestart
                                ? 0n
                                : method.name === 'ApplyConfig'
                                  ? 1n
                                  : method.name === 'RollbackConfig'
                                    ? 2n
                                    : 8n,
                              pendingRestartPaths: pendingRestart
                                ? ['worker.ownerId']
                                : [],
                              actorSubject: 'operator-1',
                              actorKind: 'user',
                              durable: true,
                              ...(method.name === 'ApplyConfig' &&
                              this.rejectConfig
                                ? {
                                    rejection: {
                                      code: 'OUT_OF_RANGE',
                                      keys: ['limits.documentBytes'],
                                    },
                                  }
                                : {}),
                            });
      return {
        stream: false,
        service: method.output.file.services[0],
        method,
        message,
        header: new Headers(),
        trailer: new Headers(),
      };
    },
    stream: async () => {
      throw new Error('streaming is not used by the HostAdminService');
    },
  } as unknown as Transport;
}

describe('HostAdminClient', () => {
  it('sets tenant quota limits with a revisioned tenant command', async () => {
    const fixture = new HostAdminTransportFixture();
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );
    const scope = create(HostAdminScopeSchema, {
      selector: {
        case: 'tenant',
        value: create(TenantScopeSchema, { tenantId: 'acme' }),
      },
    });

    const receipt = await client.setTenantQuota(
      {
        commandId: 'quota-acme-4',
        expectedRevision: 3n,
        reason: 'set tenant limits',
      },
      {
        scope,
        maxConcurrentExecutions: 200,
        maxStartsPerMinute: 600,
        maxConcurrentActivations: 50,
      },
    );

    expect(fixture.calls[0]?.method).toBe('SetTenantQuota');
    expect(fixture.calls[0]?.input.maxConcurrentExecutions).toBe(200);
    expect(fixture.calls[0]?.input.maxStartsPerMinute).toBe(600);
    expect(fixture.calls[0]?.input.maxConcurrentActivations).toBe(50);
    expect(receipt.appliedRevision).toBe(8n);
  });

  it('reads tenant usage with the requested scope and window', async () => {
    const fixture = new HostAdminTransportFixture();
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );
    const scope = create(HostAdminScopeSchema, {
      selector: {
        case: 'tenant',
        value: create(TenantScopeSchema, { tenantId: 'acme' }),
      },
    });

    const usage = await client.tenantUsage(scope, 'PT24H');

    expect(fixture.calls[0]?.method).toBe('GetTenantUsage');
    expect(fixture.calls[0]?.input.window).toBe('PT24H');
    expect(usage.organization).toBe('acme');
    expect(usage.executionsStarted).toBe(18422n);
    expect(usage.quotas?.maxConcurrentExecutions?.used).toBe(137n);
  });

  it('reads tenant operator and egress policies through scoped queries', async () => {
    const fixture = new HostAdminTransportFixture();
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );
    const scope = create(HostAdminScopeSchema, {
      selector: {
        case: 'tenant',
        value: create(TenantScopeSchema, { tenantId: 'acme' }),
      },
    });

    const operators = await client.tenantOperatorAllowSet(scope);
    const egress = await client.tenantEgressPolicy(scope);

    expect(fixture.calls.map((call) => call.method)).toEqual([
      'GetTenantOperatorAllowSet',
      'GetTenantEgressPolicy',
    ]);
    expect(operators.revision).toBe(4n);
    expect(operators.operators[0]?.packageId).toBe('flektor.http');
    expect(egress.revision).toBe(3n);
    expect(egress.policy?.denyByDefault).toBe(true);
  });

  it('writes tenant operator allow-sets with an initial zero revision', async () => {
    const fixture = new HostAdminTransportFixture();
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );
    const scope = create(HostAdminScopeSchema, {
      selector: {
        case: 'tenant',
        value: create(TenantScopeSchema, { tenantId: 'acme' }),
      },
    });

    const receipt = await client.setTenantOperatorAllowSet(
      {
        commandId: 'operators-acme-1',
        expectedRevision: 0n,
        reason: 'allow HTTP',
      },
      {
        scope,
        operators: [
          { kind: 'FLEKTOR.HTTP:REQUEST', packageId: 'flektor.http' },
        ],
      },
    );

    expect(fixture.calls[0]?.method).toBe('SetTenantOperatorAllowSet');
    expect(fixture.calls[0]?.input.operators).toEqual([
      {
        $typeName: 'flektor.admin.v1.TenantOperatorGrant',
        kind: 'FLEKTOR.HTTP:REQUEST',
        packageId: 'flektor.http',
      },
    ]);
    expect(receipt.appliedRevision).toBe(8n);
  });

  it('previews, applies, and reads organization offboarding receipts', async () => {
    const fixture = new HostAdminTransportFixture();
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );
    const scope = create(HostAdminScopeSchema, {
      selector: {
        case: 'tenant',
        value: create(TenantScopeSchema, { tenantId: 'acme' }),
      },
    });

    const preview = await client.previewOrganizationOffboarding({
      scope,
      runningPolicy: 'wait',
      archivePolicy: 'export',
    });
    expect(fixture.calls[0]?.method).toBe('PreviewOrganizationOffboarding');
    expect(fixture.calls[0]?.input.runningPolicy).toBe('wait');
    expect(preview.counts?.activeExecutions).toBe(2n);

    const receipt = await client.offboardOrganization(
      {
        commandId: 'offboard-acme-1',
        expectedRevision: 8n,
        reason: 'close tenant account',
      },
      {
        scope,
        previewId: preview.previewId,
        previewDigest: preview.digest,
        runningPolicy: 'wait',
        archivePolicy: 'export',
        waitTimeoutMs: 30_000n,
      },
    );
    expect(fixture.calls[1]?.method).toBe('OffboardOrganization');
    expect(fixture.calls[1]?.input.waitTimeoutMs).toBe(30_000n);
    expect(receipt.commandId).toBe('offboard-acme-1');

    const progress = await client.getOrganizationOffboardingReceipt(
      scope,
      preview.previewId,
    );
    expect(fixture.calls[2]?.method).toBe('GetOrganizationOffboardingReceipt');
    expect(progress.stages[0]?.stage).toBe('admission_paused');
  });

  it('lists workers from the shared paginated conformance corpus', async () => {
    // Arrange
    const corpus = JSON.parse(
      await readFile(workerListFixturePath, 'utf8'),
    ) as {
      request: { pageSize: number; pageToken: string };
      response: {
        items: Array<{
          workerId: string;
          availableSlots: number;
          draining: boolean;
        }>;
        nextPageToken: string;
      };
    };
    const fixture = new HostAdminTransportFixture();
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );

    // Act
    const page = await client.listWorkers({
      pageSize: corpus.request.pageSize,
      pageToken: corpus.request.pageToken,
    });

    // Assert
    expect(fixture.calls[0]?.method).toBe('ListWorkers');
    expect(fixture.calls[0]?.input.pageSize).toBe(corpus.request.pageSize);
    expect(fixture.calls[0]?.input.pageToken).toBe(corpus.request.pageToken);
    expect(page.items[0]?.workerId).toBe(corpus.response.items[0]?.workerId);
    expect(page.items[0]?.availableSlots).toBe(
      corpus.response.items[0]?.availableSlots,
    );
    expect(page.items[1]?.draining).toBe(corpus.response.items[1]?.draining);
    expect(page.nextPageToken).toBe(corpus.response.nextPageToken);
  });

  it('reads and changes deployment build state from the shared corpus', async () => {
    // Arrange
    const corpus = JSON.parse(
      await readFile(deploymentAdminFixturePath, 'utf8'),
    ) as {
      productScope: {
        organizationId: string;
        projectId: string;
        environment: string;
      };
      deployment: string;
      build: {
        buildId: string;
        state: HostDeploymentBuildState;
        revision: number;
      };
      setBuildState: {
        commandId: string;
        expectedRevision: number;
        reason: string;
        state: 'ready' | 'draining' | 'retired';
      };
    };
    const fixture = new HostAdminTransportFixture();
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );
    const scope = hostAdminScope();

    // Act
    const builds = await client.getDeployment({
      scope,
      productScope: corpus.productScope,
      deployment: corpus.deployment,
    });
    const receipt = await client.setBuildState(
      {
        commandId: corpus.setBuildState.commandId,
        expectedRevision: BigInt(corpus.setBuildState.expectedRevision),
        reason: corpus.setBuildState.reason,
      },
      {
        scope,
        productScope: corpus.productScope,
        deployment: corpus.deployment,
        buildId: corpus.build.buildId,
        state: corpus.setBuildState.state,
      },
    );

    // Assert
    expect(fixture.calls.map((call) => call.method)).toEqual([
      'GetDeployment',
      'SetBuildState',
    ]);
    expect(builds[0]?.buildId).toBe(corpus.build.buildId);
    expect(builds[0]?.state).toBe(corpus.build.state);
    expect(builds[0]?.revision).toBe(BigInt(corpus.build.revision));
    expect(fixture.calls[1]?.input.state).toBe(corpus.setBuildState.state);
    expect(receipt.appliedRevision).toBe(8n);
  });
  it('uses the dedicated bearer token and projects status', async () => {
    // Arrange
    const fixture = new HostAdminTransportFixture();
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );

    // Act
    const status = await client.status();

    // Assert
    expect(fixture.calls[0]?.method).toBe('GetAdminStatus');
    expect(fixture.calls[0]?.headers.get('authorization')).toBe(
      'Bearer admin-secret',
    );
    expect(status.admissionPaused).toBe(true);
    expect(status.admissionRevision).toBe(8n);
    expect(status.inFlight).toBe(2n);
  });

  it('forwards pause command metadata and returns its receipt', async () => {
    // Arrange
    const fixture = new HostAdminTransportFixture();
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );

    // Act
    const receipt = await client.pause({
      commandId: 'pause-1',
      expectedRevision: 7n,
      reason: 'deployment',
    });

    // Assert
    const command = fixture.calls[0]?.input.command as
      | { commandId: string; expectedRevision?: bigint; reason: string }
      | undefined;
    expect(command?.commandId).toBe('pause-1');
    expect(command?.expectedRevision).toBe(7n);
    expect(command?.reason).toBe('deployment');
    expect(fixture.calls[0]?.input.maxDurationMs).toBeUndefined();
    expect(receipt.commandId).toBe('pause-1');
    expect(receipt.state).toBe(AdminCommandState.APPLIED);
  });

  it('forwards resume command metadata', async () => {
    // Arrange
    const fixture = new HostAdminTransportFixture();
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );

    // Act
    const receipt = await client.resume({
      commandId: 'resume-1',
      reason: 'incident resolved',
    });

    // Assert
    const resumeCall = fixture.calls[0];
    if (!resumeCall) throw new Error('resume call was not recorded');
    expect(resumeCall.method).toBe('ResumeAdmission');
    expect((resumeCall.input.command as { commandId: string }).commandId).toBe(
      'resume-1',
    );
    expect(receipt.commandId).toBe('resume-1');
  });

  it('forwards the drain deadline and command metadata', async () => {
    // Arrange
    const fixture = new HostAdminTransportFixture();
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );

    // Act
    const receipt = await client.drain(
      { commandId: 'drain-1', reason: 'shutdown' },
      { deadlineMs: 30_000n },
    );

    // Assert
    const drainCall = fixture.calls[0];
    if (!drainCall) throw new Error('drain call was not recorded');
    expect(drainCall.method).toBe('DrainHost');
    expect(drainCall.input.deadlineMs).toBe(30_000n);
    expect((drainCall.input.command as { commandId: string }).commandId).toBe(
      'drain-1',
    );
    expect(receipt.commandId).toBe('drain-1');
  });

  it('queries a receipt by command id', async () => {
    // Arrange
    const fixture = new HostAdminTransportFixture();
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );

    // Act
    const receipt = await client.receipt('pause-2');

    // Assert
    expect(fixture.calls[0]?.method).toBe('GetAdminReceipt');
    expect(fixture.calls[0]?.input.commandId).toBe('pause-2');
    expect(receipt.commandId).toBe('pause-2');
  });

  it('projects token rotation, session revocation, and egress policy from the shared corpus', async () => {
    // Arrange
    const corpus = JSON.parse(
      await readFile(credentialEgressFixturePath, 'utf8'),
    ) as {
      acceptedTokenWindows: Array<{
        scope: 'ADMIN' | 'ENGINE';
        currentToken: string;
        nextToken: string;
        nextNotAfterUnixMs: number;
      }>;
      revokeSession: {
        commandId: string;
        expectedRevision: number;
        reason: string;
        workerId: string;
        sessionId: string;
      };
      applyEgressPolicy: {
        commandId: string;
        expectedRevision: number;
        reason: string;
        policy: {
          allowedOrigins: Array<{ scheme: string; host: string; port: number }>;
          allowPrivateNetworks: boolean;
          maxRedirects: number;
          maxResponseBytes: number;
          requestTimeoutMs: number;
        };
      };
    };
    const fixture = new HostAdminTransportFixture();
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );

    // Act
    const rotations = [];
    for (const window of corpus.acceptedTokenWindows) {
      rotations.push(
        await client.setAcceptedTokens(
          {
            commandId: `rotate-${window.scope.toLowerCase()}`,
            expectedRevision: 2n,
            reason: 'credential rollover',
          },
          {
            credentialScope:
              window.scope === 'ADMIN'
                ? CredentialTokenScope.ADMIN
                : CredentialTokenScope.ENGINE,
            currentToken: window.currentToken,
            nextToken: window.nextToken,
            nextTokenNotAfterUnixMs: BigInt(window.nextNotAfterUnixMs),
          },
        ),
      );
    }
    const revoked = await client.revokeSession(
      {
        commandId: corpus.revokeSession.commandId,
        expectedRevision: BigInt(corpus.revokeSession.expectedRevision),
        reason: corpus.revokeSession.reason,
      },
      {
        workerId: corpus.revokeSession.workerId,
        sessionId: corpus.revokeSession.sessionId,
      },
    );
    const egress = await client.applyEgressPolicy(
      {
        commandId: corpus.applyEgressPolicy.commandId,
        expectedRevision: BigInt(corpus.applyEgressPolicy.expectedRevision),
        reason: corpus.applyEgressPolicy.reason,
      },
      {
        ...corpus.applyEgressPolicy.policy,
        maxResponseBytes: BigInt(
          corpus.applyEgressPolicy.policy.maxResponseBytes,
        ),
        requestTimeoutMs: BigInt(
          corpus.applyEgressPolicy.policy.requestTimeoutMs,
        ),
      },
    );

    // Assert
    expect(fixture.calls.map((call) => call.method)).toEqual([
      'SetAcceptedTokens',
      'SetAcceptedTokens',
      'RevokeSession',
      'ApplyEgressPolicy',
    ]);
    expect(fixture.calls[0]?.input.credentialScope).toBe(
      CredentialTokenScope.ADMIN,
    );
    expect(fixture.calls[1]?.input.credentialScope).toBe(
      CredentialTokenScope.ENGINE,
    );
    expect(fixture.calls[0]?.input.currentToken).toBe('admin-current-sentinel');
    expect(fixture.calls[1]?.input.currentToken).toBe(
      'engine-current-sentinel',
    );
    expect(fixture.calls[2]?.input.workerId).toBe(
      corpus.revokeSession.workerId,
    );
    expect(fixture.calls[2]?.input.sessionId).toBe(
      corpus.revokeSession.sessionId,
    );
    expect(fixture.calls[3]?.input.policy).toMatchObject({
      maxRedirects: corpus.applyEgressPolicy.policy.maxRedirects,
      maxResponseBytes: BigInt(
        corpus.applyEgressPolicy.policy.maxResponseBytes,
      ),
      requestTimeoutMs: BigInt(
        corpus.applyEgressPolicy.policy.requestTimeoutMs,
      ),
    });
    expect([
      rotations[0]?.commandId,
      rotations[1]?.commandId,
      revoked.commandId,
      egress.commandId,
    ]).toEqual([
      'rotate-admin',
      'rotate-engine',
      corpus.revokeSession.commandId,
      corpus.applyEgressPolicy.commandId,
    ]);
    const projectedReceipts = JSON.stringify(
      [rotations, revoked, egress],
      (_key, value: unknown) =>
        typeof value === 'bigint' ? value.toString() : value,
    );
    expect(projectedReceipts).not.toContain('admin-current-sentinel');
    expect(projectedReceipts).not.toContain('https://api.example.com');
  });

  it('forwards workflow lifecycle commands and returns a version page', async () => {
    // Arrange
    const corpus = JSON.parse(
      await readFile(workflowRegistryFixturePath, 'utf8'),
    ) as WorkflowRegistryFixture;
    const tagCommand = corpus.commands.find(
      (command) => command.operation === 'tag',
    );
    const disableCommand = corpus.commands.find(
      (command) => command.operation === 'disable',
    );
    const enableCommand = corpus.commands.find(
      (command) => command.operation === 'enable',
    );
    if (!tagCommand || !disableCommand || !enableCommand)
      throw new Error('workflow registry fixture is incomplete');
    const fixture = new HostAdminTransportFixture();
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );
    const scope = create(HostAdminScopeSchema, {
      selector: {
        case: 'workflow',
        value: create(WorkflowScopeSchema, {
          organizationId: corpus.scope.organizationId,
          namespace: corpus.scope.namespace,
          environment: corpus.scope.environment,
          workflowId: corpus.scope.workflowId,
        }),
      },
    });

    // Act
    const moved = await client.moveWorkflowTag(
      {
        commandId: tagCommand.commandId,
        expectedRevision: BigInt(tagCommand.expectedRevision),
        reason: tagCommand.reason,
      },
      {
        scope,
        tag: tagCommand.tag ?? '',
        targetVersion: tagCommand.targetVersion ?? '',
      },
    );
    const disabled = await client.disableWorkflowVersion(
      {
        commandId: disableCommand.commandId,
        expectedRevision: BigInt(disableCommand.expectedRevision),
        reason: disableCommand.reason,
      },
      { scope, version: disableCommand.version ?? '' },
    );
    const enabled = await client.enableWorkflowVersion(
      {
        commandId: enableCommand.commandId,
        expectedRevision: BigInt(enableCommand.expectedRevision),
        reason: enableCommand.reason,
      },
      { scope, version: enableCommand.version ?? '' },
    );
    const page = await client.workflowVersions({
      scope,
      afterVersion: corpus.listing.afterVersion,
      limit: corpus.listing.limit,
    });

    // Assert
    expect(fixture.calls.map((call) => call.method)).toEqual([
      'MoveWorkflowTag',
      'DisableWorkflowVersion',
      'EnableWorkflowVersion',
      'ListWorkflowVersions',
    ]);
    expect(fixture.calls[0]?.input.tag).toBe(tagCommand.tag);
    expect(fixture.calls[0]?.input.targetVersion).toBe(
      tagCommand.targetVersion,
    );
    expect(fixture.calls[1]?.input.version).toBe(disableCommand.version);
    expect(fixture.calls[2]?.input.version).toBe(enableCommand.version);
    expect(fixture.calls[3]?.input.afterVersion).toBe(
      corpus.listing.afterVersion,
    );
    expect(fixture.calls[3]?.input.limit).toBe(corpus.listing.limit);
    expect([moved.commandId, disabled.commandId, enabled.commandId]).toEqual([
      tagCommand.commandId,
      disableCommand.commandId,
      enableCommand.commandId,
    ]);
    expect(page.items[0]?.version).toBe(corpus.expected.version);
    expect(page.items[0]?.tags).toContain(corpus.expected.tag);
    expect(page.items[0]?.activeExecutions).toBe(
      BigInt(corpus.expected.activeExecutions),
    );
    expect(page.nextAfter).toBe(corpus.expected.nextAfter);
    expect(page.activeCountsApproximate).toBe(
      corpus.expected.activeCountsApproximate,
    );
    expect(page.revision).toBe(BigInt(corpus.expected.revision));
    expect(corpus.expected.identicalRegistrationDuplicate).toBe(true);
    expect(corpus.expected.conflictingRegistrationErrorCode).toBe(
      'WORKFLOW_REGISTRATION_CONFLICT',
    );
    expect(corpus.expected.disabledStartErrorCode).toBe(
      'WORKFLOW_VERSION_DISABLED',
    );
  });

  it('applies and rolls back typed runtime config snapshots', async () => {
    // Arrange
    const fixture = new HostAdminTransportFixture();
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );
    const corpus = JSON.parse(
      await readFile(runtimeConfigFixturePath, 'utf8'),
    ) as RuntimeConfigAdminFixture;

    // Act
    const applied = await client.applyConfig(
      {
        commandId: corpus.apply.commandId,
        expectedRevision: BigInt(corpus.apply.expectedRevision),
        reason: corpus.apply.reason,
      },
      corpus.apply.snapshot,
    );
    const rolledBack = await client.rollbackConfig(
      {
        commandId: corpus.rollback.commandId,
        expectedRevision: BigInt(corpus.rollback.expectedRevision),
        reason: corpus.rollback.reason,
      },
      corpus.rollback.revision,
    );

    // Assert
    expect(fixture.calls.map((call) => call.method)).toEqual([
      'ApplyConfig',
      'RollbackConfig',
    ]);
    expect(fixture.calls[0]?.input.snapshot).toMatchObject(
      corpus.apply.snapshot,
    );
    const applyCall = fixture.calls[0];
    if (!applyCall) throw new Error('apply call was not recorded');
    expect(
      (applyCall.input.command as { expectedRevision: bigint })
        .expectedRevision,
    ).toBe(BigInt(corpus.apply.expectedRevision));
    expect(applied.state).toBe(AdminCommandState.APPLIED);
    expect(applied.appliedRevision).toBe(BigInt(corpus.expected.applyRevision));
    expect(fixture.calls[1]?.input.revision).toBe(corpus.rollback.revision);
    expect(rolledBack.state).toBe(AdminCommandState.ROLLED_BACK);
    expect(rolledBack.appliedRevision).toBe(
      BigInt(corpus.expected.rollbackRevision),
    );
  });

  it('preserves pending restart paths in the administrative receipt', async () => {
    // Arrange
    const corpus = JSON.parse(
      await readFile(runtimeConfigFixturePath, 'utf8'),
    ) as RuntimeConfigAdminFixture;
    const fixture = new HostAdminTransportFixture();
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );

    // Act
    const receipt = await client.applyConfig(
      {
        commandId: corpus.pendingRestart.commandId,
        expectedRevision: BigInt(corpus.pendingRestart.expectedRevision),
        reason: corpus.pendingRestart.reason,
      },
      corpus.pendingRestart.snapshot,
    );

    // Assert
    expect(receipt.state).toBe(AdminCommandState.PENDING_RESTART);
    expect(receipt.pendingRestartPaths).toEqual(
      corpus.expected.pendingRestartPaths,
    );
  });

  it('maps a rejected config receipt without exposing snapshot values', async () => {
    const corpus = JSON.parse(
      await readFile(runtimeConfigFixturePath, 'utf8'),
    ) as RuntimeConfigAdminFixture;
    const fixture = new HostAdminTransportFixture();
    fixture.rejectConfig = true;
    const client = new HostAdminClient(
      { endpoint: 'http://127.0.0.1:50052', token: 'admin-secret' },
      fixture.transport,
    );

    const receipt = await client.applyConfig(
      {
        commandId: corpus.rejected.commandId,
        expectedRevision: BigInt(corpus.rejected.expectedRevision),
        reason: corpus.rejected.reason,
      },
      corpus.rejected.snapshot,
    );

    expect(receipt.state).toBe(AdminCommandState.REJECTED);
    expect(receipt.rejection?.code).toBe(corpus.rejected.expected.code);
    expect(receipt.rejection?.keys).toEqual(corpus.rejected.expected.keys);
    expect(JSON.stringify(receipt.rejection)).not.toContain('9999999999');
  });

  it('rejects empty credentials and invalid endpoints', () => {
    // Arrange
    const emptyTokenOptions = { endpoint: 'http://localhost', token: ' ' };
    const invalidEndpointOptions = {
      endpoint: 'ftp://localhost',
      token: 'secret',
    };

    // Act
    const createWithEmptyToken = () => new HostAdminClient(emptyTokenOptions);
    const createWithInvalidEndpoint = () =>
      new HostAdminClient(invalidEndpointOptions);

    // Assert
    expect(createWithEmptyToken).toThrow('administrative token is required');
    expect(createWithInvalidEndpoint).toThrow(
      'administrative endpoint is invalid',
    );
  });
});
