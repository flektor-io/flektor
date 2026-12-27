import { expect, test } from '@playwright/test';

const execution = {
  execution: { executionId: 'exec-42', runId: 'run-3' },
  workflowId: 'invoice-flow',
  workflowVersion: '2.1.0',
  status: 'RUNNING',
  revision: '17',
};

const failedExecution = { ...execution, status: 'FAILED' };

test.beforeEach(async ({ page }) => {
  await page.route('**/console-info', async (route) => {
    await route.fulfill({
      json: {
        adminEnabled: false,
        contractVersion: '1.0.0',
        contractDigest: 'bundle-sha256:test-console',
      },
    });
  });
  await page.route('**/flektor.engine.v1.EngineService/Negotiate', async (route) => {
    await route.fulfill({
      json: {
        contractDigest: 'bundle-sha256:test-console',
        productVersion: '1.0.0',
      },
    });
  });
});

test('stops before loading Host data when contract negotiation is rejected', async ({ page }) => {
  let negotiation: Record<string, unknown> | undefined;
  let executionQueries = 0;
  await page.route('**/flektor.engine.v1.EngineService/Negotiate', async (route) => {
    negotiation = route.request().postDataJSON() as Record<string, unknown>;
    await route.fulfill({
      status: 412,
      json: { code: 'failed_precondition', message: 'contract digest mismatch' },
    });
  });
  await page.route('**/flektor.control.v1.ControlService/QueryExecutions', async (route) => {
    executionQueries += 1;
    await route.fulfill({ json: { executions: [] } });
  });

  await page.goto('/');
  await page.getByLabel('Bearer token', { exact: true }).fill('secret-token');
  await page.getByLabel('Namespace').fill('acme');
  await page.getByLabel('Environment').fill('production');
  await page.getByRole('button', { name: 'Connect to Host' }).click();

  await expect(page.getByRole('alert')).toContainText('contract digest mismatch');
  await expect(page.getByRole('heading', { name: 'Executions' })).toHaveCount(0);
  expect(negotiation).toMatchObject({
    contractDigest: 'bundle-sha256:test-console',
    productVersion: '1.0.0',
  });
  expect(executionQueries).toBe(0);
});

test('lists, filters, inspects, and keeps the bearer out of browser storage', async ({ page }) => {
  const queryBodies: Array<Record<string, unknown>> = [];
  const externalRequests: string[] = [];
  page.on('request', (request) => {
    if (new URL(request.url()).origin !== 'http://127.0.0.1:4173') {
      externalRequests.push(request.url());
    }
  });
  await page.route('**/flektor.control.v1.ControlService/QueryExecutions', async (route) => {
    queryBodies.push(route.request().postDataJSON() as Record<string, unknown>);
    await route.fulfill({
      json: {
        executions: [execution],
        nextCursor: '',
        consistency: { indexedThrough: '98', lagMs: '5300' },
      },
    });
  });
  await page.route('**/flektor.control.v1.ControlService/GetExecution', async (route) => {
    await route.fulfill({ json: { summary: execution } });
  });
  await page.route('**/flektor.control.v1.ControlService/GetInfo', async (route) => {
    await route.fulfill({
      json: { protocol: '1.0', version: '1.0.0', descriptor: { version: '1.0.0', ready: true } },
    });
  });
  await page.route('**/flektor.control.v1.ControlService/ListTimeline', async (route) => {
    await route.fulfill({
      json: {
        entries: [{ sequence: '8', eventKind: 'StepCompleted', nodeId: 'verify', payload: 'never-render-this-secret' }],
      },
    });
  });
  await page.route('**/flektor.control.v1.ControlService/GetPendingExecutionStatus', async (route) => {
    await route.fulfill({
      json: {
        queue: 'invoice-queue',
        admission: 'ADMISSION_ACCEPTED',
        blockedReason: '',
        gate: { state: 'GATE_STATE_OPEN' },
      },
    });
  });

  await page.goto('/');
  await page.getByLabel('Bearer token', { exact: true }).fill('secret-token');
  await page.getByLabel('Namespace').fill('acme');
  await page.getByLabel('Environment').fill('production');
  await page.getByRole('button', { name: 'Connect to Host' }).click();

  await expect(page.getByRole('heading', { name: 'Executions' })).toBeVisible();
  await expect(page.getByText('Lag warning 5300 ms')).toBeVisible();
  await expect(page.getByText('Worker and deployment views require a configured Host Admin endpoint', { exact: false })).toBeVisible();
  expect(await page.evaluate(() => localStorage.length + sessionStorage.length)).toBe(0);
  expect(queryBodies[0]).toMatchObject({
    scope: { namespace: 'acme', environment: 'production' },
    pageSize: 25,
  });

  await page.getByLabel('Status filter').selectOption('RUNNING');
  await page.getByRole('button', { name: 'Apply filter' }).click();
  await expect.poll(() => queryBodies.length).toBe(2);
  expect(queryBodies[1]).toMatchObject({ filter: { statuses: ['RUNNING'] } });

  await page.getByRole('button', { name: 'Open execution exec-42' }).click();
  await expect(page.getByRole('heading', { name: 'Execution detail' })).toBeVisible();
  await expect(page.getByText('StepCompleted')).toBeVisible();
  await expect(page.getByText('Host authorized; principal not returned')).toBeVisible();
  await expect(page.getByText('Host 1.0.0 · 1.0')).toBeVisible();
  await expect(page.getByRole('heading', { name: 'Queue status' })).toBeVisible();
  await expect(page.getByText('invoice-queue')).toBeVisible();
  await expect(page.getByText('never-render-this-secret')).toHaveCount(0);
  expect(externalRequests).toEqual([]);
});

test('confirms terminate and recovers an uncertain command by its command ID without resubmitting', async ({ page }) => {
  let submitCount = 0;
  let submittedBody: Record<string, unknown> | undefined;
  let receiptQuery: Record<string, unknown> | undefined;
  await page.route('**/flektor.control.v1.ControlService/QueryExecutions', async (route) => {
    await route.fulfill({ json: { executions: [execution], consistency: { lagMs: '0' } } });
  });
  await page.route('**/flektor.control.v1.ControlService/GetExecution', async (route) => {
    await route.fulfill({ json: { summary: execution } });
  });
  await page.route('**/flektor.control.v1.ControlService/GetInfo', async (route) => {
    await route.fulfill({ json: { protocol: '1.0', version: '1.0.0' } });
  });
  await page.route('**/flektor.control.v1.ControlService/ListTimeline', async (route) => {
    await route.fulfill({ json: { entries: [] } });
  });
  await page.route('**/flektor.control.v1.ControlService/SubmitControl', async (route) => {
    submitCount += 1;
    submittedBody = route.request().postDataJSON() as Record<string, unknown>;
    await route.fulfill({
      status: 504,
      json: { code: 'deadline_exceeded', message: 'The Host request timed out.' },
    });
  });
  await page.route('**/flektor.control.v1.ControlService/GetControlReceipt', async (route) => {
    receiptQuery = route.request().postDataJSON() as Record<string, unknown>;
    await route.fulfill({
      json: {
        commandId: (receiptQuery as { commandId: string }).commandId,
        status: 'APPLIED',
        expectedRevision: '17',
        appliedRevision: '18',
      },
    });
  });

  await page.goto('/');
  await page.getByLabel('Bearer token', { exact: true }).fill('secret-token');
  await page.getByLabel('Namespace').fill('acme');
  await page.getByLabel('Environment').fill('production');
  await page.getByRole('button', { name: 'Connect to Host' }).click();
  await page.getByRole('button', { name: 'Open execution exec-42' }).click();
  const details = page.locator('.detail-panel .metadata-grid');
  await expect(details).toContainText('acme / production');
  await expect(details).toContainText('Observed revision');
  await expect(details).toContainText('17');
  await page.getByRole('button', { name: 'Terminate', exact: true }).click();

  const dialog = page.getByRole('dialog', { name: 'Terminate this execution?' });
  await expect(dialog).toBeVisible();
  await expect(dialog.getByText('acme / production')).toBeVisible();
  expect(submitCount).toBe(0);
  await dialog.getByRole('button', { name: 'Terminate execution' }).click();

  await expect(page.getByRole('status').filter({ hasText: 'The result is uncertain' })).toBeVisible();
  const commandId = submittedBody?.commandId;
  expect(typeof commandId).toBe('string');
  expect(submittedBody).toMatchObject({
    scope: { namespace: 'acme', environment: 'production' },
    expectedRevision: 17,
    action: { terminate: {} },
  });
  await page.getByRole('button', { name: 'Check receipt' }).click();
  await expect(page.getByRole('heading', { name: 'Command recorded' })).toBeVisible();
  const receiptCard = page.locator('.receipt-card');
  await expect(receiptCard).toContainText('acme / production');
  await expect(receiptCard).toContainText(commandId as string);
  await expect(receiptCard).toContainText('Expected revision');
  await expect(receiptCard).toContainText('17');
  await expect(receiptCard).toContainText('Applied revision');
  await expect(receiptCard).toContainText('18');
  expect(receiptQuery).toMatchObject({
    commandId,
    scope: { namespace: 'acme', environment: 'production' },
  });
  expect(submitCount).toBe(1);
});

test('submits a guarded retry from the requested node through Host control', async ({ page }) => {
  let submittedBody: Record<string, unknown> | undefined;
  await page.route('**/flektor.control.v1.ControlService/QueryExecutions', async (route) => {
    await route.fulfill({ json: { executions: [failedExecution], consistency: { lagMs: '0' } } });
  });
  await page.route('**/flektor.control.v1.ControlService/GetExecution', async (route) => {
    await route.fulfill({ json: { summary: failedExecution } });
  });
  await page.route('**/flektor.control.v1.ControlService/GetInfo', async (route) => {
    await route.fulfill({ json: { protocol: '1.0', version: '1.0.0' } });
  });
  await page.route('**/flektor.control.v1.ControlService/ListTimeline', async (route) => {
    await route.fulfill({ json: { entries: [] } });
  });
  await page.route('**/flektor.control.v1.ControlService/SubmitControl', async (route) => {
    submittedBody = route.request().postDataJSON() as Record<string, unknown>;
    await route.fulfill({
      json: {
        commandId: submittedBody.commandId,
        status: 'APPLIED',
        expectedRevision: '17',
        appliedRevision: '18',
      },
    });
  });

  await page.goto('/');
  await page.getByLabel('Bearer token', { exact: true }).fill('secret-token');
  await page.getByLabel('Namespace').fill('acme');
  await page.getByLabel('Environment').fill('production');
  await page.getByRole('button', { name: 'Connect to Host' }).click();
  await page.getByRole('button', { name: 'Open execution exec-42' }).click();

  const retry = page.getByRole('button', { name: 'Retry execution' });
  await expect(retry).toBeDisabled();
  await page.getByLabel('Retry from node').fill('charge');
  await expect(retry).toBeEnabled();
  await retry.click();

  expect(submittedBody).toMatchObject({
    scope: { namespace: 'acme', environment: 'production' },
    expectedRevision: 17,
    action: { rerunFrom: { node: 'charge' } },
  });
  const receiptCard = page.locator('.receipt-card');
  await expect(receiptCard).toContainText('acme / production');
  await expect(receiptCard).toContainText('Command ID');
  await expect(receiptCard).toContainText(submittedBody?.commandId as string);
  await expect(receiptCard).toContainText('Expected revision');
  await expect(receiptCard).toContainText('17');
  await expect(receiptCard).toContainText('Applied revision');
  await expect(receiptCard).toContainText('18');
});

test('keeps the session disconnected when the Host denies the requested scope', async ({ page }) => {
  let requestedScope: unknown;
  await page.route('**/flektor.control.v1.ControlService/QueryExecutions', async (route) => {
    requestedScope = route.request().postDataJSON().scope;
    await route.fulfill({
      status: 403,
      json: { code: 'permission_denied', message: 'The scope is not authorized.' },
    });
  });
  await page.route('**/flektor.control.v1.ControlService/GetInfo', async (route) => {
    await route.fulfill({ json: { protocol: '1.0', version: '1.0.0' } });
  });

  await page.goto('/');
  await page.getByLabel('Bearer token', { exact: true }).fill('secret-token');
  await page.getByLabel('Namespace').fill('another-tenant');
  await page.getByLabel('Environment').fill('production');
  await page.getByRole('button', { name: 'Connect to Host' }).click();

  await expect(page.getByRole('alert')).toContainText('The scope is not authorized.');
  await expect(page.getByRole('heading', { name: 'Connect to a Host scope' })).toBeVisible();
  await expect(page.getByRole('heading', { name: 'Executions' })).toHaveCount(0);
  expect(requestedScope).toEqual({ namespace: 'another-tenant', environment: 'production' });
});

test('lists schedules and submits a scoped revision-guarded pause with its receipt', async ({ page }) => {
  const listBodies: Array<Record<string, unknown>> = [];
  let pauseBody: Record<string, unknown> | undefined;
  let scheduleReads = 0;
  await page.route('**/flektor.control.v1.ControlService/QueryExecutions', async (route) => {
    await route.fulfill({ json: { executions: [], consistency: { lagMs: '0' } } });
  });
  await page.route('**/flektor.control.v1.ControlService/GetInfo', async (route) => {
    await route.fulfill({ json: { protocol: '1.0', version: '1.0.0' } });
  });
  await page.route('**/flektor.control.v1.ControlService/ListSchedules', async (route) => {
    listBodies.push(route.request().postDataJSON() as Record<string, unknown>);
    await route.fulfill({
      json: {
        schedules: [{
          scheduleId: 'nightly',
          workflowId: 'invoice-flow',
          workflowVersion: '2.1.0',
          revision: '4',
          status: 'SCHEDULE_STATUS_ACTIVE',
          nextRunAt: '2026-10-24T00:00:00Z',
        }],
        nextCursor: '',
      },
    });
  });
  await page.route('**/flektor.control.v1.ControlService/GetSchedule', async (route) => {
    scheduleReads += 1;
    await route.fulfill({
      json: {
        scheduleId: 'nightly',
        workflowId: 'invoice-flow',
        workflowVersion: '2.1.0',
        revision: scheduleReads === 1 ? '4' : '5',
        status: scheduleReads === 1 ? 'SCHEDULE_STATUS_ACTIVE' : 'SCHEDULE_STATUS_PAUSED',
      },
    });
  });
  await page.route('**/flektor.control.v1.ControlService/PauseSchedule', async (route) => {
    pauseBody = route.request().postDataJSON() as Record<string, unknown>;
    await route.fulfill({
      json: {
        scheduleId: 'nightly',
        revision: '5',
        status: 'SCHEDULE_STATUS_PAUSED',
        duplicate: false,
        expectedRevision: '4',
        principal: 'operator@example.com',
      },
    });
  });

  await page.goto('/');
  await page.getByLabel('Bearer token', { exact: true }).fill('secret-token');
  await page.getByLabel('Namespace').fill('acme');
  await page.getByLabel('Environment').fill('production');
  await page.getByRole('button', { name: 'Connect to Host' }).click();
  await page.getByRole('button', { name: 'Schedules' }).click();

  await expect(page.getByRole('table', { name: /Schedule results for/ })).toBeVisible();
  await expect(page.getByRole('button', { name: 'Open schedule nightly' })).toBeVisible();
  expect(listBodies[0]).toMatchObject({
    scope: { namespace: 'acme', environment: 'production' },
    pageSize: 25,
    cursor: '',
  });
  await page.getByRole('button', { name: 'Open schedule nightly' }).click();
  await expect(page.getByText('Observed revision', { exact: true })).toBeVisible();
  await page.getByRole('button', { name: 'Pause schedule' }).click();

  const evidence = page.locator('.schedule-detail-panel .receipt-card');
  await expect(evidence.getByRole('heading', { name: 'Receipt returned' })).toBeVisible();
  await expect(evidence).toContainText('acme / production');
  await expect(evidence).toContainText('Command ID');
  await expect(evidence).toContainText('Expected revision');
  await expect(evidence).toContainText('Observed revision before command');
  await expect(evidence).toContainText('Receipt revision');
  await expect(evidence).toContainText('Current revision');
  await expect(evidence).toContainText('Principal');
  await expect(evidence).toContainText('operator@example.com');
  expect(pauseBody).toMatchObject({
    scope: { namespace: 'acme', environment: 'production' },
    scheduleId: 'nightly',
    expectedRevision: 4,
  });
  expect(typeof pauseBody?.commandId).toBe('string');
  await expect(evidence).toContainText(pauseBody?.commandId as string);
  await expect(evidence).toContainText('5');
});

test('recovers an uncertain schedule command by exact receipt without resubmitting', async ({ page }) => {
  let pauseCount = 0;
  let scheduleReads = 0;
  let submittedCommand: Record<string, unknown> | undefined;
  let receiptQuery: Record<string, unknown> | undefined;
  await page.route('**/flektor.control.v1.ControlService/QueryExecutions', async (route) => {
    await route.fulfill({ json: { executions: [], consistency: { lagMs: '0' } } });
  });
  await page.route('**/flektor.control.v1.ControlService/GetInfo', async (route) => {
    await route.fulfill({ json: { protocol: '1.0', version: '1.0.0' } });
  });
  await page.route('**/flektor.control.v1.ControlService/ListSchedules', async (route) => {
    await route.fulfill({
      json: {
        schedules: [{
          scheduleId: 'nightly',
          workflowId: 'invoice-flow',
          workflowVersion: '2.1.0',
          revision: '4',
          status: 'SCHEDULE_STATUS_ACTIVE',
        }],
      },
    });
  });
  await page.route('**/flektor.control.v1.ControlService/GetSchedule', async (route) => {
    scheduleReads += 1;
    await route.fulfill({
      json: {
        scheduleId: 'nightly',
        workflowId: 'invoice-flow',
        workflowVersion: '2.1.0',
        revision: scheduleReads === 1 ? '4' : '5',
        status: scheduleReads === 1 ? 'SCHEDULE_STATUS_ACTIVE' : 'SCHEDULE_STATUS_PAUSED',
      },
    });
  });
  await page.route('**/flektor.control.v1.ControlService/PauseSchedule', async (route) => {
    pauseCount += 1;
    submittedCommand = route.request().postDataJSON() as Record<string, unknown>;
    await route.fulfill({
      status: 504,
      json: { code: 'deadline_exceeded', message: 'The Host request timed out.' },
    });
  });
  await page.route('**/flektor.control.v1.ControlService/GetScheduleReceipt', async (route) => {
    receiptQuery = route.request().postDataJSON() as Record<string, unknown>;
    await route.fulfill({
      json: {
        receipt: {
          writeReceipt: {
            scheduleId: 'nightly',
            revision: '5',
            status: 'SCHEDULE_STATUS_PAUSED',
            duplicate: false,
            expectedRevision: '4',
          },
        },
      },
    });
  });

  await page.goto('/');
  await page.getByLabel('Bearer token', { exact: true }).fill('secret-token');
  await page.getByLabel('Namespace').fill('acme');
  await page.getByLabel('Environment').fill('production');
  await page.getByRole('button', { name: 'Connect to Host' }).click();
  await page.getByRole('button', { name: 'Schedules' }).click();
  await page.getByRole('button', { name: 'Open schedule nightly' }).click();
  await page.getByRole('button', { name: 'Pause schedule' }).click();

  await expect(page.getByRole('status').filter({ hasText: 'The result is uncertain' })).toBeVisible();
  await expect(page.getByRole('button', { name: 'Pause schedule' })).toBeDisabled();
  await page.locator('.schedule-detail-panel .receipt-pending')
    .getByRole('button', { name: 'Check schedule receipt' }).click();
  const evidence = page.locator('.schedule-detail-panel .receipt-card');
  await expect(evidence.getByRole('heading', { name: 'Receipt returned' })).toBeVisible();
  await expect(evidence).toContainText('Not returned by Host');
  await expect(evidence).toContainText('Expected revision');
  await expect(evidence).toContainText('Observed revision before command');
  await expect(evidence).toContainText('Receipt revision');
  await expect(evidence).toContainText('Current revision');
  expect(pauseCount).toBe(1);
  expect(scheduleReads).toBe(2);
  expect(receiptQuery).toMatchObject({
    scope: { namespace: 'acme', environment: 'production' },
    scheduleId: 'nightly',
    commandId: submittedCommand?.commandId,
    receiptKind: 1,
  });
});

test('lists workers and deployments, confirms a state change, and recovers its exact receipt', async ({ page }) => {
  let adminAuthorization = '';
  let submittedCommand: Record<string, unknown> | undefined;
  let receiptQuery: Record<string, unknown> | undefined;
  const build = {
    productScope: { organizationId: 'org-1', projectId: 'project-2', environment: 'production' },
    deployment: 'billing',
    buildId: 'build-3',
    contractDigest: 'sha256:build-contract',
    capabilities: ['workflow:invoice'],
    workflows: [{ workflowId: 'invoice-flow', version: '2.1.0', manifestDigest: 'sha256:manifest' }],
    protocolMinMajor: '1',
    protocolMaxExclusiveMajor: '2',
    state: 'ready',
    revision: '7',
    connectedWorkers: 1,
  };
  await page.route('**/console-info', async (route) => {
    await route.fulfill({
      json: {
        adminEnabled: true,
        contractVersion: '1.0.0',
        contractDigest: 'bundle-sha256:test-console',
      },
    });
  });
  await page.route('**/flektor.control.v1.ControlService/QueryExecutions', async (route) => {
    await route.fulfill({ json: { executions: [], consistency: { lagMs: '0' } } });
  });
  await page.route('**/flektor.control.v1.ControlService/GetInfo', async (route) => {
    await route.fulfill({ json: { protocol: '1.0', version: '1.0.0' } });
  });
  await page.route('**/flektor.admin.v1.HostAdminService/ListWorkers', async (route) => {
    adminAuthorization = route.request().headers().authorization ?? '';
    await route.fulfill({
      json: {
        items: [{
          workerId: 'worker-a', generation: '3', buildId: 'build-3', draining: false,
          availableSlots: 4, activeLeases: 1, capabilities: ['workflow:invoice'], protocolRange: '1.x',
        }],
        deploymentBuilds: [build],
      },
    });
  });
  await page.route('**/flektor.admin.v1.HostAdminService/ListDeployments', async (route) => {
    adminAuthorization = route.request().headers().authorization ?? adminAuthorization;
    await route.fulfill({ json: { builds: [build] } });
  });
  await page.route('**/flektor.admin.v1.HostAdminService/GetDeployment', async (route) => {
    adminAuthorization = route.request().headers().authorization ?? adminAuthorization;
    await route.fulfill({ json: { builds: [build] } });
  });
  await page.route('**/flektor.admin.v1.HostAdminService/SetBuildState', async (route) => {
    submittedCommand = route.request().postDataJSON() as Record<string, unknown>;
    adminAuthorization = route.request().headers().authorization ?? adminAuthorization;
    await route.fulfill({
      status: 504,
      json: { code: 'deadline_exceeded', message: 'The Host request timed out.' },
    });
  });
  await page.route('**/flektor.admin.v1.HostAdminService/GetAdminReceipt', async (route) => {
    receiptQuery = route.request().postDataJSON() as Record<string, unknown>;
    adminAuthorization = route.request().headers().authorization ?? adminAuthorization;
    await route.fulfill({
      json: {
        commandId: submittedCommand?.commandId,
        expectedRevision: '7',
        principal: { subject: 'operator@example.com', kind: 'human' },
        receipt: { state: 'ADMIN_COMMAND_STATE_APPLIED', appliedRevision: '8', durable: true },
      },
    });
  });

  await page.goto('/');
  await page.getByLabel('Bearer token', { exact: true }).fill('control-token');
  await page.getByLabel('Host admin bearer token').fill('admin-token');
  await page.getByLabel('Namespace').fill('acme');
  await page.getByLabel('Environment', { exact: true }).fill('production');
  await page.getByLabel('Organization ID').fill('org-1');
  await page.getByLabel('Project ID').fill('project-2');
  await page.getByLabel('Deployment environment').fill('production');
  await page.getByRole('button', { name: 'Connect to Host' }).click();
  await page.getByRole('button', { name: 'Workers & deployments' }).click();

  await expect(page.getByRole('heading', { name: 'Workers' })).toBeVisible();
  await expect(page.getByText('worker-a')).toBeVisible();
  await expect(page.getByRole('button', { name: 'Open build build-3' })).toBeVisible();
  await page.getByRole('button', { name: 'Open build build-3' }).click();
  await expect(page.getByRole('heading', { name: 'Deployment build detail' })).toBeVisible();
  await page.getByRole('button', { name: 'Change build state' }).click();

  const dialog = page.getByRole('dialog', { name: 'Set build state to draining?' });
  await expect(dialog).toBeVisible();
  await expect(dialog).toContainText('org-1 / project-2 / production');
  await expect(dialog).toContainText('Expected revision');
  expect(submittedCommand).toBeUndefined();
  await dialog.getByRole('button', { name: 'Confirm build state' }).click();

  await expect(page.getByRole('status').filter({ hasText: 'The result is uncertain' })).toBeVisible();
  const commandId = submittedCommand?.commandId;
  expect(submittedCommand).toMatchObject({
    productScope: { organizationId: 'org-1', projectId: 'project-2', environment: 'production' },
    deployment: 'billing',
    buildId: 'build-3',
    state: 'draining',
    expectedRevision: 7,
  });
  await page.getByRole('button', { name: 'Check deployment receipt' }).click();
  const receipt = page.locator('.deployment-detail .receipt-card');
  await expect(receipt).toContainText('operator@example.com');
  await expect(receipt).toContainText(commandId as string);
  await expect(receipt).toContainText('Expected revision');
  await expect(receipt).toContainText('7');
  await expect(receipt).toContainText('Applied revision');
  await expect(receipt).toContainText('8');
  expect(receiptQuery).toEqual({ commandId });
  expect(adminAuthorization).toBe('Bearer admin-token');
});
