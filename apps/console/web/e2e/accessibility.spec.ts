import { expect, test } from '@playwright/test';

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

test('connect screen exposes labeled controls, visible keyboard focus, and readable primary action', async ({ page }) => {
  await page.goto('/');

  await expect(page).toHaveTitle('Flektor Console');
  await expect(page.getByRole('heading', { level: 1, name: 'Console' })).toBeVisible();
  await expect(page.getByLabel('Bearer token', { exact: true })).toBeVisible();
  await expect(page.getByLabel('Namespace')).toBeVisible();
  await expect(page.getByLabel('Environment')).toBeVisible();

  await page.keyboard.press('Tab');
  await expect(page.getByLabel('Bearer token', { exact: true })).toBeFocused();
  const focus = await page.getByLabel('Bearer token', { exact: true }).evaluate((element) => {
    const style = getComputedStyle(element);
    return { outlineStyle: style.outlineStyle, outlineWidth: style.outlineWidth };
  });
  expect(focus.outlineStyle).toBe('solid');
  expect(Number.parseFloat(focus.outlineWidth)).toBeGreaterThanOrEqual(3);

  const colors = await page.getByRole('button', { name: 'Connect to Host' }).evaluate((element) => {
    const style = getComputedStyle(element);
    return { foreground: style.color, background: style.backgroundColor };
  });
  const contrast = contrastRatio(colors.foreground, colors.background);
  expect(contrast).toBeGreaterThanOrEqual(4.5);
});

test('operator view keeps controls named, table structure exposed, and destructive confirmation keyboard reachable', async ({ page }) => {
  await page.route('**/flektor.control.v1.ControlService/QueryExecutions', async (route) => {
    await route.fulfill({
      json: {
        executions: [{
          execution: { executionId: 'exec-a11y', runId: 'run-1' },
          workflowId: 'review-flow',
          workflowVersion: '1.0.0',
          status: 'RUNNING',
          revision: '9',
        }],
        consistency: { indexedThrough: '40', lagMs: '100' },
      },
    });
  });
  await page.route('**/flektor.control.v1.ControlService/GetInfo', async (route) => {
    await route.fulfill({ json: { protocol: '1.0', version: '1.0.0' } });
  });
  await page.route('**/flektor.control.v1.ControlService/GetExecution', async (route) => {
    await route.fulfill({
      json: {
        summary: {
          execution: { executionId: 'exec-a11y', runId: 'run-1' },
          workflowId: 'review-flow',
          workflowVersion: '1.0.0',
          status: 'RUNNING',
          revision: '9',
        },
      },
    });
  });
  await page.route('**/flektor.control.v1.ControlService/ListTimeline', async (route) => {
    await route.fulfill({ json: { entries: [] } });
  });

  await page.goto('/');
  await page.getByLabel('Bearer token', { exact: true }).fill('test-token');
  await page.getByLabel('Namespace').fill('acme');
  await page.getByLabel('Environment').fill('test');
  await page.getByRole('button', { name: 'Connect to Host' }).click();
  await expect(page.getByRole('table', { name: /Execution results/ })).toBeVisible();
  await expect(page.getByRole('columnheader', { name: 'Workflow' })).toBeVisible();
  await expect(page.getByRole('status')).toContainText('Lag 100 ms');

  const unnamedButtons = await page.locator('button').evaluateAll((buttons) =>
    buttons
      .filter((button) => !(button.getAttribute('aria-label') || button.textContent?.trim()))
      .map((button) => button.outerHTML),
  );
  expect(unnamedButtons).toEqual([]);

  const statusContrast = await page.locator('.status-running').evaluate((element) => {
    const style = getComputedStyle(element);
    return { foreground: style.color, background: style.backgroundColor };
  });
  expect(contrastRatio(statusContrast.foreground, statusContrast.background)).toBeGreaterThanOrEqual(4.5);

  const detailsButton = page.getByRole('button', { name: 'Open execution exec-a11y' });
  await detailsButton.focus();
  await page.keyboard.press('Enter');
  await expect(page.getByRole('heading', { name: 'Execution detail' })).toBeVisible();
  const terminate = page.getByRole('button', { name: 'Terminate', exact: true });
  const dangerContrast = await terminate.evaluate((element) => {
    const style = getComputedStyle(element);
    return { foreground: style.color, background: style.backgroundColor };
  });
  expect(contrastRatio(dangerContrast.foreground, dangerContrast.background)).toBeGreaterThanOrEqual(4.5);
  await terminate.click();

  const dialog = page.getByRole('dialog', { name: 'Terminate this execution?' });
  await expect(dialog).toBeVisible();
  const cancel = dialog.getByRole('button', { name: 'Cancel' });
  await expect(cancel).toBeFocused();
  await page.keyboard.press('Tab');
  await expect(dialog.getByRole('button', { name: 'Terminate execution' })).toBeFocused();
  await page.keyboard.press('Shift+Tab');
  await expect(cancel).toBeFocused();
  await page.keyboard.press('Escape');
  await expect(dialog).toBeHidden();
  await expect(terminate).toBeFocused();
});

test('schedule view exposes its table, observed revision, and named Host controls', async ({ page }) => {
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
          workflowId: 'review-flow',
          workflowVersion: '1.0.0',
          status: 'SCHEDULE_STATUS_ACTIVE',
          revision: '12',
        }],
      },
    });
  });
  await page.route('**/flektor.control.v1.ControlService/GetSchedule', async (route) => {
    await route.fulfill({
      json: {
        scheduleId: 'nightly',
        workflowId: 'review-flow',
        workflowVersion: '1.0.0',
        status: 'SCHEDULE_STATUS_ACTIVE',
        revision: '12',
      },
    });
  });

  await page.goto('/');
  await page.getByLabel('Bearer token', { exact: true }).fill('test-token');
  await page.getByLabel('Namespace').fill('acme');
  await page.getByLabel('Environment').fill('test');
  await page.getByRole('button', { name: 'Connect to Host' }).click();
  await page.getByRole('button', { name: 'Schedules' }).click();

  await expect(page.getByRole('table', { name: /Schedule results/ })).toBeVisible();
  await expect(page.getByRole('columnheader', { name: 'Revision' })).toBeVisible();
  const open = page.getByRole('button', { name: 'Open schedule nightly' });
  await open.focus();
  await page.keyboard.press('Enter');
  await expect(page.getByRole('heading', { name: 'Schedule detail' })).toBeVisible();
  await expect(page.locator('.schedule-detail-panel .metadata-grid')).toContainText('Observed revision');
  await expect(page.locator('.schedule-detail-panel .metadata-grid')).toContainText('12');
  await expect(page.getByRole('button', { name: 'Pause schedule' })).toBeVisible();
  expect(await page.locator('.schedule-detail-panel button').evaluateAll((buttons) =>
    buttons.filter((button) => !(button.getAttribute('aria-label') || button.textContent?.trim())).length,
  )).toBe(0);
});

test('mobile schedule columns are reachable by keyboard without widening the page', async ({ page }) => {
  // Arrange
  await page.setViewportSize({ width: 375, height: 812 });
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
          workflowId: 'review-flow',
          workflowVersion: '1.0.0',
          status: 'SCHEDULE_STATUS_ACTIVE',
          revision: '12',
        }],
      },
    });
  });
  await page.route('**/flektor.control.v1.ControlService/GetSchedule', async (route) => {
    await route.fulfill({
      json: {
        scheduleId: 'nightly',
        workflowId: 'review-flow',
        workflowVersion: '1.0.0',
        status: 'SCHEDULE_STATUS_ACTIVE',
        revision: '12',
      },
    });
  });
  await page.goto('/');
  await page.getByLabel('Bearer token', { exact: true }).fill('test-token');
  await page.getByLabel('Namespace').fill('acme');
  await page.getByLabel('Environment').fill('test');
  await page.getByRole('button', { name: 'Connect to Host' }).click();
  await page.getByRole('button', { name: 'Schedules' }).click();
  await page.getByRole('button', { name: 'Open schedule nightly' }).click();

  const tableRegion = page.getByRole('region', { name: 'Schedule results' });

  // Act
  await tableRegion.evaluate((element) => { element.scrollLeft = 0; });
  await tableRegion.focus();
  await page.keyboard.press('ArrowRight');

  // Assert
  await expect(tableRegion).toBeFocused();
  await expect.poll(() => tableRegion.evaluate((element) => element.scrollLeft)).toBeGreaterThan(0);
  await expect(page.getByRole('region', { name: 'Schedule results' })).toHaveAttribute(
    'aria-describedby',
    'schedule-table-scroll-help',
  );
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(375);
});

test('admin operations expose named worker and deployment controls', async ({ page }) => {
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
    await route.fulfill({ json: { items: [], deploymentBuilds: [] } });
  });
  await page.route('**/flektor.admin.v1.HostAdminService/ListDeployments', async (route) => {
    await route.fulfill({ json: { builds: [] } });
  });

  await page.goto('/');
  await expect(page.getByLabel('Host admin bearer token')).toBeVisible();
  await expect(page.getByLabel('Organization ID')).toBeVisible();
  await expect(page.getByLabel('Project ID')).toBeVisible();
  await expect(page.getByLabel('Deployment environment')).toBeVisible();
  await page.getByLabel('Bearer token', { exact: true }).fill('control-token');
  await page.getByLabel('Host admin bearer token').fill('admin-token');
  await page.getByLabel('Namespace').fill('acme');
  await page.getByLabel('Environment', { exact: true }).fill('test');
  await page.getByLabel('Organization ID').fill('org-1');
  await page.getByLabel('Project ID').fill('project-2');
  await page.getByLabel('Deployment environment').fill('test');
  await page.getByRole('button', { name: 'Connect to Host' }).click();
  await page.getByRole('button', { name: 'Workers & deployments' }).click();

  await expect(page.getByRole('table', { name: 'Host worker results' })).toBeVisible();
  await expect(page.getByRole('table', { name: 'Deployment builds for the selected product scope' })).toBeVisible();
  await expect(page.getByRole('columnheader', { name: 'Worker', exact: true })).toBeVisible();
  await expect(page.getByRole('columnheader', { name: 'Deployment' })).toBeVisible();
  const unnamedButtons = await page.locator('button').evaluateAll((buttons) =>
    buttons
      .filter((button) => !(button.getAttribute('aria-label') || button.textContent?.trim()))
      .map((button) => button.outerHTML),
  );
  expect(unnamedButtons).toEqual([]);
});

function contrastRatio(foreground: string, background: string): number {
  const luminance = (color: string): number => {
    const channels = color.match(/[\d.]+/g)?.slice(0, 3).map(Number);
    if (!channels || channels.length !== 3) throw new Error(`Unrecognized CSS color: ${color}`);
    const linear = channels.map((channel) => {
      const value = channel / 255;
      return value <= 0.04045 ? value / 12.92 : ((value + 0.055) / 1.055) ** 2.4;
    });
    return 0.2126 * linear[0]! + 0.7152 * linear[1]! + 0.0722 * linear[2]!;
  };
  const values = [luminance(foreground), luminance(background)].sort((left, right) => right - left);
  return (values[0]! + 0.05) / (values[1]! + 0.05);
}
