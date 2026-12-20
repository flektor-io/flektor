import { expect, test } from 'bun:test';

import { preflight, Workflow } from '../index.js';
import { FlektorModule } from '../nestjs.js';
import { Handler, TestClock, TestExecution, TestSession } from '../testing.js';

test('exposes the small authoring facade', () => {
  // Arrange
  const values = [Workflow, preflight];

  // Act
  const defined = values.every((value) => value !== undefined);

  // Assert
  expect(defined).toBe(true);
  expect(Workflow).toBeDefined();
  expect(preflight).toBeDefined();
});

test('forwards workflow timeout and filtered failure edges from the public SDK builder', () => {
  const workflow = Workflow.create('sdk-language').timeoutMs(60_000);
  const charge = workflow.node('charge', 'core.mapping').handle();
  const review = workflow.node('review', 'core.end').handle();
  workflow.entry(charge).edgeOnError(charge, review, {
    domainCodes: ['CARD_DECLINED'],
  });

  expect(workflow.toJSON().workflow.timeoutMs).toBe(60_000);
  expect(workflow.toJSON().edges?.[0]).toMatchObject({
    from: { node: 'charge', on: 'failed' },
    error: { domainCodes: ['CARD_DECLINED'] },
  });
});

test('exposes engine-backed test sessions only from its testing entrypoint', () => {
  // Arrange
  const values = [Handler, TestClock, TestExecution, TestSession];

  // Act
  const defined = values.every((value) => value !== undefined);

  // Assert
  expect(defined).toBe(true);
  for (const value of values) expect(value).toBeDefined();
});

test('exposes the NestJS integration from its dedicated entrypoint', () => {
  // Arrange
  const value = FlektorModule;

  // Act
  const defined = value !== undefined;

  // Assert
  expect(defined).toBe(true);
  expect(FlektorModule).toBeDefined();
});
