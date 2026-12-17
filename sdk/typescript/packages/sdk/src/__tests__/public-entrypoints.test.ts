import { expect, test } from 'bun:test';
import { condition, expr, preflight, Workflow, Flektor } from '../index.js';
import { operator } from '../plugins.js';
import { ProtocolWorker } from '../connect.js';
import {
  ConnectRpcTransport,
  FLEKTOR_RPC_TRANSPORT,
  FlektorControlClient,
  FlektorEngineClient,
  FlektorExecutionClient,
  FlektorModule,
  FlektorPluginClient,
  FlektorPluginDataClient,
  FlektorPluginHostClient,
  FlektorRuntimeControlClient,
  MemoryTransport,
} from '../nestjs.js';
import { createPluginHost } from '../plugins.js';
import { Flektor as RuntimeFlektor } from '../runtime.js';
import { Handler, TestClock, TestExecution, TestSession } from '../testing.js';
import * as publicSdk from '../index.js';
import * as codeFirstSdk from '../code.js';

test('exposes every documented SDK entrypoint by named exports', () => {
  // Arrange
  const exports = [
    condition,
    ConnectRpcTransport,
    createPluginHost,
    expr,
    FlektorControlClient,
    Handler,
    Flektor,
    FlektorEngineClient,
    FlektorExecutionClient,
    FlektorModule,
    FlektorPluginClient,
    FlektorPluginDataClient,
    FlektorPluginHostClient,
    FlektorRuntimeControlClient,
    FLEKTOR_RPC_TRANSPORT,
    RuntimeFlektor,
    MemoryTransport,
    TestClock,
    TestExecution,
    TestSession,
    preflight,
    operator,
    Workflow,
    ProtocolWorker,
  ];

  // Act
  const defined = exports.every((exportedValue) => exportedValue !== undefined);

  // Assert
  expect(defined).toBe(true);
  for (const exportedValue of exports) {
    expect(exportedValue).toBeDefined();
  }
  expect(codeFirstSdk.workflow).toBeDefined();
  expect(codeFirstSdk.WorkflowContext).toBeDefined();
  expect(codeFirstSdk.WorkflowClient).toBeDefined();
  expect(codeFirstSdk.activity).toBeDefined();
});

test('does not expose semantic or local runtime surfaces from production entries', () => {
  // Arrange
  const forbidden = [
    'validateDocument',
    'digestAuthoringDocument',
    'digestJson',
    'canonicalize',
    'canonicalBytes',
    'explain',
    'OperationCatalog',
    'TestSession',
    'LocalFlektorRuntime',
    'DirectExecutionBackend',
    'RuntimeSession',
    'EmbeddedProcess',
  ];

  // Act
  const exposedForbidden = forbidden.filter((name) => name in publicSdk);

  // Assert
  expect(exposedForbidden).toEqual([]);
  for (const name of forbidden) expect(name in publicSdk).toBe(false);
  expect('validate' in Workflow.prototype).toBe(true);
  expect('digest' in Workflow.prototype).toBe(false);
  expect('toCanonicalJson' in Workflow.prototype).toBe(false);
});

test('exposes universal connection and host lifecycle methods', () => {
  // Arrange
  const removedSurface = ['Host', 'Worker', 'StartExecutionRequest'];

  // Act
  const leakedSurface = removedSurface.filter((name) => name in publicSdk);

  // Assert
  expect(Flektor.connect).toBeDefined();
  expect(Flektor.create).toBeDefined();
  expect('start' in Flektor).toBe(false);
  expect('startHost' in Flektor).toBe(false);
  expect('startLoopbackHost' in publicSdk).toBe(false);
  expect('discoverLoopbackHostLibrary' in publicSdk).toBe(false);
  expect(leakedSurface).toEqual([]);
});

test('keeps the root runtime exports to authoring and the Flektor facade', () => {
  // Arrange
  const expected = [
    'ExpressionFunctionError',
    'Flektor',
    'FlektorError',
    'HostOperatorError',
    'WorkflowDefinitionLoadError',
    'WorkflowCircuitBreakers',
    'NodeBuilder',
    'Workflow',
    'WorkflowRef',
    'cloneJson',
    'condition',
    'defineHostOperator',
    'expr',
    'isJsonObject',
    'isJsonValue',
    'preflight',
  ];

  // Act
  const actual = Object.keys(publicSdk).sort();

  // Assert
  expect(actual).toEqual(expected.sort());
});
