import { describe, expect, it } from 'bun:test';
import { TypeScriptImportGraphGuard } from '../architecture-guard.js';

describe('TypeScript import graph guard', () => {
  it('rejects an SDK barrel that reaches the simulator and core testing', () => {
    // Arrange
    const sources = new Map([
      ['sdk/index.ts', "export { Host } from './barrel.js';"],
      [
        'sdk/barrel.ts',
        "export { LocalFlektorRuntime } from '@flektor-io/runtime';",
      ],
      [
        'runtime/index.ts',
        "export { LocalFlektorRuntime } from './local-runtime.js';",
      ],
      [
        'runtime/local-runtime.ts',
        "import { runGraph } from '@flektor-io/core/testing';",
      ],
      ['core/testing.ts', 'export const runGraph = (): void => undefined;'],
    ]);
    const resolutions = new Map([
      ['sdk/index.ts:./barrel.js', 'sdk/barrel.ts'],
      ['sdk/barrel.ts:@flektor-io/runtime', 'runtime/index.ts'],
      ['runtime/index.ts:./local-runtime.js', 'runtime/local-runtime.ts'],
      ['runtime/local-runtime.ts:@flektor-io/core/testing', 'core/testing.ts'],
    ]);
    const guard = new TypeScriptImportGraphGuard(
      (specifier, containingFile) =>
        resolutions.get(`${containingFile}:${specifier}`),
      (sourcePath) => sources.get(sourcePath),
      (sourcePath) =>
        sourcePath === 'runtime/local-runtime.ts' ||
        sourcePath === 'core/testing.ts',
    );

    // Act
    const violations = guard.inspectEntrypoints(['sdk/index.ts']);

    // Assert
    expect(violations).toEqual([
      'sdk/index.ts reaches forbidden module: sdk/index.ts -> sdk/barrel.ts -> runtime/index.ts -> runtime/local-runtime.ts',
      'sdk/index.ts reaches forbidden module: sdk/index.ts -> sdk/barrel.ts -> runtime/index.ts -> runtime/local-runtime.ts -> core/testing.ts',
    ]);
  });

  it('accepts a direct adapter-only composition graph', () => {
    // Arrange
    const sources = new Map([
      ['sdk/index.ts', "export { Host } from './adapter-composition.js';"],
      [
        'sdk/adapter-composition.ts',
        "import { LocalPortBridge } from '@flektor-io/runtime/bridge';",
      ],
      ['runtime/bridge.ts', 'export class LocalPortBridge {}'],
    ]);
    const resolutions = new Map([
      ['sdk/index.ts:./adapter-composition.js', 'sdk/adapter-composition.ts'],
      [
        'sdk/adapter-composition.ts:@flektor-io/runtime/bridge',
        'runtime/bridge.ts',
      ],
    ]);
    const guard = new TypeScriptImportGraphGuard(
      (specifier, containingFile) =>
        resolutions.get(`${containingFile}:${specifier}`),
      (sourcePath) => sources.get(sourcePath),
      (sourcePath) => sourcePath.endsWith('/local-runtime.ts'),
    );

    // Act
    const violations = guard.inspectEntrypoints(['sdk/index.ts']);

    // Assert
    expect(violations).toEqual([]);
  });
});
